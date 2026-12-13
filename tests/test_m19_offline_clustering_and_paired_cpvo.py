"""Offline M19 tests: zero-token SQL equivalence clustering, calibration parity, and paired-gate CPVO."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.core.contract.otel import GenAISpanKind, OTelGenAISpanRecord
from bq_eval.core.contract.results import (
    ConfusionMatrix,
    PairedPolicyGateSummary,
)
from bq_eval.core.engine.calibration import (
    agreement_at_k,
    stochastic_threshold_corridor,
    threshold_corridor,
)
from bq_eval.core.engine.judge_multi import (
    MultiRubricJudgeConfig,
    build_ai_generate_table_multi_rubric_judge_sql,
)
from bq_eval.core.engine.sql_eval import build_ai_generate_table_judge_sql
from bq_eval.core.engine.summary_rows import mapping_to_paired_gate_summary
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.eval_adapter import run_ci_only_eval
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import (
    make_eval_result_row,
    make_span,
    parse_bigquery_sql,
    seed_sme_confusion,
)
from tests.support import (
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)

_BU_ATTRS: dict[str, object] = {"business_unit": "operations", "tenant_id": "t-ops"}


def _build_two_tool_trace(  # noqa: PLR0913
    trace_id: str,
    *,
    case_id: str,
    tools: tuple[tuple[str, str, str], ...],
    base_time: datetime,
    offset_s: int = 0,
    context_sha: str = "ctx-v1",
    app_id: str = "cluster-app",
    eval_run_id: str = "sweep-m19",
    variant_id: str = "cand-a",
) -> list[OTelGenAISpanRecord]:
    root_id = f"sp-root-{trace_id}"
    spans: list[OTelGenAISpanRecord] = [
        make_span(
            trace_id,
            root_id,
            app_id=app_id,
            input_tokens=1_000,
            cached_input_tokens=800,
            output_tokens=120,
            thinking_tokens=0,
            offset_s=offset_s,
            base_time=base_time,
            attributes={
                **_BU_ATTRS,
                "bq_eval.case_id": case_id,
                "bq_eval.eval_run_id": eval_run_id,
                "bq_eval.variant_id": variant_id,
                "bq_eval.context_layer_sha256": context_sha,
            },
        )
    ]
    for step_idx, (tool_name, args_json, result_json) in enumerate(tools, start=1):
        spans.append(
            make_span(
                trace_id,
                f"sp-tool-{trace_id}-{step_idx}",
                parent_span_id=root_id,
                app_id=app_id,
                span_kind=GenAISpanKind.EXECUTE_TOOL,
                tool_name=tool_name,
                input_tokens=0,
                cached_input_tokens=0,
                output_tokens=0,
                thinking_tokens=0,
                offset_s=offset_s + step_idx,
                base_time=base_time,
                attributes={
                    **_BU_ATTRS,
                    "gen_ai.tool.call.arguments": args_json,
                    "gen_ai.tool.call.result": result_json,
                    "bq_eval.data_source_id": "kb-primary",
                    "bq_eval.corpus_digest": "corpus-v1",
                },
            )
        )
    return spans


@pytest.mark.unit
def test_agreement_at_k_and_threshold_corridor_exact_parity() -> None:
    """`agreement_at_k` and `threshold_corridor` match `agent-evals` math and fail closed on invalid inputs."""
    assert agreement_at_k([1, 1, 1, 1, 1]) == pytest.approx(1.0)
    assert agreement_at_k([1, 1, 1, 1, 0]) == pytest.approx(0.8**5)
    assert agreement_at_k(["pass", "pass", "fail"]) == pytest.approx((2.0 / 3.0) ** 3)
    with pytest.raises(ValueError, match="At least 2 samples"):
        agreement_at_k([1])
    with pytest.raises(ValueError, match="At least 2 samples"):
        agreement_at_k([])

    assert stochastic_threshold_corridor is threshold_corridor
    scores = [0.91, 0.93, 0.92, 0.90, 0.94, 0.92, 0.91, 0.93, 0.92, 0.92]
    corridor = threshold_corridor(scores, min_mean=0.90, max_std=0.05, min_p05=0.88)
    assert corridor.passes is True
    assert corridor.n_trials == 10
    assert corridor.sample_mean == pytest.approx(0.92)
    assert corridor.sample_std == pytest.approx(math.sqrt(0.0012 / 9.0))
    assert corridor.p05 == pytest.approx(0.9045)
    assert corridor.p95 == pytest.approx(0.9355)
    assert corridor.failures == []

    failed = threshold_corridor([0.70, 0.95], min_mean=0.90, max_std=0.05, min_p05=0.85)
    assert failed.passes is False
    assert len(failed.failures) == 3
    assert any("sample_mean" in msg for msg in failed.failures)
    assert any("sample_std" in msg for msg in failed.failures)
    assert any("p05" in msg for msg in failed.failures)

    single = threshold_corridor([0.95], min_mean=0.90, max_std=0.0, min_p05=0.95)
    assert single.passes is True
    assert single.sample_std == 0.0

    with pytest.raises(ValueError, match="empty"):
        threshold_corridor([], min_mean=0.5)
    with pytest.raises(ValueError, match="finite"):
        threshold_corridor([0.9, float("nan")], min_mean=0.5)
    with pytest.raises(ValueError, match="max_std"):
        threshold_corridor([0.9, 0.9], min_mean=0.5, max_std=-0.1)


@pytest.mark.unit
def test_paired_policy_gate_summary_contract_separates_uncalibrated_and_zero_verified() -> None:
    """`PairedPolicyGateSummary` enforces strict separation between `UNCALIBRATED` (`NULL`) and calibrated `0`."""
    base_fields: dict[str, object] = {
        "source_region": "us-central1",
        "apphub_application_id": "app-1",
        "rubric_id": "groundedness_4pt_v1",
        "baseline_run_id": "run-base",
        "candidate_run_id": "run-cand",
        "paired_traces": 4,
        "baseline_total_traces": 4,
        "missing_or_unscored_candidates": 0,
        "baseline_passing_traces": 4,
        "unamended_negative_flips": 4,
        "unamended_nfr": 1.0,
        "passes_nfr_gate": False,
    }
    uncal = mapping_to_paired_gate_summary(
        {
            **base_fields,
            "calibration_status": "UNCALIBRATED",
            "baseline_verified_outcomes": None,
            "candidate_verified_outcomes": None,
            "baseline_cpvo_usd": None,
            "candidate_cpvo_usd": None,
            "cpvo_delta_usd": None,
            "baseline_cpvo_status": "UNCALIBRATED",
            "candidate_cpvo_status": "UNCALIBRATED",
            "paired_cpvo_status": "UNCALIBRATED",
        }
    )
    assert uncal.baseline_verified_outcomes is None
    assert uncal.candidate_verified_outcomes is None
    assert uncal.paired_cpvo_status == "UNCALIBRATED"

    regressed = mapping_to_paired_gate_summary(
        {
            **base_fields,
            "calibration_status": "CALIBRATED",
            "baseline_verified_outcomes": 4,
            "candidate_verified_outcomes": 0,
            "baseline_cpvo_usd": 0.025,
            "candidate_cpvo_usd": None,
            "cpvo_delta_usd": None,
            "baseline_cpvo_status": "VALID",
            "candidate_cpvo_status": "ZERO_VERIFIED_OUTCOMES",
            "paired_cpvo_status": "REGRESSION_TO_ZERO_VERIFIED_OUTCOMES",
        }
    )
    assert regressed.candidate_verified_outcomes == 0
    assert regressed.paired_cpvo_status == "REGRESSION_TO_ZERO_VERIFIED_OUTCOMES"

    with pytest.raises(ValueError, match="Non-CALIBRATED"):
        PairedPolicyGateSummary.model_validate(
            {
                **base_fields,
                "calibration_status": "UNCALIBRATED",
                "baseline_verified_outcomes": None,
                "candidate_verified_outcomes": 0,
                "baseline_cpvo_status": "UNCALIBRATED",
                "candidate_cpvo_status": "UNCALIBRATED",
                "paired_cpvo_status": "UNCALIBRATED",
            }
        )

    with pytest.raises(ValueError, match="REGRESSION_TO_ZERO_VERIFIED_OUTCOMES"):
        PairedPolicyGateSummary.model_validate(
            {
                **base_fields,
                "calibration_status": "CALIBRATED",
                "baseline_verified_outcomes": 4,
                "candidate_verified_outcomes": None,
                "baseline_cpvo_usd": 0.025,
                "candidate_cpvo_usd": None,
                "cpvo_delta_usd": None,
                "baseline_cpvo_status": "VALID",
                "candidate_cpvo_status": "ZERO_VERIFIED_OUTCOMES",
                "paired_cpvo_status": "REGRESSION_TO_ZERO_VERIFIED_OUTCOMES",
            }
        )


@pytest.mark.unit
def test_judge_sql_optional_equivalence_cluster_dedup_valid_googlesql() -> None:
    """`dedup_equivalence_clusters=True` joins `v_step2_trace_equivalence_clusters` cleanly in judge SQL."""
    default_sql = build_ai_generate_table_judge_sql(project_id="demo-proj")
    assert "v_step2_trace_equivalence_clusters" not in default_sql

    dedup_sql = build_ai_generate_table_judge_sql(
        project_id="demo-proj",
        dedup_equivalence_clusters=True,
    )
    assert "v_step2_trace_equivalence_clusters" in dedup_sql
    assert "eq.is_cluster_representative = TRUE" in dedup_sql
    parse_bigquery_sql(dedup_sql, "judge_sql_dedup")

    multi_sql = build_ai_generate_table_multi_rubric_judge_sql(
        MultiRubricJudgeConfig(
            project_id="demo-proj",
            rubric_ids=("groundedness_4pt_v1", "completeness_4pt_v1"),
            dedup_equivalence_clusters=True,
        )
    )
    assert "v_step2_trace_equivalence_clusters" in multi_sql
    assert "eq.is_cluster_representative = TRUE" in multi_sql
    parse_bigquery_sql(multi_sql, "multi_judge_sql_dedup")


@pytest.mark.sql_runner
def test_zero_token_sql_equivalence_clustering_ordered_route_and_ci_only_sweep() -> None:
    """SQL clustering groups identical first-2-step routes+evidence, splits order/evidence/case diffs, and wires CI_ONLY."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    route_ab = (
        ("search_kb", '{"q":"policy"}', '{"doc":"v1"}'),
        ("verify_rule", '{"id":"r1"}', '{"ok":true}'),
    )
    route_ba = (
        ("verify_rule", '{"id":"r1"}', '{"ok":true}'),
        ("search_kb", '{"q":"policy"}', '{"doc":"v1"}'),
    )
    route_ab_diff_evidence = (
        ("search_kb", '{"q":"policy"}', '{"doc":"v2-changed"}'),
        ("verify_rule", '{"id":"r1"}', '{"ok":true}'),
    )
    route_abc = (
        ("search_kb", '{"q":"policy"}', '{"doc":"v1"}'),
        ("verify_rule", '{"id":"r1"}', '{"ok":true}'),
        ("format_summary", '{"fmt":"md"}', '{"text":"done"}'),
    )

    spans = [
        *_build_two_tool_trace(
            "tr-eq-1", case_id="case-A", tools=route_ab, base_time=base, offset_s=0
        ),
        *_build_two_tool_trace(
            "tr-eq-2", case_id="case-A", tools=route_ab, base_time=base, offset_s=5
        ),
        *_build_two_tool_trace(
            "tr-rev-3", case_id="case-A", tools=route_ba, base_time=base, offset_s=10
        ),
        *_build_two_tool_trace(
            "tr-ev-4",
            case_id="case-A",
            tools=route_ab_diff_evidence,
            base_time=base,
            offset_s=15,
        ),
        *_build_two_tool_trace(
            "tr-3step-5", case_id="case-A", tools=route_abc, base_time=base, offset_s=20
        ),
        *_build_two_tool_trace(
            "tr-caseb-6", case_id="case-B", tools=route_ab, base_time=base, offset_s=25
        ),
        *_build_two_tool_trace(
            "tr-notool-7", case_id="case-C", tools=(), base_time=base, offset_s=30
        ),
    ]

    with open_regional_runner(source_region="us-central1") as runner:
        populate_runner_from_spans(runner, spans)
        runner.load_rows(
            "silver_ref.tools",
            [
                {
                    "tool_name": name,
                    "app_id": "cluster-app",
                    "writes_state": False,
                    "modifies_workspace": False,
                    "executes_code": False,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
                for name in ("search_kb", "verify_rule", "format_summary")
            ],
            append=True,
        )
        by_trace = {
            str(r["trace_id"]): dict(r)
            for r in runner.query(
                "SELECT * FROM `agent_eval.v_step2_trace_equivalence_clusters`"
            ).rows
        }

    assert set(by_trace) == {
        "tr-eq-1",
        "tr-eq-2",
        "tr-rev-3",
        "tr-ev-4",
        "tr-3step-5",
        "tr-caseb-6",
        "tr-notool-7",
    }
    # Identical route + evidence + case collapse into 1 cluster of size 2 with earliest trace as representative.
    assert by_trace["tr-eq-1"]["first_2_tool_route"] == "search_kb:OK -> verify_rule:OK"
    assert by_trace["tr-eq-1"]["tool_route_digest"] == by_trace["tr-eq-2"]["tool_route_digest"]
    assert by_trace["tr-eq-1"]["evidence_digest"] == by_trace["tr-eq-2"]["evidence_digest"]
    assert (
        by_trace["tr-eq-1"]["equivalence_cluster_id"]
        == by_trace["tr-eq-2"]["equivalence_cluster_id"]
    )
    assert int(str(by_trace["tr-eq-1"]["cluster_size"])) == 2
    assert int(str(by_trace["tr-eq-2"]["cluster_size"])) == 2
    assert bool(by_trace["tr-eq-1"]["is_cluster_representative"]) is True
    assert bool(by_trace["tr-eq-2"]["is_cluster_representative"]) is False
    assert by_trace["tr-eq-2"]["representative_trace_id"] == "tr-eq-1"

    # Reversed first-2-step tool order produces a distinct route digest and cluster.
    assert by_trace["tr-rev-3"]["first_2_tool_route"] == "verify_rule:OK -> search_kb:OK"
    assert by_trace["tr-rev-3"]["tool_route_digest"] != by_trace["tr-eq-1"]["tool_route_digest"]
    assert (
        by_trace["tr-rev-3"]["equivalence_cluster_id"]
        != by_trace["tr-eq-1"]["equivalence_cluster_id"]
    )

    # Same route with altered retrieved evidence keeps route digest equal but splits evidence digest and cluster.
    assert by_trace["tr-ev-4"]["tool_route_digest"] == by_trace["tr-eq-1"]["tool_route_digest"]
    assert by_trace["tr-ev-4"]["evidence_digest"] != by_trace["tr-eq-1"]["evidence_digest"]
    assert (
        by_trace["tr-ev-4"]["equivalence_cluster_id"]
        != by_trace["tr-eq-1"]["equivalence_cluster_id"]
    )

    # 3-step trace truncates route signature to ordered first-2 steps while hashing all step evidence.
    assert int(str(by_trace["tr-3step-5"]["tool_step_count"])) == 3
    assert by_trace["tr-3step-5"]["first_2_tool_route"] == "search_kb:OK -> verify_rule:OK"
    assert by_trace["tr-3step-5"]["tool_route_digest"] == by_trace["tr-eq-1"]["tool_route_digest"]
    assert by_trace["tr-3step-5"]["evidence_digest"] != by_trace["tr-eq-1"]["evidence_digest"]

    # Distinct case_id never collapses with case-A; zero-tool trace emits NO_TOOLS.
    assert (
        by_trace["tr-caseb-6"]["equivalence_cluster_id"]
        != by_trace["tr-eq-1"]["equivalence_cluster_id"]
    )
    assert by_trace["tr-notool-7"]["first_2_tool_route"] == "NO_TOOLS"

    # CI_ONLY sweep exposes equivalence clusters, threshold_corridor, and agreement_at_k within budget.
    ci_res = run_ci_only_eval(
        spans,
        max_seconds=30.0,
        include_equivalence_clusters=True,
        corridor_min_mean=0.10,
        corridor_max_std=0.50,
        corridor_min_p05=0.10,
        judge_verdict_samples={"tr-eq-1": [4, 4, 4, 4, 4], "tr-rev-3": [3, 3, 3, 3, 2]},
    )
    clusters = ci_res["equivalence_clusters"]
    assert isinstance(clusters, dict)
    assert int(str(clusters["cluster_count"])) == 6
    assert len(clusters["representative_trace_ids"]) == 6
    assert "tr-eq-1" in clusters["representative_trace_ids"]
    assert "tr-eq-2" not in clusters["representative_trace_ids"]

    corridor = ci_res["threshold_corridor"]
    assert isinstance(corridor, dict)
    assert corridor["passes"] is True
    ag = ci_res["agreement_at_k"]
    assert isinstance(ag, dict)
    assert float(str(ag["min"])) == pytest.approx(0.8**5)


def _build_paired_gate_fixture() -> tuple[list[OTelGenAISpanRecord], list[dict[str, object]]]:
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans: list[OTelGenAISpanRecord] = []
    verdicts: list[dict[str, object]] = []
    specs: tuple[tuple[str, bool | None, int], ...] = (
        ("paired-uncal-app", False, 2_000),
        ("paired-zero-reg-app", False, 2_000),
        ("paired-valid-app", True, 2_000),
        ("paired-unscored-app", None, 2_000),
    )
    for app_id, cand_pass, cand_in_tokens in specs:
        for i in range(6):
            b_tid = f"tr-{app_id}-b-{i:02d}"
            c_tid = f"tr-{app_id}-c-{i:02d}"
            spans.append(
                make_span(
                    b_tid,
                    f"sp-{app_id}-b-{i:02d}",
                    app_id=app_id,
                    input_tokens=4_000,
                    cached_input_tokens=0,
                    output_tokens=400,
                    thinking_tokens=0,
                    offset_s=len(spans),
                    base_time=base,
                    attributes=_BU_ATTRS,
                )
            )
            spans.append(
                make_span(
                    c_tid,
                    f"sp-{app_id}-c-{i:02d}",
                    app_id=app_id,
                    input_tokens=cand_in_tokens,
                    cached_input_tokens=0,
                    output_tokens=200,
                    thinking_tokens=0,
                    offset_s=len(spans),
                    base_time=base,
                    attributes=_BU_ATTRS,
                )
            )
            verdicts.append(
                make_eval_result_row(
                    f"ev-{app_id}-b-{i:02d}",
                    "run-base",
                    b_tid,
                    app_id,
                    passed=True,
                    evaluated_at=(base + timedelta(minutes=1)).isoformat(),
                )
                | {"case_id": f"case-{i:02d}", "variant_id": "baseline"}
            )
            cand_row = make_eval_result_row(
                f"ev-{app_id}-c-{i:02d}",
                "run-cand",
                c_tid,
                app_id,
                passed=True if cand_pass is None else cand_pass,
                evaluated_at=(base + timedelta(minutes=2)).isoformat(),
            ) | {"case_id": f"case-{i:02d}", "variant_id": "candidate"}
            if cand_pass is None:
                cand_row |= {"ordinal_score": None, "binary_pass": None, "judge_status": "REJECTED"}
            verdicts.append(cand_row)
    return spans, verdicts


@pytest.mark.sql_runner
def test_paired_gate_separates_uncalibrated_null_from_calibrated_zero_verified_live_and_hub() -> (
    None
):
    """`v_step3_policy_nfr_gate` separates UNCALIBRATED NULL from calibrated ZERO_VERIFIED_OUTCOMES live and at Hub."""
    spans, verdicts = _build_paired_gate_fixture()

    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(region, spans)
        region.load_rows(
            "silver_internal.unit_entitlements",
            [
                {
                    "principal_email": "full-staging-sa@example.invalid",
                    "business_unit": "operations",
                    "tenant_id": "*",
                }
            ],
            append=True,
        )
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)

        # Leave paired-uncal-app uncalibrated; calibrate the remaining three apps.
        for cal_app in ("paired-zero-reg-app", "paired-valid-app", "paired-unscored-app"):
            seed_sme_confusion(
                region,
                cal_app,
                ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
                sampling_stratum="HEALTHY_POPULATION",
            )

        live_rows = {
            str(r["apphub_application_id"]): mapping_to_paired_gate_summary(r)
            for r in region.query("SELECT * FROM `agent_eval.v_step3_policy_nfr_gate`").rows
        }

        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        hub_rows = {
            str(r["apphub_application_id"]): mapping_to_paired_gate_summary(r)
            for r in hub.query("SELECT * FROM `agent_eval.v_step3_policy_nfr_gate`").rows
        }

    # Uncalibrated regression stays NULL / UNCALIBRATED (never 0).
    uncal = live_rows["paired-uncal-app"]
    assert (uncal.calibration_status, uncal.paired_cpvo_status) == ("UNCALIBRATED", "UNCALIBRATED")
    assert (uncal.baseline_verified_outcomes, uncal.candidate_verified_outcomes) == (None, None)
    assert (uncal.baseline_cpvo_usd, uncal.candidate_cpvo_usd, uncal.cpvo_delta_usd) == (
        None,
        None,
        None,
    )

    # Calibrated regression to 0 verified outcomes surfaces explicit 0 + REGRESSION_TO_ZERO_VERIFIED_OUTCOMES.
    zero_reg = live_rows["paired-zero-reg-app"]
    assert (zero_reg.calibration_status, zero_reg.paired_cpvo_status) == (
        "CALIBRATED",
        "REGRESSION_TO_ZERO_VERIFIED_OUTCOMES",
    )
    assert (zero_reg.baseline_verified_outcomes, zero_reg.candidate_verified_outcomes) == (6, 0)
    assert zero_reg.baseline_cpvo_usd is not None and zero_reg.baseline_cpvo_usd > 0.0
    assert (zero_reg.candidate_cpvo_usd, zero_reg.cpvo_delta_usd) == (None, None)
    assert (zero_reg.baseline_cpvo_status, zero_reg.candidate_cpvo_status) == (
        "VALID",
        "ZERO_VERIFIED_OUTCOMES",
    )
    assert zero_reg.passes_nfr_gate is False

    # Calibrated valid pair computes exact CPVO and negative delta (cheaper candidate).
    valid = live_rows["paired-valid-app"]
    assert (valid.calibration_status, valid.paired_cpvo_status, valid.passes_nfr_gate) == (
        "CALIBRATED",
        "VALID",
        True,
    )
    assert (valid.baseline_verified_outcomes, valid.candidate_verified_outcomes) == (6, 6)
    assert valid.baseline_cpvo_usd is not None and valid.candidate_cpvo_usd is not None
    assert valid.cpvo_delta_usd == pytest.approx(
        valid.candidate_cpvo_usd - valid.baseline_cpvo_usd, abs=1e-12
    )
    assert valid.cpvo_delta_usd is not None and valid.cpvo_delta_usd < 0.0

    # Unscored/REJECTED candidates fail closed to NULL / UNCALIBRATED.
    unscored = live_rows["paired-unscored-app"]
    assert unscored.candidate_verified_outcomes is None
    assert (unscored.candidate_cpvo_status, unscored.paired_cpvo_status) == (
        "UNCALIBRATED",
        "UNCALIBRATED",
    )

    for app_id in (
        "paired-uncal-app",
        "paired-zero-reg-app",
        "paired-valid-app",
        "paired-unscored-app",
    ):
        assert hub_rows[app_id].calibration_status == live_rows[app_id].calibration_status
        assert (
            hub_rows[app_id].baseline_verified_outcomes
            == live_rows[app_id].baseline_verified_outcomes
        )
        assert (
            hub_rows[app_id].candidate_verified_outcomes
            == live_rows[app_id].candidate_verified_outcomes
        )
        assert hub_rows[app_id].baseline_cpvo_status == live_rows[app_id].baseline_cpvo_status
        assert hub_rows[app_id].candidate_cpvo_status == live_rows[app_id].candidate_cpvo_status
        assert hub_rows[app_id].paired_cpvo_status == live_rows[app_id].paired_cpvo_status
        if live_rows[app_id].cpvo_delta_usd is None:
            assert hub_rows[app_id].cpvo_delta_usd is None
        else:
            assert hub_rows[app_id].cpvo_delta_usd == pytest.approx(
                live_rows[app_id].cpvo_delta_usd, abs=1e-12
            )
