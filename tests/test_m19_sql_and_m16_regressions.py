"""M19 rubric separation, NULL-provenance, M16 Silver TVF, and SME merge expiry regression tests."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from bq_eval.core.contract.otel import GenAISpanKind, TracePayloadRecord
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.engine.sme_merge import SmeMergeSqlInput, build_sme_labels_merge_sql
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner, populate_runner_from_spans
from scripts.m16_vertex_otel_probe import (
    build_ingested_cliff_spans_sql,
    load_ingested_cliff_spans,
)
from scripts.run_m16_live_proof import build_sme_candidate_export_sql
from tests.conftest import make_eval_result_row, make_span, seed_sme_confusion
from tests.support import open_regional_runner


@pytest.mark.sql_runner
def test_c1_pass_hat_k_and_frontier_separate_rubrics_invariantly_to_timestamp_order() -> None:
    """`C-1`: independent rubrics emit separate rows and reversing timestamps never flips pass^k."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            f"tr-c1-{i}",
            f"sp-c1-{i}",
            app_id="c1-app",
            offset_s=i,
            attributes={
                "bq_eval.eval_run_id": "run-c1",
                "bq_eval.variant_id": "cand-c1",
                "bq_eval.case_id": "task-0",
            },
            base_time=base,
        )
        for i in range(4)
    ]

    def _run(ts_ground: str, ts_comp: str) -> tuple[dict[str, dict[str, object]], set[str]]:
        verdicts = [
            make_eval_result_row(
                f"ev-{tag}-{i}",
                "run-c1",
                f"tr-c1-{i}",
                "c1-app",
                rubric_id=rid,
                passed=passed,
                evaluated_at=ts,
            )
            for i in range(4)
            for tag, rid, passed, ts in (
                ("g", "groundedness_4pt_v1", True, ts_ground),
                ("c", "completeness_4pt_v1", False, ts_comp),
            )
        ] + [
            # Mixed NULL eval_run_id verdict on a non-NULL run must not duplicate base_traces.
            make_eval_result_row(
                "ev-g-null-run",
                "run-c1",
                "tr-c1-0",
                "c1-app",
                rubric_id="groundedness_4pt_v1",
                passed=True,
                evaluated_at=ts_ground,
            )
            | {"eval_run_id": None}
        ]
        with open_regional_runner(source_region="us-central1") as runner:
            populate_runner_from_spans(runner, spans)
            runner.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
            phk = {
                str(r["rubric_id"]): dict(r)
                for r in runner.query(
                    "SELECT rubric_id, total_trials, raw_pass_hat_1, pass_hat_1 "
                    "FROM `agent_eval.v_pass_hat_k` WHERE apphub_application_id = 'c1-app'"
                ).rows
            }
            fr_rubrics = {
                str(r["rubric_id"])
                for r in runner.query(
                    "SELECT rubric_id FROM `agent_eval.v_march_of_nines_frontier` "
                    "WHERE apphub_application_id = 'c1-app'"
                ).rows
            }
            return phk, fr_rubrics

    phk_a, fr_a = _run("2026-11-25T10:05:00+00:00", "2026-11-25T10:06:00+00:00")
    phk_b, fr_b = _run("2026-11-25T10:06:00+00:00", "2026-11-25T10:05:00+00:00")
    assert set(phk_a) == fr_a == fr_b == {"groundedness_4pt_v1", "completeness_4pt_v1"}
    for phk in (phk_a, phk_b):
        assert phk["groundedness_4pt_v1"]["pass_hat_1"] is None
        assert int(str(phk["groundedness_4pt_v1"]["total_trials"])) == 4
        assert float(str(phk["groundedness_4pt_v1"]["raw_pass_hat_1"])) == pytest.approx(1.0)
        assert float(str(phk["completeness_4pt_v1"]["raw_pass_hat_1"])) == pytest.approx(0.0)


@pytest.mark.sql_runner
def test_m19_null_provenance_fails_closed_and_frontier_blocks_stale_snapshot() -> None:
    """NULL/blank provenance fails closed in Step 3, `v_pass_hat_k`, and `v_march_of_nines_frontier`."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            f"tr-np-{i:02d}",
            f"sp-np-{i:02d}",
            app_id="np-app",
            offset_s=i,
            attributes={
                "bq_eval.eval_run_id": "run-null-prov" if i < 6 else "run-cal-ok",
                "bq_eval.variant_id": "cand-np" if i < 6 else "cand-ok",
                "bq_eval.case_id": f"case-{i % 6}",
            },
            base_time=base,
        )
        for i in range(12)
    ]
    verdicts = [
        make_eval_result_row(
            f"ev-np-{i:02d}",
            "run-null-prov",
            f"tr-np-{i:02d}",
            "np-app",
            sampling_stratum="HEALTHY_POPULATION",
            passed=True,
            judge_model_snapshot_id="gemini-3.8-flash-001" if i == 0 else None,
            judge_prompt_sha256="test-prompt-sha256-v1" if i == 0 else "",
            evaluated_at="2026-11-25T10:05:00+00:00",
        )
        | {"case_id": f"case-{i}"}
        for i in range(6)
    ] + [
        make_eval_result_row(
            f"ev-ok-{i:02d}",
            "run-cal-ok",
            f"tr-np-{i:02d}",
            "np-app",
            sampling_stratum="HEALTHY_POPULATION",
            passed=True,
            judge_model_snapshot_id="gemini-3.8-flash-001",
            evaluated_at="2026-11-25T10:10:00+00:00",
        )
        | {"case_id": f"case-{i % 6}"}
        for i in range(12)
    ]
    with open_regional_runner(source_region="us-central1") as runner:
        populate_runner_from_spans(runner, spans)
        runner.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(
            runner,
            "np-app",
            ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
            sampling_stratum="HEALTHY_POPULATION",
        )
        runs = {
            str(r["eval_run_id"]): dict(r)
            for r in runner.query(
                "SELECT eval_run_id, verified_outcome_rate FROM `agent_eval.v_step3_eval_runs` "
                "WHERE apphub_application_id = 'np-app'"
            ).rows
        }
        assert runs["run-null-prov"]["verified_outcome_rate"] is None
        assert float(str(runs["run-cal-ok"]["verified_outcome_rate"])) == pytest.approx(1.0)

        phk = {
            str(r["eval_run_id"]): dict(r)
            for r in runner.query(
                "SELECT eval_run_id, total_trials, pass_hat_1, is_calibrated "
                "FROM `agent_eval.v_pass_hat_k` WHERE apphub_application_id = 'np-app'"
            ).rows
        }
        assert phk["run-null-prov"]["pass_hat_1"] is None
        assert int(str(phk["run-null-prov"]["is_calibrated"])) == 0
        assert int(str(phk["run-null-prov"]["total_trials"])) == 6

        frontier = {
            str(r["eval_run_id"]): dict(r)
            for r in runner.query(
                "SELECT eval_run_id, nines_lb, calibrated_pass_rate "
                "FROM `agent_eval.v_march_of_nines_frontier` WHERE apphub_application_id = 'np-app'"
            ).rows
        }
        assert frontier["run-null-prov"]["nines_lb"] is None
        assert frontier["run-null-prov"]["calibrated_pass_rate"] is None


@pytest.mark.sql_runner
def test_m16_proof_queries_execute_against_silver_tvfs_offline() -> None:
    """`T-5`: M16 SME export and cliff-span loader query Silver TVFs (never retired `otel_spans`)."""
    sme_sql = build_sme_candidate_export_sql("showcase-project", "agent_eval", limit=10)
    cliff_sql = build_ingested_cliff_spans_sql("showcase-project")
    assert "otel_spans" not in sme_sql and "trace_payloads`(" in sme_sql
    assert "otel_spans" not in cliff_sql and "model_calls`(" in cliff_sql

    base = datetime(2026, 11, 21, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            f"tr-cliff-{tag}",
            f"sp-cliff-{tag}",
            span_name="invoke_agent",
            span_kind=GenAISpanKind.INVOKE_AGENT,
            app_id="cliff-benchmark-app",
            service_name="cliff-benchmark-svc",
            agent_name="cliff-underwriting-agent",
            model_name="gemini-3.8-flash",
            input_tokens=in_tok,
            cached_input_tokens=0,
            output_tokens=40,
            thinking_tokens=0,
            outcome_id=f"out-{tag}",
            source_mode=mode,
            offset_s=off,
            base_time=base,
        )
        for tag, in_tok, mode, off in (
            ("short", 1_200, "SINGLE_MODEL_SHORT", 0),
            ("long", 210_000, "SINGLE_MODEL_LONG", 5),
        )
    ]
    payloads = [
        TracePayloadRecord(
            trace_id="tr-cliff-short",
            apphub_application_id="cliff-benchmark-app",
            ingested_at=base,
            user_prompt="Check dossier 1",
            retrieved_context="DSCR 1.40x",
            final_response="PASS",
        )
    ]
    verdicts = [
        make_eval_result_row(
            "ev-cliff-short",
            "run-m16",
            "tr-cliff-short",
            "cliff-benchmark-app",
            passed=True,
            evaluated_at="2026-11-21T10:05:00+00:00",
        )
    ]
    cfg = RunnerConfig(
        current_date_utc="2026-11-21",
        current_timestamp_utc="2026-11-21T12:00:00+00:00",
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        populate_runner_from_spans(runner, spans, payloads=payloads)
        runner.load_rows("agent_eval_internal.eval_results", verdicts, append=True)

        def _exec(sql: str) -> list[dict[str, object]]:
            return [dict(r) for r in runner.query(sql).rows]

        sme_rows = _exec(sme_sql)
        assert [r["trace_id"] for r in sme_rows] == ["tr-cliff-short"]
        assert sme_rows[0]["user_prompt"] == "Check dossier 1"
        assert sme_rows[0]["final_response"] == "PASS"

        short_spans, long_spans = load_ingested_cliff_spans(
            "showcase-project", "agent_eval", runner=_exec
        )
        assert [s.trace_id for s in short_spans] == ["tr-cliff-short"]
        assert [s.trace_id for s in long_spans] == ["tr-cliff-long"]
        assert short_spans[0].input_tokens == 1_200
        assert long_spans[0].input_tokens == 210_000


@pytest.mark.unit
def test_sme_merge_sql_clamps_insert_expiry_and_rejects_empty_traces() -> None:
    """`build_sme_labels_merge_sql` clamps expiry to the earliest date on INSERT and rejects empty batches."""
    sql = build_sme_labels_merge_sql(
        SmeMergeSqlInput(
            project_id="demo-proj",
            dataset_id="agent_eval",
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            cases_map={
                "tr-1": {
                    "apphub_application_id": "app-1",
                    "judge_ordinal_score": 4,
                    "validation_expiry_date": "2028-09-01",
                }
            },
            scores_a={"tr-1": 4},
            scores_b={"tr-1": 4},
            ordered_traces=("tr-1",),
            sealed_validation_expiry_date="2027-01-30",
            validation_expiry_date="2029-01-01",
        )
    )
    assert "DATE '2027-01-30' AS validation_expiry_date" in sql
    with pytest.raises(ValueError, match="ordered_traces"):
        build_sme_labels_merge_sql(
            SmeMergeSqlInput(
                project_id="demo-proj",
                dataset_id="agent_eval",
                rubric_id="groundedness_4pt_v1",
                passing_score=3,
                rater_a_id="alice_sme",
                rater_b_id="bob_sme",
                cases_map={},
                scores_a={},
                scores_b={},
                ordered_traces=(),
            )
        )
