"""Targeted unit and SQLite runner parity tests for CPVO, NFR fail-closed, context pin, and nines frontier."""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from datetime import timedelta

import pytest

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix
from bq_eval.finops.contract.results import ModelOption
from bq_eval.finops.engine.spend import compute_nines_lb, compute_pareto_frontier
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.eval_adapter import run_ci_only_eval
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import make_eval_result_row, make_span, make_tool_span, seed_sme_confusion
from tests.support import (
    BASE_TIME,
    CALIBRATING_LABELS,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)

_BU_ATTRS: dict[str, object] = {
    "gcp.apphub.business_unit": "operations",
    "bq_eval.tenant_id": "tenant-ops",
}


def _close_outcome_event(
    event_id: str,
    outcome_id: str,
    trace_id: str,
    *,
    status: str = "succeeded",
) -> dict[str, object]:
    return {
        "event_id": event_id,
        "event_time": "2026-11-25T10:05:00+00:00",
        "event_type": "outcome.closed",
        "source_system": "core_ledger",
        "outcome_id": outcome_id,
        "trace_id": trace_id,
        "payload_json": json.dumps(
            {
                "outcome_status": status,
                "evaluation_score_label": "verified" if status == "succeeded" else "failed",
            }
        ),
    }


def _seed_calibrated_outcomes_region(region: OfflineSqlRunner) -> None:
    spans: list[OTelGenAISpanRecord] = []
    verdicts: list[dict[str, object]] = []
    events: list[dict[str, object]] = []

    for app_id, tag, out_statuses in (
        ("cpvo-valid-app", "valid", ("succeeded", "failed")),
        ("cpvo-zero-app", "zero", ("failed", "failed")),
        ("cpvo-uncal-app", "uncal", ("succeeded",)),
    ):
        for i in range(10):
            oid = f"out-{tag}-{i % len(out_statuses)}"
            tid = f"tr-{tag}-{i:02d}"
            spans.append(
                make_span(
                    tid,
                    f"sp-{tag}-{i:02d}",
                    app_id=app_id,
                    outcome_id=oid,
                    outcome_owner=app_id,
                    skill_id="skill-cpvo",
                    skill_version="2.0.0",
                    offset_s=len(spans),
                    attributes=_BU_ATTRS,
                    base_time=BASE_TIME,
                )
            )
            verdicts.append(
                make_eval_result_row(
                    f"ev-{tag}-{i:02d}",
                    f"run-{tag}",
                    tid,
                    app_id,
                    passed=True,
                    evaluated_at="2026-11-25T10:06:00+00:00",
                )
            )
            if i < len(out_statuses):
                events.append(
                    _close_outcome_event(
                        f"ev-close-{tag}-{i}",
                        oid,
                        tid,
                        status=out_statuses[i],
                    )
                )

    bq_jobs = [
        BqQueryCostRow(
            job_id="job-cpvo-valid",
            apphub_application_id="cpvo-valid-app",
            outcome_id="out-valid-0",
            total_bytes_billed=1024**3,
            total_slot_ms=250,
            pricing_mode="on_demand",
            query_cost_usd=0.12,
        )
    ]
    populate_runner_from_spans(region, spans, bq_query_jobs=bq_jobs)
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
    region.load_rows("silver_internal.workflow_events_sor", events, append=True)
    region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
    for app_id in ("cpvo-valid-app", "cpvo-zero-app"):
        seed_sme_confusion(
            region,
            app_id,
            CALIBRATING_LABELS,
            sampling_stratum="HEALTHY_POPULATION",
        )


@pytest.mark.sql_runner
def test_cpvo_status_and_canonical_outcome_grain_across_regional_and_hub() -> None:
    """CPVO views distinguish VALID, ZERO_VERIFIED_OUTCOMES, and UNCALIBRATED cleanly across live and Hub."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_calibrated_outcomes_region(region)
        live_cpvo = {
            str(r["apphub_application_id"]): dict(r)
            for r in region.query(
                "SELECT * FROM `agent_eval.v_enterprise_cost_per_verified_outcome`"
            ).rows
        }
        compat_cpvo = {
            str(r["apphub_application_id"]): dict(r)
            for r in region.query("SELECT * FROM `agent_eval.v_cost_per_verified_outcome`").rows
        }
        skill_cpvo = {
            str(r["apphub_application_id"]): dict(r)
            for r in region.query("SELECT * FROM `agent_eval.v_skill_lineage_roi`").rows
        }
        live_sum = {
            str(r["apphub_application_id"]): dict(r)
            for r in region.query("SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary`").rows
        }

        assert live_cpvo["cpvo-valid-app"]["cpvo_status"] == "VALID"
        assert compat_cpvo["cpvo-valid-app"]["cpvo_status"] == "VALID"
        assert float(
            str(live_cpvo["cpvo-valid-app"]["cost_per_verified_outcome_usd"])
        ) == pytest.approx(
            float(str(live_cpvo["cpvo-valid-app"]["total_cost_with_infra_usd"])), abs=1e-12
        )
        assert float(
            str(live_cpvo["cpvo-valid-app"]["ai_cost_per_verified_outcome_usd"])
        ) == pytest.approx(float(str(live_cpvo["cpvo-valid-app"]["total_ai_cost_usd"])), abs=1e-12)
        assert float(str(skill_cpvo["cpvo-valid-app"]["bq_query_cost_usd"])) == pytest.approx(
            0.12, abs=1e-12
        )
        assert skill_cpvo["cpvo-valid-app"]["cpvo_status"] == "VALID"
        assert float(
            str(skill_cpvo["cpvo-valid-app"]["cost_per_verified_outcome_usd"])
        ) == pytest.approx(
            float(str(live_cpvo["cpvo-valid-app"]["cost_per_verified_outcome_usd"])), abs=1e-12
        )
        assert live_sum["cpvo-valid-app"]["cpvo_status"] == "VALID"
        assert float(
            str(live_sum["cpvo-valid-app"]["cost_per_verified_outcome_usd"])
        ) == pytest.approx(
            float(str(live_cpvo["cpvo-valid-app"]["cost_per_verified_outcome_usd"])), abs=1e-12
        )
        assert float(
            str(live_sum["cpvo-valid-app"]["ai_cost_per_verified_outcome_usd"])
        ) == pytest.approx(
            float(str(live_cpvo["cpvo-valid-app"]["ai_cost_per_verified_outcome_usd"])), abs=1e-12
        )

        assert int(str(live_cpvo["cpvo-zero-app"]["verified_outcomes"])) == 0
        assert live_cpvo["cpvo-zero-app"]["cpvo_status"] == "ZERO_VERIFIED_OUTCOMES"
        assert live_cpvo["cpvo-zero-app"]["cost_per_verified_outcome_usd"] is None
        assert live_cpvo["cpvo-zero-app"]["ai_cost_per_verified_outcome_usd"] is None
        assert live_sum["cpvo-zero-app"]["cpvo_status"] == "ZERO_VERIFIED_OUTCOMES"
        assert live_sum["cpvo-zero-app"]["cost_per_verified_outcome_usd"] is None

        assert live_cpvo["cpvo-uncal-app"]["verified_outcomes"] is None
        assert live_cpvo["cpvo-uncal-app"]["cpvo_status"] == "UNCALIBRATED"
        assert live_cpvo["cpvo-uncal-app"]["cost_per_verified_outcome_usd"] is None
        assert live_sum["cpvo-uncal-app"]["cpvo_status"] == "UNCALIBRATED"
        assert live_sum["cpvo-uncal-app"]["cost_per_verified_outcome_usd"] is None

        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        hub_cpvo = {
            str(r["apphub_application_id"]): dict(r)
            for r in hub.query("SELECT * FROM `agent_eval.v_hub_cost_per_verified_outcome`").rows
        }
        hub_sum = {
            str(r["apphub_application_id"]): dict(r)
            for r in hub.query("SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary`").rows
        }

    for app_id in ("cpvo-valid-app", "cpvo-zero-app", "cpvo-uncal-app"):
        assert hub_cpvo[app_id]["cpvo_status"] == live_cpvo[app_id]["cpvo_status"]
        assert hub_sum[app_id]["cpvo_status"] == live_sum[app_id]["cpvo_status"]
    assert float(str(hub_cpvo["cpvo-valid-app"]["cost_per_verified_outcome_usd"])) == pytest.approx(
        float(str(live_cpvo["cpvo-valid-app"]["cost_per_verified_outcome_usd"])), abs=1e-12
    )


@pytest.mark.sql_runner
def test_nfr_gate_fails_closed_on_zero_baseline_passes_and_surfaces_attribution_live_and_hub() -> (
    None
):
    """Zero baseline passing traces fail closed; tokens, cost, loops, retries, and cliff surface live & Hub."""
    spans = [
        make_span(
            "tr-nfr-base",
            "sp-nfr-base",
            app_id="nfr-attrib-app",
            input_tokens=4_000,
            cached_input_tokens=1_000,
            output_tokens=200,
            thinking_tokens=50,
            offset_s=0,
            attributes=_BU_ATTRS,
            base_time=BASE_TIME,
        ),
        make_span(
            "tr-nfr-cand",
            "sp-nfr-cand-root",
            app_id="nfr-attrib-app",
            agent_name="nfr-agent",
            status_code="ERROR",
            input_tokens=1_000,
            cached_input_tokens=0,
            output_tokens=100,
            thinking_tokens=0,
            http_status_code=429,
            offset_s=10,
            attributes={**_BU_ATTRS, "error.type": "RATE_LIMIT"},
            base_time=BASE_TIME,
        ),
        make_span(
            "tr-nfr-cand",
            "sp-nfr-cand-retry",
            parent_span_id="sp-nfr-cand-root",
            app_id="nfr-attrib-app",
            agent_name="nfr-agent",
            input_tokens=205_000,
            cached_input_tokens=50_000,
            output_tokens=800,
            thinking_tokens=300,
            offset_s=12,
            attributes=_BU_ATTRS,
            base_time=BASE_TIME,
        ),
        *[
            make_tool_span(
                "tr-nfr-cand",
                f"sp-nfr-tool-{i}",
                "sp-nfr-cand-root",
                app_id="nfr-attrib-app",
                tool_name="lookup_policy",
                offset_ms=13_000 + i * 100,
                attributes={**_BU_ATTRS, "gen_ai.tool.call.arguments": '{"id":"p-1"}'},
                base_time=BASE_TIME,
            )
            for i in range(2)
        ],
    ]
    verdicts = [
        {
            **make_eval_result_row(
                "ev-zb-base",
                "run-zb-0",
                "tr-zb-0",
                "nfr-zero-base-app",
                passed=False,
                evaluated_at="2026-11-25T10:02:00+00:00",
            ),
            "case_id": "case-zb-1",
        },
        {
            **make_eval_result_row(
                "ev-zb-cand",
                "run-zb-1",
                "tr-zb-1",
                "nfr-zero-base-app",
                passed=True,
                evaluated_at="2026-11-25T10:04:00+00:00",
            ),
            "case_id": "case-zb-1",
        },
        {
            **make_eval_result_row(
                "ev-aa-base",
                "run-aa-0",
                "tr-aa-0",
                "nfr-all-amended-app",
                passed=True,
                evaluated_at="2026-11-25T10:02:00+00:00",
            ),
            "case_id": "case-aa-1",
            "policy_sha256": "p1",
            "target_clause_id": "c_01",
        },
        {
            **make_eval_result_row(
                "ev-aa-cand",
                "run-aa-1",
                "tr-aa-1",
                "nfr-all-amended-app",
                passed=False,
                evaluated_at="2026-11-25T10:04:00+00:00",
            ),
            "case_id": "case-aa-1",
            "policy_sha256": "p2",
            "amended_clause_ids": "c_01",
            "target_clause_id": "c_01",
        },
        {
            **make_eval_result_row(
                "ev-at-base",
                "run-at-0",
                "tr-nfr-base",
                "nfr-attrib-app",
                passed=True,
                evaluated_at="2026-11-25T10:02:00+00:00",
            ),
            "case_id": "case-at-1",
        },
        {
            **make_eval_result_row(
                "ev-at-cand",
                "run-at-1",
                "tr-nfr-cand",
                "nfr-attrib-app",
                passed=True,
                evaluated_at="2026-11-25T10:04:00+00:00",
            ),
            "case_id": "case-at-1",
        },
    ]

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
        region.load_rows(
            "silver_ref.tools",
            [
                {
                    "tool_name": "lookup_policy",
                    "app_id": "nfr-attrib-app",
                    "writes_state": False,
                    "modifies_workspace": False,
                    "executes_code": False,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
            ],
            append=True,
        )
        region.conn.execute(
            "UPDATE agent_eval__workload_thresholds "
            "SET max_repeated_tool_calls = 3 WHERE apphub_application_id = 'nfr-attrib-app'"
        )
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)

        live_nfr = {
            str(r["apphub_application_id"]): dict(r)
            for r in region.query("SELECT * FROM `agent_eval.v_step3_policy_nfr_gate`").rows
        }
        assert int(str(live_nfr["nfr-zero-base-app"]["baseline_passing_traces"])) == 0
        assert live_nfr["nfr-zero-base-app"]["unamended_nfr"] is None
        assert bool(live_nfr["nfr-zero-base-app"]["passes_nfr_gate"]) is False

        assert int(str(live_nfr["nfr-all-amended-app"]["baseline_passing_traces"])) == 1
        assert live_nfr["nfr-all-amended-app"]["unamended_nfr"] is None
        assert bool(live_nfr["nfr-all-amended-app"]["passes_nfr_gate"]) is False

        attr = live_nfr["nfr-attrib-app"]
        assert bool(attr["passes_nfr_gate"]) is True
        assert int(str(attr["agent_input_tokens"])) == 206_000
        assert int(str(attr["agent_output_tokens"])) == 900
        assert int(str(attr["agent_thinking_tokens"])) == 300
        assert int(str(attr["agent_total_tokens"])) == 207_200
        assert float(str(attr["span_cost_usd"])) > 0.0
        assert int(str(attr["repeated_tool_call_count"])) == 1
        assert int(str(attr["caller_retry_count"])) == 1
        assert bool(attr["hit_long_context_cliff"]) is True
        assert int(str(attr["long_context_cliff_traces"])) == 1

        paired_row = region.query(
            "SELECT * FROM `agent_eval.v_step3_paired_run_comparison` "
            "WHERE apphub_application_id = 'nfr-attrib-app'"
        ).rows[0]
        assert int(str(paired_row["repeated_tool_call_count"])) == 1
        assert int(str(paired_row["caller_retry_count"])) == 1
        assert bool(paired_row["hit_long_context_cliff"]) is True

        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        hub_nfr = {
            str(r["apphub_application_id"]): dict(r)
            for r in hub.query("SELECT * FROM `agent_eval.v_step3_policy_nfr_gate`").rows
        }

    assert bool(hub_nfr["nfr-zero-base-app"]["passes_nfr_gate"]) is False
    assert hub_nfr["nfr-zero-base-app"]["unamended_nfr"] is None
    hub_attr = hub_nfr["nfr-attrib-app"]
    assert int(str(hub_attr["repeated_tool_call_count"])) == 1
    assert int(str(hub_attr["caller_retry_count"])) == 1
    assert bool(hub_attr["hit_long_context_cliff"]) is True
    assert float(str(hub_attr["span_cost_usd"])) == pytest.approx(
        float(str(attr["span_cost_usd"])), abs=1e-12
    )


@pytest.mark.sql_runner
def test_context_layer_sha256_drift_trips_stale_calibration_live_and_hub() -> None:
    """`context_layer_sha256` / `ontology_version` mismatch, mixed digests, or unpinned SME trip STALE_CALIBRATION."""
    spans: list[OTelGenAISpanRecord] = []
    verdicts: list[dict[str, object]] = []
    ctx_cases: tuple[tuple[str, str, Callable[[int], dict[str, object]]], ...] = (
        ("ctx-match-app", "cm", lambda _i: {"bq_eval.context_layer_sha256": "ctx-v1"}),
        ("ctx-drift-app", "cd", lambda _i: {"bq_eval.ontology_version": "ont-v2"}),
        (
            "ctx-mixed-app",
            "cx",
            lambda i: {"bq_eval.context_layer_sha256": "ctx-v1" if i < 6 else "ctx-v2"},
        ),
        ("ctx-unpinned-app", "cu", lambda _i: {"bq_eval.context_layer_sha256": "ctx-v1"}),
    )
    for app_id, tag, attr_fn in ctx_cases:
        for i in range(12):
            tid = f"tr-{tag}-{i:02d}"
            spans.append(
                make_span(
                    tid,
                    f"sp-{tag}-{i:02d}",
                    app_id=app_id,
                    offset_s=len(spans),
                    attributes={**_BU_ATTRS, **attr_fn(i)},
                    base_time=BASE_TIME,
                )
            )
            verdicts.append(
                make_eval_result_row(
                    f"ev-{tag}-{i:02d}",
                    f"run-{tag}",
                    tid,
                    app_id,
                    evaluated_at="2026-11-25T10:06:00+00:00",
                )
            )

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
        for app_id, ctx_pin in (
            ("ctx-match-app", "ctx-v1"),
            ("ctx-drift-app", "ont-v1"),
            ("ctx-mixed-app", "ctx-v1"),
            ("ctx-unpinned-app", None),
        ):
            seed_sme_confusion(
                region,
                app_id,
                CALIBRATING_LABELS,
                sampling_stratum="HEALTHY_POPULATION",
            )
            if ctx_pin is not None:
                region.conn.execute(
                    "UPDATE agent_eval__sme_labels SET context_layer_sha256 = ? "
                    "WHERE apphub_application_id = ?",
                    (ctx_pin, app_id),
                )

        live_statuses = {
            str(r["apphub_application_id"]): (
                str(r["calibration_status"]),
                r["calibrated_pass_rate"],
            )
            for r in region.query(
                "SELECT apphub_application_id, calibration_status, calibrated_pass_rate "
                "FROM `agent_eval.v_agent_eval_and_finops_summary`"
            ).rows
        }
        assert live_statuses["ctx-match-app"][0] == "CALIBRATED"
        assert live_statuses["ctx-match-app"][1] is not None
        for stale in ("ctx-drift-app", "ctx-mixed-app", "ctx-unpinned-app"):
            assert live_statuses[stale] == ("STALE_CALIBRATION", None), stale

        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        hub_statuses = {
            str(r["apphub_application_id"]): (
                str(r["calibration_status"]),
                r["calibrated_pass_rate"],
            )
            for r in hub.query(
                "SELECT apphub_application_id, calibration_status, calibrated_pass_rate "
                "FROM `agent_eval.v_agent_eval_and_finops_summary`"
            ).rows
        }

    assert hub_statuses["ctx-match-app"][0] == "CALIBRATED"
    for stale in ("ctx-drift-app", "ctx-mixed-app", "ctx-unpinned-app"):
        assert hub_statuses[stale] == ("STALE_CALIBRATION", None), stale


@pytest.mark.unit
def test_finops_pareto_calibrated_ci_autonomy_nines_lb_and_marginal_cost() -> None:
    """`compute_pareto_frontier` ranks on `calibrated_ci_95_lower`, fails closed when missing, and computes Nines_LB + MCpN."""
    missing_ci = ModelOption(
        config_id="uncal-point",
        model_name="gemini-3.5-flash-lite",
        rule0_pass_rate=0.99,
        fabrication_rate=0.0,
        calibrated_pass_rate=0.96,
        cost_per_verified_outcome_usd=0.001,
        p95_latency_ms=400.0,
        autonomy_tier="L2_HITL",
    )
    wide_ci = ModelOption(
        config_id="wide-noisy",
        model_name="gemini-3.8-flash",
        rule0_pass_rate=0.99,
        rule0_ci_lower=0.96,
        fabrication_rate=0.0,
        calibrated_pass_rate=0.95,
        calibrated_ci_95_lower=0.82,
        cost_per_verified_outcome_usd=0.0020,
        p95_latency_ms=800.0,
        autonomy_tier="L3_HOTL",
    )
    tight_ci = ModelOption(
        config_id="tight-frontier",
        model_name="gemini-4-argon",
        rule0_pass_rate=0.99,
        rule0_ci_lower=0.985,
        fabrication_rate=0.0,
        calibrated_pass_rate=0.92,
        calibrated_ci_95_lower=0.90,
        cost_per_verified_outcome_usd=0.0050,
        p95_latency_ms=800.0,
        autonomy_tier="L4_BOUNDED",
    )
    dominated_wide = ModelOption(
        config_id="dominated-same-cost",
        model_name="gemini-3.8-flash",
        rule0_pass_rate=0.99,
        rule0_ci_lower=0.96,
        fabrication_rate=0.0,
        calibrated_pass_rate=0.96,
        calibrated_ci_95_lower=0.81,
        cost_per_verified_outcome_usd=0.0050,
        p95_latency_ms=900.0,
        autonomy_tier="L4_BOUNDED",
    )

    res = compute_pareto_frontier(
        [missing_ci, wide_ci, tight_ci, dominated_wide],
        require_calibrated_ci=True,
    )
    assert [opt.config_id for opt in res.disqualified_options] == ["uncal-point"]
    assert {opt.config_id for opt in res.pareto_frontier} == {"wide-noisy", "tight-frontier"}

    expected_wide_nines = compute_nines_lb(0.96, 0.82)
    expected_tight_nines = -math.log10(1.0 - 0.985 * 0.90)
    assert res.nines_lb_by_config["wide-noisy"] == pytest.approx(expected_wide_nines, abs=1e-12)
    assert res.nines_lb_by_config["tight-frontier"] == pytest.approx(
        expected_tight_nines, abs=1e-12
    )
    assert res.marginal_cost_per_nine_by_config["wide-noisy"] is None
    assert res.marginal_cost_per_nine_by_config["tight-frontier"] == pytest.approx(
        (0.0050 - 0.0020) / (expected_tight_nines - expected_wide_nines), abs=1e-12
    )
    assert res.pareto_frontier[1].autonomy_tier == "L4_BOUNDED"

    # Legacy require_calibrated_ci=False keeps point ranking compatibility without fabricating nines_lb.
    uncal_res = compute_pareto_frontier([missing_ci, wide_ci], require_calibrated_ci=False)
    missing_out = next(o for o in uncal_res.eligible_options if o.config_id == "uncal-point")
    assert missing_out.nines_lb is None
    assert missing_out.marginal_cost_per_nine_usd is None
    assert "uncal-point" not in uncal_res.nines_lb_by_config
    assert compute_nines_lb(1.0, 1.0) == pytest.approx(6.0, abs=1e-12)


@pytest.mark.sql_runner
def test_ci_only_pareto_pass_hat_k_and_march_of_nines_frontier_sql_views() -> None:
    """Optimizer penalizes cliff/loop/cost, `v_pass_hat_k` matches combinatorial pass^3, and Nines frontier matches Python."""
    spans: list[OTelGenAISpanRecord] = []
    verdicts: list[dict[str, object]] = []
    base = BASE_TIME

    for task_idx in range(2):
        for trial_idx in range(4):
            tid_clean = f"tr-pht-clean-{task_idx}-{trial_idx}"
            spans.append(
                make_span(
                    tid_clean,
                    f"sp-pht-clean-{task_idx}-{trial_idx}",
                    app_id="nines-sql-app",
                    input_tokens=4_000,
                    cached_input_tokens=3_200,
                    output_tokens=200,
                    thinking_tokens=0,
                    offset_s=len(spans),
                    attributes={
                        "bq_eval.eval_run_id": "run-nines-1",
                        "bq_eval.variant_id": "cand-clean",
                        "bq_eval.case_id": f"task-{task_idx}",
                    },
                    base_time=base,
                )
            )
            verdicts.append(
                make_eval_result_row(
                    f"ev-clean-{task_idx}-{trial_idx}",
                    "run-nines-1",
                    tid_clean,
                    "nines-sql-app",
                    passed=(task_idx == 0 or trial_idx < 2),
                    evaluated_at="2026-11-25T10:06:00+00:00",
                )
            )
            tid_cliff = f"tr-pht-cliff-{task_idx}-{trial_idx}"
            spans.append(
                make_span(
                    tid_cliff,
                    f"sp-pht-cliff-{task_idx}-{trial_idx}",
                    app_id="nines-sql-app",
                    input_tokens=220_000,
                    cached_input_tokens=0,
                    output_tokens=2_000,
                    thinking_tokens=0,
                    offset_s=len(spans),
                    attributes={
                        "bq_eval.eval_run_id": "run-nines-1",
                        "bq_eval.variant_id": "cand-cliff",
                        "bq_eval.case_id": f"task-{task_idx}",
                    },
                    base_time=base,
                )
            )
            verdicts.append(
                make_eval_result_row(
                    f"ev-cliff-{task_idx}-{trial_idx}",
                    "run-nines-1",
                    tid_cliff,
                    "nines-sql-app",
                    passed=True,
                    evaluated_at="2026-11-25T10:06:00+00:00",
                )
            )

    spans.append(
        make_span(
            "tr-unpriced-opt",
            "sp-unpriced-opt",
            app_id="nines-sql-app",
            model_name="mystery-unpriced-sku",
            input_tokens=1_000,
            cached_input_tokens=0,
            output_tokens=100,
            offset_s=len(spans),
            attributes={
                "bq_eval.eval_run_id": "run-nines-1",
                "bq_eval.variant_id": "cand-unpriced",
                "bq_eval.case_id": "task-0",
            },
            base_time=base,
        )
    )
    for k in range(5):
        tid_other = f"tr-other-run-{k}"
        spans.append(
            make_span(
                tid_other,
                f"sp-other-run-{k}",
                app_id="nines-sql-app",
                input_tokens=1_000,
                cached_input_tokens=900,
                output_tokens=10,
                thinking_tokens=0,
                offset_s=len(spans),
                attributes={
                    "bq_eval.eval_run_id": "run-nines-2",
                    "bq_eval.variant_id": "cand-other-run",
                },
                base_time=base,
            )
        )
        verdicts.append(
            make_eval_result_row(
                f"ev-other-{k}",
                "run-nines-2",
                tid_other,
                "nines-sql-app",
                passed=True,
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
        )

    ci_out = run_ci_only_eval(spans, max_seconds=30.0)
    cands_raw = ci_out["candidates"]
    assert isinstance(cands_raw, list)
    ci_by_cand = {str(r["candidate_id"]): r for r in cands_raw}
    assert float(str(ci_by_cand["cand-clean"]["ci_only_pareto_score"])) > float(
        str(ci_by_cand["cand-cliff"]["ci_only_pareto_score"])
    )
    assert ci_by_cand["cand-unpriced"]["ci_only_pareto_score"] is None

    with open_regional_runner(source_region="us-central1") as runner:
        populate_runner_from_spans(runner, spans)
        runner.load_rows(
            "agent_eval.workload_thresholds",
            [
                {
                    "apphub_application_id": "nines-sql-app",
                    "sla_latency_ms": 5000.0,
                    "autonomy_tier": "BOUNDED_AUTONOMOUS",
                    "updated_at": (base + timedelta(minutes=1)).isoformat(),
                }
            ],
            append=True,
        )
        runner.load_rows("agent_eval_internal.eval_results", verdicts, append=True)

        pass_hat_by_cand = {
            str(r["candidate_id"]): dict(r)
            for r in runner.query("SELECT * FROM `agent_eval.v_pass_hat_k`").rows
        }
        clean_phk = pass_hat_by_cand["cand-clean"]
        assert int(str(clean_phk["distinct_tasks"])) == 2
        assert int(str(clean_phk["min_trials_per_task"])) == 4
        assert float(str(clean_phk["pass_hat_1"])) == pytest.approx(0.75, abs=1e-12)
        assert float(str(clean_phk["pass_hat_3"])) == pytest.approx(0.5625, abs=1e-12)
        assert float(str(clean_phk["combinatorial_pass_hat_3"])) == pytest.approx(0.50, abs=1e-12)

        uncal_frontier = {
            str(r["candidate_id"]): dict(r)
            for r in runner.query("SELECT * FROM `agent_eval.v_march_of_nines_frontier`").rows
        }
        assert uncal_frontier["cand-clean"]["autonomy_tier"] == "L4_BOUNDED"
        assert uncal_frontier["cand-clean"]["nines_lb"] is None
        assert bool(uncal_frontier["cand-clean"]["is_pareto_frontier"]) is False

        seed_sme_confusion(
            runner,
            "nines-sql-app",
            ConfusionMatrix(tp=18, fn=1, tn=10, fp=1),
            sampling_stratum="HEALTHY_POPULATION",
        )
        cal_frontier = {
            str(r["candidate_id"]): dict(r)
            for r in runner.query("SELECT * FROM `agent_eval.v_march_of_nines_frontier`").rows
        }
        base_f = cal_frontier["cand-clean"]
        cliff_f = cal_frontier["cand-cliff"]
        assert base_f["nines_lb"] is not None and cliff_f["nines_lb"] is not None
        expected_base_nines = -math.log10(
            max(
                1e-6,
                1.0
                - float(str(base_f["rule0_ci_lower"]))
                * float(str(base_f["calibrated_ci_95_lower"])),
            )
        )
        assert float(str(base_f["nines_lb"])) == pytest.approx(expected_base_nines, abs=1e-9)
        assert float(str(cliff_f["nines_lb"])) > float(str(base_f["nines_lb"]))
        assert cliff_f["marginal_cost_per_nine_usd"] is not None
        assert bool(base_f["is_pareto_frontier"]) is True
        assert cal_frontier["cand-unpriced"]["nines_lb"] is None
        assert bool(cal_frontier["cand-unpriced"]["is_pareto_frontier"]) is False
        assert bool(cal_frontier["cand-other-run"]["is_pareto_frontier"]) is True
        assert cal_frontier["cand-other-run"]["marginal_cost_per_nine_usd"] is None
