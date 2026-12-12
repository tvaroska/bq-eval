"""Regression & mutation-killing tests for 2026-12-09 P1 governance, FinOps, perimeter, and manifest guards (`ADR-075`)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import TRANSFERRED_HANDOFF_TABLES
from bq_eval.core.contract.otel import FinOpsTrafficType, ServingTrafficType
from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix
from bq_eval.core.engine.handoff_template import (
    compute_table_content_digest,
    compute_transfer_manifest_sha256,
)
from bq_eval.core.engine.manifest_validator import validate_manifest_invariants
from bq_eval.finops.engine.chargeback_three_pool import (
    TrafficLane,
    allocate_focus_three_pool_hourly_chargeback,
)
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import (
    open_silver_gold_runner,
    populate_runner_from_spans,
)
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import (
    SQL_DIR,
    make_eval_result_row,
    make_span,
    seed_sme_confusion,
)
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
    seed_region_workload,
)


@pytest.mark.sql_runner
def test_sq1_rejected_rate_fails_closed_on_unresolved_rejected_verdicts() -> None:
    """`SQ-1`: Unresolved REJECTED verdicts blank trace-based calibrated pass rate and CPVO while preserving raw pass rate."""
    spans = [
        make_span(
            f"tr-sq1-{i:02d}", f"sp-sq1-{i:02d}", app_id="sq1-app", offset_s=i, base_time=BASE_TIME
        )
        for i in range(18)
    ]
    verdicts = [
        make_eval_result_row(
            f"ev-sq1-{i:02d}",
            "run-sq1",
            f"tr-sq1-{i:02d}",
            "sq1-app",
            passed=True,
            evaluated_at="2026-11-25T10:06:00+00:00",
        )
        | (
            {"ordinal_score": None, "binary_pass": None, "judge_status": "REJECTED"}
            if i >= 12
            else {}
        )
        for i in range(18)
    ]
    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(region, "sq1-app", ConfusionMatrix(tp=10, fn=0, tn=10, fp=0))
        row = region.query(
            "SELECT calibration_status, raw_judge_pass_rate, calibrated_pass_rate, cost_per_verified_outcome_usd "
            "FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'sq1-app'"
        ).rows[0]
    assert row["calibration_status"] == "UNCALIBRATED"
    assert float(str(row["raw_judge_pass_rate"])) == pytest.approx(1.0)
    assert row["calibrated_pass_rate"] is None
    assert row["cost_per_verified_outcome_usd"] is None


@pytest.mark.sql_runner
def test_sql010_outward_gate_stale_and_lifecycle_fail_closed_defaults() -> None:
    """`SQL-010`: `v_app_risk_governance` blanks stale judges; `v_lob_model_lifecycle_export` fails closed on unknowns."""
    spans = [
        *[
            make_span(
                f"tr-stale-{i:02d}",
                f"sp-stale-{i:02d}",
                app_id="stale-gov-app",
                offset_s=i,
                base_time=BASE_TIME,
            )
            for i in range(12)
        ],
        make_span(
            "tr-unreg-lob",
            "sp-unreg-lob",
            app_id=None,
            model_name="unknown-unlisted-model",
            offset_s=20,
            base_time=BASE_TIME,
        ),
    ]
    verdicts = [
        make_eval_result_row(
            f"ev-stale-{i:02d}",
            "run-stale",
            f"tr-stale-{i:02d}",
            "stale-gov-app",
            judge_model_snapshot_id="gemini-3.8-flash-999",
            evaluated_at="2026-11-25T10:06:00+00:00",
        )
        for i in range(12)
    ]
    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(
            region,
            "stale-gov-app",
            ConfusionMatrix(tp=10, fn=0, tn=10, fp=0),
            judge_model_snapshot_id="gemini-3.8-flash-001",
        )
        gov = region.query(
            "SELECT passes_ac2_gate FROM `agent_eval.v_app_risk_governance` "
            "WHERE apphub_application_id = 'stale-gov-app'"
        ).rows[0]
        lob = region.query(
            "SELECT risk_tier, lifecycle_track, zdr_allowed "
            "FROM `agent_eval.v_lob_model_lifecycle_export` "
            "WHERE model_name = 'unknown-unlisted-model'"
        ).rows[0]
    assert gov["passes_ac2_gate"] is None
    assert lob["risk_tier"] == "RL-1"
    assert lob["lifecycle_track"] == "unknown"
    assert int(str(lob["zdr_allowed"])) == 0


@pytest.mark.sql_runner
def test_sql011_allow_list_scope_and_version_pin_normalization() -> None:
    """`SQL-011`: Allow-list enforces full scope (`region`, `environment`, `business_unit`, `risk_tier`, `provider`) and `@version`."""
    spans = [
        make_span(
            "tr-al-wrong-env",
            "sp-al-1",
            app_id="scope-app",
            model_name="gemini-3.8-flash@001",
            base_time=BASE_TIME,
        ),
        make_span(
            "tr-al-right-env",
            "sp-al-2",
            app_id="prod-app",
            model_name="gemini-3.8-flash@001",
            offset_s=5,
            base_time=BASE_TIME,
        ),
    ]
    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans)
        region.conn.execute(
            "UPDATE silver_ref__app_registry SET environment = 'staging' WHERE app_id = 'scope-app'"
        )
        region.load_rows(
            "silver_ref.allowed_models",
            [
                {
                    "provider": "google",
                    "model": "gemini-3.8-flash",
                    "region": "us-central1",
                    "environment": "prod",
                    "business_unit": "*",
                    "risk_tier": "*",
                    "app_id": "*",
                    "is_allowed": True,
                    "invokable_status": "active",
                    "zdr_allowed": True,
                    "lifecycle_tier": "long_term_ga",
                    "eol_date": "2028-01-01",
                    "effective_from": "2020-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
            ],
            append=False,
        )
        rows = {
            str(r["trace_id"]): r
            for r in region.query(
                "SELECT trace_id, rule0_pass, rule0_fail_reason "
                "FROM `agent_eval.v_trace_sql_evaluation`"
            ).rows
        }
    assert int(str(rows["tr-al-wrong-env"]["rule0_pass"])) == 0
    assert rows["tr-al-wrong-env"]["rule0_fail_reason"] == "MODEL_DENY"
    assert int(str(rows["tr-al-right-env"]["rule0_pass"])) == 1


@pytest.mark.sql_runner
def test_sql012_skill_pin_null_and_mismatch_fail_rule0() -> None:
    """`SQL-012`: Missing or mismatched `skill_sha256` against a pinned skill fails `rule0_pass` with `SKILL_PIN`."""
    spans = [
        make_span(
            "tr-sk-null",
            "sp-sk-1",
            app_id="sk-app",
            skill_id="kyc-skill",
            skill_version="1.0.0",
            attributes={"bq_eval.omit_skill_sha256": "true"},
            base_time=BASE_TIME,
        ),
        make_span(
            "tr-sk-bad",
            "sp-sk-2",
            app_id="sk-app",
            skill_id="kyc-skill",
            skill_version="1.0.0",
            attributes={"bq_eval.skill_sha256": "b" * 64},
            offset_s=5,
            base_time=BASE_TIME,
        ),
        make_span(
            "tr-sk-ok",
            "sp-sk-3",
            app_id="sk-app",
            skill_id="kyc-skill",
            skill_version="1.0.0",
            attributes={"bq_eval.skill_sha256": "a" * 64},
            offset_s=10,
            base_time=BASE_TIME,
        ),
    ]
    with open_regional_runner(source_region="us-central1") as runner:
        populate_runner_from_spans(runner, spans)
        runner.conn.execute(
            "UPDATE silver_ref__skill_registry SET skill_sha256 = ? WHERE skill_name = 'kyc-skill'",
            ("a" * 64,),
        )
        rows = {
            str(r["trace_id"]): r
            for r in runner.query(
                "SELECT trace_id, rule0_pass, rule0_fail_reason "
                "FROM `agent_eval.v_trace_sql_evaluation`"
            ).rows
        }
    assert int(str(rows["tr-sk-null"]["rule0_pass"])) == 0
    assert rows["tr-sk-null"]["rule0_fail_reason"] == "SKILL_PIN"
    assert int(str(rows["tr-sk-bad"]["rule0_pass"])) == 0
    assert rows["tr-sk-bad"]["rule0_fail_reason"] == "SKILL_PIN"
    assert int(str(rows["tr-sk-ok"]["rule0_pass"])) == 1


@pytest.mark.sql_runner
def test_sql008_skill_roi_cost_includes_judge_and_query_cost() -> None:
    """`SQL-008`: `v_skill_lineage_roi.cost_per_verified_outcome_usd` matches `v_hub_cost_per_verified_outcome`."""
    spans = [
        make_span(
            "tr-roi-1",
            "sp-roi-1",
            app_id="roi-app",
            outcome_id="out-roi-1",
            outcome_owner="roi-app",
            skill_id="sk-roi",
            skill_version="1.0.0",
            base_time=BASE_TIME,
        )
    ]
    bq_job = BqQueryCostRow(
        job_id="job-roi-1",
        apphub_application_id="roi-app",
        outcome_id="out-roi-1",
        total_bytes_billed=1024**3,
        total_slot_ms=500,
        pricing_mode="on_demand",
        query_cost_usd=0.25,
    )
    close_ev = [
        {
            "event_id": "ev-roi-close",
            "event_time": "2026-11-25T10:05:00+00:00",
            "event_type": "outcome.closed",
            "source_system": "core_ledger",
            "outcome_id": "out-roi-1",
            "trace_id": "tr-roi-1",
            "payload_json": '{"outcome_status":"succeeded","evaluation_score_label":"verified"}',
        }
    ]
    with open_regional_runner(source_region="us-central1") as runner:
        populate_runner_from_spans(runner, spans, bq_query_jobs=[bq_job])
        runner.load_rows("silver_internal.workflow_events_sor", close_ev, append=True)
        roi = runner.query(
            "SELECT measured_model_cost_usd, bq_query_cost_usd, cost_per_verified_outcome_usd "
            "FROM `agent_eval.v_skill_lineage_roi` WHERE apphub_application_id = 'roi-app'"
        ).rows[0]
        cpvo = runner.query(
            "SELECT total_cost_with_infra_usd, cost_per_verified_outcome_usd "
            "FROM `agent_eval.v_cost_per_verified_outcome` WHERE apphub_application_id = 'roi-app'"
        ).rows[0]
    assert float(str(roi["bq_query_cost_usd"])) == pytest.approx(0.25)
    assert float(str(roi["cost_per_verified_outcome_usd"])) == pytest.approx(
        float(str(cpvo["cost_per_verified_outcome_usd"])), abs=1e-9
    )


@pytest.mark.sql_runner
def test_sql013_nfr_empty_baseline_fails_closed() -> None:
    """`SQL-013`: `v_step3_policy_nfr_gate` returns `NULL` rate and `passes_nfr_gate = 0` when baseline has 0 passing traces."""
    verdicts = [
        make_eval_result_row(
            "ev-nfr-b",
            "run-base",
            "tr-nfr-b",
            "nfr-app",
            passed=False,
            evaluated_at="2026-11-25T10:01:00+00:00",
        )
        | {"case_id": "case-1", "variant_id": "baseline"},
        make_eval_result_row(
            "ev-nfr-c",
            "run-cand",
            "tr-nfr-c",
            "nfr-app",
            passed=False,
            evaluated_at="2026-11-25T10:02:00+00:00",
        )
        | {"case_id": "case-1", "variant_id": "candidate"},
    ]
    with open_silver_gold_runner(RunnerConfig(default_dataset="agent_eval")) as runner:
        runner.load_rows("agent_eval_internal.eval_results", verdicts, append=False)
        row = runner.query(
            "SELECT baseline_passing_traces, unamended_nfr, passes_nfr_gate "
            "FROM `agent_eval.v_step3_policy_nfr_gate` "
            "WHERE apphub_application_id = 'nfr-app'"
        ).rows[0]
    assert int(str(row["baseline_passing_traces"])) == 0
    assert row["unamended_nfr"] is None
    assert int(str(row["passes_nfr_gate"])) == 0


@pytest.mark.sql_runner
def test_sql014_judge_text_dataset_isolates_eval_results_and_owner_email() -> None:
    """`SQL-014`: `eval_results` and `workload_owners` live in `agent_eval_internal`, never `agent_eval`."""
    assert validate_manifest_invariants(SQL_DIR, settings=DeploySettings()) == []
    with open_silver_gold_runner(RunnerConfig(default_dataset="agent_eval")) as runner:
        tables = {
            str(r[0])
            for r in runner.conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert "agent_eval_internal__eval_results" in tables
        assert "agent_eval__eval_results" not in tables
        assert "agent_eval_internal__workload_owners" in tables
        wt_cols = {
            str(r[1])
            for r in runner.conn.execute("PRAGMA table_info(agent_eval__workload_thresholds)")
        }
        assert "owner_email" not in wt_cols
        verdict_cols = set(
            runner.query("SELECT * FROM `agent_eval.v_eval_verdicts_text_free` LIMIT 0").columns
        )
        assert "reasoning_trace" not in verdict_cols


@pytest.mark.sql_runner
def test_sql015_manifest_content_detects_payload_tampering_and_refusal_tie() -> None:
    """`SQL-015`: Payload mutation changes `manifest_sha256` at equal counts; row order is invariant; refusal tie blocks."""
    rows_a: list[Mapping[str, object]] = [
        {"entity_type": "trace", "entity_id": "tr-1", "reason": "removed"},
        {"entity_type": "trace", "entity_id": "tr-2", "reason": "linked_or_replaced"},
    ]
    assert compute_table_content_digest("gold_handoff_tombstones", rows_a) == (
        compute_table_content_digest("gold_handoff_tombstones", list(reversed(rows_a)))
    )
    rows_b: list[Mapping[str, object]] = [
        {"entity_type": "trace", "entity_id": "tr-1", "reason": "tampered"},
        {"entity_type": "trace", "entity_id": "tr-2", "reason": "linked_or_replaced"},
    ]
    assert compute_table_content_digest("gold_handoff_tombstones", rows_a) != (
        compute_table_content_digest("gold_handoff_tombstones", rows_b)
    )

    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        seed_region_workload(
            region, prefix="m15", app_id="m15-app", business_unit="retail", bq_cost_usd=0.05
        )
        region.set_current_timestamp("2026-11-25T11:10:00+00:00")
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        r1 = transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        # Mutate a payload value in place without changing row counts.
        region.conn.execute(
            "UPDATE agent_eval_handoff__gold_handoff_bq_query_jobs SET query_cost_usd = 9.99"
        )
        r2 = transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        assert r1.bq_query_job_count == r2.bq_query_job_count
        assert r1.manifest_sha256 != r2.manifest_sha256
        hub_rows = {
            tname: hub.query(
                f"SELECT * FROM `agent_eval_handoff.{tname}` WHERE source_region = 'us-central1'"  # noqa: S608
            ).rows
            for tname in TRANSFERRED_HANDOFF_TABLES
        }
        assert r2.manifest_sha256 == compute_transfer_manifest_sha256(
            source_region="us-central1",
            batch_id=r2.batch_id,
            window_from_time=WINDOW_FROM,
            window_to_time=WINDOW_TO,
            counts={t: len(rs) for t, rs in hub_rows.items()},
            table_rows=hub_rows,
        )

        # Equal-timestamp SUCCEEDED + REFUSED tie at MAX(staged_at) MUST fail closed (`LOGICAL_OR`).
        tie_ts = "2026-11-25T11:20:00+00:00"
        region.load_rows(
            "agent_eval_handoff.gold_handoff_staging_runs",
            [
                {
                    "source_region": "us-central1",
                    "window_from_time": WINDOW_FROM,
                    "window_to_time": WINDOW_TO,
                    "run_id": "run-tie-ok",
                    "run_status": "SUCCEEDED",
                    "refusal_reason": None,
                    "trace_eval_count": 18,
                    "outcome_count": 4,
                    "sanitized_value_count": 0,
                    "staged_at": tie_ts,
                },
                {
                    "source_region": "us-central1",
                    "window_from_time": WINDOW_FROM,
                    "window_to_time": WINDOW_TO,
                    "run_id": "run-tie-refused",
                    "run_status": "REFUSED",
                    "refusal_reason": "tie refusal",
                    "trace_eval_count": 0,
                    "outcome_count": 0,
                    "sanitized_value_count": 0,
                    "staged_at": tie_ts,
                },
            ],
            append=True,
        )
        r_tie = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time=WINDOW_FROM,
            to_time=WINDOW_TO,
            batch_id="xfer-tie-check",
        )
        assert r_tie.trace_eval_count == 0
        assert r_tie.outcome_count == 0


@pytest.mark.sql_runner
def test_sql009_three_pool_sql_parity_with_python_and_regional_daytime() -> None:
    """`SQL-009`: Capacity-entitlement spillover, Pool 1/2 USD, and region-aware daytime hours match Python."""
    eu_day = datetime(
        2026, 11, 25, 10, 0, 0, tzinfo=UTC
    )  # 10 UTC = daytime in europe-west1, off-peak in us-central1.
    spans = [
        make_span(
            "tr-3p-a-pt",
            "sp-3p-a-pt",
            app_id="app-a",
            input_tokens=100_000,
            output_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            base_time=eu_day,
        ),
        make_span(
            "tr-3p-a-sp",
            "sp-3p-a-sp",
            app_id="app-a",
            input_tokens=50_000,
            output_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.STANDARD,
            offset_s=2,
            base_time=eu_day,
        ),
        make_span(
            "tr-3p-b-pt",
            "sp-3p-b-pt",
            app_id="app-b",
            input_tokens=100_000,
            output_tokens=0,
            finops_traffic_type=FinOpsTrafficType.AGENT_GYM_EVAL,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            offset_s=4,
            base_time=eu_day,
        ),
        make_span(
            "tr-3p-b-sp",
            "sp-3p-b-sp",
            app_id="app-b",
            input_tokens=10_000,
            output_tokens=0,
            finops_traffic_type=FinOpsTrafficType.AGENT_GYM_EVAL,
            serving_traffic_type=ServingTrafficType.STANDARD,
            offset_s=6,
            base_time=eu_day,
        ),
    ]
    pools = [
        {
            "order_id": "ord-eu-1",
            "pool_id": "pool-eu",
            "runtime_pool_id": "rt-eu",
            "cloud_provider": "gcp",
            "scope_key": "eu",
            "model": "gemini-3.8-flash",
            "region": "europe-west1",
            "committed_units": 10.0,
            "unit_rate": 20.0,
            "renewal_type": "FIXED_TERM",
            "supports_priority_paygo": True,
            "emits_traffic_type": True,
            "effective_from": "2020-01-01T00:00:00+00:00",
            "effective_to": None,
        }
    ]
    allocs = [
        {
            "allocation_id": f"al-{a}",
            "pool_id": "pool-eu",
            "runtime_pool_id": "rt-eu",
            "app_id": a,
            "cost_center": f"CC-{a.upper()}",
            "funded_units": 5.0,
            "effective_from": "2020-01-01T00:00:00+00:00",
            "effective_to": None,
        }
        for a in ("app-a", "app-b")
    ]
    with (
        open_regional_runner(source_region="europe-west1") as eu_r,
        open_regional_runner(source_region="us-central1") as us_r,
    ):
        for r in (eu_r, us_r):
            populate_runner_from_spans(r, spans)
            r.load_rows("silver_ref.capacity_pools", pools, append=False)
            r.load_rows("silver_ref.capacity_allocations", allocs, append=False)
        eu_rows = {
            str(r["apphub_application_id"]): r
            for r in eu_r.query(
                "SELECT * FROM `agent_eval.v_focus_three_pool_hourly_chargeback`"
            ).rows
        }
        us_rows = {
            str(r["apphub_application_id"]): r
            for r in us_r.query(
                "SELECT * FROM `agent_eval.v_focus_three_pool_hourly_chargeback`"
            ).rows
        }
    # App-b total (110k) > 50% of 200k PT (100k) even though demand_share 110/260 < 0.5 -> tenant burst!
    assert float(str(eu_rows["app-b"]["pool3_tenant_burst_spillover_usd"])) > 0.0
    assert float(str(eu_rows["app-b"]["pool3_involuntary_spillover_usd"])) == 0.0
    assert float(str(eu_rows["app-a"]["pool1_active_pt_usd"])) == pytest.approx(100.0)
    assert float(str(eu_rows["app-b"]["pool2_waterfill_pt_usd"])) == pytest.approx(100.0)
    # 10:00 UTC is daytime in europe-west1 (7..17) and off-peak in us-central1 (13..23).
    assert int(str(eu_rows["app-b"]["daytime_pt_eval_optimize_violation"])) == 1
    assert int(str(us_rows["app-b"]["daytime_pt_eval_optimize_violation"])) == 0

    demand: dict[tuple[str, TrafficLane], list[float]] = {
        ("app-a", "prod"): [150_000.0],
        ("app-b", "eval"): [110_000.0],
    }
    py_rep = allocate_focus_three_pool_hourly_chargeback(
        hourly_demand_by_app_lane=demand,
        app_cost_centers={"app-a": "CC-A", "app-b": "CC-B"},
        funded_gsus_by_app={"app-a": 5.0, "app-b": 5.0},
        hourly_reserved_pt_capacity_tokens=200_000.0,
        reserved_pt_fixed_cost_usd=200.0,
        paygo_spillover_usd_per_1m_by_app=0.15,
    )
    py_b = next(r for r in py_rep.rows if r.apphub_application_id == "app-b")
    assert py_b.pool3_tenant_burst_spillover_usd > 0.0
    assert py_b.pool3_involuntary_spillover_usd == 0.0
