"""M0 Outcome-Linked FinOps tests: three-pool CPVO, >7-day (3-week) exports, capacity_pools TPM, and hourly grid."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from bq_eval.cli.capacity_cmd import build_capacity_export_envelope
from bq_eval.core.contract.otel import (
    FinOpsTrafficType,
    OTelGenAISpanRecord,
    ServingTrafficType,
)
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.finops.contract.chargeback import (
    MAX_EXPORT_WINDOW_HOURS,
    CapacityDeadlineJobPayload,
)
from bq_eval.finops.engine.capacity_export import (
    mapping_to_hourly_row,
    reservation_from_capacity_pools,
)
from bq_eval.finops.engine.chargeback_three_pool import contiguous_utc_hours
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import make_span, seed_sme_confusion
from tests.support import open_isolated_gold_hub_runner, open_regional_runner

_RUBRIC = "groundedness_4pt_v1"
_SNAP = "gemini-4-argon-2026-11"
_PROMPT_SHA = "a" * 64


def _build_m0_cpvo_spans(base: datetime, *, app_id: str, prefix: str) -> list[OTelGenAISpanRecord]:
    """12 traces across 3 hours (Hour 0 active, Hour 1 empty idle, Hour 2 waterfill + burst) + 12 outcomes."""
    spans: list[OTelGenAISpanRecord] = []
    # 10 production traces in Hour 0 (6 pass, 4 fail via judge; 60k PT each = 600k PT)
    for i in range(10):
        tid = f"{prefix}-p-{i:02d}"
        oid = f"{prefix}-out-{i:02d}"
        spans.append(
            make_span(
                tid,
                f"sp-{tid}",
                app_id=app_id,
                outcome_id=oid,
                outcome_owner=app_id,
                input_tokens=60_000,
                cached_input_tokens=0,
                output_tokens=0,
                thinking_tokens=0,
                finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
                serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
                offset_s=i * 5,
                base_time=base,
                attributes={
                    "gcp.apphub.business_unit": "retail",
                    "gcp.apphub.cost_center": "CC-M0",
                },
            )
        )
        spans.append(
            make_span(
                tid,
                f"sp-{tid}-close",
                parent_span_id=f"sp-{tid}",
                span_name="outcome.closed",
                app_id=app_id,
                outcome_id=oid,
                outcome_owner=app_id,
                model_name="none",
                input_tokens=0,
                cached_input_tokens=0,
                output_tokens=0,
                thinking_tokens=0,
                latency_ms=0.0,
                offset_s=i * 5 + 1,
                base_time=base,
                attributes={"outcome.status": "succeeded", "outcome.verified": "true"},
            )
        )
    # Hour 1 is intentionally EMPTY (0 spans -> full hour of idle PT commitment).
    # Hour 2: off-peak eval waterfill (200k in + 50k out = 400k burndown PT, <=200K cliff)
    # + burst PayGo spillover (1M STANDARD >200K cliff -> $0.30).
    h2 = base + timedelta(hours=2)
    spans.append(
        make_span(
            f"{prefix}-wf",
            f"sp-{prefix}-wf",
            app_id=app_id,
            input_tokens=200_000,
            cached_input_tokens=0,
            output_tokens=50_000,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.AGENT_GYM_EVAL,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            base_time=h2,
            attributes={"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": "CC-M0"},
        )
    )
    spans.append(
        make_span(
            f"{prefix}-burst",
            f"sp-{prefix}-burst",
            app_id=app_id,
            input_tokens=1_000_000,
            cached_input_tokens=0,
            output_tokens=0,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.STANDARD,
            offset_s=10,
            base_time=h2,
            attributes={"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": "CC-M0"},
        )
    )
    return spans


def _seed_pool_and_registry(  # noqa: PLR0913
    runner: OfflineSqlRunner,
    *,
    app_id: str,
    prefix: str,
    pool_id: str,
    region: str,
    hourly_cost_usd: float,
    reserved_tpm: float,
    close_ts: str,
) -> None:
    runner.conn.execute(
        "UPDATE silver_ref__app_registry "
        "SET risk_tier = 'RL-3b', validation_expiry_date = '2027-12-31' "
        "WHERE app_id = ?",
        (app_id,),
    )
    runner.load_rows(
        "silver_internal.workflow_events_sor",
        [
            {
                "event_id": f"ev-close-{prefix}-{i:02d}",
                "event_time": close_ts,
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": f"{prefix}-out-{i:02d}",
                "trace_id": f"{prefix}-p-{i:02d}",
                "payload_json": json.dumps(
                    {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
                ),
            }
            for i in range(10)
        ],
        append=False,
    )
    runner.load_rows(
        "silver_ref.capacity_pools",
        [
            {
                "order_id": f"ord-{pool_id}",
                "pool_id": pool_id,
                "runtime_pool_id": pool_id,
                "cloud_provider": "gcp",
                "scope_key": f"gcp:{region}:gemini-3.8-flash",
                "model": "gemini-3.8-flash",
                "region": region,
                "committed_units": 10.0,
                "unit_rate": hourly_cost_usd / 10.0,
                "reserved_capacity_tpm": reserved_tpm,
                "renewal_type": "FIXED_TERM",
                "expiry_date": "2027-06-30",
                "min_cache_tokens": 2048,
                "supports_priority_paygo": True,
                "emits_traffic_type": True,
                "effective_from": "2026-11-25T08:00:00+00:00",
                "effective_to": "2026-11-25T11:00:00+00:00",
            }
        ],
        append=False,
    )
    runner.load_rows(
        "silver_ref.capacity_allocations",
        [
            {
                "allocation_id": f"alloc-{pool_id}",
                "pool_id": pool_id,
                "order_id": f"ord-{pool_id}",
                "runtime_pool_id": pool_id,
                "app_id": app_id,
                "business_unit": "retail",
                "cost_center": "CC-M0",
                "funded_units": 10.0,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=False,
    )


def _seed_calibrated_judge_and_sme(
    runner: OfflineSqlRunner,
    *,
    app_id: str,
    prefix: str,
    eval_ts: str,
    pass_count: int = 5,
) -> None:
    """Seed 10 judged traces (pass_count pass, 10 - pass_count fail) + matching dual-human SME pairs."""
    eval_rows: list[dict[str, object]] = []
    for i in range(10):
        tid = f"{prefix}-p-{i:02d}"
        score = 4 if i < pass_count else 1
        eval_rows.append(
            {
                "eval_id": f"ev-{tid}",
                "eval_run_id": f"run-{prefix}",
                "trace_id": tid,
                "apphub_application_id": app_id,
                "rubric_id": _RUBRIC,
                "rubric_version": "1.0",
                "judge_model": "gemini-4-argon",
                "judge_model_snapshot_id": _SNAP,
                "judge_prompt_sha256": _PROMPT_SHA,
                "seed": 42,
                "sampling_stratum": "HEALTHY_POPULATION",
                "rule0_pass": True,
                "ordinal_score": score,
                "binary_pass": score >= 3,
                "reasoning_trace": "checked",
                "judge_input_tokens": 500,
                "judge_output_tokens": 50,
                "judge_thinking_tokens": 0,
                "judge_status": "SCORED",
                "evaluated_at": eval_ts,
                "is_synthetic": False,
            }
        )
    runner.load_rows("agent_eval_internal.eval_results", eval_rows, append=False)
    seed_sme_confusion(
        runner,
        app_id,
        ConfusionMatrix(tp=pass_count, fn=0, tn=10 - pass_count, fp=0),
        rubric_id=_RUBRIC,
        rubric_version="1.0",
        labeled_at=eval_ts,
        sampling_stratum="HEALTHY_POPULATION",
        judge_model_snapshot_id=_SNAP,
        judge_prompt_sha256=_PROMPT_SHA,
        calibration_snapshot_id=f"cal-{prefix}",
        validation_expiry_date="2027-12-31",
    )


@pytest.mark.sql_runner
def test_three_pool_cpvo_view_fails_closed_until_calibrated_and_divides_pools(
    silver_gold_runner: OfflineSqlRunner,
) -> None:
    """`v_hub_three_pool_cost_per_verified_outcome` stays NULL until CALIBRATED, then divides 3-pool cost."""
    base = datetime(2026, 11, 25, 8, 0, 0, tzinfo=UTC)
    w_from, w_to = "2026-11-25T07:00:00+00:00", "2026-11-25T11:30:00+00:00"
    spans = _build_m0_cpvo_spans(base, app_id="m0-app", prefix="m0")

    # 1,000,000 tokens/hr capacity (`1_000_000 / 60` TPM) at $100/hr across 3 hours ($300 fixed):
    # Hour 0: 600k prod PT -> $60 Pool 1 + $40 idle
    # Hour 1: empty -> $100 idle
    # Hour 2: 400k eval PT -> $40 Pool 2 + $60 idle; plus 1M STANDARD PayGo burst (>200K cliff: $0.30)
    populate_runner_from_spans(silver_gold_runner, spans)
    _seed_pool_and_registry(
        silver_gold_runner,
        app_id="m0-app",
        prefix="m0",
        pool_id="rt-m0-us",
        region="local",
        hourly_cost_usd=100.0,
        reserved_tpm=1_000_000.0 / 60.0,
        close_ts="2026-11-25T08:05:00+00:00",
    )
    silver_gold_runner.call_procedure("agent_eval.refresh_gold_open_staging", w_from, w_to)
    silver_gold_runner.call_procedure(
        "agent_eval_internal.refresh_gold_restricted_staging", w_from, w_to
    )

    # Never-judged app MUST fail closed to NULL in three-pool CPVO (`M0-2`).
    unjudged = silver_gold_runner.query(
        "SELECT * FROM `agent_eval.v_hub_three_pool_cost_per_verified_outcome` "
        "WHERE apphub_application_id = 'm0-app'"
    ).rows[0]
    assert unjudged["calibration_status"] == "UNJUDGED"
    assert int(str(unjudged["total_outcomes"])) == 10
    assert unjudged["verified_outcomes"] is None
    assert unjudged["three_pool_cost_per_verified_outcome_usd"] is None
    assert unjudged["direct_three_pool_cost_per_verified_outcome_usd"] is None
    assert unjudged["cpvo_status"] == "UNCALIBRATED"
    assert float(str(unjudged["pool1_active_pt_usd"])) == pytest.approx(60.0, abs=1e-6)
    assert float(str(unjudged["pool2_waterfill_pt_usd"])) == pytest.approx(40.0, abs=1e-6)
    assert float(str(unjudged["allocated_platform_idle_usd"])) == pytest.approx(200.0, abs=1e-6)
    assert float(str(unjudged["pool3_tenant_burst_spillover_usd"])) == pytest.approx(0.30, abs=1e-6)
    assert float(str(unjudged["total_three_pool_cost_usd"])) == pytest.approx(300.30, abs=1e-6)

    # Judged + calibrated with 10 dual-human SME sheets (5 pass / 5 fail -> 5 verified outcomes).
    _seed_calibrated_judge_and_sme(
        silver_gold_runner,
        app_id="m0-app",
        prefix="m0",
        eval_ts="2026-11-25T08:30:00+00:00",
        pass_count=5,
    )
    silver_gold_runner.call_procedure("agent_eval.refresh_gold_open_staging", w_from, w_to)
    silver_gold_runner.call_procedure(
        "agent_eval_internal.refresh_gold_restricted_staging", w_from, w_to
    )
    calibrated = silver_gold_runner.query(
        "SELECT * FROM `agent_eval.v_hub_three_pool_cost_per_verified_outcome` "
        "WHERE apphub_application_id = 'm0-app'"
    ).rows[0]
    assert calibrated["calibration_status"] == "CALIBRATED"
    assert int(str(calibrated["total_outcomes"])) == 10
    assert int(str(calibrated["verified_outcomes"])) == 5
    assert calibrated["cpvo_status"] == "VALID"
    assert float(str(calibrated["direct_three_pool_cost_usd"])) == pytest.approx(100.30, abs=1e-6)
    assert float(str(calibrated["total_three_pool_cost_usd"])) == pytest.approx(300.30, abs=1e-6)
    assert float(
        str(calibrated["direct_three_pool_cost_per_verified_outcome_usd"])
    ) == pytest.approx(100.30 / 5.0, abs=1e-6)
    assert float(str(calibrated["three_pool_cost_per_verified_outcome_usd"])) == pytest.approx(
        300.30 / 5.0, abs=1e-6
    )


@pytest.mark.sql_runner
def test_three_pool_cpvo_isolated_across_two_regions_on_standalone_hub() -> None:
    """Standalone Gold Hub keeps three-pool CPVO isolated per `source_region` for identical app IDs."""
    base = datetime(2026, 11, 25, 8, 0, 0, tzinfo=UTC)
    w_from, w_to = "2026-11-25T07:00:00+00:00", "2026-11-25T11:30:00+00:00"

    with (
        open_regional_runner(source_region="us-central1") as us_reg,
        open_regional_runner(source_region="europe-west1") as eu_reg,
        open_isolated_gold_hub_runner() as hub,
    ):
        for reg, tag, hourly_cost, region_name in (
            (us_reg, "us", 100.0, "us-central1"),
            (eu_reg, "eu", 200.0, "europe-west1"),
        ):
            populate_runner_from_spans(
                reg, _build_m0_cpvo_spans(base, app_id="shared-app", prefix=tag)
            )
            _seed_pool_and_registry(
                reg,
                app_id="shared-app",
                prefix=tag,
                pool_id=f"rt-{tag}",
                region=region_name,
                hourly_cost_usd=hourly_cost,
                reserved_tpm=1_000_000.0 / 60.0,
                close_ts="2026-11-25T08:05:00+00:00",
            )
            _seed_calibrated_judge_and_sme(
                reg,
                app_id="shared-app",
                prefix=tag,
                eval_ts="2026-11-25T08:30:00+00:00",
                pass_count=5,
            )
            reg.call_procedure("agent_eval.refresh_gold_open_staging", w_from, w_to)
            reg.call_procedure("agent_eval_internal.refresh_gold_restricted_staging", w_from, w_to)
            transfer_region_to_hub_offline(
                reg, hub, source_region=region_name, from_time=w_from, to_time=w_to
            )

        rows = {
            str(r["source_region"]): r
            for r in hub.query(
                "SELECT * FROM `agent_eval.v_hub_three_pool_cost_per_verified_outcome` "
                "WHERE apphub_application_id = 'shared-app'"
            ).rows
        }
        assert set(rows) == {"us-central1", "europe-west1"}
        assert rows["us-central1"]["cpvo_status"] == "VALID"
        assert rows["europe-west1"]["cpvo_status"] == "VALID"
        assert float(
            str(rows["us-central1"]["three_pool_cost_per_verified_outcome_usd"])
        ) == pytest.approx(300.30 / 5.0, abs=1e-6)
        assert float(
            str(rows["europe-west1"]["three_pool_cost_per_verified_outcome_usd"])
        ) == pytest.approx(600.30 / 5.0, abs=1e-6)


@pytest.mark.unit
def test_three_week_504h_capacity_export_succeeds_and_reads_capacity_pools_tpm() -> None:
    """3-week (504h) export runs past former 168h cap and reads `reserved_capacity_tpm` from `capacity_pools`."""
    horizon = 21 * 24  # 504 hours (3 full weeks)
    start = datetime(2026, 11, 1, 0, 0, 0, tzinfo=UTC)
    # Sparse observations across 21 days (hour 0, mid-week hours, and hour 503) expand to 504h grid.
    sampled_offsets = (0, 24, 168, 336, horizon - 1)
    burndown_rows = [
        {
            "source_region": region,
            "usage_hour": (start + timedelta(hours=offset)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "timestamp": (start + timedelta(hours=offset)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "apphub_application_id": "multiweek-app",
            "tenant": "multiweek-app",
            "model_name": "gemini-3.8-flash",
            "model": "gemini-3.8-flash",
            "finops_traffic_type": "production_inference",
            "serving_traffic_type": "PROVISIONED_THROUGHPUT",
            "distinct_traces": 5,
            "span_count": 5,
            "ok_span_count": 5,
            "error_span_count": 0,
            "http_429_count": 0,
            "spillover_span_count": 0,
            "input_tokens": 500_000,
            "cached_input_tokens": 0,
            "cached_tokens": 0,
            "cache_write_5m_tokens": 0,
            "cache_write_1h_tokens": 0,
            "uncached_input_tokens": 500_000,
            "output_tokens": 0,
            "thinking_tokens": 0,
            "thoughts_tokens": 0,
            "long_context_cliff_spans": 0,
            "weighted_burndown_tokens": 500_000.0,
            "precomputed_weighted_burndown_tokens": 500_000.0,
            "total_cost_usd": 0.075,
        }
        for region in ("us-central1", "europe-west1")
        for offset in sampled_offsets
    ]
    pool_rows = [
        {
            "source_region": "us-central1",
            "model": "gemini-3.8-flash",
            "committed_units": 4.0,
            "unit_rate": 2.5,
            "reserved_capacity_tpm": 120_000.0,
            "effective_from": "2026-01-01T00:00:00Z",
            "effective_to": None,
        },
        {
            "source_region": "europe-west1",
            "model": "gemini-3.8-flash",
            "committed_units": 4.0,
            "unit_rate": 2.5,
            "reserved_capacity_tpm": 120_000.0,
            "effective_from": "2026-01-01T00:00:00Z",
            "effective_to": None,
        },
    ]

    def _runner(sql: str) -> Sequence[Mapping[str, object]]:
        if "v_staged_capacity_hourly_burndown_export" in sql:
            return burndown_rows
        if "gold_handoff_capacity_pools" in sql:
            return pool_rows
        if "v_app_risk_governance" in sql:
            return [
                {
                    "source_region": r,
                    "apphub_application_id": "multiweek-app",
                    "risk_tier": "RL-3b",
                    "autonomy_tier": "ASSISTIVE",
                    "lifecycle_track_policy": "long_term_ga_only",
                    "funded_gsus": 4.0,
                    "pt_commitment_months": 6,
                    "spillover_tier": "priority",
                    "model_name": "gemini-3.8-flash",
                    "model_lifecycle_track": "long_term_ga",
                    "required_ac2_gate": 0.8,
                    "gwet_ac2": 0.9,
                    "passes_ac2_gate": True,
                    "pt_commitment_allowed": True,
                }
                for r in ("us-central1", "europe-west1")
            ]
        return ()

    args = argparse.Namespace(
        corpus="m2-live",
        scenario_file=None,
        project_id="hub-proj",
        dataset_id="agent_eval",
        silver_open_dataset="silver_open",
        silver_ref_dataset="silver_ref",
        gold_handoff_dataset="agent_eval_handoff",
        prefer_staged=True,
        model=None,
        provisioned_gsus=8,
        reserved_fixed_cost_usd=None,
        reserved_pt_capacity_tokens=None,
        safety_headroom=0.85,
        max_hours=720,
    )
    envelope = build_capacity_export_envelope(args, query_runner=_runner)
    assert len(envelope.hours) == horizon
    assert set(envelope.residual_schedule_requests) == {"us-central1", "europe-west1"}
    for req in envelope.residual_schedule_requests.values():
        assert len(req.revenue_tpm_by_hour) == horizon
    # Fixed cost comes from `capacity_pools` (2 regions * 4 units * $2.5/hr * 504h = $10,080), not flag defaults.
    assert envelope.three_pool_chargeback.reserved_pt_fixed_cost_usd == pytest.approx(
        2.0 * 10.0 * horizon, abs=1e-6
    )
    assert envelope.three_pool_chargeback.platform_idle_usd > 0.0
    assert envelope.three_pool_chargeback.reconciliation_drift_usd < 1e-9

    # Deadline payloads accept 3-week (504h) deadlines and reject beyond MAX_EXPORT_WINDOW_HOURS.
    job = CapacityDeadlineJobPayload(
        job_id="week3-job", value_usd=500.0, burndown_tokens=1_000_000.0, deadline_hour=horizon
    )
    assert job.deadline_hour == horizon
    with pytest.raises(ValidationError):
        CapacityDeadlineJobPayload(
            job_id="too-far",
            value_usd=500.0,
            burndown_tokens=1_000_000.0,
            deadline_hour=MAX_EXPORT_WINDOW_HOURS + 1,
        )

    # Default contiguous grid allows 21 days (504h) while explicit max_hours=168 still fails loudly.
    span_hours = contiguous_utc_hours(["2026-11-01T00:00:00Z", "2026-11-21T23:00:00Z"])
    assert len(span_hours) == horizon
    with pytest.raises(ValueError, match="exceeds max_hours"):
        contiguous_utc_hours(["2026-11-01T00:00:00Z", "2026-11-21T23:00:00Z"], max_hours=168)

    # Direct helper checks: empty pool rows preserve explicit overrides, cross-product
    # (region, model) pairs are excluded, and partial-NULL TPM preserves fixed cost while failing
    # closed on capacity (matching `finops_monitoring.sql`).
    assert reservation_from_capacity_pools(
        [],
        [],
        fixed_cost_override_usd=42.0,
        capacity_tokens_override=1234.0,
    ) == (42.0, 1234.0)
    pair_rows = [
        mapping_to_hourly_row(
            {
                **burndown_rows[0],
                "source_region": "us-central1",
                "model_name": "gemini-3.8-flash",
                "model": "gemini-3.8-flash",
            }
        ),
        mapping_to_hourly_row(
            {
                **burndown_rows[0],
                "source_region": "europe-west1",
                "model_name": "gemini-4-argon",
                "model": "gemini-4-argon",
            }
        ),
    ]
    cross_pools = [
        {
            "source_region": "us-central1",
            "model": "gemini-3.8-flash",
            "committed_units": 4.0,
            "unit_rate": 2.0,
            "reserved_capacity_tpm": 100_000.0,
        },
        {
            "source_region": "us-central1",
            "model": "gemini-4-argon",
            "committed_units": 99.0,
            "unit_rate": 99.0,
            "reserved_capacity_tpm": 9_000_000.0,
        },
        {
            "source_region": "europe-west1",
            "model": "gemini-4-argon",
            "committed_units": 5.0,
            "unit_rate": 3.0,
            "reserved_capacity_tpm": 200_000.0,
        },
        {
            "source_region": "asia-east1",
            "model": "gemini-3.8-flash",
            "committed_units": 50.0,
            "unit_rate": 50.0,
            "reserved_capacity_tpm": 5_000_000.0,
        },
    ]
    cross_cost, cross_cap = reservation_from_capacity_pools(pair_rows, cross_pools)
    assert cross_cost == pytest.approx(4.0 * 2.0 + 5.0 * 3.0)
    assert cross_cap == pytest.approx((100_000.0 + 200_000.0) * 60.0)
    partial_null_pools = [
        {
            "source_region": "us-central1",
            "model": "gemini-3.8-flash",
            "committed_units": 4.0,
            "unit_rate": 2.0,
            "reserved_capacity_tpm": 100_000.0,
        },
        {
            "source_region": "us-central1",
            "model": "gemini-3.8-flash",
            "committed_units": 6.0,
            "unit_rate": 2.0,
            "reserved_capacity_tpm": None,
        },
    ]
    partial_cost, partial_cap = reservation_from_capacity_pools([pair_rows[0]], partial_null_pools)
    assert partial_cost == pytest.approx(20.0)
    assert partial_cap is None


@pytest.mark.sql_runner
def test_generate_timestamp_array_runner_semantics() -> None:
    """Offline runner emulates BigQuery `GENERATE_TIMESTAMP_ARRAY` across forward, empty, reverse, and NULL."""
    runner = OfflineSqlRunner()
    fwd = runner.query(
        "SELECT h FROM UNNEST("
        "GENERATE_TIMESTAMP_ARRAY(TIMESTAMP '2026-11-25 10:00:00 UTC', "
        "TIMESTAMP '2026-11-25 12:00:00 UTC', INTERVAL 1 HOUR)"
        ") AS h ORDER BY h"
    ).rows
    assert [str(r["h"]) for r in fwd] == [
        "2026-11-25T10:00:00+00:00",
        "2026-11-25T11:00:00+00:00",
        "2026-11-25T12:00:00+00:00",
    ]
    empty = runner.query(
        "SELECT h FROM UNNEST("
        "GENERATE_TIMESTAMP_ARRAY(TIMESTAMP '2026-11-25 12:00:00 UTC', "
        "TIMESTAMP '2026-11-25 10:00:00 UTC', INTERVAL 1 HOUR)"
        ") AS h"
    ).rows
    assert empty == ()
    rev = runner.query(
        "SELECT h FROM UNNEST("
        "GENERATE_TIMESTAMP_ARRAY(TIMESTAMP '2026-11-25 12:00:00 UTC', "
        "TIMESTAMP '2026-11-25 10:00:00 UTC', INTERVAL -1 HOUR)"
        ") AS h"
    ).rows
    assert [str(r["h"]) for r in rev] == [
        "2026-11-25T12:00:00+00:00",
        "2026-11-25T11:00:00+00:00",
        "2026-11-25T10:00:00+00:00",
    ]
    null_res = runner.query(
        "SELECT GENERATE_TIMESTAMP_ARRAY(CAST(NULL AS TIMESTAMP), "
        "TIMESTAMP '2026-11-25 12:00:00 UTC', INTERVAL 1 HOUR) AS arr"
    ).rows[0]
    assert null_res["arr"] is None
