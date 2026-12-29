"""M19 FinOps regression tests (`C-2`, `S-1`, `S-2`, `S-9`), split to stay under 800 lines/file."""

from __future__ import annotations

import argparse
import math
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.cli.capacity_cmd import build_capacity_export_envelope
from bq_eval.core.contract.otel import FinOpsTrafficType, ServingTrafficType
from bq_eval.finops.contract.capacity_export import CapacityExportEnvelope
from bq_eval.finops.contract.results import ModelOption
from bq_eval.finops.engine.capacity_export import summarize_observed_hub_chargeback
from bq_eval.finops.engine.spend import compute_nines_lb, compute_pareto_frontier
from bq_eval.runner.engine.bronze_bridge import BRONZE_LOG_EXTRA_COLS, populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import make_span
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)


def _c2_hour_row(ts: str) -> dict[str, object]:
    return {
        "source_region": "us-central1",
        "usage_hour": ts,
        "timestamp": ts,
        "apphub_application_id": "c2-app",
        "tenant": "c2-app",
        "model_name": "gemini-3.8-flash",
        "model": "gemini-3.8-flash",
        "finops_traffic_type": "production_inference",
        "distinct_traces": 1,
        "span_count": 1,
        "input_tokens": 120_000,
        "cached_input_tokens": 0,
        "cached_tokens": 0,
        "uncached_input_tokens": 120_000,
        "output_tokens": 0,
        "thinking_tokens": 0,
        "thoughts_tokens": 0,
        "long_context_cliff_spans": 0,
        "weighted_burndown_tokens": 120_000.0,
        "precomputed_weighted_burndown_tokens": 120_000.0,
        "total_cost_usd": 0.018,
    }


def _hub_ns(model: str | None, provisioned_gsus: int) -> argparse.Namespace:
    return argparse.Namespace(
        corpus="m2-live",
        scenario_file=None,
        project_id="hub-proj",
        dataset_id="agent_eval",
        silver_open_dataset="silver_open",
        silver_ref_dataset="silver_ref",
        gold_handoff_dataset="agent_eval_handoff",
        prefer_staged=True,
        model=model,
        provisioned_gsus=provisioned_gsus,
        reserved_fixed_cost_usd=None,
        reserved_pt_capacity_tokens=None,
        safety_headroom=0.85,
        max_hours=720,
    )


@pytest.mark.unit
def test_c2_per_hour_capacity_matches_split_exports() -> None:
    """`C-2`: changing hourly PT capacity allocates per hour instead of averaging across the window."""
    h0, h1 = "2026-11-25T08:00:00Z", "2026-11-25T09:00:00Z"
    pools = [
        {
            "source_region": "us-central1",
            "model": "gemini-3.8-flash",
            "committed_units": 1.0,
            "unit_rate": 10.0,
            "reserved_capacity_tpm": 1_000.0,
            "effective_from": h0,
            "effective_to": h1,
        },
        {
            "source_region": "us-central1",
            "model": "gemini-3.8-flash",
            "committed_units": 1.0,
            "unit_rate": 10.0,
            "reserved_capacity_tpm": 3_000.0,
            "effective_from": h1,
            "effective_to": "2026-11-25T10:00:00Z",
        },
    ]

    def _export(hours: list[str], pool_list: list[dict[str, object]]) -> CapacityExportEnvelope:
        rows = [_c2_hour_row(t) for t in hours]

        def _q(sql: str) -> Sequence[Mapping[str, object]]:
            if "v_staged_capacity_hourly_burndown_export" in sql:
                return rows
            if "gold_handoff_capacity_pools" in sql:
                return pool_list
            return ()

        return build_capacity_export_envelope(_hub_ns("gemini-3.8-flash", 2), query_runner=_q)

    combined, split_0, split_1 = (
        _export([h0, h1], pools),
        _export([h0], pools),
        _export([h1], pools),
    )
    assert combined.three_pool_chargeback.total_paygo_spillover_usd == pytest.approx(
        0.009, abs=1e-9
    )
    assert combined.three_pool_chargeback.platform_idle_usd == pytest.approx(10.0 / 3.0, abs=1e-6)
    assert combined.three_pool_chargeback.total_allocated_usd == pytest.approx(
        split_0.three_pool_chargeback.total_allocated_usd
        + split_1.three_pool_chargeback.total_allocated_usd,
        abs=1e-9,
    )
    zero_h0 = _export([h0, h1], [pools[1]])
    assert zero_h0.three_pool_chargeback.total_paygo_spillover_usd == pytest.approx(0.018, abs=1e-9)
    assert zero_h0.three_pool_chargeback.platform_idle_usd == pytest.approx(10.0 / 3.0, abs=1e-6)


@pytest.mark.sql_runner
def test_s1_mixed_tier_retry_orders_preserve_paygo_subtotals_on_hub() -> None:
    """`S-1`: PT->STANDARD and PRIORITY->PT retries keep exact PayGo subtotals across Hub transfer."""
    spans = [
        make_span(
            "tr-mix-1",
            "sp-mix-1",
            app_id="app-pt-std",
            model_name="gemini-3.8-flash",
            input_tokens=150_000,
            cached_input_tokens=0,
            output_tokens=1_000,
            thinking_tokens=0,
            attributes={"bq_eval.client_request_id": "req-mix-1"},
            base_time=BASE_TIME,
        ),
        make_span(
            "tr-mix-2",
            "sp-mix-2",
            app_id="app-pri-pt",
            model_name="gemini-3.8-flash",
            input_tokens=150_000,
            cached_input_tokens=0,
            output_tokens=1_000,
            thinking_tokens=0,
            offset_s=5,
            attributes={"bq_eval.client_request_id": "req-mix-2"},
            base_time=BASE_TIME,
        ),
    ]
    ts = BASE_TIME.isoformat()
    logs = [
        {
            "insert_id": f"gw:{req_id}:{att}",
            "timestamp": ts,
            "receive_timestamp": ts,
            "log_id": "inference_request",
            "log_name": "projects/showcase-project/logs/inference_request",
            "trace": tid,
            "span_id": sid,
            "labels": {},
            "json_payload": {
                "client_request_id": req_id,
                "trace_id": tid,
                "span_id": sid,
                "attempt_index": att,
                "caller_app_id": app_id,
                "request_model": "gemini-3.8-flash",
                "response_model": "gemini-3.8-flash",
                "serving_tier": tier,
                "server_traffic_type_present": True,
                "http_status_code": 429 if att == 1 else 200,
                "input_tokens": 150_000,
                "cache_read_tokens": 0,
                "cache_write_5m_tokens": 0,
                "cache_write_1h_tokens": 0,
                "output_tokens": 1_000,
                "reasoning_tokens": 0,
                "traffic_type": "production_inference",
            },
            "otel": {"resource": {"attributes": {"service.name": "gw"}}},
        }
        for req_id, tid, sid, app_id, att, tier in (
            ("req-mix-1", "tr-mix-1", "sp-mix-1", "app-pt-std", 1, "PROVISIONED_THROUGHPUT"),
            ("req-mix-1", "tr-mix-1", "sp-mix-1", "app-pt-std", 2, "STANDARD"),
            ("req-mix-2", "tr-mix-2", "sp-mix-2", "app-pri-pt", 1, "PRIORITY"),
            ("req-mix-2", "tr-mix-2", "sp-mix-2", "app-pri-pt", 2, "PROVISIONED_THROUGHPUT"),
        )
    ]
    with (
        open_regional_runner(source_region="us-central1") as reg,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(reg, spans)
        reg.load_rows(
            "silver_internal.platform_logs",
            logs,
            append=False,
            extra_columns=BRONZE_LOG_EXTRA_COLS,
        )
        reg.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        reg.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            reg, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        rows = {
            str(r["apphub_application_id"]): float(str(r["pool3_tenant_burst_spillover_usd"]))
            for r in hub.query(
                "SELECT apphub_application_id, pool3_tenant_burst_spillover_usd "
                "FROM `agent_eval.v_focus_three_pool_hourly_chargeback` "
                "WHERE traffic_lane = 'prod'"
            ).rows
        }
    assert rows["app-pt-std"] == pytest.approx(0.0231, abs=1e-9)
    assert rows["app-pri-pt"] == pytest.approx(0.04158, abs=1e-9)
    assert sum(rows.values()) == pytest.approx(0.06468, abs=1e-9)


@pytest.mark.sql_runner
def test_s2_capacity_export_reconciles_observed_hub_and_fails_closed_unpriced() -> None:
    """`S-2`: warehouse export keeps observed Hub chargeback separate from schedule simulation."""
    base = datetime(2026, 11, 25, 8, 0, 0, tzinfo=UTC)
    w_from, w_to = "2026-11-25T07:00:00+00:00", "2026-11-25T11:30:00+00:00"
    h2 = base + timedelta(hours=2)
    spans = [
        make_span(
            f"s2-p-{i:02d}",
            f"sp-s2-p-{i:02d}",
            app_id="m0-app",
            input_tokens=60_000,
            cached_input_tokens=0,
            output_tokens=0,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            offset_s=i * 5,
            base_time=base,
        )
        for i in range(10)
    ] + [
        make_span(
            "s2-wf",
            "sp-s2-wf",
            app_id="m0-app",
            input_tokens=200_000,
            cached_input_tokens=0,
            output_tokens=50_000,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.AGENT_GYM_EVAL,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            base_time=h2,
        ),
        make_span(
            "s2-burst",
            "sp-s2-burst",
            app_id="m0-app",
            input_tokens=1_000_000,
            cached_input_tokens=0,
            output_tokens=0,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.STANDARD,
            offset_s=10,
            base_time=h2,
        ),
    ]
    with (
        open_regional_runner(source_region="us-central1") as reg,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(reg, spans)
        reg.load_rows(
            "silver_ref.capacity_pools",
            [
                {
                    "order_id": "ord-s2",
                    "pool_id": "rt-s2-us",
                    "runtime_pool_id": "rt-s2-us",
                    "cloud_provider": "gcp",
                    "scope_key": "gcp:us-central1:gemini-3.8-flash",
                    "model": "gemini-3.8-flash",
                    "region": "us-central1",
                    "committed_units": 10.0,
                    "unit_rate": 10.0,
                    "reserved_capacity_tpm": 1_000_000.0 / 60.0,
                    "renewal_type": "FIXED_TERM",
                    "effective_from": "2020-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
            ],
            append=False,
        )
        reg.load_rows(
            "silver_ref.capacity_allocations",
            [
                {
                    "allocation_id": "alloc-s2",
                    "pool_id": "rt-s2-us",
                    "order_id": "ord-s2",
                    "runtime_pool_id": "rt-s2-us",
                    "app_id": "m0-app",
                    "business_unit": "retail",
                    "cost_center": "CC-M0",
                    "funded_units": 10.0,
                    "effective_from": "2020-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
            ],
            append=False,
        )
        reg.call_procedure("agent_eval.refresh_gold_open_staging", w_from, w_to)
        reg.call_procedure("agent_eval_internal.refresh_gold_restricted_staging", w_from, w_to)
        transfer_region_to_hub_offline(
            reg, hub, source_region="us-central1", from_time=w_from, to_time=w_to
        )
        env = build_capacity_export_envelope(
            _hub_ns(None, 10),
            query_runner=lambda sql: [
                dict(r) for r in hub.query(sql.replace("`hub-proj.", "`")).rows
            ],
        )

    assert env.chargeback_basis == "schedule_simulation"
    assert env.observed_chargeback_status == "OBSERVED_HUB"
    assert env.observed_three_pool_chargeback is not None
    assert env.observed_three_pool_chargeback.total_allocated_usd == pytest.approx(300.30, abs=1e-6)
    assert env.three_pool_chargeback.total_allocated_usd == pytest.approx(300.21, abs=1e-6)
    assert env.simulation_vs_observed_delta_usd == pytest.approx(-0.09, abs=1e-6)
    assert summarize_observed_hub_chargeback(
        [
            {
                "source_region": "us-central1",
                "apphub_application_id": "m0-app",
                "traffic_lane": "prod",
                "pool3_involuntary_spillover_usd": 0.0,
                "pool3_tenant_burst_spillover_usd": None,
            }
        ]
    ) == (None, "UNPRICED")


@pytest.mark.sql_runner
def test_s9_scd2_handover_hour_uses_inclusive_effective_from() -> None:
    """`S-9`: exact SCD-2 handover hour binds active PT, idle, and cost centre via `<=`."""
    t0 = datetime(2026, 11, 25, 8, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 25, 9, 0, 0, tzinfo=UTC)
    w_from, w_to = "2026-11-25T07:00:00+00:00", "2026-11-25T10:30:00+00:00"
    spans = [
        make_span(
            f"tr-s9-{tag}",
            f"sp-s9-{tag}",
            app_id="s9-app",
            input_tokens=100_000,
            cached_input_tokens=0,
            output_tokens=0,
            thinking_tokens=0,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            base_time=base_t + timedelta(minutes=10),
        )
        for tag, base_t in (("h0", t0), ("h1", t1))
    ]
    with (
        open_regional_runner(source_region="us-central1") as reg,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(reg, spans)
        reg.load_rows(
            "silver_ref.capacity_pools",
            [
                {
                    "order_id": f"ord-{tag}",
                    "pool_id": f"pool-{tag}",
                    "runtime_pool_id": f"rt-{tag}",
                    "cloud_provider": "gcp",
                    "scope_key": "gcp:us-central1:gemini-3.8-flash",
                    "model": "gemini-3.8-flash",
                    "region": "us-central1",
                    "committed_units": 10.0,
                    "unit_rate": rate,
                    "reserved_capacity_tpm": 1_000_000.0 / 60.0,
                    "renewal_type": "FIXED_TERM",
                    "effective_from": ef,
                    "effective_to": et,
                }
                for tag, rate, ef, et in (
                    ("old", 4.0, "2026-11-25T08:00:00+00:00", "2026-11-25T09:00:00+00:00"),
                    ("new", 10.0, "2026-11-25T09:00:00+00:00", None),
                )
            ],
            append=False,
        )
        reg.load_rows(
            "silver_ref.capacity_allocations",
            [
                {
                    "allocation_id": f"alloc-{tag}",
                    "pool_id": f"pool-{tag}",
                    "order_id": f"ord-{tag}",
                    "runtime_pool_id": f"rt-{tag}",
                    "app_id": "s9-app",
                    "business_unit": "retail",
                    "cost_center": cc,
                    "funded_units": 10.0,
                    "effective_from": ef,
                    "effective_to": et,
                }
                for tag, cc, ef, et in (
                    ("old", "CC-OLD", "2026-11-25T08:00:00+00:00", "2026-11-25T09:00:00+00:00"),
                    ("new", "CC-NEW", "2026-11-25T09:00:00+00:00", None),
                )
            ],
            append=False,
        )
        reg.call_procedure("agent_eval.refresh_gold_open_staging", w_from, w_to)
        reg.call_procedure("agent_eval_internal.refresh_gold_restricted_staging", w_from, w_to)
        transfer_region_to_hub_offline(
            reg, hub, source_region="us-central1", from_time=w_from, to_time=w_to
        )
        rows = [
            dict(r)
            for r in hub.query(
                "SELECT traffic_lane, cost_center, pool1_active_pt_usd, pool2_unutilized_idle_usd "
                "FROM `agent_eval.v_focus_three_pool_hourly_chargeback` "
                "WHERE usage_hour = TIMESTAMP '2026-11-25 09:00:00 UTC'"
            ).rows
        ]
    by_lane = {str(r["traffic_lane"]): r for r in rows}
    assert by_lane["prod"]["cost_center"] == "CC-NEW"
    assert float(str(by_lane["prod"]["pool1_active_pt_usd"])) == pytest.approx(10.0, abs=1e-6)
    assert float(str(by_lane["platform_idle"]["pool2_unutilized_idle_usd"])) == pytest.approx(
        90.0, abs=1e-6
    )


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
@pytest.mark.parametrize(
    ("active_hours", "expected_idle"),
    [((9,), 20.0), ((8, 10), 10.0), ((), 30.0)],
    ids=["single_mid_hour_09", "edge_hours_08_10", "no_traffic"],
)
def test_pub2_bills_every_purchased_hour_in_sql_and_python(
    active_hours: tuple[int, ...],
    expected_idle: float,
) -> None:
    """`PUB-2`: 08:00-11:00 UTC order at $10/hr bills $30 independently in SQL and Python."""
    from bq_eval.core.contract.otel import OTelGenAISpanRecord

    order_from = "2026-11-25T08:00:00+00:00"
    order_to = "2026-11-25T11:00:00+00:00"
    # Order-derived truth: 3 hours * 1 unit * $10/hr = $30; 1,000 TPM * 60 = 60,000 tokens/hr.
    expected_total = 3.0 * 10.0
    spans: list[OTelGenAISpanRecord] = [
        make_span(
            f"tr-pub2-h{hr}",
            f"sp-pub2-h{hr}",
            app_id="pub2-app",
            input_tokens=60_000,
            cached_input_tokens=0,
            output_tokens=0,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            base_time=datetime(2026, 11, 25, hr, 15, 0, tzinfo=UTC),
        )
        for hr in active_hours
    ]
    pool_row = {
        "order_id": "ord-pub2",
        "pool_id": "rt-pub2",
        "runtime_pool_id": "rt-pub2",
        "cloud_provider": "gcp",
        "scope_key": "gcp:us-central1:gemini-3.8-flash",
        "model": "gemini-3.8-flash",
        "region": "us-central1",
        "committed_units": 1.0,
        "unit_rate": 10.0,
        "reserved_capacity_tpm": 1_000.0,
        "renewal_type": "FIXED_TERM",
        "effective_from": order_from,
        "effective_to": order_to,
    }
    alloc_row = {
        "allocation_id": "alloc-pub2",
        "pool_id": "rt-pub2",
        "order_id": "ord-pub2",
        "runtime_pool_id": "rt-pub2",
        "app_id": "pub2-app",
        "business_unit": "retail",
        "cost_center": "CC-PUB2",
        "funded_units": 1.0,
        "effective_from": order_from,
        "effective_to": order_to,
    }
    with (
        open_regional_runner(source_region="us-central1") as reg,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(reg, spans)
        reg.load_rows("silver_ref.capacity_pools", [pool_row], append=False)
        reg.load_rows("silver_ref.capacity_allocations", [alloc_row], append=False)
        w_from, w_to = "2026-11-25T07:00:00+00:00", "2026-11-25T11:30:00+00:00"
        reg.call_procedure("agent_eval.refresh_gold_open_staging", w_from, w_to)
        reg.call_procedure("agent_eval_internal.refresh_gold_restricted_staging", w_from, w_to)
        transfer_region_to_hub_offline(
            reg, hub, source_region="us-central1", from_time=w_from, to_time=w_to
        )
        sql_rows = hub.query(
            "SELECT usage_hour, pool1_active_pt_usd, pool2_waterfill_pt_usd, pool2_unutilized_idle_usd "
            "FROM `agent_eval.v_focus_three_pool_hourly_chargeback`"
        ).rows
        sql_hours = {str(r["usage_hour"]) for r in sql_rows}
        sql_idle = sum(float(str(r["pool2_unutilized_idle_usd"])) for r in sql_rows)
        sql_total = sum(
            float(str(r["pool1_active_pt_usd"]))
            + float(str(r["pool2_waterfill_pt_usd"]))
            + float(str(r["pool2_unutilized_idle_usd"]))
            for r in sql_rows
        )
    assert sql_hours == {
        "2026-11-25T08:00:00+00:00",
        "2026-11-25T09:00:00+00:00",
        "2026-11-25T10:00:00+00:00",
    }
    assert sql_total == pytest.approx(expected_total, abs=1e-6)
    assert sql_idle == pytest.approx(expected_idle, abs=1e-6)

    py_rows = [
        {
            **_c2_hour_row(f"2026-11-25T{hr:02d}:00:00Z"),
            "weighted_burndown_tokens": 60_000.0,
            "precomputed_weighted_burndown_tokens": 60_000.0,
        }
        for hr in active_hours
    ]
    py_pools = [{**pool_row, "source_region": "us-central1"}]

    def _py_q(sql: str) -> Sequence[Mapping[str, object]]:
        if "v_staged_capacity_hourly_burndown_export" in sql:
            return py_rows
        if "gold_handoff_capacity_pools" in sql:
            return py_pools
        return ()

    windows: list[tuple[str | None, str | None]] = [
        ("2026-11-25T08:00:00Z", "2026-11-25T11:00:00Z")
    ]
    if active_hours:
        windows.extend(
            [(None, None), ("2026-11-25T08:00:00Z", None), (None, "2026-11-25T11:00:00Z")]
        )
    for wf, wt in windows:
        ns = argparse.Namespace(
            **{**vars(_hub_ns("gemini-3.8-flash", 1)), "from_time": wf, "to_time": wt}
        )
        env = build_capacity_export_envelope(ns, query_runner=_py_q)
        assert len(env.hours) == 3
        assert env.three_pool_chargeback.total_allocated_usd == pytest.approx(
            expected_total, abs=1e-6
        )
        assert env.three_pool_chargeback.platform_idle_usd == pytest.approx(expected_idle, abs=1e-6)

    if active_hours == (9,):
        _assert_pub2_historical_and_multiregion(spans, pool_row, alloc_row, w_from, w_to, py_rows)


def _assert_pub2_historical_and_multiregion(  # noqa: PLR0913
    spans: Sequence[object],
    pool_row: Mapping[str, object],
    alloc_row: Mapping[str, object],
    w_from: str,
    w_to: str,
    py_rows: list[dict[str, object]],
) -> None:
    from bq_eval.core.contract.otel import OTelGenAISpanRecord
    from bq_eval.runner.contract.spec import RunnerConfig
    from bq_eval.runner.engine.bronze_bridge import copy_runner

    old_cfg = RunnerConfig(
        current_date_utc="2026-12-29",
        current_timestamp_utc="2026-12-29T12:00:00+00:00",
        default_dataset="agent_eval",
    )
    typed_spans = [s for s in spans if isinstance(s, OTelGenAISpanRecord)]
    with (
        open_regional_runner(source_region="us-central1") as oreg,
        open_isolated_gold_hub_runner() as base_hub,
    ):
        populate_runner_from_spans(oreg, typed_spans)
        oreg.load_rows("silver_ref.capacity_pools", [pool_row], append=False)
        oreg.load_rows("silver_ref.capacity_allocations", [alloc_row], append=False)
        oreg.call_procedure("agent_eval.refresh_gold_open_staging", w_from, w_to)
        oreg.call_procedure("agent_eval_internal.refresh_gold_restricted_staging", w_from, w_to)
        transfer_region_to_hub_offline(
            oreg, base_hub, source_region="us-central1", from_time=w_from, to_time=w_to
        )
        with copy_runner(base_hub, old_cfg) as ohub:
            old_rows = ohub.query(
                "SELECT pool1_active_pt_usd, pool2_unutilized_idle_usd "
                "FROM `agent_eval.v_focus_three_pool_hourly_chargeback`"
            ).rows
    assert sum(
        float(str(r["pool1_active_pt_usd"])) + float(str(r["pool2_unutilized_idle_usd"]))
        for r in old_rows
    ) == pytest.approx(30.0, abs=1e-6)

    eu_pools = [
        {
            **pool_row,
            "source_region": "us-central1",
            "committed_units": 2.0,
            "reserved_capacity_tpm": 2_000.0,
        },
        {
            **pool_row,
            "order_id": "ord-eu",
            "pool_id": "rt-eu",
            "runtime_pool_id": "rt-eu",
            "region": "europe-west1",
            "source_region": "europe-west1",
            "committed_units": 3.0,
            "reserved_capacity_tpm": 3_000.0,
        },
    ]

    def _eu_q(sql: str) -> Sequence[Mapping[str, object]]:
        if "v_staged_capacity_hourly_burndown_export" in sql:
            return py_rows
        return eu_pools if "gold_handoff_capacity_pools" in sql else ()

    eu_env = build_capacity_export_envelope(
        argparse.Namespace(
            **{
                **vars(_hub_ns("gemini-3.8-flash", 1)),
                "provisioned_gsus": None,
                "from_time": "2026-11-25T08:00:00Z",
                "to_time": "2026-11-25T11:00:00Z",
            }
        ),
        query_runner=_eu_q,
    )
    assert eu_env.three_pool_chargeback.total_allocated_usd == pytest.approx(150.0, abs=1e-6)
    assert sum(r.provisioned_gsus for r in eu_env.residual_schedule_requests.values()) == 5
