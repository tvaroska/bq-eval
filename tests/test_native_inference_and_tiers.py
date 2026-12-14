"""Capacity P0 + P1 tests (`ADR-079`): native inference_request adapter, serving tiers, 429 split, effective-dated pricing."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.core.contract.otel import (
    OTelGenAISpanRecord,
    ServingTrafficType,
    normalize_serving_traffic_type,
)
from bq_eval.core.contract.pricing import resolve_model_pricing_sku
from bq_eval.core.engine.cost import compute_span_cost_usd
from bq_eval.finops.contract.capacity_export import BurstMetric1mRow
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import (
    BRONZE_LOG_EXTRA_COLS,
    open_silver_gold_runner,
    populate_runner_from_spans,
)
from bq_eval.runner.engine.fixtures import load_jsonl_rows
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import REPO_ROOT, SQL_DIR, make_span
from tests.support import (
    SILVER_SCHEMA_DIR,
    open_isolated_gold_hub_runner,
    open_regional_runner,
    schema_columns,
)

MANIFEST_PATH = REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json"
NATIVE_FIXTURE_PATH = (
    REPO_ROOT
    / "tests"
    / "fixtures"
    / "silver"
    / "synthetic_alllogs_native_inference_requests.jsonl"
)


@pytest.mark.unit
def test_serving_tier_normalization_deferred_offpeak_and_effective_dated_pricing() -> None:
    """`DEFERRED`/`OFFPEAK`/`FLEX` apply 0.5x PayGo multiplier; `ON_DEMAND*` aliases normalize; dates pick right SKU."""
    assert normalize_serving_traffic_type("ON_DEMAND") == ServingTrafficType.STANDARD
    assert normalize_serving_traffic_type("ON_DEMAND_PRIORITY") == ServingTrafficType.PRIORITY
    assert normalize_serving_traffic_type("ON_DEMAND_DEFERRED") == ServingTrafficType.DEFERRED
    assert normalize_serving_traffic_type("ON_DEMAND_OFFPEAK") == ServingTrafficType.OFFPEAK
    assert normalize_serving_traffic_type("ON_DEMAND_FLEX") == ServingTrafficType.FLEX
    assert (
        normalize_serving_traffic_type("PROVISIONED_THROUGHPUT")
        == ServingTrafficType.PROVISIONED_THROUGHPUT
    )

    dt_nov = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    dt_dec = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
    dt_jan05 = datetime(2027, 1, 5, 12, 0, 0, tzinfo=UTC)
    dt_jan15 = datetime(2027, 1, 15, 12, 0, 0, tzinfo=UTC)

    # Effective-dated SKU windows across Gemini 4 + Flash.
    flash_nov = resolve_model_pricing_sku("gemini-3.8-flash", at_time=dt_nov)
    flash_dec = resolve_model_pricing_sku("gemini-3.8-flash", at_time=dt_dec)
    flash_jan = resolve_model_pricing_sku("gemini-3.8-flash", at_time=dt_jan05)
    assert flash_nov is not None and flash_nov.input_usd_per_1m == pytest.approx(0.15)
    assert flash_dec is not None and flash_dec.input_usd_per_1m == pytest.approx(0.75)
    assert flash_jan is not None and flash_jan.input_usd_per_1m == pytest.approx(1.50)

    neon_pre = resolve_model_pricing_sku("gemini-4-neon", at_time=dt_dec)
    neon_post = resolve_model_pricing_sku("gemini-4-neon", at_time=dt_jan15)
    assert neon_pre is not None and neon_pre.long_context_threshold_tokens is None
    assert neon_pre.effective_cache_write_5m_usd_per_1m == pytest.approx(3.00)
    assert neon_post is not None and neon_post.effective_cache_write_5m_usd_per_1m == pytest.approx(
        3.75
    )

    hydro_post = resolve_model_pricing_sku("gemini-4-hydrogen", at_time=dt_jan15)
    assert hydro_post is not None and hydro_post.input_usd_per_1m == pytest.approx(1.50)
    assert hydro_post.effective_cache_write_5m_usd_per_1m == pytest.approx(1.875)

    # Tier multiplier parity (`DEFERRED`, `OFFPEAK`, `FLEX` -> 0.5x) + flat Neon >200K input.
    def _span(model: str, tier: str, ts: datetime, *, in_tok: int = 100_000, cw5: int = 0) -> float:
        rec = OTelGenAISpanRecord(
            trace_id="tr-tier",
            span_id="sp-tier",
            start_time=ts,
            end_time=ts + timedelta(seconds=1),
            latency_ms=1000.0,
            model_name=model,
            serving_traffic_type=tier,  # type: ignore[arg-type]
            input_tokens=in_tok,
            cached_input_tokens=0,
            cache_write_5m_tokens=cw5,
            output_tokens=10_000,
        )
        return compute_span_cost_usd(rec)

    std_hydro = _span("gemini-4-hydrogen", "ON_DEMAND", dt_dec)
    assert std_hydro == pytest.approx(0.225, abs=1e-12)
    assert _span("gemini-4-hydrogen", "ON_DEMAND_DEFERRED", dt_dec) == pytest.approx(
        0.5 * std_hydro, abs=1e-12
    )
    assert _span("gemini-4-hydrogen", "ON_DEMAND_OFFPEAK", dt_dec) == pytest.approx(
        0.5 * std_hydro, abs=1e-12
    )
    assert _span("gemini-4-hydrogen", "FLEX", dt_dec) == pytest.approx(0.5 * std_hydro, abs=1e-12)
    assert _span("gemini-4-hydrogen", "ON_DEMAND_PRIORITY", dt_dec) == pytest.approx(
        1.8 * std_hydro, abs=1e-12
    )

    # Neon has no >200K cliff (`250K * $3/1M + 10K * $15/1M = $0.90`) and 1.25x cache write from 2027-01-12.
    assert _span("gemini-4-neon", "STANDARD", dt_dec, in_tok=250_000) == pytest.approx(
        0.90, abs=1e-12
    )
    # 100K inclusive = 60K uncached + 40K cache_write_5m; pre-2027-01-12 = $0.30 + $0.15 = $0.45; post = $0.18 + $0.15 + $0.15 = $0.48.
    assert _span("gemini-4-neon", "STANDARD", dt_dec, in_tok=100_000, cw5=40_000) == pytest.approx(
        0.45, abs=1e-12
    )
    assert _span(
        "gemini-4-neon", "STANDARD", dt_jan15, in_tok=100_000, cw5=40_000
    ) == pytest.approx(0.48, abs=1e-12)

    # `BurstMetric1mRow` remains v1.3 backward-compatible when split fields are omitted.
    legacy_row = BurstMetric1mRow(
        minute_utc="2026-12-14T10:00:00Z",
        runtime_pool_id="rt-pool-1",
        window_sec=60,
        weighted_burndown_units=1000.0,
        committed_capacity_units=2000.0,
        peak_burst_ratio=0.5,
        pt_requests=10,
        priority_spillover_requests=0,
        standard_spillover_requests=0,
        involuntary_spillover_requests=0,
        http_429_count=3,
        gateway_failover_count=0,
        caller_retry_count=0,
    )
    assert legacy_row.rate_limit_429_count is None
    assert legacy_row.capacity_contention_429_count is None
    split_row = legacy_row.model_copy(
        update={"rate_limit_429_count": 1, "capacity_contention_429_count": 2}
    )
    assert split_row.rate_limit_429_count == 1
    assert split_row.capacity_contention_429_count == 2


@pytest.mark.unit
def test_vertex_inference_logging_preset_files() -> None:
    """Native Gemini platform inference-logging preset documents observability headers, exclusions, and error caveats."""
    preset_dir = REPO_ROOT / "presets" / "gateways" / "vertex-inference-logging"
    readme = (preset_dir / "README.md").read_text(encoding="utf-8")
    cfg = (preset_dir / "headers-config.yaml").read_text(encoding="utf-8")
    for token in (
        "aiplatform.googleapis.com/inference_request",
        "x-goog-agent-platform-observability-label-application",
        "x-vertex-ai-llm-request-type",
        "x-vertex-ai-llm-shared-request-type",
        "count-tokens",
    ):
        assert token in readme or token in cfg
    assert "error" in readme.lower() and "trafficType" in readme


def _assert_native_pt_and_claude_rows(by_req: Mapping[str, Mapping[str, object]]) -> None:
    # Native Gemini 4 PT row with `ptCharged*` burndown & `accountingResource`.
    pt = by_req["req-native-pt-01"]
    assert str(pt["request_time"]).startswith("2026-12-14T10:00:00")
    assert float(str(pt["latency_ms"])) == pytest.approx(3530.0)
    assert pt["http_status_code"] == 200
    assert pt["provider"] == "google"
    assert pt["request_model"] == "gemini-4-neon"
    assert pt["response_model"] == "gemini-4-neon"
    assert pt["upstream_endpoint_location"] == "us-central1"
    assert pt["billing_project_id"] == "showcase-project-pt"
    assert pt["pool_id"] == "projects/showcase-project-pt"
    assert pt["serving_tier"] == "PROVISIONED_THROUGHPUT"
    assert pt["requested_serving_tier"] == "PROVISIONED_THROUGHPUT"
    assert pt["tier_source"] == "server"
    assert pt["input_tokens"] == 12_000
    assert pt["cache_read_tokens"] == 4_000
    assert pt["output_tokens"] == 800
    assert pt["reasoning_tokens"] == 200
    assert float(str(pt["weighted_burndown_units"])) == pytest.approx(12_400.0)
    assert pt["trace_owner_app_id"] == "bq-eval-adk-v2"
    assert pt["traffic_type"] == "production_inference"
    assert bool(pt["traffic_type_attested"]) is True
    pt_labels = json.loads(str(pt["labels"]))
    assert pt_labels["request_type_header"] == "dedicated"
    assert pt_labels["accounting_resource"] == "projects/showcase-project-pt"

    # Native Claude 3P `rawPredictDetails`: exclusive->inclusive input, full header scan, `tier_source='server'`.
    claude = by_req["req-native-claude-01"]
    assert claude["provider"] == "anthropic"
    assert claude["request_model"] == "claude-sonnet-4-6"
    assert claude["response_model"] == "claude-sonnet-4-6"
    assert claude["upstream_endpoint_location"] == "us-east5"
    assert claude["input_tokens"] == 3_000  # 1500 + 500 + 1000
    assert claude["cache_read_tokens"] == 500
    assert claude["cache_write_5m_tokens"] == 600
    assert claude["cache_write_1h_tokens"] == 400
    assert claude["output_tokens"] == 300
    assert claude["requested_serving_tier"] == "PROVISIONED_THROUGHPUT"
    assert claude["serving_tier"] == "PRIORITY"
    assert claude["tier_source"] == "server"
    claude_labels = json.loads(str(claude["labels"]))
    assert claude_labels["request_type_header"] == "dedicated"


def _assert_native_tier_and_429_rows(by_req: Mapping[str, Mapping[str, object]]) -> None:
    # `DEFERRED` matched + `OFFPEAK` -> `STANDARD` escalation.
    deferred = by_req["req-native-deferred-01"]
    assert deferred["serving_tier"] == "DEFERRED"
    assert deferred["requested_serving_tier"] == "DEFERRED"
    assert json.loads(str(deferred["labels"]))["shared_request_type_header"] == "deferred"

    esc = by_req["req-native-esc-01"]
    assert esc["requested_serving_tier"] == "OFFPEAK"
    assert esc["serving_tier"] == "STANDARD"
    assert json.loads(str(esc["labels"]))["shared_request_type_header"] == "offpeak"

    # Native error rows -> gRPC 8 / RESOURCE_EXHAUSTED mapped to 429 + split `throttle_cause`, NULL tokens/tier.
    rl = by_req["req-native-429-rl"]
    assert rl["http_status_code"] == 429
    assert rl["error_reason"] == "RATE_LIMIT_EXCEEDED"
    assert rl["throttle_cause"] == "rate_limit_exceeded"
    assert rl["serving_tier"] is None
    assert rl["input_tokens"] is None
    assert rl["response_model"] is None

    cont = by_req["native_429_contention_01"]
    assert cont["span_id"] == "native:native_429_contention_01"
    assert cont["trace_owner_app_id"] is None
    assert cont["http_status_code"] == 429
    assert cont["error_reason"] == "INSUFFICIENT_CAPACITY_CONTENTION"
    assert cont["throttle_cause"] == "capacity_contention"
    assert cont["serving_tier"] is None
    assert cont["input_tokens"] is None


@pytest.mark.sql_runner
def test_native_inference_request_silver_adapter() -> None:
    """`silver_open.requests` parses native Gemini 1P, Claude 3P `rawPredictDetails`, `count-tokens` filter, and 429 causes."""
    with OfflineSqlRunner(RunnerConfig(current_date_utc="2026-12-14")) as runner:
        runner.load_silver_manifest(MANIFEST_PATH, schema_dir=SILVER_SCHEMA_DIR)
        runner.register_silver_file(SQL_DIR / "silver" / "capacity" / "requests.sql")

        res = runner.query(
            """
            SELECT *
            FROM `showcase-project.silver_open.requests`(
              TIMESTAMP '2026-12-14 00:00:00 UTC',
              TIMESTAMP '2026-12-15 00:00:00 UTC'
            )
            ORDER BY request_time ASC
            """
        )
        assert res.columns == schema_columns("requests")
        # 7 fixture rows minus 1 excluded `count-tokens` row = 6 rows.
        assert len(res.rows) == 6
        by_req = {str(r["client_request_id"]): r for r in res.rows}
        assert "native_count_tokens_01" not in by_req
        _assert_native_pt_and_claude_rows(by_req)
        _assert_native_tier_and_429_rows(by_req)


@pytest.mark.sql_runner
def test_native_pt_burndown_precedence_and_deferred_offpeak_gold_sql() -> None:
    """Gold cost views prefer server `weighted_burndown_units` (`ptCharged*`) and price `DEFERRED`/`OFFPEAK` at 0.5x."""
    base = datetime(2026, 12, 14, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-pt-server",
            "sp-pt-server",
            app_id="app-tier",
            model_name="gemini-4-neon",
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            input_tokens=12_000,
            cached_input_tokens=4_000,
            output_tokens=800,
            thinking_tokens=200,
            attributes={"bq_eval.client_request_id": "req-pt-server"},
            base_time=base,
        ),
        make_span(
            "tr-tier-def",
            "sp-tier-def",
            app_id="app-tier",
            model_name="gemini-4-hydrogen",
            serving_traffic_type=ServingTrafficType.DEFERRED,
            input_tokens=100_000,
            cached_input_tokens=0,
            output_tokens=10_000,
            thinking_tokens=0,
            offset_s=5,
            base_time=base,
        ),
        make_span(
            "tr-tier-off",
            "sp-tier-off",
            app_id="app-tier",
            model_name="gemini-4-hydrogen",
            serving_traffic_type=ServingTrafficType.OFFPEAK,
            input_tokens=100_000,
            cached_input_tokens=0,
            output_tokens=10_000,
            thinking_tokens=0,
            offset_s=10,
            base_time=base,
        ),
        make_span(
            "tr-tier-std",
            "sp-tier-std",
            app_id="app-tier",
            model_name="gemini-4-hydrogen",
            serving_traffic_type=ServingTrafficType.STANDARD,
            input_tokens=100_000,
            cached_input_tokens=0,
            output_tokens=10_000,
            thinking_tokens=0,
            offset_s=15,
            base_time=base,
        ),
    ]
    cfg = RunnerConfig(
        current_date_utc="2026-12-14",
        current_timestamp_utc="2026-12-14T12:00:00+00:00",
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        populate_runner_from_spans(runner, spans)
        # Seed a native PT log whose `ptCharged*` sum (9100 + 3600 = 12700) differs from recomputed (8000 + 400 + 4000 = 12400).
        runner.load_rows(
            "platform_logs._AllLogs",
            [
                {
                    "insert_id": "native-pt-override-1",
                    "timestamp": "2026-12-14T10:00:02+00:00",
                    "receive_timestamp": "2026-12-14T10:00:03+00:00",
                    "log_id": "aiplatform.googleapis.com/inference_request",
                    "log_name": "projects/showcase-project/logs/aiplatform.googleapis.com%2Finference_request",
                    "trace": "projects/showcase-project/traces/tr-pt-server",
                    "span_id": "sp-pt-server",
                    "resource": {
                        "type": "aiplatform.googleapis.com/PublisherModel",
                        "labels": {
                            "location": "us-central1",
                            "model_user_id": "gemini-4-neon",
                            "project_id": "showcase-project",
                        },
                    },
                    "labels": {},
                    "json_payload": {
                        "requestStartTime": "2026-12-14T10:00:00Z",
                        "requestDuration": "1.20s",
                        "method": "GenerateContent",
                        "trafficType": "PROVISIONED_THROUGHPUT",
                        "httpHeaders": {
                            "x-goog-agent-platform-observability-label-application": {
                                "values": ["app-tier"]
                            },
                            "x-goog-agent-platform-observability-label-client-request-id": {
                                "values": ["req-pt-server"]
                            },
                        },
                        "generateContentDetails": {
                            "usageMetadata": {
                                "promptTokenCount": 12_000,
                                "cachedContentTokenCount": 4_000,
                                "candidatesTokenCount": 800,
                                "thoughtsTokenCount": 200,
                            }
                        },
                        "provisionedThroughput": {
                            "ptChargedInputTokenCount": 9_100,
                            "ptChargedOutputTokenCount": 3_600,
                            "accountingResource": "projects/showcase-project-pt",
                        },
                    },
                    "otel": None,
                }
            ],
            extra_columns=BRONZE_LOG_EXTRA_COLS,
            append=False,
        )

        wf = {
            str(r["trace_id"]): r
            for r in runner.query(
                "SELECT trace_id, serving_traffic_type, weighted_burndown_tokens, span_cost_usd "
                "FROM `agent_eval.v_trace_waterfall` WHERE model_name != 'none'"
            ).rows
        }
        exp_rows = {
            str(r["serving_traffic_type"]): r
            for r in runner.query(
                "SELECT serving_traffic_type, spillover_span_count "
                "FROM `agent_eval.v_capacity_hourly_burndown_export` "
                "WHERE model_name = 'gemini-4-hydrogen'"
            ).rows
        }

    # Server-authoritative PT burndown (12,700) takes precedence over recomputed (12,400).
    assert float(str(wf["tr-pt-server"]["weighted_burndown_tokens"])) == pytest.approx(
        12_700.0, abs=1e-9
    )
    # `DEFERRED` & `OFFPEAK` price at exact 0.5x of `STANDARD` (`$0.225 * 0.5 = $0.1125`) and count as spillover.
    assert float(str(wf["tr-tier-std"]["span_cost_usd"])) == pytest.approx(0.225, abs=1e-12)
    assert float(str(wf["tr-tier-def"]["span_cost_usd"])) == pytest.approx(0.1125, abs=1e-12)
    assert float(str(wf["tr-tier-off"]["span_cost_usd"])) == pytest.approx(0.1125, abs=1e-12)
    assert int(str(exp_rows["DEFERRED"]["spillover_span_count"])) == 1
    assert int(str(exp_rows["OFFPEAK"]["spillover_span_count"])) == 1
    assert int(str(exp_rows["STANDARD"]["spillover_span_count"])) == 1


@pytest.mark.sql_runner
def test_429_cause_split_and_tier_transitions_region_to_hub_handoff() -> None:
    """429 cause splits and `DOWNGRADE`/`BACKUP_ESCALATION` counters flow end-to-end from regional staging to Hub views."""
    native_rows = load_jsonl_rows(NATIVE_FIXTURE_PATH)
    region = open_regional_runner(source_region="us-central1")
    hub = open_isolated_gold_hub_runner()
    try:
        region.set_current_timestamp("2026-12-14T12:00:00+00:00")
        hub.set_current_timestamp("2026-12-14T12:00:00+00:00")
        region.load_rows(
            "silver_ref.app_registry",
            [
                {
                    "app_id": "bq-eval-adk-v2",
                    "agent_id": None,
                    "apphub_application_id": "bq-eval-adk-v2",
                    "service_name": "bq-eval-adk-v2",
                    "environment": "prod",
                    "allowed_landing_places": ["test-proj.obs_traces._AllSpans"],
                    "owner": "owner@example.invalid",
                    "business_unit": "retail",
                    "risk_tier": "RL-3b",
                    "payload_profile": "ephemeral_sample",
                    "sampling_mode": "full",
                    "barrier_domain": None,
                    "runtime_lane": "agent_runtime",
                    "mrm_model_id": None,
                    "validation_expiry_date": None,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
            ],
            append=False,
        )
        region.load_rows(
            "obs_traces._AllSpans",
            [
                {
                    "trace_id": "ff11223344556677889900aabbccddee",
                    "span_id": "sp_native_429_rl",
                    "parent_span_id": None,
                    "name": "chat",
                    "kind": 3,
                    "start_time": "2026-12-14T10:05:00+00:00",
                    "end_time": "2026-12-14T10:05:01+00:00",
                    "receive_time": "2026-12-14T10:05:02+00:00",
                    "status": {"code": 2},
                    "trace_state": None,
                    "attributes": {
                        "gen_ai.operation.name": "chat",
                        "gen_ai.request.model": "gemini-4-neon",
                        "gen_ai.response.model": "gemini-4-neon",
                        "http.response.status_code": 429,
                        "bq_eval.client_request_id": "req-native-429-rl",
                    },
                    "resource": {
                        "attributes": {
                            "service.name": "bq-eval-adk-v2",
                            "apphub.application.id": "bq-eval-adk-v2",
                        }
                    },
                    "instrumentation_scope": {"name": "bq_eval.test"},
                    "events": [],
                    "links": [],
                }
            ],
            append=False,
        )
        region.load_rows(
            "silver_internal.platform_logs",
            native_rows,
            append=False,
        )
        region.load_rows(
            "silver_open.burst_metrics_1m",
            [
                {
                    "minute_utc": "2026-12-14T10:05:00+00:00",
                    "runtime_pool_id": "rt-gem4-us-c1",
                    "trace_owner_app_id": "bq-eval-adk-v2",
                    "window_sec": 60,
                    "weighted_burndown_units": 90_000.0,
                    "committed_capacity_units": 60_000.0,
                    "peak_burst_ratio": 1.5,
                    "pt_requests": 40,
                    "priority_spillover_requests": 10,
                    "standard_spillover_requests": 5,
                    "involuntary_spillover_requests": 15,
                    "http_429_count": 7,
                    "rate_limit_429_count": 2,
                    "capacity_contention_429_count": 5,
                    "gateway_failover_count": 4,
                    "caller_retry_count": 3,
                }
            ],
            append=False,
        )

        # Regional open reconciliation view sees 429 split and tier transitions directly.
        reg_rec = {
            (str(r["apphub_application_id"]), str(r["model_name"])): r
            for r in region.query(
                "SELECT apphub_application_id, model_name, server_429_count, "
                "server_rate_limit_429_count, server_capacity_contention_429_count, "
                "tier_downgrade_count, tier_backup_escalation_count, inferred_ambiguous_count, "
                "pt_eligible_involuntary_spillover_count "
                "FROM `agent_eval.v_regional_inference_request_reconciliation`"
            ).rows
        }
        claude_reg = reg_rec[("bq-eval-adk-v2", "claude-sonnet-4-6")]
        assert int(str(claude_reg["tier_downgrade_count"])) == 1
        assert int(str(claude_reg["tier_backup_escalation_count"])) == 0
        assert int(str(claude_reg["inferred_ambiguous_count"])) == 0

        hydro_reg = reg_rec[("bq-eval-adk-v2", "gemini-4-hydrogen")]
        assert int(str(hydro_reg["tier_downgrade_count"])) == 0
        assert int(str(hydro_reg["tier_backup_escalation_count"])) == 1

        neon_app_reg = reg_rec[("bq-eval-adk-v2", "gemini-4-neon")]
        assert int(str(neon_app_reg["server_429_count"])) == 1
        assert int(str(neon_app_reg["server_rate_limit_429_count"])) == 1
        assert int(str(neon_app_reg["server_capacity_contention_429_count"])) == 0
        assert int(str(neon_app_reg["inferred_ambiguous_count"])) == 0
        assert int(str(neon_app_reg["pt_eligible_involuntary_spillover_count"])) == 0

        neon_unreg = reg_rec[("unregistered_app", "gemini-4-neon")]
        assert int(str(neon_unreg["server_429_count"])) == 1
        assert int(str(neon_unreg["server_rate_limit_429_count"])) == 0
        assert int(str(neon_unreg["server_capacity_contention_429_count"])) == 1
        assert int(str(neon_unreg["inferred_ambiguous_count"])) == 0
        assert int(str(neon_unreg["pt_eligible_involuntary_spillover_count"])) == 0

        # Stage open hand-off & transfer to isolated standalone Hub (`gold-hub` mode).
        region.call_procedure(
            "agent_eval.refresh_gold_open_staging",
            "2026-12-14T09:00:00+00:00",
            "2026-12-14T11:00:00+00:00",
        )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-12-14T09:00:00+00:00",
            to_time="2026-12-14T11:00:00+00:00",
            batch_id="batch-adr079-01",
        )

        hub_rec = {
            (str(r["apphub_application_id"]), str(r["model_name"])): r
            for r in hub.query(
                "SELECT source_region, apphub_application_id, model_name, server_429_count, "
                "server_rate_limit_429_count, server_capacity_contention_429_count, "
                "tier_downgrade_count, tier_backup_escalation_count "
                "FROM `agent_eval.v_inference_request_reconciliation`"
            ).rows
        }
        assert (
            int(str(hub_rec[("bq-eval-adk-v2", "claude-sonnet-4-6")]["tier_downgrade_count"])) == 1
        )
        assert (
            int(
                str(
                    hub_rec[("bq-eval-adk-v2", "gemini-4-hydrogen")]["tier_backup_escalation_count"]
                )
            )
            == 1
        )
        assert (
            int(str(hub_rec[("bq-eval-adk-v2", "gemini-4-neon")]["server_rate_limit_429_count"]))
            == 1
        )
        assert (
            int(
                str(
                    hub_rec[("unregistered_app", "gemini-4-neon")][
                        "server_capacity_contention_429_count"
                    ]
                )
            )
            == 1
        )

        breach = hub.query(
            "SELECT source_region, http_429_count, rate_limit_429_count, "
            "capacity_contention_429_count FROM `agent_eval.v_live_slo_and_429_breaches`"
        ).rows[0]
        assert breach["source_region"] == "us-central1"
        assert int(str(breach["http_429_count"])) == 1
        assert int(str(breach["rate_limit_429_count"])) == 2
        assert int(str(breach["capacity_contention_429_count"])) == 5
    finally:
        region.close()
        hub.close()


def _native_edge_log_rows() -> list[dict[str, object]]:
    """Build native inference logs exercising 429->200 failover, CountTokens method, 0-PT burndown, and null usage."""
    base_res = {
        "type": "aiplatform.googleapis.com/PublisherModel",
        "labels": {
            "location": "us-central1",
            "model_user_id": "gemini-4-neon",
            "project_id": "showcase-project",
        },
    }
    log_name = "projects/showcase-project/logs/aiplatform.googleapis.com%2Finference_request"
    return [
        {
            "insert_id": "edge-failover-att1-429",
            "timestamp": "2026-12-14T10:10:00+00:00",
            "receive_timestamp": "2026-12-14T10:10:01+00:00",
            "log_id": "aiplatform.googleapis.com/inference_request",
            "log_name": log_name,
            "trace": "projects/showcase-project/traces/tr-failover-429",
            "span_id": "sp-failover-429",
            "resource": base_res,
            "labels": {},
            "json_payload": {
                "requestStartTime": "2026-12-14T10:10:00Z",
                "requestDuration": "0.10s",
                "method": "GenerateContent",
                "error": {"code": 8, "reason": "INSUFFICIENT_CAPACITY_CONTENTION"},
                "generateContentDetails": {"usageMetadata": None},
                "httpHeaders": {
                    "x-goog-agent-platform-observability-label-application": {
                        "values": ["app-tier"]
                    },
                    "x-goog-agent-platform-observability-label-client-request-id": {
                        "values": ["req-failover-429"]
                    },
                },
            },
            "otel": None,
        },
        {
            "insert_id": "edge-failover-att2-200",
            "timestamp": "2026-12-14T10:10:02+00:00",
            "receive_timestamp": "2026-12-14T10:10:03+00:00",
            "log_id": "aiplatform.googleapis.com/inference_request",
            "log_name": log_name,
            "trace": "projects/showcase-project/traces/tr-failover-429",
            "span_id": "sp-failover-429",
            "resource": base_res,
            "labels": {},
            "json_payload": {
                "requestStartTime": "2026-12-14T10:10:01Z",
                "requestDuration": "0.80s",
                "method": "GenerateContent",
                "trafficType": "ON_DEMAND",
                "httpHeaders": {
                    "x-goog-agent-platform-observability-label-application": {
                        "values": ["app-tier"]
                    },
                    "x-goog-agent-platform-observability-label-client-request-id": {
                        "values": ["req-failover-429"]
                    },
                    "x-vertex-ai-llm-shared-request-type": {"values": ["deferred"]},
                },
                "generateContentDetails": {
                    "usageMetadata": {
                        "promptTokenCount": 12_000,
                        "cachedContentTokenCount": 4_000,
                        "candidatesTokenCount": 800,
                        "thoughtsTokenCount": 200,
                    }
                },
                "provisionedThroughput": {
                    "ptChargedInputTokenCount": 0,
                    "ptChargedOutputTokenCount": 0,
                },
            },
            "otel": None,
        },
        {
            "insert_id": "edge-count-tokens-real-model",
            "timestamp": "2026-12-14T10:11:00+00:00",
            "receive_timestamp": "2026-12-14T10:11:01+00:00",
            "log_id": "aiplatform.googleapis.com/inference_request",
            "log_name": log_name,
            "trace": "projects/showcase-project/traces/tr-count-tok",
            "span_id": "sp-count-tok",
            "resource": base_res,
            "labels": {},
            "json_payload": {
                "requestStartTime": "2026-12-14T10:11:00Z",
                "requestDuration": "0.02s",
                "method": "CountTokens",
            },
            "otel": None,
        },
    ]


@pytest.mark.sql_runner
def test_native_error_failover_pricing_and_edge_guards() -> None:
    """Native 429 attempt 1 does not poison attempt 2 cost/floor; CountTokens method & zero PT charged fall back safely."""
    base = datetime(2026, 12, 14, 10, 10, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-failover-429",
            "sp-failover-429",
            app_id="app-tier",
            model_name="gemini-4-neon",
            serving_traffic_type=ServingTrafficType.STANDARD,
            input_tokens=12_000,
            cached_input_tokens=4_000,
            output_tokens=800,
            thinking_tokens=200,
            attributes={"bq_eval.client_request_id": "req-failover-429"},
            base_time=base,
        )
    ]
    cfg = RunnerConfig(
        current_date_utc="2026-12-14",
        current_timestamp_utc="2026-12-14T12:00:00+00:00",
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        populate_runner_from_spans(runner, spans)
        runner.load_rows(
            "platform_logs._AllLogs",
            _native_edge_log_rows(),
            extra_columns=BRONZE_LOG_EXTRA_COLS,
            append=False,
        )
        req_rows = runner.query(
            "SELECT client_request_id, attempt_index, http_status_code, requested_serving_tier, "
            "weighted_burndown_units, response_model "
            "FROM `showcase-project.silver_open.requests`("
            "TIMESTAMP '2026-12-14 10:00:00 UTC', TIMESTAMP '2026-12-14 11:00:00 UTC') "
            "ORDER BY attempt_index ASC"
        ).rows
        wf = runner.query(
            "SELECT span_cost_usd, weighted_burndown_tokens, meets_min_cache_floor, "
            "gateway_failover_attempts FROM `agent_eval.v_trace_waterfall` "
            "WHERE trace_id = 'tr-failover-429'"
        ).rows[0]

    # CountTokens row with real `model_user_id` is excluded -> only the 2 failover attempts remain.
    assert len(req_rows) == 2
    assert req_rows[0]["http_status_code"] == 429
    assert req_rows[0]["response_model"] is None
    # Unset `request_type_header` leaves `requested_serving_tier` NULL; 0+0 PT charged leaves burndown NULL.
    assert req_rows[1]["requested_serving_tier"] is None
    assert req_rows[1]["weighted_burndown_units"] is None
    # Attempt 1 429 prices at $0.00 and does not poison Attempt 2 (`$0.0396`) or `meets_min_cache_floor`.
    assert float(str(wf["span_cost_usd"])) == pytest.approx(0.0396, abs=1e-12)
    assert float(str(wf["weighted_burndown_tokens"])) == pytest.approx(12_400.0, abs=1e-9)
    assert bool(wf["meets_min_cache_floor"]) is True
    assert int(str(wf["gateway_failover_attempts"])) == 1
