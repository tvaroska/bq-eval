"""Silver `M19-0` capacity and governance objects (`requests`, `burst_metrics_1m`, SCD-2 tables)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.loader import OfflineSqlRunner

pytestmark = pytest.mark.sql_runner


REPO_ROOT = Path(__file__).resolve().parent.parent
SILVER_SQL_DIR = REPO_ROOT / "sql" / "silver"
SCHEMA_DIR = SILVER_SQL_DIR / "schema"
MANIFEST_PATH = REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json"


def _expected_columns(schema_name: str) -> tuple[str, ...]:
    raw = json.loads((SCHEMA_DIR / f"{schema_name}.json").read_text(encoding="utf-8"))
    return tuple(str(col["name"]) for col in raw)


def test_requests_rows() -> None:
    """`silver_open.requests` deduplicates 1:N gateway attempts, resolves caller app, and enforces 3P `inferred_ambiguous`."""
    with OfflineSqlRunner(RunnerConfig(current_date_utc="2026-11-26")) as runner:
        runner.load_silver_manifest(MANIFEST_PATH, schema_dir=SCHEMA_DIR)
        runner.register_silver_file(SILVER_SQL_DIR / "capacity" / "requests.sql")

        res = runner.query(
            """
            SELECT *
            FROM `showcase-project.silver_open.requests`(
              TIMESTAMP '2026-11-25 00:00:00 UTC',
              TIMESTAMP '2026-11-26 00:00:00 UTC'
            )
            ORDER BY client_request_id ASC, attempt_index ASC
            """
        )
        assert res.columns == _expected_columns("requests")
        assert len(res.rows) == 4

        by_key = {(str(r["client_request_id"]), int(str(r["attempt_index"]))): r for r in res.rows}

        # 1:N failover leg 1 (deduped latest receive_timestamp latency_ms=80.0 over 85.0)
        leg1 = by_key[("req-failover-001", 1)]
        assert leg1["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
        assert leg1["span_id"] == "span_gw_call_01"
        assert leg1["response_id"] is None
        assert leg1["trace_owner_app_id"] == "bq-eval-adk-v2"
        assert leg1["serving_tier"] == "PROVISIONED_THROUGHPUT"
        assert leg1["tier_source"] == "server"
        assert leg1["http_status_code"] == 429
        assert leg1["latency_ms"] == 80.0
        assert leg1["state_mode"] == "stateful_cmek_gateway"
        assert leg1["runtime_pool_id"] == "rt-flash-us-c1"
        assert bool(leg1["thought_signature_present"]) is True
        assert bool(leg1["traffic_type_attested"]) is True

        # 1:N failover leg 2 (PRIORITY spillover HTTP 200 with 5m cache write)
        leg2 = by_key[("req-failover-001", 2)]
        assert leg2["response_id"] == "resp_gw_001"
        assert leg2["serving_tier"] == "PRIORITY"
        assert leg2["tier_source"] == "server"
        assert leg2["http_status_code"] == 200
        assert leg2["cache_write_5m_tokens"] == 500
        assert leg2["cache_write_1h_tokens"] == 0
        assert leg2["output_tokens"] == 300
        assert leg2["reasoning_tokens"] == 100

        # Honest 3P shared spillover pool without server TrafficType -> forced inferred_ambiguous
        claude_shared = by_key[("req-3p-claude-001", 1)]
        assert claude_shared["provider"] == "anthropic"
        assert claude_shared["tier_source"] == "inferred_ambiguous"
        assert claude_shared["runtime_pool_id"] == "rt-claude-us-e5"
        assert claude_shared["state_mode"] == "zdr_stateless"
        assert claude_shared["cache_write_1h_tokens"] == 1000

        # Dedicated no-spillover 3P pool + unregistered shadow caller -> inferred + NULL trace_owner_app_id
        claude_ded = by_key[("req-3p-claude-002", 1)]
        assert claude_ded["tier_source"] == "inferred"
        assert claude_ded["trace_owner_app_id"] is None
        assert claude_ded["traffic_type"] is None
        assert claude_ded["traffic_type_attested"] is None


def test_capacity_tables_and_burst_metrics_loaded_columns() -> None:
    """SCD-2 capacity governance tables and `burst_metrics_1m` match their JSON schemas."""
    with OfflineSqlRunner(RunnerConfig(current_date_utc="2026-11-26")) as runner:
        runner.load_silver_manifest(MANIFEST_PATH, schema_dir=SCHEMA_DIR)
        for dataset, table_name in (
            ("silver_ref", "capacity_pools"),
            ("silver_ref", "capacity_allocations"),
            ("silver_ref", "allowed_models"),
            ("silver_open", "burst_metrics_1m"),
        ):
            res = runner.query(f"SELECT * FROM `showcase-project.{dataset}.{table_name}`")  # noqa: S608
            assert res.columns == _expected_columns(table_name)
            assert len(res.rows) >= 2


def _cap_bronze_span(  # noqa: PLR0913
    trace_id: str,
    span_id: str,
    app_id: str,
    start_ts: str,
    end_ts: str,
    *,
    input_tokens: int,
    output_tokens: int,
    client_req_id: str,
) -> dict[str, object]:
    return {
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": None,
        "name": "generate_content",
        "kind": 2,
        "start_time": start_ts,
        "end_time": end_ts,
        "receive_time": end_ts,
        "status": {"code": 1, "message": ""},
        "trace_state": "",
        "attributes": json.dumps(
            {
                "gen_ai.operation.name": "generate_content",
                "gen_ai.request.model": "gemini-3.8-flash",
                "gen_ai.input.messages": [{"role": "user", "text": "q"}],
                "gen_ai.output.messages": [{"role": "assistant", "text": "a"}],
                "gen_ai.usage.input_tokens": input_tokens,
                "gen_ai.usage.output_tokens": output_tokens,
                "bq_eval.client_request_id": client_req_id,
            }
        ),
        "resource": {
            "attributes": json.dumps(
                {
                    "apphub.application.id": app_id,
                    "service.name": f"{app_id}-svc",
                    "deployment.environment.name": "prod",
                }
            )
        },
        "instrumentation_scope": {"name": "bq_eval.test", "version": "1.0"},
        "events": [],
        "links": [],
    }


def test_reconciliation_uses_span_tokens() -> None:
    """`S-32`: `v_inference_request_reconciliation` compares raw `model_calls` span tokens vs gateway `requests`."""
    from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner

    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T14:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        runner.load_rows(
            "silver_ref.app_registry",
            [
                {
                    "app_id": aid,
                    "service_name": f"{aid}-svc",
                    "environment": "prod",
                    "business_unit": "retail",
                    "risk_tier": "RL-3b",
                    "payload_profile": "full",
                    "sampling_mode": "full",
                    "allowed_landing_places": '["obs_traces._AllSpans"]',
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
                for aid in ("rec-drift-app", "rec-zero-app", "rec-hour-app")
            ],
            append=True,
        )
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _cap_bronze_span(
                    "tr-rec-drift",
                    "sp-rec-drift",
                    "rec-drift-app",
                    "2026-11-21T10:05:00+00:00",
                    "2026-11-21T10:05:01+00:00",
                    input_tokens=150_000,
                    output_tokens=1_000,
                    client_req_id="req-rec-drift",
                ),
                _cap_bronze_span(
                    "tr-rec-zero",
                    "sp-rec-zero",
                    "rec-zero-app",
                    "2026-11-21T11:05:00+00:00",
                    "2026-11-21T11:05:01+00:00",
                    input_tokens=4_000,
                    output_tokens=1_000,
                    client_req_id="req-rec-zero",
                ),
                _cap_bronze_span(
                    "tr-rec-hour",
                    "sp-rec-hour",
                    "rec-hour-app",
                    "2026-11-21T11:59:59+00:00",
                    "2026-11-21T12:00:01+00:00",
                    input_tokens=10_000,
                    output_tokens=500,
                    client_req_id="req-rec-hour",
                ),
            ],
            append=False,
        )
        runner.load_rows(
            "platform_logs._AllLogs",
            [
                {
                    "insert_id": "gw-rec-1",
                    "timestamp": "2026-11-21T10:05:00+00:00",
                    "receive_timestamp": "2026-11-21T10:05:02+00:00",
                    "log_id": "inference_request",
                    "log_name": "projects/showcase-project/logs/inference_request",
                    "trace": "projects/showcase-project/traces/tr-rec-drift",
                    "span_id": "sp-rec-drift",
                    "labels": "{}",
                    "json_payload": json.dumps(
                        {
                            "client_request_id": "req-rec-drift",
                            "attempt_index": 1,
                            "trace_owner_app_id": "rec-drift-app",
                            "request_model": "gemini-3.8-flash",
                            "response_model": "gemini-3.8-flash",
                            "provider": "google",
                            "serving_tier": "STANDARD",
                            "http_status_code": 200,
                            "input_tokens": 300_000,
                            "output_tokens": 2_000,
                        }
                    ),
                },
                {
                    "insert_id": "gw-rec-2",
                    "timestamp": "2026-11-21T11:05:00+00:00",
                    "receive_timestamp": "2026-11-21T11:05:02+00:00",
                    "log_id": "inference_request",
                    "log_name": "projects/showcase-project/logs/inference_request",
                    "trace": "projects/showcase-project/traces/tr-rec-zero",
                    "span_id": "sp-rec-zero",
                    "labels": "{}",
                    "json_payload": json.dumps(
                        {
                            "client_request_id": "req-rec-zero",
                            "attempt_index": 1,
                            "trace_owner_app_id": "rec-zero-app",
                            "request_model": "gemini-3.8-flash",
                            "response_model": "gemini-3.8-flash",
                            "provider": "google",
                            "serving_tier": "STANDARD",
                            "http_status_code": 200,
                            "input_tokens": 0,
                            "output_tokens": 0,
                        }
                    ),
                },
                {
                    "insert_id": "gw-rec-3",
                    "timestamp": "2026-11-21T12:00:01+00:00",
                    "receive_timestamp": "2026-11-21T12:00:02+00:00",
                    "log_id": "inference_request",
                    "log_name": "projects/showcase-project/logs/inference_request",
                    "trace": "projects/showcase-project/traces/tr-rec-hour",
                    "span_id": "sp-rec-hour",
                    "labels": "{}",
                    "json_payload": json.dumps(
                        {
                            "client_request_id": "req-rec-hour",
                            "attempt_index": 1,
                            "trace_owner_app_id": "rec-hour-app",
                            "request_model": "gemini-3.8-flash",
                            "response_model": "gemini-3.8-flash",
                            "provider": "google",
                            "serving_tier": "STANDARD",
                            "http_status_code": 200,
                            "input_tokens": 10_000,
                            "output_tokens": 500,
                        }
                    ),
                },
            ],
            append=True,
        )
        rows = {
            str(r["apphub_application_id"]): dict(r)
            for r in runner.query(
                "SELECT * FROM `agent_eval.v_inference_request_reconciliation`"
            ).rows
        }
        drift = rows["rec-drift-app"]
        assert int(str(drift["otel_total_tokens"])) == 151_000
        assert int(str(drift["server_total_tokens"])) == 302_000
        assert float(str(drift["token_drift_pct"])) == -50.0
        assert drift["reconciliation_status"] == "DRIFT_ALERT"

        zero = rows["rec-zero-app"]
        assert int(str(zero["otel_total_tokens"])) == 5_000
        assert int(str(zero["server_total_tokens"])) == 0
        assert float(str(zero["token_drift_pct"])) == 100.0
        assert zero["reconciliation_status"] == "DRIFT_ALERT"

        hour = rows["rec-hour-app"]
        assert hour["reconciliation_status"] == "RECONCILED"
        assert float(str(hour["token_drift_pct"])) == 0.0


def test_last_of_eleven_attempts_wins() -> None:
    """`A-23`: Typed numeric & per-key `ORDER BY`, non-zero offsets, `STRING_AGG`, and `BQ_JSON_ARRAY_AGG`."""
    from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner

    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T14:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _cap_bronze_span(
                    "tr-11-att",
                    "sp-11-att",
                    "att11-app",
                    "2026-11-21T10:00:00+00:00",
                    "2026-11-21T10:00:05+00:00",
                    input_tokens=1_000,
                    output_tokens=100,
                    client_req_id="req-11-att",
                )
            ],
            append=False,
        )
        gw_rows = [
            {
                "insert_id": f"gw-att-{idx:02d}",
                "timestamp": "2026-11-21T10:00:01+00:00",
                "receive_timestamp": "2026-11-21T10:00:02+00:00",
                "log_id": "inference_request",
                "log_name": "projects/showcase-project/logs/inference_request",
                "trace": "projects/showcase-project/traces/tr-11-att",
                "span_id": "sp-11-att",
                "labels": "{}",
                "json_payload": json.dumps(
                    {
                        "client_request_id": "req-11-att",
                        "attempt_index": idx,
                        "trace_owner_app_id": "att11-app",
                        "request_model": "gemini-3.8-flash",
                        "response_model": "gemini-3.8-flash",
                        "provider": "google",
                        "serving_tier": "PRIORITY"
                        if idx == 11
                        else ("FLEX" if idx == 9 else "STANDARD"),
                        "http_status_code": 200 if idx == 11 else 429,
                        "input_tokens": 1_000,
                        "output_tokens": 100 if idx == 11 else 0,
                    }
                ),
            }
            for idx in range(1, 12)
        ]
        runner.load_rows("platform_logs._AllLogs", gw_rows, append=True)
        cost_row = runner.query(
            "SELECT serving_traffic_type, gateway_failover_attempts "
            "FROM `agent_eval.gold_call_costs`(TIMESTAMP '2026-11-21 09:00:00 UTC', TIMESTAMP '2026-11-21 11:00:00 UTC') "
            "WHERE span_id = 'sp-11-att'"
        ).rows[0]
        assert cost_row["serving_traffic_type"] == "PRIORITY"
        assert int(str(cost_row["gateway_failover_attempts"])) == 10

        # Verify numeric DESC, non-zero SAFE_OFFSET(1), mixed ASC/DESC, STRING_AGG DESC, and JSON ARRAY_AGG DESC.
        runner.load_rows(
            "agent_eval.tmp_a23_probe",
            [
                {"grp": "g", "v": "m2", "k": 2, "tie": "b"},
                {"grp": "g", "v": "m10", "k": 10, "tie": "a"},
                {"grp": "g", "v": "m1", "k": 1, "tie": "c"},
                {"grp": "g", "v": "m10_b", "k": 10, "tie": "z"},
            ],
            append=False,
        )
        probe = runner.query(
            """
            SELECT
              ARRAY_AGG(v ORDER BY k DESC, tie ASC)[SAFE_OFFSET(0)] AS top_val,
              ARRAY_AGG(v ORDER BY k DESC, tie ASC)[SAFE_OFFSET(1)] AS second_val,
              STRING_AGG(v, ',' ORDER BY k ASC, tie ASC) AS asc_joined,
              STRING_AGG(v, ',' ORDER BY k DESC, tie ASC) AS desc_joined,
              TO_JSON(ARRAY_AGG(v ORDER BY k DESC, tie ASC)) AS json_desc
            FROM `agent_eval.tmp_a23_probe`
            GROUP BY grp
            """
        ).rows[0]
        assert probe["top_val"] == "m10"
        assert probe["second_val"] == "m10_b"
        assert probe["asc_joined"] == "m1,m2,m10,m10_b"
        assert probe["desc_joined"] == "m10,m10_b,m2,m1"
        assert json.loads(str(probe["json_desc"])) == ["m10", "m10_b", "m2", "m1"]


def test_requests_margin() -> None:
    """`S-37`: `requests` reads only platform logs, applies `${READ_MARGIN_MINUTES}`, and separates unindexed attempts."""
    from bq_eval.runner.engine.bronze_bridge import BRONZE_LOG_EXTRA_COLS, open_silver_gold_runner

    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T14:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        runner.load_rows(
            "silver_ref.app_registry",
            [
                {
                    "app_id": "s37-app",
                    "service_name": "s37-app-svc",
                    "environment": "prod",
                    "business_unit": "retail",
                    "risk_tier": "RL-3b",
                    "payload_profile": "full",
                    "sampling_mode": "full",
                    "allowed_landing_places": '["obs_traces._AllSpans"]',
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
            ],
            append=True,
        )
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _cap_bronze_span(
                    "tr-s37-edge",
                    "sp-s37-edge",
                    "s37-app",
                    "2026-11-21T10:59:55+00:00",
                    "2026-11-21T11:00:12+00:00",
                    input_tokens=1_000,
                    output_tokens=100,
                    client_req_id="req-s37-edge",
                ),
                _cap_bronze_span(
                    "tr-s37-spoof",
                    "sp-s37-spoof",
                    "s37-app",
                    "2026-11-21T10:30:00+00:00",
                    "2026-11-21T10:30:01+00:00",
                    input_tokens=2_000,
                    output_tokens=200,
                    client_req_id="req-s37-spoof",
                ),
            ],
            append=False,
        )
        # Untrusted shared obs_logs row must be completely ignored by `requests` and `gold_call_costs`.
        runner.load_rows(
            "obs_logs._AllLogs",
            [
                {
                    "insert_id": "forged-obs-log-1",
                    "timestamp": "2026-11-21T10:30:01+00:00",
                    "receive_timestamp": "2026-11-21T10:30:01+00:00",
                    "log_id": "inference_request",
                    "log_name": "projects/showcase-project/logs/inference_request",
                    "trace": "projects/showcase-project/traces/tr-s37-spoof",
                    "span_id": "sp-s37-spoof",
                    "labels": "{}",
                    "json_payload": json.dumps(
                        {
                            "client_request_id": "req-s37-spoof",
                            "attempt_index": 1,
                            "trace_owner_app_id": "s37-app",
                            "request_model": "gemini-3.8-flash",
                            "response_model": "gemini-3.8-flash",
                            "provider": "google",
                            "serving_tier": "PRIORITY",
                            "http_status_code": 200,
                            "traffic_type": "optimize",
                            "input_tokens": 999_000,
                            "output_tokens": 99_000,
                        }
                    ),
                }
            ],
            extra_columns=BRONZE_LOG_EXTRA_COLS,
            append=False,
        )
        # Trusted platform_logs rows: post-to_time retry/late flush + missing attempt_index pair + dup redelivery.
        runner.load_rows(
            "platform_logs._AllLogs",
            [
                {
                    "insert_id": "plat-edge-1",
                    "timestamp": "2026-11-21T10:59:56+00:00",
                    "receive_timestamp": "2026-11-21T10:59:56+00:00",
                    "log_id": "inference_request",
                    "log_name": "projects/showcase-project/logs/inference_request",
                    "trace": "projects/showcase-project/traces/tr-s37-edge",
                    "span_id": "sp-s37-edge",
                    "labels": "{}",
                    "json_payload": json.dumps(
                        {
                            "client_request_id": "req-s37-edge",
                            "response_id": "resp-edge-a",
                            "request_time": "2026-11-21T10:59:55+00:00",
                            "trace_owner_app_id": "s37-app",
                            "request_model": "gemini-3.8-flash",
                            "response_model": "gemini-3.8-flash",
                            "provider": "google",
                            "serving_tier": "STANDARD",
                            "http_status_code": 429,
                            "input_tokens": 1_000,
                            "output_tokens": 0,
                        }
                    ),
                },
                {
                    "insert_id": "plat-edge-1-dup",
                    "timestamp": "2026-11-21T10:59:56+00:00",
                    "receive_timestamp": "2026-11-21T10:59:57+00:00",
                    "log_id": "inference_request",
                    "log_name": "projects/showcase-project/logs/inference_request",
                    "trace": "projects/showcase-project/traces/tr-s37-edge",
                    "span_id": "sp-s37-edge",
                    "labels": "{}",
                    "json_payload": json.dumps(
                        {
                            "client_request_id": "req-s37-edge",
                            "response_id": "resp-edge-a",
                            "request_time": "2026-11-21T10:59:55+00:00",
                            "trace_owner_app_id": "s37-app",
                            "request_model": "gemini-3.8-flash",
                            "response_model": "gemini-3.8-flash",
                            "provider": "google",
                            "serving_tier": "STANDARD",
                            "http_status_code": 429,
                            "input_tokens": 1_000,
                            "output_tokens": 0,
                        }
                    ),
                },
                {
                    "insert_id": "plat-edge-2",
                    "timestamp": "2026-11-21T11:00:12+00:00",
                    "receive_timestamp": "2026-11-21T11:00:12+00:00",
                    "log_id": "inference_request",
                    "log_name": "projects/showcase-project/logs/inference_request",
                    "trace": "projects/showcase-project/traces/tr-s37-edge",
                    "span_id": "sp-s37-edge",
                    "labels": "{}",
                    "json_payload": json.dumps(
                        {
                            "client_request_id": "req-s37-edge",
                            "response_id": "resp-edge-b",
                            "request_time": "2026-11-21T11:00:10+00:00",
                            "trace_owner_app_id": "s37-app",
                            "request_model": "gemini-3.8-flash",
                            "response_model": "gemini-3.8-flash",
                            "provider": "google",
                            "serving_tier": "PRIORITY",
                            "http_status_code": 200,
                            "traffic_type": "production_inference",
                            "input_tokens": 1_000,
                            "output_tokens": 100,
                        }
                    ),
                },
            ],
            extra_columns=BRONZE_LOG_EXTRA_COLS,
            append=False,
        )

        # Window [10:00, 11:00) captures both margin attempts without collapsing missing attempt_index.
        win1 = runner.query(
            "SELECT client_request_id, response_id, attempt_index, http_status_code, input_tokens "
            "FROM `silver_open.requests`(TIMESTAMP '2026-11-21 10:00:00 UTC', TIMESTAMP '2026-11-21 11:00:00 UTC') "
            "ORDER BY attempt_index ASC"
        ).rows
        assert len(win1) == 2
        assert [int(str(r["attempt_index"])) for r in win1] == [1, 2]
        assert [str(r["response_id"]) for r in win1] == ["resp-edge-a", "resp-edge-b"]

        # Adjacent window [11:00, 12:00) does not double-count attempt 2.
        win2 = runner.query(
            "SELECT * FROM `silver_open.requests`(TIMESTAMP '2026-11-21 11:00:00 UTC', TIMESTAMP '2026-11-21 12:00:00 UTC')"
        ).rows
        assert win2 == ()

        # Spoofed obs_logs row never replaces span tokens or marks traffic_type_attested = TRUE.
        spoof_cost = runner.query(
            "SELECT uncached_input_tokens, output_tokens, serving_traffic_type, traffic_type_attested "
            "FROM `agent_eval.gold_call_costs`(TIMESTAMP '2026-11-21 10:00:00 UTC', TIMESTAMP '2026-11-21 11:00:00 UTC') "
            "WHERE span_id = 'sp-s37-spoof'"
        ).rows[0]
        assert int(str(spoof_cost["uncached_input_tokens"])) == 2_000
        assert int(str(spoof_cost["output_tokens"])) == 200
        assert spoof_cost["serving_traffic_type"] == "STANDARD"
        assert spoof_cost["traffic_type_attested"] is None

        edge_cost = runner.query(
            "SELECT COUNT(*) AS row_count, MAX(serving_traffic_type) AS serving_traffic_type, "
            "MAX(gateway_failover_attempts) AS failovers "
            "FROM `agent_eval.gold_call_costs`(TIMESTAMP '2026-11-21 10:00:00 UTC', TIMESTAMP '2026-11-21 11:00:00 UTC') "
            "WHERE span_id = 'sp-s37-edge'"
        ).rows[0]
        assert int(str(edge_cost["row_count"])) == 1
        assert edge_cost["serving_traffic_type"] == "PRIORITY"
        assert int(str(edge_cost["failovers"])) == 1
