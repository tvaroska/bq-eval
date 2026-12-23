"""Parity tests for live recorded native `aiplatform.googleapis.com/inference_request` logs."""

from __future__ import annotations

import json
from collections.abc import Mapping

import pytest

from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner
from bq_eval.runner.engine.fixtures import coerce_nested
from bq_eval.runner.engine.loader import OfflineSqlRunner
from bq_eval.runner.engine.sqlite_udfs import normalize_bq_timestamp
from tests.conftest import REPO_ROOT, SQL_DIR
from tests.support import SILVER_SCHEMA_DIR, schema_columns

MANIFEST_PATH = REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json"
REQUESTS_SQL = SQL_DIR / "silver" / "capacity" / "requests.sql"
RECONCILIATION_SQL = SQL_DIR / "gold" / "regional" / "request_reconciliation.sql"


def _assert_recorded_gemini_rows(by_req: Mapping[str, Mapping[str, object]]) -> None:
    std = by_req["req-rec-gem38-std-01"]
    assert std["request_time"] == "2026-12-23T02:54:02.612187+00:00"
    assert std["provider"] == "google"
    assert std["request_model"] == "gemini-3.8-flash"
    assert std["response_model"] == "gemini-3.8-flash"
    assert std["upstream_endpoint_location"] == "global"
    assert std["trace_id"] is None
    assert std["span_id"] == "1111222233334444"
    assert std["input_tokens"] == 7
    assert std["output_tokens"] is None
    assert std["reasoning_tokens"] == 13
    assert std["serving_tier"] == "STANDARD"
    assert std["requested_serving_tier"] is None
    assert std["tier_source"] == "server"
    assert std["trace_owner_app_id"] == "bq-eval-adk-v2"
    assert std["traffic_type"] == "production_inference"
    assert bool(std["traffic_type_attested"]) is True
    assert std["http_status_code"] == 200

    # `requestStartTime` is 27.8s before `log_timestamp` (02:54:31.939180).
    flex = by_req["req-rec-gem38-flex-01"]
    assert flex["request_time"] == "2026-12-23T02:54:04.140052+00:00"
    assert float(str(flex["latency_ms"])) == pytest.approx(27799.127704)
    assert flex["serving_tier"] == "FLEX"
    assert flex["requested_serving_tier"] == "FLEX"
    assert flex["tier_source"] == "server"
    assert flex["traffic_type"] == "agent_gym_eval"
    assert flex["span_id"] == "native:zDcra8zrCIWUl7oPv7asaQ"

    # 8-digit fractional `requestStartTime` (`...01967134Z`) truncates cleanly to microseconds.
    deferred = by_req["req-rec-gem38-def-01"]
    assert deferred["request_time"] == "2026-12-23T02:54:32.019671+00:00"
    assert deferred["requested_serving_tier"] == "DEFERRED"
    assert deferred["serving_tier"] == "STANDARD"

    offpeak = by_req["req-rec-gem38-off-01"]
    assert offpeak["requested_serving_tier"] == "OFFPEAK"
    assert offpeak["serving_tier"] == "STANDARD"
    assert offpeak["output_tokens"] == 1
    assert offpeak["reasoning_tokens"] == 11
    assert offpeak["traffic_type"] is None
    assert offpeak["traffic_type_attested"] is None

    stream = by_req["req-rec-gem38-stream-01"]
    assert stream["request_time"] == "2026-12-23T02:54:35.895660+00:00"
    assert stream["http_status_code"] == 200
    assert stream["input_tokens"] == 7
    assert stream["output_tokens"] is None
    assert stream["reasoning_tokens"] == 12

    stop = by_req["req-rec-gem38-stop-01"]
    assert (stop["input_tokens"], stop["output_tokens"], stop["reasoning_tokens"]) == (5, 1, 95)
    assert stop["span_id"] == "7777888899990000"

    tracehdr = by_req["req-rec-gem38-tracehdr-01"]
    assert tracehdr["trace_id"] == "99990000111122223333444455556666"
    assert tracehdr["span_id"] == "9999000011112222"
    assert (tracehdr["input_tokens"], tracehdr["output_tokens"], tracehdr["reasoning_tokens"]) == (
        2,
        1,
        76,
    )


def _assert_recorded_gemini4_rows(by_req: Mapping[str, Mapping[str, object]]) -> None:
    g4h_std = by_req["req-rec-gem4h-std-01"]
    assert g4h_std["request_model"] == "gemini-4-hydrogen"
    assert g4h_std["requested_serving_tier"] == "PRIORITY"
    assert g4h_std["serving_tier"] == "STANDARD"
    assert (g4h_std["input_tokens"], g4h_std["output_tokens"], g4h_std["reasoning_tokens"]) == (
        41,
        None,
        16,
    )

    bare = by_req["6zcra_PxAqiSsbwP_ITa2A8"]
    assert bare["span_id"] == "native:6zcra_PxAqiSsbwP_ITa2A8"
    assert bare["trace_id"] is None
    assert bare["trace_owner_app_id"] is None
    assert bare["requested_serving_tier"] is None
    assert bare["serving_tier"] == "STANDARD"
    assert bare["provider"] == "google"
    assert bare["request_model"] == "gemini-4-hydrogen"

    ded_429 = by_req["req-rec-gem4h-ded-01"]
    assert ded_429["http_status_code"] == 429
    assert ded_429["error_reason"] is None
    assert ded_429["throttle_cause"] is None
    assert ded_429["serving_tier"] is None
    assert ded_429["requested_serving_tier"] == "PROVISIONED_THROUGHPUT"
    assert ded_429["tier_source"] == "inferred_ambiguous"
    assert ded_429["input_tokens"] is None
    assert ded_429["response_model"] is None

    g4h_prio = by_req["req-rec-gem4h-prio-01"]
    assert g4h_prio["requested_serving_tier"] == "PRIORITY"
    assert g4h_prio["serving_tier"] == "STANDARD"
    assert (g4h_prio["input_tokens"], g4h_prio["output_tokens"], g4h_prio["reasoning_tokens"]) == (
        39,
        2,
        31,
    )

    g4n = by_req["req-rec-gem4n-stop-01"]
    assert g4n["request_model"] == "gemini-4-neon"
    assert g4n["requested_serving_tier"] == "DEFERRED"
    assert g4n["serving_tier"] == "STANDARD"
    assert (g4n["input_tokens"], g4n["output_tokens"], g4n["reasoning_tokens"]) == (39, 2, 60)


def _assert_recorded_claude_error_rows(by_req: Mapping[str, Mapping[str, object]]) -> None:
    for global_404_id in (
        "RTcra8n8GvqA6dgPj6eW8A0",
        "RTcra-uHN7WNwuoP-dqAuAM",
        "Rjcra6W8BvPClb4PofXukQ8",
    ):
        row = by_req[global_404_id]
        assert row["http_status_code"] == 404
        assert row["provider"] == "anthropic"
        assert row["request_model"] == "claude-sonnet-5-5"
        assert row["response_model"] is None
        assert row["upstream_endpoint_location"] == "global"
        assert row["requested_serving_tier"] == "STANDARD"

    reg_404 = by_req["Rjcra-LaJZSG49oP79y48A4"]
    assert reg_404["http_status_code"] == 404
    assert reg_404["upstream_endpoint_location"] == "us-east5"
    assert reg_404["requested_serving_tier"] is None

    # Both PT-exceeded and TPM-quota live 429s omit `error.reason` and `error.details`.
    ded_429 = by_req["req-rec-clop46-ded-01"]
    assert ded_429["http_status_code"] == 429
    assert ded_429["error_reason"] is None
    assert ded_429["throttle_cause"] is None
    assert ded_429["requested_serving_tier"] == "PROVISIONED_THROUGHPUT"
    assert ded_429["serving_tier"] is None
    assert ded_429["input_tokens"] is None

    quota_429 = by_req["req-rec-cls55-429-01"]
    assert quota_429["http_status_code"] == 429
    assert quota_429["request_model"] == "claude-sonnet-5-5"
    assert quota_429["error_reason"] is None
    assert quota_429["throttle_cause"] is None
    assert quota_429["requested_serving_tier"] is None
    assert quota_429["serving_tier"] is None
    assert quota_429["input_tokens"] is None


def _assert_recorded_claude_ok_rows(by_req: Mapping[str, Mapping[str, object]]) -> None:
    std = by_req["req-rec-clop46-std-01"]
    assert std["request_time"] == "2026-12-23T03:45:47.790985+00:00"
    assert std["provider"] == "anthropic"
    assert std["request_model"] == "claude-opus-4-6"
    assert std["response_model"] == "claude-opus-4-6"
    assert std["upstream_endpoint_location"] == "us-east5"
    assert std["trace_id"] == "a1b2c3d4e5f60718a1b2c3d4e5f60701"
    assert std["span_id"] == "a1b2c3d4e5f60701"
    assert (std["input_tokens"], std["output_tokens"]) == (10, 4)
    assert std["serving_tier"] == "STANDARD"
    assert std["tier_source"] == "server"
    assert std["requested_serving_tier"] is None
    assert json.loads(str(std["labels"]))["request_type_header"] == "standard"

    # Partner endpoint rewrote sent `shared` -> `standard`; requested tier stays NULL instead of guessed.
    cw5 = by_req["req-rec-clop46-cw5-01"]
    assert (
        cw5["input_tokens"],
        cw5["cache_read_tokens"],
        cw5["cache_write_5m_tokens"],
        cw5["cache_write_1h_tokens"],
        cw5["output_tokens"],
    ) == (8410, 0, 8401, 0, 4)
    assert cw5["requested_serving_tier"] is None
    cw5_labels = json.loads(str(cw5["labels"]))
    assert cw5_labels["request_type_header"] == "standard"
    assert cw5_labels["shared_request_type_header"] == "standard"

    cr5 = by_req["req-rec-clop46-cr5-01"]
    assert (
        cr5["input_tokens"],
        cr5["cache_read_tokens"],
        cr5["cache_write_5m_tokens"],
        cr5["cache_write_1h_tokens"],
        cr5["output_tokens"],
    ) == (8410, 8401, 0, 0, 4)
    assert cr5["requested_serving_tier"] is None

    cw1h = by_req["req-rec-clop46-cw1h-01"]
    assert (
        cw1h["input_tokens"],
        cw1h["cache_read_tokens"],
        cw1h["cache_write_5m_tokens"],
        cw1h["cache_write_1h_tokens"],
        cw1h["output_tokens"],
    ) == (8410, 0, 0, 8401, 4)
    assert cw1h["traffic_type"] == "agent_gym_eval"
    assert cw1h["requested_serving_tier"] is None

    stream = by_req["req-rec-clop46-stream-01"]
    assert stream["request_time"] == "2026-12-23T03:46:07.843016+00:00"
    assert (stream["input_tokens"], stream["output_tokens"]) == (10, 4)
    assert stream["tier_source"] == "server"
    assert stream["span_id"] == "native:AEQra5e4K5SG49oP79y48A4"


@pytest.mark.sql_runner
def test_recorded_native_inference_requests_silver_adapter() -> None:
    """`silver_open.requests` parses all 24 live recorded Gemini + Claude rows (excluding `count-tokens`)."""
    with OfflineSqlRunner(RunnerConfig(current_date_utc="2026-12-23")) as runner:
        runner.load_silver_manifest(MANIFEST_PATH, schema_dir=SILVER_SCHEMA_DIR)
        runner.register_silver_file(REQUESTS_SQL)

        res = runner.query(
            """
            SELECT *
            FROM `showcase-project.silver_open.requests`(
              TIMESTAMP '2026-12-23 00:00:00 UTC',
              TIMESTAMP '2026-12-24 00:00:00 UTC'
            )
            ORDER BY request_time ASC, client_request_id ASC
            """
        )
        assert res.columns == schema_columns("requests")
        assert len(res.rows) == 23
        assert all(r["billing_project_id"] == "showcase-project" for r in res.rows)

        by_req = {str(r["client_request_id"]): r for r in res.rows}
        assert len(by_req) == 23
        assert "req-rec-cl-ct-01" not in by_req
        assert "7UMra_LPAoiD49oP086rKQ" not in by_req

        _assert_recorded_gemini_rows(by_req)
        _assert_recorded_gemini4_rows(by_req)
        _assert_recorded_claude_ok_rows(by_req)
        _assert_recorded_claude_error_rows(by_req)


@pytest.mark.sql_runner
def test_native_requests_publisher_precedence_and_nanosecond_cast() -> None:
    """Offline `SAFE_CAST` matches BigQuery on >6-digit/comma timestamps; `publisher` and `resource_container` normalize."""
    for bad_ts in (
        "2026-12-23T02:54:35.8956601Z",
        "2026-12-23T02:54:35.0000000Z",
        "2026-12-23T02:54:35,123456Z",
        "2026-12-23T02:54:35,123456789Z",
    ):
        with pytest.raises(ValueError, match="microsecond format"):
            normalize_bq_timestamp(bad_ts)

    # `coerce_nested` keeps its never-raises contract on sub-microsecond nested timestamp strings.
    ns_str = "2026-12-24T01:02:00.123456789Z"
    assert coerce_nested(ns_str, path=("events", "time")) == ns_str

    with OfflineSqlRunner(RunnerConfig(current_date_utc="2026-12-23")) as runner:
        cast_row = runner.query(
            """
            SELECT
              SAFE_CAST('2026-12-23T02:54:35.8956601Z' AS TIMESTAMP) AS ns7,
              SAFE_CAST('2026-12-23T02:54:32.01967134Z' AS TIMESTAMP) AS ns8,
              SAFE_CAST('2026-12-23T02:54:35.895660121Z' AS TIMESTAMP) AS ns9,
              SAFE_CAST('2026-12-23T02:54:35.0000000Z' AS TIMESTAMP) AS zero7,
              SAFE_CAST('2026-12-23T02:54:35,123456Z' AS TIMESTAMP) AS comma6,
              SAFE_CAST('2026-12-23T02:54:35,123456789Z' AS TIMESTAMP) AS comma9,
              SAFE_CAST('2026-12-23T02:54:35.1234567+02:00' AS TIMESTAMP) AS off7,
              SAFE_CAST(REGEXP_REPLACE('2026-12-23T02:54:35.1234567+02:00', r'(\\.\\d{6})\\d+', r'\\1') AS TIMESTAMP) AS off7_fix,
              SAFE_CAST('2026-12-23 02:54:35.1234567 UTC' AS TIMESTAMP) AS utc7,
              SAFE_CAST('2026-12-23 02:54:35.123456 UTC' AS TIMESTAMP) AS utc6,
              SAFE_CAST('2026-12-23T02:54:35.8Z' AS TIMESTAMP) AS frac1,
              SAFE_CAST('2026-12-23T02:54:35.895660Z' AS TIMESTAMP) AS us6
            """
        ).rows[0]
        assert cast_row == {
            "ns7": None,
            "ns8": None,
            "ns9": None,
            "zero7": None,
            "comma6": None,
            "comma9": None,
            "off7": None,
            "off7_fix": "2026-12-23T00:54:35.123456+00:00",
            "utc7": None,
            "utc6": "2026-12-23T02:54:35.123456+00:00",
            "frac1": "2026-12-23T02:54:35.800000+00:00",
            "us6": "2026-12-23T02:54:35.895660+00:00",
        }

        runner.load_silver_manifest(MANIFEST_PATH, schema_dir=SILVER_SCHEMA_DIR)
        runner.load_rows(
            "platform_logs._AllLogs",
            [
                {
                    "insert_id": "partner_pub_01",
                    "json_payload": json.dumps(
                        {
                            "method": "RAW_PREDICT",
                            "rawPredictDetails": {
                                "usageMetadata": {"input_tokens": 12, "output_tokens": 3}
                            },
                            "requestDuration": "0.5s",
                            "request_time": "2026-12-24T01:00:00.123456789Z",
                            "trafficType": "ON_DEMAND",
                        }
                    ),
                    "labels": "{}",
                    "log_id": "aiplatform.googleapis.com/inference_request",
                    "log_name": "projects/showcase-project/logs/aiplatform.googleapis.com%2Finference_request",
                    "otel": None,
                    "receive_timestamp": "2026-12-24 01:00:01.000000",
                    "resource": {
                        "labels": json.dumps(
                            {
                                "location": "us-central1",
                                "model_user_id": "partner-model-1",
                                "project_id": "showcase-project-explicit",
                                "publisher": " MistralAI ",
                                "resource_container": "showcase-project",
                            }
                        ),
                        "type": "aiplatform.googleapis.com/PublisherModel",
                    },
                    "severity": "INFO",
                    "span_id": None,
                    "text_payload": None,
                    "timestamp": "2026-12-24 01:00:00.623456",
                    "trace": None,
                },
                {
                    "insert_id": "partner_pub_02",
                    "json_payload": json.dumps(
                        {
                            "method": "RAW_PREDICT",
                            "requestStartTime": "not-a-timestamp",
                            "trafficType": "ON_DEMAND",
                        }
                    ),
                    "labels": "{}",
                    "log_id": "aiplatform.googleapis.com/inference_request",
                    "log_name": "projects/showcase-project/logs/aiplatform.googleapis.com%2Finference_request",
                    "otel": None,
                    "receive_timestamp": "2026-12-24 01:01:01.000000",
                    "resource": {
                        "labels": json.dumps(
                            {
                                "location": "us-central1",
                                "model_user_id": "gemini-3.8-flash",
                                "publisher": "   ",
                                "resource_container": "projects/showcase-project-rc",
                            }
                        ),
                        "type": "aiplatform.googleapis.com/PublisherModel",
                    },
                    "severity": "INFO",
                    "span_id": None,
                    "text_payload": None,
                    "timestamp": "2026-12-24 01:01:00.500000",
                    "trace": None,
                },
                {
                    "insert_id": "partner_pub_03",
                    "json_payload": json.dumps(
                        {
                            "method": "GENERATE_CONTENT",
                            "requestStartTime": None,
                            "trafficType": "ON_DEMAND",
                        }
                    ),
                    "labels": "{}",
                    "log_id": "aiplatform.googleapis.com/inference_request",
                    "log_name": "projects/showcase-project/logs/aiplatform.googleapis.com%2Finference_request",
                    "otel": None,
                    "receive_timestamp": "2026-12-24 01:02:01.000000",
                    "resource": {
                        "labels": json.dumps(
                            {
                                "location": "global",
                                "model_user_id": "gemini-3.8-flash",
                                "publisher": "google",
                                "resource_container": "showcase-project",
                            }
                        ),
                        "type": "aiplatform.googleapis.com/PublisherModel",
                    },
                    "severity": "INFO",
                    "span_id": None,
                    "text_payload": ns_str,
                    "timestamp": "2026-12-24 01:02:00.250000",
                    "trace": None,
                },
            ],
            append=True,
        )
        raw_tp = runner.query(
            "SELECT text_payload FROM `platform_logs._AllLogs` WHERE insert_id = 'partner_pub_03'"
        ).rows
        assert raw_tp == ({"text_payload": ns_str},)

        runner.register_silver_file(REQUESTS_SQL)
        rows = runner.query(
            """
            SELECT client_request_id, provider, billing_project_id, request_time
            FROM `showcase-project.silver_open.requests`(
              TIMESTAMP '2026-12-24 00:00:00 UTC',
              TIMESTAMP '2026-12-25 00:00:00 UTC'
            )
            ORDER BY client_request_id ASC
            """
        ).rows
        assert rows == (
            {
                "client_request_id": "partner_pub_01",
                "provider": "mistralai",
                "billing_project_id": "showcase-project-explicit",
                "request_time": "2026-12-24T01:00:00.123456+00:00",
            },
            {
                "client_request_id": "partner_pub_02",
                "provider": "google",
                "billing_project_id": "showcase-project-rc",
                "request_time": "2026-12-24T01:01:00.500000+00:00",
            },
            {
                "client_request_id": "partner_pub_03",
                "provider": "google",
                "billing_project_id": "showcase-project",
                "request_time": "2026-12-24T01:02:00.250000+00:00",
            },
        )


@pytest.mark.sql_runner
def test_recorded_native_inference_reconciliation_excludes_ambiguous_standard() -> None:
    """`gold_inference_request_reconciliation` excludes partner-rewritten `standard` from spillover and bypass."""
    cfg = RunnerConfig(
        current_date_utc="2026-12-23",
        current_timestamp_utc="2026-12-23T12:00:00+00:00",
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        runner.load_silver_manifest(MANIFEST_PATH, schema_dir=SILVER_SCHEMA_DIR)
        rec_rows = {
            (str(r["usage_hour"]), str(r["apphub_application_id"]), str(r["model_name"])): r
            for r in runner.query(
                """
                SELECT usage_hour, apphub_application_id, model_name,
                  server_request_count, server_429_count,
                  server_rate_limit_429_count, server_capacity_contention_429_count,
                  tier_downgrade_count, tier_backup_escalation_count,
                  inferred_ambiguous_count,
                  pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count
                FROM `agent_eval.gold_inference_request_reconciliation`(
                  TIMESTAMP '2026-12-23 00:00:00 UTC',
                  TIMESTAMP '2026-12-24 00:00:00 UTC'
                )
                """
            ).rows
        }

    claude = rec_rows[("2026-12-23T03:00:00+00:00", "bq-eval-adk-v2", "claude-opus-4-6")]
    assert claude["server_request_count"] == 6
    assert claude["server_429_count"] == 1
    assert claude["server_rate_limit_429_count"] == 0
    assert claude["server_capacity_contention_429_count"] == 0
    assert claude["inferred_ambiguous_count"] == 0
    assert claude["pt_eligible_involuntary_spillover_count"] == 0
    assert claude["intentional_shared_bypass_count"] == 0

    flash_02 = rec_rows[("2026-12-23T02:00:00+00:00", "bq-eval-adk-v2", "gemini-3.8-flash")]
    assert flash_02["intentional_shared_bypass_count"] == 3
    assert flash_02["pt_eligible_involuntary_spillover_count"] == 3
    assert flash_02["tier_backup_escalation_count"] == 2

    hydro_02 = rec_rows[("2026-12-23T02:00:00+00:00", "bq-eval-adk-v2", "gemini-4-hydrogen")]
    assert hydro_02["server_429_count"] == 1
    assert hydro_02["tier_downgrade_count"] == 2
    assert hydro_02["intentional_shared_bypass_count"] == 2
    assert hydro_02["pt_eligible_involuntary_spillover_count"] == 0

    # Verify `req_clock` does not let server `standard` mask a span's `shared` header or inflate unset spans.
    with OfflineSqlRunner(cfg) as runner:
        runner.load_silver_manifest(MANIFEST_PATH, schema_dir=SILVER_SCHEMA_DIR)
        runner.register_silver_file(REQUESTS_SQL)
        runner.register_sql(
            """
            CREATE OR REPLACE TABLE FUNCTION `showcase-project.silver_open.model_calls`(
              from_time TIMESTAMP,
              to_time TIMESTAMP
            ) AS (
              SELECT 'req-rec-clop46-cw5-01' AS client_request_id, 'a1b2c3d4e5f60703' AS span_id,
                TIMESTAMP '2026-12-23 03:46:02 UTC' AS start_time, 'bq-eval-adk-v2' AS trace_owner_app_id,
                'span-only-shared' AS request_model, 'span-only-shared' AS response_model,
                200 AS http_status_code, 0 AS caller_retry_count, 9 AS input_tokens,
                0 AS cache_read_tokens, 0 AS cache_write_tokens, 4 AS output_tokens,
                0 AS reasoning_tokens, 'STANDARD' AS serving_tier,
                JSON_OBJECT('request_type_header', 'shared') AS labels
              UNION ALL
              SELECT 'req-rec-clop46-std-01', 'a1b2c3d4e5f60701',
                TIMESTAMP '2026-12-23 03:45:47 UTC', 'bq-eval-adk-v2',
                'span-only-unset', 'span-only-unset',
                200, 0, 10, 0, 0, 4, 0, 'STANDARD', CAST(NULL AS JSON)
            );
            """
        )
        runner.register_silver_file(RECONCILIATION_SQL)
        span_rec = {
            str(r["model_name"]): r
            for r in runner.query(
                """
                SELECT model_name, pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count
                FROM `agent_eval.gold_inference_request_reconciliation`(
                  TIMESTAMP '2026-12-23 00:00:00 UTC',
                  TIMESTAMP '2026-12-24 00:00:00 UTC'
                )
                WHERE model_name IN ('span-only-shared', 'span-only-unset')
                """
            ).rows
        }
    assert span_rec["span-only-shared"] == {
        "model_name": "span-only-shared",
        "pt_eligible_involuntary_spillover_count": 0,
        "intentional_shared_bypass_count": 1,
    }
    assert span_rec["span-only-unset"] == {
        "model_name": "span-only-unset",
        "pt_eligible_involuntary_spillover_count": 0,
        "intentional_shared_bypass_count": 0,
    }


@pytest.mark.unit
def test_vertex_inference_logging_preset_live_wire_contract() -> None:
    """Preset documents explicit trace-id header, `countTokens` exclusion, and `resource_container`."""
    preset_dir = REPO_ROOT / "presets" / "gateways" / "vertex-inference-logging"
    readme = (preset_dir / "README.md").read_text(encoding="utf-8")
    cfg = (preset_dir / "headers-config.yaml").read_text(encoding="utf-8")
    assert "x-goog-agent-platform-observability-label-trace-id" in cfg
    assert "x-goog-agent-platform-observability-label-trace-id" in readme
    assert "countTokens" in cfg and "countTokens" in readme
    assert "resource_container" in readme
    assert "STREAM_RAW_PREDICT" in readme
