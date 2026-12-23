"""Runners, seeds and readers that more than one test file uses.

Plain functions live here, fixtures in `conftest.py`; a test file never imports from another test file.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix
from bq_eval.core.engine.sql_render import bootstrap_statements, render_sql
from bq_eval.runner.contract.spec import OFFLINE_DEPLOY_SETTINGS, RunnerConfig, RunnerQueryResult
from bq_eval.runner.engine.bronze_bridge import (
    BRONZE_LOG_EXTRA_COLS,
    BRONZE_SPAN_EXTRA_COLS,
    SHAPE3_EXTRA_COLS,
    copy_runner,
    populate_runner_from_spans,
)
from bq_eval.runner.engine.fixtures import EXPLICIT_TS_RE, coerce_nested, load_jsonl_rows
from bq_eval.runner.engine.loader import EmptyQueryResultError, OfflineSqlRunner
from bq_eval.runner.engine.sqlite_udfs import normalize_bq_timestamp
from tests.conftest import SQL_DIR, make_eval_result_row, make_span, seed_sme_confusion

SILVER_SCHEMA_DIR = SQL_DIR / "silver" / "schema"
BASE_TIME = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
WINDOW_FROM = "2026-11-25T09:00:00+00:00"
WINDOW_TO = "2026-11-25T11:00:00+00:00"

_CLOCK_DATE = "2026-11-25"
_CLOCK_TIMESTAMP = "2026-11-25T12:00:00+00:00"
_booted: dict[tuple[str, ...], OfflineSqlRunner] = {}


def schema_columns(name: str) -> tuple[str, ...]:
    """Column names of the Silver schema file `sql/silver/schema/<name>.json`, in file order."""
    columns = json.loads((SILVER_SCHEMA_DIR / f"{name}.json").read_text(encoding="utf-8"))
    return tuple(str(column["name"]) for column in columns)


def open_regional_runner(
    *,
    source_region: str,
    session_user: str = "full-staging-sa@example.invalid",
) -> OfflineSqlRunner:
    """Return a fresh 720 h Silver + Gold runner stamped with `source_region`, with no rows loaded.

    The `--mode gold` bootstrap is registered once per region and session user; every call gets
    its own copy. The SQL files must therefore not change while a test session runs.
    """
    config = RunnerConfig(
        current_date_utc=_CLOCK_DATE,
        current_timestamp_utc=_CLOCK_TIMESTAMP,
        default_dataset="agent_eval",
        session_user=session_user,
    )
    key = ("gold", source_region, session_user)
    if key not in _booted:
        template = OfflineSqlRunner(config)
        for bronze_table, extra_cols in (
            ("obs_traces._AllSpans", BRONZE_SPAN_EXTRA_COLS),
            ("platform_traces._AllSpans", BRONZE_SPAN_EXTRA_COLS),
            ("obs_logs._AllLogs", BRONZE_LOG_EXTRA_COLS),
            ("platform_logs._AllLogs", BRONZE_LOG_EXTRA_COLS),
            ("silver_restricted.shape3_payloads", SHAPE3_EXTRA_COLS),
        ):
            template.load_rows(bronze_table, (), extra_columns=extra_cols)
            sqlite_name = template._resolve_sqlite_table_name(bronze_table)
            if sqlite_name in template._table_columns:
                template._ddl_table_columns[sqlite_name] = template._table_columns[sqlite_name]
        for _, stmt in bootstrap_statements(
            DeploySettings(
                mode="gold",
                project_id="test-proj",
                gold_lookback_hours=720,
                source_region=source_region,
            )
        ):
            template.register_sql(stmt)
        template.clear_temp_stages()
        _booted[key] = template
    return copy_runner(_booted[key], config)


def open_isolated_gold_hub_runner() -> OfflineSqlRunner:
    """Return a fresh runner that holds only the rendered `--mode gold-hub` SQL.

    It has no `silver_*`, `agent_eval_internal` or Bronze table, so a hub object that reads
    outside the hub fails at query time. The bootstrap is registered once per session; every
    call gets its own copy.
    """
    config = RunnerConfig(
        current_date_utc=_CLOCK_DATE,
        current_timestamp_utc=_CLOCK_TIMESTAMP,
        default_dataset="agent_eval",
    )
    key = ("gold-hub",)
    if key not in _booted:
        template = OfflineSqlRunner(config)
        for _, stmt in bootstrap_statements(DeploySettings(mode="gold-hub", project_id="hub-proj")):
            template.register_sql(stmt)
        template.clear_temp_stages()
        _booted[key] = template
    return copy_runner(_booted[key], config)


CALIBRATING_LABELS = ConfusionMatrix(tp=12, fn=1, tn=8, fp=1)


def calibrating_traffic(
    app_id: str,
    *,
    tag: str,
    base_time: datetime = BASE_TIME,
    attributes: Mapping[str, object] | None = None,
) -> tuple[list[OTelGenAISpanRecord], list[dict[str, object]]]:
    """Twelve rule-passing traces of `app_id` outside any outcome, and a passing verdict for each.

    Returns the spans (ten minutes after `base_time`) and the `eval_results` rows (one minute
    later). Loaded with a test's own rows and followed by
    `seed_sme_confusion(runner, app_id, CALIBRATING_LABELS)`, they make the judge of `app_id`
    calibrated, so its verdicts decide "verified" instead of leaving it unknown. No outcome count
    changes.
    """
    spans = [
        make_span(
            f"tr-{tag}-cal-{i:02d}",
            f"sp-{tag}-cal-{i:02d}",
            app_id=app_id,
            offset_s=600 + i,
            base_time=base_time,
            attributes=attributes,
        )
        for i in range(12)
    ]
    evaluated_at = (base_time + timedelta(minutes=11)).isoformat()
    verdicts = [
        make_eval_result_row(
            f"ver-{tag}-cal-{i:02d}",
            f"run-{tag}-cal",
            span.trace_id,
            app_id,
            evaluated_at=evaluated_at,
        )
        for i, span in enumerate(spans)
    ]
    return spans, verdicts


def seed_region_workload(
    region: OfflineSqlRunner,
    *,
    prefix: str,
    app_id: str,
    business_unit: str,
    bq_cost_usd: float,
) -> None:
    """Seed `region` with 18 traces of `app_id` (6 over the latency limit), four closed outcomes,
    one query-cost row, a verdict per trace and SME labels for two strata."""
    spans = [
        *[
            make_span(
                f"tr-{prefix}-ok-{i:02d}",
                f"sp-{prefix}-ok-{i:02d}",
                app_id=app_id,
                outcome_id=f"out-{prefix}-{i % 4}",
                offset_s=i,
                base_time=BASE_TIME,
                attributes={
                    "gcp.apphub.business_unit": business_unit,
                    "bq_eval.tenant_id": f"tenant-{prefix}-{i % 2}",
                },
            )
            for i in range(12)
        ],
        *[
            make_span(
                f"tr-{prefix}-slow-{i:02d}",
                f"sp-{prefix}-slow-{i:02d}",
                app_id=app_id,
                outcome_id=f"out-{prefix}-{i % 4}",
                latency_ms=7_500.0,
                offset_s=30 + i,
                base_time=BASE_TIME,
                attributes={
                    "gcp.apphub.business_unit": business_unit,
                    "bq_eval.tenant_id": f"tenant-{prefix}-0",
                },
            )
            for i in range(6)
        ],
    ]
    bq_jobs = [
        BqQueryCostRow(
            job_id=f"job-{prefix}-1",
            apphub_application_id=app_id,
            outcome_id=f"out-{prefix}-0",
            total_bytes_billed=1024**3,
            total_slot_ms=400,
            pricing_mode="on_demand",
            query_cost_usd=bq_cost_usd,
        )
    ]
    populate_runner_from_spans(region, spans, bq_query_jobs=bq_jobs)
    region.load_rows(
        "silver_internal.workflow_events_sor",
        [
            {
                "event_id": f"ev-close-{prefix}-{idx}",
                "event_time": "2026-11-25T10:05:00+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": f"out-{prefix}-{idx}",
                "trace_id": f"tr-{prefix}-ok-{idx:02d}",
                "payload_json": json.dumps(
                    {
                        "outcome_status": "succeeded" if idx < 3 else "failed",
                        "evaluation_score_label": "verified",
                    }
                ),
            }
            for idx in range(4)
        ],
        append=True,
    )
    region.load_rows(
        "agent_eval_internal.eval_results",
        [
            {
                "eval_id": f"ev-{prefix}-{sp.trace_id}",
                "eval_run_id": f"run-{prefix}-1",
                "trace_id": sp.trace_id,
                "apphub_application_id": app_id,
                "rubric_id": "groundedness_4pt_v1",
                "rubric_version": "1.0",
                "judge_model": "gemini-3.8-flash",
                "judge_model_snapshot_id": "gemini-3.8-flash-001",
                "judge_prompt_sha256": "test-prompt-sha256-v1",
                "seed": 42,
                "sampling_stratum": "ERROR_OR_SLA_TAIL" if sp.latency_ms > 5000 else "CANARY_5PCT",
                "rule0_pass": True,
                "reasoning_trace": f"PRIVATE_RATIONALE_{prefix.upper()}",
                "ordinal_score": 4 if idx % 4 != 0 else 1,
                "binary_pass": idx % 4 != 0,
                "judge_status": "SCORED",
                "judge_input_tokens": 500,
                "judge_output_tokens": 50,
                "judge_thinking_tokens": 0,
                "evaluated_at": "2026-11-25T10:06:00+00:00",
            }
            for idx, sp in enumerate(spans)
        ],
        append=True,
    )
    seed_sme_confusion(
        region,
        app_id,
        ConfusionMatrix(tp=16, fn=1, tn=8, fp=1),
        sampling_stratum="HEALTHY_POPULATION",
    )
    seed_sme_confusion(
        region,
        app_id,
        ConfusionMatrix(tp=14, fn=1, tn=7, fp=1),
        sampling_stratum="ERROR_OR_SLA_TAIL",
    )


def seed_shared_app_region(  # noqa: PLR0913
    region: OfflineSqlRunner,
    *,
    tag: str,
    input_tokens: int,
    bq_cost_usd: float,
    funded_gsus: float,
    pool_id: str,
    model_eol: str,
) -> None:
    """Seed identical `apphub_application_id` + `outcome_id` with region-specific metrics."""
    app_id = "shared-global-app"
    partner_id = "shared-partner-app"
    spans = [
        *[
            make_span(
                f"tr-{tag}-ok-{i:02d}",
                f"sp-{tag}-ok-{i:02d}",
                app_id=app_id,
                outcome_id=f"out-shared-{i % 2}",
                session_id=f"sess-shared-{tag}",
                input_tokens=input_tokens,
                output_tokens=200,
                latency_ms=400.0 if tag == "us" else 6_200.0,
                http_status_code=200 if i > 0 else 429,
                offset_s=i,
                base_time=BASE_TIME,
                attributes={
                    "gcp.apphub.business_unit": "retail",
                    "bq_eval.tenant_id": f"tenant-{tag}",
                },
            )
            for i in range(6)
        ],
        make_span(
            f"tr-{tag}-partner-0",
            f"sp-{tag}-partner-0",
            app_id=partner_id,
            outcome_id="out-partner-0",
            input_tokens=input_tokens,
            output_tokens=100,
            offset_s=20,
            base_time=BASE_TIME,
            attributes={
                "gcp.apphub.business_unit": "retail",
                "apphub.external": "true",
            },
        ),
    ]
    bq_jobs = [
        BqQueryCostRow(
            job_id=f"job-{tag}-shared",
            apphub_application_id=app_id,
            outcome_id="out-shared-0",
            total_bytes_billed=1024**3,
            total_slot_ms=500,
            pricing_mode="on_demand",
            query_cost_usd=bq_cost_usd,
        )
    ]
    populate_runner_from_spans(region, spans, bq_query_jobs=bq_jobs)
    region_name = "us-central1" if tag == "us" else "europe-west1"
    region.load_rows(
        "silver_ref.capacity_pools",
        [
            {
                "order_id": f"ord-{tag}",
                "pool_id": pool_id,
                "runtime_pool_id": pool_id,
                "cloud_provider": "gcp",
                "scope_key": f"gcp:{region_name}:gemini-3.8-flash",
                "model": "gemini-3.8-flash",
                "region": region_name,
                "committed_units": 100.0,
                "unit_rate": 1.2 if tag == "us" else 2.4,
                "reserved_capacity_tpm": 3_000_000.0,
                "renewal_type": "FIXED_TERM",
                "expiry_date": "2027-01-01",
                "min_cache_tokens": 2048,
                "supports_priority_paygo": True,
                "emits_traffic_type": True,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=True,
    )
    region.load_rows(
        "silver_ref.capacity_allocations",
        [
            {
                "allocation_id": f"alloc-{tag}",
                "pool_id": pool_id,
                "order_id": f"ord-{tag}",
                "runtime_pool_id": pool_id,
                "app_id": app_id,
                "business_unit": "retail",
                "cost_center": f"CC-{tag.upper()}",
                "funded_units": funded_gsus,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=True,
    )
    region.load_rows(
        "silver_ref.allowed_models",
        [
            {
                "provider": "google",
                "model": "gemini-3.8-flash",
                "region": region_name,
                "environment": "prod",
                "business_unit": "retail",
                "risk_tier": "RL-3b",
                "app_id": app_id,
                "is_allowed": True,
                "invokable_status": "active",
                "zdr_allowed": True,
                "lifecycle_tier": "long_term_ga",
                "eol_date": model_eol,
                "deprecation_notice_days": 90,
                "migration_target_model": f"gemini-4-{tag}",
                "min_cache_tokens": 2048,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=True,
    )
    region.load_rows(
        "silver_open.burst_metrics_1m",
        [
            {
                "minute_utc": "2026-11-25T10:00:00+00:00",
                "runtime_pool_id": pool_id,
                "trace_owner_app_id": app_id,
                "risk_tier": "RL-3b",
                "window_sec": 60,
                "weighted_burndown_units": 25_000.0 if tag == "us" else 90_000.0,
                "committed_capacity_units": 100.0,
                "peak_burst_ratio": 1.15 if tag == "us" else 2.40,
                "pt_requests": 50,
                "priority_spillover_requests": 2 if tag == "us" else 9,
                "standard_spillover_requests": 0,
                "involuntary_spillover_requests": 1 if tag == "us" else 4,
                "http_429_count": 1 if tag == "us" else 7,
                "gateway_failover_count": 0,
                "caller_retry_count": 0,
            }
        ],
        append=True,
    )
    region.load_rows(
        "silver_internal.workflow_events_sor",
        [
            {
                "event_id": f"ev-close-{tag}-{idx}",
                "event_time": "2026-11-25T10:05:00+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": f"out-shared-{idx}",
                "trace_id": f"tr-{tag}-ok-{idx:02d}",
                "payload_json": json.dumps(
                    {
                        "outcome_status": "succeeded",
                        "evaluation_score_label": "verified",
                    }
                ),
            }
            for idx in range(2)
        ],
        append=True,
    )
    region.load_rows(
        "silver_internal.workflow_events_app",
        [
            {
                "event_id": f"ev-nudge-{tag}-1",
                "event_time": "2026-11-25T10:04:00+00:00",
                "event_type": "feedback.thumbs_up",
                "source_system": "ui",
                "outcome_id": "out-shared-0",
                "trace_id": f"tr-{tag}-ok-00",
                "nudge_id": "nudge-shared-1",
                "payload_json": "{}",
            }
        ],
        append=True,
    )
    region.load_rows(
        "agent_eval_internal.eval_results",
        [
            {
                "eval_id": f"ev-{tag}-{sp.trace_id}",
                "eval_run_id": f"run-{tag}-1",
                "trace_id": sp.trace_id,
                "apphub_application_id": app_id,
                "rubric_id": "groundedness_4pt_v1",
                "rubric_version": "1.0",
                "judge_model": "gemini-3.8-flash",
                "judge_model_snapshot_id": "gemini-3.8-flash-001",
                "judge_prompt_sha256": "test-prompt-sha256-v1",
                "seed": 42,
                "sampling_stratum": "CANARY_5PCT",
                "rule0_pass": True,
                "reasoning_trace": f"PRIVATE_{tag}",
                "ordinal_score": 4,
                "binary_pass": True,
                "judge_status": "SCORED",
                "judge_input_tokens": 300,
                "judge_output_tokens": 50,
                "judge_thinking_tokens": 0,
                "evaluated_at": "2026-11-25T10:06:00+00:00",
            }
            for sp in spans
            if sp.resolved_application_id == app_id
        ],
        append=True,
    )
    seed_sme_confusion(
        region,
        app_id,
        ConfusionMatrix(tp=12, fn=1, tn=6, fp=1),
        sampling_stratum="HEALTHY_POPULATION",
    )


def run_rendered_gcs_bridge_offline(
    region: OfflineSqlRunner,
    hub: OfflineSqlRunner,
    export_sql: str,
    load_sql: str,
    *,
    drop_table_row: str | None = None,
) -> None:
    """Execute rendered Mode-3 `(export_sql, load_sql)` via an in-memory GCS Parquet store."""
    from bq_eval.core.engine.sql_text import split_sql_statements

    gcs_store: dict[str, tuple[tuple[str, ...], list[dict[str, Any]]]] = {}
    export_re = re.compile(
        r"(?is)^EXPORT\s+DATA\s+OPTIONS\s*\([^)]*uri\s*=\s*'([^']+)'[^)]*\)\s*AS\s+([\s\S]+)$"
    )
    export_preamble: list[str] = []
    export_selects: list[tuple[str, str]] = []
    for stmt in split_sql_statements(export_sql):
        em = export_re.match(stmt)
        if em is not None:
            export_selects.append((em.group(1), em.group(2).strip()))
        else:
            export_preamble.append(stmt)
    region.execute_script(";\n".join(export_preamble) + ";")
    batch_m = re.search(r"DECLARE\s+v_batch\s+STRING\s+DEFAULT\s+('[^']+')", export_sql)
    from_m = re.search(
        r"DECLARE\s+v_from\s+TIMESTAMP\s+DEFAULT\s+(TIMESTAMP\s+'[^']+')", export_sql
    )
    to_m = re.search(r"DECLARE\s+v_to\s+TIMESTAMP\s+DEFAULT\s+(TIMESTAMP\s+'[^']+')", export_sql)
    v_batch_lit = batch_m.group(1) if batch_m else "'xfer-us-central1-gcs-bridge'"
    v_from_lit = from_m.group(1) if from_m else "TIMESTAMP '2026-11-25 09:00:00.000000 UTC'"
    v_to_lit = to_m.group(1) if to_m else "TIMESTAMP '2026-11-25 11:00:00.000000 UTC'"
    # Capture EXPORT DATA queries while region temp tables remain active on the same connection.
    for uri, select_sql in export_selects:
        sql_with_vars = (
            select_sql.replace("v_batch", v_batch_lit)
            .replace("v_from", v_from_lit)
            .replace("v_to", v_to_lit)
        )
        res = region.query(sql_with_vars)
        rows = [dict(r) for r in res.rows]
        if drop_table_row and f"/{drop_table_row}/" in uri and rows:
            rows = rows[:-1]
        gcs_store[uri] = (res.columns, rows)

    load_re = re.compile(
        r"(?is)LOAD\s+DATA\s+OVERWRITE\s+`[^.]+\.([^`]+)`[\s\S]*?uris\s*=\s*\['([^']+)'\]\s*\);"
    )
    loaded_uris: list[tuple[str, str]] = []

    def _strip_load(match: re.Match[str]) -> str:
        loaded_uris.append((match.group(1), match.group(2)))
        return ""

    executable_load_sql = load_re.sub(_strip_load, load_sql)
    for stage_fqn, uri in loaded_uris:
        cols, rows = gcs_store[uri]
        hub.load_rows(stage_fqn, rows, extra_columns=cols, append=False)
    hub.execute_script(executable_load_sql)


def _json_strings_equal(actual: str, expected: str) -> bool:
    if not (actual[:1] in "{[" and expected[:1] in "{["):
        return False
    try:
        return bool(json.loads(actual) == json.loads(expected))
    except json.JSONDecodeError:
        return False


def _values_match(actual: object, expected: object) -> bool:
    matched = False
    if isinstance(expected, bool):
        matched = actual in (0, 1, True, False) and bool(actual) is expected
    elif isinstance(expected, int):
        matched = type(actual) is int and actual == expected
    elif isinstance(expected, (dict, list)) and isinstance(actual, str):
        try:
            matched = json.loads(actual) == coerce_nested(expected)
        except json.JSONDecodeError:
            matched = False
    elif isinstance(expected, str) and isinstance(actual, str):
        if actual == expected:
            matched = True
        elif EXPLICIT_TS_RE.fullmatch(expected) and EXPLICIT_TS_RE.fullmatch(actual):
            matched = normalize_bq_timestamp(actual) == normalize_bq_timestamp(expected)
        else:
            matched = _json_strings_equal(actual, expected)
    else:
        matched = actual == expected
    return matched


def _rows_match(actual: Mapping[str, object], expected: Mapping[str, object]) -> bool:
    if set(actual.keys()) != set(expected.keys()):
        return False
    return all(_values_match(actual[k], expected[k]) for k in expected)


def assert_query_matches(
    runner: OfflineSqlRunner,
    sql: str,
    expected: Sequence[Mapping[str, object]] | Path,
) -> RunnerQueryResult:
    """Run `sql` on `runner` and fail loudly if empty for non-empty expected rows or on row mismatch.

    Takes an `OfflineSqlRunner`, BigQuery SQL string, and expected rows (sequence of mappings or
    path to a JSONL file). Returns the `RunnerQueryResult` on match; raises
    `EmptyQueryResultError` on silent 0-row output for non-empty expectations or `AssertionError`
    on row mismatch.
    """
    expected_rows = (
        load_jsonl_rows(expected) if isinstance(expected, Path) else [dict(r) for r in expected]
    )
    result = runner.query(sql)
    if expected_rows and not result.rows:
        raise EmptyQueryResultError(
            f"Query returned 0 rows for non-empty expected set ({len(expected_rows)} rows). "
            f"Transpiled SQLite SQL: {result.sqlite_sql}"
        )
    actual_rows = [dict(r) for r in result.rows]
    if len(actual_rows) != len(expected_rows) or not all(
        _rows_match(a, e) for a, e in zip(actual_rows, expected_rows, strict=True)
    ):
        first_diff = next(
            (
                f"row {i}: actual={a!r} expected={e!r}"
                for i, (a, e) in enumerate(zip(actual_rows, expected_rows, strict=False))
                if not _rows_match(a, e)
            ),
            f"actual_len={len(actual_rows)} expected_len={len(expected_rows)}",
        )
        raise AssertionError(
            f"Query rows mismatch ({len(actual_rows)} vs {len(expected_rows)}): {first_diff}"
        )
    return result


def extract_selected_candidates_query(  # noqa: PLR0913
    quota_sql: str,
    *,
    rubric_id: str = "groundedness_4pt_v1",
    quota_date_utc: str = "2026-11-21",
    now_utc: str = "2026-11-21T12:00:00Z",
    headroom_tokens: int = 1000,
    lookback_hours: int = 24,
    canary_pct: int = 100,
    select_cols: str = "trace_id, apphub_application_id, est_call_tokens",
) -> str:
    """Extract the `_quota_selected_candidates` SELECT from `quota_guard.sql` with bound test params."""
    rendered_sql = render_sql(quota_sql, OFFLINE_DEPLOY_SETTINGS)
    start_marker = "CREATE OR REPLACE TEMP TABLE _quota_selected_candidates AS\n"
    end_marker = ";\n\n    SET v_selected_count"
    inner = rendered_sql.split(start_marker, maxsplit=1)[1].split(end_marker, maxsplit=1)[0]
    return (
        inner.replace("p_rubric_id", f"'{rubric_id}'")
        .replace("v_rubric_model", "'gemini-3.8-flash'")
        .replace("v_quota_date_utc", f"DATE '{quota_date_utc}'")
        .replace("v_now_utc", f"TIMESTAMP '{now_utc}'")
        .replace("v_lookback_hours", str(lookback_hours))
        .replace("v_call_headroom_tokens", str(headroom_tokens))
        .replace("v_eval_run_id", "'sched_test_run'")
        .replace("COALESCE(p_canary_sample_pct, 5)", str(canary_pct))
        .replace("COALESCE(p_canary_sample_pct, 10)", str(canary_pct))
        .replace(
            "SELECT * EXCEPT (app_cumulative_tokens, global_cumulative_tokens, "
            "app_remaining_today, global_remaining_today)",
            f"SELECT {select_cols}",
        )
    )
