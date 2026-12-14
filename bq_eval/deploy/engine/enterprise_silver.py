"""High-volume `enterprise` Silver profile SQL builders & circuit breakers (`M20-3`, amending `ADR-035`)."""

from __future__ import annotations

from bq_eval.core.contract.enterprise import (
    EnterpriseCircuitStatus,
    EnterpriseSilverConfig,
)


def evaluate_enterprise_circuit_breaker(
    cfg: EnterpriseSilverConfig,
    *,
    bytes_billed: int,
    total_slot_ms: int,
) -> EnterpriseCircuitStatus:
    """Fail closed when a cycle exceeds `max_bytes_billed` or `max_slot_ms_per_cycle`."""
    if bytes_billed > cfg.max_bytes_billed:
        return EnterpriseCircuitStatus(
            tripped=True,
            reason=f"bytes_billed ({bytes_billed}) > max_bytes_billed ({cfg.max_bytes_billed})",
            bytes_billed=bytes_billed,
            total_slot_ms=total_slot_ms,
        )
    if total_slot_ms > cfg.max_slot_ms_per_cycle:
        return EnterpriseCircuitStatus(
            tripped=True,
            reason=(
                f"total_slot_ms ({total_slot_ms}) > "
                f"max_slot_ms_per_cycle ({cfg.max_slot_ms_per_cycle})"
            ),
            bytes_billed=bytes_billed,
            total_slot_ms=total_slot_ms,
        )
    return EnterpriseCircuitStatus(
        tripped=False,
        reason="ok",
        bytes_billed=bytes_billed,
        total_slot_ms=total_slot_ms,
    )


def render_enterprise_spans_settled_ddl(cfg: EnterpriseSilverConfig) -> str:
    """Render `silver_internal.spans_settled`, late-arrival sidecar, and watermark table DDL."""
    p = cfg.project_id
    si = cfg.silver_internal_dataset
    return f"""CREATE TABLE IF NOT EXISTS `{p}.{si}.spans_settled` (
  trace_id STRING NOT NULL,
  span_id STRING NOT NULL,
  parent_span_id STRING,
  start_time TIMESTAMP NOT NULL,
  end_time TIMESTAMP NOT NULL,
  receive_time TIMESTAMP NOT NULL,
  trace_owner_app_id STRING,
  business_unit STRING,
  tenant_id STRING,
  model_name STRING,
  input_tokens INT64,
  output_tokens INT64,
  cache_read_tokens INT64,
  cache_write_tokens INT64,
  status_code STRING,
  settled_at_utc TIMESTAMP NOT NULL,
  arrival_watermark_utc TIMESTAMP NOT NULL
)
PARTITION BY DATE(start_time)
CLUSTER BY trace_owner_app_id, trace_id
OPTIONS (
  description = 'Append-only text-free settled spans for enterprise Silver profile (M20-3).'
);

CREATE TABLE IF NOT EXISTS `{p}.{si}.spans_late_arrival_sidecar` (
  trace_id STRING NOT NULL,
  span_id STRING NOT NULL,
  start_time TIMESTAMP NOT NULL,
  receive_time TIMESTAMP NOT NULL,
  prior_watermark_utc TIMESTAMP NOT NULL,
  recorded_at_utc TIMESTAMP NOT NULL
)
PARTITION BY DATE(start_time)
CLUSTER BY trace_id;

CREATE TABLE IF NOT EXISTS `{p}.{si}.enterprise_watermarks` (
  pipeline_name STRING NOT NULL,
  arrival_watermark_utc TIMESTAMP NOT NULL,
  updated_at_utc TIMESTAMP NOT NULL
);"""


def render_enterprise_search_index_ddl(
    cfg: EnterpriseSilverConfig,
    *,
    table_size_gb: float,
) -> str:
    """Emit `NO_OP_ANALYZER` Search Index DDL only once `spans_settled` reaches `>= 10 GB`."""
    if table_size_gb < cfg.search_index_min_gb:
        return ""
    return (
        f"CREATE SEARCH INDEX IF NOT EXISTS idx_spans_settled_trace\n"
        f"ON `{cfg.project_id}.{cfg.silver_internal_dataset}.spans_settled`(\n"
        "  trace_id,\n"
        "  trace_owner_app_id\n"
        ")\n"
        "OPTIONS (analyzer = 'NO_OP_ANALYZER');"
    )


def render_enterprise_incremental_mv_ddl(cfg: EnterpriseSilverConfig) -> str:
    """Render an Open Incremental Materialized View over `silver_internal.spans_settled`."""
    p = cfg.project_id
    si = cfg.silver_internal_dataset
    so = cfg.silver_open_dataset
    return f"""CREATE MATERIALIZED VIEW IF NOT EXISTS `{p}.{so}.mv_open_model_calls_hourly`
PARTITION BY DATE(hour_utc)
OPTIONS (
  enable_refresh = true,
  refresh_interval_minutes = {cfg.mv_refresh_interval_minutes}
)
AS
SELECT
  TIMESTAMP_TRUNC(start_time, HOUR) AS hour_utc,
  COALESCE(trace_owner_app_id, '__unowned__') AS trace_owner_app_id,
  COALESCE(model_name, 'unknown') AS model_name,
  COUNT(*) AS span_count,
  SUM(COALESCE(input_tokens, 0)) AS total_input_tokens,
  SUM(COALESCE(output_tokens, 0)) AS total_output_tokens,
  SUM(COALESCE(cache_read_tokens, 0)) AS total_cache_read_tokens
FROM `{p}.{si}.spans_settled`
GROUP BY 1, 2, 3;"""  # noqa: S608


def render_enterprise_append_cycle_sql(
    cfg: EnterpriseSilverConfig,
    *,
    use_appends_tvf: bool = True,
) -> str:
    """Render settled-window append cycle, late-arrival sidecar, and `APPENDS()`/watermark read."""
    p = cfg.project_id
    si = cfg.silver_internal_dataset
    td = cfg.traces_dataset_id
    incremental_read = (
        f"SELECT * FROM APPENDS(TABLE `{p}.{si}.spans_settled`, v_cycle_start, NULL);"  # noqa: S608
        if use_appends_tvf
        else (
            f"SELECT * FROM `{p}.{si}.spans_settled`\n"  # noqa: S608
            "WHERE arrival_watermark_utc > v_last_wm\n"
            "  AND arrival_watermark_utc <= v_next_wm;"
        )
    )
    return f"""-- max_bytes_billed={cfg.max_bytes_billed} max_slot_ms_per_cycle={cfg.max_slot_ms_per_cycle}
DECLARE v_cycle_start TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE v_last_wm TIMESTAMP DEFAULT (
  SELECT COALESCE(MAX(arrival_watermark_utc), TIMESTAMP('1970-01-01 00:00:00 UTC'))
  FROM `{p}.{si}.enterprise_watermarks`
  WHERE pipeline_name = 'spans_settled'
);
DECLARE v_next_wm TIMESTAMP DEFAULT TIMESTAMP_SUB(v_cycle_start, INTERVAL {cfg.settle_minutes} MINUTE);

INSERT INTO `{p}.{si}.spans_settled` (
  trace_id, span_id, parent_span_id, start_time, end_time, receive_time,
  trace_owner_app_id, business_unit, tenant_id, model_name,
  input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
  status_code, settled_at_utc, arrival_watermark_utc
)
SELECT
  s.trace_id,
  s.span_id,
  s.parent_span_id,
  s.start_time,
  s.end_time,
  s.receive_time,
  JSON_VALUE(s.attributes, '$.\"apphub.application.id\"') AS trace_owner_app_id,
  JSON_VALUE(s.attributes, '$.\"business.unit\"') AS business_unit,
  JSON_VALUE(s.attributes, '$.\"tenant.id\"') AS tenant_id,
  JSON_VALUE(s.attributes, '$.\"gen_ai.request.model\"') AS model_name,
  SAFE_CAST(JSON_VALUE(s.attributes, '$.\"gen_ai.usage.input_tokens\"') AS INT64) AS input_tokens,
  SAFE_CAST(JSON_VALUE(s.attributes, '$.\"gen_ai.usage.output_tokens\"') AS INT64) AS output_tokens,
  SAFE_CAST(JSON_VALUE(s.attributes, '$.\"gen_ai.usage.cache_read_input_tokens\"') AS INT64) AS cache_read_tokens,
  SAFE_CAST(JSON_VALUE(s.attributes, '$.\"gen_ai.usage.cache_creation_input_tokens\"') AS INT64) AS cache_write_tokens,
  CAST(s.status.code AS STRING) AS status_code,
  CURRENT_TIMESTAMP() AS settled_at_utc,
  v_next_wm AS arrival_watermark_utc
FROM `{p}.{td}._AllSpans` AS s
WHERE s.receive_time > v_last_wm
  AND s.receive_time <= v_next_wm;

INSERT INTO `{p}.{si}.spans_late_arrival_sidecar` (
  trace_id, span_id, start_time, receive_time, prior_watermark_utc, recorded_at_utc
)
SELECT
  s.trace_id,
  s.span_id,
  s.start_time,
  s.receive_time,
  v_last_wm AS prior_watermark_utc,
  CURRENT_TIMESTAMP() AS recorded_at_utc
FROM `{p}.{td}._AllSpans` AS s
WHERE s.receive_time > v_last_wm
  AND s.receive_time <= v_next_wm
  AND s.start_time < v_last_wm;

MERGE INTO `{p}.{si}.enterprise_watermarks` AS wm
USING (SELECT 'spans_settled' AS pipeline_name, v_next_wm AS arrival_watermark_utc) AS src
ON wm.pipeline_name = src.pipeline_name
WHEN MATCHED THEN UPDATE SET
  wm.arrival_watermark_utc = src.arrival_watermark_utc,
  wm.updated_at_utc = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (pipeline_name, arrival_watermark_utc, updated_at_utc)
VALUES (src.pipeline_name, src.arrival_watermark_utc, CURRENT_TIMESTAMP());

{incremental_read}"""  # noqa: S608
