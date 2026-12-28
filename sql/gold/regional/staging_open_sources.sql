-- Open staging, what is published (`ADR-048`, `ADR-049`, `ADR-056`). One source per hand-off table that
-- `refresh_gold_open_staging` writes: `gold_handoff_<name>` receives the rows of `gold_source_handoff_<name>` (a window)
-- or `v_source_handoff_<name>` (copied whole), in hand-off column order; the procedure adds region, window and `staged_at`.
-- Strict open-only boundary: reads ONLY `silver_open`, `silver_ref`, and `agent_eval` (zero restricted datasets).
-- All staged tables use scalar columns only (zero `JSON`) to unlock Query Cache, BI Engine, and Parquet hand-off.

CREATE TABLE IF NOT EXISTS `agent_eval.gold_staged_open_waterfall` (
  trace_id STRING NOT NULL,
  span_id STRING NOT NULL,
  parent_span_id STRING,
  span_name STRING,
  apphub_application_id STRING NOT NULL,
  business_unit STRING,
  cost_center STRING,
  service_name STRING,
  agent_name STRING,
  otel_span_kind STRING,
  span_kind STRING,
  model_name STRING,
  provider STRING,
  lifecycle_track STRING,
  tool_name STRING,
  tool_call_status STRING,
  status_code STRING,
  span_call_ok BOOL,
  guardrail_blocked BOOL,
  finops_traffic_type STRING,
  serving_traffic_type STRING,
  request_type_header STRING,
  http_status_code INT64,
  outcome_id STRING,
  outcome_owner STRING,
  source_mode STRING,
  skill_id STRING,
  skill_version STRING,
  skill_sha256 STRING,
  session_id STRING,
  turn_index INT64,
  start_time TIMESTAMP NOT NULL,
  end_time TIMESTAMP,
  receive_time TIMESTAMP,
  latency_ms FLOAT64,
  ttft_ms FLOAT64,
  ingestion_lag_ms INT64,
  input_tokens INT64,
  cached_input_tokens INT64,
  cache_write_5m_tokens INT64,
  cache_write_1h_tokens INT64,
  uncached_input_tokens INT64,
  output_tokens INT64,
  thinking_tokens INT64,
  min_cache_tokens INT64,
  meets_min_cache_floor BOOL,
  is_long_context_cliff BOOL,
  weighted_burndown_tokens FLOAT64,
  span_cost_usd FLOAT64,
  pt_weighted_burndown_tokens FLOAT64,
  paygo_weighted_burndown_tokens FLOAT64,
  paygo_span_cost_usd FLOAT64,
  sandbox_cpu_sec FLOAT64,
  sandbox_mem_gb_sec FLOAT64,
  caller_retry_count INT64,
  gateway_failover_attempts INT64,
  pool_id STRING,
  runtime_pool_id STRING,
  tier_source STRING,
  thought_signature_present BOOL,
  tool_definitions_sha256 STRING,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(start_time)
CLUSTER BY apphub_application_id, outcome_id, trace_id, span_kind
OPTIONS (
  description = 'Zero-JSON scheduled Open-SA trace waterfall staging for BI Engine and Query Cache.'
);

ALTER TABLE `agent_eval.gold_staged_open_waterfall`
  ADD COLUMN IF NOT EXISTS turn_index INT64,
  ADD COLUMN IF NOT EXISTS guardrail_blocked BOOL,
  ADD COLUMN IF NOT EXISTS skill_sha256 STRING,
  ADD COLUMN IF NOT EXISTS ttft_ms FLOAT64,
  ADD COLUMN IF NOT EXISTS pt_weighted_burndown_tokens FLOAT64,
  ADD COLUMN IF NOT EXISTS paygo_weighted_burndown_tokens FLOAT64,
  ADD COLUMN IF NOT EXISTS paygo_span_cost_usd FLOAT64;

CREATE TABLE IF NOT EXISTS `agent_eval.gold_staged_open_kpi` (
  usage_hour TIMESTAMP NOT NULL,
  timestamp STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  tenant STRING NOT NULL,
  model_name STRING NOT NULL,
  model STRING NOT NULL,
  finops_traffic_type STRING,
  serving_traffic_type STRING,
  distinct_traces INT64,
  span_count INT64,
  ok_span_count INT64,
  error_span_count INT64,
  http_429_count INT64,
  spillover_span_count INT64,
  input_tokens INT64,
  cached_input_tokens INT64,
  cached_tokens INT64,
  cache_write_5m_tokens INT64,
  cache_write_1h_tokens INT64,
  uncached_input_tokens INT64,
  output_tokens INT64,
  thinking_tokens INT64,
  thoughts_tokens INT64,
  long_context_cliff_spans INT64,
  weighted_burndown_tokens FLOAT64,
  precomputed_weighted_burndown_tokens FLOAT64,
  total_cost_usd FLOAT64,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(usage_hour)
CLUSTER BY apphub_application_id, model_name, finops_traffic_type, serving_traffic_type
OPTIONS (
  description = 'Zero-JSON scheduled Open-SA hourly burndown KPI staging (Query Cache & BI Engine eligible).'
);

CREATE TABLE IF NOT EXISTS `agent_eval.gold_open_staging_sanitization` (
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  sanitized_value_count INT64 NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
OPTIONS (
  description = 'Per-window count of string values replaced, digested, blanked, or dropped by open staging.'
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_open_waterfall`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  WITH s AS (
    SELECT
      trace_id AS r1, span_id AS r2, parent_span_id AS r3, span_name AS r4, apphub_application_id AS r5,
      service_name AS r6, agent_name AS r7, otel_span_kind AS r8, model_name AS r9, provider AS r10,
      tool_name AS r11, tool_call_status AS r12, finops_traffic_type AS r13, serving_traffic_type AS r14,
      request_type_header AS r15, outcome_id AS r16, outcome_owner AS r17, source_mode AS r18,
      skill_id AS r19, skill_version AS r20, skill_sha256 AS r26, session_id AS r21, pool_id AS r22, runtime_pool_id AS r23,
      tier_source AS r24, tool_definitions_sha256 AS r25,
      IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(trace_id) > 64, TO_HEX(SHA256(trace_id)), trace_id) AS trace_id,
      IF(REGEXP_CONTAINS(span_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(span_id) > 64, TO_HEX(SHA256(span_id)), span_id) AS span_id,
      IF(REGEXP_CONTAINS(parent_span_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(parent_span_id) > 64, TO_HEX(SHA256(parent_span_id)), parent_span_id) AS parent_span_id,
      IF(REGEXP_CONTAINS(span_name, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(span_name) > 128, NULL, span_name) AS span_name,
      IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
      business_unit, cost_center,
      IF(REGEXP_CONTAINS(service_name, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(service_name) > 128, NULL, service_name) AS service_name,
      IF(REGEXP_CONTAINS(agent_name, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(agent_name) > 128, NULL, agent_name) AS agent_name,
      IF(REGEXP_CONTAINS(otel_span_kind, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(otel_span_kind) > 64, NULL, otel_span_kind) AS otel_span_kind,
      span_kind,
      IF(REGEXP_CONTAINS(model_name, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(model_name) > 128, NULL, model_name) AS model_name,
      IF(REGEXP_CONTAINS(provider, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(provider) > 64, NULL, provider) AS provider,
      lifecycle_track,
      IF(REGEXP_CONTAINS(tool_name, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(tool_name) > 128, NULL, tool_name) AS tool_name,
      IF(REGEXP_CONTAINS(tool_call_status, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(tool_call_status) > 64, NULL, tool_call_status) AS tool_call_status,
      status_code, span_call_ok, guardrail_blocked,
      IF(REGEXP_CONTAINS(finops_traffic_type, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(finops_traffic_type) > 64, NULL, finops_traffic_type) AS finops_traffic_type,
      IF(REGEXP_CONTAINS(serving_traffic_type, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(serving_traffic_type) > 64, NULL, serving_traffic_type) AS serving_traffic_type,
      IF(REGEXP_CONTAINS(request_type_header, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(request_type_header) > 64, NULL, request_type_header) AS request_type_header,
      http_status_code,
      IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
      IF(REGEXP_CONTAINS(outcome_owner, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(outcome_owner) > 64, TO_HEX(SHA256(outcome_owner)), outcome_owner) AS outcome_owner,
      IF(REGEXP_CONTAINS(source_mode, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(source_mode) > 128, NULL, source_mode) AS source_mode,
      IF(REGEXP_CONTAINS(skill_id, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(skill_id) > 128, NULL, skill_id) AS skill_id,
      IF(REGEXP_CONTAINS(skill_version, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(skill_version) > 64, NULL, skill_version) AS skill_version,
      IF(REGEXP_CONTAINS(skill_sha256, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(skill_sha256) > 64, TO_HEX(SHA256(skill_sha256)), skill_sha256) AS skill_sha256,
      IF(REGEXP_CONTAINS(session_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(session_id) > 64, TO_HEX(SHA256(session_id)), session_id) AS session_id,
      turn_index, start_time, end_time, receive_time, latency_ms, ttft_ms, ingestion_lag_ms,
      input_tokens, cached_input_tokens, cache_write_5m_tokens, cache_write_1h_tokens, uncached_input_tokens,
      output_tokens, thinking_tokens, min_cache_tokens, meets_min_cache_floor, is_long_context_cliff,
      weighted_burndown_tokens, span_cost_usd, pt_weighted_burndown_tokens, paygo_weighted_burndown_tokens, paygo_span_cost_usd, sandbox_cpu_sec, sandbox_mem_gb_sec,
      caller_retry_count, gateway_failover_attempts,
      IF(REGEXP_CONTAINS(pool_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(pool_id) > 64, TO_HEX(SHA256(pool_id)), pool_id) AS pool_id,
      IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(runtime_pool_id) > 64, TO_HEX(SHA256(runtime_pool_id)), runtime_pool_id) AS runtime_pool_id,
      IF(REGEXP_CONTAINS(tier_source, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(tier_source) > 64, NULL, tier_source) AS tier_source,
      thought_signature_present,
      IF(REGEXP_CONTAINS(tool_definitions_sha256, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(tool_definitions_sha256) > 64, TO_HEX(SHA256(tool_definitions_sha256)), tool_definitions_sha256) AS tool_definitions_sha256
    FROM `agent_eval.gold_trace_waterfall`(from_time, to_time)
  )
  SELECT
    trace_id, span_id, parent_span_id, span_name, apphub_application_id, business_unit, cost_center,
    service_name, agent_name, otel_span_kind, span_kind, model_name, provider, lifecycle_track,
    tool_name, tool_call_status, status_code, span_call_ok, guardrail_blocked, finops_traffic_type, serving_traffic_type,
    request_type_header, http_status_code, outcome_id, outcome_owner, source_mode, skill_id, skill_version, skill_sha256,
    session_id, turn_index, start_time, end_time, receive_time, latency_ms, ttft_ms, ingestion_lag_ms,
    input_tokens, cached_input_tokens, cache_write_5m_tokens, cache_write_1h_tokens, uncached_input_tokens,
    output_tokens, thinking_tokens, min_cache_tokens, meets_min_cache_floor, is_long_context_cliff,
    weighted_burndown_tokens, span_cost_usd, pt_weighted_burndown_tokens, paygo_weighted_burndown_tokens, paygo_span_cost_usd, sandbox_cpu_sec, sandbox_mem_gb_sec,
    caller_retry_count, gateway_failover_attempts, pool_id, runtime_pool_id, tier_source,
    thought_signature_present, tool_definitions_sha256,
    IF(trace_id != r1, 1, 0) + IF(span_id != r2, 1, 0) + IF(parent_span_id != r3, 1, 0)
      + IF(span_name IS NULL AND r4 IS NOT NULL, 1, 0) + IF(apphub_application_id != r5, 1, 0)
      + IF(service_name IS NULL AND r6 IS NOT NULL, 1, 0) + IF(agent_name IS NULL AND r7 IS NOT NULL, 1, 0)
      + IF(otel_span_kind IS NULL AND r8 IS NOT NULL, 1, 0) + IF(model_name IS NULL AND r9 IS NOT NULL, 1, 0)
      + IF(provider IS NULL AND r10 IS NOT NULL, 1, 0) + IF(tool_name IS NULL AND r11 IS NOT NULL, 1, 0)
      + IF(tool_call_status IS NULL AND r12 IS NOT NULL, 1, 0) + IF(finops_traffic_type IS NULL AND r13 IS NOT NULL, 1, 0)
      + IF(serving_traffic_type IS NULL AND r14 IS NOT NULL, 1, 0) + IF(request_type_header IS NULL AND r15 IS NOT NULL, 1, 0)
      + IF(outcome_id != r16, 1, 0) + IF(outcome_owner != r17, 1, 0)
      + IF(source_mode IS NULL AND r18 IS NOT NULL, 1, 0) + IF(skill_id IS NULL AND r19 IS NOT NULL, 1, 0)
      + IF(skill_version IS NULL AND r20 IS NOT NULL, 1, 0) + IF(skill_sha256 != r26, 1, 0) + IF(session_id != r21, 1, 0)
      + IF(pool_id != r22, 1, 0) + IF(runtime_pool_id != r23, 1, 0) + IF(tier_source IS NULL AND r24 IS NOT NULL, 1, 0)
      + IF(tool_definitions_sha256 != r25, 1, 0) AS sanitized_cnt
  FROM s
);

-- Reads the staged waterfall, not the window's snapshot: an hour also holds spans staged by earlier runs.
CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_open_kpi`(
  from_hour TIMESTAMP,
  to_hour TIMESTAMP
) AS (
  SELECT
    TIMESTAMP_TRUNC(w.start_time, HOUR) AS usage_hour,
    FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', TIMESTAMP_TRUNC(w.start_time, HOUR)) AS timestamp,
    IF(REGEXP_CONTAINS(w.apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(w.apphub_application_id) > 64, TO_HEX(SHA256(w.apphub_application_id)), w.apphub_application_id) AS apphub_application_id,
    IF(REGEXP_CONTAINS(w.apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(w.apphub_application_id) > 64, TO_HEX(SHA256(w.apphub_application_id)), w.apphub_application_id) AS tenant,
    w.model_name,
    w.model_name AS model,
    w.finops_traffic_type,
    w.serving_traffic_type,
    COUNT(DISTINCT w.trace_id) AS distinct_traces,
    COUNT(*) AS span_count,
    COUNTIF(w.status_code = 'OK') AS ok_span_count,
    COUNTIF(w.status_code = 'ERROR') AS error_span_count,
    COUNTIF(w.http_status_code = 429) AS http_429_count,
    COUNTIF(
      UPPER(COALESCE(w.serving_traffic_type, 'STANDARD')) IN (
        'PRIORITY', 'STANDARD', 'DEFERRED', 'OFFPEAK', 'FLEX',
        'ON_DEMAND', 'ON_DEMAND_PRIORITY', 'ON_DEMAND_DEFERRED', 'ON_DEMAND_OFFPEAK', 'ON_DEMAND_FLEX'
      )
    ) AS spillover_span_count,
    SUM(w.input_tokens) AS input_tokens,
    SUM(w.cached_input_tokens) AS cached_input_tokens,
    SUM(w.cached_input_tokens) AS cached_tokens,
    SUM(w.cache_write_5m_tokens) AS cache_write_5m_tokens,
    SUM(w.cache_write_1h_tokens) AS cache_write_1h_tokens,
    SUM(w.uncached_input_tokens) AS uncached_input_tokens,
    SUM(w.output_tokens) AS output_tokens,
    SUM(w.thinking_tokens) AS thinking_tokens,
    SUM(w.thinking_tokens) AS thoughts_tokens,
    COUNTIF(w.is_long_context_cliff) AS long_context_cliff_spans,
    SUM(w.weighted_burndown_tokens) AS weighted_burndown_tokens,
    SUM(w.weighted_burndown_tokens) AS precomputed_weighted_burndown_tokens,
    IF(COUNTIF(w.span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(w.span_cost_usd)) AS total_cost_usd
  FROM `agent_eval.gold_staged_open_waterfall` AS w
  WHERE w.start_time >= from_hour AND w.start_time < to_hour
    AND w.model_name IS NOT NULL
    AND w.model_name != 'none'
    -- Spans staged before the waterfall source checked its strings can still hold free text.
    AND NOT (REGEXP_CONTAINS(w.model_name, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(w.model_name) > 128)
    AND NOT COALESCE(REGEXP_CONTAINS(w.finops_traffic_type, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(w.finops_traffic_type) > 64, FALSE)
    AND NOT COALESCE(REGEXP_CONTAINS(w.serving_traffic_type, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(w.serving_traffic_type) > 64, FALSE)
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_request_reconciliation`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    usage_hour,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
    model_name, otel_span_count, server_request_count,
    caller_retry_count, gateway_failover_attempts, inferred_ambiguous_count, otel_429_count,
    server_429_count, server_rate_limit_429_count, server_capacity_contention_429_count,
    tier_downgrade_count, tier_backup_escalation_count,
    otel_total_tokens, server_total_tokens, token_drift_pct,
    pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count, reconciliation_status,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(apphub_application_id) > 64, 1, 0) AS sanitized_cnt
  FROM `agent_eval.gold_inference_request_reconciliation`(from_time, to_time)
  WHERE NOT (REGEXP_CONTAINS(model_name, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(model_name) > 128)
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_nudge_events`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    IF(REGEXP_CONTAINS(event_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(event_id) > 64, TO_HEX(SHA256(event_id)), event_id) AS event_id,
    IF(REGEXP_CONTAINS(trace_owner_app_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(trace_owner_app_id) > 64, TO_HEX(SHA256(trace_owner_app_id)), trace_owner_app_id) AS trace_owner_app_id,
    IF(REGEXP_CONTAINS(nudge_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(nudge_id) > 64, TO_HEX(SHA256(nudge_id)), nudge_id) AS nudge_id,
    event_type,
    IF(REGEXP_CONTAINS(feedback_reason, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(feedback_reason) > 64, NULL, feedback_reason) AS feedback_reason,
    event_time,
    IF(REGEXP_CONTAINS(event_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(event_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(trace_owner_app_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(trace_owner_app_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(nudge_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(nudge_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(feedback_reason, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(feedback_reason) > 64, 1, 0)
      AS sanitized_cnt
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(from_time, to_time)
  WHERE nudge_id IS NOT NULL
    AND NOT (REGEXP_CONTAINS(event_type, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(event_type) > 64)
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_eval_verdicts`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  WITH s AS (
    SELECT
      eval_id AS r1, eval_run_id AS r2, trace_id AS r3, outcome_id AS r4, apphub_application_id AS r5,
      rubric_id AS r6, rubric_version AS r7, judge_model_snapshot_id AS r8, judge_prompt_sha256 AS r9,
      judge_status AS r10, case_id AS r11, shadow_of_trace_id AS r12, experiment_id AS r13,
      variant_id AS r14, eval_split AS r15, policy_sha256 AS r16, amended_clause_ids AS r17, target_clause_id AS r18,
      IF(REGEXP_CONTAINS(eval_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(eval_id) > 64, TO_HEX(SHA256(eval_id)), eval_id) AS eval_id,
      IF(REGEXP_CONTAINS(eval_run_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(eval_run_id) > 64, TO_HEX(SHA256(eval_run_id)), eval_run_id) AS eval_run_id,
      IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(trace_id) > 64, TO_HEX(SHA256(trace_id)), trace_id) AS trace_id,
      IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
      IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
      IF(REGEXP_CONTAINS(rubric_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(rubric_id) > 64, TO_HEX(SHA256(rubric_id)), rubric_id) AS rubric_id,
      IF(REGEXP_CONTAINS(rubric_version, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(rubric_version) > 64, NULL, rubric_version) AS rubric_version,
      judge_model,
      IF(REGEXP_CONTAINS(judge_model_snapshot_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(judge_model_snapshot_id) > 64, TO_HEX(SHA256(judge_model_snapshot_id)), judge_model_snapshot_id) AS judge_model_snapshot_id,
      IF(REGEXP_CONTAINS(judge_prompt_sha256, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(judge_prompt_sha256) > 64, TO_HEX(SHA256(judge_prompt_sha256)), judge_prompt_sha256) AS judge_prompt_sha256,
      seed, sampling_stratum, rule0_pass, ordinal_score, binary_pass,
      IF(REGEXP_CONTAINS(judge_status, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(judge_status) > 64, NULL, judge_status) AS judge_status,
      judge_input_tokens, judge_output_tokens, judge_thinking_tokens,
      IF(REGEXP_CONTAINS(case_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(case_id) > 64, TO_HEX(SHA256(case_id)), case_id) AS case_id,
      IF(REGEXP_CONTAINS(shadow_of_trace_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(shadow_of_trace_id) > 64, TO_HEX(SHA256(shadow_of_trace_id)), shadow_of_trace_id) AS shadow_of_trace_id,
      IF(REGEXP_CONTAINS(experiment_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(experiment_id) > 64, TO_HEX(SHA256(experiment_id)), experiment_id) AS experiment_id,
      IF(REGEXP_CONTAINS(variant_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(variant_id) > 64, TO_HEX(SHA256(variant_id)), variant_id) AS variant_id,
      IF(REGEXP_CONTAINS(eval_split, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(eval_split) > 64, NULL, eval_split) AS eval_split,
      IF(REGEXP_CONTAINS(policy_sha256, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(policy_sha256) > 64, TO_HEX(SHA256(policy_sha256)), policy_sha256) AS policy_sha256,
      IF(REGEXP_CONTAINS(amended_clause_ids, r'[^A-Za-z0-9_.:,-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(amended_clause_ids) > 256, NULL, amended_clause_ids) AS amended_clause_ids,
      IF(REGEXP_CONTAINS(target_clause_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(target_clause_id) > 64, TO_HEX(SHA256(target_clause_id)), target_clause_id) AS target_clause_id,
      is_synthetic, evaluated_at
    FROM `agent_eval.v_eval_verdicts_text_free`
    WHERE evaluated_at >= from_time AND evaluated_at < to_time
      AND NOT (REGEXP_CONTAINS(judge_model, r'[^A-Za-z0-9_.:/@ -]|  |\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(judge_model) > 128)
      AND NOT (REGEXP_CONTAINS(sampling_stratum, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(sampling_stratum) > 64)
  )
  SELECT
    eval_id, eval_run_id, trace_id, outcome_id, apphub_application_id, rubric_id, rubric_version,
    judge_model, judge_model_snapshot_id, judge_prompt_sha256, seed, sampling_stratum, rule0_pass,
    ordinal_score, binary_pass, judge_status, judge_input_tokens, judge_output_tokens, judge_thinking_tokens,
    case_id, shadow_of_trace_id, experiment_id, variant_id, eval_split, policy_sha256, amended_clause_ids,
    target_clause_id, is_synthetic, evaluated_at,
    IF(eval_id != r1, 1, 0) + IF(eval_run_id != r2, 1, 0) + IF(trace_id != r3, 1, 0) + IF(outcome_id != r4, 1, 0)
      + IF(apphub_application_id != r5, 1, 0) + IF(rubric_id != r6, 1, 0) + IF(rubric_version IS NULL AND r7 IS NOT NULL, 1, 0)
      + IF(judge_model_snapshot_id != r8, 1, 0) + IF(judge_prompt_sha256 != r9, 1, 0)
      + IF(judge_status IS NULL AND r10 IS NOT NULL, 1, 0) + IF(case_id != r11, 1, 0)
      + IF(shadow_of_trace_id != r12, 1, 0) + IF(experiment_id != r13, 1, 0) + IF(variant_id != r14, 1, 0)
      + IF(eval_split IS NULL AND r15 IS NOT NULL, 1, 0) + IF(policy_sha256 != r16, 1, 0)
      + IF(amended_clause_ids IS NULL AND r17 IS NOT NULL, 1, 0) + IF(target_clause_id != r18, 1, 0) AS sanitized_cnt
  FROM s
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_bq_query_jobs`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    IF(REGEXP_CONTAINS(job_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(job_id) > 64, TO_HEX(SHA256(job_id)), job_id) AS job_id,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
    IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
    total_bytes_billed, total_slot_ms, pricing_mode, query_cost_usd, created_at,
    IF(REGEXP_CONTAINS(job_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(job_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(apphub_application_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(outcome_id) > 64, 1, 0)
      AS sanitized_cnt
  FROM `agent_eval.v_regional_bq_query_jobs`
  WHERE created_at >= from_time AND created_at < to_time
    AND NOT (REGEXP_CONTAINS(pricing_mode, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(pricing_mode) > 64)
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_burst_metrics_1m`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    minute_utc,
    IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(runtime_pool_id) > 64, TO_HEX(SHA256(runtime_pool_id)), runtime_pool_id) AS runtime_pool_id,
    IF(REGEXP_CONTAINS(trace_owner_app_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(trace_owner_app_id) > 64, TO_HEX(SHA256(trace_owner_app_id)), trace_owner_app_id) AS trace_owner_app_id,
    IF(REGEXP_CONTAINS(risk_tier, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(risk_tier) > 64, NULL, risk_tier) AS risk_tier,
    window_sec, weighted_burndown_units, committed_capacity_units, peak_burst_ratio,
    pt_requests, priority_spillover_requests, standard_spillover_requests, involuntary_spillover_requests,
    http_429_count, rate_limit_429_count, capacity_contention_429_count,
    gateway_failover_count, caller_retry_count,
    IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(runtime_pool_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(trace_owner_app_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(trace_owner_app_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(risk_tier, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(risk_tier) > 64, 1, 0)
      AS sanitized_cnt
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.burst_metrics_1m`
  WHERE minute_utc >= from_time AND minute_utc < to_time
);

CREATE OR REPLACE VIEW `agent_eval.v_source_handoff_sme_labels` AS
WITH s AS (
  SELECT
    label_id, trace_id AS r1, outcome_id AS r2, apphub_application_id AS r3,
    rater_id AS r4, rater_a_id AS r5, rater_b_id AS r6, adjudicator_id AS r7,
    IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(trace_id) > 64, TO_HEX(SHA256(trace_id)), trace_id) AS trace_id,
    IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
    rubric_id, rubric_version,
    IF(REGEXP_CONTAINS(rater_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(rater_id) > 64, TO_HEX(SHA256(rater_id)), rater_id) AS rater_id,
    IF(REGEXP_CONTAINS(rater_a_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(rater_a_id) > 64, TO_HEX(SHA256(rater_a_id)), rater_a_id) AS rater_a_id,
    IF(REGEXP_CONTAINS(rater_b_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(rater_b_id) > 64, TO_HEX(SHA256(rater_b_id)), rater_b_id) AS rater_b_id,
    IF(REGEXP_CONTAINS(adjudicator_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(adjudicator_id) > 64, TO_HEX(SHA256(adjudicator_id)), adjudicator_id) AS adjudicator_id,
    sampling_stratum, rule0_pass, rater_a_score, rater_b_score, human_ordinal_score, human_pass,
    judge_ordinal_score, judge_pass, judge_model_snapshot_id, judge_prompt_sha256,
    calibration_snapshot_id, context_layer_sha256, validation_expiry_date, labeled_at
  FROM `agent_eval.sme_labels`
)
SELECT
  label_id, trace_id, outcome_id, apphub_application_id, rubric_id, rubric_version,
  rater_id, rater_a_id, rater_b_id, adjudicator_id, sampling_stratum, rule0_pass, rater_a_score,
  rater_b_score, human_ordinal_score, human_pass, judge_ordinal_score, judge_pass,
  judge_model_snapshot_id, judge_prompt_sha256, calibration_snapshot_id, context_layer_sha256,
  validation_expiry_date, labeled_at,
  IF(trace_id != r1, 1, 0) + IF(outcome_id != r2, 1, 0) + IF(apphub_application_id != r3, 1, 0)
    + IF(rater_id != r4, 1, 0) + IF(rater_a_id != r5, 1, 0) + IF(rater_b_id != r6, 1, 0)
    + IF(adjudicator_id != r7, 1, 0) AS sanitized_cnt
FROM s;
