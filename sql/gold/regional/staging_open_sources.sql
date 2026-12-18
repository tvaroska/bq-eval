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
  finops_traffic_type STRING,
  serving_traffic_type STRING,
  request_type_header STRING,
  http_status_code INT64,
  outcome_id STRING,
  outcome_owner STRING,
  source_mode STRING,
  skill_id STRING,
  skill_version STRING,
  session_id STRING,
  turn_index INT64,
  start_time TIMESTAMP NOT NULL,
  end_time TIMESTAMP,
  receive_time TIMESTAMP,
  latency_ms FLOAT64,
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
  ADD COLUMN IF NOT EXISTS turn_index INT64;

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
  SELECT
    IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_id) > 64, TO_HEX(SHA256(trace_id)), trace_id) AS trace_id,
    IF(REGEXP_CONTAINS(span_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(span_id) > 64, TO_HEX(SHA256(span_id)), span_id) AS span_id,
    IF(REGEXP_CONTAINS(parent_span_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(parent_span_id) > 64, TO_HEX(SHA256(parent_span_id)), parent_span_id) AS parent_span_id,
    IF(REGEXP_CONTAINS(span_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(span_name) > 128, NULL, span_name) AS span_name,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
    business_unit, cost_center,
    IF(REGEXP_CONTAINS(service_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(service_name) > 128, NULL, service_name) AS service_name,
    IF(REGEXP_CONTAINS(agent_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(agent_name) > 128, NULL, agent_name) AS agent_name,
    IF(REGEXP_CONTAINS(otel_span_kind, r'[^A-Za-z0-9_.:-]') OR LENGTH(otel_span_kind) > 64, NULL, otel_span_kind) AS otel_span_kind,
    span_kind,
    IF(REGEXP_CONTAINS(model_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(model_name) > 128, NULL, model_name) AS model_name,
    IF(REGEXP_CONTAINS(provider, r'[^A-Za-z0-9_.:-]') OR LENGTH(provider) > 64, NULL, provider) AS provider,
    lifecycle_track,
    IF(REGEXP_CONTAINS(tool_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(tool_name) > 128, NULL, tool_name) AS tool_name,
    IF(REGEXP_CONTAINS(tool_call_status, r'[^A-Za-z0-9_.:-]') OR LENGTH(tool_call_status) > 64, NULL, tool_call_status) AS tool_call_status,
    status_code, span_call_ok,
    IF(REGEXP_CONTAINS(finops_traffic_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(finops_traffic_type) > 64, NULL, finops_traffic_type) AS finops_traffic_type,
    IF(REGEXP_CONTAINS(serving_traffic_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(serving_traffic_type) > 64, NULL, serving_traffic_type) AS serving_traffic_type,
    IF(REGEXP_CONTAINS(request_type_header, r'[^A-Za-z0-9_.:-]') OR LENGTH(request_type_header) > 64, NULL, request_type_header) AS request_type_header,
    http_status_code,
    IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
    IF(REGEXP_CONTAINS(outcome_owner, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_owner) > 64, TO_HEX(SHA256(outcome_owner)), outcome_owner) AS outcome_owner,
    IF(REGEXP_CONTAINS(source_mode, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(source_mode) > 128, NULL, source_mode) AS source_mode,
    IF(REGEXP_CONTAINS(skill_id, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(skill_id) > 128, NULL, skill_id) AS skill_id,
    IF(REGEXP_CONTAINS(skill_version, r'[^A-Za-z0-9_.:-]') OR LENGTH(skill_version) > 64, NULL, skill_version) AS skill_version,
    IF(REGEXP_CONTAINS(session_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(session_id) > 64, TO_HEX(SHA256(session_id)), session_id) AS session_id,
    turn_index, start_time, end_time, receive_time, latency_ms, ingestion_lag_ms,
    input_tokens, cached_input_tokens, cache_write_5m_tokens, cache_write_1h_tokens, uncached_input_tokens,
    output_tokens, thinking_tokens, min_cache_tokens, meets_min_cache_floor, is_long_context_cliff,
    weighted_burndown_tokens, span_cost_usd, sandbox_cpu_sec, sandbox_mem_gb_sec,
    caller_retry_count, gateway_failover_attempts,
    IF(REGEXP_CONTAINS(pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(pool_id) > 64, TO_HEX(SHA256(pool_id)), pool_id) AS pool_id,
    IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(runtime_pool_id) > 64, TO_HEX(SHA256(runtime_pool_id)), runtime_pool_id) AS runtime_pool_id,
    IF(REGEXP_CONTAINS(tier_source, r'[^A-Za-z0-9_.:-]') OR LENGTH(tier_source) > 64, NULL, tier_source) AS tier_source,
    thought_signature_present,
    IF(REGEXP_CONTAINS(tool_definitions_sha256, r'[^A-Za-z0-9_.:-]') OR LENGTH(tool_definitions_sha256) > 64, TO_HEX(SHA256(tool_definitions_sha256)), tool_definitions_sha256) AS tool_definitions_sha256,
    IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(span_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(span_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(parent_span_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(parent_span_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(span_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(span_name) > 128, 1, 0)
      + IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(service_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(service_name) > 128, 1, 0)
      + IF(REGEXP_CONTAINS(agent_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(agent_name) > 128, 1, 0)
      + IF(REGEXP_CONTAINS(otel_span_kind, r'[^A-Za-z0-9_.:-]') OR LENGTH(otel_span_kind) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(model_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(model_name) > 128, 1, 0)
      + IF(REGEXP_CONTAINS(provider, r'[^A-Za-z0-9_.:-]') OR LENGTH(provider) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(tool_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(tool_name) > 128, 1, 0)
      + IF(REGEXP_CONTAINS(tool_call_status, r'[^A-Za-z0-9_.:-]') OR LENGTH(tool_call_status) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(finops_traffic_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(finops_traffic_type) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(serving_traffic_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(serving_traffic_type) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(request_type_header, r'[^A-Za-z0-9_.:-]') OR LENGTH(request_type_header) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(outcome_owner, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_owner) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(source_mode, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(source_mode) > 128, 1, 0)
      + IF(REGEXP_CONTAINS(skill_id, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(skill_id) > 128, 1, 0)
      + IF(REGEXP_CONTAINS(skill_version, r'[^A-Za-z0-9_.:-]') OR LENGTH(skill_version) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(session_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(session_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(pool_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(runtime_pool_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(tier_source, r'[^A-Za-z0-9_.:-]') OR LENGTH(tier_source) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(tool_definitions_sha256, r'[^A-Za-z0-9_.:-]') OR LENGTH(tool_definitions_sha256) > 64, 1, 0)
      AS sanitized_cnt
  FROM `agent_eval.gold_trace_waterfall`(from_time, to_time)
);

-- Reads the staged waterfall, not the window's snapshot: an hour also holds spans staged by earlier runs.
CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_open_kpi`(
  from_hour TIMESTAMP,
  to_hour TIMESTAMP
) AS (
  SELECT
    TIMESTAMP_TRUNC(w.start_time, HOUR) AS usage_hour,
    FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', TIMESTAMP_TRUNC(w.start_time, HOUR)) AS timestamp,
    IF(REGEXP_CONTAINS(w.apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(w.apphub_application_id) > 64, TO_HEX(SHA256(w.apphub_application_id)), w.apphub_application_id) AS apphub_application_id,
    IF(REGEXP_CONTAINS(w.apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(w.apphub_application_id) > 64, TO_HEX(SHA256(w.apphub_application_id)), w.apphub_application_id) AS tenant,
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
    AND NOT (REGEXP_CONTAINS(w.model_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(w.model_name) > 128)
    AND NOT COALESCE(REGEXP_CONTAINS(w.finops_traffic_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(w.finops_traffic_type) > 64, FALSE)
    AND NOT COALESCE(REGEXP_CONTAINS(w.serving_traffic_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(w.serving_traffic_type) > 64, FALSE)
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_request_reconciliation`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    usage_hour,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
    model_name, otel_span_count, server_request_count,
    caller_retry_count, gateway_failover_attempts, inferred_ambiguous_count, otel_429_count,
    server_429_count, server_rate_limit_429_count, server_capacity_contention_429_count,
    tier_downgrade_count, tier_backup_escalation_count,
    otel_total_tokens, server_total_tokens, token_drift_pct,
    pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count, reconciliation_status,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0) AS sanitized_cnt
  FROM `agent_eval.gold_inference_request_reconciliation`(from_time, to_time)
  WHERE NOT (REGEXP_CONTAINS(model_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(model_name) > 128)
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_nudge_events`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    IF(REGEXP_CONTAINS(event_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(event_id) > 64, TO_HEX(SHA256(event_id)), event_id) AS event_id,
    IF(REGEXP_CONTAINS(trace_owner_app_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_owner_app_id) > 64, TO_HEX(SHA256(trace_owner_app_id)), trace_owner_app_id) AS trace_owner_app_id,
    IF(REGEXP_CONTAINS(nudge_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(nudge_id) > 64, TO_HEX(SHA256(nudge_id)), nudge_id) AS nudge_id,
    event_type,
    IF(REGEXP_CONTAINS(feedback_reason, r'[^A-Za-z0-9_.:-]') OR LENGTH(feedback_reason) > 64, NULL, feedback_reason) AS feedback_reason,
    event_time,
    IF(REGEXP_CONTAINS(event_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(event_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(trace_owner_app_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_owner_app_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(nudge_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(nudge_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(feedback_reason, r'[^A-Za-z0-9_.:-]') OR LENGTH(feedback_reason) > 64, 1, 0)
      AS sanitized_cnt
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(from_time, to_time)
  WHERE nudge_id IS NOT NULL
    AND NOT (REGEXP_CONTAINS(event_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(event_type) > 64)
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_eval_verdicts`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    IF(REGEXP_CONTAINS(eval_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(eval_id) > 64, TO_HEX(SHA256(eval_id)), eval_id) AS eval_id,
    IF(REGEXP_CONTAINS(eval_run_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(eval_run_id) > 64, TO_HEX(SHA256(eval_run_id)), eval_run_id) AS eval_run_id,
    IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_id) > 64, TO_HEX(SHA256(trace_id)), trace_id) AS trace_id,
    IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
    IF(REGEXP_CONTAINS(rubric_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(rubric_id) > 64, TO_HEX(SHA256(rubric_id)), rubric_id) AS rubric_id,
    IF(REGEXP_CONTAINS(rubric_version, r'[^A-Za-z0-9_.:-]') OR LENGTH(rubric_version) > 64, NULL, rubric_version) AS rubric_version,
    judge_model,
    IF(REGEXP_CONTAINS(judge_model_snapshot_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(judge_model_snapshot_id) > 64, TO_HEX(SHA256(judge_model_snapshot_id)), judge_model_snapshot_id) AS judge_model_snapshot_id,
    IF(REGEXP_CONTAINS(judge_prompt_sha256, r'[^A-Za-z0-9_.:-]') OR LENGTH(judge_prompt_sha256) > 64, TO_HEX(SHA256(judge_prompt_sha256)), judge_prompt_sha256) AS judge_prompt_sha256,
    seed, sampling_stratum, rule0_pass, ordinal_score, binary_pass,
    IF(REGEXP_CONTAINS(judge_status, r'[^A-Za-z0-9_.:-]') OR LENGTH(judge_status) > 64, NULL, judge_status) AS judge_status,
    judge_input_tokens, judge_output_tokens, judge_thinking_tokens,
    IF(REGEXP_CONTAINS(case_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(case_id) > 64, TO_HEX(SHA256(case_id)), case_id) AS case_id,
    IF(REGEXP_CONTAINS(shadow_of_trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(shadow_of_trace_id) > 64, TO_HEX(SHA256(shadow_of_trace_id)), shadow_of_trace_id) AS shadow_of_trace_id,
    IF(REGEXP_CONTAINS(experiment_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(experiment_id) > 64, TO_HEX(SHA256(experiment_id)), experiment_id) AS experiment_id,
    IF(REGEXP_CONTAINS(variant_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(variant_id) > 64, TO_HEX(SHA256(variant_id)), variant_id) AS variant_id,
    IF(REGEXP_CONTAINS(eval_split, r'[^A-Za-z0-9_.:-]') OR LENGTH(eval_split) > 64, NULL, eval_split) AS eval_split,
    IF(REGEXP_CONTAINS(policy_sha256, r'[^A-Za-z0-9_.:-]') OR LENGTH(policy_sha256) > 64, TO_HEX(SHA256(policy_sha256)), policy_sha256) AS policy_sha256,
    IF(REGEXP_CONTAINS(amended_clause_ids, r'[^A-Za-z0-9_.:,-]') OR LENGTH(amended_clause_ids) > 256, NULL, amended_clause_ids) AS amended_clause_ids,
    IF(REGEXP_CONTAINS(target_clause_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(target_clause_id) > 64, TO_HEX(SHA256(target_clause_id)), target_clause_id) AS target_clause_id,
    is_synthetic, evaluated_at,
    IF(REGEXP_CONTAINS(eval_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(eval_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(eval_run_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(eval_run_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(rubric_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(rubric_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(rubric_version, r'[^A-Za-z0-9_.:-]') OR LENGTH(rubric_version) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(judge_model_snapshot_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(judge_model_snapshot_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(judge_prompt_sha256, r'[^A-Za-z0-9_.:-]') OR LENGTH(judge_prompt_sha256) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(judge_status, r'[^A-Za-z0-9_.:-]') OR LENGTH(judge_status) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(case_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(case_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(shadow_of_trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(shadow_of_trace_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(experiment_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(experiment_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(variant_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(variant_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(eval_split, r'[^A-Za-z0-9_.:-]') OR LENGTH(eval_split) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(policy_sha256, r'[^A-Za-z0-9_.:-]') OR LENGTH(policy_sha256) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(amended_clause_ids, r'[^A-Za-z0-9_.:,-]') OR LENGTH(amended_clause_ids) > 256, 1, 0)
      + IF(REGEXP_CONTAINS(target_clause_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(target_clause_id) > 64, 1, 0)
      AS sanitized_cnt
  FROM `agent_eval.v_eval_verdicts_text_free`
  WHERE evaluated_at >= from_time AND evaluated_at < to_time
    AND NOT (REGEXP_CONTAINS(judge_model, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(judge_model) > 128)
    AND NOT (REGEXP_CONTAINS(sampling_stratum, r'[^A-Za-z0-9_.:-]') OR LENGTH(sampling_stratum) > 64)
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_bq_query_jobs`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    IF(REGEXP_CONTAINS(job_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(job_id) > 64, TO_HEX(SHA256(job_id)), job_id) AS job_id,
    IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
    IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
    total_bytes_billed, total_slot_ms, pricing_mode,
    query_cost_usd, created_at,
    IF(REGEXP_CONTAINS(job_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(job_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, 1, 0)
      AS sanitized_cnt
  FROM `agent_eval.v_regional_bq_query_jobs`
  WHERE created_at >= from_time AND created_at < to_time
    AND NOT (REGEXP_CONTAINS(pricing_mode, r'[^A-Za-z0-9_.:-]') OR LENGTH(pricing_mode) > 64)
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_source_handoff_burst_metrics_1m`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    minute_utc,
    IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(runtime_pool_id) > 64, TO_HEX(SHA256(runtime_pool_id)), runtime_pool_id) AS runtime_pool_id,
    IF(REGEXP_CONTAINS(trace_owner_app_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_owner_app_id) > 64, TO_HEX(SHA256(trace_owner_app_id)), trace_owner_app_id) AS trace_owner_app_id,
    IF(REGEXP_CONTAINS(risk_tier, r'[^A-Za-z0-9_.:-]') OR LENGTH(risk_tier) > 64, NULL, risk_tier) AS risk_tier,
    window_sec, weighted_burndown_units,
    committed_capacity_units, peak_burst_ratio, pt_requests, priority_spillover_requests,
    standard_spillover_requests, involuntary_spillover_requests, http_429_count,
    rate_limit_429_count, capacity_contention_429_count,
    gateway_failover_count, caller_retry_count,
    IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(runtime_pool_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(trace_owner_app_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_owner_app_id) > 64, 1, 0)
      + IF(REGEXP_CONTAINS(risk_tier, r'[^A-Za-z0-9_.:-]') OR LENGTH(risk_tier) > 64, 1, 0)
      AS sanitized_cnt
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.burst_metrics_1m`
  WHERE minute_utc >= from_time AND minute_utc < to_time
);

CREATE OR REPLACE VIEW `agent_eval.v_source_handoff_sme_labels` AS
SELECT
  label_id,
  IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_id) > 64, TO_HEX(SHA256(trace_id)), trace_id) AS trace_id,
  IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
  IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
  rubric_id, rubric_version, rater_id,
  rater_a_id, rater_b_id, adjudicator_id, sampling_stratum, rule0_pass, rater_a_score,
  rater_b_score, human_ordinal_score, human_pass, judge_ordinal_score, judge_pass,
  judge_model_snapshot_id, judge_prompt_sha256, calibration_snapshot_id, context_layer_sha256,
  validation_expiry_date, labeled_at,
  IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_id) > 64, 1, 0)
    + IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, 1, 0)
    + IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0)
    AS sanitized_cnt
FROM `agent_eval.sme_labels`;

CREATE OR REPLACE VIEW `agent_eval.v_source_handoff_workload_thresholds` AS
SELECT
  IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
  display_name, cost_center, sla_latency_ms, max_tool_calls,
  max_repeated_tool_calls, monthly_budget_usd, is_external_counterparty, storage_usd_per_outcome,
  autonomy_tier, lifecycle_track_policy, funded_gsus, spillover_tier, pt_commitment_months,
  updated_at,
  IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0) AS sanitized_cnt
FROM `agent_eval.workload_thresholds`;

CREATE OR REPLACE VIEW `agent_eval.v_source_handoff_app_registry` AS
SELECT
  IF(REGEXP_CONTAINS(app_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(app_id) > 64, TO_HEX(SHA256(app_id)), app_id) AS app_id,
  IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
  service_name, environment, owner, business_unit, risk_tier,
  payload_profile, sampling_mode, runtime_lane, mrm_model_id, validation_expiry_date,
  effective_from, effective_to,
  IF(REGEXP_CONTAINS(app_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(app_id) > 64, 1, 0)
    + IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0)
    AS sanitized_cnt
FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry`;

CREATE OR REPLACE VIEW `agent_eval.v_source_handoff_capacity_pools` AS
SELECT
  order_id,
  IF(REGEXP_CONTAINS(pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(pool_id) > 64, TO_HEX(SHA256(pool_id)), pool_id) AS pool_id,
  IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(runtime_pool_id) > 64, TO_HEX(SHA256(runtime_pool_id)), runtime_pool_id) AS runtime_pool_id,
  cloud_provider, scope_key, model, region, committed_units,
  unit_rate, reserved_capacity_tpm, renewal_type, expiry_date, min_cache_tokens, supports_priority_paygo,
  emits_traffic_type, effective_from, effective_to,
  IF(REGEXP_CONTAINS(pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(pool_id) > 64, 1, 0)
    + IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(runtime_pool_id) > 64, 1, 0)
    AS sanitized_cnt
FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_pools`;

CREATE OR REPLACE VIEW `agent_eval.v_source_handoff_capacity_allocations` AS
SELECT
  allocation_id,
  IF(REGEXP_CONTAINS(pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(pool_id) > 64, TO_HEX(SHA256(pool_id)), pool_id) AS pool_id,
  order_id,
  IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(runtime_pool_id) > 64, TO_HEX(SHA256(runtime_pool_id)), runtime_pool_id) AS runtime_pool_id,
  app_id, business_unit, cost_center,
  funded_units, effective_from, effective_to,
  IF(REGEXP_CONTAINS(pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(pool_id) > 64, 1, 0)
    + IF(REGEXP_CONTAINS(runtime_pool_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(runtime_pool_id) > 64, 1, 0)
    AS sanitized_cnt
FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_allocations`;

CREATE OR REPLACE VIEW `agent_eval.v_source_handoff_allowed_models` AS
SELECT
  provider, model, region, environment, business_unit, risk_tier, app_id, is_allowed,
  invokable_status, zdr_allowed, lifecycle_tier, eol_date, deprecation_notice_days,
  migration_target_model, min_cache_tokens, effective_from, effective_to
FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.allowed_models`;
