-- Gold Split-SA Open Staging & Open Hand-Off Publisher (`ADR-048`, `ADR-049`, `ADR-056`).
-- Strict open-only boundary: reads ONLY `silver_open`, `silver_ref`, and `agent_eval` (zero restricted datasets).
-- Publishes 13 of the 18 hand-off tables: four window-staged open rollups and nine straight copies of regional
-- tables (verdicts without reasoning, reviewer labels, query jobs, burst metrics, thresholds, four catalogues).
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

CREATE OR REPLACE PROCEDURE `agent_eval.refresh_gold_open_staging`(
  IN p_from_time TIMESTAMP,
  IN p_to_time TIMESTAMP
)
BEGIN
  DECLARE v_now TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE v_hour_start TIMESTAMP DEFAULT TIMESTAMP_TRUNC(p_from_time, HOUR);
  DECLARE v_window_end TIMESTAMP DEFAULT TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE);
  DECLARE v_hour_end TIMESTAMP DEFAULT TIMESTAMP_ADD(TIMESTAMP_TRUNC(v_window_end, HOUR), INTERVAL 1 HOUR);
  -- Verdicts, query jobs and burst metrics arrive or change long after their own time stamp.
  DECLARE v_active_from TIMESTAMP DEFAULT LEAST(p_from_time, TIMESTAMP_SUB(p_to_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR));

  CREATE OR REPLACE TEMP TABLE _tmp_open_waterfall AS
  SELECT
    trace_id, span_id, parent_span_id, span_name, apphub_application_id, business_unit, cost_center,
    service_name, agent_name, otel_span_kind, span_kind, model_name, provider, lifecycle_track,
    tool_name, tool_call_status, status_code, span_call_ok, finops_traffic_type, serving_traffic_type,
    request_type_header, http_status_code, outcome_id, outcome_owner, source_mode, skill_id, skill_version,
    session_id, turn_index, start_time, end_time, receive_time, latency_ms, ingestion_lag_ms,
    input_tokens, cached_input_tokens, cache_write_5m_tokens, cache_write_1h_tokens, uncached_input_tokens,
    output_tokens, thinking_tokens, min_cache_tokens, meets_min_cache_floor, is_long_context_cliff,
    weighted_burndown_tokens, span_cost_usd, sandbox_cpu_sec, sandbox_mem_gb_sec,
    caller_retry_count, gateway_failover_attempts, pool_id, runtime_pool_id, tier_source,
    thought_signature_present, tool_definitions_sha256
  FROM `agent_eval.gold_trace_waterfall`(p_from_time, p_to_time);

  CREATE OR REPLACE TEMP TABLE _tmp_open_req_rec AS
  SELECT
    usage_hour, apphub_application_id, model_name, otel_span_count, server_request_count,
    caller_retry_count, gateway_failover_attempts, inferred_ambiguous_count, otel_429_count,
    server_429_count, otel_total_tokens, server_total_tokens, token_drift_pct,
    pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count, reconciliation_status
  FROM `agent_eval.gold_inference_request_reconciliation`(p_from_time, p_to_time);

  CREATE OR REPLACE TEMP TABLE _tmp_open_nudges AS
  SELECT
    event_id, trace_owner_app_id, nudge_id, event_type, feedback_reason, event_time
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(p_from_time, p_to_time)
  WHERE nudge_id IS NOT NULL;

  CREATE OR REPLACE TEMP TABLE _tmp_open_verdicts AS
  SELECT
    eval_id, eval_run_id, trace_id, outcome_id, apphub_application_id, rubric_id, rubric_version,
    judge_model, judge_model_snapshot_id, judge_prompt_sha256, seed, sampling_stratum, rule0_pass,
    ordinal_score, binary_pass, judge_status, judge_input_tokens, judge_output_tokens,
    judge_thinking_tokens, case_id, shadow_of_trace_id, experiment_id, variant_id, eval_split,
    policy_sha256, amended_clause_ids, target_clause_id, is_synthetic, evaluated_at
  FROM `agent_eval.v_eval_verdicts_text_free`
  WHERE evaluated_at >= v_active_from AND evaluated_at < p_to_time;

  CREATE OR REPLACE TEMP TABLE _tmp_open_bq_jobs AS
  SELECT
    job_id, apphub_application_id, outcome_id, total_bytes_billed, total_slot_ms, pricing_mode,
    query_cost_usd, created_at
  FROM `agent_eval.v_regional_bq_query_jobs`
  WHERE created_at >= v_active_from AND created_at < p_to_time;

  BEGIN TRANSACTION;
    DELETE FROM `agent_eval.gold_staged_open_waterfall`
    WHERE start_time >= p_from_time
      AND start_time < v_window_end
      AND trace_id IN (SELECT DISTINCT trace_id FROM _tmp_open_waterfall);

    INSERT INTO `agent_eval.gold_staged_open_waterfall` (
      trace_id, span_id, parent_span_id, span_name, apphub_application_id, business_unit, cost_center,
      service_name, agent_name, otel_span_kind, span_kind, model_name, provider, lifecycle_track,
      tool_name, tool_call_status, status_code, span_call_ok, finops_traffic_type, serving_traffic_type,
      request_type_header, http_status_code, outcome_id, outcome_owner, source_mode, skill_id, skill_version,
      session_id, turn_index, start_time, end_time, receive_time, latency_ms, ingestion_lag_ms,
      input_tokens, cached_input_tokens, cache_write_5m_tokens, cache_write_1h_tokens, uncached_input_tokens,
      output_tokens, thinking_tokens, min_cache_tokens, meets_min_cache_floor, is_long_context_cliff,
      weighted_burndown_tokens, span_cost_usd, sandbox_cpu_sec, sandbox_mem_gb_sec,
      caller_retry_count, gateway_failover_attempts, pool_id, runtime_pool_id, tier_source,
      thought_signature_present, tool_definitions_sha256, staged_at
    )
    SELECT
      trace_id, span_id, parent_span_id, span_name, apphub_application_id, business_unit, cost_center,
      service_name, agent_name, otel_span_kind, span_kind, model_name, provider, lifecycle_track,
      tool_name, tool_call_status, status_code, span_call_ok, finops_traffic_type, serving_traffic_type,
      request_type_header, http_status_code, outcome_id, outcome_owner, source_mode, skill_id, skill_version,
      session_id, turn_index, start_time, end_time, receive_time, latency_ms, ingestion_lag_ms,
      input_tokens, cached_input_tokens, cache_write_5m_tokens, cache_write_1h_tokens, uncached_input_tokens,
      output_tokens, thinking_tokens, min_cache_tokens, meets_min_cache_floor, is_long_context_cliff,
      weighted_burndown_tokens, span_cost_usd, sandbox_cpu_sec, sandbox_mem_gb_sec,
      caller_retry_count, gateway_failover_attempts, pool_id, runtime_pool_id, tier_source,
      thought_signature_present, tool_definitions_sha256, v_now AS staged_at
    FROM _tmp_open_waterfall;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_open_waterfall`
    WHERE source_region = '${SOURCE_REGION}'
      AND start_time >= p_from_time
      AND start_time < v_window_end
      AND trace_id IN (SELECT DISTINCT trace_id FROM _tmp_open_waterfall);

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_open_waterfall` (
      source_region, window_from_time, window_to_time,
      trace_id, span_id, parent_span_id, span_name, apphub_application_id, business_unit, cost_center,
      service_name, agent_name, otel_span_kind, span_kind, model_name, provider, lifecycle_track,
      tool_name, tool_call_status, status_code, span_call_ok, finops_traffic_type, serving_traffic_type,
      request_type_header, http_status_code, outcome_id, outcome_owner, source_mode, skill_id, skill_version,
      session_id, turn_index, start_time, end_time, receive_time, latency_ms, ingestion_lag_ms,
      input_tokens, cached_input_tokens, cache_write_5m_tokens, cache_write_1h_tokens, uncached_input_tokens,
      output_tokens, thinking_tokens, min_cache_tokens, meets_min_cache_floor, is_long_context_cliff,
      weighted_burndown_tokens, span_cost_usd, sandbox_cpu_sec, sandbox_mem_gb_sec,
      caller_retry_count, gateway_failover_attempts, pool_id, runtime_pool_id, tier_source,
      thought_signature_present, tool_definitions_sha256, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      trace_id, span_id, parent_span_id, span_name, apphub_application_id, business_unit, cost_center,
      service_name, agent_name, otel_span_kind, span_kind, model_name, provider, lifecycle_track,
      tool_name, tool_call_status, status_code, span_call_ok, finops_traffic_type, serving_traffic_type,
      request_type_header, http_status_code, outcome_id, outcome_owner, source_mode, skill_id, skill_version,
      session_id, turn_index, start_time, end_time, receive_time, latency_ms, ingestion_lag_ms,
      input_tokens, cached_input_tokens, cache_write_5m_tokens, cache_write_1h_tokens, uncached_input_tokens,
      output_tokens, thinking_tokens, min_cache_tokens, meets_min_cache_floor, is_long_context_cliff,
      weighted_burndown_tokens, span_cost_usd, sandbox_cpu_sec, sandbox_mem_gb_sec,
      caller_retry_count, gateway_failover_attempts, pool_id, runtime_pool_id, tier_source,
      thought_signature_present, tool_definitions_sha256, v_now AS staged_at
    FROM _tmp_open_waterfall;

    DELETE FROM `agent_eval.gold_staged_open_kpi`
    WHERE usage_hour >= v_hour_start AND usage_hour < v_hour_end;

    INSERT INTO `agent_eval.gold_staged_open_kpi` (
      usage_hour, timestamp, apphub_application_id, tenant, model_name, model,
      finops_traffic_type, serving_traffic_type, distinct_traces, span_count,
      ok_span_count, error_span_count, http_429_count, spillover_span_count,
      input_tokens, cached_input_tokens, cached_tokens, cache_write_5m_tokens,
      cache_write_1h_tokens, uncached_input_tokens, output_tokens, thinking_tokens,
      thoughts_tokens, long_context_cliff_spans, weighted_burndown_tokens,
      precomputed_weighted_burndown_tokens, total_cost_usd, staged_at
    )
    SELECT
      TIMESTAMP_TRUNC(w.start_time, HOUR) AS usage_hour,
      FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', TIMESTAMP_TRUNC(w.start_time, HOUR)) AS timestamp,
      w.apphub_application_id,
      w.apphub_application_id AS tenant,
      w.model_name,
      w.model_name AS model,
      w.finops_traffic_type,
      w.serving_traffic_type,
      COUNT(DISTINCT w.trace_id) AS distinct_traces,
      COUNT(*) AS span_count,
      COUNTIF(w.status_code = 'OK') AS ok_span_count,
      COUNTIF(w.status_code = 'ERROR') AS error_span_count,
      COUNTIF(w.http_status_code = 429) AS http_429_count,
      COUNTIF(UPPER(COALESCE(w.serving_traffic_type, 'STANDARD')) IN ('PRIORITY', 'STANDARD', 'FLEX')) AS spillover_span_count,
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
      IF(COUNTIF(w.span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(w.span_cost_usd)) AS total_cost_usd,
      v_now AS staged_at
    FROM `agent_eval.gold_staged_open_waterfall` AS w
    WHERE w.start_time >= v_hour_start AND w.start_time < v_hour_end
      AND w.model_name IS NOT NULL
      AND w.model_name != 'none'
    GROUP BY usage_hour, timestamp, w.apphub_application_id, w.model_name, w.finops_traffic_type, w.serving_traffic_type;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_open_kpi`
    WHERE source_region = '${SOURCE_REGION}'
      AND usage_hour >= v_hour_start AND usage_hour < v_hour_end;

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_open_kpi` (
      source_region, window_from_time, window_to_time,
      usage_hour, timestamp, apphub_application_id, tenant, model_name, model,
      finops_traffic_type, serving_traffic_type, distinct_traces, span_count,
      ok_span_count, error_span_count, http_429_count, spillover_span_count,
      input_tokens, cached_input_tokens, cached_tokens, cache_write_5m_tokens,
      cache_write_1h_tokens, uncached_input_tokens, output_tokens, thinking_tokens,
      thoughts_tokens, long_context_cliff_spans, weighted_burndown_tokens,
      precomputed_weighted_burndown_tokens, total_cost_usd, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      usage_hour, timestamp, apphub_application_id, tenant, model_name, model,
      finops_traffic_type, serving_traffic_type, distinct_traces, span_count,
      ok_span_count, error_span_count, http_429_count, spillover_span_count,
      input_tokens, cached_input_tokens, cached_tokens, cache_write_5m_tokens,
      cache_write_1h_tokens, uncached_input_tokens, output_tokens, thinking_tokens,
      thoughts_tokens, long_context_cliff_spans, weighted_burndown_tokens,
      precomputed_weighted_burndown_tokens, total_cost_usd, v_now AS staged_at
    FROM `agent_eval.gold_staged_open_kpi`
    WHERE usage_hour >= v_hour_start AND usage_hour < v_hour_end;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_request_reconciliation`
    WHERE source_region = '${SOURCE_REGION}'
      AND usage_hour >= v_hour_start AND usage_hour < v_hour_end;

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_request_reconciliation` (
      source_region, window_from_time, window_to_time,
      usage_hour, apphub_application_id, model_name, otel_span_count, server_request_count,
      caller_retry_count, gateway_failover_attempts, inferred_ambiguous_count, otel_429_count,
      server_429_count, otel_total_tokens, server_total_tokens, token_drift_pct,
      pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count,
      reconciliation_status, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      usage_hour, apphub_application_id, model_name, otel_span_count, server_request_count,
      caller_retry_count, gateway_failover_attempts, inferred_ambiguous_count, otel_429_count,
      server_429_count, otel_total_tokens, server_total_tokens, token_drift_pct,
      pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count,
      reconciliation_status, v_now AS staged_at
    FROM _tmp_open_req_rec;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_nudge_events`
    WHERE source_region = '${SOURCE_REGION}'
      AND (
        (event_time >= p_from_time AND event_time < p_to_time)
        OR event_id IN (SELECT DISTINCT event_id FROM _tmp_open_nudges)
      );

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_nudge_events` (
      source_region, window_from_time, window_to_time,
      event_id, trace_owner_app_id, nudge_id, event_type, feedback_reason, event_time, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      event_id, trace_owner_app_id, nudge_id, event_type, feedback_reason, event_time, v_now AS staged_at
    FROM _tmp_open_nudges;

    -- The hub reads the nine tables below from here and never from Gold or Silver. Verdicts, query jobs and
    -- burst metrics are replaced over the active look-back so late rows, edits and deletions follow; labels,
    -- thresholds and the four catalogues are small and replaced whole.
    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_eval_verdicts`
    WHERE source_region = '${SOURCE_REGION}'
      AND (
        (evaluated_at >= v_active_from AND evaluated_at < p_to_time)
        OR eval_id IN (SELECT DISTINCT eval_id FROM _tmp_open_verdicts)
      );

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_eval_verdicts` (
      source_region, window_from_time, window_to_time,
      eval_id, eval_run_id, trace_id, outcome_id, apphub_application_id, rubric_id, rubric_version,
      judge_model, judge_model_snapshot_id, judge_prompt_sha256, seed, sampling_stratum, rule0_pass,
      ordinal_score, binary_pass, judge_status, judge_input_tokens, judge_output_tokens,
      judge_thinking_tokens, case_id, shadow_of_trace_id, experiment_id, variant_id, eval_split,
      policy_sha256, amended_clause_ids, target_clause_id, is_synthetic, evaluated_at, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      eval_id, eval_run_id, trace_id, outcome_id, apphub_application_id, rubric_id, rubric_version,
      judge_model, judge_model_snapshot_id, judge_prompt_sha256, seed, sampling_stratum, rule0_pass,
      ordinal_score, binary_pass, judge_status, judge_input_tokens, judge_output_tokens,
      judge_thinking_tokens, case_id, shadow_of_trace_id, experiment_id, variant_id, eval_split,
      policy_sha256, amended_clause_ids, target_clause_id, is_synthetic, evaluated_at,
      v_now AS staged_at
    FROM _tmp_open_verdicts;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_bq_query_jobs`
    WHERE source_region = '${SOURCE_REGION}'
      AND (
        (created_at >= v_active_from AND created_at < p_to_time)
        OR job_id IN (SELECT DISTINCT job_id FROM _tmp_open_bq_jobs)
      );

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_bq_query_jobs` (
      source_region, window_from_time, window_to_time,
      job_id, apphub_application_id, outcome_id, total_bytes_billed, total_slot_ms, pricing_mode,
      query_cost_usd, created_at, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      job_id, apphub_application_id, outcome_id, total_bytes_billed, total_slot_ms, pricing_mode,
      query_cost_usd, created_at, v_now AS staged_at
    FROM _tmp_open_bq_jobs;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_burst_metrics_1m`
    WHERE source_region = '${SOURCE_REGION}'
      AND minute_utc >= v_active_from AND minute_utc < p_to_time;

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_burst_metrics_1m` (
      source_region, window_from_time, window_to_time,
      minute_utc, runtime_pool_id, trace_owner_app_id, risk_tier, window_sec, weighted_burndown_units,
      committed_capacity_units, peak_burst_ratio, pt_requests, priority_spillover_requests,
      standard_spillover_requests, involuntary_spillover_requests, http_429_count,
      gateway_failover_count, caller_retry_count, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      minute_utc, runtime_pool_id, trace_owner_app_id, risk_tier, window_sec, weighted_burndown_units,
      committed_capacity_units, peak_burst_ratio, pt_requests, priority_spillover_requests,
      standard_spillover_requests, involuntary_spillover_requests, http_429_count,
      gateway_failover_count, caller_retry_count, v_now AS staged_at
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.burst_metrics_1m`
    WHERE minute_utc >= v_active_from AND minute_utc < p_to_time;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_sme_labels`
    WHERE source_region = '${SOURCE_REGION}';

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_sme_labels` (
      source_region, window_from_time, window_to_time,
      label_id, trace_id, outcome_id, apphub_application_id, rubric_id, rubric_version, rater_id,
      rater_a_id, rater_b_id, adjudicator_id, sampling_stratum, rule0_pass, rater_a_score,
      rater_b_score, human_ordinal_score, human_pass, judge_ordinal_score, judge_pass,
      judge_model_snapshot_id, judge_prompt_sha256, calibration_snapshot_id, validation_expiry_date,
      labeled_at, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      label_id, trace_id, outcome_id, apphub_application_id, rubric_id, rubric_version, rater_id,
      rater_a_id, rater_b_id, adjudicator_id, sampling_stratum, rule0_pass, rater_a_score,
      rater_b_score, human_ordinal_score, human_pass, judge_ordinal_score, judge_pass,
      judge_model_snapshot_id, judge_prompt_sha256, calibration_snapshot_id, validation_expiry_date,
      labeled_at, v_now AS staged_at
    FROM `agent_eval.sme_labels`;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_workload_thresholds`
    WHERE source_region = '${SOURCE_REGION}';

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_workload_thresholds` (
      source_region, window_from_time, window_to_time,
      apphub_application_id, display_name, cost_center, sla_latency_ms, max_tool_calls,
      max_repeated_tool_calls, monthly_budget_usd, is_external_counterparty, storage_usd_per_outcome,
      autonomy_tier, lifecycle_track_policy, funded_gsus, spillover_tier, pt_commitment_months,
      updated_at, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      apphub_application_id, display_name, cost_center, sla_latency_ms, max_tool_calls,
      max_repeated_tool_calls, monthly_budget_usd, is_external_counterparty, storage_usd_per_outcome,
      autonomy_tier, lifecycle_track_policy, funded_gsus, spillover_tier, pt_commitment_months,
      updated_at, v_now AS staged_at
    FROM `agent_eval.workload_thresholds`;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_app_registry`
    WHERE source_region = '${SOURCE_REGION}';

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_app_registry` (
      source_region, window_from_time, window_to_time,
      app_id, apphub_application_id, service_name, environment, owner, business_unit, risk_tier,
      payload_profile, sampling_mode, runtime_lane, mrm_model_id, validation_expiry_date,
      effective_from, effective_to, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      app_id, apphub_application_id, service_name, environment, owner, business_unit, risk_tier,
      payload_profile, sampling_mode, runtime_lane, mrm_model_id, validation_expiry_date,
      effective_from, effective_to, v_now AS staged_at
    FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry`;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_capacity_pools`
    WHERE source_region = '${SOURCE_REGION}';

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_capacity_pools` (
      source_region, window_from_time, window_to_time,
      order_id, pool_id, runtime_pool_id, cloud_provider, scope_key, model, region, committed_units,
      unit_rate, renewal_type, expiry_date, min_cache_tokens, supports_priority_paygo,
      emits_traffic_type, effective_from, effective_to, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      order_id, pool_id, runtime_pool_id, cloud_provider, scope_key, model, region, committed_units,
      unit_rate, renewal_type, expiry_date, min_cache_tokens, supports_priority_paygo,
      emits_traffic_type, effective_from, effective_to, v_now AS staged_at
    FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_pools`;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_capacity_allocations`
    WHERE source_region = '${SOURCE_REGION}';

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_capacity_allocations` (
      source_region, window_from_time, window_to_time,
      allocation_id, pool_id, order_id, runtime_pool_id, app_id, business_unit, cost_center,
      funded_units, effective_from, effective_to, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      allocation_id, pool_id, order_id, runtime_pool_id, app_id, business_unit, cost_center,
      funded_units, effective_from, effective_to, v_now AS staged_at
    FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_allocations`;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_allowed_models`
    WHERE source_region = '${SOURCE_REGION}';

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_allowed_models` (
      source_region, window_from_time, window_to_time,
      provider, model, region, environment, business_unit, risk_tier, app_id, is_allowed,
      invokable_status, zdr_allowed, lifecycle_tier, eol_date, deprecation_notice_days,
      migration_target_model, min_cache_tokens, effective_from, effective_to, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      provider, model, region, environment, business_unit, risk_tier, app_id, is_allowed,
      invokable_status, zdr_allowed, lifecycle_tier, eol_date, deprecation_notice_days,
      migration_target_model, min_cache_tokens, effective_from, effective_to, v_now AS staged_at
    FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.allowed_models`;
  COMMIT TRANSACTION;
END;

-- Regional staging health view lets `--mode regional-eval` operators inspect staging refusals locally without a Hub.
CREATE OR REPLACE VIEW `agent_eval.v_regional_handoff_staging_health` AS
WITH latest_run AS (
  SELECT
    source_region,
    run_id AS last_staging_run_id,
    run_status AS last_staging_status,
    refusal_reason AS last_refusal_reason,
    window_from_time AS last_window_from_time,
    window_to_time AS last_window_to_time,
    staged_at AS last_staging_at
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY source_region ORDER BY staged_at DESC, run_id DESC) = 1
),
run_counts AS (
  SELECT
    source_region,
    COUNT(*) AS total_staging_runs,
    COUNTIF(run_status = 'SUCCEEDED') AS succeeded_staging_runs,
    COUNTIF(run_status = 'REFUSED') AS refused_staging_runs
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs`
  WHERE staged_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  GROUP BY 1
),
tomb_counts AS (
  SELECT
    source_region,
    COUNT(*) AS tombstone_count
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_tombstones`
  WHERE staged_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  GROUP BY 1
),
regions AS (
  SELECT source_region FROM latest_run
  UNION DISTINCT
  SELECT source_region FROM tomb_counts
)
SELECT
  r.source_region,
  lr.last_staging_run_id,
  COALESCE(lr.last_staging_status, 'UNKNOWN') AS last_staging_status,
  lr.last_refusal_reason,
  lr.last_window_from_time,
  lr.last_window_to_time,
  lr.last_staging_at,
  COALESCE(rc.total_staging_runs, 0) AS total_staging_runs,
  COALESCE(rc.succeeded_staging_runs, 0) AS succeeded_staging_runs,
  COALESCE(rc.refused_staging_runs, 0) AS refused_staging_runs,
  COALESCE(tc.tombstone_count, 0) AS tombstone_count,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), lr.last_staging_at, MINUTE) AS staging_staleness_minutes,
  CASE
    WHEN lr.last_staging_status IS NULL THEN 'NEVER_STAGED'
    WHEN lr.last_staging_status = 'REFUSED' THEN 'STAGING_REFUSED'
    WHEN COALESCE(rc.refused_staging_runs, 0) > 0 THEN 'DEGRADED_RECENT_REFUSAL'
    ELSE 'HEALTHY'
  END AS staging_health_status
FROM regions AS r
LEFT JOIN latest_run AS lr ON r.source_region = lr.source_region
LEFT JOIN run_counts AS rc ON r.source_region = rc.source_region
LEFT JOIN tomb_counts AS tc ON r.source_region = tc.source_region;
