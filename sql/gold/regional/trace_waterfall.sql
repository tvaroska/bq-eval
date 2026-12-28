-- Gold Trace Waterfall Table Function & Per-Application Effective Risk Tier View (`ADR-048`, `ADR-049`).
-- Strict open-only boundary: reads ONLY `silver_open`, `silver_ref`, and `agent_eval`.
-- Never touches `silver_restricted`, `silver_internal`, Shape-3 BigLake, or Bronze tables.

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_trace_waterfall`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
WITH outs AS (
  SELECT outcome_id, MAX(outcome_owner) AS outcome_owner
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(from_time, to_time)
  GROUP BY outcome_id
),
raw_spans AS (
  SELECT
    1 AS prio, c.trace_id, c.span_id, c.parent_span_id,
    COALESCE(c.operation_name, 'chat') AS span_name,
    c.trace_owner_app_id AS raw_app_id,
    JSON_VALUE(c.labels, '$.service_name') AS call_service_name,
    COALESCE(c.agent_name, 'primary-agent') AS agent_name,
    COALESCE(JSON_VALUE(c.labels, '$.otel_span_kind'), IF(c.parent_span_id IS NULL OR c.operation_name = 'invoke_agent', 'SERVER', 'CLIENT')) AS otel_span_kind,
    CASE WHEN c.operation_name = 'embeddings' THEN 'embeddings' WHEN c.operation_name IN ('invoke_agent', 'execute_tool', 'retrieval') THEN c.operation_name ELSE 'chat' END AS span_kind,
    c.model_name, c.provider, c.lifecycle_track,
    CAST(NULL AS STRING) AS tool_name, CAST(NULL AS STRING) AS tool_call_status,
    CASE WHEN c.error_type IS NOT NULL OR COALESCE(c.http_status_code, 200) >= 400 THEN 'ERROR' ELSE 'OK' END AS status_code,
    (COALESCE(c.http_status_code, 0) = 429 OR (c.error_type IS NULL AND COALESCE(c.http_status_code, 200) < 400)) AS call_ok,
    c.finops_traffic_type AS raw_finops_traffic_type, c.serving_traffic_type, c.request_type_header, c.http_status_code,
    c.outcome_id AS raw_outcome_id, JSON_VALUE(c.labels, '$.source_mode') AS raw_source_mode,
    c.skill_name AS raw_skill_id, c.skill_version, c.skill_sha256 AS raw_skill_sha256,
    c.start_time, c.end_time,
    CAST(c.latency_ms AS FLOAT64) AS latency_ms, c.ttft_ms,
    c.input_tokens, c.cached_input_tokens, c.cache_write_5m_tokens, c.cache_write_1h_tokens, c.uncached_input_tokens,
    c.output_tokens, c.thinking_tokens, c.min_cache_tokens, c.meets_min_cache_floor, c.is_long_context_cliff,
    c.weighted_burndown_tokens, c.span_cost_usd,
    c.pt_weighted_burndown_tokens, c.paygo_weighted_burndown_tokens, c.paygo_span_cost_usd,
    0.0 AS sandbox_cpu_sec, 0.0 AS sandbox_mem_gb_sec,
    c.caller_retry_count, c.gateway_failover_attempts, c.pool_id, c.runtime_pool_id, c.tier_source,
    c.thought_signature_present, c.tool_definitions_sha256,
    CAST(NULL AS STRING) AS t_bu, CAST(NULL AS INT64) AS t_app_failed, CAST(NULL AS INT64) AS t_root_err, CAST(NULL AS INT64) AS t_gb,
    CAST(NULL AS STRING) AS t_traffic_type, CAST(NULL AS STRING) AS t_outcome_id, CAST(NULL AS STRING) AS t_service_name,
    CAST(NULL AS STRING) AS t_workflow_name, CAST(NULL AS STRING) AS t_skill_name, CAST(NULL AS STRING) AS t_skill_sha256,
    CAST(NULL AS STRING) AS t_session_id, CAST(NULL AS TIMESTAMP) AS t_receive_time
  FROM `agent_eval.gold_call_costs`(from_time, to_time) AS c
  UNION ALL
  SELECT
    2 AS prio, tc.trace_id, tc.span_id, tc.parent_span_id,
    tc.operation_name AS span_name, tc.trace_owner_app_id AS raw_app_id,
    JSON_VALUE(tc.labels, '$.service_name') AS call_service_name,
    COALESCE(tc.agent_name, 'primary-agent') AS agent_name,
    IF(tc.parent_span_id IS NULL, 'INTERNAL', 'CLIENT') AS otel_span_kind,
    IF(tc.operation_name = 'retrieval', 'retrieval', 'execute_tool') AS span_kind,
    'none' AS model_name, 'google' AS provider, 'long_term_ga' AS lifecycle_track,
    tc.tool_name,
    IF(tc.span_status = 'ERROR', COALESCE(JSON_VALUE(tc.labels, '$.tool_error_type'), 'ERROR'), 'SUCCESS') AS tool_call_status,
    IF(tc.span_status = 'ERROR', 'ERROR', 'OK') AS status_code,
    (COALESCE(tc.span_status, 'OK') != 'ERROR') AS call_ok,
    CAST(NULL AS STRING) AS raw_finops_traffic_type, 'STANDARD' AS serving_traffic_type, CAST(NULL AS STRING) AS request_type_header,
    SAFE_CAST(JSON_VALUE(tc.labels, '$.tool_http_status_code') AS INT64) AS http_status_code,
    tc.outcome_id AS raw_outcome_id, CAST(NULL AS STRING) AS raw_source_mode,
    tc.skill_name AS raw_skill_id, tc.skill_version, CAST(NULL AS STRING) AS raw_skill_sha256,
    tc.start_time, tc.end_time,
    CAST(tc.duration_ms AS FLOAT64) AS latency_ms, CAST(NULL AS FLOAT64) AS ttft_ms,
    0 AS input_tokens, 0 AS cached_input_tokens, 0 AS cache_write_5m_tokens, 0 AS cache_write_1h_tokens, 0 AS uncached_input_tokens,
    0 AS output_tokens, 0 AS thinking_tokens, 0 AS min_cache_tokens, TRUE AS meets_min_cache_floor, FALSE AS is_long_context_cliff,
    0.0 AS weighted_burndown_tokens, 0.0 AS span_cost_usd,
    0.0 AS pt_weighted_burndown_tokens, 0.0 AS paygo_weighted_burndown_tokens, 0.0 AS paygo_span_cost_usd,
    COALESCE(tc.sandbox_cpu_sec, 0.0) AS sandbox_cpu_sec, COALESCE(tc.sandbox_mem_gb_sec, 0.0) AS sandbox_mem_gb_sec,
    0 AS caller_retry_count, 0 AS gateway_failover_attempts, CAST(NULL AS STRING) AS pool_id, CAST(NULL AS STRING) AS runtime_pool_id,
    'span' AS tier_source, CAST(NULL AS BOOL) AS thought_signature_present, CAST(NULL AS STRING) AS tool_definitions_sha256,
    CAST(NULL AS STRING) AS t_bu, CAST(NULL AS INT64) AS t_app_failed, CAST(NULL AS INT64) AS t_root_err, CAST(NULL AS INT64) AS t_gb,
    CAST(NULL AS STRING) AS t_traffic_type, CAST(NULL AS STRING) AS t_outcome_id, CAST(NULL AS STRING) AS t_service_name,
    CAST(NULL AS STRING) AS t_workflow_name, CAST(NULL AS STRING) AS t_skill_name, CAST(NULL AS STRING) AS t_skill_sha256,
    CAST(NULL AS STRING) AS t_session_id, CAST(NULL AS TIMESTAMP) AS t_receive_time
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.tool_calls_open`(from_time, to_time) AS tc
  UNION ALL
  SELECT
    3 AS prio, t.trace_id, COALESCE(t.root_span_id, CONCAT('root:', t.trace_id)) AS span_id, CAST(NULL AS STRING) AS parent_span_id,
    'invoke_agent' AS span_name, t.trace_owner_app_id AS raw_app_id,
    t.service_name AS call_service_name, 'primary-agent' AS agent_name,
    'SERVER' AS otel_span_kind, 'invoke_agent' AS span_kind, 'none' AS model_name, 'google' AS provider, 'long_term_ga' AS lifecycle_track,
    CAST(NULL AS STRING) AS tool_name, CAST(NULL AS STRING) AS tool_call_status,
    IF(COALESCE(t.root_status, 'OK') = 'ERROR' OR COALESCE(t.app_failed, FALSE), 'ERROR', 'OK') AS status_code,
    (COALESCE(t.root_status, 'OK') != 'ERROR' AND NOT COALESCE(t.app_failed, FALSE)) AS call_ok,
    COALESCE(t.traffic_type, 'production_inference') AS raw_finops_traffic_type, 'STANDARD' AS serving_traffic_type, CAST(NULL AS STRING) AS request_type_header,
    IF(t.throttle_count > 0, 429, CAST(NULL AS INT64)) AS http_status_code,
    t.outcome_id AS raw_outcome_id, t.workflow_name AS raw_source_mode,
    t.skill_name AS raw_skill_id, CAST(NULL AS STRING) AS skill_version, t.skill_sha256 AS raw_skill_sha256,
    t.trace_start_time AS start_time, t.trace_end_time AS end_time,
    CAST(GREATEST(0, TIMESTAMP_DIFF(t.trace_end_time, t.trace_start_time, MILLISECOND)) AS FLOAT64) AS latency_ms,
    CAST(NULL AS FLOAT64) AS ttft_ms,
    0 AS input_tokens, 0 AS cached_input_tokens, 0 AS cache_write_5m_tokens, 0 AS cache_write_1h_tokens, 0 AS uncached_input_tokens,
    0 AS output_tokens, 0 AS thinking_tokens, 0 AS min_cache_tokens, TRUE AS meets_min_cache_floor, FALSE AS is_long_context_cliff,
    0.0 AS weighted_burndown_tokens, 0.0 AS span_cost_usd,
    0.0 AS pt_weighted_burndown_tokens, 0.0 AS paygo_weighted_burndown_tokens, 0.0 AS paygo_span_cost_usd,
    0.0 AS sandbox_cpu_sec, 0.0 AS sandbox_mem_gb_sec,
    0 AS caller_retry_count, 0 AS gateway_failover_attempts, CAST(NULL AS STRING) AS pool_id, CAST(NULL AS STRING) AS runtime_pool_id,
    'span' AS tier_source, CAST(NULL AS BOOL) AS thought_signature_present, t.tool_definitions_sha256,
    t.business_unit AS t_bu, IF(t.app_failed, 1, 0) AS t_app_failed, IF(COALESCE(t.root_status, 'OK') = 'ERROR', 1, 0) AS t_root_err,
    IF(COALESCE(t.guardrail_intervention_count, 0) > 0, 1, 0) AS t_gb, t.traffic_type AS t_traffic_type,
    t.outcome_id AS t_outcome_id, t.service_name AS t_service_name,
    t.workflow_name AS t_workflow_name, t.skill_name AS t_skill_name, t.skill_sha256 AS t_skill_sha256,
    t.conversation_id AS t_session_id, t.last_span_arrival_time AS t_receive_time
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(from_time, to_time) AS t
),
deduped_spans AS (
  SELECT
    r.prio, r.trace_id, r.span_id, r.parent_span_id, r.span_name,
    COALESCE(r.raw_app_id, 'unregistered_app') AS apphub_application_id,
    r.call_service_name, r.agent_name, r.otel_span_kind, r.span_kind, r.model_name, r.provider, r.lifecycle_track,
    r.tool_name, r.tool_call_status, r.status_code, r.call_ok, r.raw_finops_traffic_type, r.serving_traffic_type,
    r.request_type_header, r.http_status_code, r.raw_outcome_id, r.raw_source_mode,
    r.raw_skill_id, r.skill_version, r.raw_skill_sha256,
    r.start_time, r.end_time, r.latency_ms, r.ttft_ms,
    r.input_tokens, r.cached_input_tokens, r.cache_write_5m_tokens, r.cache_write_1h_tokens, r.uncached_input_tokens,
    r.output_tokens, r.thinking_tokens, r.min_cache_tokens, r.meets_min_cache_floor, r.is_long_context_cliff,
    r.weighted_burndown_tokens, r.span_cost_usd,
    r.pt_weighted_burndown_tokens, r.paygo_weighted_burndown_tokens, r.paygo_span_cost_usd,
    r.sandbox_cpu_sec, r.sandbox_mem_gb_sec,
    r.caller_retry_count, r.gateway_failover_attempts, r.pool_id, r.runtime_pool_id, r.tier_source,
    r.thought_signature_present, r.tool_definitions_sha256,
    MAX(r.t_bu) OVER (PARTITION BY r.trace_id) AS tr_bu,
    MAX(r.t_app_failed) OVER (PARTITION BY r.trace_id) AS tr_app_failed,
    MAX(r.t_root_err) OVER (PARTITION BY r.trace_id) AS tr_root_err,
    MAX(r.t_gb) OVER (PARTITION BY r.trace_id) AS tr_gb,
    MAX(r.t_traffic_type) OVER (PARTITION BY r.trace_id) AS tr_traffic_type,
    MAX(r.t_outcome_id) OVER (PARTITION BY r.trace_id) AS tr_outcome_id,
    MAX(r.t_service_name) OVER (PARTITION BY r.trace_id) AS tr_service_name,
    MAX(r.t_workflow_name) OVER (PARTITION BY r.trace_id) AS tr_workflow_name,
    MAX(r.t_skill_name) OVER (PARTITION BY r.trace_id) AS tr_skill_name,
    MAX(r.t_skill_sha256) OVER (PARTITION BY r.trace_id) AS tr_skill_sha256,
    MAX(r.t_session_id) OVER (PARTITION BY r.trace_id) AS tr_session_id,
    MAX(r.t_receive_time) OVER (PARTITION BY r.trace_id) AS tr_receive_time,
    ROW_NUMBER() OVER (
      PARTITION BY r.trace_id, r.span_id
      ORDER BY r.prio ASC, r.start_time ASC, COALESCE(r.span_name, '') ASC
    ) AS span_rn
  FROM raw_spans AS r
)
SELECT
  u.trace_id, u.span_id, u.parent_span_id, u.span_name, u.apphub_application_id,
  COALESCE(u.tr_bu, 'unassigned_bu') AS business_unit,
  COALESCE(ca.cost_center, wt.cost_center, 'UNASSIGNED') AS cost_center,
  COALESCE(u.call_service_name, u.tr_service_name, 'agent-service') AS service_name,
  u.agent_name, u.otel_span_kind, u.span_kind, u.model_name, u.provider, u.lifecycle_track,
  u.tool_name, u.tool_call_status, u.status_code,
  (u.call_ok AND COALESCE(u.tr_app_failed, 0) = 0 AND COALESCE(u.tr_root_err, 0) = 0) AS span_call_ok,
  (COALESCE(u.tr_gb, 0) > 0) AS guardrail_blocked,
  COALESCE(u.raw_finops_traffic_type, u.tr_traffic_type, 'production_inference') AS finops_traffic_type,
  u.serving_traffic_type, u.request_type_header, u.http_status_code,
  COALESCE(u.raw_outcome_id, u.tr_outcome_id) AS outcome_id,
  COALESCE(outs.outcome_owner, NULLIF(u.apphub_application_id, 'unregistered_app')) AS outcome_owner,
  CASE WHEN u.prio = 1 THEN COALESCE(u.raw_source_mode, u.tr_workflow_name) ELSE u.tr_workflow_name END AS source_mode,
  COALESCE(u.raw_skill_id, u.tr_skill_name) AS skill_id, u.skill_version,
  COALESCE(u.raw_skill_sha256, u.tr_skill_sha256) AS skill_sha256,
  u.tr_session_id AS session_id, CAST(NULL AS INT64) AS turn_index,
  u.start_time, u.end_time, u.tr_receive_time AS receive_time, u.latency_ms, u.ttft_ms,
  TIMESTAMP_DIFF(u.tr_receive_time, u.end_time, MILLISECOND) AS ingestion_lag_ms,
  u.input_tokens, u.cached_input_tokens, u.cache_write_5m_tokens, u.cache_write_1h_tokens, u.uncached_input_tokens,
  u.output_tokens, u.thinking_tokens, u.min_cache_tokens, u.meets_min_cache_floor, u.is_long_context_cliff,
  u.weighted_burndown_tokens, u.span_cost_usd,
  u.pt_weighted_burndown_tokens, u.paygo_weighted_burndown_tokens, u.paygo_span_cost_usd,
  u.sandbox_cpu_sec, u.sandbox_mem_gb_sec,
  u.caller_retry_count, u.gateway_failover_attempts, u.pool_id, u.runtime_pool_id, u.tier_source,
  u.thought_signature_present, u.tool_definitions_sha256
FROM deduped_spans AS u
LEFT JOIN outs ON COALESCE(u.raw_outcome_id, u.tr_outcome_id) = outs.outcome_id
-- Join SCD-2 workload_thresholds as of span start_time (`SQL-018`) alongside SCD-2 capacity_allocations.
LEFT JOIN `agent_eval.workload_thresholds` AS wt
  ON u.apphub_application_id = wt.apphub_application_id
  AND (wt.effective_from IS NULL OR wt.effective_from <= u.start_time)
  AND (wt.effective_to IS NULL OR u.start_time < wt.effective_to)
LEFT JOIN `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_allocations` AS ca
  ON u.apphub_application_id = ca.app_id
  AND ca.app_id IS NOT NULL
  AND ca.effective_from <= u.start_time
  AND (ca.effective_to IS NULL OR u.start_time < ca.effective_to)
WHERE u.span_rn = 1
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY u.trace_id, u.span_id
  ORDER BY
    IF(ca.allocation_id IS NOT NULL, 0, 1) ASC, ca.effective_from DESC, ca.allocation_id ASC,
    IF(wt.apphub_application_id IS NOT NULL, 0, 1) ASC,
    COALESCE(wt.effective_from, TIMESTAMP '1970-01-01 00:00:00 UTC') DESC,
    wt.updated_at DESC, COALESCE(wt.cost_center, '') DESC, wt.sla_latency_ms DESC
) = 1
);

CREATE OR REPLACE VIEW `agent_eval.v_regional_app_effective_risk_tier` AS
SELECT '${SOURCE_REGION}' AS source_region, COALESCE(trace_owner_app_id, 'unregistered_app') AS apphub_application_id, COUNT(*) AS trace_cnt,
  MIN(CASE WHEN unregistered_app OR COALESCE(app_identity_bound, FALSE) IS FALSE THEN 'RL-1' ELSE COALESCE(risk_tier, 'RL-1') END) AS effective_risk_tier
FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), CURRENT_TIMESTAMP())
GROUP BY 1, 2;
