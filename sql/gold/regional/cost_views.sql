-- Gold Cost Add-On Views & Attempt-Pricing Table Function (`ADR-048`, `ADR-049`).
-- Strict open-only boundary: reads ONLY `silver_open`, `silver_ref`, and `agent_eval`.
-- Never touches `silver_restricted`, `silver_internal`, Shape-3 BigLake, or Bronze tables.

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_call_costs`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  WITH mc AS (
    SELECT *
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.model_calls`(from_time, to_time)
  ),
  req_attempts AS (
    SELECT
      r.client_request_id, r.span_id, COALESCE(r.attempt_index, 1) AS attempt_index,
      r.request_time, r.response_model, r.request_model,
      r.serving_tier, r.tier_source, r.pool_id, r.runtime_pool_id, r.http_status_code, r.traffic_type,
      JSON_VALUE(r.labels, '$.request_type_header') AS request_type_header,
      (r.input_tokens IS NOT NULL OR r.output_tokens IS NOT NULL OR r.cache_read_tokens IS NOT NULL OR r.cache_write_5m_tokens IS NOT NULL OR r.cache_write_1h_tokens IS NOT NULL OR r.reasoning_tokens IS NOT NULL) AS r_has_usage,
      GREATEST(0, COALESCE(r.input_tokens, 0) - COALESCE(r.cache_read_tokens, 0) - COALESCE(r.cache_write_5m_tokens, 0) - COALESCE(r.cache_write_1h_tokens, 0)) AS att_uncached_tokens,
      COALESCE(r.cache_read_tokens, 0) AS att_cache_read_tokens,
      COALESCE(r.cache_write_5m_tokens, 0) AS att_cw5m_tokens,
      COALESCE(r.cache_write_1h_tokens, 0) AS att_cw1h_tokens,
      COALESCE(r.output_tokens, 0) AS att_output_tokens,
      COALESCE(r.reasoning_tokens, 0) AS att_thinking_tokens
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.requests`(
      TIMESTAMP_SUB(from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE),
      TIMESTAMP_ADD(to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
    ) AS r
  ),
  call_attempts AS (
    SELECT
      mc.trace_id, mc.span_id, mc.parent_span_id, mc.outcome_id, mc.trace_owner_app_id, mc.operation_name,
      mc.start_time, mc.end_time, mc.latency_ms, mc.agent_id, mc.agent_name, mc.skill_name, mc.skill_version, mc.skill_sha256,
      COALESCE(ra.response_model, ra.request_model, mc.response_model, mc.request_model, 'none') AS model_name,
      IF(
        STARTS_WITH(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(ra.response_model, ra.request_model, mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), 'text-embedding-'),
        REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(ra.response_model, ra.request_model, mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), r'-(?:ga|rc|qcd|preview)$', ''),
        REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(ra.response_model, ra.request_model, mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), r'-(?:\d{3}|ga|rc|qcd|preview)$', '')
      ) AS norm_model_name,
      mc.provider AS span_provider, mc.runtime_lane, mc.state_mode,
      COALESCE(ra.serving_tier, mc.serving_tier, 'STANDARD') AS att_serving_tier,
      COALESCE(ra.tier_source, 'span') AS att_tier_source,
      ra.pool_id AS att_pool_id, ra.runtime_pool_id AS att_runtime_pool_id, ra.request_type_header AS att_type_header,
      COALESCE(ra.attempt_index, 1) AS attempt_index,
      (ra.span_id IS NOT NULL) AS has_req_row,
      COALESCE(mc.traffic_type, ra.traffic_type, 'production_inference') AS finops_traffic_type,
      COALESCE(mc.traffic_type_attested, IF(ra.traffic_type IS NOT NULL, TRUE, CAST(NULL AS BOOL))) AS traffic_type_attested, mc.thought_signature_present, mc.caller_retry_count,
      mc.tool_definitions_sha256, mc.http_status_code AS mc_http_status_code, ra.http_status_code AS ra_http_status_code,
      mc.error_type, mc.content_missing, mc.model_confidence, mc.cascade_tier, mc.escalation_reason, mc.labels,
      IF(
        ra.span_id IS NOT NULL,
        ra.r_has_usage,
        (mc.input_tokens IS NOT NULL OR mc.output_tokens IS NOT NULL OR mc.cache_read_tokens IS NOT NULL OR mc.cache_write_tokens IS NOT NULL OR mc.reasoning_tokens IS NOT NULL)
      ) AS has_usage,
      COALESCE(ra.att_uncached_tokens, mc.input_tokens, 0) AS uncached_input_tokens,
      COALESCE(ra.att_cache_read_tokens, mc.cache_read_tokens, 0) AS cached_input_tokens,
      COALESCE(ra.att_cw5m_tokens, mc.cache_write_tokens, 0) AS cache_write_5m_tokens,
      COALESCE(ra.att_cw1h_tokens, 0) AS cache_write_1h_tokens,
      COALESCE(ra.att_output_tokens, mc.output_tokens, 0) AS output_tokens,
      COALESCE(ra.att_thinking_tokens, mc.reasoning_tokens, 0) AS thinking_tokens,
      ROW_NUMBER() OVER (PARTITION BY mc.trace_id, mc.span_id ORDER BY COALESCE(ra.attempt_index, 1) ASC, COALESCE(ra.request_time, mc.start_time) ASC) AS att_seq
    FROM mc
    LEFT JOIN req_attempts AS ra
      ON mc.client_request_id IS NOT NULL AND mc.client_request_id = ra.client_request_id AND mc.span_id = ra.span_id
  ),
  catalog_matched AS (
    SELECT
      jc.*,
      (jc.uncached_input_tokens + jc.cached_input_tokens + jc.cache_write_5m_tokens + jc.cache_write_1h_tokens) AS prompt_context_tokens,
      m.model_name AS m_mn, m.provider AS m_prov, m.lifecycle_track AS m_lt,
      m.input_usd_per_1m AS m_in, m.cached_input_usd_per_1m AS m_cin,
      m.cache_write_5m_usd_per_1m AS m_cw5, m.cache_write_1h_usd_per_1m AS m_cw1,
      m.output_usd_per_1m AS m_out, m.long_context_threshold_tokens AS m_lct,
      m.long_context_input_usd_per_1m AS m_lin, m.long_context_cached_usd_per_1m AS m_lcin,
      m.long_context_output_usd_per_1m AS m_lout,
      m.burndown_uncached_weight AS m_bu, m.burndown_cached_weight AS m_bc,
      m.burndown_cache_write_5m_weight AS m_b5, m.burndown_cache_write_1h_weight AS m_b1,
      m.burndown_output_weight AS m_bo, m.burndown_long_uncached_weight AS m_blu,
      m.burndown_long_cached_weight AS m_blc, m.burndown_long_output_weight AS m_blo,
      m.priority_paygo_multiplier AS m_pm, m.flex_paygo_multiplier AS m_fm,
      m.min_cache_tokens AS m_mct,
      ROW_NUMBER() OVER (PARTITION BY jc.trace_id, jc.span_id, jc.att_seq ORDER BY m.effective_start DESC, m.effective_end ASC) AS cat_rn
    FROM call_attempts AS jc
    LEFT JOIN `agent_eval.model_pricing_catalog` AS m
      ON jc.norm_model_name = m.model_name AND jc.start_time >= m.effective_start AND jc.start_time < m.effective_end
  ),
  priced_attempts AS (
    SELECT
      c.*,
      COALESCE(c.m_prov, d.provider, c.span_provider, 'google') AS provider,
      COALESCE(c.m_lt, d.lifecycle_track, 'long_term_ga') AS lifecycle_track,
      COALESCE(c.m_mct, d.min_cache_tokens, 0) AS min_cache_tokens,
      IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens) AS eff_cliff_threshold,
      (c.m_mn IS NOT NULL OR d.model_name IS NOT NULL) AS has_sku_match,
      (COALESCE(c.m_mct, d.min_cache_tokens, 0) <= 0 OR c.prompt_context_tokens >= COALESCE(c.m_mct, d.min_cache_tokens, 0)) AS att_meets_floor,
      (IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens) IS NOT NULL AND c.prompt_context_tokens > IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens)) AS att_is_cliff,
      CASE
        WHEN IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens) IS NOT NULL AND c.prompt_context_tokens > IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens) THEN
          (COALESCE(c.m_blu, d.burndown_long_uncached_weight, 2.0) * c.uncached_input_tokens)
          + (COALESCE(c.m_blc, d.burndown_long_cached_weight, 0.2) * c.cached_input_tokens)
          + ((COALESCE(c.m_blu, d.burndown_long_uncached_weight, 2.0) / COALESCE(NULLIF(COALESCE(c.m_bu, d.burndown_uncached_weight, 1.0), 0.0), 1.0)) * COALESCE(c.m_b5, d.burndown_cache_write_5m_weight, 1.0) * c.cache_write_5m_tokens)
          + ((COALESCE(c.m_blu, d.burndown_long_uncached_weight, 2.0) / COALESCE(NULLIF(COALESCE(c.m_bu, d.burndown_uncached_weight, 1.0), 0.0), 1.0)) * COALESCE(c.m_b1, d.burndown_cache_write_1h_weight, 1.0) * c.cache_write_1h_tokens)
          + (COALESCE(c.m_blo, d.burndown_long_output_weight, 7.5) * (c.output_tokens + c.thinking_tokens))
        ELSE
          (COALESCE(c.m_bu, d.burndown_uncached_weight, 1.0) * c.uncached_input_tokens)
          + (COALESCE(c.m_bc, d.burndown_cached_weight, 0.1) * c.cached_input_tokens)
          + (COALESCE(c.m_b5, d.burndown_cache_write_5m_weight, 1.0) * c.cache_write_5m_tokens)
          + (COALESCE(c.m_b1, d.burndown_cache_write_1h_weight, 1.0) * c.cache_write_1h_tokens)
          + (COALESCE(c.m_bo, d.burndown_output_weight, 4.0) * (c.output_tokens + c.thinking_tokens))
      END AS att_burndown,
      CASE
        WHEN NOT c.has_usage OR NOT (c.m_mn IS NOT NULL OR d.model_name IS NOT NULL) THEN CAST(NULL AS FLOAT64)
        WHEN c.prompt_context_tokens = 0 AND c.output_tokens = 0 AND c.thinking_tokens = 0 THEN 0.0
        ELSE
          (CASE UPPER(COALESCE(c.att_serving_tier, 'STANDARD'))
            WHEN 'PRIORITY' THEN COALESCE(c.m_pm, d.priority_paygo_multiplier, 1.8)
            WHEN 'FLEX' THEN COALESCE(c.m_fm, d.flex_paygo_multiplier, 0.5)
            ELSE 1.0 END) * (
            CASE
              WHEN IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens) IS NOT NULL AND c.prompt_context_tokens > IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens) THEN
                (c.uncached_input_tokens / 1e6) * COALESCE(c.m_lin, d.long_context_input_usd_per_1m)
                + (c.cached_input_tokens / 1e6) * COALESCE(c.m_lcin, d.long_context_cached_usd_per_1m)
                + (c.cache_write_5m_tokens / 1e6) * (COALESCE(c.m_lin, d.long_context_input_usd_per_1m) * COALESCE(c.m_b5, d.burndown_cache_write_5m_weight, 1.0))
                + (c.cache_write_1h_tokens / 1e6) * (COALESCE(c.m_lin, d.long_context_input_usd_per_1m) * COALESCE(c.m_b1, d.burndown_cache_write_1h_weight, 1.0))
                + ((c.output_tokens + c.thinking_tokens) / 1e6) * COALESCE(c.m_lout, d.long_context_output_usd_per_1m)
              ELSE
                (c.uncached_input_tokens / 1e6) * COALESCE(c.m_in, d.input_usd_per_1m)
                + (c.cached_input_tokens / 1e6) * COALESCE(c.m_cin, d.cached_input_usd_per_1m)
                + (c.cache_write_5m_tokens / 1e6) * COALESCE(c.m_cw5, d.cache_write_5m_usd_per_1m, c.m_in, d.input_usd_per_1m)
                + (c.cache_write_1h_tokens / 1e6) * COALESCE(c.m_cw1, d.cache_write_1h_usd_per_1m, c.m_in, d.input_usd_per_1m)
                + ((c.output_tokens + c.thinking_tokens) / 1e6) * COALESCE(c.m_out, d.output_usd_per_1m)
            END)
      END AS att_cost_usd
    FROM catalog_matched AS c
    LEFT JOIN `agent_eval.v_default_model_pricing` AS d ON c.norm_model_name = d.model_name
    WHERE c.cat_rn = 1
  ),
  ranked_attempts AS (
    SELECT p.*, ROW_NUMBER() OVER (PARTITION BY p.trace_id, p.span_id ORDER BY p.att_seq DESC) AS last_rn
    FROM priced_attempts AS p
  )
  SELECT
    ANY_VALUE(r.trace_id) AS trace_id, ANY_VALUE(r.span_id) AS span_id, ANY_VALUE(r.parent_span_id) AS parent_span_id,
    ANY_VALUE(r.outcome_id) AS outcome_id, ANY_VALUE(r.trace_owner_app_id) AS trace_owner_app_id, ANY_VALUE(r.operation_name) AS operation_name,
    ANY_VALUE(r.start_time) AS start_time, ANY_VALUE(r.end_time) AS end_time, ANY_VALUE(r.latency_ms) AS latency_ms,
    ANY_VALUE(r.agent_id) AS agent_id, ANY_VALUE(r.agent_name) AS agent_name, ANY_VALUE(r.skill_name) AS skill_name,
    ANY_VALUE(r.skill_version) AS skill_version, ANY_VALUE(r.skill_sha256) AS skill_sha256,
    MAX(IF(r.last_rn = 1, r.model_name, NULL)) AS model_name,
    MAX(IF(r.last_rn = 1, r.provider, NULL)) AS provider,
    MAX(IF(r.last_rn = 1, r.lifecycle_track, NULL)) AS lifecycle_track,
    ANY_VALUE(r.runtime_lane) AS runtime_lane, ANY_VALUE(r.state_mode) AS state_mode,
    MAX(IF(r.last_rn = 1, r.att_serving_tier, NULL)) AS serving_traffic_type,
    MAX(IF(r.last_rn = 1, r.att_tier_source, NULL)) AS tier_source,
    MAX(IF(r.last_rn = 1, r.att_pool_id, NULL)) AS pool_id,
    MAX(IF(r.last_rn = 1, r.att_runtime_pool_id, NULL)) AS runtime_pool_id,
    MAX(IF(r.last_rn = 1, r.att_type_header, NULL)) AS request_type_header,
    ANY_VALUE(r.finops_traffic_type) AS finops_traffic_type,
    ANY_VALUE(r.traffic_type_attested) AS traffic_type_attested, ANY_VALUE(r.thought_signature_present) AS thought_signature_present,
    ANY_VALUE(r.caller_retry_count) AS caller_retry_count,
    IF(LOGICAL_OR(r.has_req_row), GREATEST(0, COUNT(*) - 1), 0) AS gateway_failover_attempts,
    ANY_VALUE(r.tool_definitions_sha256) AS tool_definitions_sha256,
    COALESCE(ANY_VALUE(r.mc_http_status_code), MAX(IF(r.ra_http_status_code = 429, 429, r.ra_http_status_code))) AS http_status_code,
    ANY_VALUE(r.error_type) AS error_type, ANY_VALUE(r.content_missing) AS content_missing, ANY_VALUE(r.model_confidence) AS model_confidence,
    ANY_VALUE(r.cascade_tier) AS cascade_tier, ANY_VALUE(r.escalation_reason) AS escalation_reason,
    SUM(r.prompt_context_tokens) AS input_tokens, SUM(r.cached_input_tokens) AS cached_input_tokens,
    SUM(r.cache_write_5m_tokens) AS cache_write_5m_tokens, SUM(r.cache_write_1h_tokens) AS cache_write_1h_tokens,
    SUM(r.uncached_input_tokens) AS uncached_input_tokens, SUM(r.output_tokens) AS output_tokens, SUM(r.thinking_tokens) AS thinking_tokens,
    MAX(r.min_cache_tokens) AS min_cache_tokens,
    LOGICAL_AND(r.att_meets_floor) AS meets_min_cache_floor,
    LOGICAL_OR(r.att_is_cliff) AS is_long_context_cliff,
    SUM(r.att_burndown) AS weighted_burndown_tokens,
    IF(COUNTIF(r.att_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(r.att_cost_usd)) AS span_cost_usd,
    ANY_VALUE(r.labels) AS labels
  FROM ranked_attempts AS r
  GROUP BY r.trace_id, r.span_id
);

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
    c.skill_name AS raw_skill_id, c.skill_version, c.start_time, c.end_time,
    CAST(c.latency_ms AS FLOAT64) AS latency_ms,
    c.input_tokens, c.cached_input_tokens, c.cache_write_5m_tokens, c.cache_write_1h_tokens, c.uncached_input_tokens,
    c.output_tokens, c.thinking_tokens, c.min_cache_tokens, c.meets_min_cache_floor, c.is_long_context_cliff,
    c.weighted_burndown_tokens, c.span_cost_usd, 0.0 AS sandbox_cpu_sec, 0.0 AS sandbox_mem_gb_sec,
    c.caller_retry_count, c.gateway_failover_attempts, c.pool_id, c.runtime_pool_id, c.tier_source,
    c.thought_signature_present, c.tool_definitions_sha256,
    CAST(NULL AS STRING) AS t_bu, CAST(NULL AS INT64) AS t_app_failed, CAST(NULL AS INT64) AS t_root_err, CAST(NULL AS STRING) AS t_traffic_type,
    CAST(NULL AS STRING) AS t_outcome_id, CAST(NULL AS STRING) AS t_service_name, CAST(NULL AS STRING) AS t_workflow_name,
    CAST(NULL AS STRING) AS t_skill_name, CAST(NULL AS STRING) AS t_session_id, CAST(NULL AS TIMESTAMP) AS t_receive_time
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
    tc.skill_name AS raw_skill_id, tc.skill_version, tc.start_time, tc.end_time,
    CAST(tc.duration_ms AS FLOAT64) AS latency_ms,
    0 AS input_tokens, 0 AS cached_input_tokens, 0 AS cache_write_5m_tokens, 0 AS cache_write_1h_tokens, 0 AS uncached_input_tokens,
    0 AS output_tokens, 0 AS thinking_tokens, 0 AS min_cache_tokens, TRUE AS meets_min_cache_floor, FALSE AS is_long_context_cliff,
    0.0 AS weighted_burndown_tokens, 0.0 AS span_cost_usd,
    COALESCE(tc.sandbox_cpu_sec, 0.0) AS sandbox_cpu_sec, COALESCE(tc.sandbox_mem_gb_sec, 0.0) AS sandbox_mem_gb_sec,
    0 AS caller_retry_count, 0 AS gateway_failover_attempts, CAST(NULL AS STRING) AS pool_id, CAST(NULL AS STRING) AS runtime_pool_id,
    'span' AS tier_source, CAST(NULL AS BOOL) AS thought_signature_present, CAST(NULL AS STRING) AS tool_definitions_sha256,
    CAST(NULL AS STRING) AS t_bu, CAST(NULL AS INT64) AS t_app_failed, CAST(NULL AS INT64) AS t_root_err, CAST(NULL AS STRING) AS t_traffic_type,
    CAST(NULL AS STRING) AS t_outcome_id, CAST(NULL AS STRING) AS t_service_name, CAST(NULL AS STRING) AS t_workflow_name,
    CAST(NULL AS STRING) AS t_skill_name, CAST(NULL AS STRING) AS t_session_id, CAST(NULL AS TIMESTAMP) AS t_receive_time
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.tool_calls_open`(from_time, to_time) AS tc
  UNION ALL
  SELECT
    3 AS prio, t.trace_id, COALESCE(t.root_span_id, CONCAT('root:', t.trace_id)) AS span_id, CAST(NULL AS STRING) AS parent_span_id,
    'invoke_agent' AS span_name, t.trace_owner_app_id AS raw_app_id,
    JSON_VALUE(t.labels, '$.service_name') AS call_service_name, 'primary-agent' AS agent_name,
    'SERVER' AS otel_span_kind, 'invoke_agent' AS span_kind, 'none' AS model_name, 'google' AS provider, 'long_term_ga' AS lifecycle_track,
    CAST(NULL AS STRING) AS tool_name, CAST(NULL AS STRING) AS tool_call_status,
    IF(COALESCE(t.root_status, 'OK') = 'ERROR' OR COALESCE(t.app_failed, FALSE), 'ERROR', 'OK') AS status_code,
    (COALESCE(t.root_status, 'OK') != 'ERROR' AND NOT COALESCE(t.app_failed, FALSE)) AS call_ok,
    COALESCE(t.traffic_type, 'production_inference') AS raw_finops_traffic_type, 'STANDARD' AS serving_traffic_type, CAST(NULL AS STRING) AS request_type_header,
    IF(t.throttle_count > 0, 429, CAST(NULL AS INT64)) AS http_status_code,
    t.outcome_id AS raw_outcome_id, JSON_VALUE(t.labels, '$.workflow_name') AS raw_source_mode,
    t.skill_name AS raw_skill_id, CAST(NULL AS STRING) AS skill_version, t.trace_start_time AS start_time, t.trace_end_time AS end_time,
    CAST(GREATEST(0, TIMESTAMP_DIFF(t.trace_end_time, t.trace_start_time, MILLISECOND)) AS FLOAT64) AS latency_ms,
    0 AS input_tokens, 0 AS cached_input_tokens, 0 AS cache_write_5m_tokens, 0 AS cache_write_1h_tokens, 0 AS uncached_input_tokens,
    0 AS output_tokens, 0 AS thinking_tokens, 0 AS min_cache_tokens, TRUE AS meets_min_cache_floor, FALSE AS is_long_context_cliff,
    0.0 AS weighted_burndown_tokens, 0.0 AS span_cost_usd, 0.0 AS sandbox_cpu_sec, 0.0 AS sandbox_mem_gb_sec,
    0 AS caller_retry_count, 0 AS gateway_failover_attempts, CAST(NULL AS STRING) AS pool_id, CAST(NULL AS STRING) AS runtime_pool_id,
    'span' AS tier_source, CAST(NULL AS BOOL) AS thought_signature_present, t.tool_definitions_sha256,
    t.business_unit AS t_bu, IF(t.app_failed, 1, 0) AS t_app_failed, IF(COALESCE(t.root_status, 'OK') = 'ERROR', 1, 0) AS t_root_err, t.traffic_type AS t_traffic_type,
    t.outcome_id AS t_outcome_id, JSON_VALUE(t.labels, '$.service_name') AS t_service_name,
    JSON_VALUE(t.labels, '$.workflow_name') AS t_workflow_name, t.skill_name AS t_skill_name,
    t.conversation_id AS t_session_id, t.last_span_arrival_time AS t_receive_time
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(from_time, to_time) AS t
),
deduped_spans AS (
  SELECT
    r.prio, r.trace_id, r.span_id, r.parent_span_id, r.span_name,
    COALESCE(r.raw_app_id, 'unregistered_app') AS apphub_application_id,
    r.call_service_name, r.agent_name, r.otel_span_kind, r.span_kind, r.model_name, r.provider, r.lifecycle_track,
    r.tool_name, r.tool_call_status, r.status_code, r.call_ok, r.raw_finops_traffic_type, r.serving_traffic_type,
    r.request_type_header, r.http_status_code, r.raw_outcome_id, r.raw_source_mode, r.raw_skill_id, r.skill_version,
    r.start_time, r.end_time, r.latency_ms,
    r.input_tokens, r.cached_input_tokens, r.cache_write_5m_tokens, r.cache_write_1h_tokens, r.uncached_input_tokens,
    r.output_tokens, r.thinking_tokens, r.min_cache_tokens, r.meets_min_cache_floor, r.is_long_context_cliff,
    r.weighted_burndown_tokens, r.span_cost_usd, r.sandbox_cpu_sec, r.sandbox_mem_gb_sec,
    r.caller_retry_count, r.gateway_failover_attempts, r.pool_id, r.runtime_pool_id, r.tier_source,
    r.thought_signature_present, r.tool_definitions_sha256,
    MAX(r.t_bu) OVER (PARTITION BY r.trace_id) AS tr_bu,
    MAX(r.t_app_failed) OVER (PARTITION BY r.trace_id) AS tr_app_failed,
    MAX(r.t_root_err) OVER (PARTITION BY r.trace_id) AS tr_root_err,
    MAX(r.t_traffic_type) OVER (PARTITION BY r.trace_id) AS tr_traffic_type,
    MAX(r.t_outcome_id) OVER (PARTITION BY r.trace_id) AS tr_outcome_id,
    MAX(r.t_service_name) OVER (PARTITION BY r.trace_id) AS tr_service_name,
    MAX(r.t_workflow_name) OVER (PARTITION BY r.trace_id) AS tr_workflow_name,
    MAX(r.t_skill_name) OVER (PARTITION BY r.trace_id) AS tr_skill_name,
    MAX(r.t_session_id) OVER (PARTITION BY r.trace_id) AS tr_session_id,
    MAX(r.t_receive_time) OVER (PARTITION BY r.trace_id) AS tr_receive_time,
    ROW_NUMBER() OVER (PARTITION BY r.trace_id, r.span_id ORDER BY r.prio ASC) AS span_rn
  FROM raw_spans AS r
),
active_alloc_cc AS (
  SELECT app_id, cost_center
  FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_allocations`
  WHERE effective_to IS NULL AND app_id IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY app_id ORDER BY effective_from DESC, allocation_id ASC) = 1
),
active_wt AS (
  -- Deduplicate append-only threshold history to the newest row per application so spans never fan out.
  SELECT apphub_application_id, cost_center
  FROM `agent_eval.workload_thresholds`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY apphub_application_id ORDER BY updated_at DESC) = 1
)
SELECT
  u.trace_id, u.span_id, u.parent_span_id, u.span_name, u.apphub_application_id,
  COALESCE(u.tr_bu, 'unassigned_bu') AS business_unit,
  COALESCE(ca.cost_center, wt.cost_center, 'UNASSIGNED') AS cost_center,
  COALESCE(u.call_service_name, u.tr_service_name, 'agent-service') AS service_name,
  u.agent_name, u.otel_span_kind, u.span_kind, u.model_name, u.provider, u.lifecycle_track,
  u.tool_name, u.tool_call_status, u.status_code,
  (u.call_ok AND COALESCE(u.tr_app_failed, 0) = 0 AND COALESCE(u.tr_root_err, 0) = 0) AS span_call_ok,
  COALESCE(u.raw_finops_traffic_type, u.tr_traffic_type, 'production_inference') AS finops_traffic_type,
  u.serving_traffic_type, u.request_type_header, u.http_status_code,
  COALESCE(u.raw_outcome_id, u.tr_outcome_id) AS outcome_id,
  COALESCE(outs.outcome_owner, NULLIF(u.apphub_application_id, 'unregistered_app')) AS outcome_owner,
  CASE WHEN u.prio = 1 THEN COALESCE(u.raw_source_mode, u.tr_workflow_name) ELSE u.tr_workflow_name END AS source_mode,
  COALESCE(u.raw_skill_id, u.tr_skill_name) AS skill_id, u.skill_version,
  u.tr_session_id AS session_id, CAST(NULL AS INT64) AS turn_index,
  u.start_time, u.end_time, u.tr_receive_time AS receive_time, u.latency_ms,
  TIMESTAMP_DIFF(u.tr_receive_time, u.end_time, MILLISECOND) AS ingestion_lag_ms,
  u.input_tokens, u.cached_input_tokens, u.cache_write_5m_tokens, u.cache_write_1h_tokens, u.uncached_input_tokens,
  u.output_tokens, u.thinking_tokens, u.min_cache_tokens, u.meets_min_cache_floor, u.is_long_context_cliff,
  u.weighted_burndown_tokens, u.span_cost_usd, u.sandbox_cpu_sec, u.sandbox_mem_gb_sec,
  u.caller_retry_count, u.gateway_failover_attempts, u.pool_id, u.runtime_pool_id, u.tier_source,
  u.thought_signature_present, u.tool_definitions_sha256
FROM deduped_spans AS u
LEFT JOIN outs ON COALESCE(u.raw_outcome_id, u.tr_outcome_id) = outs.outcome_id
LEFT JOIN active_wt AS wt ON u.apphub_application_id = wt.apphub_application_id
LEFT JOIN active_alloc_cc AS ca ON u.apphub_application_id = ca.app_id
WHERE u.span_rn = 1
);

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_inference_request_reconciliation`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
WITH req_raw AS (
  SELECT
    client_request_id, span_id, request_time,
    COALESCE(trace_owner_app_id, 'unregistered_app') AS apphub_application_id,
    IF(
      STARTS_WITH(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(response_model, request_model, 'none')), r'@.*$', ''), r'^.*/', ''), 'text-embedding-'),
      REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(response_model, request_model, 'none')), r'@.*$', ''), r'^.*/', ''), r'-(?:ga|rc|qcd|preview)$', ''),
      REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(response_model, request_model, 'none')), r'@.*$', ''), r'^.*/', ''), r'-(?:\d{3}|ga|rc|qcd|preview)$', '')
    ) AS model_name,
    attempt_index, http_status_code, tier_source, serving_tier,
    JSON_VALUE(labels, '$.request_type_header') AS request_type_header,
    GREATEST(COALESCE(input_tokens, 0), COALESCE(cache_read_tokens, 0) + COALESCE(cache_write_5m_tokens, 0) + COALESCE(cache_write_1h_tokens, 0)) + COALESCE(output_tokens, 0) + COALESCE(reasoning_tokens, 0) AS req_total_tokens
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.requests`(from_time, to_time)
  WHERE COALESCE(response_model, request_model) IS NOT NULL AND COALESCE(response_model, request_model) != 'none'
),
req_clock AS (
  SELECT client_request_id, span_id, MIN(TIMESTAMP_TRUNC(request_time, HOUR)) AS req_hour,
    GREATEST(0, COUNT(*) - 1) AS gw_failover_attempts, MAX(request_type_header) AS req_type_header
  FROM req_raw WHERE client_request_id IS NOT NULL GROUP BY 1, 2
),
otel_hourly AS (
  SELECT
    COALESCE(rc.req_hour, TIMESTAMP_TRUNC(mc.start_time, HOUR)) AS usage_hour,
    COALESCE(mc.trace_owner_app_id, 'unregistered_app') AS apphub_application_id,
    IF(
      STARTS_WITH(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), 'text-embedding-'),
      REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), r'-(?:ga|rc|qcd|preview)$', ''),
      REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), r'-(?:\d{3}|ga|rc|qcd|preview)$', '')
    ) AS model_name,
    COUNT(*) AS otel_span_count, COUNTIF(mc.http_status_code = 429) AS otel_429_count,
    SUM(COALESCE(mc.caller_retry_count, 0)) AS caller_retry_count, SUM(COALESCE(rc.gw_failover_attempts, 0)) AS gateway_failover_attempts,
    SUM(COALESCE(mc.input_tokens, 0) + COALESCE(mc.cache_read_tokens, 0) + COALESCE(mc.cache_write_tokens, 0) + COALESCE(mc.output_tokens, 0) + COALESCE(mc.reasoning_tokens, 0)) AS otel_total_tokens,
    COUNTIF(UPPER(COALESCE(mc.serving_tier, 'STANDARD')) != 'PROVISIONED_THROUGHPUT' AND LOWER(COALESCE(rc.req_type_header, JSON_VALUE(mc.labels, '$.request_type_header'), '')) != 'shared') AS otel_pt_eligible_spillover_count,
    COUNTIF(LOWER(COALESCE(rc.req_type_header, JSON_VALUE(mc.labels, '$.request_type_header'), '')) = 'shared') AS otel_shared_bypass_count
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.model_calls`(from_time, to_time) AS mc
  LEFT JOIN req_clock AS rc ON mc.client_request_id IS NOT NULL AND mc.client_request_id = rc.client_request_id AND mc.span_id = rc.span_id
  WHERE COALESCE(mc.response_model, mc.request_model) IS NOT NULL AND COALESCE(mc.response_model, mc.request_model) != 'none'
  GROUP BY 1, 2, 3
),
server_hourly AS (
  SELECT
    TIMESTAMP_TRUNC(request_time, HOUR) AS usage_hour, apphub_application_id, model_name,
    COUNT(*) AS server_request_count, COUNTIF(attempt_index > 1) AS server_failover_attempts,
    COUNTIF(http_status_code = 429) AS server_429_count, COUNTIF(tier_source = 'inferred_ambiguous') AS inferred_ambiguous_count,
    SUM(req_total_tokens) AS server_total_tokens,
    COUNTIF(UPPER(COALESCE(serving_tier, 'STANDARD')) != 'PROVISIONED_THROUGHPUT' AND LOWER(COALESCE(request_type_header, '')) != 'shared') AS pt_eligible_involuntary_spillover_count,
    COUNTIF(LOWER(COALESCE(request_type_header, '')) = 'shared') AS intentional_shared_bypass_count
  FROM req_raw GROUP BY 1, 2, 3
),
joined_rec AS (
  SELECT
    COALESCE(o.usage_hour, s.usage_hour) AS usage_hour,
    COALESCE(o.apphub_application_id, s.apphub_application_id) AS apphub_application_id,
    COALESCE(o.model_name, s.model_name) AS model_name,
    COALESCE(o.otel_span_count, 0) AS otel_span_count, COALESCE(s.server_request_count, 0) AS server_request_count,
    COALESCE(o.caller_retry_count, 0) AS caller_retry_count,
    COALESCE(s.server_failover_attempts, o.gateway_failover_attempts, 0) AS gateway_failover_attempts,
    COALESCE(s.inferred_ambiguous_count, 0) AS inferred_ambiguous_count,
    COALESCE(o.otel_429_count, 0) AS otel_429_count, COALESCE(s.server_429_count, 0) AS server_429_count,
    COALESCE(o.otel_total_tokens, 0) AS otel_total_tokens, COALESCE(s.server_total_tokens, 0) AS server_total_tokens,
    (s.server_request_count IS NOT NULL) AS has_server_rows,
    COALESCE(s.pt_eligible_involuntary_spillover_count, o.otel_pt_eligible_spillover_count, 0) AS pt_eligible_involuntary_spillover_count,
    COALESCE(s.intentional_shared_bypass_count, o.otel_shared_bypass_count, 0) AS intentional_shared_bypass_count
  FROM otel_hourly AS o
  FULL OUTER JOIN server_hourly AS s ON o.usage_hour = s.usage_hour AND o.apphub_application_id = s.apphub_application_id AND o.model_name = s.model_name
)
SELECT
  usage_hour, apphub_application_id, model_name, otel_span_count, server_request_count, caller_retry_count,
  gateway_failover_attempts, inferred_ambiguous_count, otel_429_count, server_429_count, otel_total_tokens, server_total_tokens,
  CASE WHEN NOT has_server_rows THEN 0.0 WHEN otel_total_tokens = 0 AND server_total_tokens = 0 THEN 0.0 WHEN server_total_tokens = 0 THEN 100.0
    ELSE 100.0 * SAFE_DIVIDE(CAST(otel_total_tokens - server_total_tokens AS FLOAT64), CAST(server_total_tokens AS FLOAT64)) END AS token_drift_pct,
  pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count,
  CASE WHEN NOT has_server_rows THEN 'RECONCILED' WHEN otel_total_tokens = 0 AND server_total_tokens = 0 THEN 'RECONCILED' WHEN server_total_tokens = 0 THEN 'DRIFT_ALERT'
    WHEN ABS(100.0 * SAFE_DIVIDE(CAST(otel_total_tokens - server_total_tokens AS FLOAT64), CAST(server_total_tokens AS FLOAT64))) <= 2.0 THEN 'RECONCILED'
    ELSE 'DRIFT_ALERT' END AS reconciliation_status
FROM joined_rec
);

CREATE OR REPLACE VIEW `agent_eval.v_regional_bq_query_jobs` AS
SELECT '${SOURCE_REGION}' AS source_region, job_id, apphub_application_id, outcome_id, total_bytes_billed, total_slot_ms, pricing_mode,
  COALESCE(NULLIF(query_cost_usd, 0.0), IF(pricing_mode = 'capacity_slot', (total_slot_ms / 3600000.0) * 0.04, (total_bytes_billed / 1099511627776.0) * 6.25)) AS query_cost_usd, created_at
FROM `${BQ_QUERY_JOBS_RELATION}`
UNION ALL
SELECT '${SOURCE_REGION}' AS source_region, COALESCE(tc.job_id, CONCAT('unlinked:', tc.trace_id, ':', tc.span_id)) AS job_id,
  COALESCE(tc.trace_owner_app_id, 'unregistered_app') AS apphub_application_id, tc.outcome_id,
  COALESCE(tc.bytes_billed, tc.bytes_scanned, 0) AS total_bytes_billed, COALESCE(tc.slot_ms, 0) AS total_slot_ms,
  IF(COALESCE(tc.bytes_billed, tc.bytes_scanned, 0) > 0, 'on_demand_tool_fallback', 'capacity_slot_tool_fallback') AS pricing_mode,
  IF(COALESCE(tc.bytes_billed, tc.bytes_scanned, 0) > 0, (COALESCE(tc.bytes_billed, tc.bytes_scanned, 0) / 1099511627776.0) * 6.25, (COALESCE(tc.slot_ms, 0) / 3600000.0) * 0.04) AS query_cost_usd,
  tc.start_time AS created_at
FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.tool_calls_open`(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), CURRENT_TIMESTAMP()) AS tc
LEFT JOIN `${BQ_QUERY_JOBS_RELATION}` AS j ON tc.job_id IS NOT NULL AND tc.job_id = j.job_id
WHERE j.job_id IS NULL AND (COALESCE(tc.bytes_billed, tc.bytes_scanned, 0) > 0 OR COALESCE(tc.slot_ms, 0) > 0);

CREATE OR REPLACE VIEW `agent_eval.v_regional_inference_request_reconciliation` AS
SELECT
  usage_hour,
  apphub_application_id,
  model_name,
  otel_span_count,
  server_request_count,
  caller_retry_count,
  gateway_failover_attempts,
  inferred_ambiguous_count,
  otel_429_count,
  server_429_count,
  otel_total_tokens,
  server_total_tokens,
  token_drift_pct,
  pt_eligible_involuntary_spillover_count,
  intentional_shared_bypass_count,
  reconciliation_status
FROM `agent_eval.gold_inference_request_reconciliation`(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), CURRENT_TIMESTAMP());

CREATE OR REPLACE VIEW `agent_eval.v_regional_app_effective_risk_tier` AS
SELECT '${SOURCE_REGION}' AS source_region, COALESCE(trace_owner_app_id, 'unregistered_app') AS apphub_application_id, COUNT(*) AS trace_cnt,
  MIN(CASE WHEN unregistered_app OR COALESCE(app_identity_bound, FALSE) IS FALSE THEN 'RL-1' ELSE COALESCE(risk_tier, 'RL-3b') END) AS effective_risk_tier
FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), CURRENT_TIMESTAMP())
GROUP BY 1, 2;
