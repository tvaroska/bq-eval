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
      r.weighted_burndown_units AS ra_weighted_burndown_units,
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
      mc.start_time, mc.end_time, mc.latency_ms,
      IF(mc.time_to_first_chunk IS NOT NULL, CAST(mc.time_to_first_chunk AS FLOAT64) * 1000.0, CAST(NULL AS FLOAT64)) AS ttft_ms,
      mc.agent_id, mc.agent_name, mc.skill_name, mc.skill_version, mc.skill_sha256,
      COALESCE(ra.response_model, ra.request_model, mc.response_model, mc.request_model, 'none') AS model_name,
      IF(
        STARTS_WITH(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(ra.response_model, ra.request_model, mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), 'text-embedding-'),
        REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(ra.response_model, ra.request_model, mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), r'-(?:ga|rc|qcd|preview)$', ''),
        REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(COALESCE(ra.response_model, ra.request_model, mc.response_model, mc.request_model, 'none')), r'@.*$', ''), r'^.*/', ''), r'-(?:\d{3}|ga|rc|qcd|preview)$', '')
      ) AS norm_model_name,
      mc.provider AS span_provider, mc.runtime_lane, mc.state_mode,
      CASE UPPER(TRIM(COALESCE(ra.serving_tier, mc.serving_tier, 'STANDARD')))
        WHEN 'PROVISIONED_THROUGHPUT' THEN 'PROVISIONED_THROUGHPUT'
        WHEN 'ON_DEMAND_PRIORITY' THEN 'PRIORITY'
        WHEN 'PRIORITY' THEN 'PRIORITY'
        WHEN 'ON_DEMAND' THEN 'STANDARD'
        WHEN 'STANDARD' THEN 'STANDARD'
        WHEN 'ON_DEMAND_DEFERRED' THEN 'DEFERRED'
        WHEN 'DEFERRED' THEN 'DEFERRED'
        WHEN 'ON_DEMAND_OFFPEAK' THEN 'OFFPEAK'
        WHEN 'OFFPEAK' THEN 'OFFPEAK'
        WHEN 'ON_DEMAND_FLEX' THEN 'FLEX'
        WHEN 'FLEX' THEN 'FLEX'
        ELSE UPPER(TRIM(COALESCE(ra.serving_tier, mc.serving_tier, 'STANDARD')))
      END AS att_serving_tier,
      COALESCE(ra.tier_source, 'span') AS att_tier_source,
      ra.pool_id AS att_pool_id, ra.runtime_pool_id AS att_runtime_pool_id, ra.request_type_header AS att_type_header,
      ra.ra_weighted_burndown_units,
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
      ROW_NUMBER() OVER (
        PARTITION BY mc.trace_id, mc.span_id
        ORDER BY COALESCE(ra.attempt_index, 1) ASC, COALESCE(ra.request_time, mc.start_time) ASC, COALESCE(ra.client_request_id, '') ASC, COALESCE(ra.response_model, '') ASC
      ) AS att_seq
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
      ROW_NUMBER() OVER (
        PARTITION BY jc.trace_id, jc.span_id, jc.att_seq
        ORDER BY m.effective_start DESC, m.effective_end ASC, m.input_usd_per_1m ASC
      ) AS cat_rn
    FROM call_attempts AS jc
    LEFT JOIN `agent_eval.model_pricing_catalog` AS m
      ON jc.norm_model_name = m.model_name AND jc.start_time >= m.effective_start AND jc.start_time < m.effective_end
  ),
  priced_attempts AS (
    SELECT
      c.*,
      COALESCE(c.m_prov, d.provider, c.span_provider, 'google') AS provider,
      COALESCE(c.m_lt, d.lifecycle_track, 'unknown') AS lifecycle_track,
      COALESCE(c.m_mct, d.min_cache_tokens, 0) AS min_cache_tokens,
      IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens) AS eff_cliff_threshold,
      (c.m_mn IS NOT NULL OR d.model_name IS NOT NULL) AS has_sku_match,
      ((c.has_req_row AND NOT c.has_usage AND COALESCE(c.ra_http_status_code, 200) >= 400) OR COALESCE(c.m_mct, d.min_cache_tokens, 0) <= 0 OR c.prompt_context_tokens >= COALESCE(c.m_mct, d.min_cache_tokens, 0)) AS att_meets_floor,
      (IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens) IS NOT NULL AND c.prompt_context_tokens > IF(c.m_mn IS NOT NULL, c.m_lct, d.long_context_threshold_tokens)) AS att_is_cliff,
      -- Prefer server-attested `ptCharged*` burndown when logged (`ADR-079`), else fall back to provider weights (`specs/capacity.md`).
      COALESCE(
        c.ra_weighted_burndown_units,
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
        END
      ) AS att_burndown,
      CASE
        WHEN NOT (c.m_mn IS NOT NULL OR d.model_name IS NOT NULL) THEN CAST(NULL AS FLOAT64)
        WHEN c.has_req_row AND NOT c.has_usage AND COALESCE(c.ra_http_status_code, 200) >= 400 THEN 0.0
        WHEN NOT c.has_usage THEN CAST(NULL AS FLOAT64)
        WHEN c.prompt_context_tokens = 0 AND c.output_tokens = 0 AND c.thinking_tokens = 0 THEN 0.0
        ELSE
          -- Priority PayGo spillover defaults to 1.8x; Deferred/Off-Peak/legacy Flex default to 0.5x (`ADR-079`).
          (CASE UPPER(COALESCE(c.att_serving_tier, 'STANDARD'))
            WHEN 'PRIORITY' THEN COALESCE(c.m_pm, d.priority_paygo_multiplier, 1.8)
            WHEN 'ON_DEMAND_PRIORITY' THEN COALESCE(c.m_pm, d.priority_paygo_multiplier, 1.8)
            WHEN 'DEFERRED' THEN COALESCE(c.m_fm, d.flex_paygo_multiplier, 0.5)
            WHEN 'ON_DEMAND_DEFERRED' THEN COALESCE(c.m_fm, d.flex_paygo_multiplier, 0.5)
            WHEN 'OFFPEAK' THEN COALESCE(c.m_fm, d.flex_paygo_multiplier, 0.5)
            WHEN 'ON_DEMAND_OFFPEAK' THEN COALESCE(c.m_fm, d.flex_paygo_multiplier, 0.5)
            WHEN 'FLEX' THEN COALESCE(c.m_fm, d.flex_paygo_multiplier, 0.5)
            WHEN 'ON_DEMAND_FLEX' THEN COALESCE(c.m_fm, d.flex_paygo_multiplier, 0.5)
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
    ANY_VALUE(r.ttft_ms) AS ttft_ms,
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
    SUM(IF(COALESCE(UPPER(r.att_serving_tier), 'STANDARD') = 'PROVISIONED_THROUGHPUT', r.att_burndown, 0.0)) AS pt_weighted_burndown_tokens,
    SUM(IF(COALESCE(UPPER(r.att_serving_tier), 'STANDARD') != 'PROVISIONED_THROUGHPUT', r.att_burndown, 0.0)) AS paygo_weighted_burndown_tokens,
    IF(
      COUNTIF(COALESCE(UPPER(r.att_serving_tier), 'STANDARD') != 'PROVISIONED_THROUGHPUT' AND r.att_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(IF(COALESCE(UPPER(r.att_serving_tier), 'STANDARD') != 'PROVISIONED_THROUGHPUT', COALESCE(r.att_cost_usd, 0.0), 0.0))
    ) AS paygo_span_cost_usd,
    ANY_VALUE(r.labels) AS labels
  FROM ranked_attempts AS r
  GROUP BY r.trace_id, r.span_id
);

CREATE OR REPLACE VIEW `agent_eval.v_regional_bq_query_jobs` AS
SELECT '${SOURCE_REGION}' AS source_region, job_id, apphub_application_id, outcome_id, total_bytes_billed, total_slot_ms, pricing_mode,
  COALESCE(NULLIF(query_cost_usd, 0.0), IF(pricing_mode = 'capacity_slot', (total_slot_ms / 3600000.0) * 0.04, (total_bytes_billed / 1099511627776.0) * 6.25)) AS query_cost_usd, created_at
FROM `${BQ_QUERY_JOBS_RELATION}`
WHERE created_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  AND created_at <= CURRENT_TIMESTAMP()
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
