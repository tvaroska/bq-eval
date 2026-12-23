-- Gold Gateway Request Reconciliation Table Function & Its Look-Back View (`ADR-048`, `ADR-049`, `ADR-079`).
-- Strict open-only boundary: reads ONLY `silver_open`, `silver_ref`, and `agent_eval`.
-- Never touches `silver_restricted`, `silver_internal`, Shape-3 BigLake, or Bronze tables.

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
    attempt_index, http_status_code, throttle_cause, tier_source, serving_tier, requested_serving_tier,
    CASE
      WHEN requested_serving_tier IS NULL OR serving_tier IS NULL THEN CAST(NULL AS STRING)
      WHEN CASE UPPER(serving_tier)
          WHEN 'PROVISIONED_THROUGHPUT' THEN 4
          WHEN 'PRIORITY' THEN 3
          WHEN 'ON_DEMAND_PRIORITY' THEN 3
          WHEN 'STANDARD' THEN 2
          WHEN 'ON_DEMAND' THEN 2
          WHEN 'DEFERRED' THEN 1
          WHEN 'ON_DEMAND_DEFERRED' THEN 1
          WHEN 'OFFPEAK' THEN 1
          WHEN 'ON_DEMAND_OFFPEAK' THEN 1
          WHEN 'FLEX' THEN 1
          WHEN 'ON_DEMAND_FLEX' THEN 1
          ELSE 0
        END
        < CASE UPPER(requested_serving_tier)
          WHEN 'PROVISIONED_THROUGHPUT' THEN 4
          WHEN 'PRIORITY' THEN 3
          WHEN 'ON_DEMAND_PRIORITY' THEN 3
          WHEN 'STANDARD' THEN 2
          WHEN 'ON_DEMAND' THEN 2
          WHEN 'DEFERRED' THEN 1
          WHEN 'ON_DEMAND_DEFERRED' THEN 1
          WHEN 'OFFPEAK' THEN 1
          WHEN 'ON_DEMAND_OFFPEAK' THEN 1
          WHEN 'FLEX' THEN 1
          WHEN 'ON_DEMAND_FLEX' THEN 1
          ELSE 0
        END
        THEN 'DOWNGRADE'
      WHEN CASE UPPER(serving_tier)
          WHEN 'PROVISIONED_THROUGHPUT' THEN 4
          WHEN 'PRIORITY' THEN 3
          WHEN 'ON_DEMAND_PRIORITY' THEN 3
          WHEN 'STANDARD' THEN 2
          WHEN 'ON_DEMAND' THEN 2
          WHEN 'DEFERRED' THEN 1
          WHEN 'ON_DEMAND_DEFERRED' THEN 1
          WHEN 'OFFPEAK' THEN 1
          WHEN 'ON_DEMAND_OFFPEAK' THEN 1
          WHEN 'FLEX' THEN 1
          WHEN 'ON_DEMAND_FLEX' THEN 1
          ELSE 0
        END
        > CASE UPPER(requested_serving_tier)
          WHEN 'PROVISIONED_THROUGHPUT' THEN 4
          WHEN 'PRIORITY' THEN 3
          WHEN 'ON_DEMAND_PRIORITY' THEN 3
          WHEN 'STANDARD' THEN 2
          WHEN 'ON_DEMAND' THEN 2
          WHEN 'DEFERRED' THEN 1
          WHEN 'ON_DEMAND_DEFERRED' THEN 1
          WHEN 'OFFPEAK' THEN 1
          WHEN 'ON_DEMAND_OFFPEAK' THEN 1
          WHEN 'FLEX' THEN 1
          WHEN 'ON_DEMAND_FLEX' THEN 1
          ELSE 0
        END
        THEN 'BACKUP_ESCALATION'
      ELSE 'MATCHED'
    END AS tier_transition,
    JSON_VALUE(labels, '$.request_type_header') AS request_type_header,
    GREATEST(COALESCE(input_tokens, 0), COALESCE(cache_read_tokens, 0) + COALESCE(cache_write_5m_tokens, 0) + COALESCE(cache_write_1h_tokens, 0)) + COALESCE(output_tokens, 0) + COALESCE(reasoning_tokens, 0) AS req_total_tokens
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.requests`(from_time, to_time)
  WHERE COALESCE(response_model, request_model) IS NOT NULL AND COALESCE(response_model, request_model) != 'none'
),
req_clock AS (
  SELECT client_request_id, span_id, MIN(TIMESTAMP_TRUNC(request_time, HOUR)) AS req_hour,
    GREATEST(0, COUNT(*) - 1) AS gw_failover_attempts,
    -- Partner Claude endpoints rewrite both `shared` and unset to `standard`; do not mask `shared`/`dedicated` or span headers.
    MAX(NULLIF(LOWER(request_type_header), 'standard')) AS req_type_header,
    LOGICAL_OR(LOWER(COALESCE(request_type_header, '')) = 'standard') AS has_ambiguous_standard_header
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
    COUNTIF(UPPER(COALESCE(mc.serving_tier, 'STANDARD')) != 'PROVISIONED_THROUGHPUT' AND LOWER(COALESCE(rc.req_type_header, JSON_VALUE(mc.labels, '$.request_type_header'), IF(COALESCE(rc.has_ambiguous_standard_header, FALSE), 'standard', ''))) NOT IN ('shared', 'standard')) AS otel_pt_eligible_spillover_count,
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
    COUNTIF(http_status_code = 429) AS server_429_count,
    COUNTIF(http_status_code = 429 AND throttle_cause = 'rate_limit_exceeded') AS server_rate_limit_429_count,
    COUNTIF(http_status_code = 429 AND throttle_cause = 'capacity_contention') AS server_capacity_contention_429_count,
    COUNTIF(tier_transition = 'DOWNGRADE') AS tier_downgrade_count,
    COUNTIF(tier_transition = 'BACKUP_ESCALATION') AS tier_backup_escalation_count,
    COUNTIF(tier_source = 'inferred_ambiguous' AND NOT (COALESCE(http_status_code, 200) >= 400 AND serving_tier IS NULL)) AS inferred_ambiguous_count,
    SUM(req_total_tokens) AS server_total_tokens,
    COUNTIF(NOT (COALESCE(http_status_code, 200) >= 400 AND serving_tier IS NULL) AND UPPER(COALESCE(serving_tier, 'STANDARD')) != 'PROVISIONED_THROUGHPUT' AND LOWER(COALESCE(request_type_header, '')) NOT IN ('shared', 'standard')) AS pt_eligible_involuntary_spillover_count,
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
    COALESCE(s.server_rate_limit_429_count, 0) AS server_rate_limit_429_count,
    COALESCE(s.server_capacity_contention_429_count, 0) AS server_capacity_contention_429_count,
    COALESCE(s.tier_downgrade_count, 0) AS tier_downgrade_count,
    COALESCE(s.tier_backup_escalation_count, 0) AS tier_backup_escalation_count,
    COALESCE(o.otel_total_tokens, 0) AS otel_total_tokens, COALESCE(s.server_total_tokens, 0) AS server_total_tokens,
    (s.server_request_count IS NOT NULL) AS has_server_rows,
    COALESCE(s.pt_eligible_involuntary_spillover_count, o.otel_pt_eligible_spillover_count, 0) AS pt_eligible_involuntary_spillover_count,
    COALESCE(s.intentional_shared_bypass_count, o.otel_shared_bypass_count, 0) AS intentional_shared_bypass_count
  FROM otel_hourly AS o
  FULL OUTER JOIN server_hourly AS s ON o.usage_hour = s.usage_hour AND o.apphub_application_id = s.apphub_application_id AND o.model_name = s.model_name
)
SELECT
  usage_hour, apphub_application_id, model_name, otel_span_count, server_request_count, caller_retry_count,
  gateway_failover_attempts, inferred_ambiguous_count, otel_429_count, server_429_count,
  server_rate_limit_429_count, server_capacity_contention_429_count, tier_downgrade_count, tier_backup_escalation_count,
  otel_total_tokens, server_total_tokens,
  CASE WHEN NOT has_server_rows THEN 0.0 WHEN otel_total_tokens = 0 AND server_total_tokens = 0 THEN 0.0 WHEN server_total_tokens = 0 THEN 100.0
    ELSE 100.0 * SAFE_DIVIDE(CAST(otel_total_tokens - server_total_tokens AS FLOAT64), CAST(server_total_tokens AS FLOAT64)) END AS token_drift_pct,
  pt_eligible_involuntary_spillover_count, intentional_shared_bypass_count,
  CASE WHEN NOT has_server_rows THEN 'RECONCILED' WHEN otel_total_tokens = 0 AND server_total_tokens = 0 THEN 'RECONCILED' WHEN server_total_tokens = 0 THEN 'DRIFT_ALERT'
    WHEN ABS(100.0 * SAFE_DIVIDE(CAST(otel_total_tokens - server_total_tokens AS FLOAT64), CAST(server_total_tokens AS FLOAT64))) <= 2.0 THEN 'RECONCILED'
    ELSE 'DRIFT_ALERT' END AS reconciliation_status
FROM joined_rec
);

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
  server_rate_limit_429_count,
  server_capacity_contention_429_count,
  tier_downgrade_count,
  tier_backup_escalation_count,
  otel_total_tokens,
  server_total_tokens,
  token_drift_pct,
  pt_eligible_involuntary_spillover_count,
  intentional_shared_bypass_count,
  reconciliation_status
FROM `agent_eval.gold_inference_request_reconciliation`(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), CURRENT_TIMESTAMP());
