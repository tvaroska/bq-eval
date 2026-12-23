-- Hub Region-Keyed FinOps Monitoring, Reconciliation, Session, SLO Burn & Hygiene Views (`ADR-001`, `ADR-048`, `ADR-056`, `ADR-057`, `H-3`).
-- 3-Pool FOCUS 1.2 chargeback lives in `sql/gold/hub/finops_cost.sql`.
-- Deployed in `gold-hub` and colocated `gold` modes; every view carries `source_region` so multi-region rows never pool.
-- Outward capacity (live & staged), governance, and lifecycle contract views live in `sql/gold/outward/hub_capacity_and_governance.sql`.

CREATE OR REPLACE VIEW `agent_eval.v_inference_request_reconciliation` AS
SELECT
  ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
  usage_hour,
  apphub_application_id,
  model_name,
  SUM(otel_span_count) AS otel_span_count,
  SUM(server_request_count) AS server_request_count,
  SUM(caller_retry_count) AS caller_retry_count,
  SUM(gateway_failover_attempts) AS gateway_failover_attempts,
  SUM(inferred_ambiguous_count) AS inferred_ambiguous_count,
  SUM(otel_429_count) AS otel_429_count,
  SUM(server_429_count) AS server_429_count,
  SUM(COALESCE(server_rate_limit_429_count, 0)) AS server_rate_limit_429_count,
  SUM(COALESCE(server_capacity_contention_429_count, 0)) AS server_capacity_contention_429_count,
  SUM(COALESCE(tier_downgrade_count, 0)) AS tier_downgrade_count,
  SUM(COALESCE(tier_backup_escalation_count, 0)) AS tier_backup_escalation_count,
  SUM(otel_total_tokens) AS otel_total_tokens,
  SUM(server_total_tokens) AS server_total_tokens,
  CASE
    WHEN SUM(server_request_count) = 0 THEN 0.0
    WHEN SUM(otel_total_tokens) = 0 AND SUM(server_total_tokens) = 0 THEN 0.0
    WHEN SUM(server_total_tokens) = 0 THEN 100.0
    ELSE 100.0 * SAFE_DIVIDE(
      CAST(SUM(otel_total_tokens) - SUM(server_total_tokens) AS FLOAT64),
      CAST(SUM(server_total_tokens) AS FLOAT64)
    )
  END AS token_drift_pct,
  SUM(pt_eligible_involuntary_spillover_count) AS pt_eligible_involuntary_spillover_count,
  SUM(intentional_shared_bypass_count) AS intentional_shared_bypass_count,
  CASE
    WHEN SUM(server_request_count) = 0 THEN 'RECONCILED'
    WHEN SUM(otel_total_tokens) = 0 AND SUM(server_total_tokens) = 0 THEN 'RECONCILED'
    WHEN SUM(server_total_tokens) = 0 THEN 'DRIFT_ALERT'
    WHEN ABS(
      100.0 * SAFE_DIVIDE(
        CAST(SUM(otel_total_tokens) - SUM(server_total_tokens) AS FLOAT64),
        CAST(SUM(server_total_tokens) AS FLOAT64)
      )
    ) <= 2.0 THEN 'RECONCILED'
    ELSE 'DRIFT_ALERT'
  END AS reconciliation_status
FROM `${REQUEST_RECONCILIATION_RELATION}`
GROUP BY 1, 2, 3, 4;

CREATE OR REPLACE VIEW `agent_eval.v_interaction_session_lineage` AS
WITH session_traces AS (
  SELECT
    source_region,
    apphub_application_id,
    session_id,
    trace_id,
    MIN(turn_index) AS explicit_turn_index,
    MIN(start_time) AS trace_start_time,
    MAX(end_time) AS trace_end_time,
    SUM(input_tokens) AS trace_input_tokens,
    SUM(cached_input_tokens) AS trace_cached_tokens,
    SUM(output_tokens + thinking_tokens) AS trace_output_tokens,
    IF(COUNTIF(span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(span_cost_usd)) AS trace_cost_usd,
    LOGICAL_OR(COALESCE(thought_signature_present, FALSE)) AS thought_signature_present,
    MAX(tool_definitions_sha256) AS tool_definitions_sha256,
    LOGICAL_AND(span_call_ok AND status_code != 'ERROR') AS turn_ok
  FROM `agent_eval.v_trace_waterfall`
  WHERE session_id IS NOT NULL AND session_id != ''
  GROUP BY source_region, apphub_application_id, session_id, trace_id
),
ranked_turns AS (
  SELECT
    source_region,
    apphub_application_id,
    session_id,
    trace_id,
    COALESCE(
      explicit_turn_index,
      ROW_NUMBER() OVER (PARTITION BY source_region, apphub_application_id, session_id ORDER BY trace_start_time, trace_id) - 1
    ) AS resolved_turn_index,
    trace_start_time,
    trace_end_time,
    trace_input_tokens,
    trace_cached_tokens,
    trace_output_tokens,
    trace_cost_usd,
    thought_signature_present,
    tool_definitions_sha256,
    turn_ok
  FROM session_traces
)
SELECT
  source_region,
  apphub_application_id,
  session_id,
  COUNT(DISTINCT resolved_turn_index) AS turn_count,
  MAX(resolved_turn_index) AS max_turn_index,
  COUNT(DISTINCT trace_id) AS trace_count,
  MIN(trace_start_time) AS session_start_time,
  MAX(trace_end_time) AS session_end_time,
  TIMESTAMP_DIFF(MAX(trace_end_time), MIN(trace_start_time), MILLISECOND) AS session_duration_ms,
  SUM(trace_input_tokens) AS cumulative_input_tokens,
  SUM(trace_output_tokens) AS cumulative_output_tokens,
  IF(COUNTIF(trace_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(trace_cost_usd)) AS cumulative_cost_usd,
  SAFE_DIVIDE(SUM(trace_cached_tokens), NULLIF(SUM(trace_input_tokens), 0)) AS session_cache_hit_ratio,
  LOGICAL_AND(thought_signature_present) AS all_turns_thought_signature_present,
  COUNTIF(NOT thought_signature_present) AS missing_thought_signature_turns,
  COUNT(DISTINCT tool_definitions_sha256) > 1 AS tool_definitions_churn_detected,
  LOGICAL_AND(turn_ok) AS session_rule0_pass,
  MIN(IF(NOT turn_ok, resolved_turn_index, NULL)) AS first_failure_turn_index
FROM ranked_turns
GROUP BY source_region, apphub_application_id, session_id;

CREATE OR REPLACE VIEW `agent_eval.v_nudge_feedback_summary` AS
SELECT
  ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
  COALESCE(trace_owner_app_id, 'unregistered_app') AS apphub_application_id,
  nudge_id,
  COUNT(*) AS feedback_events,
  COUNTIF(event_type = 'feedback.thumbs_up') AS thumbs_up_count,
  COUNTIF(event_type = 'feedback.thumbs_down') AS thumbs_down_count,
  COUNTIF(event_type = 'outcome.converted') AS converted_count,
  SAFE_DIVIDE(
    COUNTIF(event_type = 'feedback.thumbs_up'),
    NULLIF(COUNTIF(event_type IN ('feedback.thumbs_up', 'feedback.thumbs_down')), 0)
  ) AS positive_feedback_rate,
  ARRAY_AGG(feedback_reason IGNORE NULLS ORDER BY event_time DESC, event_id DESC LIMIT 1)[SAFE_OFFSET(0)] AS latest_feedback_reason
FROM ${NUDGE_EVENTS_SOURCE}
WHERE nudge_id IS NOT NULL
GROUP BY 1, 2, 3;

CREATE OR REPLACE VIEW `agent_eval.v_live_slo_and_429_breaches` AS
WITH wt_rows AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    apphub_application_id,
    sla_latency_ms,
    cost_center,
    updated_at,
    effective_from,
    effective_to
  FROM `${WORKLOAD_THRESHOLDS_RELATION}`
),
bucketed AS (
  SELECT
    -- 300 s buckets match BigQuery's >= 5m detective monitoring floor; sub-minute shedding stays in the gateway (`ADR-032`).
    TIMESTAMP_SECONDS(300 * DIV(UNIX_SECONDS(w.start_time), 300)) AS window_5m_start,
    w.source_region,
    w.apphub_application_id,
    COUNT(*) AS span_count,
    COUNTIF(w.http_status_code = 429) AS http_429_count,
    COUNTIF(NOT w.span_call_ok OR w.status_code = 'ERROR') AS rule0_fail_count,
    COUNTIF(w.http_status_code = 429 OR NOT w.span_call_ok OR w.status_code = 'ERROR') AS bad_span_count,
    APPROX_QUANTILES(w.latency_ms, 100)[OFFSET(95)] AS p95_latency_ms
  FROM `agent_eval.v_trace_waterfall` AS w
  WHERE w.model_name IS NOT NULL
    AND w.model_name != 'none'
    AND COALESCE(w.span_kind, 'chat') NOT IN ('execute_tool', 'retrieval')
  GROUP BY window_5m_start, w.source_region, w.apphub_application_id
),
-- Multi-window error-budget burn (5m short window vs 20m long window; lookbackRatio = 4 <= 4).
burn_20m AS (
  SELECT
    b.source_region,
    b.window_5m_start,
    b.apphub_application_id,
    SUM(b2.span_count) AS span_count_20m,
    SUM(b2.bad_span_count) AS bad_span_count_20m
  FROM bucketed AS b
  INNER JOIN bucketed AS b2
    ON b.source_region = b2.source_region
    AND b.apphub_application_id = b2.apphub_application_id
    AND b2.window_5m_start >= TIMESTAMP_SUB(b.window_5m_start, INTERVAL 15 MINUTE)
    AND b2.window_5m_start <= b.window_5m_start
  GROUP BY 1, 2, 3
),
burst_5m AS (
  SELECT
    TIMESTAMP_SECONDS(300 * DIV(UNIX_SECONDS(minute_utc), 300)) AS window_5m_start,
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    COALESCE(trace_owner_app_id, 'unregistered_app') AS apphub_application_id,
    MAX(peak_burst_ratio) AS peak_burst_ratio,
    SUM(COALESCE(rate_limit_429_count, 0)) AS rate_limit_429_count,
    SUM(COALESCE(capacity_contention_429_count, 0)) AS capacity_contention_429_count,
    SUM(gateway_failover_count) AS gateway_failover_count,
    SUM(caller_retry_count) AS burst_caller_retry_count
  FROM `${BURST_METRICS_RELATION}`
  GROUP BY 1, 2, 3
),
joined AS (
  SELECT
    b.source_region,
    b.window_5m_start,
    b.apphub_application_id,
    b.span_count,
    b.http_429_count,
    b.rule0_fail_count,
    b.bad_span_count,
    b.p95_latency_ms,
    COALESCE(wt.sla_latency_ms, 5000.0) AS sla_latency_ms,
    COALESCE(bm.rate_limit_429_count, 0) AS rate_limit_429_count,
    COALESCE(bm.capacity_contention_429_count, 0) AS capacity_contention_429_count,
    COALESCE(bm.peak_burst_ratio, 0.0) AS peak_burst_ratio,
    COALESCE(bm.gateway_failover_count, 0) AS gateway_failover_count,
    COALESCE(bm.burst_caller_retry_count, 0) AS burst_caller_retry_count,
    COALESCE(SAFE_DIVIDE(CAST(b.bad_span_count AS FLOAT64), NULLIF(CAST(b.span_count AS FLOAT64), 0.0)) / 0.01, 0.0) AS burn_rate_5m,
    COALESCE(SAFE_DIVIDE(CAST(b20.bad_span_count_20m AS FLOAT64), NULLIF(CAST(b20.span_count_20m AS FLOAT64), 0.0)) / 0.01, 0.0) AS burn_rate_20m
  FROM bucketed AS b
  LEFT JOIN burn_20m AS b20
    ON b.source_region = b20.source_region
    AND b.window_5m_start = b20.window_5m_start
    AND b.apphub_application_id = b20.apphub_application_id
  LEFT JOIN wt_rows AS wt
    ON b.source_region = wt.source_region
    AND b.apphub_application_id = wt.apphub_application_id
    AND (wt.effective_from IS NULL OR wt.effective_from <= b.window_5m_start)
    AND (wt.effective_to IS NULL OR b.window_5m_start < wt.effective_to)
  LEFT JOIN burst_5m AS bm
    ON b.window_5m_start = bm.window_5m_start
    AND b.source_region = bm.source_region
    AND b.apphub_application_id = bm.apphub_application_id
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY b.source_region, b.window_5m_start, b.apphub_application_id
    ORDER BY
      IF(wt.apphub_application_id IS NOT NULL, 0, 1) ASC,
      COALESCE(wt.effective_from, TIMESTAMP '1970-01-01 00:00:00 UTC') DESC,
      wt.updated_at DESC,
      wt.sla_latency_ms DESC,
      COALESCE(wt.cost_center, '') DESC
  ) = 1
)
SELECT
  source_region,
  window_5m_start,
  apphub_application_id,
  span_count,
  http_429_count,
  rate_limit_429_count,
  capacity_contention_429_count,
  100.0 * SAFE_DIVIDE(http_429_count, NULLIF(span_count, 0)) AS http_429_rate_pct,
  100.0 * SAFE_DIVIDE(rule0_fail_count, NULLIF(span_count, 0)) AS rule0_fail_rate_pct,
  p95_latency_ms,
  sla_latency_ms,
  peak_burst_ratio,
  gateway_failover_count,
  burst_caller_retry_count,
  4.0 AS burn_lookback_ratio,
  burn_rate_5m,
  burn_rate_20m,
  (burn_rate_5m >= 14.4 AND burn_rate_20m >= 6.0) AS predictive_burn_alert,
  CASE
    WHEN burn_rate_5m >= 14.4 AND burn_rate_20m >= 14.4 THEN 'PAGE_FAST_BURN'
    WHEN burn_rate_5m >= 6.0 AND burn_rate_20m >= 6.0 THEN 'TICKET_SLOW_BURN'
    ELSE 'OK'
  END AS burn_severity,
  (
    p95_latency_ms > sla_latency_ms
    OR 100.0 * SAFE_DIVIDE(http_429_count, NULLIF(span_count, 0)) >= 1.0
    OR 100.0 * SAFE_DIVIDE(rule0_fail_count, NULLIF(span_count, 0)) >= 5.0
  ) AS is_breach,
  CASE
    WHEN 100.0 * SAFE_DIVIDE(http_429_count, NULLIF(span_count, 0)) >= 1.0 THEN 'HTTP_429_STORM'
    WHEN p95_latency_ms > sla_latency_ms THEN 'SLA_LATENCY'
    WHEN 100.0 * SAFE_DIVIDE(rule0_fail_count, NULLIF(span_count, 0)) >= 5.0 THEN 'RULE0_SPIKE'
    ELSE 'OK'
  END AS breach_reason
FROM joined;

-- Hub monitoring hygiene: dark agents (unregistered apps), missing-identity traces, and remote_fragment_pending (>= 300 s lag).
CREATE OR REPLACE VIEW `agent_eval.v_hub_monitoring_hygiene` AS
WITH active_apps AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    app_id
  FROM `${APP_REGISTRY_RELATION}`
  WHERE effective_to IS NULL
  GROUP BY 1, 2
),
trace_rollup AS (
  SELECT
    w.source_region,
    w.apphub_application_id,
    w.trace_id,
    (w.apphub_application_id = 'unregistered_app' OR MAX(IF(ar.app_id IS NOT NULL, 1, 0)) = 0) AS is_dark_agent,
    (
      w.apphub_application_id = 'unregistered_app'
      OR COUNTIF(w.outcome_id IS NOT NULL AND w.outcome_id != '') = 0
      OR COUNTIF(w.service_name IS NOT NULL AND w.service_name != '') = 0
    ) AS missing_identity,
    LOGICAL_OR(COALESCE(w.ingestion_lag_ms, 0) >= 300000 OR w.end_time IS NULL) AS remote_fragment_pending,
    MAX(COALESCE(w.ingestion_lag_ms, 0)) AS max_ingestion_lag_ms
  FROM `agent_eval.v_trace_waterfall` AS w
  LEFT JOIN active_apps AS ar
    ON w.source_region = ar.source_region
    AND w.apphub_application_id = ar.app_id
  GROUP BY 1, 2, 3
)
SELECT
  source_region,
  apphub_application_id,
  COUNT(*) AS total_traces,
  COUNTIF(is_dark_agent) AS dark_agent_traces,
  COUNTIF(missing_identity) AS missing_identity_traces,
  COUNTIF(remote_fragment_pending) AS remote_fragment_pending_traces,
  LOGICAL_OR(is_dark_agent) AS is_dark_agent,
  LOGICAL_OR(remote_fragment_pending) AS remote_fragment_pending,
  MAX(max_ingestion_lag_ms) AS max_ingestion_lag_ms
FROM trace_rollup
GROUP BY 1, 2;
