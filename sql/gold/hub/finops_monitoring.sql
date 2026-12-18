-- Hub Region-Keyed FinOps Monitoring, Reconciliation, 3-Pool FOCUS 1.2, Session & SLO Views (`ADR-001`, `ADR-048`, `ADR-056`, `ADR-057`).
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

CREATE OR REPLACE VIEW `agent_eval.v_focus_three_pool_hourly_chargeback` AS
WITH lane_raw AS (
  SELECT
    TIMESTAMP_TRUNC(w.start_time, HOUR) AS usage_hour,
    w.source_region,
    w.apphub_application_id,
    CASE
      WHEN w.finops_traffic_type IN ('production_inference', 'conflict_escalation') THEN 'prod'
      WHEN w.finops_traffic_type IN ('agent_gym_eval', 'autorater_judge', 'shadow_eval') THEN 'eval'
      WHEN w.finops_traffic_type = 'optimize' THEN 'optimize'
      ELSE 'prod'
    END AS traffic_lane,
    SUM(IF(UPPER(w.serving_traffic_type) = 'PROVISIONED_THROUGHPUT', w.weighted_burndown_tokens, 0.0)) AS raw_pt_burndown_tokens,
    SUM(IF(UPPER(w.serving_traffic_type) != 'PROVISIONED_THROUGHPUT', w.weighted_burndown_tokens, 0.0)) AS raw_paygo_burndown_tokens,
    COUNTIF(UPPER(w.serving_traffic_type) != 'PROVISIONED_THROUGHPUT' AND w.span_cost_usd IS NULL) AS unpriced_paygo_spans,
    SUM(IF(UPPER(w.serving_traffic_type) != 'PROVISIONED_THROUGHPUT', COALESCE(w.span_cost_usd, 0.0), 0.0)) AS raw_paygo_spillover_usd,
    SUM(w.weighted_burndown_tokens) AS raw_total_weighted_burndown_tokens,
    COUNTIF(w.span_cost_usd IS NULL) AS unpriced_spans,
    SUM(COALESCE(w.span_cost_usd, 0.0)) AS raw_list_equivalent_cost_usd
  FROM `agent_eval.v_trace_waterfall` AS w
  WHERE w.model_name IS NOT NULL AND w.model_name != 'none'
  GROUP BY 1, 2, 3, 4
),
region_bounds AS (
  SELECT
    source_region,
    MIN(usage_hour) AS min_hour,
    MAX(usage_hour) AS max_hour
  FROM lane_raw
  GROUP BY 1
),
active_hours AS (
  SELECT
    b.source_region,
    usage_hour
  FROM region_bounds AS b
  CROSS JOIN UNNEST(GENERATE_TIMESTAMP_ARRAY(b.min_hour, b.max_hour, INTERVAL 1 HOUR)) AS usage_hour
),
reg_rows AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    app_id,
    apphub_application_id,
    service_name,
    environment,
    effective_from,
    effective_to
  FROM `${APP_REGISTRY_RELATION}`
),
-- Join SCD-2 app_registry, capacity_allocations, and capacity_pools as of usage_hour so re-runs keep historical pool shares (`specs/capacity.md`).
active_apps AS (
  SELECT h.source_region, h.usage_hour, r.app_id
  FROM active_hours AS h
  INNER JOIN reg_rows AS r
    ON h.source_region = r.source_region
    AND r.effective_from <= h.usage_hour
    AND (r.effective_to IS NULL OR h.usage_hour < r.effective_to)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY h.source_region, h.usage_hour, r.app_id
    ORDER BY r.effective_from DESC, COALESCE(r.apphub_application_id, '') DESC, COALESCE(r.service_name, '') DESC, COALESCE(r.environment, '') DESC
  ) = 1
),
active_wt AS (
  SELECT ${HANDOFF_SOURCE_REGION_EXPR} AS source_region, apphub_application_id, cost_center, funded_gsus
  FROM `${WORKLOAD_THRESHOLDS_RELATION}`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ${HANDOFF_SOURCE_REGION_EXPR}, apphub_application_id
    ORDER BY updated_at DESC, COALESCE(cost_center, '') DESC, COALESCE(funded_gsus, -1.0) DESC, sla_latency_ms DESC
  ) = 1
),
alloc_rows AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    app_id,
    cost_center,
    runtime_pool_id,
    funded_units,
    effective_from,
    effective_to
  FROM `${CAPACITY_ALLOCATIONS_RELATION}`
  WHERE app_id IS NOT NULL
),
active_alloc AS (
  SELECT
    h.source_region,
    h.usage_hour,
    ca.app_id,
    MAX(ca.cost_center) AS cost_center,
    ca.runtime_pool_id,
    COALESCE(ca.runtime_pool_id, '__unpooled__') AS pool_key,
    SUM(ca.funded_units) AS funded_gsus
  FROM active_hours AS h
  INNER JOIN alloc_rows AS ca
    ON h.source_region = ca.source_region
    AND ca.effective_from <= h.usage_hour
    AND (ca.effective_to IS NULL OR h.usage_hour < ca.effective_to)
  GROUP BY 1, 2, 3, 5, 6
),
app_funding AS (
  SELECT
    a.source_region,
    a.usage_hour,
    a.app_id AS apphub_application_id,
    COALESCE(ca.cost_center, wt.cost_center, 'UNASSIGNED') AS cost_center,
    ca.runtime_pool_id,
    COALESCE(ca.pool_key, '__unpooled__') AS pool_key,
    COALESCE(ca.funded_gsus, wt.funded_gsus, 0.0) AS funded_gsus,
    COALESCE(
      SAFE_DIVIDE(
        COALESCE(ca.funded_gsus, wt.funded_gsus, 0.0),
        NULLIF(SUM(COALESCE(ca.funded_gsus, wt.funded_gsus, 0.0)) OVER (PARTITION BY a.source_region, a.usage_hour, a.app_id), 0.0)
      ),
      SAFE_DIVIDE(1.0, CAST(COUNT(*) OVER (PARTITION BY a.source_region, a.usage_hour, a.app_id) AS FLOAT64))
    ) AS app_pool_share
  FROM active_apps AS a
  LEFT JOIN active_alloc AS ca ON a.source_region = ca.source_region AND a.usage_hour = ca.usage_hour AND a.app_id = ca.app_id
  LEFT JOIN active_wt AS wt ON a.source_region = wt.source_region AND a.app_id = wt.apphub_application_id
),
pool_rows AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    runtime_pool_id,
    renewal_type,
    committed_units,
    unit_rate,
    reserved_capacity_tpm,
    effective_from,
    effective_to
  FROM `${CAPACITY_POOLS_RELATION}`
),
pool_orders AS (
  SELECT
    h.source_region,
    h.usage_hour,
    cp.runtime_pool_id,
    COALESCE(SUM(cp.committed_units), 0.0) AS pool_committed_units,
    COALESCE(SUM(cp.committed_units * COALESCE(cp.unit_rate, 0.0)), 0.0) AS pool_hourly_fixed_cost_usd,
    IF(
      COUNTIF(cp.reserved_capacity_tpm IS NULL) = 0 AND SUM(cp.reserved_capacity_tpm) > 0.0,
      SUM(cp.reserved_capacity_tpm) * 60.0,
      CAST(NULL AS FLOAT64)
    ) AS pool_reserved_capacity_tokens,
    SAFE_DIVIDE(
      SUM(IF(cp.renewal_type = 'FIXED_TERM', cp.committed_units, 0.0)),
      NULLIF(SUM(cp.committed_units), 0.0)
    ) AS fixed_term_order_share,
    SAFE_DIVIDE(
      SUM(IF(cp.renewal_type = 'AUTO_RENEW', cp.committed_units, 0.0)),
      NULLIF(SUM(cp.committed_units), 0.0)
    ) AS auto_renew_order_share
  FROM active_hours AS h
  INNER JOIN pool_rows AS cp
    ON h.source_region = cp.source_region
    AND cp.effective_from <= h.usage_hour
    AND (cp.effective_to IS NULL OR h.usage_hour < cp.effective_to)
  GROUP BY 1, 2, 3
),
pool_funding AS (
  SELECT
    source_region,
    usage_hour,
    pool_key,
    COALESCE(SUM(funded_gsus), 0.0) AS pool_total_funded_gsus
  FROM app_funding
  GROUP BY 1, 2, 3
),
lane_hourly AS (
  SELECT
    lr.usage_hour,
    lr.source_region,
    lr.apphub_application_id,
    COALESCE(af.cost_center, 'UNASSIGNED') AS cost_center,
    af.runtime_pool_id,
    COALESCE(af.pool_key, '__unpooled__') AS pool_key,
    COALESCE(af.funded_gsus, 0.0) AS funded_gsus,
    lr.traffic_lane,
    lr.raw_pt_burndown_tokens * COALESCE(af.app_pool_share, 1.0) AS pt_burndown_tokens,
    lr.raw_paygo_burndown_tokens * COALESCE(af.app_pool_share, 1.0) AS paygo_burndown_tokens,
    IF(lr.unpriced_paygo_spans > 0, CAST(NULL AS FLOAT64), lr.raw_paygo_spillover_usd * COALESCE(af.app_pool_share, 1.0)) AS paygo_spillover_usd,
    lr.raw_total_weighted_burndown_tokens * COALESCE(af.app_pool_share, 1.0) AS total_weighted_burndown_tokens,
    IF(lr.unpriced_spans > 0, CAST(NULL AS FLOAT64), lr.raw_list_equivalent_cost_usd * COALESCE(af.app_pool_share, 1.0)) AS list_equivalent_cost_usd
  FROM lane_raw AS lr
  LEFT JOIN app_funding AS af
    ON lr.source_region = af.source_region
    AND lr.usage_hour = af.usage_hour
    AND lr.apphub_application_id = af.apphub_application_id
),
hourly_totals AS (
  SELECT
    lh.*,
    SUM(lh.total_weighted_burndown_tokens) OVER (PARTITION BY lh.usage_hour, lh.source_region, lh.pool_key, lh.apphub_application_id) AS app_hour_burndown_tokens,
    SUM(lh.total_weighted_burndown_tokens) OVER (PARTITION BY lh.usage_hour, lh.source_region, lh.pool_key) AS hour_total_burndown_tokens,
    SUM(lh.pt_burndown_tokens) OVER (PARTITION BY lh.usage_hour, lh.source_region, lh.pool_key) AS hour_pt_burndown_tokens,
    COALESCE(pf.pool_total_funded_gsus, 0.0) AS pool_total_funded_gsus,
    COALESCE(po.pool_hourly_fixed_cost_usd, 0.0) AS pool_hourly_fixed_cost_usd,
    po.pool_reserved_capacity_tokens,
    COALESCE(po.fixed_term_order_share, 0.0) AS fixed_term_order_share,
    COALESCE(po.auto_renew_order_share, 0.0) AS auto_renew_order_share
  FROM lane_hourly AS lh
  LEFT JOIN pool_funding AS pf ON lh.source_region = pf.source_region AND lh.usage_hour = pf.usage_hour AND lh.pool_key = pf.pool_key
  LEFT JOIN pool_orders AS po ON lh.source_region = po.source_region AND lh.usage_hour = po.usage_hour AND lh.runtime_pool_id = po.runtime_pool_id
),
pool_hour_usage AS (
  SELECT
    source_region,
    usage_hour,
    runtime_pool_id,
    SUM(pt_burndown_tokens) AS hour_pt_burndown_tokens
  FROM lane_hourly
  WHERE runtime_pool_id IS NOT NULL
  GROUP BY 1, 2, 3
),
idle_by_pool AS (
  SELECT
    po.source_region,
    po.usage_hour,
    po.runtime_pool_id,
    po.pool_committed_units,
    po.pool_hourly_fixed_cost_usd,
    po.pool_reserved_capacity_tokens,
    COALESCE(po.fixed_term_order_share, 0.0) AS fixed_term_order_share,
    COALESCE(po.auto_renew_order_share, 0.0) AS auto_renew_order_share,
    IF(
      po.pool_reserved_capacity_tokens IS NOT NULL
        AND po.pool_reserved_capacity_tokens - COALESCE(pu.hour_pt_burndown_tokens, 0.0) > 1e-6,
      po.pool_reserved_capacity_tokens - COALESCE(pu.hour_pt_burndown_tokens, 0.0),
      0.0
    ) AS idle_tokens,
    CASE
      WHEN po.pool_reserved_capacity_tokens IS NOT NULL AND po.pool_reserved_capacity_tokens > 0.0
        THEN IF(
          po.pool_reserved_capacity_tokens - COALESCE(pu.hour_pt_burndown_tokens, 0.0) > 1e-6,
          po.pool_hourly_fixed_cost_usd * SAFE_DIVIDE(
            po.pool_reserved_capacity_tokens - COALESCE(pu.hour_pt_burndown_tokens, 0.0),
            po.pool_reserved_capacity_tokens
          ),
          0.0
        )
      WHEN COALESCE(pu.hour_pt_burndown_tokens, 0.0) <= 0.0
        THEN po.pool_hourly_fixed_cost_usd
      ELSE 0.0
    END AS idle_usd
  FROM pool_orders AS po
  LEFT JOIN pool_hour_usage AS pu
    ON po.source_region = pu.source_region
    AND po.usage_hour = pu.usage_hour
    AND po.runtime_pool_id = pu.runtime_pool_id
  WHERE po.pool_hourly_fixed_cost_usd > 0.0
),
idle_rows AS (
  SELECT
    source_region,
    usage_hour,
    'platform-shared-reservation' AS apphub_application_id,
    'CC-PLATFORM-IDLE' AS cost_center,
    'platform_idle' AS traffic_lane,
    0.0 AS funded_gsus,
    0.0 AS pt_burndown_tokens,
    0.0 AS paygo_burndown_tokens,
    SUM(idle_tokens) AS total_weighted_burndown_tokens,
    COALESCE(
      SAFE_DIVIDE(SUM(fixed_term_order_share * pool_committed_units), NULLIF(SUM(pool_committed_units), 0.0)),
      0.0
    ) AS fixed_term_order_share,
    COALESCE(
      SAFE_DIVIDE(SUM(auto_renew_order_share * pool_committed_units), NULLIF(SUM(pool_committed_units), 0.0)),
      0.0
    ) AS auto_renew_order_share,
    FALSE AS daytime_pt_eval_optimize_violation,
    0.0 AS funded_gsu_share,
    0.0 AS demand_share,
    0.0 AS pool3_tenant_burst_spillover_usd,
    0.0 AS pool3_involuntary_spillover_usd,
    0.0 AS list_equivalent_cost_usd,
    SUM(pool_hourly_fixed_cost_usd) AS pool_hourly_fixed_cost_usd,
    0.0 AS pool1_active_pt_usd,
    0.0 AS pool2_waterfill_pt_usd,
    SUM(idle_usd) AS pool2_unutilized_idle_usd,
    IF(
      COUNTIF(pool_reserved_capacity_tokens IS NOT NULL) > 0,
      SUM(pool_reserved_capacity_tokens),
      CAST(NULL AS FLOAT64)
    ) AS pool_reserved_capacity_tokens
  FROM idle_by_pool
  WHERE idle_usd > 1e-9
  GROUP BY 1, 2
)
SELECT
  source_region,
  usage_hour,
  apphub_application_id,
  cost_center,
  traffic_lane,
  funded_gsus,
  pt_burndown_tokens,
  paygo_burndown_tokens,
  total_weighted_burndown_tokens,
  fixed_term_order_share,
  auto_renew_order_share,
  -- Flag eval and optimize traffic consuming Provisioned Throughput during regional daytime hours (`specs/capacity.md`, `SQL-009`).
  (
    traffic_lane IN ('eval', 'optimize')
    AND pt_burndown_tokens > 0.0
    AND (
      CASE
        WHEN LOWER(source_region) LIKE 'europe-%' OR LOWER(source_region) LIKE 'eu-%'
          THEN CAST(FORMAT_TIMESTAMP('%H', usage_hour) AS INT64) BETWEEN 7 AND 17
        WHEN LOWER(source_region) LIKE 'asia-%'
          OR LOWER(source_region) LIKE 'australia-%'
          OR LOWER(source_region) LIKE 'me-%'
          THEN CAST(FORMAT_TIMESTAMP('%H', usage_hour) AS INT64) BETWEEN 0 AND 10
        ELSE CAST(FORMAT_TIMESTAMP('%H', usage_hour) AS INT64) BETWEEN 13 AND 23
      END
    )
  ) AS daytime_pt_eval_optimize_violation,
  COALESCE(SAFE_DIVIDE(funded_gsus, NULLIF(pool_total_funded_gsus, 0.0)), 0.0) AS funded_gsu_share,
  COALESCE(SAFE_DIVIDE(app_hour_burndown_tokens, NULLIF(hour_total_burndown_tokens, 0.0)), 0.0) AS demand_share,
  -- Match `chargeback_three_pool.py` capacity-entitlement rule against reserved capacity (or observed PT when capacity is omitted); fall back to demand share on PayGo-only telemetry (`SQL-009`, `M0-1`).
  CASE
    WHEN paygo_spillover_usd IS NULL THEN CAST(NULL AS FLOAT64)
    WHEN paygo_spillover_usd <= 0.0 THEN 0.0
    WHEN funded_gsus <= 0.0 THEN paygo_spillover_usd
    WHEN COALESCE(pool_reserved_capacity_tokens, NULLIF(hour_pt_burndown_tokens, 0.0)) IS NOT NULL
      AND app_hour_burndown_tokens
        > COALESCE(SAFE_DIVIDE(funded_gsus, NULLIF(pool_total_funded_gsus, 0.0)), 0.0)
          * COALESCE(pool_reserved_capacity_tokens, NULLIF(hour_pt_burndown_tokens, 0.0)) + 1e-9
      THEN paygo_spillover_usd
    WHEN COALESCE(pool_reserved_capacity_tokens, NULLIF(hour_pt_burndown_tokens, 0.0)) IS NULL
      AND COALESCE(SAFE_DIVIDE(app_hour_burndown_tokens, NULLIF(hour_total_burndown_tokens, 0.0)), 0.0)
        > COALESCE(SAFE_DIVIDE(funded_gsus, NULLIF(pool_total_funded_gsus, 0.0)), 0.0) + 1e-9
      THEN paygo_spillover_usd
    ELSE 0.0
  END AS pool3_tenant_burst_spillover_usd,
  CASE
    WHEN paygo_spillover_usd IS NULL THEN CAST(NULL AS FLOAT64)
    WHEN paygo_spillover_usd <= 0.0 THEN 0.0
    WHEN funded_gsus > 0.0
      AND (
        (
          COALESCE(pool_reserved_capacity_tokens, NULLIF(hour_pt_burndown_tokens, 0.0)) IS NOT NULL
          AND app_hour_burndown_tokens
            <= COALESCE(SAFE_DIVIDE(funded_gsus, NULLIF(pool_total_funded_gsus, 0.0)), 0.0)
              * COALESCE(pool_reserved_capacity_tokens, NULLIF(hour_pt_burndown_tokens, 0.0)) + 1e-9
        )
        OR (
          COALESCE(pool_reserved_capacity_tokens, NULLIF(hour_pt_burndown_tokens, 0.0)) IS NULL
          AND COALESCE(SAFE_DIVIDE(app_hour_burndown_tokens, NULLIF(hour_total_burndown_tokens, 0.0)), 0.0)
            <= COALESCE(SAFE_DIVIDE(funded_gsus, NULLIF(pool_total_funded_gsus, 0.0)), 0.0) + 1e-9
        )
      )
      THEN paygo_spillover_usd
    ELSE 0.0
  END AS pool3_involuntary_spillover_usd,
  list_equivalent_cost_usd,
  pool_hourly_fixed_cost_usd,
  IF(
    traffic_lane = 'prod' AND pt_burndown_tokens > 0.0,
    pool_hourly_fixed_cost_usd * SAFE_DIVIDE(
      pt_burndown_tokens,
      IF(
        pool_reserved_capacity_tokens IS NOT NULL,
        GREATEST(pool_reserved_capacity_tokens, hour_pt_burndown_tokens),
        NULLIF(hour_pt_burndown_tokens, 0.0)
      )
    ),
    0.0
  ) AS pool1_active_pt_usd,
  IF(
    traffic_lane IN ('eval', 'optimize') AND pt_burndown_tokens > 0.0,
    pool_hourly_fixed_cost_usd * SAFE_DIVIDE(
      pt_burndown_tokens,
      IF(
        pool_reserved_capacity_tokens IS NOT NULL,
        GREATEST(pool_reserved_capacity_tokens, hour_pt_burndown_tokens),
        NULLIF(hour_pt_burndown_tokens, 0.0)
      )
    ),
    0.0
  ) AS pool2_waterfill_pt_usd,
  0.0 AS pool2_unutilized_idle_usd,
  pool_reserved_capacity_tokens
FROM hourly_totals
UNION ALL
SELECT
  source_region,
  usage_hour,
  apphub_application_id,
  cost_center,
  traffic_lane,
  funded_gsus,
  pt_burndown_tokens,
  paygo_burndown_tokens,
  total_weighted_burndown_tokens,
  fixed_term_order_share,
  auto_renew_order_share,
  daytime_pt_eval_optimize_violation,
  funded_gsu_share,
  demand_share,
  pool3_tenant_burst_spillover_usd,
  pool3_involuntary_spillover_usd,
  list_equivalent_cost_usd,
  pool_hourly_fixed_cost_usd,
  pool1_active_pt_usd,
  pool2_waterfill_pt_usd,
  pool2_unutilized_idle_usd,
  pool_reserved_capacity_tokens
FROM idle_rows;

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
WITH active_wt AS (
  SELECT ${HANDOFF_SOURCE_REGION_EXPR} AS source_region, apphub_application_id, sla_latency_ms
  FROM `${WORKLOAD_THRESHOLDS_RELATION}`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ${HANDOFF_SOURCE_REGION_EXPR}, apphub_application_id
    ORDER BY updated_at DESC, sla_latency_ms DESC, COALESCE(cost_center, '') DESC
  ) = 1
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
    APPROX_QUANTILES(w.latency_ms, 100)[OFFSET(95)] AS p95_latency_ms
  FROM `agent_eval.v_trace_waterfall` AS w
  WHERE w.model_name IS NOT NULL
    AND w.model_name != 'none'
    AND COALESCE(w.span_kind, 'chat') NOT IN ('execute_tool', 'retrieval')
  GROUP BY window_5m_start, w.source_region, w.apphub_application_id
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
)
SELECT
  b.source_region,
  b.window_5m_start,
  b.apphub_application_id,
  b.span_count,
  b.http_429_count,
  COALESCE(bm.rate_limit_429_count, 0) AS rate_limit_429_count,
  COALESCE(bm.capacity_contention_429_count, 0) AS capacity_contention_429_count,
  100.0 * SAFE_DIVIDE(b.http_429_count, NULLIF(b.span_count, 0)) AS http_429_rate_pct,
  100.0 * SAFE_DIVIDE(b.rule0_fail_count, NULLIF(b.span_count, 0)) AS rule0_fail_rate_pct,
  b.p95_latency_ms,
  COALESCE(wt.sla_latency_ms, 5000.0) AS sla_latency_ms,
  COALESCE(bm.peak_burst_ratio, 0.0) AS peak_burst_ratio,
  COALESCE(bm.gateway_failover_count, 0) AS gateway_failover_count,
  COALESCE(bm.burst_caller_retry_count, 0) AS burst_caller_retry_count,
  (
    b.p95_latency_ms > COALESCE(wt.sla_latency_ms, 5000.0)
    OR 100.0 * SAFE_DIVIDE(b.http_429_count, NULLIF(b.span_count, 0)) >= 1.0
    OR 100.0 * SAFE_DIVIDE(b.rule0_fail_count, NULLIF(b.span_count, 0)) >= 5.0
  ) AS is_breach,
  CASE
    WHEN 100.0 * SAFE_DIVIDE(b.http_429_count, NULLIF(b.span_count, 0)) >= 1.0 THEN 'HTTP_429_STORM'
    WHEN b.p95_latency_ms > COALESCE(wt.sla_latency_ms, 5000.0) THEN 'SLA_LATENCY'
    WHEN 100.0 * SAFE_DIVIDE(b.rule0_fail_count, NULLIF(b.span_count, 0)) >= 5.0 THEN 'RULE0_SPIKE'
    ELSE 'OK'
  END AS breach_reason
FROM bucketed AS b
LEFT JOIN active_wt AS wt ON b.source_region = wt.source_region AND b.apphub_application_id = wt.apphub_application_id
LEFT JOIN burst_5m AS bm
  ON b.window_5m_start = bm.window_5m_start
  AND b.source_region = bm.source_region
  AND b.apphub_application_id = bm.apphub_application_id;
