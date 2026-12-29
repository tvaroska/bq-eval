-- Hub Region-Keyed FinOps Cost & 3-Pool FOCUS 1.2 Chargeback View (`ADR-048`, `ADR-056`, `ADR-057`, `ADR-082`, `H-3`).
-- Split out of `finops_monitoring.sql` so cost allocation and operational SLO monitoring evolve independently.
-- Deployed in `gold-hub` and colocated `gold` modes; keyed by `source_region` so multi-region pools never mix.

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
    -- Prefer per-attempt PT/PayGo subtotals so mixed-tier retries never collapse to the final attempt (`S-1`).
    SUM(COALESCE(w.pt_weighted_burndown_tokens, IF(UPPER(w.serving_traffic_type) = 'PROVISIONED_THROUGHPUT', w.weighted_burndown_tokens, 0.0))) AS raw_pt_burndown_tokens,
    SUM(COALESCE(w.paygo_weighted_burndown_tokens, IF(UPPER(w.serving_traffic_type) != 'PROVISIONED_THROUGHPUT', w.weighted_burndown_tokens, 0.0))) AS raw_paygo_burndown_tokens,
    COUNTIF(
      IF(
        w.pt_weighted_burndown_tokens IS NOT NULL OR w.paygo_weighted_burndown_tokens IS NOT NULL,
        w.paygo_span_cost_usd IS NULL,
        UPPER(w.serving_traffic_type) != 'PROVISIONED_THROUGHPUT' AND w.span_cost_usd IS NULL
      )
    ) AS unpriced_paygo_spans,
    SUM(
      IF(
        w.pt_weighted_burndown_tokens IS NOT NULL OR w.paygo_weighted_burndown_tokens IS NOT NULL,
        COALESCE(w.paygo_span_cost_usd, 0.0),
        IF(UPPER(w.serving_traffic_type) != 'PROVISIONED_THROUGHPUT', COALESCE(w.span_cost_usd, 0.0), 0.0)
      )
    ) AS raw_paygo_spillover_usd,
    SUM(w.weighted_burndown_tokens) AS raw_total_weighted_burndown_tokens,
    COUNTIF(w.span_cost_usd IS NULL) AS unpriced_spans,
    SUM(COALESCE(w.span_cost_usd, 0.0)) AS raw_list_equivalent_cost_usd
  FROM `agent_eval.v_trace_waterfall` AS w
  WHERE w.model_name IS NOT NULL AND w.model_name != 'none'
  GROUP BY 1, 2, 3, 4
),
window_bounds AS (
  SELECT
    TIMESTAMP_TRUNC(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), HOUR) AS win_start,
    CURRENT_TIMESTAMP() AS win_end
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
-- Expand bounded paid capacity_pools orders across their purchased dates (capped at now) so
-- historical queries older than GOLD_LOOKBACK_HOURS still bill idle/zero-traffic hours; clamp
-- open-ended orders to the lookback window (`PUB-2`).
pool_hour_spans AS (
  SELECT
    cp.source_region,
    IF(
      cp.effective_to IS NOT NULL,
      TIMESTAMP_TRUNC(cp.effective_from, HOUR),
      GREATEST(TIMESTAMP_TRUNC(cp.effective_from, HOUR), wb.win_start)
    ) AS span_start,
    TIMESTAMP_TRUNC(
      IF(cp.effective_to IS NOT NULL AND cp.effective_to < wb.win_end, cp.effective_to, wb.win_end),
      HOUR
    ) AS span_end,
    IF(cp.effective_to IS NOT NULL AND cp.effective_to < wb.win_end, cp.effective_to, wb.win_end) AS span_end_excl
  FROM pool_rows AS cp
  CROSS JOIN window_bounds AS wb
  WHERE cp.committed_units > 0.0
    AND COALESCE(cp.unit_rate, 0.0) > 0.0
    AND (cp.effective_to IS NULL OR cp.effective_to > cp.effective_from)
    AND cp.effective_from < wb.win_end
),
active_hours AS (
  SELECT DISTINCT source_region, usage_hour
  FROM (
    SELECT source_region, usage_hour FROM lane_raw
    UNION ALL
    SELECT s.source_region, usage_hour
    FROM pool_hour_spans AS s
    CROSS JOIN UNNEST(GENERATE_TIMESTAMP_ARRAY(s.span_start, s.span_end, INTERVAL 1 HOUR)) AS usage_hour
    WHERE usage_hour >= s.span_start
      AND usage_hour < s.span_end_excl
  )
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
-- Join SCD-2 app_registry, workload_thresholds, capacity_allocations, and capacity_pools as of usage_hour (`SQL-018`, `specs/capacity.md`).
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
wt_rows AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    apphub_application_id,
    cost_center,
    funded_gsus,
    sla_latency_ms,
    updated_at,
    effective_from,
    effective_to
  FROM `${WORKLOAD_THRESHOLDS_RELATION}`
),
active_wt AS (
  SELECT
    h.source_region,
    h.usage_hour,
    wt.apphub_application_id,
    wt.cost_center,
    wt.funded_gsus
  FROM active_hours AS h
  INNER JOIN wt_rows AS wt
    ON h.source_region = wt.source_region
    AND (wt.effective_from IS NULL OR wt.effective_from <= h.usage_hour)
    AND (wt.effective_to IS NULL OR h.usage_hour < wt.effective_to)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY h.source_region, h.usage_hour, wt.apphub_application_id
    ORDER BY
      COALESCE(wt.effective_from, TIMESTAMP '1970-01-01 00:00:00 UTC') DESC,
      wt.updated_at DESC,
      COALESCE(wt.cost_center, '') DESC,
      COALESCE(wt.funded_gsus, -1.0) DESC,
      wt.sla_latency_ms DESC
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
  LEFT JOIN active_wt AS wt ON a.source_region = wt.source_region AND a.usage_hour = wt.usage_hour AND a.app_id = wt.apphub_application_id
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
