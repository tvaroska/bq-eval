-- Hub Cost per Verified Outcome View (`ADR-054`, `ADR-056`).
-- Deployed in `gold-hub` and colocated `gold` modes; keyed by `(source_region, apphub_application_id)`.

CREATE OR REPLACE VIEW `agent_eval.v_hub_cost_per_verified_outcome` AS
WITH per_app AS (
  SELECT
    source_region,
    apphub_application_id,
    COUNT(DISTINCT outcome_id) AS total_outcomes,
    -- The roll-up leaves `is_verified` NULL where the judge scored without being calibrated: unknown, not 0.
    IF(
      LOGICAL_OR(is_verified IS NULL),
      CAST(NULL AS INT64),
      COUNT(DISTINCT IF(is_verified, outcome_id, NULL))
    ) AS verified_outcomes,
    SUM(outcome_trace_count) AS total_traces,
    SUM(unpriced_spans) AS unpriced_spans,
    IF(LOGICAL_OR(has_unpriced), CAST(NULL AS FLOAT64), SUM(measured_model_cost_usd)) AS measured_model_cost_usd,
    IF(LOGICAL_OR(has_unpriced), CAST(NULL AS FLOAT64), SUM(measured_judge_cost_usd)) AS measured_judge_cost_usd,
    SUM(estimated_infra_cost_usd) AS estimated_infra_cost_usd,
    SUM(bq_query_cost_usd) AS bq_query_cost_usd,
    IF(
      LOGICAL_OR(has_unpriced),
      CAST(NULL AS FLOAT64),
      SUM(measured_model_cost_usd + measured_judge_cost_usd)
    ) AS total_ai_cost_usd,
    IF(
      LOGICAL_OR(has_unpriced),
      CAST(NULL AS FLOAT64),
      SUM(measured_model_cost_usd + measured_judge_cost_usd + estimated_infra_cost_usd + bq_query_cost_usd)
    ) AS total_cost_with_infra_usd
  FROM `agent_eval.v_hub_outcome_rollup`
  GROUP BY 1, 2
)
SELECT
  source_region,
  apphub_application_id,
  total_outcomes,
  verified_outcomes,
  total_outcomes - verified_outcomes AS unverified_or_failed_outcomes,
  total_traces,
  unpriced_spans,
  measured_model_cost_usd,
  measured_judge_cost_usd,
  estimated_infra_cost_usd,
  bq_query_cost_usd,
  total_ai_cost_usd,
  total_cost_with_infra_usd,
  SAFE_DIVIDE(total_ai_cost_usd, NULLIF(verified_outcomes, 0)) AS cost_per_verified_outcome_ai_usd,
  SAFE_DIVIDE(total_ai_cost_usd, NULLIF(verified_outcomes, 0)) AS ai_cost_per_verified_outcome_usd,
  SAFE_DIVIDE(total_cost_with_infra_usd, NULLIF(verified_outcomes, 0)) AS cost_per_verified_outcome_usd,
  CASE
    WHEN verified_outcomes IS NULL THEN 'UNCALIBRATED'
    WHEN total_outcomes > 0 AND verified_outcomes = 0 THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN verified_outcomes > 0 AND total_cost_with_infra_usd IS NOT NULL THEN 'VALID'
    ELSE 'UNCALIBRATED'
  END AS cpvo_status
FROM per_app;

-- Hub Three-Pool Cost per Verified Outcome View (`M0-2`): divides 3-pool committed + idle + spillover
-- spend by verified outcomes per `(source_region, apphub_application_id)`, failing closed to NULL until
-- the application's judge calibration status is `CALIBRATED`.
CREATE OR REPLACE VIEW `agent_eval.v_hub_three_pool_cost_per_verified_outcome` AS
WITH app_hour_funding AS (
  SELECT
    source_region,
    usage_hour,
    apphub_application_id,
    MAX(funded_gsus) AS hour_funded_gsus
  FROM `agent_eval.v_focus_three_pool_hourly_chargeback`
  WHERE traffic_lane != 'platform_idle'
  GROUP BY 1, 2, 3
),
app_funding_totals AS (
  SELECT
    source_region,
    apphub_application_id,
    AVG(hour_funded_gsus) AS funded_gsu_weight
  FROM app_hour_funding
  GROUP BY 1, 2
),
app_three_pool AS (
  SELECT
    cb.source_region,
    cb.apphub_application_id,
    MIN(cb.usage_hour) AS window_start_hour,
    MAX(cb.usage_hour) AS window_end_hour,
    COUNT(DISTINCT cb.usage_hour) AS active_hours,
    SUM(cb.total_weighted_burndown_tokens) AS total_weighted_burndown_tokens,
    SUM(COALESCE(cb.pool1_active_pt_usd, 0.0)) AS pool1_active_pt_usd,
    SUM(COALESCE(cb.pool2_waterfill_pt_usd, 0.0)) AS pool2_waterfill_pt_usd,
    IF(
      COUNTIF(cb.pool3_involuntary_spillover_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(cb.pool3_involuntary_spillover_usd)
    ) AS pool3_involuntary_spillover_usd,
    IF(
      COUNTIF(cb.pool3_tenant_burst_spillover_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(cb.pool3_tenant_burst_spillover_usd)
    ) AS pool3_tenant_burst_spillover_usd,
    COUNTIF(
      cb.pool3_involuntary_spillover_usd IS NULL OR cb.pool3_tenant_burst_spillover_usd IS NULL
    ) > 0 AS has_unpriced_spillover
  FROM `agent_eval.v_focus_three_pool_hourly_chargeback` AS cb
  WHERE cb.traffic_lane != 'platform_idle'
  GROUP BY 1, 2
),
region_idle AS (
  SELECT
    source_region,
    SUM(COALESCE(pool2_unutilized_idle_usd, 0.0)) AS region_platform_idle_usd
  FROM `agent_eval.v_focus_three_pool_hourly_chargeback`
  WHERE traffic_lane = 'platform_idle'
  GROUP BY 1
),
region_weights AS (
  SELECT
    a.source_region,
    SUM(COALESCE(f.funded_gsu_weight, 0.0)) AS region_funded_gsu_weight,
    SUM(COALESCE(a.total_weighted_burndown_tokens, 0.0)) AS region_burndown_tokens
  FROM app_three_pool AS a
  LEFT JOIN app_funding_totals AS f
    ON a.source_region = f.source_region
    AND a.apphub_application_id = f.apphub_application_id
  GROUP BY 1
),
app_calibration AS (
  SELECT
    source_region,
    apphub_application_id,
    COUNTIF(calibrated_pass_rate IS NOT NULL) AS calibrated_rubric_count,
    LOGICAL_AND(calibrated_pass_rate IS NOT NULL) AS all_rubrics_calibrated,
    CASE
      WHEN LOGICAL_OR(calibration_status = 'MISSING_SESSION_CONTEXT') THEN 'MISSING_SESSION_CONTEXT'
      WHEN LOGICAL_OR(calibration_status = 'STALE_CALIBRATION') THEN 'STALE_CALIBRATION'
      WHEN LOGICAL_OR(calibration_status = 'UNCALIBRATED') THEN 'UNCALIBRATED'
      WHEN LOGICAL_OR(calibration_status = 'UNJUDGED') THEN 'UNJUDGED'
      ELSE MAX(calibration_status)
    END AS calibration_status
  FROM `agent_eval.v_hub_judge_calibration_status`
  GROUP BY 1, 2
),
all_apps AS (
  SELECT source_region, apphub_application_id FROM app_three_pool
  UNION DISTINCT
  SELECT source_region, apphub_application_id FROM `agent_eval.v_hub_cost_per_verified_outcome`
),
combined AS (
  SELECT
    k.source_region,
    k.apphub_application_id,
    tp.window_start_hour,
    tp.window_end_hour,
    COALESCE(tp.active_hours, 0) AS active_hours,
    COALESCE(cpvo.total_outcomes, 0) AS total_outcomes,
    IF(
      COALESCE(cal.all_rubrics_calibrated, FALSE) AND COALESCE(cal.calibrated_rubric_count, 0) > 0,
      cpvo.verified_outcomes,
      CAST(NULL AS INT64)
    ) AS verified_outcomes,
    COALESCE(cal.calibration_status, 'UNJUDGED') AS calibration_status,
    COALESCE(tp.pool1_active_pt_usd, 0.0) AS pool1_active_pt_usd,
    COALESCE(tp.pool2_waterfill_pt_usd, 0.0) AS pool2_waterfill_pt_usd,
    COALESCE(ri.region_platform_idle_usd, 0.0) * COALESCE(
      IF(
        COALESCE(rw.region_funded_gsu_weight, 0.0) > 0.0,
        SAFE_DIVIDE(COALESCE(af.funded_gsu_weight, 0.0), rw.region_funded_gsu_weight),
        SAFE_DIVIDE(COALESCE(tp.total_weighted_burndown_tokens, 0.0), NULLIF(rw.region_burndown_tokens, 0.0))
      ),
      0.0
    ) AS allocated_platform_idle_usd,
    IF(
      COALESCE(tp.has_unpriced_spillover, FALSE),
      CAST(NULL AS FLOAT64),
      COALESCE(tp.pool3_involuntary_spillover_usd, 0.0)
    ) AS pool3_involuntary_spillover_usd,
    IF(
      COALESCE(tp.has_unpriced_spillover, FALSE),
      CAST(NULL AS FLOAT64),
      COALESCE(tp.pool3_tenant_burst_spillover_usd, 0.0)
    ) AS pool3_tenant_burst_spillover_usd,
    IF(
      COALESCE(tp.has_unpriced_spillover, FALSE),
      CAST(NULL AS FLOAT64),
      COALESCE(tp.pool1_active_pt_usd, 0.0)
        + COALESCE(tp.pool2_waterfill_pt_usd, 0.0)
        + COALESCE(tp.pool3_involuntary_spillover_usd, 0.0)
        + COALESCE(tp.pool3_tenant_burst_spillover_usd, 0.0)
    ) AS direct_three_pool_cost_usd,
    cpvo.measured_judge_cost_usd,
    COALESCE(cpvo.estimated_infra_cost_usd, 0.0) AS estimated_infra_cost_usd,
    COALESCE(cpvo.bq_query_cost_usd, 0.0) AS bq_query_cost_usd
  FROM all_apps AS k
  LEFT JOIN app_three_pool AS tp
    ON k.source_region = tp.source_region AND k.apphub_application_id = tp.apphub_application_id
  LEFT JOIN app_funding_totals AS af
    ON k.source_region = af.source_region AND k.apphub_application_id = af.apphub_application_id
  LEFT JOIN region_idle AS ri
    ON k.source_region = ri.source_region
  LEFT JOIN region_weights AS rw
    ON k.source_region = rw.source_region
  LEFT JOIN `agent_eval.v_hub_cost_per_verified_outcome` AS cpvo
    ON k.source_region = cpvo.source_region AND k.apphub_application_id = cpvo.apphub_application_id
  LEFT JOIN app_calibration AS cal
    ON k.source_region = cal.source_region AND k.apphub_application_id = cal.apphub_application_id
)
SELECT
  source_region,
  apphub_application_id,
  window_start_hour,
  window_end_hour,
  active_hours,
  total_outcomes,
  verified_outcomes,
  calibration_status,
  pool1_active_pt_usd,
  pool2_waterfill_pt_usd,
  allocated_platform_idle_usd,
  pool3_involuntary_spillover_usd,
  pool3_tenant_burst_spillover_usd,
  direct_three_pool_cost_usd,
  IF(
    direct_three_pool_cost_usd IS NULL,
    CAST(NULL AS FLOAT64),
    direct_three_pool_cost_usd + allocated_platform_idle_usd
  ) AS total_three_pool_cost_usd,
  measured_judge_cost_usd,
  estimated_infra_cost_usd,
  bq_query_cost_usd,
  IF(
    direct_three_pool_cost_usd IS NULL OR (total_outcomes > 0 AND measured_judge_cost_usd IS NULL),
    CAST(NULL AS FLOAT64),
    direct_three_pool_cost_usd
      + allocated_platform_idle_usd
      + COALESCE(measured_judge_cost_usd, 0.0)
      + estimated_infra_cost_usd
      + bq_query_cost_usd
  ) AS total_three_pool_cost_with_infra_usd,
  SAFE_DIVIDE(direct_three_pool_cost_usd, NULLIF(verified_outcomes, 0)) AS direct_three_pool_cost_per_verified_outcome_usd,
  SAFE_DIVIDE(
    IF(
      direct_three_pool_cost_usd IS NULL,
      CAST(NULL AS FLOAT64),
      direct_three_pool_cost_usd + allocated_platform_idle_usd
    ),
    NULLIF(verified_outcomes, 0)
  ) AS three_pool_cost_per_verified_outcome_usd,
  SAFE_DIVIDE(
    IF(
      direct_three_pool_cost_usd IS NULL OR (total_outcomes > 0 AND measured_judge_cost_usd IS NULL),
      CAST(NULL AS FLOAT64),
      direct_three_pool_cost_usd
        + allocated_platform_idle_usd
        + COALESCE(measured_judge_cost_usd, 0.0)
        + estimated_infra_cost_usd
        + bq_query_cost_usd
    ),
    NULLIF(verified_outcomes, 0)
  ) AS three_pool_cost_with_infra_per_verified_outcome_usd,
  CASE
    WHEN verified_outcomes IS NULL THEN 'UNCALIBRATED'
    WHEN total_outcomes > 0 AND verified_outcomes = 0 THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN direct_three_pool_cost_usd IS NULL
      OR (total_outcomes > 0 AND measured_judge_cost_usd IS NULL)
      THEN 'UNPRICED'
    WHEN verified_outcomes > 0 THEN 'VALID'
    ELSE 'ZERO_VERIFIED_OUTCOMES'
  END AS cpvo_status
FROM combined;
