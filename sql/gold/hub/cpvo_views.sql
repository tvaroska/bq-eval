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
