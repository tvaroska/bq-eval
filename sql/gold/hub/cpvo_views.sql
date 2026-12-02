-- Hub Cost per Verified Outcome View (`ADR-054`, `ADR-056`).
-- Deployed in `gold-hub` and colocated `gold` modes; keyed by `(source_region, apphub_application_id)`.

CREATE OR REPLACE VIEW `agent_eval.v_hub_cost_per_verified_outcome` AS
SELECT
  source_region,
  apphub_application_id,
  COUNT(DISTINCT outcome_id) AS total_outcomes,
  COUNT(DISTINCT IF(is_verified, outcome_id, NULL)) AS verified_outcomes,
  COUNT(DISTINCT outcome_id) - COUNT(DISTINCT IF(is_verified, outcome_id, NULL)) AS unverified_or_failed_outcomes,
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
  ) AS total_cost_with_infra_usd,
  IF(
    LOGICAL_OR(has_unpriced),
    CAST(NULL AS FLOAT64),
    SAFE_DIVIDE(
      SUM(measured_model_cost_usd + measured_judge_cost_usd),
      NULLIF(COUNT(DISTINCT IF(is_verified, outcome_id, NULL)), 0)
    )
  ) AS cost_per_verified_outcome_ai_usd,
  IF(
    LOGICAL_OR(has_unpriced),
    CAST(NULL AS FLOAT64),
    SAFE_DIVIDE(
      SUM(measured_model_cost_usd + measured_judge_cost_usd + estimated_infra_cost_usd + bq_query_cost_usd),
      NULLIF(COUNT(DISTINCT IF(is_verified, outcome_id, NULL)), 0)
    )
  ) AS cost_per_verified_outcome_usd
FROM `agent_eval.v_hub_outcome_rollup`
GROUP BY 1, 2;
