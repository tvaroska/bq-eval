-- Single Region-Keyed Calibrated Evaluation & FinOps Summary Template (`ADR-033`, `ADR-048`, `ADR-054`, `ADR-056`).
-- Reads the calibration status view of its binding once (`calibration_status.sql`, one scan of the traces)
-- and adds what depends on query cost and on the outcome roll-up, so live, regional staged, and standalone
-- Hub views plan cleanly on BigQuery.

CREATE OR REPLACE VIEW `agent_eval.v_agent_eval_and_finops_summary` AS
WITH with_cost_and_outcomes AS (
  SELECT
    calibration.*,
    COALESCE(query_cost.bq_query_cost_usd, 0.0) AS bq_query_cost_usd,
    COALESCE(app_outcomes.outcome_total_count, 0) AS outcome_total_count,
    -- No outcome row is a known zero; a NULL count on a row is the roll-up's "unknown" and stays NULL.
    IF(app_outcomes.app_id IS NULL, 0, app_outcomes.outcome_verified_count) AS outcome_verified_count,
    SAFE_DIVIDE(
      app_outcomes.measured_ai_cost_usd,
      NULLIF(app_outcomes.outcome_verified_count, 0)
    ) AS outcome_cost_per_verified_ai_usd,
    IF(
      app_outcomes.measured_ai_and_infra_cost_usd IS NULL,
      CAST(NULL AS FLOAT64),
      SAFE_DIVIDE(
        app_outcomes.measured_ai_and_infra_cost_usd + COALESCE(query_cost.bq_query_cost_usd, 0.0),
        NULLIF(app_outcomes.outcome_verified_count, 0)
      )
    ) AS outcome_cost_per_verified_usd,
    (
      calibration.production_inference_usd
      + calibration.conflict_escalation_usd
      + calibration.agent_gym_eval_usd
      + calibration.autorater_judge_usd
      + calibration.optimize_usd
      + calibration.unclassified_usd
    ) AS ai_spend_usd,
    (
      calibration.production_inference_usd
      + calibration.conflict_escalation_usd
      + calibration.agent_gym_eval_usd
      + calibration.autorater_judge_usd
      + calibration.optimize_usd
      + COALESCE(query_cost.bq_query_cost_usd, 0.0)
      + calibration.unclassified_usd
    ) AS spend_usd
  FROM `${SUMMARY_CALIBRATION_STATUS_RELATION}` AS calibration
  LEFT JOIN `agent_eval.v_bq_query_cost_attribution` AS query_cost
    ON calibration.source_region = query_cost.source_region
    AND calibration.apphub_application_id = query_cost.apphub_application_id
  LEFT JOIN `${SUMMARY_OUTCOMES_RELATION}` AS app_outcomes
    ON calibration.source_region = app_outcomes.source_region
    AND calibration.apphub_application_id = app_outcomes.app_id
)
SELECT
  c.source_region,
  c.apphub_application_id,
  c.rubric_id,
  c.risk_tier,
  c.required_ac2_gate,
  c.total_traces,
  c.production_traces,
  c.rule0_pass_rate,
  c.tool_success_rate,
  c.p95_latency_ms,
  c.avg_cache_hit_ratio,
  c.total_weighted_burndown_tokens,
  c.missing_session_context_count,
  c.judged_samples,
  c.calibration_status,
  c.gwet_ac2,
  c.sme_vs_sme_ac2,
  c.binary_cutpoint_agreement,
  c.passes_irr_gate,
  c.raw_judge_pass_rate,
  c.calibrated_pass_rate,
  c.calibrated_ci_95_lower,
  c.calibrated_ci_95_upper,
  c.unpriced_spans,
  c.production_inference_usd,
  c.conflict_escalation_usd,
  c.agent_gym_eval_usd,
  c.autorater_judge_usd,
  c.optimize_usd,
  c.bq_query_cost_usd,
  c.unclassified_usd,
  IF(c.unpriced_spans > 0, CAST(NULL AS FLOAT64), c.spend_usd) AS total_spend_usd,
  CASE
    WHEN c.unpriced_spans > 0 OR c.calibrated_pass_rate IS NULL THEN CAST(NULL AS FLOAT64)
    WHEN c.outcome_total_count > 0 THEN
      IF(
        c.outcome_verified_count IS NULL OR c.outcome_verified_count <= 0,
        CAST(NULL AS FLOAT64),
        c.outcome_cost_per_verified_usd
      )
    WHEN c.calibrated_pass_rate <= 0.0 OR c.production_rules_pass_traces = 0 THEN CAST(NULL AS FLOAT64)
    ELSE SAFE_DIVIDE(c.spend_usd, c.production_rules_pass_traces * c.calibrated_pass_rate)
  END AS cost_per_verified_outcome_usd,
  CASE
    WHEN c.unpriced_spans > 0 OR c.calibrated_pass_rate IS NULL THEN CAST(NULL AS FLOAT64)
    WHEN c.outcome_total_count > 0 THEN
      IF(
        c.outcome_verified_count IS NULL OR c.outcome_verified_count <= 0,
        CAST(NULL AS FLOAT64),
        c.outcome_cost_per_verified_ai_usd
      )
    WHEN c.calibrated_pass_rate <= 0.0 OR c.production_rules_pass_traces = 0 THEN CAST(NULL AS FLOAT64)
    ELSE SAFE_DIVIDE(c.ai_spend_usd, c.production_rules_pass_traces * c.calibrated_pass_rate)
  END AS ai_cost_per_verified_outcome_usd,
  CASE
    WHEN c.calibrated_pass_rate IS NULL THEN 'UNCALIBRATED'
    WHEN c.outcome_total_count > 0 AND c.outcome_verified_count IS NULL THEN 'UNCALIBRATED'
    WHEN c.outcome_total_count > 0 AND c.outcome_verified_count = 0 THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN c.outcome_total_count > 0 AND c.outcome_verified_count > 0
      AND c.unpriced_spans = 0 AND c.outcome_cost_per_verified_usd IS NOT NULL THEN 'VALID'
    WHEN c.outcome_total_count = 0
      AND (c.calibrated_pass_rate <= 0.0 OR c.production_rules_pass_traces = 0) THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN c.outcome_total_count = 0 AND c.unpriced_spans = 0 THEN 'VALID'
    ELSE 'UNCALIBRATED'
  END AS cpvo_status,
  c.outcome_total_count,
  c.outcome_verified_count,
  c.outcome_cost_per_verified_ai_usd,
  c.outcome_cost_per_verified_usd
FROM with_cost_and_outcomes AS c;
