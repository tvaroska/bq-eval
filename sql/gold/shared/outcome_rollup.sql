-- Single Authoritative Region-Keyed Outcome Roll-Up Template (`ADR-033`, `ADR-048`, `ADR-054`, `ADR-056`).
-- Scans `${OUTCOME_SLICES_RELATION}` and `${OUTCOME_TRACES_RELATION}` exactly once each so live,
-- regional staged, and hub renderings execute cleanly within BigQuery's query-planning budget.
-- Mode-specific CPVO views live in `sql/gold/hub/cpvo_views.sql` and `sql/gold/regional/cpvo_views.sql`.
-- `is_verified` is the one definition of "verified" that the summary and every cost-per-outcome view read:
-- TRUE or FALSE where it is known, NULL where the rules pass but the application's judge has scored
-- without being calibrated. Readers count a NULL as unknown, never as 0.

CREATE OR REPLACE VIEW `agent_eval.v_hub_outcome_rollup` AS
WITH judge_calibration AS (
  SELECT
    source_region,
    apphub_application_id,
    rubric_id,
    calibration_status,
    judge_is_calibrated,
    judged_samples
  FROM `${OUTCOME_CALIBRATION_STATUS_RELATION}`
),
verdicts_with_cal AS (
  SELECT
    v.source_region,
    v.eval_id,
    v.apphub_application_id,
    v.rubric_id,
    v.trace_id,
    v.outcome_id,
    v.binary_pass,
    v.s2 AS is_latest_valid_verdict,
    (
      (
        NOT COALESCE(v.sc_ok, FALSE)
        OR (v.ordinal_score IS NOT NULL AND NOT (v.ordinal_score BETWEEN 1 AND 4))
      )
      AND (
        MAX(IF(v.s2, 1, 0)) OVER (PARTITION BY v.source_region, v.trace_id, v.rubric_id) = 0
        OR v.evaluated_at > MAX(IF(v.s2, v.evaluated_at, NULL)) OVER (PARTITION BY v.source_region, v.trace_id, v.rubric_id)
      )
    ) AS is_unresolved_rejected_verdict,
    v.jc AS judge_cost_usd,
    COALESCE(jc.judge_is_calibrated, FALSE) AS is_calibrated_verdict
  FROM `${OUTCOME_VERDICTS_RELATION}` AS v
  LEFT JOIN judge_calibration AS jc
    ON v.source_region = jc.source_region
    AND v.apphub_application_id = jc.apphub_application_id
    AND v.rubric_id = jc.rubric_id
),
uncalibrated_apps AS (
  SELECT source_region, apphub_application_id
  FROM judge_calibration
  WHERE judged_samples > 0 AND NOT COALESCE(judge_is_calibrated, FALSE)
  UNION DISTINCT
  SELECT source_region, apphub_application_id
  FROM verdicts_with_cal
  WHERE is_unresolved_rejected_verdict AND NOT is_calibrated_verdict
  GROUP BY 1, 2
),
window_slices AS (
  SELECT
    o.source_region,
    o.outcome_id,
    o.apphub_application_id,
    COALESCE(o.source_mode, 'UNSPECIFIED') AS source_mode,
    COALESCE(o.agent_name, 'primary-agent') AS agent_name,
    o.outcome_status,
    o.is_verified AS deterministic_verified,
    o.activity_time,
    COALESCE(o.trace_count, 0) AS trace_count,
    COALESCE(o.span_count, 0) AS span_count,
    COALESCE(o.input_tokens, 0) AS input_tokens,
    COALESCE(o.output_tokens, 0) AS output_tokens,
    COALESCE(o.thinking_tokens, 0) AS thinking_tokens,
    COALESCE(o.unpriced_spans, 0) AS slice_unpriced_spans,
    IF(
      COALESCE(o.unpriced_spans, 0) > 0 OR o.ai_cost_usd IS NULL,
      CAST(NULL AS FLOAT64),
      COALESCE(o.model_cost_usd, GREATEST(0.0, o.ai_cost_usd - COALESCE(o.span_judge_cost_usd, 0.0)))
    ) AS slice_model_cost_usd,
    IF(
      COALESCE(o.unpriced_spans, 0) > 0 OR o.ai_cost_usd IS NULL,
      CAST(NULL AS FLOAT64),
      COALESCE(o.span_judge_cost_usd, 0.0)
    ) AS slice_span_judge_cost_usd,
    COALESCE(o.infra_cost_usd, 0.0) AS slice_infra_cost_usd
  FROM `${OUTCOME_SLICES_RELATION}` AS o
  WHERE o.activity_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
    AND o.activity_time <= CURRENT_TIMESTAMP()
),
outcome_verdicts AS (
  SELECT
    v.source_region,
    v.outcome_id,
    LOGICAL_AND(IF(v.is_latest_valid_verdict AND v.is_calibrated_verdict, v.binary_pass, NULL)) AS outcome_verdicts_pass,
    COALESCE(
      LOGICAL_OR(
        (v.is_latest_valid_verdict AND NOT v.is_calibrated_verdict)
        OR v.is_unresolved_rejected_verdict
      ),
      FALSE
    ) AS has_uncalibrated_outcome_verdict,
    COUNTIF(v.judge_cost_usd IS NULL) AS unpriced_verdict_count,
    SUM(v.judge_cost_usd) AS verdict_cost_usd
  FROM verdicts_with_cal AS v
  WHERE v.outcome_id IS NOT NULL
  GROUP BY 1, 2
),
trace_verdicts AS (
  SELECT
    source_region,
    outcome_id,
    COUNT(DISTINCT trace_id) AS linked_trace_count,
    SUM(IF(is_trace_verdict AND judge_cost_usd IS NULL, 1, 0)) AS unpriced_trace_verdict_count,
    SUM(IF(is_trace_verdict, COALESCE(judge_cost_usd, 0.0) * verdict_cost_share, 0.0)) AS trace_verdict_cost_usd,
    LOGICAL_AND(
      IF(is_trace_verdict AND is_latest_valid_verdict AND is_calibrated_verdict, COALESCE(binary_pass, TRUE), TRUE)
    ) AS trace_verdicts_pass,
    COALESCE(
      LOGICAL_OR(
        is_trace_verdict
        AND (
          (is_latest_valid_verdict AND NOT is_calibrated_verdict)
          OR is_unresolved_rejected_verdict
        )
      ),
      FALSE
    ) AS has_uncalibrated_trace_verdict
  FROM (
    SELECT
      ot.source_region,
      ot.outcome_id,
      ot.trace_id,
      ot.verdict_cost_share,
      v.judge_cost_usd,
      COALESCE(v.is_latest_valid_verdict, FALSE) AS is_latest_valid_verdict,
      COALESCE(v.is_unresolved_rejected_verdict, FALSE) AS is_unresolved_rejected_verdict,
      COALESCE(v.is_calibrated_verdict, FALSE) AS is_calibrated_verdict,
      v.binary_pass,
      (
        v.eval_id IS NOT NULL
        AND (
          v.outcome_id IS NULL
          OR MAX(IF(v.outcome_id = ot.outcome_id, 1, 0)) OVER (PARTITION BY v.source_region, v.eval_id) = 0
        )
      ) AS is_trace_verdict
    FROM `${OUTCOME_TRACES_RELATION}` AS ot
    LEFT JOIN verdicts_with_cal AS v
      ON ot.source_region = v.source_region
      AND ot.trace_id = v.trace_id
  )
  GROUP BY 1, 2
),
slices_with_verdicts AS (
  SELECT
    s.*,
    ROW_NUMBER() OVER (
      PARTITION BY s.source_region, s.outcome_id
      ORDER BY s.apphub_application_id, s.source_mode, s.agent_name
    ) AS slice_rank_in_outcome,
    SUM(s.span_count) OVER (PARTITION BY s.source_region, s.outcome_id) AS outcome_span_count,
    COUNT(*) OVER (PARTITION BY s.source_region, s.outcome_id) AS outcome_slice_count,
    SUM(COALESCE(s.slice_span_judge_cost_usd, 0.0)) OVER (PARTITION BY s.source_region, s.outcome_id) AS outcome_span_judge_cost_usd,
    -- Failed rules and calibrated judge failures are known FALSE; any uncalibrated/unjudged verdict fails closed to NULL.
    CASE
      WHEN MIN(IF(s.deterministic_verified, 1, 0)) OVER (PARTITION BY s.source_region, s.outcome_id) = 0
        THEN FALSE
      WHEN NOT COALESCE(outcome_verdicts.outcome_verdicts_pass, TRUE)
        OR NOT COALESCE(trace_verdicts.trace_verdicts_pass, TRUE)
        THEN FALSE
      WHEN uncalibrated_apps.apphub_application_id IS NOT NULL
        OR COALESCE(outcome_verdicts.has_uncalibrated_outcome_verdict, FALSE)
        OR COALESCE(trace_verdicts.has_uncalibrated_trace_verdict, FALSE)
        THEN CAST(NULL AS BOOL)
      ELSE TRUE
    END AS is_verified,
    COALESCE(outcome_verdicts.unpriced_verdict_count, 0)
      + COALESCE(trace_verdicts.unpriced_trace_verdict_count, 0) AS outcome_unpriced_verdict_count,
    COALESCE(outcome_verdicts.verdict_cost_usd, 0.0)
      + COALESCE(trace_verdicts.trace_verdict_cost_usd, 0.0) AS outcome_verdict_cost_usd,
    COALESCE(trace_verdicts.linked_trace_count, 0) AS outcome_linked_trace_count,
    SUM(s.span_count) OVER (PARTITION BY s.source_region, s.apphub_application_id) AS app_span_count,
    COUNT(*) OVER (PARTITION BY s.source_region, s.apphub_application_id) AS app_slice_count,
    COALESCE(qc.bq_query_cost_usd, 0.0) AS app_bq_query_cost_usd
  FROM window_slices AS s
  LEFT JOIN outcome_verdicts ON s.source_region = outcome_verdicts.source_region AND s.outcome_id = outcome_verdicts.outcome_id
  LEFT JOIN trace_verdicts ON s.source_region = trace_verdicts.source_region AND s.outcome_id = trace_verdicts.outcome_id
  LEFT JOIN uncalibrated_apps
    ON s.source_region = uncalibrated_apps.source_region
    AND s.apphub_application_id = uncalibrated_apps.apphub_application_id
  LEFT JOIN `agent_eval.v_bq_query_cost_attribution` AS qc
    ON s.source_region = qc.source_region AND s.apphub_application_id = qc.apphub_application_id
)
SELECT
  j.source_region,
  j.outcome_id,
  j.apphub_application_id,
  j.source_mode,
  j.agent_name,
  j.outcome_status,
  j.is_verified,
  j.activity_time,
  j.trace_count,
  IF(
    j.slice_rank_in_outcome = 1,
    IF(j.outcome_linked_trace_count > 0, j.outcome_linked_trace_count, j.trace_count),
    0
  ) AS outcome_trace_count,
  j.span_count,
  j.input_tokens,
  j.output_tokens,
  j.thinking_tokens,
  j.slice_unpriced_spans + IF(j.slice_rank_in_outcome = 1, j.outcome_unpriced_verdict_count, 0) AS unpriced_spans,
  (j.slice_unpriced_spans > 0 OR j.outcome_unpriced_verdict_count > 0 OR j.slice_model_cost_usd IS NULL) AS has_unpriced,
  IF(
    j.slice_unpriced_spans > 0 OR j.outcome_unpriced_verdict_count > 0 OR j.slice_model_cost_usd IS NULL,
    CAST(NULL AS FLOAT64),
    j.slice_model_cost_usd
  ) AS measured_model_cost_usd,
  IF(
    j.slice_unpriced_spans > 0 OR j.outcome_unpriced_verdict_count > 0 OR j.slice_model_cost_usd IS NULL,
    CAST(NULL AS FLOAT64),
    j.slice_span_judge_cost_usd
      + GREATEST(0.0, j.outcome_verdict_cost_usd - j.outcome_span_judge_cost_usd)
        * IF(j.outcome_span_count > 0, SAFE_DIVIDE(j.span_count, j.outcome_span_count), SAFE_DIVIDE(1.0, j.outcome_slice_count))
  ) AS measured_judge_cost_usd,
  j.slice_infra_cost_usd AS estimated_infra_cost_usd,
  j.app_bq_query_cost_usd
    * IF(j.app_span_count > 0, SAFE_DIVIDE(j.span_count, j.app_span_count), SAFE_DIVIDE(1.0, j.app_slice_count))
    AS bq_query_cost_usd
FROM slices_with_verdicts AS j;

-- Thin per-(source_region, app) outcome roll-up adapter feeding `calibrated_summary.sql`.
CREATE OR REPLACE VIEW `agent_eval.v_hub_app_outcomes` AS
SELECT
  outcome_slice.source_region,
  outcome_slice.apphub_application_id AS app_id,
  COUNT(DISTINCT outcome_slice.outcome_id) AS outcome_total_count,
  IF(
    LOGICAL_OR(outcome_slice.is_verified IS NULL),
    CAST(NULL AS INT64),
    COUNT(DISTINCT IF(outcome_slice.is_verified, outcome_slice.outcome_id, NULL))
  ) AS outcome_verified_count,
  SUM(outcome_slice.outcome_trace_count) AS total_traces,
  SUM(outcome_slice.unpriced_spans) AS unpriced_spans,
  IF(
    LOGICAL_OR(outcome_slice.has_unpriced),
    CAST(NULL AS FLOAT64),
    SUM(outcome_slice.measured_model_cost_usd)
  ) AS measured_model_cost_usd,
  IF(
    LOGICAL_OR(outcome_slice.has_unpriced),
    CAST(NULL AS FLOAT64),
    SUM(outcome_slice.measured_judge_cost_usd)
  ) AS measured_judge_cost_usd,
  SUM(outcome_slice.estimated_infra_cost_usd) AS estimated_infra_cost_usd,
  IF(
    LOGICAL_OR(outcome_slice.has_unpriced),
    CAST(NULL AS FLOAT64),
    SUM(outcome_slice.measured_model_cost_usd + outcome_slice.measured_judge_cost_usd)
  ) AS measured_ai_cost_usd,
  IF(
    LOGICAL_OR(outcome_slice.has_unpriced),
    CAST(NULL AS FLOAT64),
    SUM(outcome_slice.measured_model_cost_usd + outcome_slice.measured_judge_cost_usd + outcome_slice.estimated_infra_cost_usd)
  ) AS measured_ai_and_infra_cost_usd
FROM `${OUTCOME_ROLLUP_RELATION}` AS outcome_slice
GROUP BY 1, 2;
