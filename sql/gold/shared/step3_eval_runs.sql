-- Gold Step 3: Calibrated Eval Runs View (`ADR-048`, `ADR-049`, `ADR-065`, `ADR-073`).
-- Lives after `calibration_status.sql` so `verified_outcome_rate` fails closed to NULL unless
-- `(source_region, apphub_application_id, rubric_id)` has `calibration_status = 'CALIBRATED'`.

CREATE OR REPLACE VIEW `agent_eval.v_step3_eval_runs` AS
WITH normalized_results AS (
  SELECT
    e.source_region,
    e.eval_id,
    COALESCE(e.eval_run_id, FORMAT_TIMESTAMP('%Y-%m-%d', e.evaluated_at)) AS eval_run_id,
    e.trace_id,
    e.apphub_application_id,
    e.rubric_id,
    e.judge_model,
    e.sampling_stratum,
    e.rule0_pass,
    e.binary_pass,
    COALESCE(e.judge_status, IF(e.binary_pass IS NULL, 'REJECTED', 'SCORED')) AS judge_status,
    COALESCE(e.is_synthetic, FALSE) AS is_synthetic,
    e.evaluated_at
  FROM `agent_eval.v_eval_verdicts_text_free` AS e
),
deduped_results AS (
  SELECT *
  FROM normalized_results
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_region, eval_run_id, trace_id, rubric_id, is_synthetic
    ORDER BY IF(judge_status = 'SCORED', 0, 1) ASC, evaluated_at DESC, eval_id DESC
  ) = 1
),
calibrated_judges AS (
  SELECT source_region, apphub_application_id, rubric_id
  FROM `${STEP3_CALIBRATION_STATUS_RELATION}`
  WHERE calibration_status = 'CALIBRATED'
  GROUP BY 1, 2, 3
)
SELECT
  e.source_region,
  e.eval_run_id,
  e.apphub_application_id,
  e.rubric_id,
  e.judge_model,
  e.sampling_stratum,
  COUNTIF(NOT e.is_synthetic AND e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL) AS evaluated_traces,
  COUNTIF(NOT e.is_synthetic AND (e.judge_status != 'SCORED' OR e.binary_pass IS NULL)) AS rejected_traces,
  COUNTIF(e.is_synthetic) AS synthetic_traces,
  AVG(CASE WHEN NOT e.is_synthetic AND e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL THEN IF(e.rule0_pass, 1.0, 0.0) END) AS step1_pass_rate,
  AVG(CASE WHEN NOT e.is_synthetic AND e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL THEN IF(e.binary_pass, 1.0, 0.0) END) AS rubric_pass_rate,
  IF(
    MAX(IF(cj.rubric_id IS NOT NULL, 1, 0)) = 1,
    AVG(CASE WHEN NOT e.is_synthetic AND e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL THEN IF(e.rule0_pass AND e.binary_pass, 1.0, 0.0) END),
    CAST(NULL AS FLOAT64)
  ) AS verified_outcome_rate,
  MIN(e.evaluated_at) AS started_at,
  MAX(e.evaluated_at) AS completed_at
FROM deduped_results AS e
LEFT JOIN calibrated_judges AS cj
  ON e.source_region = cj.source_region
  AND e.apphub_application_id = cj.apphub_application_id
  AND e.rubric_id = cj.rubric_id
GROUP BY
  e.source_region,
  e.eval_run_id,
  e.apphub_application_id,
  e.rubric_id,
  e.judge_model,
  e.sampling_stratum;
