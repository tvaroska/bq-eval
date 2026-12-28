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
    e.rubric_version,
    e.judge_model,
    e.judge_model_snapshot_id,
    e.judge_prompt_sha256,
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
  SELECT
    source_region,
    apphub_application_id,
    rubric_id,
    calibrated_judge_model_snapshot_id,
    calibrated_judge_prompt_sha256,
    calibrated_rubric_version
  FROM `${STEP3_CALIBRATION_STATUS_RELATION}`
  WHERE calibration_status = 'CALIBRATED'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_region, apphub_application_id, rubric_id
    ORDER BY
      IF(calibrated_judge_model_snapshot_id IS NOT NULL, 0, 1) ASC,
      COALESCE(calibrated_judge_model_snapshot_id, '') DESC
  ) = 1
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
  -- Bind verification to each run's exact judge snapshot, prompt digest, and rubric version (`A-1`).
  IF(
    MAX(IF(cj.rubric_id IS NOT NULL, 1, 0)) = 1
      AND COUNTIF(NOT e.is_synthetic AND e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL) > 0
      AND COUNTIF(
        NOT e.is_synthetic
        AND e.judge_status = 'SCORED'
        AND e.binary_pass IS NOT NULL
        AND NOT COALESCE(
          cj.calibrated_judge_model_snapshot_id IS NOT NULL
          AND cj.calibrated_judge_prompt_sha256 IS NOT NULL
          AND cj.calibrated_rubric_version IS NOT NULL
          AND NULLIF(TRIM(e.judge_model_snapshot_id), '') = cj.calibrated_judge_model_snapshot_id
          AND NULLIF(TRIM(e.judge_prompt_sha256), '') = cj.calibrated_judge_prompt_sha256
          AND NULLIF(TRIM(e.rubric_version), '') = cj.calibrated_rubric_version,
          FALSE
        )
      ) = 0,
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

-- Paired policy NFR and CPVO gate: joins `${STEP3_CALIBRATION_STATUS_RELATION}` so calibrated
-- `ZERO_VERIFIED_OUTCOMES` (`0`) regressions stay distinct from `UNCALIBRATED` (`NULL`).
CREATE OR REPLACE VIEW `agent_eval.v_step3_policy_nfr_gate` AS
WITH cal_status AS (
  SELECT
    source_region,
    apphub_application_id,
    rubric_id,
    calibration_status,
    (calibration_status = 'CALIBRATED') AS is_calibrated,
    calibrated_judge_model_snapshot_id,
    calibrated_judge_prompt_sha256,
    calibrated_rubric_version
  FROM `${STEP3_CALIBRATION_STATUS_RELATION}`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_region, apphub_application_id, rubric_id
    ORDER BY IF(calibration_status = 'CALIBRATED', 1, 0) ASC, calibration_status ASC
  ) = 1
),
paired_agg AS (
  SELECT
    p.source_region,
    p.apphub_application_id,
    p.rubric_id,
    p.baseline_run_id,
    p.candidate_run_id,
    COALESCE(MAX(cs.calibration_status), 'UNCALIBRATED') AS raw_calibration_status,
    COALESCE(
      LOGICAL_AND(
        COALESCE(
          COALESCE(cs.is_calibrated, FALSE)
          AND cs.calibrated_judge_model_snapshot_id IS NOT NULL
          AND cs.calibrated_judge_prompt_sha256 IS NOT NULL
          AND cs.calibrated_rubric_version IS NOT NULL
          AND NULLIF(TRIM(p.baseline_judge_model_snapshot_id), '') = cs.calibrated_judge_model_snapshot_id
          AND NULLIF(TRIM(p.baseline_judge_prompt_sha256), '') = cs.calibrated_judge_prompt_sha256
          AND NULLIF(TRIM(p.baseline_rubric_version), '') = cs.calibrated_rubric_version,
          FALSE
        )
      ),
      FALSE
    ) AS baseline_is_calibrated,
    (
      COUNTIF(NOT p.candidate_missing_or_unscored) > 0
      AND COUNTIF(p.candidate_missing_or_unscored) = 0
      AND COALESCE(
        LOGICAL_AND(
          COALESCE(
            p.candidate_missing_or_unscored
            OR (
              COALESCE(cs.is_calibrated, FALSE)
              AND cs.calibrated_judge_model_snapshot_id IS NOT NULL
              AND cs.calibrated_judge_prompt_sha256 IS NOT NULL
              AND cs.calibrated_rubric_version IS NOT NULL
              AND NULLIF(TRIM(p.candidate_judge_model_snapshot_id), '') = cs.calibrated_judge_model_snapshot_id
              AND NULLIF(TRIM(p.candidate_judge_prompt_sha256), '') = cs.calibrated_judge_prompt_sha256
              AND NULLIF(TRIM(p.candidate_rubric_version), '') = cs.calibrated_rubric_version
            ),
            FALSE
          )
        ),
        FALSE
      )
    ) AS candidate_is_calibrated,
    COUNTIF(NOT p.candidate_missing_or_unscored) AS paired_traces,
    COUNT(*) AS baseline_total_traces,
    COUNTIF(p.candidate_missing_or_unscored) AS missing_or_unscored_candidates,
    COUNTIF(p.baseline_pass) AS baseline_passing_traces,
    COUNTIF(COALESCE(p.baseline_rule0_pass, FALSE) AND p.baseline_pass) AS raw_baseline_verified_outcomes,
    COUNTIF(
      NOT p.candidate_missing_or_unscored
      AND COALESCE(p.candidate_rule0_pass, FALSE)
      AND COALESCE(p.candidate_pass, FALSE)
    ) AS raw_candidate_verified_outcomes,
    COUNTIF(p.is_negative_flip) AS total_negative_flips,
    COUNTIF(p.is_unamended_negative_flip) AS unamended_negative_flips,
    COUNTIF(p.is_negative_flip AND p.is_clause_amended) AS amended_clause_flips,
    COUNTIF(p.is_positive_flip) AS positive_flips,
    -- Fail closed when zero baseline-passing unamended pairs exist: NULL NFR and FALSE gate (`specs/open-defects.md`).
    SAFE_DIVIDE(
      COUNTIF(p.is_unamended_negative_flip),
      NULLIF(COUNTIF(p.baseline_pass AND NOT p.is_clause_amended AND NOT p.candidate_missing_or_unscored), 0)
    ) AS unamended_nfr,
    (
      COUNTIF(NOT p.candidate_missing_or_unscored) > 0
      AND COUNTIF(p.baseline_pass) > 0
      AND COUNTIF(p.baseline_pass AND NOT p.is_clause_amended AND NOT p.candidate_missing_or_unscored) > 0
      AND COUNTIF(p.is_unamended_negative_flip) = 0
      AND COUNTIF(p.candidate_missing_or_unscored) = 0
    ) AS passes_nfr_gate,
    SUM(p.agent_input_tokens) AS agent_input_tokens,
    SUM(p.agent_output_tokens) AS agent_output_tokens,
    SUM(p.agent_thinking_tokens) AS agent_thinking_tokens,
    SUM(p.agent_total_tokens) AS agent_total_tokens,
    COUNTIF(p.candidate_has_waterfall) AS candidate_waterfall_traces,
    IF(
      COUNTIF(p.candidate_has_waterfall) = 0 OR COUNTIF(p.candidate_has_waterfall AND p.span_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(COALESCE(p.span_cost_usd, 0.0))
    ) AS span_cost_usd,
    SUM(p.repeated_tool_call_count) AS repeated_tool_call_count,
    SUM(p.caller_retry_count) AS caller_retry_count,
    COUNTIF(p.hit_long_context_cliff) AS long_context_cliff_traces,
    LOGICAL_OR(p.hit_long_context_cliff) AS hit_long_context_cliff,
    SUM(p.baseline_agent_total_tokens) AS baseline_agent_total_tokens,
    COUNTIF(p.baseline_has_waterfall) AS baseline_waterfall_traces,
    IF(
      COUNTIF(p.baseline_has_waterfall) = 0 OR COUNTIF(p.baseline_has_waterfall AND p.baseline_span_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(COALESCE(p.baseline_span_cost_usd, 0.0))
    ) AS baseline_span_cost_usd,
    SUM(p.baseline_repeated_tool_call_count) AS baseline_repeated_tool_call_count,
    SUM(p.baseline_caller_retry_count) AS baseline_caller_retry_count,
    COUNTIF(p.baseline_hit_long_context_cliff) AS baseline_long_context_cliff_traces,
    COUNTIF(p.repeated_tool_call_delta IS NOT NULL) AS complete_trace_eval_pairs,
    COUNTIF(COALESCE(p.context_drift_detected, FALSE)) AS context_drift_traces,
    COALESCE(LOGICAL_AND(COALESCE(p.scaffold_parity_ok, FALSE)), FALSE) AS scaffold_parity_ok
  FROM `agent_eval.v_step3_paired_run_comparison` AS p
  LEFT JOIN cal_status AS cs
    ON p.source_region = cs.source_region
    AND p.apphub_application_id = cs.apphub_application_id
    AND p.rubric_id = cs.rubric_id
  GROUP BY
    p.source_region,
    p.apphub_application_id,
    p.rubric_id,
    p.baseline_run_id,
    p.candidate_run_id
),
with_cpvo AS (
  SELECT
    a.*,
    CASE
      WHEN a.raw_calibration_status = 'CALIBRATED'
        AND NOT a.baseline_is_calibrated
        AND NOT a.candidate_is_calibrated
        THEN 'STALE_CALIBRATION'
      ELSE a.raw_calibration_status
    END AS calibration_status,
    (a.baseline_is_calibrated AND a.candidate_is_calibrated) AS paired_is_calibrated,
    IF(a.baseline_is_calibrated, a.raw_baseline_verified_outcomes, CAST(NULL AS INT64)) AS baseline_verified_outcomes,
    IF(
      a.candidate_is_calibrated AND a.missing_or_unscored_candidates = 0,
      a.raw_candidate_verified_outcomes,
      CAST(NULL AS INT64)
    ) AS candidate_verified_outcomes,
    IF(
      a.baseline_is_calibrated
        AND a.baseline_waterfall_traces = a.baseline_total_traces
        AND a.baseline_span_cost_usd IS NOT NULL
        AND a.raw_baseline_verified_outcomes > 0,
      SAFE_DIVIDE(a.baseline_span_cost_usd, a.raw_baseline_verified_outcomes),
      CAST(NULL AS FLOAT64)
    ) AS baseline_cpvo_usd,
    IF(
      a.candidate_is_calibrated
        AND a.missing_or_unscored_candidates = 0
        AND a.candidate_waterfall_traces = a.paired_traces
        AND a.span_cost_usd IS NOT NULL
        AND a.raw_candidate_verified_outcomes > 0,
      SAFE_DIVIDE(a.span_cost_usd, a.raw_candidate_verified_outcomes),
      CAST(NULL AS FLOAT64)
    ) AS candidate_cpvo_usd
  FROM paired_agg AS a
)
SELECT
  source_region,
  apphub_application_id,
  rubric_id,
  baseline_run_id,
  candidate_run_id,
  paired_traces,
  baseline_total_traces,
  missing_or_unscored_candidates,
  baseline_passing_traces,
  total_negative_flips,
  unamended_negative_flips,
  amended_clause_flips,
  positive_flips,
  unamended_nfr,
  passes_nfr_gate,
  agent_input_tokens,
  agent_output_tokens,
  agent_thinking_tokens,
  agent_total_tokens,
  span_cost_usd,
  repeated_tool_call_count,
  caller_retry_count,
  long_context_cliff_traces,
  hit_long_context_cliff,
  baseline_agent_total_tokens,
  baseline_span_cost_usd,
  baseline_repeated_tool_call_count,
  baseline_caller_retry_count,
  baseline_long_context_cliff_traces,
  IF(
    missing_or_unscored_candidates = 0
      AND baseline_waterfall_traces = baseline_total_traces
      AND candidate_waterfall_traces = paired_traces
      AND baseline_span_cost_usd IS NOT NULL
      AND span_cost_usd IS NOT NULL,
    span_cost_usd - baseline_span_cost_usd,
    CAST(NULL AS FLOAT64)
  ) AS span_cost_delta_usd,
  IF(
    missing_or_unscored_candidates = 0
      AND baseline_waterfall_traces = baseline_total_traces
      AND candidate_waterfall_traces = paired_traces,
    caller_retry_count - baseline_caller_retry_count,
    CAST(NULL AS INT64)
  ) AS caller_retry_delta,
  IF(
    missing_or_unscored_candidates = 0
      AND complete_trace_eval_pairs = baseline_total_traces,
    repeated_tool_call_count - baseline_repeated_tool_call_count,
    CAST(NULL AS INT64)
  ) AS repeated_tool_call_delta,
  context_drift_traces,
  scaffold_parity_ok,
  calibration_status,
  baseline_verified_outcomes,
  candidate_verified_outcomes,
  baseline_cpvo_usd,
  candidate_cpvo_usd,
  IF(
    baseline_cpvo_usd IS NOT NULL AND candidate_cpvo_usd IS NOT NULL,
    candidate_cpvo_usd - baseline_cpvo_usd,
    CAST(NULL AS FLOAT64)
  ) AS cpvo_delta_usd,
  CASE
    WHEN NOT baseline_is_calibrated THEN 'UNCALIBRATED'
    WHEN baseline_verified_outcomes = 0 THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN baseline_cpvo_usd IS NOT NULL THEN 'VALID'
    ELSE 'UNPRICED'
  END AS baseline_cpvo_status,
  CASE
    WHEN NOT candidate_is_calibrated OR missing_or_unscored_candidates > 0 THEN 'UNCALIBRATED'
    WHEN candidate_verified_outcomes = 0 THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN candidate_cpvo_usd IS NOT NULL THEN 'VALID'
    ELSE 'UNPRICED'
  END AS candidate_cpvo_status,
  CASE
    WHEN NOT paired_is_calibrated OR missing_or_unscored_candidates > 0 THEN 'UNCALIBRATED'
    WHEN baseline_verified_outcomes > 0 AND candidate_verified_outcomes = 0 THEN 'REGRESSION_TO_ZERO_VERIFIED_OUTCOMES'
    WHEN baseline_verified_outcomes = 0 AND candidate_verified_outcomes = 0 THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN baseline_verified_outcomes = 0 AND candidate_verified_outcomes > 0 THEN 'RECOVERED_FROM_ZERO_VERIFIED_OUTCOMES'
    WHEN baseline_cpvo_usd IS NOT NULL AND candidate_cpvo_usd IS NOT NULL THEN 'VALID'
    ELSE 'UNPRICED'
  END AS paired_cpvo_status
FROM with_cpvo;
