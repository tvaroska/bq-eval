-- Shared Gold Region-Keyed Priced Verdicts, Rater-Agreement Bars, and SME Calibration Metrics (`ADR-049`, `ADR-054`, `ADR-055`, `ADR-056`, `ADR-057`).
-- Hand-off table DDL lives in `sql/gold/shared/handoff_ddl.sql` under `${GOLD_HANDOFF_DATASET}`;
-- Hub-only health and risk-tier views live in `sql/gold/hub/handoff_health.sql`.
-- Strict open-only boundary: zero references to `silver_restricted`, `silver_internal`,
-- `agent_eval_internal`, Bronze landing tables, restricted tenant identifiers, or judge rationale text.

-- Single authoritative risk-tiered SR 11-7 rater-agreement bar table (0 base scans; `ADR-033`, `ADR-049`, `specs/gold.md`).
-- RL-1/2 require AC2 >= 0.85 and >= 100 judged/paired SME samples; RL-3* >= 0.80 and RL-4/5 >= 0.75 (default 10; ADR-078).
-- Binary pass/fail cut-point agreement >= 0.85 prevents quadratic AC2 partial credit from masking 2-vs-3 threshold flips.
CREATE OR REPLACE VIEW `agent_eval.v_risk_tier_agreement_gates` AS
SELECT
  'RL-1' AS risk_tier,
  0.85 AS required_ac2_gate,
  100 AS min_required_samples,
  0.85 AS required_cutpoint_agreement
UNION ALL
SELECT 'RL-2', 0.85, 100, 0.85
UNION ALL
SELECT 'RL-3', 0.80, 10, 0.85
UNION ALL
SELECT 'RL-3a', 0.80, 10, 0.85
UNION ALL
SELECT 'RL-3b', 0.80, 10, 0.85
UNION ALL
SELECT 'RL-4', 0.75, 10, 0.85
UNION ALL
SELECT 'RL-5', 0.75, 10, 0.85;

CREATE OR REPLACE VIEW `agent_eval.v_eval_verdict_priced` AS
WITH deduplicated_verdicts AS (
  SELECT
    e.*,
    REGEXP_REPLACE(
      REGEXP_REPLACE(REGEXP_REPLACE(TRIM(e.judge_model), r'@.*$', ''), r'^.*/', ''),
      r'-(?:\d{3}|ga|rc|qcd|preview)$',
      ''
    ) AS judge_model_name,
    (COALESCE(e.judge_status, 'SCORED') = 'SCORED' AND e.binary_pass IS NOT NULL) AS is_scored,
    ROW_NUMBER() OVER (
      PARTITION BY
        e.source_region,
        e.trace_id,
        e.rubric_id,
        IF(
          COALESCE(e.judge_status, 'SCORED') = 'SCORED'
          AND e.binary_pass IS NOT NULL
          AND (e.ordinal_score IS NULL OR e.ordinal_score BETWEEN 1 AND 4),
          0,
          1
        )
      ORDER BY e.evaluated_at DESC, e.eval_id DESC
    ) AS recency_rank
  FROM (
    SELECT *
    FROM `agent_eval.v_eval_verdicts_text_free`
    WHERE NOT COALESCE(is_synthetic, FALSE)
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY source_region, COALESCE(eval_run_id, FORMAT_TIMESTAMP('%Y-%m-%d', evaluated_at)), trace_id, rubric_id
      ORDER BY IF(COALESCE(judge_status, 'SCORED') = 'SCORED' AND binary_pass IS NOT NULL, 0, 1) ASC, evaluated_at DESC, eval_id DESC
    ) = 1
  ) AS e
)
SELECT
  e.source_region,
  e.eval_id,
  e.eval_run_id,
  e.apphub_application_id,
  e.rubric_id,
  e.rubric_version,
  e.trace_id,
  e.outcome_id,
  e.judge_model_snapshot_id,
  e.judge_prompt_sha256,
  e.evaluated_at,
  e.ordinal_score,
  e.binary_pass,
  e.is_scored AS sc_ok,
  e.recency_rank AS lrn,
  (e.is_scored AND (e.ordinal_score IS NULL OR e.ordinal_score BETWEEN 1 AND 4) AND e.recency_rank = 1) AS s2,
  IF(
    e.judge_input_tokens IS NULL OR e.judge_output_tokens IS NULL OR (m.model_name IS NULL AND d.model_name IS NULL),
    CAST(NULL AS FLOAT64),
    IF(
      IF(m.model_name IS NOT NULL, m.long_context_threshold_tokens, d.long_context_threshold_tokens) IS NOT NULL
      AND e.judge_input_tokens > IF(m.model_name IS NOT NULL, m.long_context_threshold_tokens, d.long_context_threshold_tokens),
      ((e.judge_input_tokens / 1e6) * COALESCE(IF(m.model_name IS NOT NULL, m.long_context_input_usd_per_1m, d.long_context_input_usd_per_1m), m.input_usd_per_1m, d.input_usd_per_1m))
        + (((e.judge_output_tokens + COALESCE(e.judge_thinking_tokens, 0)) / 1e6) * COALESCE(IF(m.model_name IS NOT NULL, m.long_context_output_usd_per_1m, d.long_context_output_usd_per_1m), m.output_usd_per_1m, d.output_usd_per_1m)),
      ((e.judge_input_tokens / 1e6) * COALESCE(m.input_usd_per_1m, d.input_usd_per_1m))
        + (((e.judge_output_tokens + COALESCE(e.judge_thinking_tokens, 0)) / 1e6) * COALESCE(m.output_usd_per_1m, d.output_usd_per_1m))
    )
  ) AS jc
FROM deduplicated_verdicts AS e
LEFT JOIN `agent_eval.model_pricing_catalog` AS m
  ON e.judge_model_name = m.model_name AND e.evaluated_at >= m.effective_start AND e.evaluated_at < m.effective_end
LEFT JOIN `agent_eval.v_default_model_pricing` AS d
  ON e.judge_model_name = d.model_name
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY e.source_region, e.eval_id
  ORDER BY m.effective_start DESC, m.effective_end ASC, m.input_usd_per_1m ASC, m.output_usd_per_1m ASC
) = 1;

-- Single authoritative per-(source_region, app, rubric) SME calibration, stratum Se/Sp, Gwet AC2, and cut-point agreement view (`ADR-033`, `ADR-056`).
CREATE OR REPLACE VIEW `agent_eval.v_eval_calibration_metrics` AS
WITH rules_pass_labels AS (
  SELECT
    ${SME_LABELS_SOURCE_REGION_EXPR} AS source_region,
    apphub_application_id,
    rubric_id,
    rubric_version,
    rater_a_id,
    rater_b_id,
    sampling_stratum,
    rule0_pass,
    rater_a_score,
    rater_b_score,
    human_ordinal_score,
    human_pass,
    judge_ordinal_score,
    judge_pass,
    judge_model_snapshot_id,
    judge_prompt_sha256,
    calibration_snapshot_id,
    context_layer_sha256,
    validation_expiry_date
  FROM `${SME_LABELS_RELATION}`
  WHERE rule0_pass = TRUE
),
stratum_confusion AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    stratum,
    SAFE_DIVIDE(true_positives, NULLIF(human_pass_count, 0)) AS sensitivity,
    SAFE_DIVIDE(true_negatives, NULLIF(human_fail_count, 0)) AS specificity,
    SAFE_DIVIDE(true_positives + 1.0, human_pass_count + 2.0) AS sensitivity_adjusted,
    SAFE_DIVIDE(true_negatives + 1.0, human_fail_count + 2.0) AS specificity_adjusted,
    SAFE_DIVIDE(
      SAFE_DIVIDE(true_positives + 1.0, human_pass_count + 2.0)
        * (1.0 - SAFE_DIVIDE(true_positives + 1.0, human_pass_count + 2.0)),
      human_pass_count + 2.0
    ) AS sensitivity_variance,
    SAFE_DIVIDE(
      SAFE_DIVIDE(true_negatives + 1.0, human_fail_count + 2.0)
        * (1.0 - SAFE_DIVIDE(true_negatives + 1.0, human_fail_count + 2.0)),
      human_fail_count + 2.0
    ) AS specificity_variance,
    (
      human_pass_count >= 5
      AND human_fail_count >= 5
      -- Fail closed when Youden's J or Wilson-adjusted J' <= 1e-6 so Rogan-Gladen never divides by near-zero (`ADR-004`, `CRITICAL.md`).
      AND COALESCE(
        SAFE_DIVIDE(true_positives, NULLIF(human_pass_count, 0))
          + SAFE_DIVIDE(true_negatives, NULLIF(human_fail_count, 0))
          - 1.0,
        0.0
      ) > 1e-6
      AND (
        SAFE_DIVIDE(true_positives + 1.0, human_pass_count + 2.0)
          + SAFE_DIVIDE(true_negatives + 1.0, human_fail_count + 2.0)
          - 1.0
      ) > 1e-6
    ) AS calibration_usable
  FROM (
    SELECT
      source_region,
      apphub_application_id AS app_id,
      rubric_id,
      CASE
        WHEN sampling_stratum IN ('ERROR_OR_SLA_TAIL', 'LOOP_OR_ERROR_TAIL', 'HEALTHY_SLOW') THEN 'T'
        WHEN sampling_stratum IN ('HEALTHY_POPULATION', 'HEALTHY', 'FULL_POPULATION')
          OR STARTS_WITH(COALESCE(sampling_stratum, ''), 'CANARY_') THEN 'H'
      END AS stratum,
      COUNTIF(human_pass AND judge_pass) AS true_positives,
      COUNTIF(NOT human_pass AND NOT judge_pass) AS true_negatives,
      COUNTIF(human_pass) AS human_pass_count,
      COUNTIF(NOT human_pass) AS human_fail_count
    FROM rules_pass_labels
    WHERE sampling_stratum IS NOT NULL
      AND human_pass IS NOT NULL
      AND judge_pass IS NOT NULL
    GROUP BY 1, 2, 3, 4
  )
  WHERE stratum IS NOT NULL
),
stratum_metrics AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    MAX(IF(stratum = 'H', sensitivity, NULL)) AS healthy_sensitivity,
    MAX(IF(stratum = 'H', specificity, NULL)) AS healthy_specificity,
    MAX(IF(stratum = 'H', sensitivity_adjusted, NULL)) AS healthy_sensitivity_adjusted,
    MAX(IF(stratum = 'H', specificity_adjusted, NULL)) AS healthy_specificity_adjusted,
    MAX(IF(stratum = 'H', sensitivity_variance, NULL)) AS healthy_sensitivity_variance,
    MAX(IF(stratum = 'H', specificity_variance, NULL)) AS healthy_specificity_variance,
    LOGICAL_OR(stratum = 'H' AND calibration_usable) AS healthy_calibration_usable,
    MAX(IF(stratum = 'T', sensitivity, NULL)) AS tail_sensitivity,
    MAX(IF(stratum = 'T', specificity, NULL)) AS tail_specificity,
    MAX(IF(stratum = 'T', sensitivity_adjusted, NULL)) AS tail_sensitivity_adjusted,
    MAX(IF(stratum = 'T', specificity_adjusted, NULL)) AS tail_specificity_adjusted,
    MAX(IF(stratum = 'T', sensitivity_variance, NULL)) AS tail_sensitivity_variance,
    MAX(IF(stratum = 'T', specificity_variance, NULL)) AS tail_specificity_variance,
    LOGICAL_OR(stratum = 'T' AND calibration_usable) AS tail_calibration_usable
  FROM stratum_confusion
  GROUP BY 1, 2, 3
),
judge_vs_sme_agreement AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    pair_count,
    binary_cutpoint_agreement,
    observed_agreement,
    (26.0 / 27.0) * (
      score_1_share * (1.0 - score_1_share)
      + score_2_share * (1.0 - score_2_share)
      + score_3_share * (1.0 - score_3_share)
      + score_4_share * (1.0 - score_4_share)
    ) AS chance_agreement
  FROM (
    SELECT
      s.source_region,
      s.apphub_application_id AS app_id,
      s.rubric_id,
      COUNT(*) AS pair_count,
      AVG(
        IF(
          -- Canonical 4-point ordinal scale defaults to >= 3 as passing (`CRITICAL.md`, `specs/gold.md`).
          (s.human_ordinal_score >= COALESCE(r.passing_score, 3)) = (s.judge_ordinal_score >= COALESCE(r.passing_score, 3)),
          1.0,
          0.0
        )
      ) AS binary_cutpoint_agreement,
      AVG(1.0 - POW(CAST(s.human_ordinal_score - s.judge_ordinal_score AS FLOAT64) / 3.0, 2)) AS observed_agreement,
      AVG(IF(s.human_ordinal_score = 1, 0.5, 0.0) + IF(s.judge_ordinal_score = 1, 0.5, 0.0)) AS score_1_share,
      AVG(IF(s.human_ordinal_score = 2, 0.5, 0.0) + IF(s.judge_ordinal_score = 2, 0.5, 0.0)) AS score_2_share,
      AVG(IF(s.human_ordinal_score = 3, 0.5, 0.0) + IF(s.judge_ordinal_score = 3, 0.5, 0.0)) AS score_3_share,
      AVG(IF(s.human_ordinal_score = 4, 0.5, 0.0) + IF(s.judge_ordinal_score = 4, 0.5, 0.0)) AS score_4_share
    FROM rules_pass_labels AS s
    LEFT JOIN `agent_eval.rubrics` AS r ON s.rubric_id = r.rubric_id
    WHERE s.human_ordinal_score BETWEEN 1 AND 4
      AND s.judge_ordinal_score BETWEEN 1 AND 4
    GROUP BY 1, 2, 3
  )
),
sme_vs_sme_agreement AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    pair_count,
    observed_agreement,
    (26.0 / 27.0) * (
      score_1_share * (1.0 - score_1_share)
      + score_2_share * (1.0 - score_2_share)
      + score_3_share * (1.0 - score_3_share)
      + score_4_share * (1.0 - score_4_share)
    ) AS chance_agreement
  FROM (
    SELECT
      source_region,
      apphub_application_id AS app_id,
      rubric_id,
      COUNT(*) AS pair_count,
      AVG(1.0 - POW(CAST(rater_a_score - rater_b_score AS FLOAT64) / 3.0, 2)) AS observed_agreement,
      AVG(IF(rater_a_score = 1, 0.5, 0.0) + IF(rater_b_score = 1, 0.5, 0.0)) AS score_1_share,
      AVG(IF(rater_a_score = 2, 0.5, 0.0) + IF(rater_b_score = 2, 0.5, 0.0)) AS score_2_share,
      AVG(IF(rater_a_score = 3, 0.5, 0.0) + IF(rater_b_score = 3, 0.5, 0.0)) AS score_3_share,
      AVG(IF(rater_a_score = 4, 0.5, 0.0) + IF(rater_b_score = 4, 0.5, 0.0)) AS score_4_share
    FROM rules_pass_labels
    WHERE rater_a_score BETWEEN 1 AND 4
      AND rater_b_score BETWEEN 1 AND 4
      AND NULLIF(TRIM(rater_a_id), '') IS NOT NULL
      AND NULLIF(TRIM(rater_b_id), '') IS NOT NULL
      AND LOWER(TRIM(rater_a_id)) != LOWER(TRIM(rater_b_id))
    GROUP BY 1, 2, 3
  )
),
confusion AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    true_positives,
    false_negatives,
    true_negatives,
    false_positives,
    SAFE_DIVIDE(true_positives, NULLIF(true_positives + false_negatives, 0)) AS sensitivity,
    SAFE_DIVIDE(true_negatives, NULLIF(true_negatives + false_positives, 0)) AS specificity,
    earliest_validation_expiry_date,
    calibrated_judge_model_snapshot_id,
    calibrated_judge_prompt_sha256,
    calibrated_rubric_version,
    calibrated_context_layer_sha256,
    sme_context_invalid,
    sme_row_count,
    sme_provenance_invalid,
    has_missing_sme_expiry
  FROM (
    SELECT
      source_region,
      apphub_application_id AS app_id,
      rubric_id,
      COUNTIF(has_both_labels AND human_pass AND judge_pass) AS true_positives,
      COUNTIF(has_both_labels AND human_pass AND NOT judge_pass) AS false_negatives,
      COUNTIF(has_both_labels AND NOT human_pass AND NOT judge_pass) AS true_negatives,
      COUNTIF(has_both_labels AND NOT human_pass AND judge_pass) AS false_positives,
      MIN(validation_expiry_date) AS earliest_validation_expiry_date,
      MAX(NULLIF(TRIM(judge_model_snapshot_id), '')) AS calibrated_judge_model_snapshot_id,
      MAX(NULLIF(TRIM(judge_prompt_sha256), '')) AS calibrated_judge_prompt_sha256,
      MAX(NULLIF(TRIM(rubric_version), '')) AS calibrated_rubric_version,
      MAX(NULLIF(TRIM(context_layer_sha256), '')) AS calibrated_context_layer_sha256,
      (
        COUNT(DISTINCT NULLIF(TRIM(context_layer_sha256), '')) > 1
        OR (
          COUNTIF(NULLIF(TRIM(context_layer_sha256), '') IS NOT NULL) > 0
          AND COUNTIF(NULLIF(TRIM(context_layer_sha256), '') IS NULL) > 0
        )
      ) AS sme_context_invalid,
      COUNT(*) AS sme_row_count,
      (
        COUNTIF(NULLIF(TRIM(judge_model_snapshot_id), '') IS NULL) > 0
        OR COUNTIF(NULLIF(TRIM(judge_prompt_sha256), '') IS NULL) > 0
        OR COUNTIF(NULLIF(TRIM(rubric_version), '') IS NULL) > 0
        OR COUNTIF(NULLIF(TRIM(calibration_snapshot_id), '') IS NULL) > 0
        OR COUNT(DISTINCT NULLIF(TRIM(judge_model_snapshot_id), '')) != 1
        OR COUNT(DISTINCT NULLIF(TRIM(judge_prompt_sha256), '')) != 1
        OR COUNT(DISTINCT NULLIF(TRIM(rubric_version), '')) != 1
        OR COUNT(DISTINCT NULLIF(TRIM(calibration_snapshot_id), '')) != 1
      ) AS sme_provenance_invalid,
      (COUNTIF(validation_expiry_date IS NULL) > 0) AS has_missing_sme_expiry
    FROM (
      SELECT *, (human_pass IS NOT NULL AND judge_pass IS NOT NULL) AS has_both_labels
      FROM rules_pass_labels
    )
    GROUP BY 1, 2, 3
  )
)
SELECT
  cm.source_region,
  cm.app_id,
  cm.rubric_id,
  cm.true_positives AS tp,
  cm.false_negatives AS fn,
  cm.true_negatives AS tn,
  cm.false_positives AS fp,
  cm.sensitivity AS tpr,
  cm.specificity AS tnr,
  (cm.sensitivity + cm.specificity - 1.0) AS yj,
  cm.earliest_validation_expiry_date AS mexp,
  cm.calibrated_judge_model_snapshot_id AS ssn,
  cm.calibrated_judge_prompt_sha256 AS sps,
  cm.calibrated_rubric_version AS srv,
  COALESCE(o.pair_count, 0) AS opairs,
  o.binary_cutpoint_agreement AS bca,
  COALESCE(d.pair_count, 0) AS dpairs,
  CASE
    WHEN COALESCE(o.pair_count, 0) = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(1.0 - o.chance_agreement) < 1e-12 THEN 1.0
    ELSE SAFE_DIVIDE(o.observed_agreement - o.chance_agreement, 1.0 - o.chance_agreement)
  END AS gac2,
  CASE
    WHEN COALESCE(d.pair_count, 0) = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(1.0 - d.chance_agreement) < 1e-12 THEN 1.0
    ELSE SAFE_DIVIDE(d.observed_agreement - d.chance_agreement, 1.0 - d.chance_agreement)
  END AS sac2,
  p.healthy_sensitivity AS htpr,
  p.healthy_specificity AS htnr,
  p.healthy_sensitivity_adjusted AS hse_a,
  p.healthy_specificity_adjusted AS hsp_a,
  p.healthy_sensitivity_variance AS hv_se,
  p.healthy_specificity_variance AS hv_sp,
  COALESCE(p.healthy_calibration_usable, FALSE) AS hok,
  p.tail_sensitivity AS ttpr,
  p.tail_specificity AS ttnr,
  p.tail_sensitivity_adjusted AS tse_a,
  p.tail_specificity_adjusted AS tsp_a,
  p.tail_sensitivity_variance AS tv_se,
  p.tail_specificity_variance AS tv_sp,
  COALESCE(p.tail_calibration_usable, FALSE) AS tok,
  cm.sme_row_count AS srows,
  cm.sme_provenance_invalid AS sbad,
  cm.has_missing_sme_expiry AS smexp,
  cm.calibrated_context_layer_sha256 AS sctx,
  cm.sme_context_invalid AS sctx_bad
FROM confusion AS cm
LEFT JOIN judge_vs_sme_agreement AS o ON cm.source_region = o.source_region AND cm.app_id = o.app_id AND cm.rubric_id = o.rubric_id
LEFT JOIN sme_vs_sme_agreement AS d ON cm.source_region = d.source_region AND cm.app_id = d.app_id AND cm.rubric_id = d.rubric_id
LEFT JOIN stratum_metrics AS p ON cm.source_region = p.source_region AND cm.app_id = p.app_id AND cm.rubric_id = p.rubric_id;
