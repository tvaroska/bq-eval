-- Calibration status of the judge per (source_region, application, rubric), with the trace, verdict and
-- spend aggregates computed in the same pass (`ADR-033`, `ADR-048`, `ADR-054`, `ADR-056`).
-- Template: rendered once per summary binding (live, regional staged, hub). It reads traces, priced verdicts,
-- review labels and the application registry, and nothing that depends on outcomes, so the outcome roll-up
-- and the views over it can read the status without a cycle.
-- Scans `${SUMMARY_TRACES_RELATION}` exactly once (linear chain, zero CTE fan-out) while suppressing known
-- out-of-window verdicts and failing closed on true orphan verdicts.

CREATE OR REPLACE VIEW `agent_eval.v_hub_judge_calibration_status` AS
WITH ci_constants AS (
  -- Standard normal 95% two-sided quantile z, z^2, and z^2/2 for joint 95% Rogan-Gladen CIs (`ADR-004`, `ADR-033`, `specs/gold.md`).
  SELECT
    1.959963984540054 AS z_95,
    3.841458820694124 AS z_95_sq,
    1.920729410347062 AS half_z_95_sq
),
window_verdicts AS (
  SELECT
    source_region,
    eval_id,
    apphub_application_id,
    rubric_id,
    rubric_version,
    trace_id,
    evaluated_at,
    ordinal_score,
    binary_pass,
    judge_model_snapshot_id,
    judge_prompt_sha256,
    sc_ok AS is_scored,
    jc AS judge_cost_usd
  FROM `${SUMMARY_VERDICTS_RELATION}`
  WHERE evaluated_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
),
latest_verdicts AS (
  SELECT
    source_region,
    apphub_application_id AS app_id,
    rubric_id,
    trace_id,
    binary_pass,
    judge_model_snapshot_id,
    judge_prompt_sha256,
    rubric_version,
    (is_scored AND (ordinal_score IS NULL OR ordinal_score BETWEEN 1 AND 4)) AS is_valid_scored
  FROM window_verdicts
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_region, apphub_application_id, trace_id, rubric_id
    ORDER BY evaluated_at DESC, eval_id DESC
  ) = 1
),
verdict_cost_per_trace AS (
  SELECT
    source_region,
    trace_id,
    MAX(apphub_application_id) AS verdict_app_id,
    COUNTIF(judge_cost_usd IS NULL) AS unpriced_verdict_count,
    SUM(COALESCE(judge_cost_usd, 0.0)) AS verdict_cost_usd,
    TRUE AS has_verdict
  FROM window_verdicts
  GROUP BY 1, 2
),
app_rubrics AS (
  SELECT DISTINCT source_region, apphub_application_id AS app_id, rubric_id
  FROM window_verdicts
  WHERE is_scored
),
window_traces AS (
  SELECT
    src.*,
    SUM(src.unpriced_verdict_count) OVER (PARTITION BY src.source_region, src.app_id) AS app_unpriced_verdict_count,
    SUM(src.verdict_cost_usd) OVER (PARTITION BY src.source_region, src.app_id) AS app_verdict_cost_usd,
    MAX(IF(src.has_verdict, 1, 0)) OVER (PARTITION BY src.source_region, src.app_id) AS app_has_verdict_flag
  FROM (
    SELECT
      COALESCE(t.source_region, vp.source_region) AS source_region,
      COALESCE(t.trace_id, vp.trace_id) AS trace_id,
      (t.trace_id IS NOT NULL) AS has_trace,
      (
        t.trace_id IS NOT NULL
        AND t.trace_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
        AND t.trace_start_time < CURRENT_TIMESTAMP()
      ) AS in_window,
      COALESCE(t.apphub_application_id, vp.verdict_app_id) AS app_id,
      t.effective_risk_tier,
      t.trace_latency_ms,
      t.tool_error_count,
      t.rule0_pass,
      t.primary_traffic_type IN ('production_inference', 'conflict_escalation') AS is_production,
      (
        t.primary_traffic_type IN ('production_inference', 'conflict_escalation')
        AND COALESCE(t.rule0_pass, FALSE)
      ) AS production_rules_pass,
      (COALESCE(t.is_loop_or_error_tail, FALSE) OR COALESCE(t.is_healthy_slow_tail, FALSE)) AS is_tail,
      CASE
        WHEN COALESCE(t.sampling_mode, 'full') = 'full' THEN 1.0
        WHEN t.scaled_trace_weight IS NOT NULL THEN t.scaled_trace_weight
        WHEN t.sampling_probability IS NOT NULL AND t.sampling_probability > 0.0
          THEN SAFE_DIVIDE(1.0, t.sampling_probability)
        ELSE CAST(NULL AS FLOAT64)
      END AS sampling_weight,
      t.weighted_burndown_tokens,
      t.production_inference_usd,
      t.conflict_escalation_usd,
      t.agent_gym_eval_usd,
      t.span_autorater_judge_usd,
      t.optimize_usd,
      t.unclassified_usd,
      t.unpriced_spans,
      t.cache_hit_ratio,
      t.context_layer_sha256,
      t.has_trace_payload,
      t.empty_prior_history,
      t.payload_read_incomplete,
      t.previous_interaction_id,
      t.prior_turn_matched,
      COALESCE(vp.unpriced_verdict_count, 0) AS unpriced_verdict_count,
      COALESCE(vp.verdict_cost_usd, 0.0) AS verdict_cost_usd,
      COALESCE(vp.has_verdict, FALSE) AS has_verdict
    FROM `${SUMMARY_TRACES_RELATION}` AS t
    FULL OUTER JOIN verdict_cost_per_trace AS vp
      ON t.source_region = vp.source_region
      AND t.trace_id = vp.trace_id
    WHERE t.trace_id IS NULL
      OR (
        t.trace_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
        AND t.trace_start_time < CURRENT_TIMESTAMP()
      )
  ) AS src
),
app_rubric_counts AS (
  SELECT
    s.source_region,
    s.app_id,
    ar.rubric_id AS judged_rubric_id,
    MIN(IF(s.in_window, s.effective_risk_tier, NULL)) AS trace_risk_tier,
    COUNTIF(s.in_window) AS total_traces,
    COUNTIF(s.in_window AND s.is_production) AS production_traces,
    COUNTIF(s.in_window AND s.production_rules_pass) AS production_rules_pass_traces,
    COUNTIF(s.in_window AND s.production_rules_pass AND s.sampling_weight IS NULL) AS missing_weight_count,
    COUNTIF(
      s.in_window
      AND s.production_rules_pass
      AND s.has_trace_payload
      AND (
        s.payload_read_incomplete
        OR (s.previous_interaction_id IS NOT NULL AND s.empty_prior_history AND NOT s.prior_turn_matched)
      )
    ) AS missing_session_context_count,
    COUNTIF(s.in_window AND s.production_rules_pass AND s.is_tail) AS tail_population_count,
    COUNTIF(s.in_window AND s.production_rules_pass AND NOT s.is_tail) AS healthy_population_count,
    SUM(IF(s.in_window AND s.production_rules_pass AND s.is_tail, COALESCE(s.sampling_weight, 0.0), 0.0)) AS tail_weight,
    SUM(IF(s.in_window AND s.production_rules_pass AND NOT s.is_tail, COALESCE(s.sampling_weight, 0.0), 0.0)) AS healthy_weight,
    COUNTIF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND s.is_tail) AS tail_judged_count,
    SAFE_DIVIDE(
      SUM(
        CASE
          WHEN s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND s.is_tail
            THEN s.sampling_weight * IF(verdict.binary_pass, 1.0, 0.0)
        END
      ),
      NULLIF(
        SUM(
          CASE
            WHEN s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND s.is_tail
              THEN s.sampling_weight
          END
        ),
        0.0
      )
    ) AS tail_pass_rate,
    COUNTIF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND NOT s.is_tail) AS healthy_judged_count,
    SAFE_DIVIDE(
      SUM(
        CASE
          WHEN s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND NOT s.is_tail
            THEN s.sampling_weight * IF(verdict.binary_pass, 1.0, 0.0)
        END
      ),
      NULLIF(
        SUM(
          CASE
            WHEN s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND NOT s.is_tail
              THEN s.sampling_weight
          END
        ),
        0.0
      )
    ) AS healthy_pass_rate,
    COUNTIF(s.in_window AND verdict.is_valid_scored) AS matched_verdict_count,
    COUNTIF(NOT s.has_trace AND verdict.is_valid_scored) AS orphan_verdict_count,
    COUNTIF(
      s.in_window
      AND s.production_rules_pass
      AND verdict.trace_id IS NOT NULL
      AND NOT verdict.is_valid_scored
    ) AS rejected_verdict_count,
    AVG(IF(s.in_window, IF(s.rule0_pass, 1.0, 0.0), NULL)) AS rule0_pass_rate,
    AVG(IF(s.in_window, IF(s.tool_error_count = 0, 1.0, 0.0), NULL)) AS tool_success_rate,
    MAX(IF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored, NULLIF(TRIM(verdict.judge_model_snapshot_id), ''), NULL)) AS verdict_judge_model_snapshot_id,
    MAX(IF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored, NULLIF(TRIM(verdict.judge_prompt_sha256), ''), NULL)) AS verdict_judge_prompt_sha256,
    MAX(IF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored, NULLIF(TRIM(verdict.rubric_version), ''), NULL)) AS verdict_rubric_version,
    COUNTIF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND NULLIF(TRIM(verdict.judge_model_snapshot_id), '') IS NULL) AS missing_verdict_snapshot_count,
    COUNTIF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND NULLIF(TRIM(verdict.judge_prompt_sha256), '') IS NULL) AS missing_verdict_prompt_count,
    COUNTIF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored AND NULLIF(TRIM(verdict.rubric_version), '') IS NULL) AS missing_verdict_rubric_ver_count,
    COUNT(DISTINCT IF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored, NULLIF(TRIM(verdict.judge_model_snapshot_id), ''), NULL)) AS distinct_verdict_snapshot_count,
    COUNT(DISTINCT IF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored, NULLIF(TRIM(verdict.judge_prompt_sha256), ''), NULL)) AS distinct_verdict_prompt_count,
    COUNT(DISTINCT IF(s.in_window AND s.production_rules_pass AND verdict.is_valid_scored, NULLIF(TRIM(verdict.rubric_version), ''), NULL)) AS distinct_verdict_rubric_ver_count,
    MAX(IF(s.in_window AND s.production_rules_pass, NULLIF(TRIM(s.context_layer_sha256), ''), NULL)) AS trace_context_layer_sha256,
    COUNTIF(s.in_window AND s.production_rules_pass AND NULLIF(TRIM(s.context_layer_sha256), '') IS NOT NULL) AS nonnull_trace_context_count,
    COUNTIF(s.in_window AND s.production_rules_pass AND NULLIF(TRIM(s.context_layer_sha256), '') IS NULL) AS null_trace_context_count,
    COUNT(DISTINCT IF(s.in_window AND s.production_rules_pass, NULLIF(TRIM(s.context_layer_sha256), ''), NULL)) AS distinct_trace_context_count,
    APPROX_QUANTILES(IF(s.in_window, s.trace_latency_ms, NULL), 100)[OFFSET(95)] AS p95_latency_ms,
    COALESCE(AVG(IF(s.in_window, s.cache_hit_ratio, NULL)), 0.0) AS avg_cache_hit_ratio,
    SUM(IF(s.in_window, COALESCE(s.weighted_burndown_tokens, 0.0), 0.0)) AS total_weighted_burndown_tokens,
    SUM(IF(s.in_window, COALESCE(s.unpriced_spans, 0), 0)) AS trace_unpriced_spans,
    IF(
      COUNTIF(s.in_window AND s.production_inference_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(IF(s.in_window, s.production_inference_usd, 0.0))
    ) AS production_inference_usd,
    IF(
      COUNTIF(s.in_window AND s.conflict_escalation_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(IF(s.in_window, s.conflict_escalation_usd, 0.0))
    ) AS conflict_escalation_usd,
    IF(
      COUNTIF(s.in_window AND s.agent_gym_eval_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(IF(s.in_window, s.agent_gym_eval_usd, 0.0))
    ) AS agent_gym_eval_usd,
    IF(
      COUNTIF(s.in_window AND s.span_autorater_judge_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(IF(s.in_window, s.span_autorater_judge_usd, 0.0))
    ) AS span_autorater_judge_usd,
    IF(
      COUNTIF(s.in_window AND s.optimize_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(IF(s.in_window, s.optimize_usd, 0.0))
    ) AS optimize_usd,
    IF(
      COUNTIF(s.in_window AND s.unclassified_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(IF(s.in_window, s.unclassified_usd, 0.0))
    ) AS unclassified_usd,
    MAX(s.app_unpriced_verdict_count) AS app_unpriced_verdict_count,
    IF(MAX(s.app_unpriced_verdict_count) > 0, CAST(NULL AS FLOAT64), MAX(s.app_verdict_cost_usd)) AS app_verdict_cost_if_priced_usd,
    MAX(s.app_has_verdict_flag) = 1 AS app_has_verdict
  FROM window_traces AS s
  LEFT JOIN app_rubrics AS ar
    ON s.source_region = ar.source_region
    AND s.app_id = ar.app_id
  LEFT JOIN latest_verdicts AS verdict
    ON ar.rubric_id IS NOT NULL
    AND s.source_region = verdict.source_region
    AND s.app_id = verdict.app_id
    AND s.trace_id = verdict.trace_id
    AND ar.rubric_id = verdict.rubric_id
  GROUP BY 1, 2, 3
),
app_rubric_rows AS (
  SELECT
    r.*,
    IF(r.matched_verdict_count + r.orphan_verdict_count > 0, r.judged_rubric_id, CAST(NULL AS STRING)) AS active_rubric_id,
    IF(r.matched_verdict_count + r.orphan_verdict_count > 0, r.judged_rubric_id, 'groundedness_4pt_v1') AS rubric_id,
    MAX(IF(r.matched_verdict_count + r.orphan_verdict_count > 0, 1, 0))
      OVER (PARTITION BY r.source_region, r.app_id) AS app_has_active_rubric,
    ROW_NUMBER() OVER (PARTITION BY r.source_region, r.app_id ORDER BY COALESCE(r.judged_rubric_id, '')) AS app_row_number
  FROM app_rubric_counts AS r
  WHERE r.total_traces > 0
),
with_calibration_metrics AS (
  SELECT
    m.*,
    ci.z_95,
    ci.z_95_sq,
    (m.tail_judged_count + m.healthy_judged_count) AS judged_samples,
    IF(
      m.active_rubric_id IS NULL,
      FALSE,
      m.missing_weight_count > 0
      OR (m.tail_judged_count + m.healthy_judged_count) = 0
      OR (m.healthy_population_count = 0 AND m.tail_population_count = 0)
      OR (m.healthy_population_count > 0 AND (m.healthy_judged_count = 0 OR m.healthy_judged_count > m.healthy_population_count))
      OR (m.tail_population_count > 0 AND (m.tail_judged_count = 0 OR m.tail_judged_count > m.tail_population_count))
      OR (m.healthy_population_count = 0 AND m.healthy_judged_count > 0)
      OR (m.tail_population_count = 0 AND m.tail_judged_count > 0)
      OR m.orphan_verdict_count > 0
    ) AS has_incomplete_strata,
    SAFE_DIVIDE(m.healthy_weight, NULLIF(m.healthy_weight + m.tail_weight, 0.0)) AS healthy_weight_share,
    SAFE_DIVIDE(m.tail_weight, NULLIF(m.healthy_weight + m.tail_weight, 0.0)) AS tail_weight_share,
    SAFE_DIVIDE(
      m.healthy_pass_rate * m.healthy_judged_count + ci.half_z_95_sq,
      m.healthy_judged_count + ci.z_95_sq
    ) AS healthy_pass_rate_adjusted,
    SAFE_DIVIDE(
      m.tail_pass_rate * m.tail_judged_count + ci.half_z_95_sq,
      m.tail_judged_count + ci.z_95_sq
    ) AS tail_pass_rate_adjusted,
    metrics.tp AS true_positives,
    metrics.fn AS false_negatives,
    metrics.tn AS true_negatives,
    metrics.fp AS false_positives,
    metrics.tpr AS sensitivity,
    metrics.tnr AS specificity,
    metrics.yj AS youden_j,
    metrics.mexp AS earliest_validation_expiry_date,
    metrics.ssn AS calibrated_judge_model_snapshot_id,
    metrics.sps AS calibrated_judge_prompt_sha256,
    metrics.srv AS calibrated_rubric_version,
    metrics.sctx AS calibrated_context_layer_sha256,
    COALESCE(metrics.sctx_bad, FALSE) AS sme_context_invalid,
    COALESCE(metrics.opairs, 0) AS judge_vs_sme_pairs,
    metrics.bca AS binary_cutpoint_agreement,
    COALESCE(metrics.dpairs, 0) AS sme_vs_sme_pairs,
    metrics.gac2 AS gwet_ac2,
    metrics.sac2 AS sme_vs_sme_ac2,
    metrics.htpr AS healthy_sensitivity,
    metrics.htnr AS healthy_specificity,
    metrics.hse_a AS healthy_sensitivity_adjusted,
    metrics.hsp_a AS healthy_specificity_adjusted,
    metrics.hv_se AS healthy_sensitivity_variance,
    metrics.hv_sp AS healthy_specificity_variance,
    COALESCE(metrics.hok, FALSE) AS healthy_calibration_usable,
    metrics.ttpr AS tail_sensitivity,
    metrics.ttnr AS tail_specificity,
    metrics.tse_a AS tail_sensitivity_adjusted,
    metrics.tsp_a AS tail_specificity_adjusted,
    metrics.tv_se AS tail_sensitivity_variance,
    metrics.tv_sp AS tail_specificity_variance,
    COALESCE(metrics.tok, FALSE) AS tail_calibration_usable,
    COALESCE(metrics.srows, 0) > 0 AS has_sme_calibration,
    COALESCE(metrics.sbad, TRUE) AS sme_provenance_invalid,
    COALESCE(metrics.smexp, TRUE) AS has_missing_sme_expiry
  FROM app_rubric_rows AS m
  CROSS JOIN ci_constants AS ci
  LEFT JOIN `agent_eval.v_eval_calibration_metrics` AS metrics
    ON m.source_region = metrics.source_region
    AND m.app_id = metrics.app_id
    AND m.active_rubric_id = metrics.rubric_id
  WHERE (m.matched_verdict_count + m.orphan_verdict_count > 0) OR (m.app_has_active_rubric = 0 AND m.app_row_number = 1)
),
current_app_registry AS (
  SELECT
    ${APP_REGISTRY_SOURCE_REGION_EXPR} AS source_region,
    app_id,
    risk_tier,
    validation_expiry_date
  FROM `${APP_REGISTRY_RELATION}`
  WHERE effective_to IS NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ${APP_REGISTRY_SOURCE_REGION_EXPR}, app_id
    ORDER BY effective_from DESC, COALESCE(risk_tier, '') DESC, COALESCE(apphub_application_id, '') DESC, COALESCE(service_name, '') DESC
  ) = 1
),
gate_inputs AS (
  SELECT
    jm.*,
    jm.trace_unpriced_spans + COALESCE(jm.app_unpriced_verdict_count, 0) AS unpriced_spans,
    COALESCE(tier_gate.risk_tier, strictest_gate.risk_tier) AS risk_tier,
    COALESCE(tier_gate.min_required_samples, strictest_gate.min_required_samples) AS min_required_samples,
    COALESCE(tier_gate.required_ac2_gate, strictest_gate.required_ac2_gate) AS required_ac2_gate,
    COALESCE(tier_gate.required_cutpoint_agreement, strictest_gate.required_cutpoint_agreement)
      AS required_cutpoint_agreement,
    IF(
      jm.active_rubric_id IS NULL
      OR jm.has_incomplete_strata
      OR NOT (
        (jm.healthy_population_count = 0 OR jm.healthy_calibration_usable)
        AND (jm.tail_population_count = 0 OR jm.tail_calibration_usable)
      ),
      CAST(NULL AS FLOAT64),
      COALESCE(
        jm.healthy_weight_share * LEAST(
          1.0,
          GREATEST(
            0.0,
            SAFE_DIVIDE(
              jm.healthy_pass_rate + jm.healthy_specificity - 1.0,
              jm.healthy_sensitivity + jm.healthy_specificity - 1.0
            )
          )
        ),
        0.0
      )
        + COALESCE(
          jm.tail_weight_share * LEAST(
            1.0,
            GREATEST(
              0.0,
              SAFE_DIVIDE(
                jm.tail_pass_rate + jm.tail_specificity - 1.0,
                jm.tail_sensitivity + jm.tail_specificity - 1.0
              )
            )
          ),
          0.0
        )
    ) AS corrected_pass_rate,
    IF(
      jm.active_rubric_id IS NULL OR jm.has_incomplete_strata,
      CAST(NULL AS FLOAT64),
      COALESCE(jm.healthy_weight_share * jm.healthy_pass_rate, 0.0) + COALESCE(jm.tail_weight_share * jm.tail_pass_rate, 0.0)
    ) AS raw_judge_pass_rate,
    IF(
      jm.healthy_population_count > 0 AND jm.healthy_calibration_usable,
      LEAST(
        1.0,
        GREATEST(
          0.0,
          SAFE_DIVIDE(
            jm.healthy_pass_rate_adjusted + jm.healthy_specificity_adjusted - 1.0,
            jm.healthy_sensitivity_adjusted + jm.healthy_specificity_adjusted - 1.0
          )
        )
      ),
      0.0
    ) AS healthy_corrected_rate_adjusted,
    IF(
      jm.tail_population_count > 0 AND jm.tail_calibration_usable,
      LEAST(
        1.0,
        GREATEST(
          0.0,
          SAFE_DIVIDE(
            jm.tail_pass_rate_adjusted + jm.tail_specificity_adjusted - 1.0,
            jm.tail_sensitivity_adjusted + jm.tail_specificity_adjusted - 1.0
          )
        )
      ),
      0.0
    ) AS tail_corrected_rate_adjusted,
    (
      (registry.validation_expiry_date IS NOT NULL AND registry.validation_expiry_date < CURRENT_DATE('UTC'))
      OR (
        jm.has_sme_calibration
        AND (
          (jm.earliest_validation_expiry_date IS NOT NULL AND jm.earliest_validation_expiry_date < CURRENT_DATE('UTC'))
          OR (registry.validation_expiry_date IS NULL AND (jm.earliest_validation_expiry_date IS NULL OR jm.has_missing_sme_expiry))
          OR jm.sme_provenance_invalid
          OR jm.missing_verdict_snapshot_count > 0
          OR jm.missing_verdict_prompt_count > 0
          OR jm.missing_verdict_rubric_ver_count > 0
          OR jm.distinct_verdict_snapshot_count != 1
          OR jm.distinct_verdict_prompt_count != 1
          OR jm.distinct_verdict_rubric_ver_count != 1
          OR jm.calibrated_judge_model_snapshot_id IS NULL
          OR jm.verdict_judge_model_snapshot_id IS NULL
          OR jm.calibrated_judge_model_snapshot_id != jm.verdict_judge_model_snapshot_id
          OR jm.calibrated_judge_prompt_sha256 IS NULL
          OR jm.verdict_judge_prompt_sha256 IS NULL
          OR jm.calibrated_judge_prompt_sha256 != jm.verdict_judge_prompt_sha256
          OR jm.calibrated_rubric_version IS NULL
          OR jm.verdict_rubric_version IS NULL
          OR jm.calibrated_rubric_version != jm.verdict_rubric_version
          OR jm.sme_context_invalid
          OR jm.distinct_trace_context_count > 1
          OR (
            jm.calibrated_context_layer_sha256 IS NOT NULL
            AND (
              jm.null_trace_context_count > 0
              OR jm.trace_context_layer_sha256 != jm.calibrated_context_layer_sha256
            )
          )
          OR (
            jm.calibrated_context_layer_sha256 IS NULL
            AND jm.nonnull_trace_context_count > 0
          )
        )
      )
    ) AS is_stale,
    IF(
      jm.span_autorater_judge_usd IS NULL OR (COALESCE(jm.app_has_verdict, FALSE) AND jm.app_verdict_cost_if_priced_usd IS NULL),
      CAST(NULL AS FLOAT64),
      GREATEST(jm.span_autorater_judge_usd, COALESCE(jm.app_verdict_cost_if_priced_usd, 0.0))
    ) AS autorater_judge_usd
  FROM with_calibration_metrics AS jm
  LEFT JOIN current_app_registry AS registry ON jm.source_region = registry.source_region AND jm.app_id = registry.app_id
  LEFT JOIN `agent_eval.v_risk_tier_agreement_gates` AS tier_gate
    ON COALESCE(jm.trace_risk_tier, registry.risk_tier, 'RL-1') = tier_gate.risk_tier
  INNER JOIN `agent_eval.v_risk_tier_agreement_gates` AS strictest_gate
    ON strictest_gate.risk_tier = 'RL-1'
),
with_agreement_gate AS (
  SELECT
    gate_inputs.*,
    IF(
      gate_inputs.gwet_ac2 IS NULL,
      CAST(NULL AS BOOL),
      gate_inputs.judge_vs_sme_pairs >= gate_inputs.min_required_samples
      AND gate_inputs.gwet_ac2 >= gate_inputs.required_ac2_gate
      AND COALESCE(gate_inputs.binary_cutpoint_agreement, 0.0) >= gate_inputs.required_cutpoint_agreement
      AND gate_inputs.sme_vs_sme_pairs >= gate_inputs.min_required_samples
      AND COALESCE(gate_inputs.sme_vs_sme_ac2, 0.0) >= gate_inputs.required_ac2_gate
    ) AS passes_irr_gate
  FROM gate_inputs
),
with_judge_calibration AS (
  SELECT
    g.*,
    (
      g.missing_session_context_count = 0
      AND g.judged_samples > 0
      AND NOT g.is_stale
      AND NOT g.has_incomplete_strata
      AND g.corrected_pass_rate IS NOT NULL
      AND g.raw_judge_pass_rate IS NOT NULL
      AND g.judged_samples >= g.min_required_samples
      AND (g.healthy_population_count = 0 OR g.healthy_judged_count >= 5)
      AND (g.tail_population_count = 0 OR g.tail_judged_count >= 5)
      AND COALESCE(g.passes_irr_gate, FALSE) IS TRUE
      AND g.sensitivity IS NOT NULL
      AND g.specificity IS NOT NULL
      AND (g.true_positives + g.false_negatives) >= 5
      AND (g.true_negatives + g.false_positives) >= 5
      -- Fail closed when Youden's J <= 1e-6 so Rogan-Gladen never divides by near-zero (`ADR-004`, `CRITICAL.md`).
      AND g.youden_j > 1e-6
    ) AS judge_is_calibrated
  FROM with_agreement_gate AS g
),
with_status AS (
  SELECT
    g.*,
    CASE
      WHEN g.missing_session_context_count > 0 THEN 'MISSING_SESSION_CONTEXT'
      WHEN g.judged_samples = 0 THEN 'UNJUDGED'
      WHEN g.is_stale THEN 'STALE_CALIBRATION'
      -- Unresolved REJECTED verdicts fail closed on trace-based summary/CPVO (`SQ-1`), while `judge_is_calibrated`
      -- preserves per-outcome verification for validly scored outcomes in `outcome_rollup.sql`.
      WHEN NOT g.judge_is_calibrated OR g.rejected_verdict_count > 0 THEN 'UNCALIBRATED'
      ELSE 'CALIBRATED'
    END AS calibration_status
  FROM with_judge_calibration AS g
),
with_interval AS (
  SELECT
    s.*,
    IF(s.calibration_status != 'CALIBRATED', CAST(NULL AS FLOAT64), s.corrected_pass_rate) AS calibrated_pass_rate,
    COALESCE(
      s.healthy_weight_share * (
        s.healthy_corrected_rate_adjusted
        + 2.0 * s.z_95_sq * (
          s.healthy_corrected_rate_adjusted * s.healthy_sensitivity_variance
          - (1.0 - s.healthy_corrected_rate_adjusted) * s.healthy_specificity_variance
        )
      ),
      0.0
    ) + COALESCE(
      s.tail_weight_share * (
        s.tail_corrected_rate_adjusted
        + 2.0 * s.z_95_sq * (
          s.tail_corrected_rate_adjusted * s.tail_sensitivity_variance
          - (1.0 - s.tail_corrected_rate_adjusted) * s.tail_specificity_variance
        )
      ),
      0.0
    ) AS interval_center,
    SQRT(
      COALESCE(
        POW(s.healthy_weight_share, 2) * SAFE_DIVIDE(
          SAFE_DIVIDE(s.healthy_pass_rate_adjusted * (1.0 - s.healthy_pass_rate_adjusted), s.healthy_judged_count + s.z_95_sq)
            + POW(s.healthy_corrected_rate_adjusted, 2) * s.healthy_sensitivity_variance
            + POW(1.0 - s.healthy_corrected_rate_adjusted, 2) * s.healthy_specificity_variance,
          POW(s.healthy_sensitivity_adjusted + s.healthy_specificity_adjusted - 1.0, 2)
        ),
        0.0
      ) + COALESCE(
        POW(s.tail_weight_share, 2) * SAFE_DIVIDE(
          SAFE_DIVIDE(s.tail_pass_rate_adjusted * (1.0 - s.tail_pass_rate_adjusted), s.tail_judged_count + s.z_95_sq)
            + POW(s.tail_corrected_rate_adjusted, 2) * s.tail_sensitivity_variance
            + POW(1.0 - s.tail_corrected_rate_adjusted, 2) * s.tail_specificity_variance,
          POW(s.tail_sensitivity_adjusted + s.tail_specificity_adjusted - 1.0, 2)
        ),
        0.0
      )
    ) AS interval_standard_error
  FROM with_status AS s
)
SELECT
  c.source_region,
  c.app_id AS apphub_application_id,
  c.rubric_id,
  c.risk_tier,
  c.required_ac2_gate,
  c.total_traces,
  c.production_traces,
  c.production_rules_pass_traces,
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
  IF(
    c.calibration_status != 'CALIBRATED',
    CAST(NULL AS FLOAT64),
    LEAST(1.0, GREATEST(0.0, c.interval_center - c.z_95 * c.interval_standard_error))
  ) AS calibrated_ci_95_lower,
  IF(
    c.calibration_status != 'CALIBRATED',
    CAST(NULL AS FLOAT64),
    LEAST(1.0, GREATEST(0.0, c.interval_center + c.z_95 * c.interval_standard_error))
  ) AS calibrated_ci_95_upper,
  c.unpriced_spans,
  c.production_inference_usd,
  c.conflict_escalation_usd,
  c.agent_gym_eval_usd,
  c.autorater_judge_usd,
  c.optimize_usd,
  c.unclassified_usd,
  c.judge_is_calibrated,
  IF(c.calibration_status = 'CALIBRATED', c.calibrated_judge_model_snapshot_id, CAST(NULL AS STRING)) AS calibrated_judge_model_snapshot_id,
  IF(c.calibration_status = 'CALIBRATED', c.calibrated_judge_prompt_sha256, CAST(NULL AS STRING)) AS calibrated_judge_prompt_sha256,
  IF(c.calibration_status = 'CALIBRATED', c.calibrated_rubric_version, CAST(NULL AS STRING)) AS calibrated_rubric_version
FROM with_interval AS c;
