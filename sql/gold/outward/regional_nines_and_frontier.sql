-- Regional Outward Contract Views: Combinatorial pass^k & March of Nines Pareto Frontier.
-- Pinned against `sql/gold/schema/outward/v_pass_hat_k.json` and `sql/gold/schema/outward/v_march_of_nines_frontier.json`;
-- deployed in `regional-eval` and `gold` modes after `calibration_status.sql` (`v_live_judge_calibration_status`).

CREATE OR REPLACE VIEW `agent_eval.v_pass_hat_k` AS
WITH latest_verdict AS (
  SELECT
    e.trace_id,
    (
      COALESCE(e.judge_status, IF(e.binary_pass IS NULL, 'REJECTED', 'SCORED')) = 'SCORED'
      AND e.binary_pass IS NOT NULL
    ) AS is_scored,
    e.binary_pass
  FROM `agent_eval.v_eval_verdicts_text_free` AS e
  WHERE NOT COALESCE(e.is_synthetic, FALSE)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY e.trace_id
    ORDER BY e.evaluated_at DESC, e.eval_id DESC
  ) = 1
),
trace_with_verdict AS (
  SELECT
    COALESCE(t.eval_run_id, 'default_run') AS eval_run_id,
    COALESCE(t.variant_id, t.skill_sha256, t.apphub_application_id) AS candidate_id,
    t.apphub_application_id,
    COALESCE(t.case_id, t.outcome_id, t.trace_id) AS task_key,
    t.rule0_pass,
    lv.trace_id IS NOT NULL AS has_verdict,
    COALESCE(lv.is_scored, FALSE) AS is_scored,
    COALESCE(lv.binary_pass, FALSE) AS verdict_pass,
    COUNTIF(lv.trace_id IS NOT NULL) OVER (
      PARTITION BY
        COALESCE(t.eval_run_id, 'default_run'),
        COALESCE(t.variant_id, t.skill_sha256, t.apphub_application_id),
        t.apphub_application_id
    ) > 0 AS candidate_has_verdicts
  FROM `agent_eval.v_trace_sql_evaluation` AS t
  LEFT JOIN latest_verdict AS lv
    ON t.trace_id = lv.trace_id
),
task_trials AS (
  SELECT
    eval_run_id,
    candidate_id,
    apphub_application_id,
    task_key,
    COUNT(*) AS task_trials,
    COUNTIF(rule0_pass) AS rule0_passes,
    -- Fail closed on REJECTED or missing verdicts whenever the candidate carries judge verdicts; rules-only runs keep Rule 0.
    COUNTIF(
      rule0_pass
      AND IF(candidate_has_verdicts, has_verdict AND is_scored AND verdict_pass, TRUE)
    ) AS task_passes,
    COUNTIF(has_verdict AND is_scored) AS scored_verdicts
  FROM trace_with_verdict
  GROUP BY 1, 2, 3, 4
),
task_rates AS (
  SELECT
    tt.*,
    SAFE_DIVIDE(tt.task_passes, tt.task_trials) AS p_task,
    SAFE_DIVIDE(tt.rule0_passes, tt.task_trials) AS p_rule0,
    IF(
      tt.task_trials >= 3,
      SAFE_DIVIDE(
        tt.task_passes * (tt.task_passes - 1) * (tt.task_passes - 2),
        tt.task_trials * (tt.task_trials - 1) * (tt.task_trials - 2)
      ),
      CAST(NULL AS FLOAT64)
    ) AS comb_p3
  FROM task_trials AS tt
)
SELECT
  '${SOURCE_REGION}' AS source_region,
  eval_run_id,
  candidate_id,
  apphub_application_id,
  COUNT(*) AS distinct_tasks,
  SUM(task_trials) AS total_trials,
  MIN(task_trials) AS min_trials_per_task,
  MAX(task_trials) AS max_trials_per_task,
  AVG(p_task) AS pass_hat_1,
  AVG(POW(p_task, 3)) AS pass_hat_3,
  AVG(POW(p_task, 5)) AS pass_hat_5,
  AVG(POW(p_task, 8)) AS pass_hat_8,
  IF(MIN(task_trials) >= 3, AVG(comb_p3), CAST(NULL AS FLOAT64)) AS combinatorial_pass_hat_3,
  AVG(p_rule0) AS rule0_pass_rate,
  SUM(scored_verdicts) AS verdict_scored_trials
FROM task_rates
GROUP BY 1, 2, 3, 4;

CREATE OR REPLACE VIEW `agent_eval.v_march_of_nines_frontier` AS
WITH active_wt AS (
  SELECT
    apphub_application_id,
    CASE UPPER(TRIM(COALESCE(autonomy_tier, 'HUMAN_IN_LOOP')))
      WHEN 'L0_CODE' THEN 'L0_CODE'
      WHEN 'L1_COPILOT' THEN 'L1_COPILOT'
      WHEN 'ASSISTIVE' THEN 'L1_COPILOT'
      WHEN 'L2_HITL' THEN 'L2_HITL'
      WHEN 'HUMAN_IN_LOOP' THEN 'L2_HITL'
      WHEN 'L3_HOTL' THEN 'L3_HOTL'
      WHEN 'HUMAN_ON_LOOP' THEN 'L3_HOTL'
      WHEN 'L4_BOUNDED' THEN 'L4_BOUNDED'
      WHEN 'BOUNDED_AUTONOMOUS' THEN 'L4_BOUNDED'
      WHEN 'L5_MULTI_AGENT' THEN 'L5_MULTI_AGENT'
      WHEN 'FULLY_AUTONOMOUS' THEN 'L5_MULTI_AGENT'
      ELSE 'L2_HITL'
    END AS autonomy_tier
  FROM `agent_eval.workload_thresholds`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY apphub_application_id
    ORDER BY updated_at DESC, sla_latency_ms DESC
  ) = 1
),
latest_verdict AS (
  SELECT
    e.trace_id,
    e.rubric_id,
    (
      COALESCE(e.judge_status, IF(e.binary_pass IS NULL, 'REJECTED', 'SCORED')) = 'SCORED'
      AND e.binary_pass IS NOT NULL
    ) AS is_scored,
    e.binary_pass
  FROM `agent_eval.v_eval_verdicts_text_free` AS e
  WHERE NOT COALESCE(e.is_synthetic, FALSE)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY e.trace_id
    ORDER BY e.evaluated_at DESC, e.eval_id DESC
  ) = 1
),
sme_stats AS (
  SELECT
    apphub_application_id,
    rubric_id,
    COUNTIF(human_pass IS NOT NULL AND judge_pass IS NOT NULL AND human_pass AND judge_pass) AS tp,
    COUNTIF(human_pass IS NOT NULL AND judge_pass IS NOT NULL AND human_pass AND NOT judge_pass) AS fn,
    COUNTIF(human_pass IS NOT NULL AND judge_pass IS NOT NULL AND NOT human_pass AND NOT judge_pass) AS tn,
    COUNTIF(human_pass IS NOT NULL AND judge_pass IS NOT NULL AND NOT human_pass AND judge_pass) AS fp,
    COUNTIF(
      rater_a_score BETWEEN 1 AND 4
      AND rater_b_score BETWEEN 1 AND 4
      AND NULLIF(TRIM(rater_a_id), '') IS NOT NULL
      AND NULLIF(TRIM(rater_b_id), '') IS NOT NULL
      AND LOWER(TRIM(rater_a_id)) != LOWER(TRIM(rater_b_id))
    ) AS sme_pairs,
    (
      COUNTIF(NULLIF(TRIM(judge_model_snapshot_id), '') IS NULL) = 0
      AND COUNTIF(NULLIF(TRIM(judge_prompt_sha256), '') IS NULL) = 0
      AND COUNTIF(NULLIF(TRIM(rubric_version), '') IS NULL) = 0
      AND COUNTIF(NULLIF(TRIM(calibration_snapshot_id), '') IS NULL) = 0
      AND COUNT(DISTINCT NULLIF(TRIM(context_layer_sha256), '')) <= 1
    ) AS sme_prov_ok
  FROM `agent_eval.sme_labels`
  WHERE rule0_pass = TRUE
  GROUP BY 1, 2
),
cand_raw AS (
  SELECT
    COALESCE(t.eval_run_id, 'default_run') AS eval_run_id,
    COALESCE(t.variant_id, t.skill_sha256, t.apphub_application_id) AS candidate_id,
    t.apphub_application_id,
    COALESCE(lv.rubric_id, 'groundedness_4pt_v1') AS rubric_id,
    COALESCE(MAX(wt.autonomy_tier), 'L2_HITL') AS autonomy_tier,
    MIN(t.effective_risk_tier) AS effective_risk_tier,
    COUNT(*) AS total_traces,
    COUNTIF(t.rule0_pass) AS rule0_passing_traces,
    AVG(IF(t.rule0_pass, 1.0, 0.0)) AS rule0_pass_rate,
    COUNTIF(t.rule0_pass AND lv.is_scored) AS judged_traces,
    COUNTIF(t.rule0_pass AND lv.trace_id IS NOT NULL AND NOT lv.is_scored) AS rejected_traces,
    AVG(IF(t.rule0_pass AND lv.is_scored, IF(lv.binary_pass, 1.0, 0.0), NULL)) AS raw_pass_rate,
    IF(
      SUM(t.unpriced_spans) > 0 OR COUNTIF(t.trace_span_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      AVG(t.trace_span_cost_usd)
    ) AS avg_trace_cost_usd
  FROM `agent_eval.v_trace_sql_evaluation` AS t
  LEFT JOIN active_wt AS wt
    ON t.apphub_application_id = wt.apphub_application_id
  LEFT JOIN latest_verdict AS lv
    ON t.trace_id = lv.trace_id
  GROUP BY 1, 2, 3, 4
),
cand_cal AS (
  SELECT
    c.*,
    GREATEST(
      0.0,
      LEAST(
        1.0,
        SAFE_DIVIDE(
          c.rule0_pass_rate + SAFE_DIVIDE(3.841458820694124, 2.0 * c.total_traces)
          - 1.959963984540054 * SQRT(
            SAFE_DIVIDE(c.rule0_pass_rate * (1.0 - c.rule0_pass_rate), c.total_traces)
            + SAFE_DIVIDE(3.841458820694124, 4.0 * c.total_traces * c.total_traces)
          ),
          1.0 + SAFE_DIVIDE(3.841458820694124, c.total_traces)
        )
      )
    ) AS rule0_ci_lower,
    -- Require the single authoritative CALIBRATED status (dual-human AC2, cut-point agreement, expiry, provenance, context pin) and fail closed to RL-1.
    (
      cal.calibration_status = 'CALIBRATED'
      AND c.rejected_traces = 0
      AND s.sme_prov_ok
      AND (s.tp + s.fn) >= 5
      AND (s.tn + s.fp) >= 5
      AND (SAFE_DIVIDE(s.tp, NULLIF(s.tp + s.fn, 0)) + SAFE_DIVIDE(s.tn, NULLIF(s.tn + s.fp, 0)) - 1.0) > 1e-6
      AND (
        SAFE_DIVIDE(s.tp + 1.0, s.tp + s.fn + 2.0)
        + SAFE_DIVIDE(s.tn + 1.0, s.tn + s.fp + 2.0)
        - 1.0
      ) > 1e-6
      AND s.sme_pairs >= COALESCE(rg.min_required_samples, 100)
      AND c.judged_traces >= IF(COALESCE(rg.min_required_samples, 100) >= 100, 100, 5)
      AND c.raw_pass_rate IS NOT NULL
    ) AS has_calibrated_ci,
    SAFE_DIVIDE(s.tp, NULLIF(s.tp + s.fn, 0)) AS tpr,
    SAFE_DIVIDE(s.tn, NULLIF(s.tn + s.fp, 0)) AS tnr,
    SAFE_DIVIDE(s.tp + 1.0, s.tp + s.fn + 2.0) AS se_adj,
    SAFE_DIVIDE(s.tn + 1.0, s.tn + s.fp + 2.0) AS sp_adj,
    SAFE_DIVIDE(
      SAFE_DIVIDE(s.tp + 1.0, s.tp + s.fn + 2.0) * (1.0 - SAFE_DIVIDE(s.tp + 1.0, s.tp + s.fn + 2.0)),
      s.tp + s.fn + 2.0
    ) AS v_se,
    SAFE_DIVIDE(
      SAFE_DIVIDE(s.tn + 1.0, s.tn + s.fp + 2.0) * (1.0 - SAFE_DIVIDE(s.tn + 1.0, s.tn + s.fp + 2.0)),
      s.tn + s.fp + 2.0
    ) AS v_sp,
    SAFE_DIVIDE(c.raw_pass_rate * c.judged_traces + 1.920729410347062, c.judged_traces + 3.841458820694124) AS p_adj
  FROM cand_raw AS c
  LEFT JOIN `agent_eval.v_risk_tier_agreement_gates` AS rg
    ON COALESCE(c.effective_risk_tier, 'RL-1') = rg.risk_tier
  LEFT JOIN `agent_eval.v_live_judge_calibration_status` AS cal
    ON cal.source_region = '${SOURCE_REGION}'
    AND c.apphub_application_id = cal.apphub_application_id
    AND c.rubric_id = cal.rubric_id
  LEFT JOIN sme_stats AS s
    ON c.apphub_application_id = s.apphub_application_id
    AND c.rubric_id = s.rubric_id
),
cand_nines AS (
  SELECT
    eval_run_id,
    candidate_id,
    apphub_application_id,
    rubric_id,
    autonomy_tier,
    total_traces,
    rule0_passing_traces,
    rule0_pass_rate,
    rule0_ci_lower,
    judged_traces,
    IF(
      has_calibrated_ci,
      LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(raw_pass_rate + tnr - 1.0, tpr + tnr - 1.0))),
      CAST(NULL AS FLOAT64)
    ) AS calibrated_pass_rate,
    IF(
      has_calibrated_ci,
      LEAST(
        1.0,
        GREATEST(
          0.0,
          (
            LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(p_adj + sp_adj - 1.0, se_adj + sp_adj - 1.0)))
            + 2.0 * 3.841458820694124 * (
              LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(p_adj + sp_adj - 1.0, se_adj + sp_adj - 1.0))) * v_se
              - (1.0 - LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(p_adj + sp_adj - 1.0, se_adj + sp_adj - 1.0)))) * v_sp
            )
          ) - 1.959963984540054 * SQRT(
            SAFE_DIVIDE(
              SAFE_DIVIDE(p_adj * (1.0 - p_adj), judged_traces + 3.841458820694124)
              + POW(LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(p_adj + sp_adj - 1.0, se_adj + sp_adj - 1.0))), 2) * v_se
              + POW(1.0 - LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(p_adj + sp_adj - 1.0, se_adj + sp_adj - 1.0))), 2) * v_sp,
              POW(se_adj + sp_adj - 1.0, 2)
            )
          )
        )
      ),
      CAST(NULL AS FLOAT64)
    ) AS calibrated_ci_95_lower,
    avg_trace_cost_usd
  FROM cand_cal
),
with_bounds AS (
  SELECT
    eval_run_id,
    candidate_id,
    apphub_application_id,
    rubric_id,
    autonomy_tier,
    total_traces,
    rule0_passing_traces,
    rule0_pass_rate,
    rule0_ci_lower,
    judged_traces,
    calibrated_pass_rate,
    calibrated_ci_95_lower,
    IF(
      calibrated_ci_95_lower IS NULL,
      CAST(NULL AS FLOAT64),
      -LOG10(GREATEST(1e-6, 1.0 - rule0_ci_lower * calibrated_ci_95_lower))
    ) AS nines_lb,
    avg_trace_cost_usd,
    IF(
      avg_trace_cost_usd IS NULL OR calibrated_pass_rate IS NULL OR (rule0_pass_rate * calibrated_pass_rate) <= 0.0,
      CAST(NULL AS FLOAT64),
      SAFE_DIVIDE(avg_trace_cost_usd, rule0_pass_rate * calibrated_pass_rate)
    ) AS cost_per_verified_trace_usd
  FROM cand_nines
),
with_frontier AS (
  SELECT
    wb.*,
    (
      wb.nines_lb IS NOT NULL
      AND wb.cost_per_verified_trace_usd IS NOT NULL
      AND NOT EXISTS (
        SELECT 1
        FROM with_bounds AS dom
        WHERE dom.apphub_application_id = wb.apphub_application_id
          AND dom.eval_run_id = wb.eval_run_id
          AND dom.rubric_id = wb.rubric_id
          AND dom.nines_lb IS NOT NULL
          AND dom.cost_per_verified_trace_usd IS NOT NULL
          AND dom.cost_per_verified_trace_usd <= wb.cost_per_verified_trace_usd
          AND dom.nines_lb >= wb.nines_lb
          AND (
            dom.cost_per_verified_trace_usd < wb.cost_per_verified_trace_usd
            OR dom.nines_lb > wb.nines_lb
          )
      )
    ) AS is_pareto_frontier
  FROM with_bounds AS wb
),
baseline_per_app AS (
  SELECT
    apphub_application_id,
    eval_run_id,
    rubric_id,
    nines_lb AS baseline_nines_lb,
    cost_per_verified_trace_usd AS baseline_cost_usd
  FROM with_frontier
  WHERE is_pareto_frontier
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY apphub_application_id, eval_run_id, rubric_id
    ORDER BY nines_lb ASC, cost_per_verified_trace_usd ASC, candidate_id ASC
  ) = 1
)
SELECT
  '${SOURCE_REGION}' AS source_region,
  wb.eval_run_id,
  wb.candidate_id,
  wb.apphub_application_id,
  wb.rubric_id,
  wb.autonomy_tier,
  wb.total_traces,
  wb.rule0_passing_traces,
  wb.rule0_pass_rate,
  wb.rule0_ci_lower,
  wb.judged_traces,
  wb.calibrated_pass_rate,
  wb.calibrated_ci_95_lower,
  wb.nines_lb,
  wb.avg_trace_cost_usd,
  wb.cost_per_verified_trace_usd,
  IF(
    wb.nines_lb IS NOT NULL
    AND wb.cost_per_verified_trace_usd IS NOT NULL
    AND b.baseline_nines_lb IS NOT NULL
    AND wb.nines_lb > b.baseline_nines_lb,
    SAFE_DIVIDE(
      wb.cost_per_verified_trace_usd - b.baseline_cost_usd,
      NULLIF(wb.nines_lb - b.baseline_nines_lb, 0.0)
    ),
    CAST(NULL AS FLOAT64)
  ) AS marginal_cost_per_nine_usd,
  wb.is_pareto_frontier
FROM with_frontier AS wb
LEFT JOIN baseline_per_app AS b
  ON wb.apphub_application_id = b.apphub_application_id
  AND wb.eval_run_id = b.eval_run_id
  AND wb.rubric_id = b.rubric_id;
