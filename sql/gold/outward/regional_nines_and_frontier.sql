-- Regional Outward Contract Views: Combinatorial pass^k & March of Nines Pareto Frontier.
-- Pinned against `sql/gold/schema/outward/v_pass_hat_k.json` and `sql/gold/schema/outward/v_march_of_nines_frontier.json`;
-- deployed in `regional-eval` and `gold` modes after `calibration_status.sql` (`v_live_judge_calibration_status`).

CREATE OR REPLACE VIEW `agent_eval.v_pass_hat_k` AS
WITH base_traces AS (
  SELECT
    t.eval_run_id AS raw_eval_run_id,
    COALESCE(t.variant_id, t.skill_sha256, t.apphub_application_id) AS candidate_id,
    t.apphub_application_id,
    t.trace_id,
    COALESCE(t.case_id, t.outcome_id, t.trace_id) AS task_key,
    t.rule0_pass
  FROM `agent_eval.v_trace_sql_evaluation` AS t
),
latest_verdict AS (
  SELECT
    e.eval_run_id AS raw_eval_run_id,
    COALESCE(e.eval_run_id, 'default_run') AS norm_eval_run_id,
    e.apphub_application_id,
    e.trace_id,
    e.rubric_id,
    e.rubric_version,
    e.judge_model_snapshot_id,
    e.judge_prompt_sha256,
    (
      COALESCE(e.judge_status, IF(e.binary_pass IS NULL, 'REJECTED', 'SCORED')) = 'SCORED'
      AND e.binary_pass IS NOT NULL
    ) AS is_scored,
    e.binary_pass
  FROM `agent_eval.v_eval_verdicts_text_free` AS e
  WHERE NOT COALESCE(e.is_synthetic, FALSE)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY COALESCE(e.eval_run_id, 'default_run'), e.apphub_application_id, e.trace_id, e.rubric_id
    ORDER BY e.evaluated_at DESC, e.eval_id DESC
  ) = 1
),
matched_scopes AS (
  SELECT DISTINCT
    COALESCE(bt.raw_eval_run_id, lv.raw_eval_run_id, 'default_run') AS eval_run_id,
    bt.raw_eval_run_id,
    lv.norm_eval_run_id,
    bt.candidate_id,
    bt.apphub_application_id,
    lv.rubric_id,
    TRUE AS candidate_has_verdicts
  FROM base_traces AS bt
  INNER JOIN latest_verdict AS lv
    ON bt.apphub_application_id = lv.apphub_application_id
    AND bt.trace_id = lv.trace_id
    AND (bt.raw_eval_run_id IS NULL OR bt.raw_eval_run_id = lv.raw_eval_run_id)
),
rules_only_scopes AS (
  SELECT DISTINCT
    COALESCE(bt.raw_eval_run_id, 'default_run') AS eval_run_id,
    bt.raw_eval_run_id,
    CAST(NULL AS STRING) AS norm_eval_run_id,
    bt.candidate_id,
    bt.apphub_application_id,
    'rules_only' AS rubric_id,
    FALSE AS candidate_has_verdicts
  FROM base_traces AS bt
  WHERE NOT EXISTS (
    SELECT 1
    FROM matched_scopes AS ms
    WHERE ms.apphub_application_id = bt.apphub_application_id
      AND ms.candidate_id = bt.candidate_id
      AND ms.raw_eval_run_id IS NOT DISTINCT FROM bt.raw_eval_run_id
  )
),
candidate_scopes AS (
  SELECT * FROM matched_scopes
  UNION ALL
  SELECT * FROM rules_only_scopes
),
trace_with_verdict AS (
  SELECT
    cs.eval_run_id,
    cs.candidate_id,
    cs.apphub_application_id,
    cs.rubric_id,
    cs.candidate_has_verdicts,
    bt.task_key,
    bt.rule0_pass,
    lv.trace_id IS NOT NULL AS has_verdict,
    COALESCE(lv.is_scored, FALSE) AS is_scored,
    COALESCE(lv.binary_pass, FALSE) AS verdict_pass,
    lv.judge_model_snapshot_id,
    lv.judge_prompt_sha256,
    lv.rubric_version
  FROM candidate_scopes AS cs
  INNER JOIN base_traces AS bt
    ON bt.apphub_application_id = cs.apphub_application_id
    AND bt.candidate_id = cs.candidate_id
    AND bt.raw_eval_run_id IS NOT DISTINCT FROM cs.raw_eval_run_id
  LEFT JOIN latest_verdict AS lv
    ON cs.candidate_has_verdicts
    AND lv.apphub_application_id = bt.apphub_application_id
    AND lv.trace_id = bt.trace_id
    AND lv.rubric_id = cs.rubric_id
    AND lv.norm_eval_run_id = cs.norm_eval_run_id
),
cal_status AS (
  SELECT
    apphub_application_id,
    rubric_id,
    calibration_status,
    calibrated_judge_model_snapshot_id,
    calibrated_judge_prompt_sha256,
    calibrated_rubric_version
  FROM `agent_eval.v_live_judge_calibration_status`
  WHERE source_region = '${SOURCE_REGION}'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY apphub_application_id, rubric_id
    ORDER BY IF(calibration_status = 'CALIBRATED', 1, 0) ASC, calibration_status ASC
  ) = 1
),
task_trials AS (
  SELECT
    tw.eval_run_id,
    tw.candidate_id,
    tw.apphub_application_id,
    tw.rubric_id,
    tw.candidate_has_verdicts,
    tw.task_key,
    COUNT(*) AS task_trials,
    COUNTIF(tw.rule0_pass) AS rule0_passes,
    -- Fail closed on REJECTED or missing verdicts whenever the candidate carries judge verdicts; rules-only runs keep Rule 0.
    COUNTIF(
      tw.rule0_pass
      AND IF(tw.candidate_has_verdicts, tw.has_verdict AND tw.is_scored AND tw.verdict_pass, TRUE)
    ) AS task_passes,
    COUNTIF(tw.has_verdict AND tw.is_scored) AS scored_verdicts,
    COUNTIF(
      tw.candidate_has_verdicts
      AND tw.has_verdict
      AND tw.is_scored
      AND NOT COALESCE(
        cal.calibration_status = 'CALIBRATED'
        AND cal.calibrated_judge_model_snapshot_id IS NOT NULL
        AND cal.calibrated_judge_prompt_sha256 IS NOT NULL
        AND cal.calibrated_rubric_version IS NOT NULL
        AND NULLIF(TRIM(tw.judge_model_snapshot_id), '') = cal.calibrated_judge_model_snapshot_id
        AND NULLIF(TRIM(tw.judge_prompt_sha256), '') = cal.calibrated_judge_prompt_sha256
        AND NULLIF(TRIM(tw.rubric_version), '') = cal.calibrated_rubric_version,
        FALSE
      )
    ) AS prov_mismatch_count
  FROM trace_with_verdict AS tw
  LEFT JOIN cal_status AS cal
    ON tw.candidate_has_verdicts
    AND tw.apphub_application_id = cal.apphub_application_id
    AND tw.rubric_id = cal.rubric_id
  GROUP BY 1, 2, 3, 4, 5, 6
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
),
agg_rates AS (
  SELECT
    '${SOURCE_REGION}' AS source_region,
    tr.eval_run_id,
    tr.candidate_id,
    tr.apphub_application_id,
    tr.rubric_id,
    CASE
      WHEN NOT tr.candidate_has_verdicts THEN 'RULES_ONLY'
      WHEN COALESCE(MAX(cal.calibration_status), 'UNCALIBRATED') = 'CALIBRATED'
        AND SUM(tr.prov_mismatch_count) > 0
        THEN 'STALE_CALIBRATION'
      ELSE COALESCE(MAX(cal.calibration_status), 'UNCALIBRATED')
    END AS calibration_status,
    (
      tr.candidate_has_verdicts
      AND COALESCE(MAX(cal.calibration_status), 'UNCALIBRATED') = 'CALIBRATED'
      AND SUM(tr.scored_verdicts) > 0
      AND SUM(tr.prov_mismatch_count) = 0
    ) AS is_calibrated,
    tr.candidate_has_verdicts,
    COUNT(*) AS distinct_tasks,
    SUM(tr.task_trials) AS total_trials,
    MIN(tr.task_trials) AS min_trials_per_task,
    MAX(tr.task_trials) AS max_trials_per_task,
    AVG(tr.p_task) AS raw_pass_hat_1,
    AVG(POW(tr.p_task, 3)) AS raw_pass_hat_3,
    AVG(POW(tr.p_task, 5)) AS raw_pass_hat_5,
    AVG(POW(tr.p_task, 8)) AS raw_pass_hat_8,
    IF(MIN(tr.task_trials) >= 3, AVG(tr.comb_p3), CAST(NULL AS FLOAT64)) AS raw_combinatorial_pass_hat_3,
    AVG(tr.p_rule0) AS rule0_pass_rate,
    SUM(tr.scored_verdicts) AS verdict_scored_trials
  FROM task_rates AS tr
  LEFT JOIN cal_status AS cal
    ON tr.candidate_has_verdicts
    AND tr.apphub_application_id = cal.apphub_application_id
    AND tr.rubric_id = cal.rubric_id
  GROUP BY 1, 2, 3, 4, 5, 8
)
SELECT
  source_region,
  eval_run_id,
  candidate_id,
  apphub_application_id,
  rubric_id,
  calibration_status,
  is_calibrated,
  distinct_tasks,
  total_trials,
  min_trials_per_task,
  max_trials_per_task,
  raw_pass_hat_1,
  raw_pass_hat_3,
  raw_pass_hat_5,
  raw_pass_hat_8,
  raw_combinatorial_pass_hat_3,
  -- Fail closed on judged runs until calibrated (`specs/gold.md`); rules-only runs expose Rule-0 repeatability.
  IF(NOT candidate_has_verdicts OR is_calibrated, raw_pass_hat_1, CAST(NULL AS FLOAT64)) AS pass_hat_1,
  IF(NOT candidate_has_verdicts OR is_calibrated, raw_pass_hat_3, CAST(NULL AS FLOAT64)) AS pass_hat_3,
  IF(NOT candidate_has_verdicts OR is_calibrated, raw_pass_hat_5, CAST(NULL AS FLOAT64)) AS pass_hat_5,
  IF(NOT candidate_has_verdicts OR is_calibrated, raw_pass_hat_8, CAST(NULL AS FLOAT64)) AS pass_hat_8,
  IF(NOT candidate_has_verdicts OR is_calibrated, raw_combinatorial_pass_hat_3, CAST(NULL AS FLOAT64)) AS combinatorial_pass_hat_3,
  rule0_pass_rate,
  verdict_scored_trials
FROM agg_rates;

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
    e.eval_run_id AS raw_eval_run_id,
    COALESCE(e.eval_run_id, 'default_run') AS norm_eval_run_id,
    e.apphub_application_id,
    e.trace_id,
    e.rubric_id,
    e.rubric_version,
    e.judge_model_snapshot_id,
    e.judge_prompt_sha256,
    (
      COALESCE(e.judge_status, IF(e.binary_pass IS NULL, 'REJECTED', 'SCORED')) = 'SCORED'
      AND e.binary_pass IS NOT NULL
    ) AS is_scored,
    e.binary_pass
  FROM `agent_eval.v_eval_verdicts_text_free` AS e
  WHERE NOT COALESCE(e.is_synthetic, FALSE)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY COALESCE(e.eval_run_id, 'default_run'), e.apphub_application_id, e.trace_id, e.rubric_id
    ORDER BY e.evaluated_at DESC, e.eval_id DESC
  ) = 1
),
base_traces AS (
  SELECT
    t.eval_run_id AS raw_eval_run_id,
    COALESCE(t.variant_id, t.skill_sha256, t.apphub_application_id) AS candidate_id,
    t.apphub_application_id,
    t.trace_id,
    t.effective_risk_tier,
    t.rule0_pass,
    t.unpriced_spans,
    t.trace_span_cost_usd
  FROM `agent_eval.v_trace_sql_evaluation` AS t
),
matched_scopes AS (
  SELECT DISTINCT
    COALESCE(bt.raw_eval_run_id, lv.raw_eval_run_id, 'default_run') AS eval_run_id,
    bt.raw_eval_run_id,
    lv.norm_eval_run_id,
    bt.candidate_id,
    bt.apphub_application_id,
    lv.rubric_id,
    TRUE AS has_rubric_verdicts
  FROM base_traces AS bt
  INNER JOIN latest_verdict AS lv
    ON bt.apphub_application_id = lv.apphub_application_id
    AND bt.trace_id = lv.trace_id
    AND (bt.raw_eval_run_id IS NULL OR bt.raw_eval_run_id = lv.raw_eval_run_id)
),
unjudged_scopes AS (
  SELECT DISTINCT
    COALESCE(bt.raw_eval_run_id, 'default_run') AS eval_run_id,
    bt.raw_eval_run_id,
    CAST(NULL AS STRING) AS norm_eval_run_id,
    bt.candidate_id,
    bt.apphub_application_id,
    'groundedness_4pt_v1' AS rubric_id,
    FALSE AS has_rubric_verdicts
  FROM base_traces AS bt
  WHERE NOT EXISTS (
    SELECT 1
    FROM matched_scopes AS ms
    WHERE ms.apphub_application_id = bt.apphub_application_id
      AND ms.candidate_id = bt.candidate_id
      AND ms.raw_eval_run_id IS NOT DISTINCT FROM bt.raw_eval_run_id
  )
),
candidate_scopes AS (
  SELECT * FROM matched_scopes
  UNION ALL
  SELECT * FROM unjudged_scopes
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
    cs.eval_run_id,
    cs.candidate_id,
    cs.apphub_application_id,
    cs.rubric_id,
    COALESCE(MAX(wt.autonomy_tier), 'L2_HITL') AS autonomy_tier,
    MIN(t.effective_risk_tier) AS effective_risk_tier,
    COUNT(*) AS total_traces,
    COUNTIF(t.rule0_pass) AS rule0_passing_traces,
    AVG(IF(t.rule0_pass, 1.0, 0.0)) AS rule0_pass_rate,
    COUNTIF(t.rule0_pass AND lv.is_scored) AS judged_traces,
    COUNTIF(t.rule0_pass AND lv.trace_id IS NOT NULL AND NOT lv.is_scored) AS rejected_traces,
    COUNTIF(
      t.rule0_pass
      AND lv.trace_id IS NOT NULL
      AND lv.is_scored
      AND NOT COALESCE(
        cal.calibration_status = 'CALIBRATED'
        AND cal.calibrated_judge_model_snapshot_id IS NOT NULL
        AND cal.calibrated_judge_prompt_sha256 IS NOT NULL
        AND cal.calibrated_rubric_version IS NOT NULL
        AND NULLIF(TRIM(lv.judge_model_snapshot_id), '') = cal.calibrated_judge_model_snapshot_id
        AND NULLIF(TRIM(lv.judge_prompt_sha256), '') = cal.calibrated_judge_prompt_sha256
        AND NULLIF(TRIM(lv.rubric_version), '') = cal.calibrated_rubric_version,
        FALSE
      )
    ) AS prov_mismatch_count,
    AVG(IF(t.rule0_pass AND lv.is_scored, IF(lv.binary_pass, 1.0, 0.0), NULL)) AS raw_pass_rate,
    IF(
      SUM(t.unpriced_spans) > 0 OR COUNTIF(t.trace_span_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      AVG(t.trace_span_cost_usd)
    ) AS avg_trace_cost_usd
  FROM candidate_scopes AS cs
  INNER JOIN base_traces AS t
    ON t.apphub_application_id = cs.apphub_application_id
    AND t.candidate_id = cs.candidate_id
    AND t.raw_eval_run_id IS NOT DISTINCT FROM cs.raw_eval_run_id
  LEFT JOIN active_wt AS wt
    ON t.apphub_application_id = wt.apphub_application_id
  LEFT JOIN latest_verdict AS lv
    ON cs.has_rubric_verdicts
    AND lv.apphub_application_id = t.apphub_application_id
    AND lv.trace_id = t.trace_id
    AND lv.rubric_id = cs.rubric_id
    AND lv.norm_eval_run_id = cs.norm_eval_run_id
  LEFT JOIN (
    SELECT
      apphub_application_id,
      rubric_id,
      calibration_status,
      calibrated_judge_model_snapshot_id,
      calibrated_judge_prompt_sha256,
      calibrated_rubric_version
    FROM `agent_eval.v_live_judge_calibration_status`
    WHERE source_region = '${SOURCE_REGION}'
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY apphub_application_id, rubric_id
      ORDER BY IF(calibration_status = 'CALIBRATED', 1, 0) ASC, calibration_status ASC
    ) = 1
  ) AS cal
    ON cs.has_rubric_verdicts
    AND cal.apphub_application_id = cs.apphub_application_id
    AND cal.rubric_id = cs.rubric_id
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
      AND c.prov_mismatch_count = 0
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
