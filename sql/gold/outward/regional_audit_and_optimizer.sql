-- Regional Outward Contract Views: WORM Audit Snapshot Candidates & Optimizer Export (`ADR-031`, `ADR-048`, `ADR-057`).
-- Pinned column-for-column against `sql/gold/schema/outward/v_gold_worm_snapshot_candidates.json`
-- and `sql/gold/schema/outward/v_optimizer_gold_export.json`; deployed in `regional-eval` and `gold` modes.
-- Downstream WORM archivers attach `sor_signature_ref`, `subject_dek_key_ref`, and `gcs_worm_uri` when sealing to GCS.

CREATE OR REPLACE VIEW `agent_eval.v_gold_worm_snapshot_candidates` AS
WITH scoped_verdicts AS (
  SELECT
    '${SOURCE_REGION}' AS source_region,
    e.trace_id,
    e.apphub_application_id,
    e.rubric_id,
    COALESCE(e.rubric_version, rb.rubric_version) AS rubric_version,
    COALESCE(e.judge_model_snapshot_id, e.judge_model) AS judge_model_version,
    COALESCE(e.judge_status, IF(e.binary_pass IS NULL, 'REJECTED', 'SCORED')) AS judge_status,
    e.ordinal_score,
    e.binary_pass,
    e.evaluated_at,
    e.eval_id
  FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.eval_results` AS e
  LEFT JOIN `agent_eval.rubrics` AS rb
    ON e.rubric_id = rb.rubric_id
  WHERE NOT COALESCE(e.is_synthetic, FALSE)
),
latest_verdict AS (
  SELECT
    source_region,
    trace_id,
    apphub_application_id,
    rubric_id,
    rubric_version,
    judge_model_version,
    judge_status,
    ordinal_score,
    binary_pass,
    evaluated_at
  FROM scoped_verdicts
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_region, trace_id, rubric_id
    ORDER BY
      IF(judge_status = 'SCORED' AND binary_pass IS NOT NULL, 0, 1) ASC,
      evaluated_at DESC,
      eval_id DESC
  ) = 1
),
trace_calibration AS (
  SELECT
    trace_id,
    rubric_id,
    calibration_snapshot_id
  FROM `agent_eval.sme_labels`
  WHERE calibration_snapshot_id IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY trace_id, rubric_id
    ORDER BY labeled_at DESC, label_id DESC
  ) = 1
),
app_calibration AS (
  SELECT
    apphub_application_id,
    rubric_id,
    calibration_snapshot_id
  FROM `agent_eval.sme_labels`
  WHERE calibration_snapshot_id IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY apphub_application_id, rubric_id
    ORDER BY labeled_at DESC, label_id DESC
  ) = 1
),
assembled AS (
  SELECT
    '${SOURCE_REGION}' AS source_region,
    IF(lv.rubric_id IS NOT NULL, CONCAT('worm:', t.trace_id, ':', lv.rubric_id), CONCAT('worm:', t.trace_id)) AS snapshot_id,
    COALESCE(lv.evaluated_at, t.trace_end_time, t.trace_start_time) AS snapshot_time,
    t.trace_id,
    t.outcome_id,
    '${PACKAGE_VERSION}' AS silver_sql_version,
    lv.rubric_version,
    lv.judge_model_version,
    t.agent_version,
    t.skill_sha256,
    t.protected_block_sha256,
    COALESCE(tc.calibration_snapshot_id, ac.calibration_snapshot_id) AS calibration_snapshot_id,
    JSON_OBJECT(
      'apphub_application_id', t.apphub_application_id,
      'effective_risk_tier', t.effective_risk_tier,
      'business_unit', t.business_unit,
      'sampling_mode', t.sampling_mode
    ) AS reference_table_snapshot_json,
    JSON_OBJECT(
      'rule0_pass', IF(t.rule0_pass, TRUE, FALSE),
      'identity_gate_pass', IF(t.identity_gate_pass, TRUE, FALSE),
      'skill_gate_pass', IF(t.skill_gate_pass, TRUE, FALSE),
      'unauthorized_write_count', t.unauthorized_write_count,
      'orphan_commit_count', t.orphan_commit_count,
      'judge_rubric_id', lv.rubric_id,
      'judge_status', lv.judge_status,
      'judge_ordinal_score', lv.ordinal_score,
      'judge_binary_pass', IF(lv.binary_pass IS NULL, CAST(NULL AS BOOL), IF(lv.binary_pass, TRUE, FALSE))
    ) AS policy_verdicts_json,
    t.sample_args_sha256 AS args_sha256,
    t.sample_approved_args_sha256 AS approved_args_sha256
  FROM `agent_eval.v_trace_sql_evaluation` AS t
  LEFT JOIN latest_verdict AS lv
    ON t.trace_id = lv.trace_id
  LEFT JOIN trace_calibration AS tc
    ON lv.trace_id = tc.trace_id
    AND lv.rubric_id = tc.rubric_id
  LEFT JOIN app_calibration AS ac
    ON lv.apphub_application_id = ac.apphub_application_id
    AND lv.rubric_id = ac.rubric_id
)
SELECT
  source_region,
  snapshot_id,
  snapshot_time,
  trace_id,
  outcome_id,
  silver_sql_version,
  rubric_version,
  judge_model_version,
  agent_version,
  skill_sha256,
  protected_block_sha256,
  calibration_snapshot_id,
  reference_table_snapshot_json,
  policy_verdicts_json,
  args_sha256,
  approved_args_sha256,
  TO_HEX(SHA256(CONCAT(
    source_region, '|',
    snapshot_id, '|',
    trace_id, '|',
    COALESCE(outcome_id, ''), '|',
    silver_sql_version, '|',
    COALESCE(rubric_version, ''), '|',
    COALESCE(judge_model_version, ''), '|',
    COALESCE(agent_version, ''), '|',
    COALESCE(skill_sha256, ''), '|',
    COALESCE(protected_block_sha256, ''), '|',
    COALESCE(calibration_snapshot_id, ''), '|',
    COALESCE(TO_JSON_STRING(reference_table_snapshot_json), ''), '|',
    COALESCE(TO_JSON_STRING(policy_verdicts_json), ''), '|',
    COALESCE(args_sha256, ''), '|',
    COALESCE(approved_args_sha256, '')
  ))) AS snapshot_sha256
FROM assembled;

CREATE OR REPLACE VIEW `agent_eval.v_optimizer_gold_export` AS
WITH nudge_refs AS (
  SELECT
    trace_id,
    ARRAY_AGG(nudge_id IGNORE NULLS ORDER BY event_time ASC, event_id ASC LIMIT 1)[SAFE_OFFSET(0)] AS nudge_id
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
  WHERE trace_id IS NOT NULL
    AND nudge_id IS NOT NULL
  GROUP BY trace_id
),
trace_candidates AS (
  SELECT
    COALESCE(t.eval_run_id, 'default_run') AS eval_run_id,
    COALESCE(t.variant_id, t.skill_sha256, t.apphub_application_id) AS candidate_id,
    CASE
      WHEN t.primary_traffic_type = 'optimize' THEN 'OFFLINE_SWEEP'
      WHEN t.shadow_of_trace_id IS NOT NULL OR t.experiment_id IS NOT NULL THEN 'LIVE_SHADOW_AB'
      ELSE 'CI_ONLY'
    END AS optimizer_mode,
    t.apphub_application_id,
    t.trace_id,
    t.skill_sha256,
    t.protected_block_sha256,
    t.skill_gate_pass,
    NULLIF(TO_JSON_STRING(t.mounted_skills), 'null') AS mounted_skills_json,
    COALESCE(t.eval_split, 'unspecified') AS eval_split,
    t.rule0_pass,
    t.min_cache_tokens,
    t.meets_min_cache_floor,
    COALESCE(t.cache_hit_ratio, 0.0) AS cache_hit_ratio,
    t.hit_long_context_cliff,
    COALESCE(t.repeated_tool_call_count, 0) AS repeated_tool_call_count,
    COALESCE(t.unpriced_spans, 0) AS unpriced_spans,
    t.trace_span_cost_usd,
    MIN(IF(t.case_id IS NOT NULL AND t.eval_split IN ('train', 'holdout'), t.eval_split, NULL))
      OVER (PARTITION BY COALESCE(t.eval_run_id, 'default_run'), t.case_id) AS min_case_split,
    MAX(IF(t.case_id IS NOT NULL AND t.eval_split IN ('train', 'holdout'), t.eval_split, NULL))
      OVER (PARTITION BY COALESCE(t.eval_run_id, 'default_run'), t.case_id) AS max_case_split
  FROM `agent_eval.v_trace_sql_evaluation` AS t
),
candidate_rollup AS (
  SELECT
    tc.eval_run_id,
    tc.candidate_id,
    tc.optimizer_mode,
    tc.apphub_application_id,
    MAX(tc.skill_sha256) AS skill_sha256,
    MAX(tc.protected_block_sha256) AS protected_block_sha256,
    LOGICAL_AND(tc.skill_gate_pass) AS protected_block_verified,
    ANY_VALUE(tc.mounted_skills_json) AS mounted_skills_json,
    tc.eval_split,
    MAX(nr.nudge_id) AS nudge_id,
    IF(
      SUM(tc.unpriced_spans) > 0 OR COUNTIF(tc.trace_span_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      GREATEST(
        0.0,
        LEAST(
          1.0,
          AVG(IF(tc.rule0_pass, 1.0, 0.0))
          * AVG(
            IF(
              tc.meets_min_cache_floor,
              0.85 + 0.15 * LEAST(1.0, GREATEST(0.0, tc.cache_hit_ratio)),
              0.60
            )
          )
          * GREATEST(
            0.10,
            1.0
            - 0.15 * AVG(IF(tc.hit_long_context_cliff, 1.0, 0.0))
            - LEAST(0.25, 0.05 * AVG(tc.repeated_tool_call_count))
          )
          * SAFE_DIVIDE(1.0, 1.0 + 25.0 * GREATEST(0.0, AVG(tc.trace_span_cost_usd)))
        )
      )
    ) AS ci_only_pareto_score,
    MAX(tc.min_cache_tokens) AS min_cache_tokens,
    LOGICAL_AND(tc.meets_min_cache_floor) AS passes_prefix_cache_floor,
    IF(
      SUM(tc.unpriced_spans) > 0 OR COUNTIF(tc.trace_span_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      AVG(tc.trace_span_cost_usd)
    ) AS avg_span_cost_usd,
    AVG(tc.cache_hit_ratio) AS avg_cache_hit_ratio,
    SUM(tc.repeated_tool_call_count) AS repeated_tool_call_count,
    COUNTIF(tc.hit_long_context_cliff) AS long_context_cliff_traces,
    COUNTIF(tc.min_case_split IS NOT NULL AND tc.min_case_split != tc.max_case_split) AS split_overlap_count
  FROM trace_candidates AS tc
  LEFT JOIN nudge_refs AS nr
    ON tc.trace_id = nr.trace_id
  GROUP BY 1, 2, 3, 4, 9
)
SELECT
  '${SOURCE_REGION}' AS source_region,
  cr.eval_run_id,
  cr.candidate_id,
  cr.optimizer_mode,
  cr.apphub_application_id,
  cr.skill_sha256,
  cr.protected_block_sha256,
  cr.protected_block_verified,
  SAFE.PARSE_JSON(cr.mounted_skills_json) AS mounted_skills,
  cr.eval_split,
  SUM(cr.split_overlap_count) OVER (PARTITION BY cr.eval_run_id) = 0 AS split_disjoint_verified,
  cr.nudge_id,
  cr.ci_only_pareto_score,
  cr.min_cache_tokens,
  cr.passes_prefix_cache_floor,
  cr.avg_span_cost_usd,
  cr.avg_cache_hit_ratio,
  cr.repeated_tool_call_count,
  cr.long_context_cliff_traces
FROM candidate_rollup AS cr;
