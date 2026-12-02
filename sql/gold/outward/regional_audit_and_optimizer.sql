-- Regional Outward Contract Views: WORM Audit Snapshot Candidates & Optimizer Export (`ADR-031`, `ADR-048`, `ADR-057`).
-- Pinned column-for-column against `sql/gold/schema/outward/v_gold_worm_snapshot_candidates.json`
-- and `sql/gold/schema/outward/v_optimizer_gold_export.json`; deployed in `regional-eval` and `gold` modes.

CREATE OR REPLACE VIEW `agent_eval.v_gold_worm_snapshot_candidates` AS
SELECT
  '${SOURCE_REGION}' AS source_region,
  CONCAT('worm:', t.trace_id) AS snapshot_id,
  CURRENT_TIMESTAMP() AS snapshot_time,
  t.trace_id,
  t.outcome_id,
  'v0.7.0' AS silver_sql_version,
  CAST(NULL AS STRING) AS rubric_version,
  CAST(NULL AS STRING) AS judge_model_version,
  t.agent_version,
  t.skill_sha256,
  t.protected_block_sha256,
  CAST(NULL AS STRING) AS calibration_snapshot_id,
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
    'orphan_commit_count', t.orphan_commit_count
  ) AS policy_verdicts_json,
  t.sample_args_sha256 AS args_sha256,
  t.sample_approved_args_sha256 AS approved_args_sha256,
  CAST(NULL AS STRING) AS sor_signature_ref,
  CAST(NULL AS STRING) AS subject_dek_key_ref,
  CAST(NULL AS STRING) AS gcs_worm_uri,
  TO_HEX(SHA256(CONCAT(
    t.trace_id, '|',
    COALESCE(t.outcome_id, ''), '|',
    COALESCE(t.skill_sha256, ''), '|',
    COALESCE(t.protected_block_sha256, ''), '|',
    IF(t.rule0_pass, 'true', 'false'), '|',
    COALESCE(t.sample_args_sha256, ''), '|',
    COALESCE(t.sample_approved_args_sha256, '')
  ))) AS snapshot_sha256
FROM `agent_eval.v_trace_sql_evaluation` AS t;

CREATE OR REPLACE VIEW `agent_eval.v_optimizer_gold_export` AS
WITH nudge_refs AS (
  SELECT
    trace_id,
    ARRAY_AGG(nudge_id IGNORE NULLS ORDER BY event_time ASC LIMIT 1)[SAFE_OFFSET(0)] AS nudge_id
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
    AVG(IF(tc.rule0_pass, 1.0, 0.0)) AS ci_only_pareto_score,
    MAX(tc.min_cache_tokens) AS min_cache_tokens,
    LOGICAL_AND(tc.meets_min_cache_floor) AS passes_prefix_cache_floor,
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
  CAST(NULL AS FLOAT64) AS calibrated_holdout_pass_rate,
  cr.min_cache_tokens,
  cr.passes_prefix_cache_floor
FROM candidate_rollup AS cr;
