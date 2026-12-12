-- Regional Cost per Verified Outcome, Unified `v_outcomes`, and `v_skill_lineage_roi` Views (`ADR-048`, `ADR-054`, `ADR-056`).
-- Deployed in `regional-eval` and colocated `gold` modes; all views consume `v_live_outcome_rollup` as the single verified-outcome source.

CREATE OR REPLACE VIEW `agent_eval.v_enterprise_cost_per_verified_outcome` AS
WITH per_slice AS (
  SELECT
    apphub_application_id,
    source_mode,
    agent_name,
    COUNT(DISTINCT outcome_id) AS total_outcomes,
    -- The roll-up leaves `is_verified` NULL where the judge scored without being calibrated: unknown, not 0.
    IF(
      LOGICAL_OR(is_verified IS NULL),
      CAST(NULL AS INT64),
      COUNT(DISTINCT IF(is_verified, outcome_id, NULL))
    ) AS verified_outcomes,
    SUM(trace_count) AS total_traces,
    SUM(input_tokens) AS total_input_tokens,
    SUM(output_tokens) AS total_output_tokens,
    SUM(thinking_tokens) AS total_thinking_tokens,
    SUM(unpriced_spans) AS unpriced_spans,
    IF(LOGICAL_OR(has_unpriced), CAST(NULL AS FLOAT64), SUM(measured_model_cost_usd)) AS measured_model_cost_usd,
    IF(LOGICAL_OR(has_unpriced), CAST(NULL AS FLOAT64), SUM(measured_judge_cost_usd)) AS measured_judge_cost_usd,
    SUM(estimated_infra_cost_usd) AS estimated_infra_cost_usd,
    SUM(bq_query_cost_usd) AS bq_query_cost_usd,
    IF(
      LOGICAL_OR(has_unpriced),
      CAST(NULL AS FLOAT64),
      SUM(measured_model_cost_usd + measured_judge_cost_usd)
    ) AS total_ai_cost_usd,
    IF(
      LOGICAL_OR(has_unpriced),
      CAST(NULL AS FLOAT64),
      SUM(measured_model_cost_usd + measured_judge_cost_usd + estimated_infra_cost_usd + bq_query_cost_usd)
    ) AS total_cost_with_infra_usd
  FROM `agent_eval.v_live_outcome_rollup`
  GROUP BY 1, 2, 3
)
SELECT
  apphub_application_id,
  source_mode,
  agent_name,
  total_outcomes,
  verified_outcomes,
  total_outcomes - verified_outcomes AS unverified_or_failed_outcomes,
  total_traces,
  total_input_tokens,
  total_output_tokens,
  total_thinking_tokens,
  unpriced_spans,
  measured_model_cost_usd,
  measured_judge_cost_usd,
  estimated_infra_cost_usd,
  bq_query_cost_usd,
  total_ai_cost_usd,
  total_cost_with_infra_usd,
  SAFE_DIVIDE(total_ai_cost_usd, NULLIF(verified_outcomes, 0)) AS cost_per_verified_outcome_ai_usd,
  SAFE_DIVIDE(total_ai_cost_usd, NULLIF(verified_outcomes, 0)) AS ai_cost_per_verified_outcome_usd,
  SAFE_DIVIDE(total_cost_with_infra_usd, NULLIF(verified_outcomes, 0)) AS cost_per_verified_outcome_usd,
  CASE
    WHEN verified_outcomes IS NULL THEN 'UNCALIBRATED'
    WHEN total_outcomes > 0 AND verified_outcomes = 0 THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN verified_outcomes > 0 AND total_cost_with_infra_usd IS NOT NULL THEN 'VALID'
    ELSE 'UNCALIBRATED'
  END AS cpvo_status
FROM per_slice;

CREATE OR REPLACE VIEW `agent_eval.v_cost_per_verified_outcome` AS
SELECT
  apphub_application_id,
  source_mode,
  agent_name,
  total_outcomes,
  verified_outcomes,
  unverified_or_failed_outcomes,
  total_traces,
  total_input_tokens,
  total_output_tokens,
  total_thinking_tokens,
  unpriced_spans,
  measured_model_cost_usd,
  measured_judge_cost_usd,
  estimated_infra_cost_usd,
  total_ai_cost_usd,
  total_cost_with_infra_usd,
  cost_per_verified_outcome_ai_usd,
  ai_cost_per_verified_outcome_usd,
  cost_per_verified_outcome_usd,
  cpvo_status
FROM `agent_eval.v_enterprise_cost_per_verified_outcome`;

CREATE OR REPLACE VIEW `agent_eval.v_outcomes` AS
WITH ro AS (
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY outcome_id
    ORDER BY
      is_closed DESC,
      close_time DESC,
      open_time DESC,
      COALESCE(closing_trace_id, '') DESC,
      COALESCE(outcome_status, '') DESC
  ) = 1
),
rollup_out AS (
  SELECT
    outcome_id,
    MAX(apphub_application_id) AS rollup_owner,
    MAX(NULLIF(source_mode, 'UNSPECIFIED')) AS rollup_source_mode,
    -- One slice of unknown makes the whole outcome unknown.
    IF(LOGICAL_OR(is_verified IS NULL), CAST(NULL AS BOOL), LOGICAL_AND(is_verified)) AS is_verified
  FROM `agent_eval.v_live_outcome_rollup`
  GROUP BY outcome_id
),
trace_meta AS (
  SELECT
    outcome_id,
    MAX(sm) AS sm,
    MAX(si) AS si,
    MAX(sv) AS sv,
    MAX(fo) AS fo
  FROM (
    SELECT
      outcome_id,
      JSON_VALUE(labels, '$.workflow_name') AS sm,
      skill_name AS si,
      CAST(NULL AS STRING) AS sv,
      COALESCE(trace_owner_app_id, 'unregistered_app') AS fo
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(
      TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
      CURRENT_TIMESTAMP()
    )
    WHERE outcome_id IS NOT NULL
    UNION ALL
    SELECT
      outcome_id,
      JSON_VALUE(labels, '$.source_mode') AS sm,
      skill_name AS si,
      skill_version AS sv,
      COALESCE(trace_owner_app_id, 'unregistered_app') AS fo
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.model_calls`(
      TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
      CURRENT_TIMESTAMP()
    )
    WHERE outcome_id IS NOT NULL
  )
  GROUP BY outcome_id
)
SELECT
  o.outcome_id,
  COALESCE(o.outcome_status, IF(o.is_closed, 'unknown', 'open')) AS outcome_status,
  o.outcome_parent_id,
  COALESCE(o.outcome_owner, r.rollup_owner, tm.fo, 'unregistered_app') AS outcome_owner,
  o.close_time AS closed_at,
  o.closing_trace_id,
  COALESCE(tm.sm, r.rollup_source_mode) AS source_mode,
  tm.si AS skill_id,
  tm.sv AS skill_version,
  -- An outcome the roll-up does not hold is not verified; one it holds as unknown stays NULL.
  IF(r.outcome_id IS NULL, FALSE, r.is_verified) AS is_verified
FROM ro AS o
LEFT JOIN rollup_out AS r ON o.outcome_id = r.outcome_id
LEFT JOIN trace_meta AS tm ON o.outcome_id = tm.outcome_id;

CREATE OR REPLACE VIEW `agent_eval.v_skill_lineage_roi` AS
WITH ro AS (
  SELECT outcome_id, MAX(outcome_parent_id) AS outcome_parent_id, MAX(outcome_owner) AS outcome_owner
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
  GROUP BY outcome_id
),
rollup_out AS (
  SELECT
    outcome_id,
    MAX(apphub_application_id) AS rollup_owner,
    IF(LOGICAL_OR(is_verified IS NULL), CAST(NULL AS BOOL), LOGICAL_AND(is_verified)) AS is_verified,
    SUM(estimated_infra_cost_usd) AS estimated_infra_cost_usd,
    SUM(bq_query_cost_usd) AS bq_query_cost_usd,
    SUM(IF(has_unpriced, 0.0, measured_model_cost_usd + measured_judge_cost_usd)) AS rollup_ai_cost_usd,
    LOGICAL_OR(has_unpriced) AS has_unpriced
  FROM `agent_eval.v_live_outcome_rollup`
  GROUP BY outcome_id
),
do0 AS (
  SELECT
    COALESCE(o.outcome_parent_id, w.outcome_id) AS doid,
    w.outcome_id,
    COALESCE(o.outcome_owner, r.rollup_owner, w.outcome_owner, w.apphub_application_id) AS apphub_application_id,
    COALESCE(w.skill_id, 'default-skill') AS skill_id,
    COALESCE(w.skill_version, '1.0.0') AS skill_version,
    IF(r.outcome_id IS NULL, FALSE, r.is_verified) AS is_verified,
    MAX(COALESCE(r.estimated_infra_cost_usd, 0.0)) AS out_inf_u,
    MAX(COALESCE(r.bq_query_cost_usd, 0.0)) AS out_bq_u,
    MAX(COALESCE(r.rollup_ai_cost_usd, 0.0)) AS out_ai_u,
    LOGICAL_OR(COALESCE(r.has_unpriced, FALSE)) AS out_has_unpriced,
    COUNT(*) AS sc,
    LOGICAL_OR(w.finops_traffic_type = 'conflict_escalation' OR w.model_name = 'gemini-4-argon') AS esc,
    COUNTIF(w.finops_traffic_type = 'conflict_escalation') AS hrs,
    COUNTIF(w.span_cost_usd IS NULL) AS unp,
    SUM(IF(w.finops_traffic_type != 'agent_gym_eval', COALESCE(w.span_cost_usd, 0.0), 0.0)) AS dm_u,
    SUM(IF(w.finops_traffic_type = 'agent_gym_eval', COALESCE(w.span_cost_usd, 0.0), 0.0)) AS ag_u
  FROM `agent_eval.v_trace_waterfall` AS w
  LEFT JOIN ro AS o ON w.outcome_id = o.outcome_id
  LEFT JOIN rollup_out AS r ON w.outcome_id = r.outcome_id
  WHERE w.outcome_id IS NOT NULL
  GROUP BY 1, 2, 3, 4, 5, 6
),
wd AS (
  SELECT
    d.*,
    d.out_inf_u * COALESCE(SAFE_DIVIDE(d.sc, SUM(d.sc) OVER (PARTITION BY d.outcome_id)), 0.0) AS inf_u,
    d.out_bq_u * COALESCE(SAFE_DIVIDE(d.sc, SUM(d.sc) OVER (PARTITION BY d.outcome_id)), 0.0) AS bq_u,
    GREATEST(0.0, d.out_ai_u - COALESCE(SUM(d.dm_u) OVER (PARTITION BY d.outcome_id), 0.0))
      * COALESCE(SAFE_DIVIDE(d.sc, SUM(d.sc) OVER (PARTITION BY d.outcome_id)), 0.0) AS extra_ai_u
  FROM do0 AS d
),
per_skill AS (
  SELECT
    apphub_application_id,
    skill_id,
    skill_version,
    COUNT(DISTINCT doid) AS total_deals,
    COUNT(DISTINCT outcome_id) AS total_outcomes,
    IF(
      LOGICAL_OR(is_verified IS NULL),
      CAST(NULL AS INT64),
      COUNT(DISTINCT IF(is_verified, outcome_id, NULL))
    ) AS verified_outcomes,
    COUNTIF(esc) AS argon_escalated_outcomes,
    SUM(IF(hrs > 0, 1, 0)) AS human_reviews,
    IF(SUM(unp) > 0, CAST(NULL AS FLOAT64), SUM(dm_u)) AS measured_model_cost_usd,
    SUM(inf_u) AS estimated_infra_cost_usd,
    SUM(bq_u) AS bq_query_cost_usd,
    IF(SUM(unp) > 0, CAST(NULL AS FLOAT64), SUM(ag_u)) AS one_time_skill_compile_cost_usd,
    IF(
      SUM(unp) > 0 OR LOGICAL_OR(out_has_unpriced),
      CAST(NULL AS FLOAT64),
      SUM(dm_u + extra_ai_u)
    ) AS total_ai_cost_usd,
    IF(
      SUM(unp) > 0 OR LOGICAL_OR(out_has_unpriced),
      CAST(NULL AS FLOAT64),
      SUM(dm_u + extra_ai_u + inf_u + bq_u)
    ) AS total_cost_with_infra_usd
  FROM wd
  GROUP BY 1, 2, 3
)
SELECT
  apphub_application_id,
  skill_id,
  skill_version,
  IF(skill_version = '1.0.0', 'DAY_1_BASELINE', 'DAY_2_COMPILED_SKILL') AS skill_stage,
  total_deals,
  total_outcomes,
  verified_outcomes,
  argon_escalated_outcomes,
  human_reviews,
  SAFE_DIVIDE(human_reviews, NULLIF(verified_outcomes, 0)) AS human_reviews_per_verified_outcome,
  measured_model_cost_usd,
  estimated_infra_cost_usd,
  bq_query_cost_usd,
  one_time_skill_compile_cost_usd,
  total_ai_cost_usd,
  total_cost_with_infra_usd,
  SAFE_DIVIDE(total_ai_cost_usd, NULLIF(verified_outcomes, 0)) AS ai_cost_per_verified_outcome_usd,
  SAFE_DIVIDE(total_cost_with_infra_usd, NULLIF(verified_outcomes, 0)) AS cost_per_verified_outcome_usd,
  CASE
    WHEN verified_outcomes IS NULL THEN 'UNCALIBRATED'
    WHEN total_outcomes > 0 AND verified_outcomes = 0 THEN 'ZERO_VERIFIED_OUTCOMES'
    WHEN verified_outcomes > 0 AND total_cost_with_infra_usd IS NOT NULL THEN 'VALID'
    ELSE 'UNCALIBRATED'
  END AS cpvo_status
FROM per_skill;
