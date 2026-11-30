-- Single Authoritative Outcome Roll-Up Body & Thin CPVO Views (`ADR-033`, `ADR-048`, `ADR-049`, `ADR-054`).
-- Parameterized over open-schema relation placeholders so live, regional staged, and hub renderings
-- share one verified-outcome, verdict-dedup, look-back, and Cost per Verified Outcome definition.

CREATE OR REPLACE VIEW `agent_eval.v_hub_outcome_rollup` AS
WITH win_slices AS (
  SELECT
    o.outcome_id,
    o.apphub_application_id,
    COALESCE(o.source_mode, 'UNSPECIFIED') AS source_mode,
    COALESCE(o.agent_name, 'primary-agent') AS agent_name,
    o.outcome_status,
    o.is_verified AS det_verified,
    o.activity_time,
    COALESCE(o.trace_count, 0) AS trace_count,
    COALESCE(o.span_count, 0) AS span_count,
    COALESCE(o.input_tokens, 0) AS input_tokens,
    COALESCE(o.output_tokens, 0) AS output_tokens,
    COALESCE(o.thinking_tokens, 0) AS thinking_tokens,
    COALESCE(o.unpriced_spans, 0) AS slice_unp,
    IF(
      COALESCE(o.unpriced_spans, 0) > 0 OR o.ai_cost_usd IS NULL,
      CAST(NULL AS FLOAT64),
      COALESCE(o.model_cost_usd, GREATEST(0.0, o.ai_cost_usd - COALESCE(o.span_judge_cost_usd, 0.0)))
    ) AS slice_model_u,
    IF(
      COALESCE(o.unpriced_spans, 0) > 0 OR o.ai_cost_usd IS NULL,
      CAST(NULL AS FLOAT64),
      COALESCE(o.span_judge_cost_usd, 0.0)
    ) AS slice_sj_u,
    COALESCE(o.infra_cost_usd, 0.0) AS slice_inf_u
  FROM `${OUTCOME_SLICES_RELATION}` AS o
  WHERE o.activity_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
    AND o.activity_time <= CURRENT_TIMESTAMP()
),
eff_oids AS (
  SELECT DISTINCT outcome_id
  FROM win_slices
),
jo AS (
  SELECT
    v.outcome_id,
    LOGICAL_AND(IF(v.s2, v.binary_pass, NULL)) AS s2_ok,
    COUNTIF(v.jc IS NULL) AS uj_c,
    SUM(v.jc) AS ej_u
  FROM `${OUTCOME_VERDICTS_RELATION}` AS v
  INNER JOIN eff_oids AS eo ON v.outcome_id = eo.outcome_id
  WHERE v.outcome_id IS NOT NULL
  GROUP BY 1
),
jt AS (
  SELECT
    v.trace_id,
    LOGICAL_AND(IF(v.s2, v.binary_pass, NULL)) AS s2_ok,
    COUNTIF(v.jc IS NULL) AS uj_c,
    SUM(v.jc) AS ej_u
  FROM `${OUTCOME_VERDICTS_RELATION}` AS v
  LEFT JOIN eff_oids AS eo ON v.outcome_id = eo.outcome_id
  WHERE v.outcome_id IS NULL OR eo.outcome_id IS NULL
  GROUP BY 1
),
toj AS (
  SELECT
    ot.outcome_id,
    COUNT(DISTINCT ot.trace_id) AS tr_cnt,
    SUM(COALESCE(jt.uj_c, 0)) AS tuj_c,
    SUM(COALESCE(jt.ej_u, 0.0) * ot.verdict_cost_share) AS tej_u,
    LOGICAL_AND(COALESCE(jt.s2_ok, TRUE)) AS ts2_ok
  FROM `${OUTCOME_TRACES_RELATION}` AS ot
  LEFT JOIN jt ON ot.trace_id = jt.trace_id
  GROUP BY 1
),
joined AS (
  SELECT
    s.*,
    ROW_NUMBER() OVER (PARTITION BY s.outcome_id ORDER BY s.apphub_application_id, s.source_mode, s.agent_name) AS out_rn,
    SUM(s.span_count) OVER (PARTITION BY s.outcome_id) AS out_sp,
    COUNT(*) OVER (PARTITION BY s.outcome_id) AS out_cnt,
    SUM(COALESCE(s.slice_sj_u, 0.0)) OVER (PARTITION BY s.outcome_id) AS out_sj,
    (
      MIN(IF(s.det_verified AND COALESCE(jo.s2_ok, TRUE) AND COALESCE(toj.ts2_ok, TRUE), 1, 0))
        OVER (PARTITION BY s.outcome_id) = 1
    ) AS is_verified,
    COALESCE(jo.uj_c, 0) + COALESCE(toj.tuj_c, 0) AS out_j_unp,
    COALESCE(jo.ej_u, 0.0) + COALESCE(toj.tej_u, 0.0) AS out_j_u,
    COALESCE(toj.tr_cnt, 0) AS out_tr_cnt,
    SUM(s.span_count) OVER (PARTITION BY s.apphub_application_id) AS app_sp,
    COUNT(*) OVER (PARTITION BY s.apphub_application_id) AS app_cnt,
    COALESCE(qc.bq_query_cost_usd, 0.0) AS app_bq_u
  FROM win_slices AS s
  LEFT JOIN jo ON s.outcome_id = jo.outcome_id
  LEFT JOIN toj ON s.outcome_id = toj.outcome_id
  LEFT JOIN `agent_eval.v_bq_query_cost_attribution` AS qc
    ON s.apphub_application_id = qc.apphub_application_id
)
SELECT
  j.outcome_id,
  j.apphub_application_id,
  j.source_mode,
  j.agent_name,
  j.outcome_status,
  j.is_verified,
  j.activity_time,
  j.trace_count,
  IF(j.out_rn = 1, IF(j.out_tr_cnt > 0, j.out_tr_cnt, j.trace_count), 0) AS outcome_trace_count,
  j.span_count,
  j.input_tokens,
  j.output_tokens,
  j.thinking_tokens,
  j.slice_unp + IF(j.out_rn = 1, j.out_j_unp, 0) AS unpriced_spans,
  (j.slice_unp > 0 OR j.out_j_unp > 0 OR j.slice_model_u IS NULL) AS has_unpriced,
  IF(
    j.slice_unp > 0 OR j.out_j_unp > 0 OR j.slice_model_u IS NULL,
    CAST(NULL AS FLOAT64),
    j.slice_model_u
  ) AS measured_model_cost_usd,
  IF(
    j.slice_unp > 0 OR j.out_j_unp > 0 OR j.slice_model_u IS NULL,
    CAST(NULL AS FLOAT64),
    j.slice_sj_u
      + GREATEST(0.0, j.out_j_u - j.out_sj)
        * IF(j.out_sp > 0, SAFE_DIVIDE(j.span_count, j.out_sp), SAFE_DIVIDE(1.0, j.out_cnt))
  ) AS measured_judge_cost_usd,
  j.slice_inf_u AS estimated_infra_cost_usd,
  j.app_bq_u * IF(j.app_sp > 0, SAFE_DIVIDE(j.span_count, j.app_sp), SAFE_DIVIDE(1.0, j.app_cnt)) AS bq_query_cost_usd
FROM joined AS j;

-- Thin app-level outcome roll-up adapter feeding `gold_calibrated_summary.sql` (`ai_inf_u` excludes BQ cost added by summary).
CREATE OR REPLACE VIEW `agent_eval.v_hub_app_outcomes` AS
SELECT
  apphub_application_id AS app_id,
  COUNT(DISTINCT outcome_id) AS otc,
  COUNT(DISTINCT IF(is_verified, outcome_id, NULL)) AS ovc,
  SUM(outcome_trace_count) AS total_traces,
  SUM(unpriced_spans) AS unp,
  IF(LOGICAL_OR(has_unpriced), CAST(NULL AS FLOAT64), SUM(measured_model_cost_usd)) AS model_u,
  IF(LOGICAL_OR(has_unpriced), CAST(NULL AS FLOAT64), SUM(measured_judge_cost_usd)) AS judge_u,
  SUM(estimated_infra_cost_usd) AS infra_u,
  IF(
    LOGICAL_OR(has_unpriced),
    CAST(NULL AS FLOAT64),
    SUM(measured_model_cost_usd + measured_judge_cost_usd)
  ) AS ai_u,
  IF(
    LOGICAL_OR(has_unpriced),
    CAST(NULL AS FLOAT64),
    SUM(measured_model_cost_usd + measured_judge_cost_usd + estimated_infra_cost_usd)
  ) AS ai_inf_u
FROM `${OUTCOME_ROLLUP_RELATION}`
GROUP BY 1;

-- Consolidated Hub Cost per Verified Outcome (thin select over `v_hub_outcome_rollup`).
CREATE OR REPLACE VIEW `agent_eval.v_hub_cost_per_verified_outcome` AS
SELECT
  apphub_application_id,
  COUNT(DISTINCT outcome_id) AS total_outcomes,
  COUNT(DISTINCT IF(is_verified, outcome_id, NULL)) AS verified_outcomes,
  COUNT(DISTINCT outcome_id) - COUNT(DISTINCT IF(is_verified, outcome_id, NULL)) AS unverified_or_failed_outcomes,
  SUM(outcome_trace_count) AS total_traces,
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
  ) AS total_cost_with_infra_usd,
  IF(
    LOGICAL_OR(has_unpriced),
    CAST(NULL AS FLOAT64),
    SAFE_DIVIDE(
      SUM(measured_model_cost_usd + measured_judge_cost_usd),
      NULLIF(COUNT(DISTINCT IF(is_verified, outcome_id, NULL)), 0)
    )
  ) AS cost_per_verified_outcome_ai_usd,
  IF(
    LOGICAL_OR(has_unpriced),
    CAST(NULL AS FLOAT64),
    SAFE_DIVIDE(
      SUM(measured_model_cost_usd + measured_judge_cost_usd + estimated_infra_cost_usd + bq_query_cost_usd),
      NULLIF(COUNT(DISTINCT IF(is_verified, outcome_id, NULL)), 0)
    )
  ) AS cost_per_verified_outcome_usd
FROM `agent_eval.v_hub_outcome_rollup`
GROUP BY 1;

-- Enterprise Cost per Verified Outcome by `(app, source_mode, agent_name)` (thin select over live roll-up).
CREATE OR REPLACE VIEW `agent_eval.v_enterprise_cost_per_verified_outcome` AS
SELECT
  apphub_application_id,
  source_mode,
  agent_name,
  COUNT(DISTINCT outcome_id) AS total_outcomes,
  COUNT(DISTINCT IF(is_verified, outcome_id, NULL)) AS verified_outcomes,
  COUNT(DISTINCT IF(NOT is_verified, outcome_id, NULL)) AS unverified_or_failed_outcomes,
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
  ) AS total_cost_with_infra_usd,
  IF(
    LOGICAL_OR(has_unpriced),
    CAST(NULL AS FLOAT64),
    SAFE_DIVIDE(
      SUM(measured_model_cost_usd + measured_judge_cost_usd),
      NULLIF(COUNT(DISTINCT IF(is_verified, outcome_id, NULL)), 0)
    )
  ) AS cost_per_verified_outcome_ai_usd,
  IF(
    LOGICAL_OR(has_unpriced),
    CAST(NULL AS FLOAT64),
    SAFE_DIVIDE(
      SUM(measured_model_cost_usd + measured_judge_cost_usd + estimated_infra_cost_usd + bq_query_cost_usd),
      NULLIF(COUNT(DISTINCT IF(is_verified, outcome_id, NULL)), 0)
    )
  ) AS cost_per_verified_outcome_usd
FROM `${LIVE_OUTCOME_ROLLUP_RELATION}`
GROUP BY 1, 2, 3;

-- Compatibility Cost per Verified Outcome projection (thin select over `v_enterprise_cost_per_verified_outcome`).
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
  cost_per_verified_outcome_usd
FROM `agent_eval.v_enterprise_cost_per_verified_outcome`;
