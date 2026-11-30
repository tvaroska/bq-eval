-- Gold Region-to-Hub Text-Free Hand-Off, Shared Verdict/Calibration Views, and Hub CPVO (`ADR-054`).
-- Strict open-only boundary: zero references to `silver_restricted`, `silver_internal`,
-- `agent_eval_internal`, Bronze landing tables, restricted tenant identifiers, or judge rationale text.

CREATE TABLE IF NOT EXISTS `agent_eval.gold_handoff_trace_eval` (
  trace_id STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  business_unit STRING,
  effective_risk_tier STRING,
  risk_tier STRING,
  outcome_id STRING,
  outcome_owner STRING,
  conversation_id STRING,
  previous_interaction_id STRING,
  trace_start_time TIMESTAMP NOT NULL,
  trace_end_time TIMESTAMP,
  trace_latency_ms FLOAT64,
  span_count INT64,
  model_call_count INT64,
  tool_call_count INT64,
  tool_error_count INT64,
  http_429_count INT64,
  content_missing_call_count INT64,
  platform_guardrail_blocks INT64,
  rule0_pass BOOL,
  is_loop_or_error_tail BOOL,
  is_healthy_slow_tail BOOL,
  primary_traffic_type STRING,
  weighted_burndown_tokens FLOAT64,
  production_inference_usd FLOAT64,
  conflict_escalation_usd FLOAT64,
  agent_gym_eval_usd FLOAT64,
  span_autorater_judge_usd FLOAT64,
  optimize_usd FLOAT64,
  unclassified_usd FLOAT64,
  unpriced_spans INT64,
  trace_span_cost_usd FLOAT64,
  sampling_mode STRING,
  sampling_probability FLOAT64,
  scaled_trace_weight FLOAT64,
  cache_hit_ratio FLOAT64,
  has_trace_payload BOOL NOT NULL,
  empty_prior_history BOOL NOT NULL,
  payload_read_incomplete BOOL NOT NULL,
  prior_turn_matched BOOL NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(trace_start_time)
CLUSTER BY business_unit, apphub_application_id, trace_id
OPTIONS (
  description = 'Text-free, tenant-free trace-grain region-to-hub Gold hand-off (omits restricted tenant identifier per Silver open boundary).'
);

CREATE TABLE IF NOT EXISTS `agent_eval.gold_handoff_outcomes` (
  outcome_id STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  business_unit STRING,
  source_mode STRING,
  agent_name STRING,
  outcome_status STRING,
  is_verified BOOL NOT NULL,
  activity_time TIMESTAMP NOT NULL,
  trace_count INT64,
  span_count INT64,
  input_tokens INT64,
  output_tokens INT64,
  thinking_tokens INT64,
  unpriced_spans INT64,
  model_cost_usd FLOAT64,
  span_judge_cost_usd FLOAT64,
  ai_cost_usd FLOAT64,
  infra_cost_usd FLOAT64,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(activity_time)
CLUSTER BY business_unit, apphub_application_id, outcome_id
OPTIONS (
  description = 'Text-free, tenant-free link-split outcome-slice region-to-hub Gold hand-off (omits restricted tenant identifier per Silver open boundary).'
);

CREATE TABLE IF NOT EXISTS `agent_eval.gold_handoff_outcome_traces` (
  outcome_id STRING NOT NULL,
  trace_id STRING NOT NULL,
  business_unit STRING,
  verdict_cost_share FLOAT64 NOT NULL,
  activity_time TIMESTAMP NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(activity_time)
CLUSTER BY business_unit, outcome_id, trace_id
OPTIONS (
  description = 'Text-free, tenant-free effective-outcome to trace membership bridge carrying pro-rata trace-verdict cost shares across linked and multi-outcome traces.'
);

-- Deduplicated, priced judge verdicts reading exclusively through `v_eval_verdicts_text_free`.
CREATE OR REPLACE VIEW `agent_eval.v_eval_verdict_priced` AS
WITH da AS (
  SELECT
    e.*,
    REGEXP_REPLACE(
      REGEXP_REPLACE(REGEXP_REPLACE(TRIM(e.judge_model), r'@.*$', ''), r'^.*/', ''),
      r'-(?:\d{3}|ga|rc|qcd|preview)$',
      ''
    ) AS jmn,
    (COALESCE(e.judge_status, 'SCORED') = 'SCORED' AND e.binary_pass IS NOT NULL) AS sc_ok,
    ROW_NUMBER() OVER (
      PARTITION BY
        e.trace_id,
        e.rubric_id,
        IF(
          COALESCE(e.judge_status, 'SCORED') = 'SCORED'
          AND e.binary_pass IS NOT NULL
          AND (e.ordinal_score IS NULL OR e.ordinal_score BETWEEN 1 AND 4),
          0,
          1
        )
      ORDER BY e.evaluated_at DESC
    ) AS lrn
  FROM (
    SELECT *
    FROM `agent_eval.v_eval_verdicts_text_free`
    WHERE NOT COALESCE(is_synthetic, FALSE)
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY COALESCE(eval_run_id, FORMAT_TIMESTAMP('%Y-%m-%d', evaluated_at)), trace_id, rubric_id
      ORDER BY IF(COALESCE(judge_status, 'SCORED') = 'SCORED' AND binary_pass IS NOT NULL, 0, 1) ASC, evaluated_at DESC
    ) = 1
  ) AS e
)
SELECT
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
  e.sc_ok,
  e.lrn,
  (e.sc_ok AND (e.ordinal_score IS NULL OR e.ordinal_score BETWEEN 1 AND 4) AND e.lrn = 1) AS s2,
  IF(
    e.judge_input_tokens IS NULL OR e.judge_output_tokens IS NULL OR (m.model_name IS NULL AND d.model_name IS NULL),
    CAST(NULL AS FLOAT64),
    ((e.judge_input_tokens / 1e6) * COALESCE(m.input_usd_per_1m, d.input_usd_per_1m))
      + (((e.judge_output_tokens + COALESCE(e.judge_thinking_tokens, 0)) / 1e6) * COALESCE(m.output_usd_per_1m, d.output_usd_per_1m))
  ) AS jc
FROM da AS e
LEFT JOIN `agent_eval.model_pricing_catalog` AS m
  ON e.jmn = m.model_name AND e.evaluated_at >= m.effective_start AND e.evaluated_at < m.effective_end
LEFT JOIN `agent_eval.v_default_model_pricing` AS d
  ON e.jmn = d.model_name
QUALIFY ROW_NUMBER() OVER (PARTITION BY e.eval_id ORDER BY m.effective_start DESC, m.effective_end ASC) = 1;

-- Single authoritative SME calibration, stratum Se/Sp, Gwet AC2, and cut-point agreement view.
CREATE OR REPLACE VIEW `agent_eval.v_eval_calibration_metrics` AS
WITH ssc AS (
  SELECT
    app_id,
    rubric_id,
    sb,
    SAFE_DIVIDE(tp, NULLIF(hp, 0)) AS stpr,
    SAFE_DIVIDE(tn, NULLIF(hn, 0)) AS stnr,
    SAFE_DIVIDE(tp + 1.0, hp + 2.0) AS se_a,
    SAFE_DIVIDE(tn + 1.0, hn + 2.0) AS sp_a,
    SAFE_DIVIDE(SAFE_DIVIDE(tp + 1.0, hp + 2.0) * (1.0 - SAFE_DIVIDE(tp + 1.0, hp + 2.0)), hp + 2.0) AS v_se,
    SAFE_DIVIDE(SAFE_DIVIDE(tn + 1.0, hn + 2.0) * (1.0 - SAFE_DIVIDE(tn + 1.0, hn + 2.0)), hn + 2.0) AS v_sp,
    (
      hp >= 5
      AND hn >= 5
      AND COALESCE(SAFE_DIVIDE(tp, NULLIF(hp, 0)) + SAFE_DIVIDE(tn, NULLIF(hn, 0)) - 1.0, 0.0) > 1e-6
      AND (SAFE_DIVIDE(tp + 1.0, hp + 2.0) + SAFE_DIVIDE(tn + 1.0, hn + 2.0) - 1.0) > 1e-6
    ) AS ok
  FROM (
    SELECT
      apphub_application_id AS app_id,
      rubric_id,
      CASE
        WHEN sampling_stratum IN ('ERROR_OR_SLA_TAIL', 'LOOP_OR_ERROR_TAIL', 'HEALTHY_SLOW') THEN 'T'
        WHEN sampling_stratum IN ('HEALTHY_POPULATION', 'HEALTHY', 'FULL_POPULATION')
          OR STARTS_WITH(COALESCE(sampling_stratum, ''), 'CANARY_') THEN 'H'
      END AS sb,
      COUNTIF(human_pass AND judge_pass) AS tp,
      COUNTIF(NOT human_pass AND NOT judge_pass) AS tn,
      COUNTIF(human_pass) AS hp,
      COUNTIF(NOT human_pass) AS hn
    FROM `agent_eval.sme_labels`
    WHERE rule0_pass = TRUE
      AND sampling_stratum IS NOT NULL
      AND human_pass IS NOT NULL
      AND judge_pass IS NOT NULL
    GROUP BY 1, 2, 3
  )
  WHERE sb IS NOT NULL
),
ssp AS (
  SELECT
    app_id,
    rubric_id,
    MAX(IF(sb = 'H', stpr, NULL)) AS htpr,
    MAX(IF(sb = 'H', stnr, NULL)) AS htnr,
    MAX(IF(sb = 'H', se_a, NULL)) AS hse_a,
    MAX(IF(sb = 'H', sp_a, NULL)) AS hsp_a,
    MAX(IF(sb = 'H', v_se, NULL)) AS hv_se,
    MAX(IF(sb = 'H', v_sp, NULL)) AS hv_sp,
    LOGICAL_OR(sb = 'H' AND ok) AS hok,
    MAX(IF(sb = 'T', stpr, NULL)) AS ttpr,
    MAX(IF(sb = 'T', stnr, NULL)) AS ttnr,
    MAX(IF(sb = 'T', se_a, NULL)) AS tse_a,
    MAX(IF(sb = 'T', sp_a, NULL)) AS tsp_a,
    MAX(IF(sb = 'T', v_se, NULL)) AS tv_se,
    MAX(IF(sb = 'T', v_sp, NULL)) AS tv_sp,
    LOGICAL_OR(sb = 'T' AND ok) AS tok
  FROM ssc
  GROUP BY 1, 2
),
so AS (
  SELECT
    app_id,
    rubric_id,
    on_c,
    bca,
    pa,
    (26.0 / 27.0) * (p1 * (1.0 - p1) + p2 * (1.0 - p2) + p3 * (1.0 - p3) + p4 * (1.0 - p4)) AS pe
  FROM (
    SELECT
      s.apphub_application_id AS app_id,
      s.rubric_id,
      COUNT(*) AS on_c,
      AVG(IF((s.human_ordinal_score >= COALESCE(r.passing_score, 3)) = (s.judge_ordinal_score >= COALESCE(r.passing_score, 3)), 1.0, 0.0)) AS bca,
      AVG(1.0 - POW(CAST(s.human_ordinal_score - s.judge_ordinal_score AS FLOAT64) / 3.0, 2)) AS pa,
      AVG(IF(s.human_ordinal_score = 1, 0.5, 0.0) + IF(s.judge_ordinal_score = 1, 0.5, 0.0)) AS p1,
      AVG(IF(s.human_ordinal_score = 2, 0.5, 0.0) + IF(s.judge_ordinal_score = 2, 0.5, 0.0)) AS p2,
      AVG(IF(s.human_ordinal_score = 3, 0.5, 0.0) + IF(s.judge_ordinal_score = 3, 0.5, 0.0)) AS p3,
      AVG(IF(s.human_ordinal_score = 4, 0.5, 0.0) + IF(s.judge_ordinal_score = 4, 0.5, 0.0)) AS p4
    FROM `agent_eval.sme_labels` AS s
    LEFT JOIN `agent_eval.rubrics` AS r ON s.rubric_id = r.rubric_id
    WHERE s.rule0_pass = TRUE
      AND s.human_ordinal_score BETWEEN 1 AND 4
      AND s.judge_ordinal_score BETWEEN 1 AND 4
    GROUP BY 1, 2
  )
),
sd AS (
  SELECT
    app_id,
    rubric_id,
    dn_c,
    pa,
    (26.0 / 27.0) * (p1 * (1.0 - p1) + p2 * (1.0 - p2) + p3 * (1.0 - p3) + p4 * (1.0 - p4)) AS pe
  FROM (
    SELECT
      apphub_application_id AS app_id,
      rubric_id,
      COUNT(*) AS dn_c,
      AVG(1.0 - POW(CAST(rater_a_score - rater_b_score AS FLOAT64) / 3.0, 2)) AS pa,
      AVG(IF(rater_a_score = 1, 0.5, 0.0) + IF(rater_b_score = 1, 0.5, 0.0)) AS p1,
      AVG(IF(rater_a_score = 2, 0.5, 0.0) + IF(rater_b_score = 2, 0.5, 0.0)) AS p2,
      AVG(IF(rater_a_score = 3, 0.5, 0.0) + IF(rater_b_score = 3, 0.5, 0.0)) AS p3,
      AVG(IF(rater_a_score = 4, 0.5, 0.0) + IF(rater_b_score = 4, 0.5, 0.0)) AS p4
    FROM `agent_eval.sme_labels`
    WHERE rule0_pass = TRUE
      AND rater_a_score BETWEEN 1 AND 4
      AND rater_b_score BETWEEN 1 AND 4
    GROUP BY 1, 2
  )
),
scm AS (
  SELECT
    app_id,
    rubric_id,
    tp,
    fn,
    tn,
    fp,
    SAFE_DIVIDE(tp, NULLIF(tp + fn, 0)) AS tpr,
    SAFE_DIVIDE(tn, NULLIF(tn + fp, 0)) AS tnr,
    mexp,
    ssn,
    sps,
    srv
  FROM (
    SELECT
      apphub_application_id AS app_id,
      rubric_id,
      COUNTIF(hj AND human_pass AND judge_pass) AS tp,
      COUNTIF(hj AND human_pass AND NOT judge_pass) AS fn,
      COUNTIF(hj AND NOT human_pass AND NOT judge_pass) AS tn,
      COUNTIF(hj AND NOT human_pass AND judge_pass) AS fp,
      MIN(validation_expiry_date) AS mexp,
      MAX(judge_model_snapshot_id) AS ssn,
      MAX(judge_prompt_sha256) AS sps,
      MAX(rubric_version) AS srv
    FROM (
      SELECT *, (human_pass IS NOT NULL AND judge_pass IS NOT NULL) AS hj
      FROM `agent_eval.sme_labels`
      WHERE rule0_pass = TRUE
    )
    GROUP BY 1, 2
  )
)
SELECT
  cm.app_id,
  cm.rubric_id,
  cm.tp,
  cm.fn,
  cm.tn,
  cm.fp,
  cm.tpr,
  cm.tnr,
  (cm.tpr + cm.tnr - 1.0) AS yj,
  cm.mexp,
  cm.ssn,
  cm.sps,
  cm.srv,
  COALESCE(o.on_c, 0) AS opairs,
  o.bca,
  COALESCE(d.dn_c, 0) AS dpairs,
  CASE
    WHEN COALESCE(o.on_c, 0) = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(1.0 - o.pe) < 1e-12 THEN 1.0
    ELSE SAFE_DIVIDE(o.pa - o.pe, 1.0 - o.pe)
  END AS gac2,
  CASE
    WHEN COALESCE(d.dn_c, 0) = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(1.0 - d.pe) < 1e-12 THEN 1.0
    ELSE SAFE_DIVIDE(d.pa - d.pe, 1.0 - d.pe)
  END AS sac2,
  p.htpr,
  p.htnr,
  p.hse_a,
  p.hsp_a,
  p.hv_se,
  p.hv_sp,
  COALESCE(p.hok, FALSE) AS hok,
  p.ttpr,
  p.ttnr,
  p.tse_a,
  p.tsp_a,
  p.tv_se,
  p.tv_sp,
  COALESCE(p.tok, FALSE) AS tok
FROM scm AS cm
LEFT JOIN so AS o ON cm.app_id = o.app_id AND cm.rubric_id = o.rubric_id
LEFT JOIN sd AS d ON cm.app_id = d.app_id AND cm.rubric_id = d.rubric_id
LEFT JOIN ssp AS p ON cm.app_id = p.app_id AND cm.rubric_id = p.rubric_id;
