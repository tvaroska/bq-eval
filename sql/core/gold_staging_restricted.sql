-- Gold Split-SA Restricted Staging (`ADR-044`, `ADR-048`, `ADR-049`):
-- Hidden trace/outcome-grain tables in `${GOLD_INTERNAL_DATASET}` carrying `(business_unit, tenant_id)` and 4 payload booleans,
-- populated by Restricted SA from `silver_restricted` and read via 2-hop Authorized Views in `agent_eval`.

CREATE SCHEMA IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}`
OPTIONS (description = 'Hidden trace/outcome-grain Gold staging tables accessed exclusively via Authorized Views in agent_eval.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` (
  trace_id STRING NOT NULL, apphub_application_id STRING NOT NULL, business_unit STRING, tenant_id STRING,
  effective_risk_tier STRING, risk_tier STRING, outcome_id STRING, outcome_owner STRING,
  conversation_id STRING, previous_interaction_id STRING, trace_start_time TIMESTAMP NOT NULL,
  trace_end_time TIMESTAMP, trace_latency_ms FLOAT64, span_count INT64, model_call_count INT64,
  tool_call_count INT64, tool_error_count INT64, http_429_count INT64, content_missing_call_count INT64,
  platform_guardrail_blocks INT64, rule0_pass BOOL, is_loop_or_error_tail BOOL, is_healthy_slow_tail BOOL,
  primary_traffic_type STRING, weighted_burndown_tokens FLOAT64, production_inference_usd FLOAT64,
  conflict_escalation_usd FLOAT64, agent_gym_eval_usd FLOAT64, span_autorater_judge_usd FLOAT64,
  optimize_usd FLOAT64, unclassified_usd FLOAT64, unpriced_spans INT64, trace_span_cost_usd FLOAT64,
  sampling_mode STRING, sampling_probability FLOAT64, scaled_trace_weight FLOAT64, cache_hit_ratio FLOAT64,
  has_trace_payload BOOL NOT NULL, empty_prior_history BOOL NOT NULL, payload_read_incomplete BOOL NOT NULL,
  prior_turn_matched BOOL NOT NULL, staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(trace_start_time)
CLUSTER BY business_unit, tenant_id, apphub_application_id, trace_id
OPTIONS (description = 'Restricted-SA trace-grain Gold evaluation staging carrying (business_unit, tenant_id) and 4 text-free payload booleans.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes` (
  outcome_id STRING NOT NULL, apphub_application_id STRING NOT NULL, business_unit STRING, tenant_id STRING,
  outcome_status STRING, is_verified BOOL NOT NULL, activity_time TIMESTAMP NOT NULL, unpriced_spans INT64,
  ai_cost_usd FLOAT64, infra_cost_usd FLOAT64, staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(activity_time)
CLUSTER BY business_unit, tenant_id, apphub_application_id, outcome_id
OPTIONS (description = 'Restricted-SA outcome-grain Gold staging carrying (business_unit, tenant_id) for tenant-safe CPVO.');

CREATE OR REPLACE PROCEDURE `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.refresh_gold_restricted_staging`(
  IN p_from_time TIMESTAMP,
  IN p_to_time TIMESTAMP
)
BEGIN
  DECLARE v_now TIMESTAMP DEFAULT CURRENT_TIMESTAMP();

  -- Read restricted Silver TVFs once into session TEMP TABLEs so downstream writes never re-scan Bronze.
  CREATE OR REPLACE TEMP TABLE _tmp_te AS SELECT * FROM `agent_eval.gold_trace_sql_evaluation`(p_from_time, p_to_time);
  CREATE OR REPLACE TEMP TABLE _tmp_tr_tenant AS SELECT trace_id, business_unit AS raw_business_unit, tenant_id FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces`(p_from_time, p_to_time);
  CREATE OR REPLACE TEMP TABLE _tmp_tp AS
  SELECT trace_id, previous_interaction_id, COALESCE(TO_JSON_STRING(prior_history), '') IN ('', 'null') AS empty_prior_history,
    NOT (COALESCE(turn_prompt_read_whole, TRUE) AND COALESCE(turn_context_read_whole, TRUE) AND COALESCE(turn_output_read_whole, TRUE) AND COALESCE(step_outputs_read_whole, TRUE) AND (previous_interaction_id IS NOT NULL OR COALESCE(prior_history_read_whole, TRUE))) AS payload_read_incomplete
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.trace_payloads`(p_from_time, p_to_time);

  CREATE OR REPLACE TEMP TABLE _tmp_prior_tp AS
  SELECT te.trace_id, te.conversation_id, te.trace_start_time
  FROM _tmp_te AS te
  INNER JOIN _tmp_tp AS tp ON te.trace_id = tp.trace_id
  UNION DISTINCT
  SELECT trace_id, conversation_id, trace_start_time
  FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval`
  WHERE has_trace_payload IS TRUE
    AND trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
    AND trace_start_time < p_to_time;

  BEGIN TRANSACTION;
    DELETE FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval`
    WHERE (trace_start_time >= p_from_time AND trace_start_time < p_to_time)
       OR (
         trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
         AND trace_start_time < TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
         AND trace_id IN (SELECT DISTINCT trace_id FROM _tmp_te)
       );

    INSERT INTO `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` (
      trace_id, apphub_application_id, business_unit, tenant_id, effective_risk_tier, risk_tier,
      outcome_id, outcome_owner, conversation_id, previous_interaction_id, trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      primary_traffic_type, weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio,
      has_trace_payload, empty_prior_history, payload_read_incomplete, prior_turn_matched, staged_at
    )
    SELECT
      te.trace_id, te.apphub_application_id, tt.raw_business_unit AS business_unit, tt.tenant_id,
      te.effective_risk_tier, te.risk_tier, te.outcome_id, te.outcome_owner, te.conversation_id,
      COALESCE(tp.previous_interaction_id, te.previous_interaction_id) AS previous_interaction_id,
      te.trace_start_time, te.trace_end_time, te.trace_latency_ms, te.span_count, te.model_call_count,
      te.tool_call_count, te.tool_error_count, te.http_429_count, te.content_missing_call_count,
      te.platform_guardrail_blocks, te.rule0_pass, te.is_loop_or_error_tail, te.is_healthy_slow_tail,
      te.primary_traffic_type, te.weighted_burndown_tokens, te.production_inference_usd,
      te.conflict_escalation_usd, te.agent_gym_eval_usd, te.span_autorater_judge_usd, te.optimize_usd,
      te.unclassified_usd, te.unpriced_spans, te.trace_span_cost_usd, te.sampling_mode,
      te.sampling_probability, te.scaled_trace_weight, te.cache_hit_ratio,
      (tp.trace_id IS NOT NULL) AS has_trace_payload,
      COALESCE(tp.empty_prior_history, TRUE) AS empty_prior_history,
      COALESCE(tp.payload_read_incomplete, FALSE) AS payload_read_incomplete,
      COALESCE((ptp.trace_id IS NOT NULL) OR (te.conversation_id IS NOT NULL AND pconv.min_payload_ts < te.trace_start_time), FALSE) AS prior_turn_matched,
      v_now AS staged_at
    FROM _tmp_te AS te
    LEFT JOIN _tmp_tr_tenant AS tt ON te.trace_id = tt.trace_id
    LEFT JOIN _tmp_tp AS tp ON te.trace_id = tp.trace_id
    LEFT JOIN (SELECT DISTINCT trace_id FROM _tmp_prior_tp) AS ptp
      ON tp.previous_interaction_id IS NOT NULL AND tp.previous_interaction_id != te.trace_id AND ptp.trace_id = tp.previous_interaction_id
    LEFT JOIN (SELECT conversation_id, MIN(trace_start_time) AS min_payload_ts FROM _tmp_prior_tp WHERE conversation_id IS NOT NULL GROUP BY conversation_id) AS pconv
      ON te.conversation_id = pconv.conversation_id;
  COMMIT TRANSACTION;

  CREATE OR REPLACE TEMP TABLE _tmp_outcomes AS
  SELECT
    o.outcome_id, COALESCE(o.outcome_owner, te_agg.apphub_application_id, 'unregistered_app') AS apphub_application_id, o.business_unit,
    CASE WHEN COALESCE(te_agg.tenant_cnt, 0) > 1 OR COALESCE(ev_agg.tenant_cnt, 0) > 1 THEN CAST(NULL AS STRING) WHEN te_agg.single_tenant IS NOT NULL AND ev_agg.single_tenant IS NOT NULL AND te_agg.single_tenant != ev_agg.single_tenant THEN CAST(NULL AS STRING) ELSE COALESCE(te_agg.single_tenant, ev_agg.single_tenant) END AS tenant_id,
    COALESCE(o.outcome_status, IF(o.is_closed, 'unknown', 'open')) AS outcome_status,
    COALESCE(o.is_closed AND COALESCE(o.outcome_status, 'unknown') = 'succeeded' AND COALESCE(o.trace_count, 0) > 0 AND o.root_error_trace_count = 0 AND o.failed_trace_count = 0 AND o.rootless_trace_count = 0 AND COALESCE(te_agg.all_r0, FALSE) AND COALESCE(ev_agg.ev_ok, TRUE) AND COALESCE(s2_out.s2_ok, TRUE) AND COALESCE(te_agg.all_trace_s2_ok, TRUE), FALSE) AS is_verified,
    COALESCE(o.close_time, o.open_time, te_agg.first_trace_time, p_from_time) AS activity_time,
    COALESCE(te_agg.unpriced_spans, 0) AS unpriced_spans, te_agg.ai_cost_usd, 0.0 AS infra_cost_usd, v_now AS staged_at
  FROM (SELECT * FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.outcomes`(p_from_time, p_to_time) QUALIFY ROW_NUMBER() OVER (PARTITION BY outcome_id ORDER BY is_closed DESC, close_time DESC) = 1) AS o
  LEFT JOIN (
    SELECT st.outcome_id, MAX(st.apphub_application_id) AS apphub_application_id, COUNT(DISTINCT st.tenant_id) AS tenant_cnt, MIN(st.tenant_id) AS single_tenant, MIN(st.trace_start_time) AS first_trace_time,
      LOGICAL_AND(COALESCE(st.rule0_pass, FALSE)) AS all_r0, COALESCE(LOGICAL_AND(s2t.s2_ok), TRUE) AS all_trace_s2_ok,
      SUM(COALESCE(st.unpriced_spans, 0)) AS unpriced_spans, IF(COUNTIF(st.trace_span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(st.trace_span_cost_usd)) AS ai_cost_usd
    FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` AS st
    LEFT JOIN (
      SELECT trace_id, LOGICAL_AND(binary_pass) AS s2_ok FROM (
        SELECT trace_id, rubric_id, binary_pass FROM `agent_eval.eval_results`
        WHERE NOT COALESCE(is_synthetic, FALSE) AND outcome_id IS NULL AND COALESCE(judge_status, 'SCORED') = 'SCORED' AND binary_pass IS NOT NULL AND (ordinal_score IS NULL OR ordinal_score BETWEEN 1 AND 4)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY trace_id, rubric_id ORDER BY evaluated_at DESC) = 1
      ) GROUP BY trace_id
    ) AS s2t ON st.trace_id = s2t.trace_id
    WHERE st.outcome_id IS NOT NULL AND st.trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${OUTCOME_LOOKBACK_DAYS} DAY) AND st.trace_start_time < TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
    GROUP BY st.outcome_id
  ) AS te_agg ON o.outcome_id = te_agg.outcome_id
  LEFT JOIN (
    SELECT outcome_id, COUNT(DISTINCT tenant_id) AS tenant_cnt, MIN(tenant_id) AS single_tenant,
      LOGICAL_AND(CASE WHEN event_type IN ('outcome.closed', 'gen_ai.evaluation.result') AND JSON_VALUE(labels, '$.evaluation_score_label') IS NOT NULL AND LOWER(JSON_VALUE(labels, '$.evaluation_score_label')) NOT IN ('true', 'verified', 'pass') THEN FALSE ELSE TRUE END) AS ev_ok
    FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.events`(p_from_time, p_to_time) WHERE outcome_id IS NOT NULL GROUP BY outcome_id
  ) AS ev_agg ON o.outcome_id = ev_agg.outcome_id
  LEFT JOIN (
    SELECT outcome_id, LOGICAL_AND(binary_pass) AS s2_ok FROM (
      SELECT outcome_id, trace_id, rubric_id, binary_pass FROM `agent_eval.eval_results`
      WHERE NOT COALESCE(is_synthetic, FALSE) AND outcome_id IS NOT NULL AND COALESCE(judge_status, 'SCORED') = 'SCORED' AND binary_pass IS NOT NULL AND (ordinal_score IS NULL OR ordinal_score BETWEEN 1 AND 4)
      QUALIFY ROW_NUMBER() OVER (PARTITION BY outcome_id, trace_id, rubric_id ORDER BY evaluated_at DESC) = 1
    ) GROUP BY outcome_id
  ) AS s2_out ON o.outcome_id = s2_out.outcome_id
  LEFT JOIN `agent_eval.workload_thresholds` AS wt ON COALESCE(o.outcome_owner, te_agg.apphub_application_id, 'unregistered_app') = wt.apphub_application_id
  WHERE NOT COALESCE(wt.is_external_counterparty, FALSE);

  BEGIN TRANSACTION;
    DELETE FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes`
    WHERE (activity_time >= p_from_time AND activity_time < p_to_time)
       OR outcome_id IN (SELECT outcome_id FROM _tmp_outcomes);

    INSERT INTO `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes` (
      outcome_id, apphub_application_id, business_unit, tenant_id, outcome_status,
      is_verified, activity_time, unpriced_spans, ai_cost_usd, infra_cost_usd, staged_at
    )
    SELECT
      outcome_id, apphub_application_id, business_unit, tenant_id, outcome_status,
      is_verified, activity_time, unpriced_spans, ai_cost_usd, infra_cost_usd, staged_at
    FROM _tmp_outcomes;
  COMMIT TRANSACTION;
END;

-- 2-hop Authorized View filtering `(business_unit, tenant_id)` BEFORE exposing trace rows.
CREATE OR REPLACE VIEW `agent_eval.v_staged_trace_eval` AS
SELECT
  t.trace_id, t.apphub_application_id, t.business_unit, t.tenant_id,
  t.effective_risk_tier, t.risk_tier, t.outcome_id, t.outcome_owner,
  t.conversation_id, t.previous_interaction_id, t.trace_start_time, t.trace_end_time,
  t.trace_latency_ms, t.span_count, t.model_call_count, t.tool_call_count,
  t.tool_error_count, t.http_429_count, t.content_missing_call_count,
  t.platform_guardrail_blocks, t.rule0_pass, t.is_loop_or_error_tail,
  t.is_healthy_slow_tail, t.primary_traffic_type, t.weighted_burndown_tokens,
  t.production_inference_usd, t.conflict_escalation_usd, t.agent_gym_eval_usd,
  t.span_autorater_judge_usd, t.optimize_usd, t.unclassified_usd,
  t.unpriced_spans, t.trace_span_cost_usd, t.sampling_mode, t.sampling_probability,
  t.scaled_trace_weight, t.cache_hit_ratio,
  t.has_trace_payload, t.empty_prior_history, t.payload_read_incomplete,
  t.prior_turn_matched, t.staged_at
FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` AS t
WHERE EXISTS (
  SELECT 1
  FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.unit_entitlements` AS ue
  WHERE LOWER(ue.principal_email) = LOWER(SESSION_USER())
    AND ue.business_unit = COALESCE(t.business_unit, '__unowned__')
    AND (ue.tenant_id = '*' OR ue.tenant_id = t.tenant_id)
);

-- 2-hop Authorized Summary View: filters `(business_unit, tenant_id)` FIRST, then applies live stratum calibration & gates.
CREATE OR REPLACE VIEW `agent_eval.v_staged_agent_eval_and_finops_summary` AS
WITH entitled_traces AS (
  SELECT
    t.*,
    t.primary_traffic_type IN ('production_inference', 'conflict_escalation') AS isp,
    (t.primary_traffic_type IN ('production_inference', 'conflict_escalation') AND COALESCE(t.rule0_pass, FALSE)) AS pr0,
    (COALESCE(t.is_loop_or_error_tail, FALSE) OR COALESCE(t.is_healthy_slow_tail, FALSE)) AS ist,
    CASE
      WHEN COALESCE(t.sampling_mode, 'full') = 'full' THEN 1.0
      WHEN t.scaled_trace_weight IS NOT NULL THEN t.scaled_trace_weight
      WHEN t.sampling_probability IS NOT NULL AND t.sampling_probability > 0.0 THEN SAFE_DIVIDE(1.0, t.sampling_probability)
      ELSE CAST(NULL AS FLOAT64)
    END AS eff_wt
  FROM `agent_eval.v_staged_trace_eval` AS t
),
entitled_outcomes AS (
  SELECT o.*
  FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes` AS o
  WHERE EXISTS (
    SELECT 1
    FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.unit_entitlements` AS ue
    WHERE LOWER(ue.principal_email) = LOWER(SESSION_USER())
      AND ue.business_unit = COALESCE(o.business_unit, '__unowned__')
      AND (ue.tenant_id = '*' OR ue.tenant_id = o.tenant_id)
  )
),
da AS (
  SELECT e.*,
    REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(e.judge_model), r'@.*$', ''), r'^.*/', ''), r'-(?:\d{3}|ga|rc|qcd|preview)$', '') AS jmn,
    (COALESCE(e.judge_status, 'SCORED') = 'SCORED' AND e.binary_pass IS NOT NULL) AS sc_ok,
    ROW_NUMBER() OVER (PARTITION BY e.trace_id, e.rubric_id, IF(COALESCE(e.judge_status, 'SCORED') = 'SCORED' AND e.binary_pass IS NOT NULL AND (e.ordinal_score IS NULL OR e.ordinal_score BETWEEN 1 AND 4), 0, 1) ORDER BY e.evaluated_at DESC) AS lrn
  FROM (
    SELECT er.*
    FROM `agent_eval.eval_results` AS er
    INNER JOIN (SELECT DISTINCT trace_id FROM entitled_traces) AS et ON er.trace_id = et.trace_id
    WHERE NOT COALESCE(er.is_synthetic, FALSE)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY COALESCE(er.eval_run_id, FORMAT_TIMESTAMP('%Y-%m-%d', er.evaluated_at)), er.trace_id, er.rubric_id ORDER BY IF(COALESCE(er.judge_status, 'SCORED') = 'SCORED' AND er.binary_pass IS NOT NULL, 0, 1) ASC, er.evaluated_at DESC) = 1
  ) AS e
),
dp AS (
  SELECT e.eval_id, e.apphub_application_id AS app_id, e.rubric_id, e.trace_id, e.outcome_id, e.sc_ok,
    (e.sc_ok AND (e.ordinal_score IS NULL OR e.ordinal_score BETWEEN 1 AND 4) AND e.lrn = 1) AS s2, e.binary_pass,
    IF(
      e.judge_input_tokens IS NULL OR e.judge_output_tokens IS NULL OR (m.model_name IS NULL AND d.model_name IS NULL),
      CAST(NULL AS FLOAT64),
      ((e.judge_input_tokens / 1e6) * COALESCE(m.input_usd_per_1m, d.input_usd_per_1m))
        + (((e.judge_output_tokens + COALESCE(e.judge_thinking_tokens, 0)) / 1e6) * COALESCE(m.output_usd_per_1m, d.output_usd_per_1m))
    ) AS jc
  FROM da AS e
  LEFT JOIN `agent_eval.model_pricing_catalog` AS m ON e.jmn = m.model_name AND e.evaluated_at >= m.effective_start AND e.evaluated_at < m.effective_end
  LEFT JOIN `agent_eval.v_default_model_pricing` AS d ON e.jmn = d.model_name
  QUALIFY ROW_NUMBER() OVER (PARTITION BY e.eval_id ORDER BY m.effective_start DESC, m.effective_end ASC) = 1
),
js AS (SELECT app_id, rubric_id, COUNTIF(jc IS NULL) AS uj_c, IF(COUNTIF(jc IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(jc)) AS ej_u FROM dp WHERE sc_ok GROUP BY 1, 2),
ajs AS (SELECT app_id, COUNTIF(jc IS NULL) AS auj_c, IF(COUNTIF(jc IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(jc)) AS aej_u FROM dp GROUP BY 1),
ler AS (
  SELECT apphub_application_id AS app_id, rubric_id, trace_id, binary_pass, judge_model_snapshot_id, judge_prompt_sha256, rubric_version
  FROM da WHERE sc_ok AND (ordinal_score IS NULL OR ordinal_score BETWEEN 1 AND 4)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY apphub_application_id, trace_id, rubric_id ORDER BY evaluated_at DESC) = 1
),
ert AS (SELECT app_id, rubric_id, COUNT(*) AS rc FROM ler GROUP BY 1, 2),
jo AS (SELECT outcome_id, LOGICAL_AND(IF(s2, binary_pass, NULL)) AS s2_ok, COUNTIF(jc IS NULL) AS uj_c, SUM(jc) AS ej_u FROM dp WHERE outcome_id IS NOT NULL GROUP BY 1),
jt AS (SELECT trace_id, LOGICAL_AND(IF(s2, binary_pass, NULL)) AS s2_ok, COUNTIF(jc IS NULL) AS uj_c, SUM(jc) AS ej_u FROM dp WHERE outcome_id IS NULL GROUP BY 1),
tm AS (
  SELECT
    t.apphub_application_id AS app_id, js.rubric_id AS jmr_id, COALESCE(js.rubric_id, 'groundedness_4pt_v1') AS rubric_id, MIN(t.effective_risk_tier) AS eff_rt,
    COUNT(*) AS tot_t, COUNTIF(t.isp) AS prod_t, COUNTIF(t.pr0) AS pr0_t, COUNTIF(t.pr0 AND t.eff_wt IS NULL) AS m_wt,
    COUNTIF(t.pr0 AND t.has_trace_payload AND (t.payload_read_incomplete OR (t.previous_interaction_id IS NOT NULL AND t.empty_prior_history AND NOT t.prior_turn_matched))) AS msess,
    COUNTIF(t.pr0 AND t.ist) AS tp_c, COUNTIF(t.pr0 AND NOT t.ist) AS hp_c,
    SUM(IF(t.pr0 AND t.ist, COALESCE(t.eff_wt, 0.0), 0.0)) AS tw, SUM(IF(t.pr0 AND NOT t.ist, COALESCE(t.eff_wt, 0.0), 0.0)) AS hw,
    COUNTIF(t.pr0 AND ea.trace_id IS NOT NULL AND t.ist) AS tj_c,
    SAFE_DIVIDE(SUM(CASE WHEN t.pr0 AND ea.trace_id IS NOT NULL AND t.ist THEN t.eff_wt * IF(ea.binary_pass, 1.0, 0.0) END), NULLIF(SUM(CASE WHEN t.pr0 AND ea.trace_id IS NOT NULL AND t.ist THEN t.eff_wt END), 0.0)) AS t_pr,
    COUNTIF(t.pr0 AND ea.trace_id IS NOT NULL AND NOT t.ist) AS hj_c,
    SAFE_DIVIDE(SUM(CASE WHEN t.pr0 AND ea.trace_id IS NOT NULL AND NOT t.ist THEN t.eff_wt * IF(ea.binary_pass, 1.0, 0.0) END), NULLIF(SUM(CASE WHEN t.pr0 AND ea.trace_id IS NOT NULL AND NOT t.ist THEN t.eff_wt END), 0.0)) AS h_pr,
    COUNT(ea.trace_id) AS m_cnt, AVG(IF(t.rule0_pass, 1.0, 0.0)) AS r0_pr, AVG(IF(t.tool_error_count = 0, 1.0, 0.0)) AS ts_r,
    MAX(IF(t.pr0, ea.judge_model_snapshot_id, NULL)) AS jsn, MAX(IF(t.pr0, ea.judge_prompt_sha256, NULL)) AS jps, MAX(IF(t.pr0, ea.rubric_version, NULL)) AS jrv,
    APPROX_QUANTILES(t.trace_latency_ms, 100)[OFFSET(95)] AS p95_ms, COALESCE(AVG(t.cache_hit_ratio), 0.0) AS chr,
    SUM(t.weighted_burndown_tokens) AS wbt, SUM(COALESCE(t.unpriced_spans, 0)) AS tr_unp,
    IF(COUNTIF(t.production_inference_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(t.production_inference_usd)) AS pi_u,
    IF(COUNTIF(t.conflict_escalation_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(t.conflict_escalation_usd)) AS ce_u,
    IF(COUNTIF(t.agent_gym_eval_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(t.agent_gym_eval_usd)) AS ag_u,
    IF(COUNTIF(t.span_autorater_judge_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(t.span_autorater_judge_usd)) AS saj_u,
    IF(COUNTIF(t.optimize_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(t.optimize_usd)) AS op_u,
    IF(COUNTIF(t.unclassified_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(t.unclassified_usd)) AS un_u
  FROM entitled_traces AS t
  LEFT JOIN js ON t.apphub_application_id = js.app_id
  LEFT JOIN ler AS ea ON js.rubric_id IS NOT NULL AND t.trace_id = ea.trace_id AND js.app_id = ea.app_id AND js.rubric_id = ea.rubric_id
  GROUP BY 1, 2
),
ssc AS (
  SELECT app_id, rubric_id, sb, SAFE_DIVIDE(tp, NULLIF(hp, 0)) AS stpr, SAFE_DIVIDE(tn, NULLIF(hn, 0)) AS stnr,
    SAFE_DIVIDE(tp + 1.0, hp + 2.0) AS se_a, SAFE_DIVIDE(tn + 1.0, hn + 2.0) AS sp_a,
    SAFE_DIVIDE(SAFE_DIVIDE(tp + 1.0, hp + 2.0) * (1.0 - SAFE_DIVIDE(tp + 1.0, hp + 2.0)), hp + 2.0) AS v_se,
    SAFE_DIVIDE(SAFE_DIVIDE(tn + 1.0, hn + 2.0) * (1.0 - SAFE_DIVIDE(tn + 1.0, hn + 2.0)), hn + 2.0) AS v_sp,
    (hp >= 5 AND hn >= 5 AND COALESCE(SAFE_DIVIDE(tp, NULLIF(hp, 0)) + SAFE_DIVIDE(tn, NULLIF(hn, 0)) - 1.0, 0.0) > 1e-6 AND (SAFE_DIVIDE(tp + 1.0, hp + 2.0) + SAFE_DIVIDE(tn + 1.0, hn + 2.0) - 1.0) > 1e-6) AS ok
  FROM (
    SELECT apphub_application_id AS app_id, rubric_id,
      CASE
        WHEN sampling_stratum IN ('ERROR_OR_SLA_TAIL', 'LOOP_OR_ERROR_TAIL', 'HEALTHY_SLOW') THEN 'ERROR_OR_SLA_TAIL'
        WHEN sampling_stratum IN ('HEALTHY_POPULATION', 'HEALTHY', 'FULL_POPULATION') OR STARTS_WITH(COALESCE(sampling_stratum, ''), 'CANARY_') THEN 'HEALTHY_POPULATION'
      END AS sb,
      COUNTIF(human_pass AND judge_pass) AS tp, COUNTIF(NOT human_pass AND NOT judge_pass) AS tn, COUNTIF(human_pass) AS hp, COUNTIF(NOT human_pass) AS hn
    FROM `agent_eval.sme_labels` WHERE rule0_pass = TRUE AND sampling_stratum IS NOT NULL AND human_pass IS NOT NULL AND judge_pass IS NOT NULL GROUP BY 1, 2, 3
  ) WHERE sb IS NOT NULL
),
ssp AS (
  SELECT app_id, rubric_id,
    MAX(IF(sb = 'HEALTHY_POPULATION', stpr, NULL)) AS htpr, MAX(IF(sb = 'HEALTHY_POPULATION', stnr, NULL)) AS htnr,
    MAX(IF(sb = 'HEALTHY_POPULATION', se_a, NULL)) AS hse_a, MAX(IF(sb = 'HEALTHY_POPULATION', sp_a, NULL)) AS hsp_a,
    MAX(IF(sb = 'HEALTHY_POPULATION', v_se, NULL)) AS hv_se, MAX(IF(sb = 'HEALTHY_POPULATION', v_sp, NULL)) AS hv_sp,
    LOGICAL_OR(sb = 'HEALTHY_POPULATION' AND ok) AS hok,
    MAX(IF(sb = 'ERROR_OR_SLA_TAIL', stpr, NULL)) AS ttpr, MAX(IF(sb = 'ERROR_OR_SLA_TAIL', stnr, NULL)) AS ttnr,
    MAX(IF(sb = 'ERROR_OR_SLA_TAIL', se_a, NULL)) AS tse_a, MAX(IF(sb = 'ERROR_OR_SLA_TAIL', sp_a, NULL)) AS tsp_a,
    MAX(IF(sb = 'ERROR_OR_SLA_TAIL', v_se, NULL)) AS tv_se, MAX(IF(sb = 'ERROR_OR_SLA_TAIL', v_sp, NULL)) AS tv_sp,
    LOGICAL_OR(sb = 'ERROR_OR_SLA_TAIL' AND ok) AS tok
  FROM ssc GROUP BY 1, 2
),
jmr AS (
  SELECT m.*, (m.tj_c + m.hj_c) AS jsmp,
    IF(m.jmr_id IS NULL, FALSE, m.m_wt > 0 OR (m.tj_c + m.hj_c) = 0 OR (m.hp_c = 0 AND m.tp_c = 0) OR (m.hp_c > 0 AND (m.hj_c = 0 OR m.hj_c > m.hp_c)) OR (m.tp_c > 0 AND (m.tj_c = 0 OR m.tj_c > m.tp_c)) OR (m.hp_c = 0 AND m.hj_c > 0) OR (m.tp_c = 0 AND m.tj_c > 0) OR COALESCE(ert.rc, 0) > m.m_cnt) AS incs,
    SAFE_DIVIDE(m.hw, NULLIF(m.hw + m.tw, 0.0)) AS wh, SAFE_DIVIDE(m.tw, NULLIF(m.hw + m.tw, 0.0)) AS wt,
    ssp.htpr, ssp.htnr, ssp.hse_a, ssp.hsp_a, ssp.hv_se, ssp.hv_sp, COALESCE(ssp.hok, FALSE) AS hok,
    ssp.ttpr, ssp.ttnr, ssp.tse_a, ssp.tsp_a, ssp.tv_se, ssp.tv_sp, COALESCE(ssp.tok, FALSE) AS tok
  FROM tm AS m LEFT JOIN ert ON m.app_id = ert.app_id AND m.jmr_id = ert.rubric_id LEFT JOIN ssp ON m.app_id = ssp.app_id AND m.jmr_id = ssp.rubric_id
),
so AS (
  SELECT app_id, rubric_id, on_c, bca, pa, (26.0 / 27.0) * (p1 * (1.0 - p1) + p2 * (1.0 - p2) + p3 * (1.0 - p3) + p4 * (1.0 - p4)) AS pe
  FROM (
    SELECT s.apphub_application_id AS app_id, s.rubric_id, COUNT(*) AS on_c,
      AVG(IF((s.human_ordinal_score >= COALESCE(r.passing_score, 3)) = (s.judge_ordinal_score >= COALESCE(r.passing_score, 3)), 1.0, 0.0)) AS bca,
      AVG(1.0 - POW(CAST(s.human_ordinal_score - s.judge_ordinal_score AS FLOAT64) / 3.0, 2)) AS pa,
      AVG(IF(s.human_ordinal_score = 1, 0.5, 0.0) + IF(s.judge_ordinal_score = 1, 0.5, 0.0)) AS p1,
      AVG(IF(s.human_ordinal_score = 2, 0.5, 0.0) + IF(s.judge_ordinal_score = 2, 0.5, 0.0)) AS p2,
      AVG(IF(s.human_ordinal_score = 3, 0.5, 0.0) + IF(s.judge_ordinal_score = 3, 0.5, 0.0)) AS p3,
      AVG(IF(s.human_ordinal_score = 4, 0.5, 0.0) + IF(s.judge_ordinal_score = 4, 0.5, 0.0)) AS p4
    FROM `agent_eval.sme_labels` AS s LEFT JOIN `agent_eval.rubrics` AS r ON s.rubric_id = r.rubric_id
    WHERE s.rule0_pass = TRUE AND s.human_ordinal_score BETWEEN 1 AND 4 AND s.judge_ordinal_score BETWEEN 1 AND 4 GROUP BY 1, 2
  )
),
sd AS (
  SELECT app_id, rubric_id, dn_c, pa, (26.0 / 27.0) * (p1 * (1.0 - p1) + p2 * (1.0 - p2) + p3 * (1.0 - p3) + p4 * (1.0 - p4)) AS pe
  FROM (
    SELECT apphub_application_id AS app_id, rubric_id, COUNT(*) AS dn_c,
      AVG(1.0 - POW(CAST(rater_a_score - rater_b_score AS FLOAT64) / 3.0, 2)) AS pa,
      AVG(IF(rater_a_score = 1, 0.5, 0.0) + IF(rater_b_score = 1, 0.5, 0.0)) AS p1,
      AVG(IF(rater_a_score = 2, 0.5, 0.0) + IF(rater_b_score = 2, 0.5, 0.0)) AS p2,
      AVG(IF(rater_a_score = 3, 0.5, 0.0) + IF(rater_b_score = 3, 0.5, 0.0)) AS p3,
      AVG(IF(rater_a_score = 4, 0.5, 0.0) + IF(rater_b_score = 4, 0.5, 0.0)) AS p4
    FROM `agent_eval.sme_labels` WHERE rule0_pass = TRUE AND rater_a_score BETWEEN 1 AND 4 AND rater_b_score BETWEEN 1 AND 4 GROUP BY 1, 2
  )
),
scm AS (
  SELECT app_id, rubric_id, tp, fn, tn, fp, SAFE_DIVIDE(tp, NULLIF(tp + fn, 0)) AS tpr, SAFE_DIVIDE(tn, NULLIF(tn + fp, 0)) AS tnr, mexp, ssn, sps, srv
  FROM (
    SELECT apphub_application_id AS app_id, rubric_id,
      COUNTIF(hj AND human_pass AND judge_pass) AS tp, COUNTIF(hj AND human_pass AND NOT judge_pass) AS fn,
      COUNTIF(hj AND NOT human_pass AND NOT judge_pass) AS tn, COUNTIF(hj AND NOT human_pass AND judge_pass) AS fp,
      MIN(validation_expiry_date) AS mexp, MAX(judge_model_snapshot_id) AS ssn, MAX(judge_prompt_sha256) AS sps, MAX(rubric_version) AS srv
    FROM (SELECT *, (human_pass IS NOT NULL AND judge_pass IS NOT NULL) AS hj FROM `agent_eval.sme_labels` WHERE rule0_pass = TRUE) GROUP BY 1, 2
  )
),
scal AS (
  SELECT cm.*, COALESCE(o.on_c, 0) AS opairs, o.bca, COALESCE(d.dn_c, 0) AS dpairs,
    CASE WHEN COALESCE(o.on_c, 0) = 0 THEN NULL WHEN ABS(1.0 - o.pe) < 1e-12 THEN 1.0 ELSE SAFE_DIVIDE(o.pa - o.pe, 1.0 - o.pe) END AS gac2,
    CASE WHEN COALESCE(d.dn_c, 0) = 0 THEN NULL WHEN ABS(1.0 - d.pe) < 1e-12 THEN 1.0 ELSE SAFE_DIVIDE(d.pa - d.pe, 1.0 - d.pe) END AS sac2
  FROM scm AS cm LEFT JOIN so AS o ON cm.app_id = o.app_id AND cm.rubric_id = o.rubric_id LEFT JOIN sd AS d ON cm.app_id = d.app_id AND cm.rubric_id = d.rubric_id
),
aa AS (
  SELECT app_id, risk_tier, validation_expiry_date FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry`
  WHERE effective_to IS NULL QUALIFY ROW_NUMBER() OVER (PARTITION BY app_id ORDER BY effective_from DESC) = 1
),
tr_out_j AS (
  SELECT et.outcome_id, SUM(COALESCE(jt.uj_c, 0)) AS tuj_c, SUM(COALESCE(jt.ej_u, 0.0)) AS tej_u,
    LOGICAL_AND(COALESCE(jt.s2_ok, TRUE)) AS ts2_ok,
    SUM(COALESCE(et.span_autorater_judge_usd, 0.0)) AS out_sj
  FROM (
    SELECT outcome_id, trace_id, span_autorater_judge_usd
    FROM entitled_traces WHERE outcome_id IS NOT NULL
  ) AS et
  LEFT JOIN jt ON et.trace_id = jt.trace_id
  GROUP BY 1
),
app_outcomes AS (
  SELECT
    o.apphub_application_id AS app_id,
    COUNT(DISTINCT o.outcome_id) AS otc,
    COUNT(DISTINCT IF(o.is_verified AND COALESCE(jo.s2_ok, TRUE) AND COALESCE(toj.ts2_ok, TRUE), o.outcome_id, NULL)) AS ovc,
    IF(
      SUM(COALESCE(o.unpriced_spans, 0) + COALESCE(jo.uj_c, 0) + COALESCE(toj.tuj_c, 0)) > 0 OR COUNTIF(o.ai_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(COALESCE(o.ai_cost_usd, 0.0) + GREATEST(0.0, (COALESCE(jo.ej_u, 0.0) + COALESCE(toj.tej_u, 0.0)) - COALESCE(toj.out_sj, 0.0)))
    ) AS ai_u,
    IF(
      SUM(COALESCE(o.unpriced_spans, 0) + COALESCE(jo.uj_c, 0) + COALESCE(toj.tuj_c, 0)) > 0 OR COUNTIF(o.ai_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(COALESCE(o.ai_cost_usd, 0.0) + COALESCE(o.infra_cost_usd, 0.0) + GREATEST(0.0, (COALESCE(jo.ej_u, 0.0) + COALESCE(toj.tej_u, 0.0)) - COALESCE(toj.out_sj, 0.0)))
    ) AS ai_inf_u
  FROM entitled_outcomes AS o
  LEFT JOIN jo ON o.outcome_id = jo.outcome_id
  LEFT JOIN tr_out_j AS toj ON o.outcome_id = toj.outcome_id
  GROUP BY 1
),
cb AS (
  SELECT jm.*, jm.tr_unp + COALESCE(ajs.auj_c, 0) AS unp,
    COALESCE(jm.eff_rt, ar.risk_tier, 'RL-1') AS risk_tier, IF(COALESCE(jm.eff_rt, ar.risk_tier, 'RL-1') = 'RL-1', 100, 10) AS min_req,
    CASE COALESCE(jm.eff_rt, ar.risk_tier, 'RL-1') WHEN 'RL-1' THEN 0.85 WHEN 'RL-2' THEN 0.85 WHEN 'RL-4' THEN 0.75 WHEN 'RL-5' THEN 0.75 ELSE 0.80 END AS req_ac2,
    IF(jm.jmr_id IS NULL OR jm.incs OR NOT ((jm.hp_c = 0 OR jm.hok) AND (jm.tp_c = 0 OR jm.tok)), CAST(NULL AS FLOAT64),
      COALESCE(jm.wh * LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(jm.h_pr + jm.htnr - 1.0, jm.htpr + jm.htnr - 1.0))), 0.0)
      + COALESCE(jm.wt * LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(jm.t_pr + jm.ttnr - 1.0, jm.ttpr + jm.ttnr - 1.0))), 0.0)) AS st_th,
    IF(jm.jmr_id IS NULL OR jm.incs, CAST(NULL AS FLOAT64), COALESCE(jm.wh * jm.h_pr, 0.0) + COALESCE(jm.wt * jm.t_pr, 0.0)) AS rj_pr,
    SAFE_DIVIDE(jm.h_pr * jm.hj_c + 1.920729410347062, jm.hj_c + 3.841458820694124) AS hp_a,
    SAFE_DIVIDE(jm.t_pr * jm.tj_c + 1.920729410347062, jm.tj_c + 3.841458820694124) AS tp_a,
    IF(jm.hp_c > 0 AND jm.hok, LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(SAFE_DIVIDE(jm.h_pr * jm.hj_c + 1.920729410347062, jm.hj_c + 3.841458820694124) + jm.hsp_a - 1.0, jm.hse_a + jm.hsp_a - 1.0))), 0.0) AS hth_a,
    IF(jm.tp_c > 0 AND jm.tok, LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(SAFE_DIVIDE(jm.t_pr * jm.tj_c + 1.920729410347062, jm.tj_c + 3.841458820694124) + jm.tsp_a - 1.0, jm.tse_a + jm.tsp_a - 1.0))), 0.0) AS tth_a,
    sc.tp, sc.fn, sc.tn, sc.fp, sc.tpr, sc.tnr, COALESCE(sc.opairs, 0) AS opairs, COALESCE(sc.dpairs, 0) AS dpairs,
    sc.gac2, sc.sac2, sc.bca, (sc.tpr + sc.tnr - 1.0) AS yj,
    ((ar.validation_expiry_date IS NOT NULL AND ar.validation_expiry_date < CURRENT_DATE('UTC')) OR (sc.mexp IS NOT NULL AND sc.mexp < CURRENT_DATE('UTC')) OR (sc.ssn IS NOT NULL AND jm.jsn IS NOT NULL AND sc.ssn != jm.jsn) OR (sc.sps IS NOT NULL AND jm.jps IS NOT NULL AND sc.sps != jm.jps) OR (sc.srv IS NOT NULL AND jm.jrv IS NOT NULL AND sc.srv != jm.jrv)) AS is_st,
    IF(jm.saj_u IS NULL OR (ajs.app_id IS NOT NULL AND ajs.aej_u IS NULL), CAST(NULL AS FLOAT64), GREATEST(jm.saj_u, COALESCE(ajs.aej_u, 0.0))) AS aj_u,
    COALESCE(qc.bq_query_cost_usd, 0.0) AS bq_u, COALESCE(ao.otc, 0) AS otc, COALESCE(ao.ovc, 0) AS ovc,
    SAFE_DIVIDE(ao.ai_u, NULLIF(ao.ovc, 0)) AS ocpvo_ai,
    IF(ao.ai_inf_u IS NULL, CAST(NULL AS FLOAT64), SAFE_DIVIDE(ao.ai_inf_u + COALESCE(qc.bq_query_cost_usd, 0.0), NULLIF(ao.ovc, 0))) AS ocpvo_u
  FROM jmr AS jm
  LEFT JOIN aa AS ar ON jm.app_id = ar.app_id LEFT JOIN `agent_eval.v_bq_query_cost_attribution` AS qc ON jm.app_id = qc.apphub_application_id
  LEFT JOIN ajs ON jm.app_id = ajs.app_id LEFT JOIN scal AS sc ON jm.app_id = sc.app_id AND jm.jmr_id = sc.rubric_id LEFT JOIN app_outcomes AS ao ON jm.app_id = ao.app_id
),
wig AS (
  SELECT cb.*,
    IF(cb.gac2 IS NULL, CAST(NULL AS BOOL), cb.opairs >= cb.min_req AND cb.gac2 >= cb.req_ac2 AND COALESCE(cb.bca, 0.0) >= 0.85 AND (cb.dpairs = 0 OR (cb.dpairs >= cb.min_req AND COALESCE(cb.sac2, 0.0) >= cb.req_ac2))) AS pirr
  FROM cb
),
st AS (
  SELECT g.*,
    CASE
      WHEN g.msess > 0 THEN 'MISSING_SESSION_CONTEXT' WHEN g.jsmp = 0 THEN 'UNJUDGED' WHEN g.is_st THEN 'STALE_CALIBRATION'
      WHEN g.incs OR g.st_th IS NULL OR g.rj_pr IS NULL OR g.jsmp < g.min_req OR (g.hp_c > 0 AND g.hj_c < 5) OR (g.tp_c > 0 AND g.tj_c < 5) OR COALESCE(g.pirr, FALSE) IS FALSE OR g.tpr IS NULL OR g.tnr IS NULL OR (g.tp + g.fn) < 5 OR (g.tn + g.fp) < 5 OR g.yj <= 1e-6 THEN 'UNCALIBRATED'
      ELSE 'CALIBRATED'
    END AS cal_st
  FROM wig AS g
),
ci AS (
  SELECT s.*,
    IF(s.cal_st != 'CALIBRATED', NULL, s.st_th) AS th_rg,
    COALESCE(s.wh * (s.hth_a + 2.0 * 3.841458820694124 * (s.hth_a * s.hv_se - (1.0 - s.hth_a) * s.hv_sp)), 0.0) + COALESCE(s.wt * (s.tth_a + 2.0 * 3.841458820694124 * (s.tth_a * s.tv_se - (1.0 - s.tth_a) * s.tv_sp)), 0.0) AS ci_ctr,
    SQRT(COALESCE(POW(s.wh, 2) * SAFE_DIVIDE(SAFE_DIVIDE(s.hp_a * (1.0 - s.hp_a), s.hj_c + 3.841458820694124) + POW(s.hth_a, 2) * s.hv_se + POW(1.0 - s.hth_a, 2) * s.hv_sp, POW(s.hse_a + s.hsp_a - 1.0, 2)), 0.0) + COALESCE(POW(s.wt, 2) * SAFE_DIVIDE(SAFE_DIVIDE(s.tp_a * (1.0 - s.tp_a), s.tj_c + 3.841458820694124) + POW(s.tth_a, 2) * s.tv_se + POW(1.0 - s.tth_a, 2) * s.tv_sp, POW(s.tse_a + s.tsp_a - 1.0, 2)), 0.0)) AS ci_se,
    (s.pi_u + s.ce_u + s.ag_u + s.aj_u + s.op_u + s.bq_u + s.un_u) AS tot_sp
  FROM st AS s
)
SELECT
  c.app_id AS apphub_application_id, c.rubric_id, c.risk_tier, c.req_ac2 AS required_ac2_gate,
  c.tot_t AS total_traces, c.prod_t AS production_traces, c.r0_pr AS rule0_pass_rate, c.ts_r AS tool_success_rate,
  c.p95_ms AS p95_latency_ms, c.chr AS avg_cache_hit_ratio, c.wbt AS total_weighted_burndown_tokens,
  c.msess AS missing_session_context_count,
  c.jsmp AS judged_samples, c.cal_st AS calibration_status, c.gac2 AS gwet_ac2, c.sac2 AS sme_vs_sme_ac2,
  c.bca AS binary_cutpoint_agreement, c.pirr AS passes_irr_gate, c.rj_pr AS raw_judge_pass_rate, c.th_rg AS calibrated_pass_rate,
  IF(c.cal_st != 'CALIBRATED', NULL, LEAST(1.0, GREATEST(0.0, c.ci_ctr - 1.959963984540054 * c.ci_se))) AS calibrated_ci_95_lower,
  IF(c.cal_st != 'CALIBRATED', NULL, LEAST(1.0, GREATEST(0.0, c.ci_ctr + 1.959963984540054 * c.ci_se))) AS calibrated_ci_95_upper,
  c.unp AS unpriced_spans, c.pi_u AS production_inference_usd, c.ce_u AS conflict_escalation_usd,
  c.ag_u AS agent_gym_eval_usd, c.aj_u AS autorater_judge_usd, c.op_u AS optimize_usd, c.bq_u AS bq_query_cost_usd, c.un_u AS unclassified_usd,
  IF(c.unp > 0, CAST(NULL AS FLOAT64), c.tot_sp) AS total_spend_usd,
  CASE WHEN c.unp > 0 OR c.th_rg IS NULL OR c.th_rg <= 0.0 OR c.pr0_t = 0 THEN NULL ELSE SAFE_DIVIDE(c.tot_sp, c.pr0_t * c.th_rg) END AS cost_per_verified_outcome_usd,
  c.otc AS outcome_total_count, c.ovc AS outcome_verified_count,
  c.ocpvo_ai AS outcome_cost_per_verified_ai_usd, c.ocpvo_u AS outcome_cost_per_verified_usd
FROM ci AS c;
