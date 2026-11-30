-- Gold Split-SA Restricted Staging & Region-to-Hub Hand-Off Publisher (`ADR-044`, `ADR-048`, `ADR-049`, `ADR-054`).
-- Hidden trace/outcome-grain tables in `${GOLD_INTERNAL_DATASET}` keep `(business_unit, tenant_id)` for regional 2-hop Authorized Views;
-- the same procedure atomically publishes tenant-free hand-off rows into `agent_eval.gold_handoff_{trace_eval,outcomes}`.

CREATE SCHEMA IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}`
OPTIONS (description = 'Hidden trace/outcome-grain Gold staging tables accessed exclusively via Authorized Views in agent_eval.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` (
  trace_id STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  business_unit STRING,
  tenant_id STRING,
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
CLUSTER BY business_unit, tenant_id, apphub_application_id, trace_id
OPTIONS (description = 'Restricted-SA trace-grain Gold evaluation staging carrying (business_unit, tenant_id) and 4 text-free payload booleans.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes` (
  outcome_id STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  business_unit STRING,
  tenant_id STRING,
  outcome_status STRING,
  is_verified BOOL NOT NULL,
  activity_time TIMESTAMP NOT NULL,
  unpriced_spans INT64,
  ai_cost_usd FLOAT64,
  infra_cost_usd FLOAT64,
  staged_at TIMESTAMP NOT NULL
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

  CREATE OR REPLACE TEMP TABLE _tmp_te AS
  SELECT * FROM `agent_eval.gold_trace_sql_evaluation`(p_from_time, p_to_time);

  CREATE OR REPLACE TEMP TABLE _tmp_tr_tenant AS
  SELECT trace_id, business_unit AS raw_business_unit, tenant_id
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces`(p_from_time, p_to_time);

  CREATE OR REPLACE TEMP TABLE _tmp_tp AS
  SELECT
    trace_id,
    previous_interaction_id,
    COALESCE(TO_JSON_STRING(prior_history), '') IN ('', 'null') AS empty_prior_history,
    NOT (
      COALESCE(turn_prompt_read_whole, TRUE)
      AND COALESCE(turn_context_read_whole, TRUE)
      AND COALESCE(turn_output_read_whole, TRUE)
      AND COALESCE(step_outputs_read_whole, TRUE)
      AND (previous_interaction_id IS NOT NULL OR COALESCE(prior_history_read_whole, TRUE))
    ) AS payload_read_incomplete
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

  CREATE OR REPLACE TEMP TABLE _tmp_staged_trace_eval AS
  SELECT
    te.trace_id,
    te.apphub_application_id,
    tt.raw_business_unit AS business_unit,
    tt.tenant_id,
    te.effective_risk_tier,
    te.risk_tier,
    te.outcome_id,
    te.outcome_owner,
    te.conversation_id,
    COALESCE(tp.previous_interaction_id, te.previous_interaction_id) AS previous_interaction_id,
    te.trace_start_time,
    te.trace_end_time,
    te.trace_latency_ms,
    te.span_count,
    te.model_call_count,
    te.tool_call_count,
    te.tool_error_count,
    te.http_429_count,
    te.content_missing_call_count,
    te.platform_guardrail_blocks,
    te.rule0_pass,
    te.is_loop_or_error_tail,
    te.is_healthy_slow_tail,
    te.primary_traffic_type,
    te.weighted_burndown_tokens,
    te.production_inference_usd,
    te.conflict_escalation_usd,
    te.agent_gym_eval_usd,
    te.span_autorater_judge_usd,
    te.optimize_usd,
    te.unclassified_usd,
    te.unpriced_spans,
    te.trace_span_cost_usd,
    te.sampling_mode,
    te.sampling_probability,
    te.scaled_trace_weight,
    te.cache_hit_ratio,
    (tp.trace_id IS NOT NULL) AS has_trace_payload,
    COALESCE(tp.empty_prior_history, TRUE) AS empty_prior_history,
    COALESCE(tp.payload_read_incomplete, FALSE) AS payload_read_incomplete,
    COALESCE(
      (ptp.trace_id IS NOT NULL) OR (te.conversation_id IS NOT NULL AND pconv.min_payload_ts < te.trace_start_time),
      FALSE
    ) AS prior_turn_matched,
    v_now AS staged_at
  FROM _tmp_te AS te
  LEFT JOIN _tmp_tr_tenant AS tt ON te.trace_id = tt.trace_id
  LEFT JOIN _tmp_tp AS tp ON te.trace_id = tp.trace_id
  LEFT JOIN (SELECT DISTINCT trace_id FROM _tmp_prior_tp) AS ptp
    ON COALESCE(tp.previous_interaction_id, te.previous_interaction_id) IS NOT NULL
    AND COALESCE(tp.previous_interaction_id, te.previous_interaction_id) != te.trace_id
    AND ptp.trace_id = COALESCE(tp.previous_interaction_id, te.previous_interaction_id)
  LEFT JOIN (
    SELECT conversation_id, MIN(trace_start_time) AS min_payload_ts
    FROM _tmp_prior_tp
    WHERE conversation_id IS NOT NULL
    GROUP BY conversation_id
  ) AS pconv
    ON te.conversation_id = pconv.conversation_id;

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
      trace_id, apphub_application_id, business_unit, tenant_id, effective_risk_tier, risk_tier,
      outcome_id, outcome_owner, conversation_id, previous_interaction_id, trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      primary_traffic_type, weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio,
      has_trace_payload, empty_prior_history, payload_read_incomplete, prior_turn_matched, staged_at
    FROM _tmp_staged_trace_eval;

    DELETE FROM `agent_eval.gold_handoff_trace_eval`
    WHERE (trace_start_time >= p_from_time AND trace_start_time < p_to_time)
       OR (
         trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
         AND trace_start_time < TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
         AND trace_id IN (SELECT DISTINCT trace_id FROM _tmp_te)
       );

    INSERT INTO `agent_eval.gold_handoff_trace_eval` (
      trace_id, apphub_application_id, business_unit, effective_risk_tier, risk_tier,
      outcome_id, outcome_owner, conversation_id, previous_interaction_id, trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      primary_traffic_type, weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio,
      has_trace_payload, empty_prior_history, payload_read_incomplete, prior_turn_matched, staged_at
    )
    SELECT
      trace_id, apphub_application_id, business_unit, effective_risk_tier, risk_tier,
      outcome_id, outcome_owner, conversation_id, previous_interaction_id, trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      primary_traffic_type, weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio,
      has_trace_payload, empty_prior_history, payload_read_incomplete, prior_turn_matched, staged_at
    FROM _tmp_staged_trace_eval;
  COMMIT TRANSACTION;

  CREATE OR REPLACE TEMP TABLE _tmp_outcome_infra AS
  WITH nw AS (
    SELECT
      w.outcome_id,
      w.trace_id,
      w.span_id,
      w.parent_span_id,
      COALESCE(w.service_name, 'agent-service') AS svc,
      w.start_time,
      w.latency_ms,
      COALESCE(w.sandbox_cpu_sec, 0.0) AS scpu,
      COALESCE(w.sandbox_mem_gb_sec, 0.0) AS smem,
      CASE
        WHEN UPPER(TRIM(COALESCE(w.otel_span_kind, 'INTERNAL'))) IN ('1', 'INTERNAL', 'SPAN_KIND_INTERNAL') THEN 'INTERNAL'
        WHEN UPPER(TRIM(COALESCE(w.otel_span_kind, 'INTERNAL'))) IN ('2', 'SERVER', 'SPAN_KIND_SERVER') THEN 'SERVER'
        ELSE 'OTHER'
      END AS nok,
      wt.storage_usd_per_outcome AS stg,
      COALESCE(wt.is_external_counterparty, FALSE) AS icp
    FROM `agent_eval.gold_trace_waterfall`(
      TIMESTAMP_SUB(p_from_time, INTERVAL ${OUTCOME_LOOKBACK_DAYS} DAY),
      p_to_time
    ) AS w
    LEFT JOIN `agent_eval.workload_thresholds` AS wt
      ON COALESCE(w.outcome_owner, w.apphub_application_id) = wt.apphub_application_id
    WHERE w.outcome_id IS NOT NULL
  ),
  rk AS (
    SELECT
      nw.*,
      ROW_NUMBER() OVER (
        PARTITION BY nw.trace_id, nw.svc
        ORDER BY CASE WHEN nw.nok = 'SERVER' THEN 0 WHEN nw.nok = 'INTERNAL' THEN 1 ELSE 2 END,
          IF(nw.parent_span_id IS NULL, 0, 1),
          nw.start_time ASC,
          nw.span_id ASC
      ) AS srn
    FROM nw
    WHERE NOT nw.icp
  )
  SELECT
    w.outcome_id,
    SUM(CASE WHEN w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1 THEN (w.latency_ms / 1000.0) * 0.000053 ELSE 0.0 END)
      + SUM((GREATEST(0.0, w.scpu) * 0.000024) + (GREATEST(0.0, w.smem) * 0.0000025))
      + COALESCE(MAX(CASE WHEN w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1 AND w.stg >= 0.0 THEN w.stg END), 0.000020) AS infra_cost_usd
  FROM rk AS w
  GROUP BY w.outcome_id
  HAVING COUNTIF(w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1) > 0;

  CREATE OR REPLACE TEMP TABLE _tmp_outcomes AS
  SELECT
    o.outcome_id,
    COALESCE(o.outcome_owner, te_agg.apphub_application_id, 'unregistered_app') AS apphub_application_id,
    o.business_unit,
    CASE
      WHEN COALESCE(te_agg.tenant_cnt, 0) > 1 OR COALESCE(ev_agg.tenant_cnt, 0) > 1 THEN CAST(NULL AS STRING)
      WHEN te_agg.single_tenant IS NOT NULL AND ev_agg.single_tenant IS NOT NULL AND te_agg.single_tenant != ev_agg.single_tenant THEN CAST(NULL AS STRING)
      ELSE COALESCE(te_agg.single_tenant, ev_agg.single_tenant)
    END AS tenant_id,
    COALESCE(o.outcome_status, IF(o.is_closed, 'unknown', 'open')) AS outcome_status,
    COALESCE(
      o.is_closed
      AND COALESCE(o.outcome_status, 'unknown') = 'succeeded'
      AND COALESCE(o.trace_count, 0) > 0
      AND o.root_error_trace_count = 0
      AND o.failed_trace_count = 0
      AND o.rootless_trace_count = 0
      AND COALESCE(te_agg.all_r0, FALSE)
      AND COALESCE(ev_agg.ev_ok, TRUE),
      FALSE
    ) AS is_verified,
    COALESCE(o.close_time, o.open_time, te_agg.first_trace_time, p_from_time) AS activity_time,
    COALESCE(te_agg.tr_cnt, o.trace_count, 0) AS trace_count,
    COALESCE(te_agg.unpriced_spans, 0) AS unpriced_spans,
    IF(COALESCE(te_agg.unpriced_spans, 0) > 0, CAST(NULL AS FLOAT64), COALESCE(te_agg.ai_cost_usd, 0.0)) AS ai_cost_usd,
    COALESCE(inf.infra_cost_usd, 0.0) AS infra_cost_usd,
    v_now AS staged_at
  FROM (
    SELECT *
    FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.outcomes`(p_from_time, p_to_time)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY outcome_id ORDER BY is_closed DESC, close_time DESC) = 1
  ) AS o
  LEFT JOIN (
    SELECT
      st.outcome_id,
      MAX(st.apphub_application_id) AS apphub_application_id,
      COUNT(DISTINCT st.trace_id) AS tr_cnt,
      COUNT(DISTINCT st.tenant_id) AS tenant_cnt,
      MIN(st.tenant_id) AS single_tenant,
      MIN(st.trace_start_time) AS first_trace_time,
      LOGICAL_AND(COALESCE(st.rule0_pass, FALSE)) AS all_r0,
      SUM(COALESCE(st.unpriced_spans, 0)) AS unpriced_spans,
      IF(COUNTIF(st.trace_span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(st.trace_span_cost_usd)) AS ai_cost_usd
    FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` AS st
    WHERE st.outcome_id IS NOT NULL
      AND st.trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${OUTCOME_LOOKBACK_DAYS} DAY)
      AND st.trace_start_time < TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
    GROUP BY st.outcome_id
  ) AS te_agg ON o.outcome_id = te_agg.outcome_id
  LEFT JOIN (
    SELECT
      outcome_id,
      COUNT(DISTINCT tenant_id) AS tenant_cnt,
      MIN(tenant_id) AS single_tenant,
      LOGICAL_AND(
        CASE
          WHEN event_type IN ('outcome.closed', 'gen_ai.evaluation.result')
            AND JSON_VALUE(labels, '$.evaluation_score_label') IS NOT NULL
            AND LOWER(JSON_VALUE(labels, '$.evaluation_score_label')) NOT IN ('true', 'verified', 'pass')
          THEN FALSE
          ELSE TRUE
        END
      ) AS ev_ok
    FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.events`(p_from_time, p_to_time)
    WHERE outcome_id IS NOT NULL
    GROUP BY outcome_id
  ) AS ev_agg ON o.outcome_id = ev_agg.outcome_id
  LEFT JOIN _tmp_outcome_infra AS inf ON o.outcome_id = inf.outcome_id
  LEFT JOIN `agent_eval.workload_thresholds` AS wt
    ON COALESCE(o.outcome_owner, te_agg.apphub_application_id, 'unregistered_app') = wt.apphub_application_id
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

    DELETE FROM `agent_eval.gold_handoff_outcomes`
    WHERE (activity_time >= p_from_time AND activity_time < p_to_time)
       OR outcome_id IN (SELECT outcome_id FROM _tmp_outcomes);

    INSERT INTO `agent_eval.gold_handoff_outcomes` (
      outcome_id, apphub_application_id, business_unit, outcome_status,
      is_verified, activity_time, trace_count, unpriced_spans, ai_cost_usd, infra_cost_usd, staged_at
    )
    SELECT
      outcome_id, apphub_application_id, business_unit, outcome_status,
      is_verified, activity_time, trace_count, unpriced_spans, ai_cost_usd, infra_cost_usd, staged_at
    FROM _tmp_outcomes;
  COMMIT TRANSACTION;
END;

-- 2-hop Authorized View filtering `(business_unit, tenant_id)` BEFORE exposing trace rows.
CREATE OR REPLACE VIEW `agent_eval.v_staged_trace_eval` AS
SELECT
  t.trace_id,
  t.apphub_application_id,
  t.business_unit,
  t.tenant_id,
  t.effective_risk_tier,
  t.risk_tier,
  t.outcome_id,
  t.outcome_owner,
  t.conversation_id,
  t.previous_interaction_id,
  t.trace_start_time,
  t.trace_end_time,
  t.trace_latency_ms,
  t.span_count,
  t.model_call_count,
  t.tool_call_count,
  t.tool_error_count,
  t.http_429_count,
  t.content_missing_call_count,
  t.platform_guardrail_blocks,
  t.rule0_pass,
  t.is_loop_or_error_tail,
  t.is_healthy_slow_tail,
  t.primary_traffic_type,
  t.weighted_burndown_tokens,
  t.production_inference_usd,
  t.conflict_escalation_usd,
  t.agent_gym_eval_usd,
  t.span_autorater_judge_usd,
  t.optimize_usd,
  t.unclassified_usd,
  t.unpriced_spans,
  t.trace_span_cost_usd,
  t.sampling_mode,
  t.sampling_probability,
  t.scaled_trace_weight,
  t.cache_hit_ratio,
  t.has_trace_payload,
  t.empty_prior_history,
  t.payload_read_incomplete,
  t.prior_turn_matched,
  t.staged_at
FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` AS t
WHERE EXISTS (
  SELECT 1
  FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.unit_entitlements` AS ue
  WHERE LOWER(ue.principal_email) = LOWER(SESSION_USER())
    AND ue.business_unit = COALESCE(t.business_unit, '__unowned__')
    AND (ue.tenant_id = '*' OR ue.tenant_id = t.tenant_id)
);

-- 2-hop Authorized View filtering `(business_unit, tenant_id)` BEFORE exposing outcome rows.
CREATE OR REPLACE VIEW `agent_eval.v_staged_outcomes` AS
SELECT
  o.outcome_id,
  o.apphub_application_id,
  o.business_unit,
  o.tenant_id,
  o.outcome_status,
  o.is_verified,
  o.activity_time,
  o.unpriced_spans,
  o.ai_cost_usd,
  o.infra_cost_usd,
  o.staged_at
FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes` AS o
WHERE EXISTS (
  SELECT 1
  FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.unit_entitlements` AS ue
  WHERE LOWER(ue.principal_email) = LOWER(SESSION_USER())
    AND ue.business_unit = COALESCE(o.business_unit, '__unowned__')
    AND (ue.tenant_id = '*' OR ue.tenant_id = o.tenant_id)
);

-- Tenant-scoped priced verdicts feeding the regional Split-SA summary without leaking peer-tenant judge spend.
CREATE OR REPLACE VIEW `agent_eval.v_staged_eval_verdict_priced` AS
SELECT v.*
FROM `agent_eval.v_eval_verdict_priced` AS v
INNER JOIN (SELECT DISTINCT trace_id FROM `agent_eval.v_staged_trace_eval`) AS et
  ON v.trace_id = et.trace_id;

-- Tenant-scoped app-level outcome rollup feeding the shared `gold_calibrated_summary.sql` body.
CREATE OR REPLACE VIEW `agent_eval.v_staged_app_outcomes` AS
WITH jo AS (
  SELECT
    outcome_id,
    LOGICAL_AND(IF(s2, binary_pass, NULL)) AS s2_ok,
    COUNTIF(jc IS NULL) AS uj_c,
    SUM(jc) AS ej_u
  FROM `agent_eval.v_staged_eval_verdict_priced`
  WHERE outcome_id IS NOT NULL
  GROUP BY 1
),
jt AS (
  SELECT
    trace_id,
    LOGICAL_AND(IF(s2, binary_pass, NULL)) AS s2_ok,
    COUNTIF(jc IS NULL) AS uj_c,
    SUM(jc) AS ej_u
  FROM `agent_eval.v_staged_eval_verdict_priced`
  WHERE outcome_id IS NULL
  GROUP BY 1
),
tr_out_j AS (
  SELECT
    et.outcome_id,
    SUM(COALESCE(jt.uj_c, 0)) AS tuj_c,
    SUM(COALESCE(jt.ej_u, 0.0)) AS tej_u,
    LOGICAL_AND(COALESCE(jt.s2_ok, TRUE)) AS ts2_ok,
    SUM(COALESCE(et.span_autorater_judge_usd, 0.0)) AS out_sj
  FROM (
    SELECT outcome_id, trace_id, span_autorater_judge_usd
    FROM `agent_eval.v_staged_trace_eval`
    WHERE outcome_id IS NOT NULL
  ) AS et
  LEFT JOIN jt ON et.trace_id = jt.trace_id
  GROUP BY 1
)
SELECT
  o.apphub_application_id AS app_id,
  COUNT(DISTINCT o.outcome_id) AS otc,
  COUNT(DISTINCT IF(o.is_verified AND COALESCE(jo.s2_ok, TRUE) AND COALESCE(toj.ts2_ok, TRUE), o.outcome_id, NULL)) AS ovc,
  IF(
    SUM(COALESCE(o.unpriced_spans, 0) + COALESCE(jo.uj_c, 0) + COALESCE(toj.tuj_c, 0)) > 0
      OR COUNTIF(o.ai_cost_usd IS NULL) > 0,
    CAST(NULL AS FLOAT64),
    SUM(
      COALESCE(o.ai_cost_usd, 0.0)
      + GREATEST(0.0, (COALESCE(jo.ej_u, 0.0) + COALESCE(toj.tej_u, 0.0)) - COALESCE(toj.out_sj, 0.0))
    )
  ) AS ai_u,
  IF(
    SUM(COALESCE(o.unpriced_spans, 0) + COALESCE(jo.uj_c, 0) + COALESCE(toj.tuj_c, 0)) > 0
      OR COUNTIF(o.ai_cost_usd IS NULL) > 0,
    CAST(NULL AS FLOAT64),
    SUM(
      COALESCE(o.ai_cost_usd, 0.0)
      + COALESCE(o.infra_cost_usd, 0.0)
      + GREATEST(0.0, (COALESCE(jo.ej_u, 0.0) + COALESCE(toj.tej_u, 0.0)) - COALESCE(toj.out_sj, 0.0))
    )
  ) AS ai_inf_u
FROM `agent_eval.v_staged_outcomes` AS o
LEFT JOIN jo ON o.outcome_id = jo.outcome_id
LEFT JOIN tr_out_j AS toj ON o.outcome_id = toj.outcome_id
GROUP BY 1;
