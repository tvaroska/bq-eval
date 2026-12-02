-- Gold Split-SA Restricted Staging & Region-to-Hub Hand-Off Publisher (`ADR-044`, `ADR-048`, `ADR-054`, `ADR-055`, `ADR-056`).
-- Hidden trace/outcome-grain tables in `${GOLD_INTERNAL_DATASET}` keep `(business_unit, tenant_id)` for regional 2-hop Authorized Views;
-- the same procedure atomically publishes tenant-free hand-off rows, tombstones, and staging run audit records into `${GOLD_HANDOFF_DATASET}`.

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
CLUSTER BY business_unit, tenant_id, apphub_application_id, outcome_id
OPTIONS (description = 'Restricted-SA link-split outcome-slice Gold staging carrying (business_unit, tenant_id) for tenant-safe CPVO.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcome_traces` (
  outcome_id STRING NOT NULL,
  trace_id STRING NOT NULL,
  business_unit STRING,
  tenant_id STRING,
  verdict_cost_share FLOAT64 NOT NULL,
  activity_time TIMESTAMP NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(activity_time)
CLUSTER BY business_unit, tenant_id, outcome_id, trace_id
OPTIONS (description = 'Restricted-SA effective-outcome to trace membership bridge carrying (business_unit, tenant_id) and pro-rata verdict shares.');

CREATE OR REPLACE PROCEDURE `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.refresh_gold_restricted_staging`(
  IN p_from_time TIMESTAMP,
  IN p_to_time TIMESTAMP
)
BEGIN
  DECLARE v_now TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
  DECLARE v_run_id STRING DEFAULT GENERATE_UUID();
  DECLARE v_trace_scan_from TIMESTAMP DEFAULT TIMESTAMP_SUB(p_from_time, INTERVAL ${SETTLE_MINUTES} MINUTE);
  DECLARE v_outcome_lb_from TIMESTAMP DEFAULT TIMESTAMP_SUB(p_from_time, INTERVAL ${OUTCOME_LOOKBACK_DAYS} DAY);
  DECLARE v_outcome_as_of TIMESTAMP DEFAULT p_to_time;
  DECLARE v_ent_cnt INT64 DEFAULT 0;
  DECLARE v_partial_unit_cnt INT64 DEFAULT 0;
  DECLARE v_open_trace_cnt INT64 DEFAULT 0;
  DECLARE v_rest_trace_cnt INT64 DEFAULT 0;
  DECLARE v_cross_bu_cnt INT64 DEFAULT 0;
  DECLARE v_lb_missing_cnt INT64 DEFAULT 0;
  DECLARE v_refusal_reason STRING DEFAULT NULL;

  BEGIN
    -- Guard 1 & 2: fail closed unless caller holds full-unit (tenant_id = '*') entitlements.
    CREATE OR REPLACE TEMP TABLE _tmp_caller_ent AS
    SELECT business_unit, has_full_unit_access
    FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.caller_entitlements`();

    SET v_ent_cnt = (SELECT COUNT(*) FROM _tmp_caller_ent);
    IF v_ent_cnt = 0 THEN
      SET v_refusal_reason = 'refresh_gold_restricted_staging refused: caller has zero unit_entitlements';
      RAISE USING MESSAGE = v_refusal_reason;
    END IF;

    SET v_partial_unit_cnt = (
      SELECT COUNTIF(NOT COALESCE(has_full_unit_access, FALSE))
      FROM _tmp_caller_ent
    );
    IF v_partial_unit_cnt > 0 THEN
      SET v_refusal_reason = 'refresh_gold_restricted_staging refused: tenant-scoped caller cannot publish full-unit or tenant-free hand-off rows';
      RAISE USING MESSAGE = v_refusal_reason;
    END IF;

    CREATE OR REPLACE TEMP TABLE _tmp_full_units AS
    SELECT DISTINCT business_unit
    FROM _tmp_caller_ent
    WHERE has_full_unit_access IS TRUE;

    -- Back-date trace scan by settle_minutes so back-to-back windows never drop traces settling across the boundary.
    CREATE OR REPLACE TEMP TABLE _tmp_te AS
    SELECT * FROM `agent_eval.gold_trace_sql_evaluation`(v_trace_scan_from, p_to_time);

    CREATE OR REPLACE TEMP TABLE _tmp_tr_tenant AS
    SELECT trace_id, business_unit AS raw_business_unit, tenant_id
    FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces`(v_trace_scan_from, p_to_time);

    -- Guard 3: fail closed if silver_open and silver_restricted disagree on settled turn counts for entitled units.
    CREATE OR REPLACE TEMP TABLE _tmp_open_settled AS
    SELECT trace_id, COALESCE(business_unit, '__unowned__') AS bu_key
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(v_trace_scan_from, p_to_time)
    WHERE is_turn IS TRUE
      AND last_span_arrival_time <= TIMESTAMP_SUB(p_to_time, INTERVAL ${SETTLE_MINUTES} MINUTE);

    SET v_open_trace_cnt = (
      SELECT COUNT(DISTINCT o.trace_id)
      FROM _tmp_open_settled AS o
      INNER JOIN _tmp_full_units AS u ON o.bu_key = u.business_unit
    );
    SET v_rest_trace_cnt = (
      SELECT COUNT(DISTINCT te.trace_id)
      FROM _tmp_te AS te
      INNER JOIN _tmp_tr_tenant AS tt ON te.trace_id = tt.trace_id
      INNER JOIN _tmp_full_units AS u ON COALESCE(tt.raw_business_unit, '__unowned__') = u.business_unit
    );
    IF v_rest_trace_cnt != v_open_trace_cnt THEN
      SET v_refusal_reason = CONCAT(
        'refresh_gold_restricted_staging refused: open vs restricted settled trace count mismatch for entitled units (open=',
        CAST(v_open_trace_cnt AS STRING),
        ', restricted=',
        CAST(v_rest_trace_cnt AS STRING),
        ')'
      );
      RAISE USING MESSAGE = v_refusal_reason;
    END IF;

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
    FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.trace_payloads`(v_trace_scan_from, p_to_time);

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
      COALESCE(
        (ptp.trace_id IS NOT NULL) OR (te.conversation_id IS NOT NULL AND pconv.min_payload_ts < te.trace_start_time),
        FALSE
      ) AS prior_turn_matched,
      v_now AS staged_at
    FROM _tmp_te AS te
    INNER JOIN _tmp_tr_tenant AS tt ON te.trace_id = tt.trace_id
    INNER JOIN _tmp_full_units AS fu ON COALESCE(tt.raw_business_unit, '__unowned__') = fu.business_unit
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

    -- Never rewind outcomes past the newest succeeded staging horizon during manual backfills of older windows.
    SET v_outcome_as_of = COALESCE(
      (
        SELECT MAX(window_to_time)
        FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs`
        WHERE source_region = '${SOURCE_REGION}'
          AND run_status = 'SUCCEEDED'
          AND window_to_time > p_to_time
      ),
      p_to_time
    );

    -- Identify outcomes touched in [v_trace_scan_from, p_to_time), resolving merges through v_outcome_as_of.
    CREATE OR REPLACE TEMP TABLE _tmp_active_outcomes_all AS
    WITH win_links AS (
      SELECT primary_outcome_id, linked_outcome_id
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(v_outcome_lb_from, v_outcome_as_of)
    )
    SELECT DISTINCT outcome_id FROM (
      SELECT COALESCE(wl.linked_outcome_id, w.outcome_id) AS outcome_id
      FROM `agent_eval.gold_trace_waterfall`(v_trace_scan_from, p_to_time) AS w
      LEFT JOIN win_links AS wl ON w.outcome_id = wl.primary_outcome_id
      WHERE w.outcome_id IS NOT NULL
      UNION ALL
      SELECT COALESCE(wl.linked_outcome_id, e.outcome_id) AS outcome_id
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(v_trace_scan_from, p_to_time) AS e
      LEFT JOIN win_links AS wl ON e.outcome_id = wl.primary_outcome_id
      WHERE e.outcome_id IS NOT NULL
      UNION ALL
      SELECT linked_outcome_id AS outcome_id
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(v_trace_scan_from, p_to_time)
      UNION ALL
      SELECT primary_outcome_id AS outcome_id
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(v_trace_scan_from, p_to_time)
    );

    CREATE OR REPLACE TEMP TABLE _tmp_lb_open_traces AS
    SELECT
      trace_id,
      COALESCE(business_unit, '__unowned__') AS bu_key,
      (is_turn IS TRUE AND last_span_arrival_time <= TIMESTAMP_SUB(v_outcome_as_of, INTERVAL ${SETTLE_MINUTES} MINUTE)) AS is_settled_turn
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(v_outcome_lb_from, v_outcome_as_of);

    CREATE OR REPLACE TEMP TABLE _tmp_lb_rest_traces AS
    SELECT
      trace_id,
      business_unit AS raw_business_unit,
      tenant_id,
      (is_turn IS TRUE AND last_span_arrival_time <= TIMESTAMP_SUB(v_outcome_as_of, INTERVAL ${SETTLE_MINUTES} MINUTE)) AS is_settled_turn
    FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces`(v_outcome_lb_from, v_outcome_as_of);

    CREATE OR REPLACE TEMP TABLE _tmp_eff_ot_all AS
    SELECT ot.*
    FROM `agent_eval.gold_effective_outcome_traces`(v_outcome_lb_from, v_outcome_as_of) AS ot
    INNER JOIN _tmp_active_outcomes_all AS ao ON ot.outcome_id = ao.outcome_id;

    CREATE OR REPLACE TEMP TABLE _tmp_outcome_scope AS
    WITH obus AS (
      SELECT
        ot.outcome_id,
        COALESCE(lt.bu_key, IF(ot.business_unit = 'unassigned_bu', '__unowned__', COALESCE(ot.business_unit, '__unowned__'))) AS bu_key
      FROM _tmp_eff_ot_all AS ot
      LEFT JOIN _tmp_lb_open_traces AS lt ON ot.trace_id = lt.trace_id
      UNION DISTINCT
      SELECT oo.outcome_id, oo.business_unit AS bu_key
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(v_outcome_lb_from, v_outcome_as_of) AS oo
      INNER JOIN _tmp_active_outcomes_all AS ao ON oo.outcome_id = ao.outcome_id
      WHERE oo.business_unit IS NOT NULL
      UNION DISTINCT
      SELECT oo.outcome_id, '__unowned__' AS bu_key
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(v_outcome_lb_from, v_outcome_as_of) AS oo
      INNER JOIN _tmp_active_outcomes_all AS ao ON oo.outcome_id = ao.outcome_id
      WHERE oo.business_unit IS NULL
        AND NOT EXISTS (SELECT 1 FROM _tmp_eff_ot_all AS ot WHERE ot.outcome_id = oo.outcome_id)
      UNION DISTINCT
      SELECT ho.outcome_id, COALESCE(ho.business_unit, '__unowned__') AS bu_key
      FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes` AS ho
      INNER JOIN _tmp_active_outcomes_all AS ao ON ho.outcome_id = ao.outcome_id
      WHERE ho.source_region = '${SOURCE_REGION}'
        AND NOT EXISTS (SELECT 1 FROM _tmp_eff_ot_all AS ot WHERE ot.outcome_id = ho.outcome_id)
    )
    SELECT
      o.outcome_id,
      COUNTIF(u.business_unit IS NOT NULL) AS entitled_bu_cnt,
      COUNTIF(u.business_unit IS NULL) AS other_bu_cnt
    FROM obus AS o
    LEFT JOIN _tmp_full_units AS u ON o.bu_key = u.business_unit
    GROUP BY o.outcome_id;

    -- Guard 4: refuse if any active outcome spans business units outside caller entitlements.
    SET v_cross_bu_cnt = (SELECT COUNT(*) FROM _tmp_outcome_scope WHERE entitled_bu_cnt > 0 AND other_bu_cnt > 0);
    IF v_cross_bu_cnt > 0 THEN
      SET v_refusal_reason = CONCAT(
        'refresh_gold_restricted_staging refused: ',
        CAST(v_cross_bu_cnt AS STRING),
        ' active outcome(s) span business units outside caller entitlements'
      );
      RAISE USING MESSAGE = v_refusal_reason;
    END IF;

    CREATE OR REPLACE TEMP TABLE _tmp_peer_bu_outcomes AS
    SELECT DISTINCT outcome_id FROM _tmp_outcome_scope WHERE other_bu_cnt > 0 AND outcome_id IS NOT NULL;

    CREATE OR REPLACE TEMP TABLE _tmp_active_outcomes AS
    SELECT outcome_id FROM _tmp_outcome_scope WHERE entitled_bu_cnt > 0 AND other_bu_cnt = 0;

    -- Guard 5: refuse if any settled look-back outcome trace visible in silver_open is missing from silver_restricted.
    SET v_lb_missing_cnt = (
      SELECT COUNT(DISTINCT ot.trace_id)
      FROM _tmp_eff_ot_all AS ot
      INNER JOIN _tmp_active_outcomes AS ao ON ot.outcome_id = ao.outcome_id
      INNER JOIN _tmp_lb_open_traces AS lo ON ot.trace_id = lo.trace_id AND lo.is_settled_turn IS TRUE
      LEFT JOIN _tmp_lb_rest_traces AS lr ON ot.trace_id = lr.trace_id AND lr.is_settled_turn IS TRUE
      WHERE lr.trace_id IS NULL
    );
    IF v_lb_missing_cnt > 0 THEN
      SET v_refusal_reason = CONCAT(
        'refresh_gold_restricted_staging refused: ',
        CAST(v_lb_missing_cnt AS STRING),
        ' settled outcome trace(s) visible in silver_open are missing from silver_restricted'
      );
      RAISE USING MESSAGE = v_refusal_reason;
    END IF;
  EXCEPTION WHEN ERROR THEN
    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs` (
      source_region, window_from_time, window_to_time, run_id, run_status,
      refusal_reason, trace_eval_count, outcome_count, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      v_run_id AS run_id, 'REFUSED' AS run_status,
      COALESCE(v_refusal_reason, 'refresh_gold_restricted_staging failed') AS refusal_reason,
      0 AS trace_eval_count, 0 AS outcome_count, v_now AS staged_at;
    RAISE;
  END;

  CREATE OR REPLACE TEMP TABLE _tmp_eff_ot AS
  SELECT ot.*
  FROM _tmp_eff_ot_all AS ot
  INNER JOIN _tmp_active_outcomes AS ao ON ot.outcome_id = ao.outcome_id;

  CREATE OR REPLACE TEMP TABLE _tmp_out_tenant AS
  WITH lb_links AS (
    SELECT primary_outcome_id, linked_outcome_id
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(v_outcome_lb_from, v_outcome_as_of)
  ),
  raw_t AS (
    SELECT ot.outcome_id, tt.raw_business_unit AS bu, tt.tenant_id
    FROM _tmp_eff_ot AS ot
    LEFT JOIN _tmp_lb_rest_traces AS tt ON ot.trace_id = tt.trace_id
    UNION ALL
    SELECT COALESCE(ll.linked_outcome_id, e.outcome_id) AS outcome_id, CAST(NULL AS STRING) AS bu, e.tenant_id
    FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.events`(v_outcome_lb_from, v_outcome_as_of) AS e
    LEFT JOIN lb_links AS ll ON e.outcome_id = ll.primary_outcome_id
    WHERE e.outcome_id IS NOT NULL
  )
  SELECT
    outcome_id,
    COUNT(DISTINCT bu) > 1 AS multi_bu,
    IF(COUNT(DISTINCT bu) > 1, CAST(NULL AS STRING), MIN(bu)) AS raw_business_unit,
    IF(COUNT(DISTINCT tenant_id) > 1, CAST(NULL AS STRING), MIN(tenant_id)) AS tenant_id
  FROM raw_t
  GROUP BY outcome_id;

  CREATE OR REPLACE TEMP TABLE _tmp_outcomes AS
  SELECT
    s.outcome_id, s.apphub_application_id,
    IF(COALESCE(ot.multi_bu, FALSE), CAST(NULL AS STRING), COALESCE(ot.raw_business_unit, s.business_unit)) AS business_unit,
    ot.tenant_id, s.source_mode, s.agent_name, s.outcome_status, s.is_verified, s.activity_time,
    s.trace_count, s.span_count, s.input_tokens, s.output_tokens, s.thinking_tokens, s.unpriced_spans,
    s.model_cost_usd, s.span_judge_cost_usd, s.ai_cost_usd, s.infra_cost_usd, v_now AS staged_at
  FROM `agent_eval.gold_effective_outcome_slices`(v_outcome_lb_from, v_outcome_as_of) AS s
  INNER JOIN _tmp_active_outcomes AS ao ON s.outcome_id = ao.outcome_id
  LEFT JOIN _tmp_out_tenant AS ot ON s.outcome_id = ot.outcome_id;

  CREATE OR REPLACE TEMP TABLE _tmp_outcome_traces AS
  SELECT
    ot.outcome_id, ot.trace_id,
    IF(COALESCE(tn.multi_bu, FALSE), CAST(NULL AS STRING), COALESCE(tn.raw_business_unit, ot.business_unit)) AS business_unit,
    tn.tenant_id, ot.verdict_cost_share, ot.activity_time, v_now AS staged_at
  FROM _tmp_eff_ot AS ot
  LEFT JOIN _tmp_out_tenant AS tn ON ot.outcome_id = tn.outcome_id;

  CREATE OR REPLACE TEMP TABLE _tmp_tombstones AS
  SELECT DISTINCT 'outcome' AS entity_type, ho.outcome_id AS entity_id, 'linked_or_replaced' AS reason
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes` AS ho
  WHERE ho.source_region = '${SOURCE_REGION}'
    AND (
      COALESCE(ho.business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
      OR (ho.business_unit IS NULL AND ho.outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes))
    )
    AND ho.outcome_id NOT IN (SELECT outcome_id FROM _tmp_peer_bu_outcomes)
    AND (
      (ho.activity_time >= p_from_time AND ho.activity_time < p_to_time)
      OR ho.outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes)
    )
    AND ho.outcome_id NOT IN (SELECT DISTINCT outcome_id FROM _tmp_outcomes)
  UNION DISTINCT
  SELECT DISTINCT 'trace' AS entity_type, ht.trace_id AS entity_id, 'removed' AS reason
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval` AS ht
  WHERE ht.source_region = '${SOURCE_REGION}'
    AND COALESCE(ht.business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
    AND ht.trace_start_time >= p_from_time
    AND ht.trace_start_time < p_to_time
    AND ht.trace_id NOT IN (SELECT DISTINCT trace_id FROM _tmp_staged_trace_eval);

  BEGIN TRANSACTION;
    DELETE FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval`
    WHERE COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
      AND (
        (trace_start_time >= p_from_time AND trace_start_time < p_to_time)
        OR (
          trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
          AND trace_start_time < TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
          AND trace_id IN (SELECT DISTINCT trace_id FROM _tmp_staged_trace_eval)
        )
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

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval`
    WHERE source_region = '${SOURCE_REGION}'
      AND COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
      AND (
        (trace_start_time >= p_from_time AND trace_start_time < p_to_time)
        OR (
          trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
          AND trace_start_time < TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
          AND trace_id IN (SELECT DISTINCT trace_id FROM _tmp_staged_trace_eval)
        )
      );

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval` (
      source_region, window_from_time, window_to_time,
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
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      trace_id, apphub_application_id, business_unit, effective_risk_tier, risk_tier,
      outcome_id, outcome_owner, conversation_id, previous_interaction_id, trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      primary_traffic_type, weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio,
      has_trace_payload, empty_prior_history, payload_read_incomplete, prior_turn_matched, staged_at
    FROM _tmp_staged_trace_eval;

    DELETE FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes`
    WHERE (
        COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
        OR (business_unit IS NULL AND outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes))
      )
      AND outcome_id NOT IN (SELECT outcome_id FROM _tmp_peer_bu_outcomes)
      AND ((activity_time >= p_from_time AND activity_time < p_to_time) OR outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes));

    INSERT INTO `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes` (
      outcome_id, apphub_application_id, business_unit, tenant_id, source_mode, agent_name,
      outcome_status, is_verified, activity_time, trace_count, span_count, input_tokens,
      output_tokens, thinking_tokens, unpriced_spans, model_cost_usd, span_judge_cost_usd,
      ai_cost_usd, infra_cost_usd, staged_at
    )
    SELECT
      outcome_id, apphub_application_id, business_unit, tenant_id, source_mode, agent_name,
      outcome_status, is_verified, activity_time, trace_count, span_count, input_tokens,
      output_tokens, thinking_tokens, unpriced_spans, model_cost_usd, span_judge_cost_usd,
      ai_cost_usd, infra_cost_usd, staged_at
    FROM _tmp_outcomes;

    DELETE FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcome_traces`
    WHERE (
        COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
        OR (business_unit IS NULL AND outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes))
      )
      AND outcome_id NOT IN (SELECT outcome_id FROM _tmp_peer_bu_outcomes)
      AND ((activity_time >= p_from_time AND activity_time < p_to_time) OR outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes));

    INSERT INTO `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcome_traces` (
      outcome_id, trace_id, business_unit, tenant_id, verdict_cost_share, activity_time, staged_at
    )
    SELECT outcome_id, trace_id, business_unit, tenant_id, verdict_cost_share, activity_time, staged_at
    FROM _tmp_outcome_traces;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes`
    WHERE source_region = '${SOURCE_REGION}'
      AND (
        COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
        OR (business_unit IS NULL AND outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes))
      )
      AND outcome_id NOT IN (SELECT outcome_id FROM _tmp_peer_bu_outcomes)
      AND ((activity_time >= p_from_time AND activity_time < p_to_time) OR outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes));

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes` (
      source_region, window_from_time, window_to_time,
      outcome_id, apphub_application_id, business_unit, source_mode, agent_name,
      outcome_status, is_verified, activity_time, trace_count, span_count, input_tokens,
      output_tokens, thinking_tokens, unpriced_spans, model_cost_usd, span_judge_cost_usd,
      ai_cost_usd, infra_cost_usd, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      outcome_id, apphub_application_id, business_unit, source_mode, agent_name,
      outcome_status, is_verified, activity_time, trace_count, span_count, input_tokens,
      output_tokens, thinking_tokens, unpriced_spans, model_cost_usd, span_judge_cost_usd,
      ai_cost_usd, infra_cost_usd, staged_at
    FROM _tmp_outcomes;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcome_traces`
    WHERE source_region = '${SOURCE_REGION}'
      AND (
        COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
        OR (business_unit IS NULL AND outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes))
      )
      AND outcome_id NOT IN (SELECT outcome_id FROM _tmp_peer_bu_outcomes)
      AND ((activity_time >= p_from_time AND activity_time < p_to_time) OR outcome_id IN (SELECT outcome_id FROM _tmp_active_outcomes));

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcome_traces` (
      source_region, window_from_time, window_to_time,
      outcome_id, trace_id, business_unit, verdict_cost_share, activity_time, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      outcome_id, trace_id, business_unit, verdict_cost_share, activity_time, staged_at
    FROM _tmp_outcome_traces;

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_tombstones` (
      source_region, window_from_time, window_to_time, entity_type, entity_id, reason, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      entity_type, entity_id, reason, v_now AS staged_at
    FROM _tmp_tombstones;

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs` (
      source_region, window_from_time, window_to_time, run_id, run_status,
      refusal_reason, trace_eval_count, outcome_count, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      v_run_id AS run_id, 'SUCCEEDED' AS run_status, CAST(NULL AS STRING) AS refusal_reason,
      (SELECT COUNT(*) FROM _tmp_staged_trace_eval) AS trace_eval_count,
      (SELECT COUNT(*) FROM _tmp_outcomes) AS outcome_count,
      v_now AS staged_at;
  COMMIT TRANSACTION;
END;

CREATE OR REPLACE VIEW `agent_eval.v_staged_trace_eval` AS
SELECT
  '${SOURCE_REGION}' AS source_region,
  t.trace_id, t.apphub_application_id, t.business_unit, t.tenant_id, t.effective_risk_tier, t.risk_tier,
  t.outcome_id, t.outcome_owner, t.conversation_id, t.previous_interaction_id, t.trace_start_time, t.trace_end_time,
  t.trace_latency_ms, t.span_count, t.model_call_count, t.tool_call_count, t.tool_error_count, t.http_429_count,
  t.content_missing_call_count, t.platform_guardrail_blocks, t.rule0_pass, t.is_loop_or_error_tail, t.is_healthy_slow_tail,
  t.primary_traffic_type, t.weighted_burndown_tokens, t.production_inference_usd, t.conflict_escalation_usd,
  t.agent_gym_eval_usd, t.span_autorater_judge_usd, t.optimize_usd, t.unclassified_usd, t.unpriced_spans,
  t.trace_span_cost_usd, t.sampling_mode, t.sampling_probability, t.scaled_trace_weight, t.cache_hit_ratio,
  t.has_trace_payload, t.empty_prior_history, t.payload_read_incomplete, t.prior_turn_matched, t.staged_at
FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` AS t
WHERE EXISTS (
  SELECT 1 FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.unit_entitlements` AS ue
  WHERE LOWER(ue.principal_email) = LOWER(SESSION_USER())
    AND ue.business_unit = COALESCE(t.business_unit, '__unowned__')
    AND (ue.tenant_id = '*' OR ue.tenant_id = t.tenant_id)
);

CREATE OR REPLACE VIEW `agent_eval.v_staged_outcomes` AS
SELECT
  '${SOURCE_REGION}' AS source_region,
  o.outcome_id, o.apphub_application_id, o.business_unit, o.tenant_id, o.source_mode, o.agent_name,
  o.outcome_status, o.is_verified, o.activity_time, o.trace_count, o.span_count, o.input_tokens,
  o.output_tokens, o.thinking_tokens, o.unpriced_spans, o.model_cost_usd, o.span_judge_cost_usd,
  o.ai_cost_usd, o.infra_cost_usd, o.staged_at
FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcomes` AS o
WHERE EXISTS (
  SELECT 1 FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.unit_entitlements` AS ue
  WHERE LOWER(ue.principal_email) = LOWER(SESSION_USER())
    AND ue.business_unit = COALESCE(o.business_unit, '__unowned__')
    AND (ue.tenant_id = '*' OR ue.tenant_id = o.tenant_id)
);

CREATE OR REPLACE VIEW `agent_eval.v_staged_outcome_traces` AS
SELECT
  '${SOURCE_REGION}' AS source_region,
  ot.outcome_id, ot.trace_id, ot.business_unit, ot.tenant_id, ot.verdict_cost_share, ot.activity_time, ot.staged_at
FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_outcome_traces` AS ot
WHERE EXISTS (
  SELECT 1 FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.unit_entitlements` AS ue
  WHERE LOWER(ue.principal_email) = LOWER(SESSION_USER())
    AND ue.business_unit = COALESCE(ot.business_unit, '__unowned__')
    AND (ue.tenant_id = '*' OR ue.tenant_id = ot.tenant_id)
);

CREATE OR REPLACE VIEW `agent_eval.v_staged_eval_verdict_priced` AS
SELECT v.*
FROM `agent_eval.v_eval_verdict_priced` AS v
INNER JOIN (SELECT DISTINCT source_region, trace_id FROM `agent_eval.v_staged_trace_eval`) AS et
  ON v.source_region = et.source_region AND v.trace_id = et.trace_id;
