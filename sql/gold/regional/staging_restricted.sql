-- Restricted staging, how the rows are committed (`ADR-044`, `ADR-048`, `ADR-054`, `ADR-055`, `ADR-056`).
-- One procedure checks completeness, refuses or commits in one transaction, and writes the run log: rows with
-- `(business_unit, tenant_id)` go to the hidden staged tables, tenant-free rows and tombstones to `${GOLD_HANDOFF_DATASET}`.
-- The staged tables, the Silver readers it snapshots and the authorized views are in `staging_restricted_sources.sql`.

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
  DECLARE v_resumed_from TIMESTAMP DEFAULT NULL;
  DECLARE v_dup_trace_cnt INT64 DEFAULT 0;
  DECLARE v_refusal_reason STRING DEFAULT NULL;

  BEGIN
    -- Guard 1 & 2: zero-entitlement or tenant-scoped callers would publish partial-unit slices or wipe peer tenants (`ADR-055`, `ADR-056`).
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
    SELECT trace_id, raw_business_unit, tenant_id
    FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_restricted_trace_units`(v_trace_scan_from, p_to_time);

    -- Re-evaluate traces paused past READ_MARGIN_MINUTES from their first span so late fragments stay whole.
    CREATE OR REPLACE TEMP TABLE _tmp_resumed AS
    SELECT s.trace_id, MIN(s.trace_start_time) AS trace_start_time
    FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` AS s
    INNER JOIN _tmp_te AS te ON s.trace_id = te.trace_id
    WHERE s.trace_start_time < TIMESTAMP_SUB(v_trace_scan_from, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
      AND s.trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
    GROUP BY s.trace_id;

    SET v_resumed_from = (SELECT MIN(trace_start_time) FROM _tmp_resumed);

    IF v_resumed_from IS NOT NULL THEN
      DELETE FROM _tmp_te WHERE trace_id IN (SELECT trace_id FROM _tmp_resumed);
      INSERT INTO _tmp_te
      SELECT * FROM `agent_eval.gold_trace_sql_evaluation`(v_resumed_from, p_to_time)
      WHERE trace_id IN (SELECT trace_id FROM _tmp_resumed);

      DELETE FROM _tmp_tr_tenant WHERE trace_id IN (SELECT trace_id FROM _tmp_resumed);
      INSERT INTO _tmp_tr_tenant
      SELECT trace_id, raw_business_unit, tenant_id
      FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_restricted_trace_units`(v_resumed_from, p_to_time)
      WHERE trace_id IN (SELECT trace_id FROM _tmp_resumed);
    END IF;

    -- Guard 3: an open-vs-restricted settled-turn mismatch exposes missing entitlements or hidden traces before hand-off (`ADR-055`).
    CREATE OR REPLACE TEMP TABLE _tmp_open_settled AS
    SELECT trace_id, bu_key
    FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_open_trace_units`(v_trace_scan_from, p_to_time)
    WHERE is_settled_turn IS TRUE;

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
    SELECT * FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_trace_payload_flags`(v_trace_scan_from, p_to_time);

    IF v_resumed_from IS NOT NULL THEN
      DELETE FROM _tmp_tp WHERE trace_id IN (SELECT trace_id FROM _tmp_resumed);
      INSERT INTO _tmp_tp
      SELECT * FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_trace_payload_flags`(v_resumed_from, p_to_time)
      WHERE trace_id IN (SELECT trace_id FROM _tmp_resumed);
    END IF;

    CREATE OR REPLACE TEMP TABLE _tmp_prior_tp AS
    SELECT
      te.trace_id, te.apphub_application_id, COALESCE(tt.raw_business_unit, '') AS bu_key,
      COALESCE(tt.tenant_id, '') AS tenant_key, te.conversation_id, te.trace_start_time
    FROM _tmp_te AS te
    INNER JOIN _tmp_tr_tenant AS tt ON te.trace_id = tt.trace_id
    INNER JOIN _tmp_tp AS tp ON te.trace_id = tp.trace_id
    UNION DISTINCT
    SELECT
      trace_id, apphub_application_id, COALESCE(business_unit, '') AS bu_key,
      COALESCE(tenant_id, '') AS tenant_key, conversation_id, trace_start_time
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
      te.tool_call_count, te.repeated_tool_call_count, te.tool_error_count, te.http_429_count, te.content_missing_call_count,
      te.platform_guardrail_blocks, te.rule0_pass, te.is_loop_or_error_tail, te.is_healthy_slow_tail,
      te.primary_traffic_type, te.weighted_burndown_tokens, te.production_inference_usd,
      te.conflict_escalation_usd, te.agent_gym_eval_usd, te.span_autorater_judge_usd, te.optimize_usd,
      te.unclassified_usd, te.unpriced_spans, te.trace_span_cost_usd, te.sampling_mode,
      te.sampling_probability, te.scaled_trace_weight, te.cache_hit_ratio, te.context_layer_sha256,
      (tp.trace_id IS NOT NULL) AS has_trace_payload,
      COALESCE(tp.empty_prior_history, TRUE) AS empty_prior_history,
      COALESCE(tp.payload_read_incomplete, FALSE) AS payload_read_incomplete,
      COALESCE(
        (ptp.trace_id IS NOT NULL) OR (te.conversation_id IS NOT NULL AND pconv.min_payload_ts < te.trace_start_time),
        FALSE
      ) AS prior_turn_matched,
      v_now AS staged_at,
      IF(REGEXP_CONTAINS(te.trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(te.trace_id) > 64, TO_HEX(SHA256(te.trace_id)), te.trace_id) AS handoff_trace_id
    FROM _tmp_te AS te
    INNER JOIN _tmp_tr_tenant AS tt ON te.trace_id = tt.trace_id
    INNER JOIN _tmp_full_units AS fu ON COALESCE(tt.raw_business_unit, '__unowned__') = fu.business_unit
    LEFT JOIN _tmp_tp AS tp ON te.trace_id = tp.trace_id
    LEFT JOIN (
      SELECT DISTINCT trace_id, apphub_application_id, bu_key, tenant_key FROM _tmp_prior_tp
    ) AS ptp
      ON COALESCE(tp.previous_interaction_id, te.previous_interaction_id) IS NOT NULL
      AND COALESCE(tp.previous_interaction_id, te.previous_interaction_id) != te.trace_id
      AND ptp.trace_id = COALESCE(tp.previous_interaction_id, te.previous_interaction_id)
      AND ptp.apphub_application_id = te.apphub_application_id
      AND ptp.bu_key = COALESCE(tt.raw_business_unit, '')
      AND ptp.tenant_key = COALESCE(tt.tenant_id, '')
    LEFT JOIN (
      SELECT apphub_application_id, bu_key, tenant_key, conversation_id, MIN(trace_start_time) AS min_payload_ts
      FROM _tmp_prior_tp
      WHERE conversation_id IS NOT NULL
      GROUP BY apphub_application_id, bu_key, tenant_key, conversation_id
    ) AS pconv
      ON te.apphub_application_id = pconv.apphub_application_id
      AND COALESCE(tt.raw_business_unit, '') = pconv.bu_key
      AND COALESCE(tt.tenant_id, '') = pconv.tenant_key
      AND te.conversation_id = pconv.conversation_id;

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

    CREATE OR REPLACE TEMP TABLE _tmp_active_outcomes_all AS
    SELECT * FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_touched_outcomes`(
      v_trace_scan_from, p_to_time, v_outcome_lb_from, v_outcome_as_of
    );

    CREATE OR REPLACE TEMP TABLE _tmp_lb_open_traces AS
    SELECT * FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_open_trace_units`(v_outcome_lb_from, v_outcome_as_of);

    CREATE OR REPLACE TEMP TABLE _tmp_lb_rest_traces AS
    SELECT * FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_restricted_trace_units`(v_outcome_lb_from, v_outcome_as_of);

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
      SELECT ao.outcome_id, COALESCE(ho.business_unit, '__unowned__') AS bu_key
      FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes` AS ho
      INNER JOIN _tmp_active_outcomes_all AS ao
        ON ho.outcome_id = IF(REGEXP_CONTAINS(ao.outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(ao.outcome_id) > 64, TO_HEX(SHA256(ao.outcome_id)), ao.outcome_id)
      WHERE ho.source_region = '${SOURCE_REGION}'
        AND NOT EXISTS (SELECT 1 FROM _tmp_eff_ot_all AS ot WHERE ot.outcome_id = ao.outcome_id)
    )
    SELECT
      o.outcome_id,
      COUNTIF(u.business_unit IS NOT NULL) AS entitled_bu_cnt,
      COUNTIF(u.business_unit IS NULL) AS other_bu_cnt
    FROM obus AS o
    LEFT JOIN _tmp_full_units AS u ON o.bu_key = u.business_unit
    GROUP BY o.outcome_id;

    -- Guard 4: staging an outcome spanning unentitled units would publish partial cross-unit slices (`ADR-055`, `ADR-056`).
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
    SELECT DISTINCT
      outcome_id,
      IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS handoff_outcome_id
    FROM _tmp_outcome_scope
    WHERE other_bu_cnt > 0 AND outcome_id IS NOT NULL;

    CREATE OR REPLACE TEMP TABLE _tmp_active_outcomes AS
    SELECT
      outcome_id,
      IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS handoff_outcome_id
    FROM _tmp_outcome_scope
    WHERE entitled_bu_cnt > 0 AND other_bu_cnt = 0;

    -- Guard 5: missing look-back traces in restricted Silver would skew multi-day outcome verification and cost (`ADR-055`).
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
      refusal_reason, trace_eval_count, outcome_count, sanitized_value_count, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      v_run_id AS run_id, 'REFUSED' AS run_status,
      COALESCE(v_refusal_reason, 'refresh_gold_restricted_staging failed') AS refusal_reason,
      0 AS trace_eval_count, 0 AS outcome_count, 0 AS sanitized_value_count, v_now AS staged_at;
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
    s.model_cost_usd, s.span_judge_cost_usd, s.ai_cost_usd, s.infra_cost_usd, v_now AS staged_at,
    IF(REGEXP_CONTAINS(s.outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(s.outcome_id) > 64, TO_HEX(SHA256(s.outcome_id)), s.outcome_id) AS handoff_outcome_id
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
      OR (ho.business_unit IS NULL AND ho.outcome_id IN (SELECT handoff_outcome_id FROM _tmp_active_outcomes))
    )
    AND ho.outcome_id NOT IN (SELECT handoff_outcome_id FROM _tmp_peer_bu_outcomes)
    AND (
      (ho.activity_time >= p_from_time AND ho.activity_time < p_to_time)
      OR ho.outcome_id IN (SELECT handoff_outcome_id FROM _tmp_active_outcomes)
    )
    AND ho.outcome_id NOT IN (SELECT DISTINCT handoff_outcome_id FROM _tmp_outcomes)
  UNION DISTINCT
  SELECT DISTINCT 'trace' AS entity_type, ht.trace_id AS entity_id, 'removed' AS reason
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval` AS ht
  WHERE ht.source_region = '${SOURCE_REGION}'
    AND COALESCE(ht.business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
    AND ht.trace_start_time >= p_from_time
    AND ht.trace_start_time < p_to_time
    AND ht.trace_id NOT IN (SELECT DISTINCT handoff_trace_id FROM _tmp_staged_trace_eval);

  SET v_dup_trace_cnt = (
    SELECT COUNT(*) - COUNT(DISTINCT trace_id) FROM _tmp_staged_trace_eval
  );
  IF v_dup_trace_cnt > 0 THEN
    SET v_refusal_reason = 'refresh_gold_restricted_staging refused: duplicate trace_id in staged batch';
    RAISE USING MESSAGE = v_refusal_reason;
  END IF;

  BEGIN TRANSACTION;
    DELETE FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval`
    WHERE COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
      AND (
        (trace_start_time >= p_from_time AND trace_start_time < p_to_time)
        OR (
          trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
          AND trace_start_time < TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
          AND trace_id IN (SELECT DISTINCT trace_id FROM _tmp_staged_trace_eval)
        )
      );

    INSERT INTO `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval` (
      trace_id, apphub_application_id, business_unit, tenant_id, effective_risk_tier, risk_tier,
      outcome_id, outcome_owner, conversation_id, previous_interaction_id, trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, repeated_tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      primary_traffic_type, weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio, context_layer_sha256,
      has_trace_payload, empty_prior_history, payload_read_incomplete, prior_turn_matched, staged_at
    )
    SELECT
      trace_id, apphub_application_id, business_unit, tenant_id, effective_risk_tier, risk_tier,
      outcome_id, outcome_owner, conversation_id, previous_interaction_id, trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, repeated_tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      primary_traffic_type, weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio, context_layer_sha256,
      has_trace_payload, empty_prior_history, payload_read_incomplete, prior_turn_matched, staged_at
    FROM _tmp_staged_trace_eval;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval`
    WHERE source_region = '${SOURCE_REGION}'
      AND COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
      AND (
        (trace_start_time >= p_from_time AND trace_start_time < p_to_time)
        OR (
          trace_start_time >= TIMESTAMP_SUB(p_from_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
          AND trace_start_time < TIMESTAMP_ADD(p_to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
          AND trace_id IN (SELECT DISTINCT handoff_trace_id FROM _tmp_staged_trace_eval)
        )
      );

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval` (
      source_region, window_from_time, window_to_time,
      trace_id, apphub_application_id, business_unit, effective_risk_tier, risk_tier,
      outcome_id, outcome_owner, conversation_id, previous_interaction_id, trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, repeated_tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      primary_traffic_type, weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio, context_layer_sha256,
      has_trace_payload, empty_prior_history, payload_read_incomplete, prior_turn_matched, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      handoff_trace_id AS trace_id,
      IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
      business_unit, effective_risk_tier, risk_tier,
      IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
      IF(REGEXP_CONTAINS(outcome_owner, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_owner) > 64, TO_HEX(SHA256(outcome_owner)), outcome_owner) AS outcome_owner,
      IF(REGEXP_CONTAINS(conversation_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(conversation_id) > 64, TO_HEX(SHA256(conversation_id)), conversation_id) AS conversation_id,
      IF(REGEXP_CONTAINS(previous_interaction_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(previous_interaction_id) > 64, TO_HEX(SHA256(previous_interaction_id)), previous_interaction_id) AS previous_interaction_id,
      trace_start_time, trace_end_time,
      trace_latency_ms, span_count, model_call_count, tool_call_count, repeated_tool_call_count, tool_error_count, http_429_count,
      content_missing_call_count, platform_guardrail_blocks, rule0_pass, is_loop_or_error_tail, is_healthy_slow_tail,
      IF(REGEXP_CONTAINS(primary_traffic_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(primary_traffic_type) > 64, NULL, primary_traffic_type) AS primary_traffic_type,
      weighted_burndown_tokens, production_inference_usd, conflict_escalation_usd,
      agent_gym_eval_usd, span_autorater_judge_usd, optimize_usd, unclassified_usd, unpriced_spans,
      trace_span_cost_usd, sampling_mode, sampling_probability, scaled_trace_weight, cache_hit_ratio,
      IF(REGEXP_CONTAINS(context_layer_sha256, r'[^A-Za-z0-9_.:-]') OR LENGTH(context_layer_sha256) > 64, TO_HEX(SHA256(context_layer_sha256)), context_layer_sha256) AS context_layer_sha256,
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
        OR (business_unit IS NULL AND outcome_id IN (SELECT handoff_outcome_id FROM _tmp_active_outcomes))
      )
      AND outcome_id NOT IN (SELECT handoff_outcome_id FROM _tmp_peer_bu_outcomes)
      AND ((activity_time >= p_from_time AND activity_time < p_to_time) OR outcome_id IN (SELECT handoff_outcome_id FROM _tmp_active_outcomes));

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes` (
      source_region, window_from_time, window_to_time,
      outcome_id, apphub_application_id, business_unit, source_mode, agent_name,
      outcome_status, is_verified, activity_time, trace_count, span_count, input_tokens,
      output_tokens, thinking_tokens, unpriced_spans, model_cost_usd, span_judge_cost_usd,
      ai_cost_usd, infra_cost_usd, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      handoff_outcome_id AS outcome_id,
      IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, TO_HEX(SHA256(apphub_application_id)), apphub_application_id) AS apphub_application_id,
      business_unit,
      IF(REGEXP_CONTAINS(source_mode, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(source_mode) > 128, NULL, source_mode) AS source_mode,
      IF(REGEXP_CONTAINS(agent_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(agent_name) > 128, NULL, agent_name) AS agent_name,
      IF(REGEXP_CONTAINS(outcome_status, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_status) > 64, NULL, outcome_status) AS outcome_status,
      is_verified, activity_time, trace_count, span_count, input_tokens,
      output_tokens, thinking_tokens, unpriced_spans, model_cost_usd, span_judge_cost_usd,
      ai_cost_usd, infra_cost_usd, staged_at
    FROM _tmp_outcomes;

    DELETE FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcome_traces`
    WHERE source_region = '${SOURCE_REGION}'
      AND (
        COALESCE(business_unit, '__unowned__') IN (SELECT business_unit FROM _tmp_full_units)
        OR (business_unit IS NULL AND outcome_id IN (SELECT handoff_outcome_id FROM _tmp_active_outcomes))
      )
      AND outcome_id NOT IN (SELECT handoff_outcome_id FROM _tmp_peer_bu_outcomes)
      AND ((activity_time >= p_from_time AND activity_time < p_to_time) OR outcome_id IN (SELECT handoff_outcome_id FROM _tmp_active_outcomes));

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcome_traces` (
      source_region, window_from_time, window_to_time,
      outcome_id, trace_id, business_unit, verdict_cost_share, activity_time, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS outcome_id,
      IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_id) > 64, TO_HEX(SHA256(trace_id)), trace_id) AS trace_id,
      business_unit, verdict_cost_share, activity_time, staged_at
    FROM _tmp_outcome_traces;

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_tombstones` (
      source_region, window_from_time, window_to_time, entity_type, entity_id, reason, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      entity_type,
      IF(REGEXP_CONTAINS(entity_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(entity_id) > 64, TO_HEX(SHA256(entity_id)), entity_id) AS entity_id,
      reason, v_now AS staged_at
    FROM _tmp_tombstones;

    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs` (
      source_region, window_from_time, window_to_time, run_id, run_status,
      refusal_reason, trace_eval_count, outcome_count, sanitized_value_count, staged_at
    )
    SELECT
      '${SOURCE_REGION}' AS source_region, p_from_time AS window_from_time, p_to_time AS window_to_time,
      v_run_id AS run_id, 'SUCCEEDED' AS run_status, CAST(NULL AS STRING) AS refusal_reason,
      (SELECT COUNT(*) FROM _tmp_staged_trace_eval) AS trace_eval_count,
      (SELECT COUNT(*) FROM _tmp_outcomes) AS outcome_count,
      COALESCE((
        SELECT SUM(
          IF(handoff_trace_id != trace_id, 1, 0)
          + IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0)
          + IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, 1, 0)
          + IF(REGEXP_CONTAINS(outcome_owner, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_owner) > 64, 1, 0)
          + IF(REGEXP_CONTAINS(conversation_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(conversation_id) > 64, 1, 0)
          + IF(REGEXP_CONTAINS(previous_interaction_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(previous_interaction_id) > 64, 1, 0)
          + IF(REGEXP_CONTAINS(primary_traffic_type, r'[^A-Za-z0-9_.:-]') OR LENGTH(primary_traffic_type) > 64, 1, 0)
          + IF(REGEXP_CONTAINS(context_layer_sha256, r'[^A-Za-z0-9_.:-]') OR LENGTH(context_layer_sha256) > 64, 1, 0)
        ) FROM _tmp_staged_trace_eval
      ), 0)
        + COALESCE((
          SELECT SUM(
            IF(handoff_outcome_id != outcome_id, 1, 0)
            + IF(REGEXP_CONTAINS(apphub_application_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(apphub_application_id) > 64, 1, 0)
            + IF(REGEXP_CONTAINS(source_mode, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(source_mode) > 128, 1, 0)
            + IF(REGEXP_CONTAINS(agent_name, r'[^A-Za-z0-9_.:/@ -]|  ') OR LENGTH(agent_name) > 128, 1, 0)
            + IF(REGEXP_CONTAINS(outcome_status, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_status) > 64, 1, 0)
          ) FROM _tmp_outcomes
        ), 0)
        + COALESCE((
          SELECT SUM(
            IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(outcome_id) > 64, 1, 0)
            + IF(REGEXP_CONTAINS(trace_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(trace_id) > 64, 1, 0)
          ) FROM _tmp_outcome_traces
        ), 0)
        + COALESCE((
          SELECT SUM(IF(REGEXP_CONTAINS(entity_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(entity_id) > 64, 1, 0))
          FROM _tmp_tombstones
        ), 0)
        + COALESCE((
          SELECT sanitized_value_count
          FROM `agent_eval.gold_open_staging_sanitization`
          WHERE window_from_time = p_from_time AND window_to_time = p_to_time
          ORDER BY staged_at DESC
          LIMIT 1
        ), 0)
        AS sanitized_value_count,
      v_now AS staged_at;
  COMMIT TRANSACTION;
END;
