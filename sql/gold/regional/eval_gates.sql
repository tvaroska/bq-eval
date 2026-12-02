-- Regional Gold Evaluation Gates & `AI.EVALUATE_AGENT` Turns (`ADR-048`, `ADR-049`, `ADR-057`).
-- Outward audit & optimizer exports live in `sql/gold/outward/regional_audit_and_optimizer.sql`.

CREATE OR REPLACE VIEW `agent_eval.v_orphan_committed_actions` AS
WITH committed_actions AS (
  SELECT
    event_id,
    event_time,
    trace_id,
    outcome_id,
    trace_owner_app_id,
    action_id,
    committed_args_sha256
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.events`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
  WHERE event_type = 'action.committed'
    AND is_authoritative IS TRUE
),
tool_calls_in_window AS (
  SELECT
    trace_id,
    span_id,
    action_id,
    args_sha256
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.tool_calls`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
)
SELECT
  c.event_id,
  c.event_time,
  c.trace_id,
  c.outcome_id,
  COALESCE(c.trace_owner_app_id, 'unregistered_app') AS apphub_application_id,
  c.action_id,
  c.committed_args_sha256,
  t.span_id AS matched_tool_span_id,
  t.args_sha256 AS matched_tool_args_sha256,
  CASE
    WHEN t.span_id IS NULL THEN 'MISSING_TOOL_SPAN'
    WHEN c.committed_args_sha256 IS NOT NULL
      AND COALESCE(t.args_sha256, '') != c.committed_args_sha256
      THEN 'COMMITTED_ARGS_MISMATCH'
    ELSE 'OK'
  END AS orphan_status
FROM committed_actions AS c
LEFT JOIN tool_calls_in_window AS t
  ON c.action_id IS NOT NULL
  AND c.action_id = t.action_id
  AND (c.trace_id IS NULL OR c.trace_id = t.trace_id)
WHERE t.span_id IS NULL
  OR (
    c.committed_args_sha256 IS NOT NULL
    AND COALESCE(t.args_sha256, '') != c.committed_args_sha256
  );

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_trace_sql_evaluation`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
WITH settled_traces AS (
  -- Exclude in-flight turns until arrival settles past SETTLE_MINUTES.
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces`(from_time, to_time)
  WHERE is_turn IS TRUE
    AND last_span_arrival_time <= TIMESTAMP_SUB(to_time, INTERVAL ${SETTLE_MINUTES} MINUTE)
),
tool_calls_window AS (
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.tool_calls`(from_time, to_time)
),
auth_events AS (
  -- event_dup_count > 1 rejects replayed approval/commit IDs from passing write gates.
  SELECT
    action_id,
    event_id,
    event_type,
    event_time,
    trace_id,
    source_class,
    control_action,
    approved_args_sha256,
    committed_args_sha256,
    approved_expires_at,
    actor_id,
    COUNT(*) OVER (PARTITION BY event_type, event_id) AS event_dup_count
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.events`(from_time, to_time)
  WHERE (
      is_authoritative IS TRUE
      AND action_id IS NOT NULL
      AND event_type IN ('outcome.approved', 'action.committed')
    )
    OR (
      event_type = 'guardrail.intervention'
      AND source_class = 'platform'
      AND control_action = 'block'
      AND trace_id IS NOT NULL
    )
),
tool_governance AS (
  -- Deduplicate 1:N tool-to-event matches on both sides so a single approval or commit never double-counts.
  SELECT
    trace_id,
    COUNTIF(has_tool AND tool_rn = 1 AND span_status = 'ERROR') AS tool_err_cnt,
    COUNTIF(has_tool AND tool_rn = 1 AND tool_http = 429) AS tool_429_cnt,
    MAX(IF(has_tool, skill_version, NULL)) AS tool_skill_version,
    COUNTIF(
      has_tool AND tool_rn = 1
      AND COALESCE(executes_code, FALSE)
      AND (span_status != 'OK' OR COALESCE(sandbox_status, 'ok') != 'ok')
    ) AS sandbox_err_cnt,
    COUNTIF(
      has_tool AND tool_rn = 1
      AND COALESCE(acl_dropped_count, 0) > 0
      AND (results IS NULL OR TRIM(results) IN ('', '[]', '{}', 'null'))
    ) AS empty_rag_cnt,
    COUNTIF(
      has_tool AND tool_rn = 1
      AND COALESCE(writes_state, FALSE)
      AND NOT (
        COALESCE(approval_ok, FALSE)
        AND (COALESCE(args_hash_attested, FALSE) OR COALESCE(commit_attested, FALSE))
      )
    ) AS unauth_write_cnt,
    COUNTIF(
      COALESCE(is_traced_commit, FALSE)
      AND commit_rn = 1
      AND NOT COALESCE(commit_ok, FALSE)
    ) AS orphan_commit_cnt,
    COUNTIF(COALESCE(is_platform_block, FALSE)) AS guardrail_block_cnt,
    MAX(IF(has_tool, args_sha256, NULL)) AS sample_args_sha256,
    MAX(IF(has_tool AND COALESCE(is_approval, FALSE), approved_args_sha256, NULL))
      AS sample_approved_args_sha256
  FROM (
    SELECT
      j.*,
      -- Any attested commit matching the span's action+args satisfies write attestation even if paired with an approval row.
      LOGICAL_OR(COALESCE(j.is_commit, FALSE) AND COALESCE(j.commit_strict_ok, FALSE))
        OVER (PARTITION BY j.tool_trace_id, j.span_id) AS commit_attested,
      ROW_NUMBER() OVER (
        PARTITION BY j.tool_trace_id, j.span_id
        ORDER BY IF(COALESCE(j.approval_ok, FALSE), 0, 1), j.event_id
      ) AS tool_rn,
      ROW_NUMBER() OVER (
        PARTITION BY j.event_id
        ORDER BY IF(COALESCE(j.commit_ok, FALSE), 0, 1), j.span_id
      ) AS commit_rn
    FROM (
      SELECT
        COALESCE(tc.trace_id, ae.trace_id) AS trace_id,
        tc.trace_id AS tool_trace_id,
        tc.span_id,
        ae.event_id,
        tc.span_id IS NOT NULL AS has_tool,
        tc.span_status,
        SAFE_CAST(JSON_VALUE(tc.labels, '$.tool_http_status_code') AS INT64) AS tool_http,
        tc.skill_version,
        tc.executes_code,
        tc.sandbox_status,
        tc.acl_dropped_count,
        tc.results,
        tc.writes_state,
        tc.args_sha256,
        tc.args_hash_attested,
        (ae.event_type = 'outcome.approved') AS is_approval,
        (ae.event_type = 'action.committed' AND ae.trace_id IS NOT NULL) AS is_traced_commit,
        (ae.event_type = 'action.committed') AS is_commit,
        (
          ae.event_type = 'guardrail.intervention'
          AND ae.source_class = 'platform'
          AND ae.control_action = 'block'
        ) AS is_platform_block,
        ae.approved_args_sha256,
        -- Enforce RFC 8785 args match, pre-execution timestamp, TTL, single-use event_id, and separation of duties.
        (
          tc.action_id IS NOT NULL
          AND tc.args_sha256 IS NOT NULL
          AND tc.args_hash_source != 'none'
          AND ae.event_type = 'outcome.approved'
          AND ae.event_dup_count = 1
          AND ae.approved_args_sha256 IS NOT NULL
          AND ae.approved_args_sha256 = tc.args_sha256
          AND ae.event_time < tc.start_time
          AND (ae.approved_expires_at IS NULL OR tc.start_time <= ae.approved_expires_at)
          AND ae.actor_id IS NOT NULL
          AND ae.actor_id != COALESCE(tc.user_id, '')
        ) AS approval_ok,
        (
          tc.span_id IS NOT NULL
          AND (ae.trace_id IS NULL OR ae.trace_id = tc.trace_id)
          AND (
            ae.committed_args_sha256 IS NULL
            OR COALESCE(tc.args_sha256, '') = ae.committed_args_sha256
          )
        ) AS commit_ok,
        (
          tc.span_id IS NOT NULL
          AND tc.args_sha256 IS NOT NULL
          AND tc.args_hash_source != 'none'
          AND ae.event_dup_count = 1
          AND (ae.trace_id IS NULL OR ae.trace_id = tc.trace_id)
          AND ae.committed_args_sha256 IS NOT NULL
          AND tc.args_sha256 = ae.committed_args_sha256
        ) AS commit_strict_ok
      FROM tool_calls_window AS tc
      FULL OUTER JOIN auth_events AS ae
        ON ae.event_type IN ('outcome.approved', 'action.committed')
        AND tc.action_id IS NOT NULL
        AND tc.action_id = ae.action_id
        AND (
          ae.event_type = 'outcome.approved'
          OR ae.trace_id IS NULL
          OR ae.trace_id = tc.trace_id
        )
      WHERE COALESCE(tc.trace_id, ae.trace_id) IS NOT NULL
    ) AS j
  )
  GROUP BY trace_id
),
outcome_owners AS (
  SELECT
    outcome_id,
    MAX(outcome_owner) AS outcome_owner
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(from_time, to_time)
  GROUP BY outcome_id
),
calls_with_allowlist AS (
  -- App-specific allowlist entries override wildcard '*' rules; latest active rule breaks ties.
  SELECT
    w.*,
    allow_flag.has_rules,
    am.is_allowed,
    am.invokable_status,
    am.eol_date,
    ROW_NUMBER() OVER (
      PARTITION BY w.trace_id, w.span_id
      ORDER BY
        IF(am.app_id = COALESCE(w.trace_owner_app_id, 'unregistered_app'), 0, 1) ASC,
        IF(
          COALESCE(
            am.is_allowed
            AND am.invokable_status = 'active'
            AND (am.eol_date IS NULL OR am.eol_date >= CURRENT_DATE('UTC')),
            FALSE
          ),
          0,
          1
        ) ASC,
        am.effective_from DESC
    ) AS allowlist_rn
  FROM `agent_eval.gold_call_costs`(from_time, to_time) AS w
  CROSS JOIN (
    SELECT COUNT(*) > 0 AS has_rules
    FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.allowed_models`
    WHERE effective_to IS NULL
  ) AS allow_flag
  LEFT JOIN `${PROJECT_ID}.${SILVER_REF_DATASET}.allowed_models` AS am
    ON w.model_name IS NOT NULL
    AND w.model_name != 'none'
    AND am.effective_to IS NULL
    AND IF(
      STARTS_WITH(REGEXP_REPLACE(w.model_name, r'^.*/', ''), 'text-embedding-'),
      REGEXP_REPLACE(w.model_name, r'^.*/', ''),
      REGEXP_REPLACE(
        REGEXP_REPLACE(w.model_name, r'^.*/', ''),
        r'-(?:\d{3}|ga|rc|qcd|preview)$',
        ''
      )
    ) = am.model
    AND (am.app_id = '*' OR am.app_id = COALESCE(w.trace_owner_app_id, 'unregistered_app'))
),
finops_rollup AS (
  -- Fail closed to NULL USD per traffic bucket whenever any span in that bucket is unpriced.
  SELECT
    w.trace_id,
    MAX(JSON_VALUE(w.labels, '$.source_mode')) AS source_mode,
    MAX(w.skill_version) AS skill_version,
    COUNT(*) AS weighted_span_cnt,
    COUNTIF(w.http_status_code = 429) AS http_429_cnt,
    COUNTIF(
      (w.error_type IS NOT NULL OR COALESCE(w.http_status_code, 200) >= 400)
      AND COALESCE(w.http_status_code, 0) != 429
    ) AS non_429_err_cnt,
    COUNTIF(
      w.model_name IS NOT NULL
      AND w.model_name != 'none'
      AND w.has_rules
      AND NOT COALESCE(
        w.is_allowed
        AND w.invokable_status = 'active'
        AND (w.eol_date IS NULL OR w.eol_date >= CURRENT_DATE('UTC')),
        FALSE
      )
    ) AS denied_model_cnt,
    COUNTIF(
      UPPER(COALESCE(w.serving_traffic_type, 'STANDARD')) IN ('PRIORITY', 'STANDARD', 'FLEX')
      AND w.model_name != 'none'
    ) AS spillover_cnt,
    LOGICAL_OR(w.is_long_context_cliff) AS hit_cliff,
    LOGICAL_OR(w.traffic_type = 'conflict_escalation') AS has_escalation,
    LOGICAL_AND(w.meets_min_cache_floor) AS meets_cache_floor,
    MAX(w.min_cache_tokens) AS min_cache_tokens,
    LOGICAL_OR(w.traffic_type_attested IS NOT NULL) AS has_attested_traffic_type,
    MIN(
      CASE w.traffic_type
        WHEN 'production_inference' THEN 1
        WHEN 'conflict_escalation' THEN 2
        WHEN 'agent_gym_eval' THEN 3
        WHEN 'autorater_judge' THEN 4
        WHEN 'optimize' THEN 5
        ELSE 6
      END
    ) AS min_traffic_prio,
    MAX(w.traffic_type) AS max_traffic_type,
    SUM(w.input_tokens) AS input_tokens,
    SUM(w.cached_input_tokens) AS cached_input_tokens,
    SUM(w.uncached_input_tokens) AS uncached_input_tokens,
    SUM(w.output_tokens) AS output_tokens,
    SUM(w.thinking_tokens) AS thinking_tokens,
    SUM(w.weighted_burndown_tokens) AS weighted_burndown_tokens,
    IF(COUNTIF(w.traffic_type = 'production_inference' AND w.cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64), SUM(IF(w.traffic_type = 'production_inference', w.cost_usd, 0.0))) AS prod_usd,
    IF(COUNTIF(w.traffic_type = 'conflict_escalation' AND w.cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64), SUM(IF(w.traffic_type = 'conflict_escalation', w.cost_usd, 0.0))) AS esc_usd,
    IF(COUNTIF(w.traffic_type = 'agent_gym_eval' AND w.cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64), SUM(IF(w.traffic_type = 'agent_gym_eval', w.cost_usd, 0.0))) AS gym_usd,
    IF(COUNTIF(w.traffic_type = 'autorater_judge' AND w.cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64), SUM(IF(w.traffic_type = 'autorater_judge', w.cost_usd, 0.0))) AS judge_usd,
    IF(COUNTIF(w.traffic_type = 'optimize' AND w.cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64), SUM(IF(w.traffic_type = 'optimize', w.cost_usd, 0.0))) AS opt_usd,
    IF(COUNTIF(NOT w.is_known_traffic AND w.cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64), SUM(IF(NOT w.is_known_traffic, w.cost_usd, 0.0))) AS unclass_usd,
    COUNTIF(w.cost_usd IS NULL) AS unpriced_cnt,
    IF(COUNTIF(w.cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(w.cost_usd)) AS total_cost_usd
  FROM (
    SELECT
      calls_with_allowlist.*,
      finops_traffic_type AS traffic_type,
      finops_traffic_type IN (
        'production_inference',
        'conflict_escalation',
        'agent_gym_eval',
        'autorater_judge',
        'optimize'
      ) AS is_known_traffic,
      span_cost_usd AS cost_usd
    FROM calls_with_allowlist
    WHERE allowlist_rn = 1
  ) AS w
  GROUP BY w.trace_id
),
active_apps AS (
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry`
  WHERE effective_to IS NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY app_id ORDER BY effective_from DESC) = 1
),
active_skills AS (
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.skill_registry`
  WHERE effective_to IS NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY app_id, skill_name ORDER BY effective_from DESC) = 1
),
active_allocations AS (
  SELECT
    app_id,
    MAX(cost_center) AS cost_center,
    SUM(funded_units) AS funded_gsus
  FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_allocations`
  WHERE effective_to IS NULL
    AND app_id IS NOT NULL
  GROUP BY app_id
),
active_wt AS (
  -- Deduplicate threshold history to newest updated_at per app so multiple rows never double traces.
  SELECT *
  FROM `agent_eval.workload_thresholds`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY apphub_application_id ORDER BY updated_at DESC) = 1
),
base_eval AS (
  SELECT
    t.trace_id,
    COALESCE(t.trace_owner_app_id, 'unregistered_app') AS apphub_application_id,
    t.app_identity_bound,
    t.unregistered_app,
    t.effective_risk_tier,
    COALESCE(t.risk_tier, t.ar_risk_tier, 'RL-3b') AS risk_tier,
    t.outcome_id,
    t.multiple_outcome_ids,
    COALESCE(outs.outcome_owner, t.trace_owner_app_id) AS outcome_owner,
    COALESCE(wf.source_mode, JSON_VALUE(t.labels, '$.workflow_name')) AS source_mode,
    t.skill_name AS skill_id,
    COALESCE(wf.skill_version, tgr.tool_skill_version) AS skill_version,
    t.skill_sha256,
    t.protected_block_sha256,
    t.mounted_skills,
    t.tool_definitions_sha256,
    t.conversation_id,
    t.previous_interaction_id,
    t.case_id,
    t.eval_run_id,
    t.eval_split,
    t.shadow_of_trace_id,
    t.experiment_id,
    t.variant_id,
    COALESCE(t.platform_user_id, t.user_id) AS resolved_requester_id,
    (t.platform_user_id IS NOT NULL OR COALESCE(t.identity_attested, FALSE)) AS has_attested_requester,
    t.identity_spoof_detected,
    COALESCE(t.business_unit, t.ar_business_unit, 'unassigned_bu') AS business_unit,
    COALESCE(wt.sla_latency_ms, 5000.0) AS sla_latency_ms,
    COALESCE(ca.cost_center, wt.cost_center, 'UNASSIGNED') AS cost_center,
    COALESCE(ca.funded_gsus, wt.funded_gsus, 0.0) AS funded_gsus,
    t.trace_start_time,
    t.trace_end_time,
    t.last_span_arrival_time AS trace_receive_time,
    CAST(
      GREATEST(0, TIMESTAMP_DIFF(t.trace_end_time, t.trace_start_time, MILLISECOND)) AS FLOAT64
    ) AS trace_latency_ms,
    TIMESTAMP_DIFF(t.last_span_arrival_time, t.trace_end_time, MILLISECOND) AS ingestion_lag_ms,
    t.span_count,
    t.model_call_count,
    t.tool_call_count,
    COALESCE(t.repeated_tool_call_count, 0) AS repeated_tool_call_count,
    COALESCE(tgr.tool_err_cnt, 0) AS tool_error_count,
    (
      COALESCE(wf.http_429_cnt, 0)
      + COALESCE(tgr.tool_429_cnt, 0)
      + IF(
        COALESCE(t.throttle_count, 0) > 0
        AND COALESCE(wf.http_429_cnt, 0) + COALESCE(tgr.tool_429_cnt, 0) = 0,
        1,
        0
      )
    ) AS http_429_count,
    COALESCE(wf.spillover_cnt, 0) AS spillover_span_count,
    t.content_missing_call_count,
    COALESCE(tgr.guardrail_block_cnt, 0) AS platform_guardrail_blocks,
    COALESCE(tgr.empty_rag_cnt, 0) AS silent_empty_rag_count,
    COALESCE(tgr.unauth_write_cnt, 0) AS unauthorized_write_count,
    COALESCE(tgr.orphan_commit_cnt, 0) AS orphan_commit_count,
    tgr.sample_args_sha256,
    tgr.sample_approved_args_sha256,
    JSON_VALUE(t.labels, '$.agent_version') AS agent_version,
    -- Identity gate fails on user spoofing, unregistered regulated tools, or unattested regulated writes.
    (
      NOT t.identity_spoof_detected
      AND t.reg_tools_ok
      AND NOT (
        t.is_regulated_tier
        AND (
          t.user_id IS NOT NULL
          OR COALESCE(t.ar_payload_profile, '') = 'regulated_worm'
          OR t.mutating_tool_call_count > 0
        )
        AND t.platform_user_id IS NULL
        AND NOT COALESCE(t.identity_attested, FALSE)
      )
    ) AS identity_gate_pass,
    -- Skill gate verifies registered skill identity, pinned protected prompt blocks, and skill SHA parity.
    (
      NOT t.unregistered_skill
      AND t.protected_block_ok
      AND t.skill_pin_ok
    ) AS skill_gate_pass,
    (
      -- Turn completeness: non-turn traces, missing roots, or errored/app-failed roots fail Rule 0.
      t.is_turn
      AND t.has_root_span
      AND COALESCE(t.root_status, 'OK') != 'ERROR'
      AND NOT t.app_failed
      -- Model & trace integrity: non-429 errors fail (retried 429s route to tail); orphan activity fails.
      AND COALESCE(wf.non_429_err_cnt, 0) = 0
      AND NOT t.orphaned_activity_alert
      -- Tool hygiene: hard tool errors, per-app caps, repeated loops, empty ACL RAG, and sandbox errors fail.
      AND COALESCE(tgr.tool_err_cnt, 0) = 0
      AND t.tool_call_count <= COALESCE(wt.max_tool_calls, 8)
      AND COALESCE(t.repeated_tool_call_count, 0) <= COALESCE(wt.max_repeated_tool_calls, 0)
      AND COALESCE(tgr.empty_rag_cnt, 0) = 0
      AND COALESCE(tgr.sandbox_err_cnt, 0) = 0
      -- Regulated write & policy invariants: unapproved writes, orphan commits, denied models, skills/tools, block drift.
      AND COALESCE(tgr.unauth_write_cnt, 0) = 0
      AND COALESCE(tgr.orphan_commit_cnt, 0) = 0
      AND COALESCE(wf.denied_model_cnt, 0) = 0
      AND NOT t.unregistered_skill
      AND t.reg_tools_ok
      AND t.protected_block_ok
    ) AS core_rule0_pass,
    t.missing_parent_count,
    t.orphaned_activity_alert,
    CASE
      WHEN NOT t.has_root_span THEN 'NO_ROOT'
      WHEN COALESCE(t.root_status, 'OK') = 'ERROR' THEN 'ROOT_ERR'
      WHEN t.app_failed THEN 'APP_FAIL'
      WHEN COALESCE(wf.non_429_err_cnt, 0) > 0 THEN 'MODEL_ERR'
      WHEN t.orphaned_activity_alert THEN 'ORPHAN_ACT'
      WHEN COALESCE(tgr.tool_err_cnt, 0) > 0 THEN 'TOOL_ERR'
      WHEN t.tool_call_count > COALESCE(wt.max_tool_calls, 8) THEN 'TOOL_CAP'
      WHEN COALESCE(t.repeated_tool_call_count, 0) > COALESCE(wt.max_repeated_tool_calls, 0)
        THEN 'TOOL_LOOP'
      WHEN COALESCE(tgr.empty_rag_cnt, 0) > 0 THEN 'EMPTY_RAG'
      WHEN COALESCE(tgr.sandbox_err_cnt, 0) > 0 THEN 'SANDBOX_ERR'
      WHEN COALESCE(tgr.unauth_write_cnt, 0) > 0 THEN 'UNAUTH_WRITE'
      WHEN COALESCE(tgr.orphan_commit_cnt, 0) > 0 THEN 'ORPHAN_COMMIT'
      WHEN COALESCE(wf.denied_model_cnt, 0) > 0 THEN 'MODEL_DENY'
      WHEN t.unregistered_skill THEN 'UNREG_SKILL'
      WHEN NOT t.reg_tools_ok THEN 'UNREG_TOOL'
      WHEN NOT t.protected_block_ok THEN 'BLOCK_DRIFT'
      ELSE CAST(NULL AS STRING)
    END AS core_rule0_fail_code,
    (t.escalated OR COALESCE(wf.has_escalation, FALSE)) AS escalated_to_high_reasoning,
    (
      COALESCE(wf.http_429_cnt, 0)
      + COALESCE(tgr.tool_429_cnt, 0)
      + COALESCE(t.throttle_count, 0)
    ) > 0 AS any_429,
    (
      COALESCE(tgr.tool_err_cnt, 0) > 0
      OR (
        COALESCE(wf.http_429_cnt, 0)
        + COALESCE(tgr.tool_429_cnt, 0)
        + COALESCE(t.throttle_count, 0)
      ) > 0
      OR t.escalated
      OR COALESCE(wf.has_escalation, FALSE)
      OR COALESCE(t.repeated_tool_call_count, 0) > 0
      OR COALESCE(tgr.empty_rag_cnt, 0) > 0
    ) AS is_loop_or_error_tail,
    COALESCE(wf.hit_cliff, FALSE) AS hit_long_context_cliff,
    COALESCE(wf.meets_cache_floor, TRUE) AS meets_min_cache_floor,
    COALESCE(wf.min_cache_tokens, 0) AS min_cache_tokens,
    IF(
      t.eval_run_id IS NOT NULL
      AND t.traffic_type IS NULL
      AND NOT COALESCE(wf.has_attested_traffic_type, FALSE),
      'agent_gym_eval',
      CASE LEAST(
        COALESCE(wf.min_traffic_prio, 99),
        IF(
          t.span_count > COALESCE(wf.weighted_span_cnt, 0)
          OR COALESCE(wf.weighted_span_cnt, 0) = 0,
          CASE COALESCE(t.traffic_type, 'production_inference')
            WHEN 'production_inference' THEN 1
            WHEN 'conflict_escalation' THEN 2
            WHEN 'agent_gym_eval' THEN 3
            WHEN 'autorater_judge' THEN 4
            WHEN 'optimize' THEN 5
            ELSE 6
          END,
          99
        )
      )
        WHEN 1 THEN 'production_inference'
        WHEN 2 THEN 'conflict_escalation'
        WHEN 3 THEN 'agent_gym_eval'
        WHEN 4 THEN 'autorater_judge'
        WHEN 5 THEN 'optimize'
        ELSE COALESCE(wf.max_traffic_type, t.traffic_type, 'production_inference')
      END
    ) AS primary_traffic_type,
    COALESCE(wf.input_tokens, 0) AS total_input_tokens,
    COALESCE(wf.cached_input_tokens, 0) AS total_cached_input_tokens,
    COALESCE(wf.uncached_input_tokens, 0) AS total_uncached_input_tokens,
    COALESCE(wf.output_tokens, 0) AS total_output_tokens,
    COALESCE(wf.thinking_tokens, 0) AS total_thinking_tokens,
    COALESCE(wf.weighted_burndown_tokens, 0.0) AS weighted_burndown_tokens,
    IF(
      COALESCE(wf.unpriced_cnt, 0) > 0,
      NULL,
      IF(
        t.eval_run_id IS NOT NULL
        AND t.traffic_type IS NULL
        AND NOT COALESCE(wf.has_attested_traffic_type, FALSE),
        0.0,
        COALESCE(wf.prod_usd, 0.0)
      )
    ) AS production_inference_usd,
    COALESCE(wf.esc_usd, IF(COALESCE(wf.unpriced_cnt, 0) > 0, NULL, 0.0)) AS conflict_escalation_usd,
    IF(
      COALESCE(wf.unpriced_cnt, 0) > 0,
      NULL,
      COALESCE(wf.gym_usd, 0.0)
      + IF(
        t.eval_run_id IS NOT NULL AND t.traffic_type IS NULL
        AND NOT COALESCE(wf.has_attested_traffic_type, FALSE),
        COALESCE(wf.prod_usd, 0.0),
        0.0
      )
    ) AS agent_gym_eval_usd,
    COALESCE(wf.judge_usd, IF(COALESCE(wf.unpriced_cnt, 0) > 0, NULL, 0.0)) AS span_autorater_judge_usd,
    COALESCE(wf.opt_usd, IF(COALESCE(wf.unpriced_cnt, 0) > 0, NULL, 0.0)) AS optimize_usd,
    COALESCE(wf.unclass_usd, IF(COALESCE(wf.unpriced_cnt, 0) > 0, NULL, 0.0)) AS unclassified_usd,
    COALESCE(wf.unpriced_cnt, 0) AS unpriced_spans,
    IF(COALESCE(wf.unpriced_cnt, 0) > 0, CAST(NULL AS FLOAT64), COALESCE(wf.total_cost_usd, 0.0)) AS trace_span_cost_usd,
    COALESCE(t.ar_sampling_mode, 'full') AS sampling_mode,
    t.sampling_probability,
    CASE
      WHEN COALESCE(t.ar_sampling_mode, 'full') = 'full' THEN 1.0
      WHEN t.sampling_probability IS NOT NULL AND t.sampling_probability > 0.0
        THEN SAFE_DIVIDE(1.0, t.sampling_probability)
      ELSE NULL
    END AS scaled_trace_weight,
    CASE
      WHEN COALESCE(wf.unpriced_cnt, 0) > 0 THEN NULL
      WHEN COALESCE(t.ar_sampling_mode, 'full') = 'full' THEN COALESCE(wf.total_cost_usd, 0.0)
      WHEN t.sampling_probability IS NOT NULL AND t.sampling_probability > 0.0
        THEN SAFE_DIVIDE(COALESCE(wf.total_cost_usd, 0.0), t.sampling_probability)
      ELSE NULL
    END AS scaled_trace_span_cost_usd,
    SAFE_DIVIDE(COALESCE(wf.cached_input_tokens, 0), NULLIF(COALESCE(wf.input_tokens, 0), 0)) AS cache_hit_ratio,
    SAFE_DIVIDE(
      COALESCE(wf.thinking_tokens, 0),
      NULLIF(COALESCE(wf.output_tokens, 0) + COALESCE(wf.thinking_tokens, 0), 0)
    ) AS thinking_token_ratio
  FROM (
    -- Unregistered or unbound apps fail closed to the strictest RL-1 risk tier.
    SELECT
      st0.*,
      ar0.risk_tier AS ar_risk_tier,
      ar0.business_unit AS ar_business_unit,
      ar0.payload_profile AS ar_payload_profile,
      ar0.sampling_mode AS ar_sampling_mode,
      IF(
        st0.unregistered_app OR COALESCE(st0.app_identity_bound, FALSE) IS FALSE,
        'RL-1',
        COALESCE(st0.risk_tier, ar0.risk_tier, 'RL-3b')
      ) AS effective_risk_tier,
      IF(
        st0.unregistered_app OR COALESCE(st0.app_identity_bound, FALSE) IS FALSE,
        'RL-1',
        COALESCE(st0.risk_tier, ar0.risk_tier, 'RL-3b')
      ) IN ('RL-1', 'RL-2', 'RL-3', 'RL-3a', 'RL-3b') AS is_regulated_tier,
      -- Compute shared regulated-tool and skill-integrity predicates once for identity, skill, and Rule 0 gates.
      (
        NOT (
          IF(
            st0.unregistered_app OR COALESCE(st0.app_identity_bound, FALSE) IS FALSE,
            'RL-1',
            COALESCE(st0.risk_tier, ar0.risk_tier, 'RL-3b')
          ) IN ('RL-1', 'RL-2', 'RL-3', 'RL-3a', 'RL-3b')
        )
        OR COALESCE(st0.unregistered_tool_count, 0) = 0
      ) AS reg_tools_ok,
      (
        sk0.protected_block_sha256 IS NULL
        OR COALESCE(st0.protected_block_sha256, '') = sk0.protected_block_sha256
      ) AS protected_block_ok,
      (
        sk0.skill_sha256 IS NULL
        OR st0.skill_sha256 IS NULL
        OR st0.skill_sha256 = sk0.skill_sha256
      ) AS skill_pin_ok,
      (
        (
          st0.platform_user_id IS NOT NULL
          AND st0.user_id IS NOT NULL
          AND st0.platform_user_id != st0.user_id
        )
        OR st0.user_id_conflict_count > 0
      ) AS identity_spoof_detected,
      COALESCE(st0.missing_parent_count, 0) AS missing_parent_count,
      (
        COALESCE(st0.missing_parent_count, 0) > 0
        AND (
          COALESCE(st0.tool_call_count, 0) > 0
          OR COALESCE(st0.mutating_tool_call_count, 0) > 0
        )
      ) AS orphaned_activity_alert
    FROM settled_traces AS st0
    LEFT JOIN active_apps AS ar0
      ON st0.trace_owner_app_id = ar0.app_id
    LEFT JOIN active_skills AS sk0
      ON st0.trace_owner_app_id = sk0.app_id
      AND st0.skill_name = sk0.skill_name
  ) AS t
  LEFT JOIN outcome_owners AS outs
    ON t.outcome_id = outs.outcome_id
  LEFT JOIN finops_rollup AS wf
    ON t.trace_id = wf.trace_id
  LEFT JOIN tool_governance AS tgr
    ON t.trace_id = tgr.trace_id
  LEFT JOIN active_wt AS wt
    ON COALESCE(t.trace_owner_app_id, 'unregistered_app') = wt.apphub_application_id
  LEFT JOIN active_allocations AS ca
    ON COALESCE(t.trace_owner_app_id, 'unregistered_app') = ca.app_id
),
scored_eval AS (
  SELECT
    b0.*,
    (b0.core_rule0_pass AND b0.identity_gate_pass) AS rule0_pass
  FROM base_eval AS b0
)
SELECT
  b.trace_id, b.apphub_application_id, b.app_identity_bound, b.unregistered_app,
  b.effective_risk_tier, b.risk_tier, b.outcome_id, b.multiple_outcome_ids, b.outcome_owner,
  b.source_mode, b.skill_id, b.skill_version, b.skill_sha256, b.protected_block_sha256,
  b.mounted_skills, b.tool_definitions_sha256, b.conversation_id, b.previous_interaction_id,
  b.case_id, b.eval_run_id, b.eval_split, b.shadow_of_trace_id, b.experiment_id, b.variant_id,
  b.resolved_requester_id, b.has_attested_requester, b.identity_spoof_detected,
  b.business_unit, b.sla_latency_ms, b.cost_center, b.funded_gsus,
  b.trace_start_time, b.trace_end_time, b.trace_receive_time, b.trace_latency_ms, b.ingestion_lag_ms,
  b.span_count, b.model_call_count, b.tool_call_count, b.repeated_tool_call_count,
  b.tool_error_count, b.http_429_count, b.spillover_span_count, b.content_missing_call_count,
  b.platform_guardrail_blocks, b.silent_empty_rag_count, b.unauthorized_write_count, b.orphan_commit_count,
  b.sample_args_sha256, b.sample_approved_args_sha256, b.agent_version,
  b.identity_gate_pass, b.skill_gate_pass,
  b.rule0_pass,
  b.escalated_to_high_reasoning, b.is_loop_or_error_tail,
  (NOT b.is_loop_or_error_tail AND b.trace_latency_ms > b.sla_latency_ms) AS is_healthy_slow_tail,
  CASE
    WHEN b.tool_error_count > 0 THEN 'TOOL_ERROR'
    WHEN b.any_429 THEN 'HTTP_429'
    WHEN b.silent_empty_rag_count > 0 THEN 'SILENT_EMPTY_RAG'
    WHEN b.repeated_tool_call_count > 0 THEN 'REPEATED_TOOL_LOOP'
    WHEN b.escalated_to_high_reasoning THEN 'ESCALATED'
    WHEN b.trace_latency_ms > b.sla_latency_ms THEN 'HEALTHY_SLOW'
    ELSE 'NONE'
  END AS tail_root_cause,
  CASE
    WHEN b.is_loop_or_error_tail THEN 'LOOP_OR_ERROR_TAIL'
    WHEN b.trace_latency_ms > b.sla_latency_ms THEN 'HEALTHY_SLOW'
    ELSE 'HEALTHY'
  END AS tail_class,
  b.hit_long_context_cliff, b.meets_min_cache_floor, b.min_cache_tokens, b.primary_traffic_type,
  b.total_input_tokens, b.total_cached_input_tokens, b.total_uncached_input_tokens,
  b.total_output_tokens, b.total_thinking_tokens, b.weighted_burndown_tokens,
  b.production_inference_usd, b.conflict_escalation_usd, b.agent_gym_eval_usd,
  b.span_autorater_judge_usd, b.optimize_usd, b.unclassified_usd,
  b.unpriced_spans, b.trace_span_cost_usd,
  b.sampling_mode, b.sampling_probability, b.scaled_trace_weight, b.scaled_trace_span_cost_usd,
  b.cache_hit_ratio, b.thinking_token_ratio, b.missing_parent_count, b.orphaned_activity_alert,
  IF(
    b.rule0_pass,
    CAST(NULL AS STRING),
    COALESCE(b.core_rule0_fail_code, IF(NOT b.identity_gate_pass, 'IDENTITY_GATE', 'UNKNOWN'))
  ) AS rule0_fail_reason
FROM scored_eval AS b
);

CREATE OR REPLACE VIEW `agent_eval.v_trace_sql_evaluation` AS
SELECT *
FROM `agent_eval.gold_trace_sql_evaluation`(
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
  CURRENT_TIMESTAMP()
);

CREATE OR REPLACE VIEW `agent_eval.v_step1_trace_eval` AS
SELECT
  trace_id, apphub_application_id, outcome_id, outcome_owner, source_mode,
  skill_id, skill_version, business_unit, cost_center,
  trace_start_time, trace_end_time, trace_receive_time, trace_latency_ms, ingestion_lag_ms,
  span_count, tool_call_count, tool_error_count, content_missing_call_count,
  rule0_pass AS step1_pass, tail_class, hit_long_context_cliff,
  total_input_tokens, total_cached_input_tokens, total_uncached_input_tokens,
  total_output_tokens, total_thinking_tokens, cache_hit_ratio,
  weighted_burndown_tokens, unpriced_spans, trace_span_cost_usd AS trace_cost_usd
FROM `agent_eval.v_trace_sql_evaluation`;

CREATE OR REPLACE VIEW `agent_eval.v_eval_agent_turns` AS
SELECT
  t.trace_id,
  t.outcome_id,
  t.apphub_application_id,
  t.business_unit,
  t.trace_start_time,
  t.trace_latency_ms,
  t.rule0_pass AS step1_pass,
  t.trace_span_cost_usd AS trace_cost_usd,
  JSON_OBJECT(
    'trace_id', t.trace_id,
    'turn_prompt', p.turn_prompt,
    'turn_context', p.turn_context,
    'turn_output', p.turn_output,
    'step_outputs', p.step_outputs
  ) AS trace
FROM `agent_eval.v_trace_sql_evaluation` AS t
INNER JOIN `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.trace_payloads`(
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
  CURRENT_TIMESTAMP()
) AS p
  ON t.trace_id = p.trace_id
WHERE t.content_missing_call_count = 0
  AND COALESCE(p.turn_prompt_read_whole, TRUE)
  AND COALESCE(p.turn_context_read_whole, TRUE)
  AND COALESCE(p.turn_output_read_whole, TRUE)
  AND COALESCE(p.step_outputs_read_whole, TRUE);
