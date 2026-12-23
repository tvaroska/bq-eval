-- Regional rule gate (`ADR-048`, `ADR-049`, `ADR-057`): the deterministic rules a settled turn must pass.
-- `gold_trace_rule_gate` is the first of three chained table functions and the only one that reads Silver,
-- the registries, the thresholds and the priced calls: each once, because two rule clauses need counts from
-- the priced calls. `tail_classes.sql` adds the monitoring classes; `trace_cost.sql` adds the cost columns
-- and carries the public name `gold_trace_sql_evaluation`.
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

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_trace_rule_gate`(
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
  -- Look back across GOLD_LOOKBACK_HOURS so single-use approval checks catch replays from earlier windows.
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.tool_calls`(
    TIMESTAMP_SUB(from_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    to_time
  )
),
auth_events AS (
  -- Look back across GOLD_LOOKBACK_HOURS for approvals and forward by READ_MARGIN_MINUTES for late commits;
  -- keep action_id-less commits for orphan-commit detection.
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
    COALESCE(duplicate_count, 0) AS duplicate_count,
    COALESCE(conflict_count, 0) AS conflict_count,
    COUNT(*) OVER (PARTITION BY event_type, event_id) AS event_dup_count
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.events`(
    TIMESTAMP_SUB(from_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    TIMESTAMP_ADD(to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
  )
  WHERE (
      is_authoritative IS TRUE
      AND (
        (event_type = 'outcome.approved' AND action_id IS NOT NULL)
        OR event_type = 'action.committed'
      )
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
        COALESCE(single_use_approval_ok, FALSE)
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
      (COALESCE(j.approval_ok, FALSE) AND j.approval_use_count = 1) AS single_use_approval_ok,
      -- Any attested commit matching the span's action+args satisfies write attestation even if paired with an approval row.
      LOGICAL_OR(COALESCE(j.is_commit, FALSE) AND COALESCE(j.commit_strict_ok, FALSE))
        OVER (PARTITION BY j.tool_trace_id, j.span_id) AS commit_attested,
      ROW_NUMBER() OVER (
        PARTITION BY j.tool_trace_id, j.span_id
        ORDER BY IF(COALESCE(j.approval_ok, FALSE) AND j.approval_use_count = 1, 0, 1), j.event_id
      ) AS tool_rn,
      ROW_NUMBER() OVER (
        PARTITION BY j.event_id
        ORDER BY IF(COALESCE(j.commit_ok, FALSE), 0, 1), j.span_id
      ) AS commit_rn
    FROM (
      SELECT
        j0.*,
        SUM(
          IF(j0.has_tool AND COALESCE(j0.writes_state, FALSE) AND COALESCE(j0.is_approval, FALSE), 1, 0)
        ) OVER (PARTITION BY j0.event_id) AS approval_use_count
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
        -- Enforce RFC 8785 args match, pre-execution timestamp, mandatory TTL, single-use event_id, and case-insensitive SoD.
        (
          tc.action_id IS NOT NULL
          AND tc.args_sha256 IS NOT NULL
          AND tc.args_hash_source != 'none'
          AND ae.event_type = 'outcome.approved'
          AND ae.event_dup_count = 1
          AND ae.duplicate_count = 0
          AND ae.conflict_count = 0
          AND ae.approved_args_sha256 IS NOT NULL
          AND ae.approved_args_sha256 = tc.args_sha256
          AND ae.event_time < tc.start_time
          AND ae.approved_expires_at IS NOT NULL
          AND tc.start_time <= ae.approved_expires_at
          AND NULLIF(TRIM(ae.actor_id), '') IS NOT NULL
          AND NULLIF(TRIM(COALESCE(st.platform_user_id, st.user_id, tc.user_id)), '') IS NOT NULL
          AND LOWER(TRIM(ae.actor_id))
            != LOWER(TRIM(COALESCE(st.platform_user_id, st.user_id, tc.user_id)))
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
          AND ae.duplicate_count = 0
          AND ae.conflict_count = 0
          AND (ae.trace_id IS NULL OR ae.trace_id = tc.trace_id)
          AND ae.committed_args_sha256 IS NOT NULL
          AND tc.args_sha256 = ae.committed_args_sha256
        ) AS commit_strict_ok
      FROM tool_calls_window AS tc
      LEFT JOIN settled_traces AS st
        ON tc.trace_id = st.trace_id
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
      ) AS j0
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
active_apps AS (
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry`
  WHERE effective_to IS NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY app_id
    ORDER BY
      effective_from DESC,
      COALESCE(risk_tier, '') DESC,
      COALESCE(business_unit, '') DESC,
      COALESCE(payload_profile, '') DESC,
      COALESCE(sampling_mode, '') DESC,
      COALESCE(apphub_application_id, '') DESC,
      COALESCE(service_name, '') DESC
  ) = 1
),
calls_with_allowlist AS (
  -- Match full allowlist scope (`*` or NULL wildcard) and strip `@version` pins;
  -- more specific scope wins, then newest rule, then DENY beats ALLOW on exact ties.
  -- Rules and end of life are read as of the call, so evaluating a window again later gives the same result.
  SELECT
    w.*,
    COALESCE(
      w.start_time >= rule_span.first_rule_from
      AND (rule_span.has_open_rule OR w.start_time < rule_span.last_rule_to),
      FALSE
    ) AS has_rules,
    am.is_allowed,
    am.invokable_status,
    am.eol_date,
    ROW_NUMBER() OVER (
      PARTITION BY w.trace_id, w.span_id
      ORDER BY
        IF(am.app_id = COALESCE(w.trace_owner_app_id, 'unregistered_app'), 0, 1) ASC,
        IF(am.business_unit IS NOT NULL AND am.business_unit != '*', 0, 1) ASC,
        IF(am.risk_tier IS NOT NULL AND am.risk_tier != '*', 0, 1) ASC,
        IF(am.environment IS NOT NULL AND am.environment != '*', 0, 1) ASC,
        IF(am.region IS NOT NULL AND am.region != '*', 0, 1) ASC,
        IF(am.provider IS NOT NULL AND am.provider != '*', 0, 1) ASC,
        am.effective_from DESC,
        IF(
          COALESCE(
            am.is_allowed
            AND am.invokable_status = 'active'
            AND (am.eol_date IS NULL OR am.eol_date >= DATE(w.start_time)),
            FALSE
          ),
          1,
          0
        ) ASC,
        COALESCE(am.provider, '') ASC,
        COALESCE(am.region, '') ASC,
        COALESCE(am.environment, '') ASC,
        COALESCE(am.business_unit, '') ASC,
        COALESCE(am.risk_tier, '') ASC,
        COALESCE(am.lifecycle_tier, '') ASC,
        COALESCE(am.invokable_status, '') ASC,
        IF(am.zdr_allowed, 0, 1) ASC,
        COALESCE(am.migration_target_model, '') ASC
    ) AS allowlist_rn
  FROM `agent_eval.gold_call_costs`(from_time, to_time) AS w
  LEFT JOIN settled_traces AS st
    ON w.trace_id = st.trace_id
  LEFT JOIN active_apps AS ar
    ON w.trace_owner_app_id = ar.app_id
  CROSS JOIN (
    -- A list exists for a call from the first rule's start to the last rule's end; a gap between rule periods counts too.
    SELECT
      MIN(effective_from) AS first_rule_from,
      MAX(effective_to) AS last_rule_to,
      COUNTIF(effective_to IS NULL) > 0 AS has_open_rule
    FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.allowed_models`
  ) AS rule_span
  LEFT JOIN `${PROJECT_ID}.${SILVER_REF_DATASET}.allowed_models` AS am
    ON w.model_name IS NOT NULL
    AND w.model_name != 'none'
    AND am.effective_from <= w.start_time
    AND (am.effective_to IS NULL OR am.effective_to > w.start_time)
    AND IF(
      STARTS_WITH(
        REGEXP_REPLACE(REGEXP_REPLACE(TRIM(w.model_name), r'@.*$', ''), r'^.*/', ''),
        'text-embedding-'
      ),
      REGEXP_REPLACE(
        REGEXP_REPLACE(REGEXP_REPLACE(TRIM(w.model_name), r'@.*$', ''), r'^.*/', ''),
        r'-(?:ga|rc|qcd|preview)$',
        ''
      ),
      REGEXP_REPLACE(
        REGEXP_REPLACE(REGEXP_REPLACE(TRIM(w.model_name), r'@.*$', ''), r'^.*/', ''),
        r'-(?:\d{3}|ga|rc|qcd|preview)$',
        ''
      )
    ) = am.model
    AND (
      am.app_id IS NULL
      OR am.app_id = '*'
      OR am.app_id = COALESCE(w.trace_owner_app_id, 'unregistered_app')
    )
    AND (
      am.provider IS NULL
      OR am.provider = '*'
      OR LOWER(am.provider) = LOWER(COALESCE(w.provider, ''))
    )
    AND (
      am.region IS NULL
      OR am.region = '*'
      OR LOWER(am.region) = LOWER('${SOURCE_REGION}')
    )
    AND (
      am.environment IS NULL
      OR am.environment = '*'
      OR LOWER(am.environment) = LOWER(COALESCE(ar.environment, ''))
    )
    AND (
      am.business_unit IS NULL
      OR am.business_unit = '*'
      OR LOWER(am.business_unit) = LOWER(COALESCE(st.business_unit, ar.business_unit, 'unassigned_bu'))
    )
    AND (
      am.risk_tier IS NULL
      OR am.risk_tier = '*'
      OR am.risk_tier = IF(
        COALESCE(st.unregistered_app, w.trace_owner_app_id IS NULL)
        OR COALESCE(st.app_identity_bound, FALSE) IS FALSE,
        'RL-1',
        COALESCE(st.risk_tier, ar.risk_tier, 'RL-1')
      )
    )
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
        AND (w.eol_date IS NULL OR w.eol_date >= DATE(w.start_time)),
        FALSE
      )
    ) AS denied_model_cnt,
    COUNTIF(
      UPPER(COALESCE(w.serving_traffic_type, 'STANDARD')) IN (
        'PRIORITY', 'STANDARD', 'DEFERRED', 'OFFPEAK', 'FLEX',
        'ON_DEMAND', 'ON_DEMAND_PRIORITY', 'ON_DEMAND_DEFERRED', 'ON_DEMAND_OFFPEAK', 'ON_DEMAND_FLEX'
      )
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
active_skills AS (
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_REF_DATASET}.skill_registry`
  WHERE effective_to IS NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY app_id, skill_name
    ORDER BY
      effective_from DESC,
      skill_version DESC,
      skill_sha256 DESC,
      COALESCE(protected_block_sha256, '') DESC
  ) = 1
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
    COALESCE(wf.source_mode, t.workflow_name) AS source_mode,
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
    t.content_missing_call_count,
    COALESCE(tgr.guardrail_block_cnt, 0) AS platform_guardrail_blocks,
    COALESCE(tgr.empty_rag_cnt, 0) AS silent_empty_rag_count,
    COALESCE(tgr.unauth_write_cnt, 0) AS unauthorized_write_count,
    COALESCE(tgr.orphan_commit_cnt, 0) AS orphan_commit_count,
    tgr.sample_args_sha256,
    tgr.sample_approved_args_sha256,
    t.agent_version,
    t.context_layer_sha256,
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
    t.missing_parent_cnt AS missing_parent_count,
    t.orphaned_activity_alert,
    -- The one list of core rules: the first clause a turn breaks gives its code, and `core_rule0_pass`
    -- below is "no code". Non-turn traces never reach it: `settled_traces` skips them.
    CASE
      -- Guards against counting rootless or runtime-only traces as completed turns without an app entry span (ADR-029, ADR-037).
      WHEN NOT t.has_root_span THEN 'NO_ROOT'
      -- Guards against judging or verifying turns whose root application span ended in error (ADR-020, ADR-051).
      WHEN COALESCE(t.root_status, 'OK') = 'ERROR' THEN 'ROOT_ERR'
      -- Guards against passing turns where the app self-reported a crash, kept separate from guardrail blocks (CRITICAL.md, ADR-051).
      WHEN t.app_failed THEN 'APP_FAIL'
      -- Guards against swallowed non-429 model errors while letting recovered HTTP 429 retries route to tail (ADR-051, specs/gold.md).
      WHEN COALESCE(wf.non_429_err_cnt, 0) > 0 THEN 'MODEL_ERR'
      -- Guards against missing-parent tool or mutating traces while ignoring normal service-hop server orphans (ADR-037, specs/gold.md).
      WHEN t.orphaned_activity_alert THEN 'ORPHAN_ACT'
      -- Guards against passing or judging turns with failed tool calls (CRITICAL.md, ADR-051).
      WHEN COALESCE(tgr.tool_err_cnt, 0) > 0 THEN 'TOOL_ERR'
      -- Guards against runaway per-turn tool-call loops beyond the application cap (ADR-014, specs/gold.md).
      WHEN t.tool_call_count > COALESCE(wt.max_tool_calls, 8) THEN 'TOOL_CAP'
      -- Guards against stuck identical-argument tool retry loops beyond per-app repeat caps (ADR-050, specs/gold.md).
      WHEN COALESCE(t.repeated_tool_call_count, 0) > COALESCE(wt.max_repeated_tool_calls, 0)
        THEN 'TOOL_LOOP'
      -- Guards against silent empty-RAG responses where ACL filtering dropped every retrieved document (ADR-033, ADR-050, specs/gold.md).
      WHEN COALESCE(tgr.empty_rag_cnt, 0) > 0 THEN 'EMPTY_RAG'
      -- Guards against verifying turns whose code-executing sandbox call failed or did not run cleanly (specs/gold.md).
      WHEN COALESCE(tgr.sandbox_err_cnt, 0) > 0 THEN 'SANDBOX_ERR'
      -- Guards against state-writing calls lacking attested RFC 8785 approval, SoD, TTL, or single-use check (ADR-029, ADR-041).
      WHEN COALESCE(tgr.unauth_write_cnt, 0) > 0 THEN 'UNAUTH_WRITE'
      -- Guards against committed writes whose tool span was dropped at the 65,533 B OTLP limit or args mismatched (ADR-032, specs/gold.md).
      WHEN COALESCE(tgr.orphan_commit_cnt, 0) > 0 THEN 'ORPHAN_COMMIT'
      -- Guards against calls to unapproved, inactive, or past-EOL models under the allow-list valid at call time (ADR-067, specs/gold.md).
      WHEN COALESCE(wf.denied_model_cnt, 0) > 0 THEN 'MODEL_DENY'
      -- Guards against unapproved or unpinned skills bypassing authoritative skill_registry governance (ADR-032, specs/gold.md).
      WHEN t.unregistered_skill THEN 'UNREG_SKILL'
      -- Guards against treating unregistered tools as read-only on regulated-tier applications (CRITICAL.md, ADR-029, specs/gold.md).
      WHEN NOT t.reg_tools_ok THEN 'UNREG_TOOL'
      -- Guards against tampered or drifted protected prompt blocks versus authoritative skill_registry pins (CRITICAL.md, specs/gold.md).
      WHEN NOT t.protected_block_ok THEN 'BLOCK_DRIFT'
      -- Guards against missing or mismatched skill SHA-256 digests versus authoritative skill_registry pins (CRITICAL.md, specs/gold.md).
      WHEN NOT t.skill_pin_ok THEN 'SKILL_PIN'
      ELSE CAST(NULL AS STRING)
    END AS core_rule0_fail_code,
    t.sampling_probability,
    -- Read once above and handed on as read: `tail_classes.sql` and `trace_cost.sql` shape them.
    wt.sla_latency_ms AS threshold_sla_latency_ms,
    wt.cost_center AS threshold_cost_center,
    wt.funded_gsus AS threshold_funded_gsus,
    t.throttle_count AS trace_throttle_count,
    t.escalated AS trace_escalated,
    t.traffic_type AS trace_traffic_type,
    t.ar_sampling_mode AS registry_sampling_mode,
    tgr.tool_429_cnt AS tool_429_count,
    wf.http_429_cnt AS calls_http_429_count,
    wf.has_escalation AS calls_has_escalation,
    wf.weighted_span_cnt AS calls_weighted_span_count,
    wf.spillover_cnt AS calls_spillover_count,
    wf.hit_cliff AS calls_hit_cliff,
    wf.meets_cache_floor AS calls_meet_cache_floor,
    wf.min_cache_tokens AS calls_min_cache_tokens,
    wf.has_attested_traffic_type AS calls_have_attested_traffic_type,
    wf.min_traffic_prio AS calls_min_traffic_priority,
    wf.max_traffic_type AS calls_max_traffic_type,
    wf.input_tokens AS calls_input_tokens,
    wf.cached_input_tokens AS calls_cached_input_tokens,
    wf.uncached_input_tokens AS calls_uncached_input_tokens,
    wf.output_tokens AS calls_output_tokens,
    wf.thinking_tokens AS calls_thinking_tokens,
    wf.weighted_burndown_tokens AS calls_weighted_burndown_tokens,
    wf.prod_usd AS calls_production_usd,
    wf.esc_usd AS calls_escalation_usd,
    wf.gym_usd AS calls_gym_usd,
    wf.judge_usd AS calls_judge_usd,
    wf.opt_usd AS calls_optimize_usd,
    wf.unclass_usd AS calls_unclassified_usd,
    wf.unpriced_cnt AS calls_unpriced_count,
    wf.total_cost_usd AS calls_total_cost_usd
  FROM (
    -- Unregistered, unbound, or missing-tier apps fail closed to the strictest RL-1 risk tier.
    SELECT
      st0.*,
      ar0.risk_tier AS ar_risk_tier,
      ar0.business_unit AS ar_business_unit,
      ar0.payload_profile AS ar_payload_profile,
      ar0.sampling_mode AS ar_sampling_mode,
      IF(
        st0.unregistered_app OR COALESCE(st0.app_identity_bound, FALSE) IS FALSE,
        'RL-1',
        COALESCE(st0.risk_tier, ar0.risk_tier, 'RL-1')
      ) AS effective_risk_tier,
      IF(
        st0.unregistered_app OR COALESCE(st0.app_identity_bound, FALSE) IS FALSE,
        'RL-1',
        COALESCE(st0.risk_tier, ar0.risk_tier, 'RL-1')
      ) IN ('RL-1', 'RL-2', 'RL-3', 'RL-3a', 'RL-3b') AS is_regulated_tier,
      -- Compute shared regulated-tool and skill-integrity predicates once for identity, skill, and Rule 0 gates.
      (
        NOT (
          IF(
            st0.unregistered_app OR COALESCE(st0.app_identity_bound, FALSE) IS FALSE,
            'RL-1',
            COALESCE(st0.risk_tier, ar0.risk_tier, 'RL-1')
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
        OR COALESCE(st0.skill_sha256, '') = sk0.skill_sha256
      ) AS skill_pin_ok,
      (
        (
          st0.platform_user_id IS NOT NULL
          AND st0.user_id IS NOT NULL
          AND st0.platform_user_id != st0.user_id
        )
        OR st0.user_id_conflict_count > 0
      ) AS identity_spoof_detected,
      COALESCE(st0.missing_parent_count, 0) AS missing_parent_cnt,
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
  -- Join SCD-2 workload_thresholds as of trace_start_time so historical re-runs preserve prior gates (SQL-018).
  LEFT JOIN `agent_eval.workload_thresholds` AS wt
    ON COALESCE(t.trace_owner_app_id, 'unregistered_app') = wt.apphub_application_id
    AND (wt.effective_from IS NULL OR wt.effective_from <= t.trace_start_time)
    AND (wt.effective_to IS NULL OR t.trace_start_time < wt.effective_to)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY t.trace_id
    ORDER BY
      IF(wt.apphub_application_id IS NOT NULL, 0, 1) ASC,
      COALESCE(wt.effective_from, TIMESTAMP '1970-01-01 00:00:00 UTC') DESC,
      wt.updated_at DESC,
      wt.sla_latency_ms DESC,
      COALESCE(wt.max_tool_calls, -1) DESC,
      COALESCE(wt.max_repeated_tool_calls, -1) DESC,
      COALESCE(wt.cost_center, '') DESC,
      COALESCE(wt.funded_gsus, -1.0) DESC
  ) = 1
),
scored_eval AS (
  SELECT
    b0.*,
    (b0.core_rule0_pass AND b0.identity_gate_pass) AS rule0_pass
  FROM (
    -- Read off the code, so a clause cannot be in the flag and missing from the code, or the reverse.
    SELECT
      b1.*,
      (b1.core_rule0_fail_code IS NULL) AS core_rule0_pass
    FROM base_eval AS b1
  ) AS b0
)
SELECT
  b.*,
  IF(
    b.rule0_pass,
    CAST(NULL AS STRING),
    COALESCE(b.core_rule0_fail_code, IF(NOT b.identity_gate_pass, 'IDENTITY_GATE', 'UNKNOWN'))
  ) AS rule0_fail_reason
FROM scored_eval AS b
);
