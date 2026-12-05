-- Silver Events (`events_base`, `silver_restricted.events`, `silver_open.events_open`).
-- Unions the landed rows of `events_landed` with closing spans, keeps one row per event, and resolves owner,
-- business unit and tenant with gateway/root tenant & midnight-boundary safety.

CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.events_base`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  -- Extend span lookup back by READ_MARGIN_MINUTES so midnight-straddling turns keep closing spans, owner, BU, and tenant.
  WITH base_spans AS (
    SELECT *
    FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.spans`(
      TIMESTAMP_SUB(from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE),
      to_time
    )
  ),
  span_trace_ctx AS (
    SELECT
      s.*,
      ROW_NUMBER() OVER (
        ORDER BY s.trace_id ASC, s.span_id ASC, s.start_time ASC, COALESCE(s.source_class, '') ASC
      ) AS span_uid,
      ROW_NUMBER() OVER (
        PARTITION BY s.trace_id
        ORDER BY CASE WHEN s.source_class IS NOT NULL THEN 0 ELSE 1 END, s.start_time ASC, s.span_id ASC
      ) AS root_rn,
      ROW_NUMBER() OVER (
        PARTITION BY s.trace_id
        ORDER BY CASE WHEN s.source_class = 'platform' AND s.caller_app_id IS NOT NULL THEN 0 ELSE 1 END, s.start_time ASC, s.span_id ASC
      ) AS gw_caller_rn,
      ROW_NUMBER() OVER (
        PARTITION BY s.trace_id
        ORDER BY CASE WHEN s.source_class = 'platform' AND s.tenant_id IS NOT NULL THEN 0 ELSE 1 END, s.start_time ASC, s.span_id ASC
      ) AS gw_tenant_rn,
      ROW_NUMBER() OVER (
        PARTITION BY s.trace_id
        ORDER BY CASE WHEN s.tenant_id IS NOT NULL THEN 0 ELSE 1 END, s.start_time ASC, s.span_id ASC
      ) AS any_tenant_rn
    FROM base_spans AS s
  ),
  span_resolved AS (
    SELECT
      c.trace_id,
      c.span_id,
      c.start_time,
      c.source_class,
      c.outcome_id,
      c.outcome_owner,
      c.action_id,
      c.app_id,
      c.tenant_id,
      c.tool_name,
      CASE WHEN c.has_gw_caller THEN gw_r.app_id ELSE c.root_app_id END AS trace_owner_app_id,
      c.root_user_id AS trace_user_id,
      COALESCE(c.gw_tenant_id, c.root_tenant_id, c.earliest_tenant_id) AS trace_tenant_id,
      ROW_NUMBER() OVER (
        PARTITION BY c.span_uid
        ORDER BY gw_r.effective_from DESC, COALESCE(gw_r.service_name, '') ASC, COALESCE(gw_r.environment, '') ASC
      ) AS gw_reg_rn
    FROM (
      SELECT
        t.*,
        MAX(CASE WHEN t.root_rn = 1 AND t.source_class IS NOT NULL THEN t.app_id END) OVER (PARTITION BY t.trace_id) AS root_app_id,
        MAX(CASE WHEN t.root_rn = 1 AND t.source_class IS NOT NULL THEN t.user_id END) OVER (PARTITION BY t.trace_id) AS root_user_id,
        MAX(CASE WHEN t.root_rn = 1 AND t.source_class IS NOT NULL THEN t.tenant_id END) OVER (PARTITION BY t.trace_id) AS root_tenant_id,
        MAX(CASE WHEN t.source_class = 'platform' AND t.caller_app_id IS NOT NULL THEN 1 ELSE 0 END) OVER (PARTITION BY t.trace_id) = 1 AS has_gw_caller,
        MAX(CASE WHEN t.gw_caller_rn = 1 AND t.source_class = 'platform' THEN t.caller_app_id END) OVER (PARTITION BY t.trace_id) AS gw_caller_app_id,
        MAX(CASE WHEN t.gw_caller_rn = 1 AND t.source_class = 'platform' AND t.caller_app_id IS NOT NULL THEN t.start_time END) OVER (PARTITION BY t.trace_id) AS gw_start_time,
        MAX(CASE WHEN t.gw_tenant_rn = 1 AND t.source_class = 'platform' THEN t.tenant_id END) OVER (PARTITION BY t.trace_id) AS gw_tenant_id,
        MAX(CASE WHEN t.any_tenant_rn = 1 THEN t.tenant_id END) OVER (PARTITION BY t.trace_id) AS earliest_tenant_id
      FROM span_trace_ctx AS t
    ) AS c
    LEFT JOIN `${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry` AS gw_r
      ON c.gw_caller_app_id IS NOT NULL
      AND gw_r.app_id = c.gw_caller_app_id
      AND gw_r.effective_from <= c.gw_start_time
      AND (gw_r.effective_to IS NULL OR c.gw_start_time < gw_r.effective_to)
  ),
  owner_lookup AS (
    SELECT
      k.key_kind,
      CASE k.key_kind
        WHEN 'trace' THEN s.trace_id
        WHEN 'action' THEN s.action_id
        WHEN 'outcome' THEN s.outcome_id
      END AS key_id,
      ARRAY_AGG(
        CASE k.key_kind
          WHEN 'trace' THEN s.trace_owner_app_id
          WHEN 'action' THEN COALESCE(s.trace_owner_app_id, s.app_id)
          WHEN 'outcome' THEN COALESCE(s.trace_owner_app_id, s.outcome_owner, s.app_id)
        END IGNORE NULLS ORDER BY s.start_time ASC, s.span_id ASC LIMIT 1
      )[SAFE_OFFSET(0)] AS app_id,
      ARRAY_AGG(
        CASE WHEN k.key_kind = 'trace' THEN s.trace_user_id END
        IGNORE NULLS ORDER BY s.start_time ASC, s.span_id ASC LIMIT 1
      )[SAFE_OFFSET(0)] AS trace_user_id,
      ARRAY_AGG(
        COALESCE(s.trace_tenant_id, s.tenant_id)
        IGNORE NULLS ORDER BY s.start_time ASC, s.span_id ASC LIMIT 1
      )[SAFE_OFFSET(0)] AS tenant_id,
      STRING_AGG(
        CASE WHEN k.key_kind = 'trace' AND s.source_class = 'platform' AND s.action_id IS NOT NULL AND s.tool_name IS NOT NULL THEN CONCAT(s.action_id, ':', s.tool_name) END,
        '|'
      ) AS action_tools_kv
    FROM span_resolved AS s
    CROSS JOIN (
      SELECT 'trace' AS key_kind
      UNION ALL SELECT 'action' AS key_kind
      UNION ALL SELECT 'outcome' AS key_kind
    ) AS k
    WHERE s.gw_reg_rn = 1
      AND (
        (k.key_kind = 'trace' AND s.trace_id IS NOT NULL)
        OR (k.key_kind = 'action' AND s.action_id IS NOT NULL)
        OR (k.key_kind = 'outcome' AND s.outcome_id IS NOT NULL)
      )
    GROUP BY 1, 2
  ),
  raw_events AS (
    SELECT *
    FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.events_landed`(from_time, to_time)

    UNION ALL

    -- Closing spans (`outcome.closed`) are added here, not in `events_landed`: they come from `base_spans`,
    -- which this function already reads for ownership.
    SELECT
      CONCAT('span:', s.trace_id, ':', s.span_id) AS event_id,
      s.start_time AS event_time,
      'outcome.closed' AS event_type,
      JSON_VALUE(s.labels, '$.service_name') AS source_system,
      COALESCE(s.source_class, 'application') AS source_class,
      FALSE AS is_authoritative,
      s.trace_id, s.span_id, s.response_id, s.outcome_id,
      CAST(NULL AS STRING) AS linked_outcome_id,
      s.outcome_status,
      CAST(NULL AS STRING) AS state_transition_to,
      s.conversation_id,
      s.outcome_owner AS claimed_owner,
      s.action_id, s.nudge_id,
      CAST(NULL AS STRING) AS control_id,
      CAST(NULL AS STRING) AS control_layer,
      CAST(NULL AS STRING) AS control_action,
      CAST(NULL AS STRING) AS action_args,
      CAST(NULL AS TIMESTAMP) AS approved_expires_at,
      CAST(NULL AS STRING) AS feedback_reason,
      s.user_id, s.tenant_id,
      CAST(NULL AS STRING) AS actor_id,
      CAST(NULL AS JSON) AS payload_json,
      CAST(NULL AS JSON) AS extra_restricted_labels,
      JSON_STRIP_NULLS(JSON_OBJECT(
        'mcp_method_name', JSON_VALUE(s.labels, '$.mcp_method_name'),
        'a2a_task_id', JSON_VALUE(s.labels, '$.a2a_task_id'),
        'a2a_task_state', JSON_VALUE(s.labels, '$.a2a_task_state')
      )) AS extra_open_labels
    FROM base_spans AS s
    WHERE s.span_name = 'outcome.closed'
      AND s.start_time >= from_time AND s.start_time < to_time
  ),
  signed AS (
    SELECT
      r.*,
      -- Only log rows add restricted-only label keys; every other source has one label set for both sides.
      COALESCE(r.extra_restricted_labels, r.extra_open_labels) AS restricted_label_set,
      COALESCE(JSON_VALUE(r.payload_json, '$.tool_name'), JSON_VALUE(r.payload_json, '$."gen_ai.tool.name"'), JSON_VALUE(r.action_args, '$.tool_name')) AS claimed_tool_name,
      TO_JSON_STRING(JSON_OBJECT(
        'action_args', r.action_args, 'action_id', r.action_id, 'actor_id', r.actor_id,
        'approved_expires_at', FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6S', r.approved_expires_at),
        'control_action', r.control_action, 'control_id', r.control_id, 'control_layer', r.control_layer,
        'conversation_id', r.conversation_id, 'event_type', r.event_type, 'nudge_id', r.nudge_id,
        'outcome_id', r.outcome_id,
        'payload_json', CASE WHEN r.payload_json IS NOT NULL THEN TO_JSON_STRING(r.payload_json) END,
        'response_id', r.response_id, 'source_system', r.source_system, 'span_id', r.span_id,
        'tenant_id', r.tenant_id, 'trace_id', r.trace_id, 'user_id', r.user_id
      )) AS row_content_sig
    FROM raw_events AS r
  ),
  ranked AS (
    SELECT
      s.*,
      ROW_NUMBER() OVER (PARTITION BY s.source_class, s.event_id ORDER BY s.event_time ASC, s.row_content_sig ASC) AS ev_rn,
      FIRST_VALUE(s.row_content_sig) OVER (PARTITION BY s.source_class, s.event_id ORDER BY s.event_time ASC, s.row_content_sig ASC) AS winning_sig
    FROM signed AS s
  ),
  with_counts AS (
    SELECT
      r.*,
      SUM(CASE WHEN r.ev_rn > 1 AND r.row_content_sig = r.winning_sig THEN 1 ELSE 0 END) OVER (PARTITION BY r.source_class, r.event_id) AS duplicate_count,
      SUM(CASE WHEN r.ev_rn > 1 AND r.row_content_sig != r.winning_sig THEN 1 ELSE 0 END) OVER (PARTITION BY r.source_class, r.event_id) AS conflict_count,
      IF(
        r.action_id IS NOT NULL
          AND MIN(IF(r.is_authoritative AND r.ev_rn = 1, r.claimed_tool_name, NULL)) OVER (PARTITION BY r.action_id)
            = MAX(IF(r.is_authoritative AND r.ev_rn = 1, r.claimed_tool_name, NULL)) OVER (PARTITION BY r.action_id),
        MIN(IF(r.is_authoritative AND r.ev_rn = 1, r.claimed_tool_name, NULL)) OVER (PARTITION BY r.action_id),
        CAST(NULL AS STRING)
      ) AS sor_action_tool_name,
      IF(
        r.outcome_id IS NOT NULL,
        MIN(IF(r.is_authoritative AND r.ev_rn = 1, r.claimed_owner, NULL)) OVER (PARTITION BY r.outcome_id),
        CAST(NULL AS STRING)
      ) AS sor_outcome_owner
    FROM ranked AS r
  ),
  with_owner AS (
    SELECT
      w.*,
      MAX(CASE WHEN om.key_kind = 'trace' THEN om.app_id END) OVER (PARTITION BY w.source_class, w.event_id) AS to_app_id,
      MAX(CASE WHEN om.key_kind = 'action' THEN om.app_id END) OVER (PARTITION BY w.source_class, w.event_id) AS a_app_id,
      MAX(CASE WHEN om.key_kind = 'outcome' THEN om.app_id END) OVER (PARTITION BY w.source_class, w.event_id) AS o_app_id,
      MAX(CASE WHEN om.key_kind = 'trace' THEN om.tenant_id END) OVER (PARTITION BY w.source_class, w.event_id) AS to_tenant_id,
      MAX(CASE WHEN om.key_kind = 'action' THEN om.tenant_id END) OVER (PARTITION BY w.source_class, w.event_id) AS a_tenant_id,
      MAX(CASE WHEN om.key_kind = 'outcome' THEN om.tenant_id END) OVER (PARTITION BY w.source_class, w.event_id) AS o_tenant_id,
      MAX(CASE WHEN om.key_kind = 'trace' THEN om.trace_user_id END) OVER (PARTITION BY w.source_class, w.event_id) AS to_user_id,
      MAX(CASE WHEN om.key_kind = 'trace' THEN om.action_tools_kv END) OVER (PARTITION BY w.source_class, w.event_id) AS to_action_tools_kv,
      ROW_NUMBER() OVER (
        PARTITION BY w.source_class, w.event_id
        ORDER BY CASE om.key_kind WHEN 'trace' THEN 1 WHEN 'action' THEN 2 WHEN 'outcome' THEN 3 ELSE 4 END ASC
      ) AS om_rn
    FROM with_counts AS w
    LEFT JOIN owner_lookup AS om
      ON (om.key_kind = 'trace' AND w.trace_id IS NOT NULL AND om.key_id = w.trace_id)
      OR (om.key_kind = 'action' AND w.action_id IS NOT NULL AND om.key_id = w.action_id)
      OR (om.key_kind = 'outcome' AND w.outcome_id IS NOT NULL AND om.key_id = w.outcome_id)
    WHERE w.ev_rn = 1
  ),
  with_bu AS (
    SELECT
      w.*,
      r.app_id AS verified_app_id,
      COALESCE(
        r.business_unit,
        IF(
          w.source_class IN ('system_of_record', 'platform'),
          NULLIF(JSON_VALUE(w.payload_json, '$.business_unit'), ''),
          CAST(NULL AS STRING)
        )
      ) AS business_unit,
      -- Trace-level gateway/root tenant takes precedence over untrusted child spans (blocks UC4 cross-tenant spoofing).
      COALESCE(w.to_tenant_id, w.a_tenant_id, w.o_tenant_id, w.tenant_id) AS resolved_tenant_id,
      COALESCE(w.user_id, w.to_user_id) AS resolved_user_id,
      COALESCE(
        JSON_VALUE(w.payload_json, '$.tool_name'),
        JSON_VALUE(w.payload_json, '$."gen_ai.tool.name"'),
        w.sor_action_tool_name,
        CASE
          WHEN w.action_id IS NOT NULL AND STRPOS(CONCAT('|', COALESCE(w.to_action_tools_kv, ''), '|'), CONCAT('|', w.action_id, ':')) > 0 THEN
            SUBSTR(
              SUBSTR(CONCAT('|', w.to_action_tools_kv, '|'), STRPOS(CONCAT('|', w.to_action_tools_kv, '|'), CONCAT('|', w.action_id, ':')) + LENGTH(w.action_id) + 2),
              1,
              STRPOS(SUBSTR(CONCAT('|', w.to_action_tools_kv, '|'), STRPOS(CONCAT('|', w.to_action_tools_kv, '|'), CONCAT('|', w.action_id, ':')) + LENGTH(w.action_id) + 2), '|') - 1
            )
        END
      ) AS resolved_tool_name,
      ROW_NUMBER() OVER (
        PARTITION BY w.source_class, w.event_id
        ORDER BY r.effective_from DESC, COALESCE(r.business_unit, '') ASC, COALESCE(r.service_name, '') ASC, COALESCE(r.environment, '') ASC
      ) AS bu_rn
    FROM with_owner AS w
    LEFT JOIN `${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry` AS r
      ON r.app_id = COALESCE(
        w.to_app_id,
        w.a_app_id,
        w.o_app_id,
        w.claimed_owner,
        w.sor_outcome_owner,
        NULLIF(JSON_VALUE(w.payload_json, '$.apphub_application_id'), ''),
        NULLIF(JSON_VALUE(w.payload_json, '$.app_id'), ''),
        NULLIF(JSON_VALUE(w.payload_json, '$.caller_app_id'), '')
      )
      AND r.effective_from <= w.event_time
      AND (r.effective_to IS NULL OR w.event_time < r.effective_to)
    WHERE w.om_rn = 1
  ),
  checked AS (
    SELECT
      b.*,
      CASE
        WHEN b.event_type IN ('outcome.approved', 'action.committed') AND b.action_args IS NOT NULL THEN
          IF(
            JSON_VALUE(b.action_args, '$.tool_name') IS NOT NULL AND JSON_QUERY(b.action_args, '$.args') IS NOT NULL,
            `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.jcs_sha256`(b.action_args),
            IF(
              b.resolved_tool_name IS NOT NULL,
              `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.jcs_tool_args_sha256`(b.resolved_tool_name, b.action_args),
              `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.jcs_sha256`(b.action_args)
            )
          )
      END AS args_sha256,
      -- A string a writer sent reaches open data only as a short code: ASCII letters, digits and `_.:-`, at most
      -- 64 characters. The open twin blanks anything else; both twins count it and the restricted twin keeps it.
      REGEXP_CONTAINS(b.linked_outcome_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(b.linked_outcome_id) > 64 AS bad_linked_outcome_id,
      REGEXP_CONTAINS(b.outcome_status, r'[^A-Za-z0-9_.:-]') OR LENGTH(b.outcome_status) > 64 AS bad_outcome_status,
      REGEXP_CONTAINS(b.state_transition_to, r'[^A-Za-z0-9_.:-]') OR LENGTH(b.state_transition_to) > 64 AS bad_state_transition_to,
      REGEXP_CONTAINS(b.nudge_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(b.nudge_id) > 64 AS bad_nudge_id,
      REGEXP_CONTAINS(b.control_id, r'[^A-Za-z0-9_.:-]') OR LENGTH(b.control_id) > 64 AS bad_control_id,
      REGEXP_CONTAINS(b.control_layer, r'[^A-Za-z0-9_.:-]') OR LENGTH(b.control_layer) > 64 AS bad_control_layer,
      REGEXP_CONTAINS(b.control_action, r'[^A-Za-z0-9_.:-]') OR LENGTH(b.control_action) > 64 AS bad_control_action,
      REGEXP_CONTAINS(b.feedback_reason, r'[^A-Za-z0-9_.:-]') OR LENGTH(b.feedback_reason) > 64 AS bad_feedback_reason
    FROM with_bu AS b
    WHERE b.bu_rn = 1
  )
  SELECT
    event_id, event_time, event_type, source_system, source_class, is_authoritative,
    trace_id, span_id, response_id, outcome_id, linked_outcome_id, outcome_status, state_transition_to,
    conversation_id, verified_app_id AS trace_owner_app_id, action_id, nudge_id,
    control_id, control_layer, control_action, action_args,
    IF(event_type = 'outcome.approved', args_sha256, NULL) AS approved_args_sha256,
    IF(event_type = 'action.committed', args_sha256, NULL) AS committed_args_sha256,
    approved_expires_at, feedback_reason, duplicate_count, conflict_count,
    IF(bad_linked_outcome_id, 1, 0) + IF(bad_outcome_status, 1, 0) + IF(bad_state_transition_to, 1, 0)
      + IF(bad_control_id, 1, 0) + IF(bad_control_layer, 1, 0) + IF(bad_control_action, 1, 0)
      + IF(bad_feedback_reason, 1, 0) + IF(bad_nudge_id, 1, 0) AS blanked_text_count,
    bad_linked_outcome_id, bad_outcome_status, bad_state_transition_to, bad_control_id, bad_control_layer,
    bad_control_action, bad_feedback_reason, bad_nudge_id,
    resolved_user_id AS user_id,
    resolved_tenant_id AS tenant_id,
    actor_id, payload_json, business_unit,
    CASE WHEN restricted_label_set IS NULL OR TO_JSON_STRING(restricted_label_set) = '{}' THEN CAST(NULL AS JSON) ELSE restricted_label_set END AS restricted_labels,
    CASE WHEN extra_open_labels IS NULL OR TO_JSON_STRING(extra_open_labels) = '{}' THEN CAST(NULL AS JSON) ELSE extra_open_labels END AS open_labels
  FROM checked
);

CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.events`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    e.event_id, e.event_time, e.event_type, e.source_system, e.source_class, e.is_authoritative,
    e.trace_id, e.span_id, e.response_id, e.outcome_id, e.linked_outcome_id, e.outcome_status, e.state_transition_to,
    e.conversation_id, e.trace_owner_app_id, e.action_id, e.nudge_id, e.control_id, e.control_layer, e.control_action,
    e.action_args, e.approved_args_sha256, e.committed_args_sha256, e.approved_expires_at, e.feedback_reason,
    e.duplicate_count, e.conflict_count, e.blanked_text_count, e.user_id, e.tenant_id, e.actor_id, e.payload_json,
    e.restricted_labels AS labels
  FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.events_base`(from_time, to_time) AS e
  WHERE EXISTS (
    SELECT 1
    FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.unit_entitlements` AS ue
    WHERE LOWER(ue.principal_email) = LOWER(SESSION_USER())
      AND ue.business_unit = COALESCE(e.business_unit, '__unowned__')
      AND (ue.tenant_id = '*' OR ue.tenant_id = e.tenant_id)
  )
);

CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    event_id, event_time, event_type, source_system, source_class, is_authoritative,
    trace_id, span_id, response_id, outcome_id,
    IF(bad_linked_outcome_id, NULL, linked_outcome_id) AS linked_outcome_id,
    IF(bad_outcome_status, NULL, outcome_status) AS outcome_status,
    IF(bad_state_transition_to, NULL, state_transition_to) AS state_transition_to,
    conversation_id, trace_owner_app_id, action_id,
    IF(bad_nudge_id, NULL, nudge_id) AS nudge_id,
    IF(bad_control_id, NULL, control_id) AS control_id,
    IF(bad_control_layer, NULL, control_layer) AS control_layer,
    IF(bad_control_action, NULL, control_action) AS control_action,
    approved_expires_at,
    IF(bad_feedback_reason, NULL, feedback_reason) AS feedback_reason,
    duplicate_count, conflict_count, blanked_text_count,
    open_labels AS labels
  FROM `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.events_base`(from_time, to_time)
);
