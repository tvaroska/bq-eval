-- Silver Landed Events (`silver_internal.events_landed`): one row per arrival. `events_base` adds closing spans
-- and keeps one row per event. Unions the 3 isolated `workflow_events` copies, deduplicated span-event
-- `guardrail.intervention` (multi-event offset safe), and `_AllLogs` `gen_ai.evaluation.result`.

CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.events_landed`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  WITH workflow_rows AS (
    -- The landing table, never a value a writer sends, sets the writer class and authority.
    SELECT 'system_of_record' AS source_class, TRUE AS is_authoritative,
      event_id, event_time, event_type, source_system, trace_id, span_id, response_id, outcome_id,
      conversation_id, action_id, nudge_id, control_id, control_layer, control_action, action_args,
      approved_expires_at, user_id, tenant_id, actor_id, payload_json
    FROM `${PROJECT_ID}.${WORKFLOW_EVENTS_SOR_DATASET}.workflow_events_sor`
    WHERE event_time >= from_time AND event_time < to_time
    UNION ALL
    SELECT 'platform' AS source_class, FALSE AS is_authoritative,
      event_id, event_time, event_type, source_system, trace_id, span_id, response_id, outcome_id,
      conversation_id, action_id, nudge_id, control_id, control_layer, control_action, action_args,
      approved_expires_at, user_id, tenant_id, actor_id, payload_json
    FROM `${PROJECT_ID}.${WORKFLOW_EVENTS_PLATFORM_DATASET}.workflow_events_platform`
    WHERE event_time >= from_time AND event_time < to_time
    UNION ALL
    SELECT 'application' AS source_class, FALSE AS is_authoritative,
      event_id, event_time, event_type, source_system, trace_id, span_id, response_id, outcome_id,
      conversation_id, action_id, nudge_id, control_id, control_layer, control_action, action_args,
      approved_expires_at, user_id, tenant_id, actor_id, payload_json
    FROM `${PROJECT_ID}.${WORKFLOW_EVENTS_APP_DATASET}.workflow_events_app`
    WHERE event_time >= from_time AND event_time < to_time
  )
  SELECT
    e.event_id, e.event_time, e.event_type, e.source_system,
    e.source_class, e.is_authoritative,
    e.trace_id, e.span_id, e.response_id, e.outcome_id,
    JSON_VALUE(e.payload_json, '$.linked_outcome_id') AS linked_outcome_id,
    JSON_VALUE(e.payload_json, '$.outcome_status') AS outcome_status,
    JSON_VALUE(e.payload_json, '$.state_transition_to') AS state_transition_to,
    e.conversation_id,
    JSON_VALUE(e.payload_json, '$.outcome_owner') AS claimed_owner,
    e.action_id, e.nudge_id, e.control_id, e.control_layer, e.control_action,
    e.action_args, e.approved_expires_at,
    JSON_VALUE(e.payload_json, '$.feedback_reason') AS feedback_reason,
    e.user_id, e.tenant_id, e.actor_id, e.payload_json,
    CAST(NULL AS JSON) AS extra_restricted_labels,
    JSON_STRIP_NULLS(JSON_OBJECT(
      'mcp_method_name', COALESCE(JSON_VALUE(e.payload_json, '$.mcp_method_name'), JSON_VALUE(e.payload_json, '$."mcp.method.name"')),
      'a2a_task_id', COALESCE(JSON_VALUE(e.payload_json, '$.a2a_task_id'), JSON_VALUE(e.payload_json, '$."a2a.task.id"')),
      'a2a_task_state', COALESCE(JSON_VALUE(e.payload_json, '$.a2a_task_state'), JSON_VALUE(e.payload_json, '$."a2a.task.state"'))
    )) AS extra_open_labels
  FROM workflow_rows AS e

  UNION ALL

  -- Deduplicated span-event `guardrail.intervention` with multi-event offset keying.
  SELECT
    CASE
      WHEN g.gi_rn = 1 THEN CONCAT('span:', g.trace_id, ':', g.span_id)
      ELSE CONCAT('span:', g.trace_id, ':', g.span_id, ':', CAST(g.gi_rn AS STRING))
    END AS event_id,
    SAFE_CAST(g.ev_time AS TIMESTAMP) AS event_time,
    'guardrail.intervention' AS event_type,
    g.source_system, g.source_class, FALSE AS is_authoritative,
    g.trace_id, g.span_id, g.response_id, g.outcome_id,
    CAST(NULL AS STRING) AS linked_outcome_id,
    CAST(NULL AS STRING) AS outcome_status,
    CAST(NULL AS STRING) AS state_transition_to,
    g.conversation_id, g.outcome_owner AS claimed_owner,
    g.action_id, g.nudge_id,
    JSON_VALUE(g.ev_attributes, '$.control_id') AS control_id,
    JSON_VALUE(g.ev_attributes, '$.control_layer') AS control_layer,
    JSON_VALUE(g.ev_attributes, '$.control_action') AS control_action,
    CAST(NULL AS STRING) AS action_args,
    CAST(NULL AS TIMESTAMP) AS approved_expires_at,
    CAST(NULL AS STRING) AS feedback_reason,
    g.user_id, g.tenant_id,
    CAST(NULL AS STRING) AS actor_id,
    CASE WHEN g.ev_attributes IS NOT NULL THEN SAFE.PARSE_JSON(TO_JSON_STRING(g.ev_attributes)) ELSE CAST(NULL AS JSON) END AS payload_json,
    CAST(NULL AS JSON) AS extra_restricted_labels,
    JSON_STRIP_NULLS(JSON_OBJECT(
      'mcp_method_name', g.mcp_method_name,
      'a2a_task_id', g.a2a_task_id,
      'a2a_task_state', g.a2a_task_state
    )) AS extra_open_labels
  FROM (
    SELECT
      d.*,
      ROW_NUMBER() OVER (PARTITION BY d.source_class, d.trace_id, d.span_id ORDER BY d.ev_idx ASC) AS gi_rn
    FROM (
      SELECT
        'application' AS source_class, s.trace_id, s.span_id,
        JSON_VALUE(s.resource.attributes, '$."service.name"') AS source_system,
        JSON_VALUE(s.attributes, '$."gen_ai.response.id"') AS response_id,
        JSON_VALUE(s.attributes, '$."outcome.id"') AS outcome_id,
        JSON_VALUE(s.attributes, '$."outcome.owner"') AS outcome_owner,
        JSON_VALUE(s.attributes, '$."gen_ai.conversation.id"') AS conversation_id,
        JSON_VALUE(s.attributes, '$."bq_eval.action_id"') AS action_id,
        JSON_VALUE(s.attributes, '$."bq_eval.nudge_id"') AS nudge_id,
        JSON_VALUE(s.attributes, '$."user.id"') AS user_id,
        JSON_VALUE(s.attributes, '$."bq_eval.tenant_id"') AS tenant_id,
        JSON_VALUE(s.attributes, '$."mcp.method.name"') AS mcp_method_name,
        JSON_VALUE(s.attributes, '$."a2a.task.id"') AS a2a_task_id,
        JSON_VALUE(s.attributes, '$."a2a.task.state"') AS a2a_task_state,
        ev.time AS ev_time,
        ev.attributes AS ev_attributes,
        ev_idx
      FROM (
        SELECT
          trace_id, span_id, receive_time, end_time, attributes, resource, events,
          ROW_NUMBER() OVER (PARTITION BY trace_id, span_id ORDER BY receive_time DESC, end_time DESC, COALESCE(TO_JSON_STRING(attributes), '') DESC) AS span_rn
        FROM `${PROJECT_ID}.${TRACES_DATASET_ID}._AllSpans`
        WHERE start_time >= TIMESTAMP_SUB(from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
          AND start_time < TIMESTAMP_ADD(to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
      ) AS s
      CROSS JOIN UNNEST(s.events) AS ev WITH OFFSET AS ev_idx
      WHERE s.span_rn = 1 AND ev.name = 'guardrail.intervention'

      UNION ALL

      SELECT
        'platform' AS source_class, s.trace_id, s.span_id,
        JSON_VALUE(s.resource.attributes, '$."service.name"') AS source_system,
        JSON_VALUE(s.attributes, '$."gen_ai.response.id"') AS response_id,
        JSON_VALUE(s.attributes, '$."outcome.id"') AS outcome_id,
        JSON_VALUE(s.attributes, '$."outcome.owner"') AS outcome_owner,
        JSON_VALUE(s.attributes, '$."gen_ai.conversation.id"') AS conversation_id,
        JSON_VALUE(s.attributes, '$."bq_eval.action_id"') AS action_id,
        JSON_VALUE(s.attributes, '$."bq_eval.nudge_id"') AS nudge_id,
        JSON_VALUE(s.attributes, '$."user.id"') AS user_id,
        JSON_VALUE(s.attributes, '$."bq_eval.tenant_id"') AS tenant_id,
        JSON_VALUE(s.attributes, '$."mcp.method.name"') AS mcp_method_name,
        JSON_VALUE(s.attributes, '$."a2a.task.id"') AS a2a_task_id,
        JSON_VALUE(s.attributes, '$."a2a.task.state"') AS a2a_task_state,
        ev.time AS ev_time,
        ev.attributes AS ev_attributes,
        ev_idx
      FROM (
        SELECT
          trace_id, span_id, receive_time, end_time, attributes, resource, events,
          ROW_NUMBER() OVER (PARTITION BY trace_id, span_id ORDER BY receive_time DESC, end_time DESC, COALESCE(TO_JSON_STRING(attributes), '') DESC) AS span_rn
        FROM `${PROJECT_ID}.${PLATFORM_TRACES_DATASET_ID}.${PLATFORM_TRACES_TABLE_ID}`
        WHERE start_time >= TIMESTAMP_SUB(from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
          AND start_time < TIMESTAMP_ADD(to_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
      ) AS s
      CROSS JOIN UNNEST(s.events) AS ev WITH OFFSET AS ev_idx
      WHERE s.span_rn = 1 AND ev.name = 'guardrail.intervention'
    ) AS d
  ) AS g
  WHERE SAFE_CAST(g.ev_time AS TIMESTAMP) >= from_time
    AND SAFE_CAST(g.ev_time AS TIMESTAMP) < to_time

  UNION ALL

  -- OTel `gen_ai.evaluation.result` log rows (`_AllLogs`).
  SELECT
    l.insert_id AS event_id,
    l.timestamp AS event_time,
    CASE
      WHEN JSON_VALUE(l.labels, '$."gen_ai.evaluation.score.label"') = 'thumbs_up' THEN 'feedback.thumbs_up'
      WHEN JSON_VALUE(l.labels, '$."gen_ai.evaluation.score.label"') = 'thumbs_down' THEN 'feedback.thumbs_down'
      ELSE COALESCE(JSON_VALUE(l.labels, '$."gen_ai.evaluation.name"'), 'gen_ai.evaluation.result')
    END AS event_type,
    JSON_VALUE(l.otel, '$.resource.attributes."service.name"') AS source_system,
    'application' AS source_class,
    FALSE AS is_authoritative,
    NULLIF(REGEXP_REPLACE(COALESCE(l.trace, ''), r'^projects/[^/]+/traces/', ''), '') AS trace_id,
    NULLIF(l.span_id, '') AS span_id,
    JSON_VALUE(l.labels, '$."gen_ai.response.id"') AS response_id,
    JSON_VALUE(l.labels, '$."outcome.id"') AS outcome_id,
    CAST(NULL AS STRING) AS linked_outcome_id,
    CAST(NULL AS STRING) AS outcome_status,
    CAST(NULL AS STRING) AS state_transition_to,
    JSON_VALUE(l.labels, '$."gen_ai.conversation.id"') AS conversation_id,
    CAST(NULL AS STRING) AS claimed_owner,
    CAST(NULL AS STRING) AS action_id,
    JSON_VALUE(l.labels, '$."bq_eval.nudge_id"') AS nudge_id,
    CAST(NULL AS STRING) AS control_id,
    CAST(NULL AS STRING) AS control_layer,
    CAST(NULL AS STRING) AS control_action,
    CAST(NULL AS STRING) AS action_args,
    CAST(NULL AS TIMESTAMP) AS approved_expires_at,
    JSON_VALUE(l.labels, '$."bq_eval.feedback_reason"') AS feedback_reason,
    JSON_VALUE(l.labels, '$."user.id"') AS user_id,
    JSON_VALUE(l.labels, '$."bq_eval.tenant_id"') AS tenant_id,
    CAST(NULL AS STRING) AS actor_id,
    l.labels AS payload_json,
    JSON_STRIP_NULLS(JSON_OBJECT(
      'mcp_method_name', JSON_VALUE(l.labels, '$."mcp.method.name"'),
      'a2a_task_id', JSON_VALUE(l.labels, '$."a2a.task.id"'),
      'a2a_task_state', JSON_VALUE(l.labels, '$."a2a.task.state"'),
      'evaluation_name', JSON_VALUE(l.labels, '$."gen_ai.evaluation.name"'),
      'evaluation_score_value', SAFE_CAST(JSON_VALUE(l.labels, '$."gen_ai.evaluation.score.value"') AS FLOAT64),
      'evaluation_score_label', JSON_VALUE(l.labels, '$."gen_ai.evaluation.score.label"'),
      'evaluation_explanation', JSON_VALUE(l.labels, '$."gen_ai.evaluation.explanation"')
    )) AS extra_restricted_labels,
    JSON_STRIP_NULLS(JSON_OBJECT(
      'mcp_method_name', JSON_VALUE(l.labels, '$."mcp.method.name"'),
      'a2a_task_id', JSON_VALUE(l.labels, '$."a2a.task.id"'),
      'a2a_task_state', JSON_VALUE(l.labels, '$."a2a.task.state"'),
      'evaluation_name', JSON_VALUE(l.labels, '$."gen_ai.evaluation.name"'),
      'evaluation_score_value', SAFE_CAST(JSON_VALUE(l.labels, '$."gen_ai.evaluation.score.value"') AS FLOAT64),
      'evaluation_score_label', JSON_VALUE(l.labels, '$."gen_ai.evaluation.score.label"')
    )) AS extra_open_labels
  FROM `${PROJECT_ID}.${LOGS_DATASET_ID}._AllLogs` AS l
  WHERE l.log_id = 'gen_ai.evaluation.result'
    AND l.timestamp >= from_time AND l.timestamp < to_time
);
