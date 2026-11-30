-- Shared Bronze Event Adapter Mapping Template (`presets/events/git-ci-webhook/`).
-- Normalizes Git/CI webhook & System-of-Record approval/commit records into the fixed
-- 20-column `workflow_events_sor` table (`sql/silver/schema/workflow_events.json`, `ADR-041`).
-- Writers emit raw `action_args` JSON strings (`{"tool_name": ..., "args": ...}`), never pre-hashed digests.

INSERT INTO `${PROJECT_ID}.${SILVER_INTERNAL_DATASET}.workflow_events_sor` (
  event_id,
  event_time,
  event_type,
  source_system,
  trace_id,
  span_id,
  response_id,
  outcome_id,
  conversation_id,
  action_id,
  nudge_id,
  control_id,
  control_layer,
  control_action,
  action_args,
  approved_expires_at,
  user_id,
  tenant_id,
  actor_id,
  payload_json
)
SELECT
  CAST(src.webhook_delivery_id AS STRING) AS event_id,
  TIMESTAMP(src.emitted_at_utc) AS event_time,
  src.canonical_event_type AS event_type,
  src.emitter_system AS source_system,
  NULLIF(TRIM(src.w3c_trace_id), '') AS trace_id,
  NULLIF(TRIM(src.w3c_span_id), '') AS span_id,
  CAST(NULL AS STRING) AS response_id,
  src.outcome_id,
  CAST(NULL AS STRING) AS conversation_id,
  src.action_id,
  CAST(NULL AS STRING) AS nudge_id,
  CAST(NULL AS STRING) AS control_id,
  CAST(NULL AS STRING) AS control_layer,
  CAST(NULL AS STRING) AS control_action,
  IF(
    src.tool_name IS NOT NULL AND src.raw_args_json IS NOT NULL,
    TO_JSON_STRING(JSON_OBJECT('tool_name', src.tool_name, 'args', SAFE.PARSE_JSON(src.raw_args_json))),
    CAST(NULL AS STRING)
  ) AS action_args,
  TIMESTAMP(src.approved_expires_at_utc) AS approved_expires_at,
  src.requester_user_id AS user_id,
  src.tenant_id,
  src.approver_or_ci_actor_id AS actor_id,
  SAFE.PARSE_JSON(src.extra_payload_json) AS payload_json
FROM `${PROJECT_ID}.bronze_staging.raw_sor_and_ci_webhooks` AS src
WHERE src.canonical_event_type IN (
  'ci.verified',
  'test.failed',
  'sast.blocked',
  'code.accepted',
  'code.reverted',
  'outcome.approved',
  'action.committed',
  'outcome.closed'
);
