-- Restricted staging, where the rows are kept and what the procedure reads (`ADR-044`, `ADR-048`, `ADR-054`, `ADR-055`, `ADR-056`).
-- Hidden trace/outcome-grain tables in `${GOLD_INTERNAL_DATASET}` keep `(business_unit, tenant_id)` for regional 2-hop Authorized Views.
-- The table functions read Silver once per call and `refresh_gold_restricted_staging` snapshots each into a temporary table.
-- The staged rows themselves are joined from those snapshots inside the procedure: a view or table function cannot read a
-- temporary table, and reading the rule gate or the outcome functions once per join would multiply their scans.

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
  repeated_tool_call_count INT64,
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
  context_layer_sha256 STRING,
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

-- A trace's unit as open Silver sees it and whether it is a settled turn at `to_time`; the completeness guards compare
-- this with the restricted reading of the same window.
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_open_trace_units`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    trace_id,
    COALESCE(business_unit, '__unowned__') AS bu_key,
    (is_turn IS TRUE AND last_span_arrival_time <= TIMESTAMP_SUB(to_time, INTERVAL ${SETTLE_MINUTES} MINUTE)) AS is_settled_turn
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(from_time, to_time)
);

CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_restricted_trace_units`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    trace_id,
    business_unit AS raw_business_unit,
    tenant_id,
    (is_turn IS TRUE AND last_span_arrival_time <= TIMESTAMP_SUB(to_time, INTERVAL ${SETTLE_MINUTES} MINUTE)) AS is_settled_turn
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces`(from_time, to_time)
);

-- The only place staging reads restricted payloads: they leave as booleans and the previous turn's id, never as text.
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_trace_payload_flags`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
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
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.trace_payloads`(from_time, to_time)
);

-- Outcomes touched in [from_time, to_time), with merges resolved through the links of [links_from_time, links_to_time).
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_touched_outcomes`(
  from_time TIMESTAMP,
  to_time TIMESTAMP,
  links_from_time TIMESTAMP,
  links_to_time TIMESTAMP
) AS (
  WITH win_links AS (
    SELECT primary_outcome_id, linked_outcome_id
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(links_from_time, links_to_time)
  ),
  ids AS (
    SELECT DISTINCT outcome_id FROM (
      SELECT COALESCE(wl.linked_outcome_id, w.outcome_id) AS outcome_id
      FROM `agent_eval.gold_trace_waterfall`(from_time, to_time) AS w
      LEFT JOIN win_links AS wl ON w.outcome_id = wl.primary_outcome_id
      WHERE w.outcome_id IS NOT NULL
      UNION ALL
      SELECT COALESCE(wl.linked_outcome_id, e.outcome_id) AS outcome_id
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(from_time, to_time) AS e
      LEFT JOIN win_links AS wl ON e.outcome_id = wl.primary_outcome_id
      WHERE e.outcome_id IS NOT NULL
      UNION ALL
      SELECT linked_outcome_id AS outcome_id
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(from_time, to_time)
      UNION ALL
      SELECT primary_outcome_id AS outcome_id
      FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(from_time, to_time)
    )
  )
  SELECT
    outcome_id,
    IF(REGEXP_CONTAINS(outcome_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(outcome_id) > 64, TO_HEX(SHA256(outcome_id)), outcome_id) AS handoff_outcome_id
  FROM ids
);

-- Historical staged traces paused past `READ_MARGIN_MINUTES` whose full trace must be re-evaluated on resume.
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_resumed_candidates`(
  from_time TIMESTAMP,
  scan_from_time TIMESTAMP
) AS (
  SELECT trace_id, MIN(trace_start_time) AS trace_start_time
  FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval`
  WHERE trace_start_time < TIMESTAMP_SUB(scan_from_time, INTERVAL ${READ_MARGIN_MINUTES} MINUTE)
    AND trace_start_time >= TIMESTAMP_SUB(from_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  GROUP BY trace_id
);

-- Historical staged traces carrying a payload within `GOLD_LOOKBACK_HOURS` for prior-turn matching (`SQL-019`).
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_prior_turn_payloads`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    trace_id,
    apphub_application_id,
    COALESCE(business_unit, '') AS bu_key,
    COALESCE(tenant_id, '') AS tenant_key,
    conversation_id,
    trace_start_time
  FROM `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staged_trace_eval`
  WHERE has_trace_payload IS TRUE
    AND trace_start_time >= TIMESTAMP_SUB(from_time, INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
    AND trace_start_time < to_time
);

-- Restricted event-level tenant attributions mapped through active `outcome_links`.
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_outcome_event_tenants`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  WITH lb_links AS (
    SELECT primary_outcome_id, linked_outcome_id
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(from_time, to_time)
  )
  SELECT
    COALESCE(ll.linked_outcome_id, e.outcome_id) AS outcome_id,
    CAST(NULL AS STRING) AS bu,
    e.tenant_id
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.events`(from_time, to_time) AS e
  LEFT JOIN lb_links AS ll ON e.outcome_id = ll.primary_outcome_id
  WHERE e.outcome_id IS NOT NULL
);

-- Open Silver outcome business units for completeness scope checks.
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_open_outcome_bus`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT outcome_id, business_unit
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(from_time, to_time)
);

-- Latest open-staging sanitization count recorded for `[p_from_time, p_to_time)` (`SQL-019`).
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_open_sanitization_count`(
  p_from_time TIMESTAMP,
  p_to_time TIMESTAMP
) AS (
  SELECT COALESCE(
    (
      SELECT sanitized_value_count
      FROM `agent_eval.gold_open_staging_sanitization`
      WHERE window_from_time = p_from_time AND window_to_time = p_to_time
      ORDER BY staged_at DESC
      LIMIT 1
    ),
    0
  ) AS open_sanitized_cnt
);

-- Joins rule-gate trace evaluation with restricted `(business_unit, tenant_id)` and computes hand-off digests once (`SQL-019`).
CREATE OR REPLACE TABLE FUNCTION `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_trace_eval_with_units`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  SELECT
    te.trace_id, te.apphub_application_id, tt.raw_business_unit AS business_unit, tt.tenant_id,
    te.effective_risk_tier, te.risk_tier, te.outcome_id, te.outcome_owner, te.conversation_id,
    te.previous_interaction_id AS te_previous_interaction_id,
    te.trace_start_time, te.trace_end_time, te.trace_latency_ms, te.span_count, te.model_call_count,
    te.tool_call_count, te.repeated_tool_call_count, te.tool_error_count, te.http_429_count, te.content_missing_call_count,
    te.platform_guardrail_blocks, te.rule0_pass, te.is_loop_or_error_tail, te.is_healthy_slow_tail,
    te.primary_traffic_type, te.weighted_burndown_tokens, te.production_inference_usd,
    te.conflict_escalation_usd, te.agent_gym_eval_usd, te.span_autorater_judge_usd, te.optimize_usd,
    te.unclassified_usd, te.unpriced_spans, te.trace_span_cost_usd, te.sampling_mode,
    te.sampling_probability, te.scaled_trace_weight, te.cache_hit_ratio, te.context_layer_sha256,
    IF(REGEXP_CONTAINS(te.trace_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(te.trace_id) > 64, TO_HEX(SHA256(te.trace_id)), te.trace_id) AS handoff_trace_id,
    IF(REGEXP_CONTAINS(te.apphub_application_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(te.apphub_application_id) > 64, TO_HEX(SHA256(te.apphub_application_id)), te.apphub_application_id) AS handoff_apphub_application_id,
    IF(REGEXP_CONTAINS(te.outcome_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(te.outcome_id) > 64, TO_HEX(SHA256(te.outcome_id)), te.outcome_id) AS handoff_outcome_id,
    IF(REGEXP_CONTAINS(te.outcome_owner, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(te.outcome_owner) > 64, TO_HEX(SHA256(te.outcome_owner)), te.outcome_owner) AS handoff_outcome_owner,
    IF(REGEXP_CONTAINS(te.conversation_id, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(te.conversation_id) > 64, TO_HEX(SHA256(te.conversation_id)), te.conversation_id) AS handoff_conversation_id,
    IF(REGEXP_CONTAINS(te.primary_traffic_type, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(te.primary_traffic_type) > 64, NULL, te.primary_traffic_type) AS handoff_primary_traffic_type,
    IF(REGEXP_CONTAINS(te.context_layer_sha256, r'[^A-Za-z0-9_.:-]|\b\d{3}-\d{2}-\d{4}\b|\b[A-Z]{2}\d{2}[A-Z0-9]{11,30}\b') OR LENGTH(te.context_layer_sha256) > 64, TO_HEX(SHA256(te.context_layer_sha256)), te.context_layer_sha256) AS handoff_context_layer_sha256
  FROM `agent_eval.gold_trace_sql_evaluation`(from_time, to_time) AS te
  INNER JOIN `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.gold_staging_restricted_trace_units`(from_time, to_time) AS tt
    ON te.trace_id = tt.trace_id
);

CREATE OR REPLACE VIEW `agent_eval.v_staged_trace_eval` AS
SELECT
  '${SOURCE_REGION}' AS source_region,
  t.trace_id, t.apphub_application_id, t.business_unit, t.tenant_id, t.effective_risk_tier, t.risk_tier,
  t.outcome_id, t.outcome_owner, t.conversation_id, t.previous_interaction_id, t.trace_start_time, t.trace_end_time,
  t.trace_latency_ms, t.span_count, t.model_call_count, t.tool_call_count, t.repeated_tool_call_count,
  t.tool_error_count, t.http_429_count,
  t.content_missing_call_count, t.platform_guardrail_blocks, t.rule0_pass, t.is_loop_or_error_tail, t.is_healthy_slow_tail,
  t.primary_traffic_type, t.weighted_burndown_tokens, t.production_inference_usd, t.conflict_escalation_usd,
  t.agent_gym_eval_usd, t.span_autorater_judge_usd, t.optimize_usd, t.unclassified_usd, t.unpriced_spans,
  t.trace_span_cost_usd, t.sampling_mode, t.sampling_probability, t.scaled_trace_weight, t.cache_hit_ratio,
  t.context_layer_sha256,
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
