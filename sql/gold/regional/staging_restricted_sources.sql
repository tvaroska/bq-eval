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
  )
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
