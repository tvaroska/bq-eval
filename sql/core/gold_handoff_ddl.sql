-- Dedicated Region-to-Hub Text-Free Gold Hand-Off Dataset & Tables (`ADR-054`, `ADR-055`).
-- Strict open-only boundary: zero references to `silver_restricted`, `silver_internal`,
-- `agent_eval_internal`, Bronze landing tables, restricted `tenant_id`, or `reasoning_trace`.

CREATE SCHEMA IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}`
OPTIONS (
  location = '${LOCATION}',
  description = 'Dedicated text-free, tenant-free region-to-hub Gold hand-off dataset keyed by source_region and transfer window (ADR-055).'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  trace_id STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  business_unit STRING,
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
CLUSTER BY source_region, business_unit, apphub_application_id, trace_id
OPTIONS (
  description = 'Text-free, tenant-free trace-grain region-to-hub Gold hand-off carrying source_region and window bounds.'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  outcome_id STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  business_unit STRING,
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
CLUSTER BY source_region, business_unit, apphub_application_id, outcome_id
OPTIONS (
  description = 'Text-free, tenant-free link-split outcome-slice region-to-hub Gold hand-off carrying source_region and window bounds.'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcome_traces` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  outcome_id STRING NOT NULL,
  trace_id STRING NOT NULL,
  business_unit STRING,
  verdict_cost_share FLOAT64 NOT NULL,
  activity_time TIMESTAMP NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(activity_time)
CLUSTER BY source_region, business_unit, outcome_id, trace_id
OPTIONS (
  description = 'Text-free, tenant-free effective-outcome to trace bridge carrying pro-rata verdict shares, source_region, and window bounds.'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_eval_verdicts` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  eval_id STRING NOT NULL,
  eval_run_id STRING,
  trace_id STRING NOT NULL,
  outcome_id STRING,
  apphub_application_id STRING NOT NULL,
  rubric_id STRING NOT NULL,
  rubric_version STRING,
  judge_model STRING NOT NULL,
  judge_model_snapshot_id STRING,
  judge_prompt_sha256 STRING,
  seed INT64,
  sampling_stratum STRING NOT NULL,
  rule0_pass BOOL NOT NULL,
  ordinal_score INT64,
  binary_pass BOOL,
  judge_status STRING,
  judge_input_tokens INT64 NOT NULL,
  judge_output_tokens INT64 NOT NULL,
  judge_thinking_tokens INT64 NOT NULL,
  case_id STRING,
  shadow_of_trace_id STRING,
  experiment_id STRING,
  variant_id STRING,
  eval_split STRING,
  policy_sha256 STRING,
  amended_clause_ids STRING,
  target_clause_id STRING,
  is_synthetic BOOL,
  evaluated_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(evaluated_at)
CLUSTER BY source_region, apphub_application_id, rubric_id, trace_id
OPTIONS (
  description = 'Text-free region-to-hub judge verdicts transferred from v_eval_verdicts_text_free (omits judge rationale column entirely).'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_sme_labels` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  label_id STRING NOT NULL,
  trace_id STRING NOT NULL,
  outcome_id STRING,
  apphub_application_id STRING NOT NULL,
  rubric_id STRING NOT NULL,
  rubric_version STRING,
  rater_id STRING NOT NULL,
  rater_a_id STRING,
  rater_b_id STRING,
  adjudicator_id STRING,
  sampling_stratum STRING,
  rule0_pass BOOL NOT NULL,
  rater_a_score INT64,
  rater_b_score INT64,
  human_ordinal_score INT64,
  human_pass BOOL,
  judge_ordinal_score INT64,
  judge_pass BOOL,
  judge_model_snapshot_id STRING,
  judge_prompt_sha256 STRING,
  calibration_snapshot_id STRING,
  validation_expiry_date DATE,
  labeled_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(labeled_at)
CLUSTER BY source_region, apphub_application_id, rubric_id
OPTIONS (
  description = 'Text-free dual-blind human SME calibration labels transferred from regional perimeters to the Gold Hub.'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_bq_query_jobs` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  job_id STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  outcome_id STRING,
  total_bytes_billed INT64 NOT NULL,
  total_slot_ms INT64 NOT NULL,
  pricing_mode STRING NOT NULL,
  query_cost_usd FLOAT64 NOT NULL,
  created_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(created_at)
CLUSTER BY source_region, apphub_application_id, pricing_mode
OPTIONS (
  description = 'Reconciled BigQuery query scan/slot costs transferred from regional perimeters to the Gold Hub.'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_batches` (
  source_region STRING NOT NULL,
  batch_id STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  transport_mode STRING NOT NULL,
  trace_eval_count INT64 NOT NULL,
  outcome_count INT64 NOT NULL,
  outcome_trace_count INT64 NOT NULL,
  eval_verdict_count INT64 NOT NULL,
  sme_label_count INT64 NOT NULL,
  bq_query_job_count INT64 NOT NULL,
  manifest_sha256 STRING NOT NULL,
  transferred_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(transferred_at)
CLUSTER BY source_region, batch_id
OPTIONS (
  description = 'Idempotent per-region transfer watermark and row-count audit log for the Hub Transfer Port (ADR-055).'
);
