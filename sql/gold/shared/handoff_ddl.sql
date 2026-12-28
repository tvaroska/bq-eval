-- Dedicated Region-to-Hub Text-Free Gold Hand-Off Dataset & Tables (`ADR-054`, `ADR-055`, `ADR-056`).
-- Strict open-only boundary: zero references to `silver_restricted`, `silver_internal`,
-- `agent_eval_internal`, Bronze landing tables, restricted `tenant_id`, `reasoning_trace`, or `JSON` columns.

CREATE SCHEMA IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}`
OPTIONS (
  location = '${LOCATION}',
  description = 'Dedicated text-free, tenant-free, 100% scalar region-to-hub Gold hand-off dataset keyed by source_region and transfer window (ADR-055, ADR-056).'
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
CLUSTER BY source_region, business_unit, apphub_application_id, trace_id
OPTIONS (description = 'Text-free, tenant-free trace-grain region-to-hub Gold hand-off.');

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
OPTIONS (description = 'Text-free, tenant-free link-split outcome-slice region-to-hub Gold hand-off.');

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
OPTIONS (description = 'Text-free, tenant-free effective-outcome to trace bridge with pro-rata verdict shares.');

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
  evaluated_at TIMESTAMP NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(evaluated_at)
CLUSTER BY source_region, apphub_application_id, rubric_id, trace_id
OPTIONS (description = 'Text-free judge verdicts staged per region from v_eval_verdicts_text_free and transferred to the Gold Hub.');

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
  context_layer_sha256 STRING,
  validation_expiry_date DATE,
  labeled_at TIMESTAMP NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(labeled_at)
CLUSTER BY source_region, apphub_application_id, rubric_id
OPTIONS (description = 'Text-free dual-blind human SME calibration labels transferred per region to the Gold Hub.');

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
  created_at TIMESTAMP NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(created_at)
CLUSTER BY source_region, apphub_application_id, pricing_mode
OPTIONS (description = 'Reconciled BigQuery query scan/slot costs transferred per region to the Gold Hub.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_tombstones` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  entity_type STRING NOT NULL,
  entity_id STRING NOT NULL,
  reason STRING NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(staged_at)
CLUSTER BY source_region, entity_type, entity_id
OPTIONS (description = 'Deletion tombstones propagating merged/linked/removed regional outcomes or traces to the Hub.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  run_id STRING NOT NULL,
  run_status STRING NOT NULL,
  refusal_reason STRING,
  trace_eval_count INT64 NOT NULL,
  outcome_count INT64 NOT NULL,
  sanitized_value_count INT64,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(staged_at)
CLUSTER BY source_region, run_status
OPTIONS (description = 'Audit log of regional staging runs (SUCCEEDED and REFUSED) surfaced in Hub health views.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_open_waterfall` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  trace_id STRING NOT NULL,
  span_id STRING NOT NULL,
  parent_span_id STRING,
  span_name STRING,
  apphub_application_id STRING NOT NULL,
  business_unit STRING,
  cost_center STRING,
  service_name STRING,
  agent_name STRING,
  otel_span_kind STRING,
  span_kind STRING,
  model_name STRING,
  provider STRING,
  lifecycle_track STRING,
  tool_name STRING,
  tool_call_status STRING,
  status_code STRING,
  span_call_ok BOOL,
  guardrail_blocked BOOL,
  finops_traffic_type STRING,
  serving_traffic_type STRING,
  request_type_header STRING,
  http_status_code INT64,
  outcome_id STRING,
  outcome_owner STRING,
  source_mode STRING,
  skill_id STRING,
  skill_version STRING,
  skill_sha256 STRING,
  session_id STRING,
  turn_index INT64,
  start_time TIMESTAMP NOT NULL,
  end_time TIMESTAMP,
  receive_time TIMESTAMP,
  latency_ms FLOAT64,
  ttft_ms FLOAT64,
  ingestion_lag_ms INT64,
  input_tokens INT64,
  cached_input_tokens INT64,
  cache_write_5m_tokens INT64,
  cache_write_1h_tokens INT64,
  uncached_input_tokens INT64,
  output_tokens INT64,
  thinking_tokens INT64,
  min_cache_tokens INT64,
  meets_min_cache_floor BOOL,
  is_long_context_cliff BOOL,
  weighted_burndown_tokens FLOAT64,
  span_cost_usd FLOAT64,
  pt_weighted_burndown_tokens FLOAT64,
  paygo_weighted_burndown_tokens FLOAT64,
  paygo_span_cost_usd FLOAT64,
  sandbox_cpu_sec FLOAT64,
  sandbox_mem_gb_sec FLOAT64,
  caller_retry_count INT64,
  gateway_failover_attempts INT64,
  pool_id STRING,
  runtime_pool_id STRING,
  tier_source STRING,
  thought_signature_present BOOL,
  tool_definitions_sha256 STRING,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(start_time)
CLUSTER BY source_region, apphub_application_id, outcome_id, trace_id
OPTIONS (description = 'Text-free scalar open waterfall staged regionally and transferred for standalone Hub FinOps views.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_open_kpi` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  usage_hour TIMESTAMP NOT NULL,
  timestamp STRING NOT NULL,
  apphub_application_id STRING NOT NULL,
  tenant STRING NOT NULL,
  model_name STRING NOT NULL,
  model STRING NOT NULL,
  finops_traffic_type STRING,
  serving_traffic_type STRING,
  distinct_traces INT64,
  span_count INT64,
  ok_span_count INT64,
  error_span_count INT64,
  http_429_count INT64,
  spillover_span_count INT64,
  input_tokens INT64,
  cached_input_tokens INT64,
  cached_tokens INT64,
  cache_write_5m_tokens INT64,
  cache_write_1h_tokens INT64,
  uncached_input_tokens INT64,
  output_tokens INT64,
  thinking_tokens INT64,
  thoughts_tokens INT64,
  long_context_cliff_spans INT64,
  weighted_burndown_tokens FLOAT64,
  precomputed_weighted_burndown_tokens FLOAT64,
  total_cost_usd FLOAT64,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(usage_hour)
CLUSTER BY source_region, apphub_application_id, model_name
OPTIONS (description = 'Text-free scalar hourly burndown KPI staged regionally for standalone Hub capacity exports.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_request_reconciliation` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  usage_hour TIMESTAMP NOT NULL,
  apphub_application_id STRING NOT NULL,
  model_name STRING NOT NULL,
  otel_span_count INT64 NOT NULL,
  server_request_count INT64 NOT NULL,
  caller_retry_count INT64 NOT NULL,
  gateway_failover_attempts INT64 NOT NULL,
  inferred_ambiguous_count INT64 NOT NULL,
  otel_429_count INT64 NOT NULL,
  server_429_count INT64 NOT NULL,
  server_rate_limit_429_count INT64,
  server_capacity_contention_429_count INT64,
  tier_downgrade_count INT64,
  tier_backup_escalation_count INT64,
  otel_total_tokens INT64 NOT NULL,
  server_total_tokens INT64 NOT NULL,
  token_drift_pct FLOAT64 NOT NULL,
  pt_eligible_involuntary_spillover_count INT64 NOT NULL,
  intentional_shared_bypass_count INT64 NOT NULL,
  reconciliation_status STRING NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(usage_hour)
CLUSTER BY source_region, apphub_application_id, model_name
OPTIONS (description = 'Hourly OTel-vs-gateway request reconciliation staged regionally for standalone Hub views.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_nudge_events` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  event_id STRING NOT NULL,
  trace_owner_app_id STRING,
  nudge_id STRING NOT NULL,
  event_type STRING NOT NULL,
  feedback_reason STRING,
  event_time TIMESTAMP NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(event_time)
CLUSTER BY source_region, trace_owner_app_id, nudge_id
OPTIONS (description = 'Text-free nudge feedback events staged regionally for standalone Hub nudge summaries.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_burst_metrics_1m` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  minute_utc TIMESTAMP NOT NULL,
  runtime_pool_id STRING NOT NULL,
  trace_owner_app_id STRING,
  risk_tier STRING,
  window_sec INT64 NOT NULL,
  weighted_burndown_units FLOAT64 NOT NULL,
  committed_capacity_units FLOAT64 NOT NULL,
  peak_burst_ratio FLOAT64 NOT NULL,
  pt_requests INT64 NOT NULL,
  priority_spillover_requests INT64 NOT NULL,
  standard_spillover_requests INT64 NOT NULL,
  involuntary_spillover_requests INT64 NOT NULL,
  http_429_count INT64 NOT NULL,
  rate_limit_429_count INT64,
  capacity_contention_429_count INT64,
  gateway_failover_count INT64 NOT NULL,
  caller_retry_count INT64 NOT NULL,
  staged_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(minute_utc)
CLUSTER BY source_region, runtime_pool_id, trace_owner_app_id
OPTIONS (description = '1-minute gateway burst metrics transferred regionally for standalone Hub SLO/429 breach views.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_app_registry` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  app_id STRING NOT NULL,
  apphub_application_id STRING,
  service_name STRING,
  environment STRING,
  owner STRING,
  business_unit STRING,
  risk_tier STRING,
  payload_profile STRING,
  sampling_mode STRING,
  runtime_lane STRING,
  mrm_model_id STRING,
  validation_expiry_date DATE,
  effective_from TIMESTAMP NOT NULL,
  effective_to TIMESTAMP,
  staged_at TIMESTAMP NOT NULL
)
CLUSTER BY source_region, app_id
OPTIONS (description = 'Scalar SCD-2 app registry snapshot transferred per region for standalone Hub governance.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_capacity_pools` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  order_id STRING NOT NULL,
  pool_id STRING NOT NULL,
  runtime_pool_id STRING NOT NULL,
  cloud_provider STRING NOT NULL,
  scope_key STRING NOT NULL,
  model STRING NOT NULL,
  region STRING NOT NULL,
  committed_units FLOAT64 NOT NULL,
  unit_rate FLOAT64 NOT NULL,
  reserved_capacity_tpm FLOAT64,
  renewal_type STRING NOT NULL,
  expiry_date DATE,
  min_cache_tokens INT64,
  supports_priority_paygo BOOL NOT NULL,
  emits_traffic_type BOOL NOT NULL,
  effective_from TIMESTAMP NOT NULL,
  effective_to TIMESTAMP,
  staged_at TIMESTAMP NOT NULL
)
CLUSTER BY source_region, runtime_pool_id, model
OPTIONS (description = 'Scalar SCD-2 capacity pool snapshot transferred per region for standalone Hub chargeback.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_capacity_allocations` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  allocation_id STRING NOT NULL,
  pool_id STRING NOT NULL,
  order_id STRING,
  runtime_pool_id STRING NOT NULL,
  app_id STRING,
  business_unit STRING,
  cost_center STRING,
  funded_units FLOAT64 NOT NULL,
  effective_from TIMESTAMP NOT NULL,
  effective_to TIMESTAMP,
  staged_at TIMESTAMP NOT NULL
)
CLUSTER BY source_region, runtime_pool_id, app_id
OPTIONS (description = 'Scalar SCD-2 capacity allocation snapshot transferred per region for standalone Hub chargeback.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_allowed_models` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  provider STRING NOT NULL,
  model STRING NOT NULL,
  region STRING NOT NULL,
  environment STRING NOT NULL,
  business_unit STRING NOT NULL,
  risk_tier STRING NOT NULL,
  app_id STRING NOT NULL,
  is_allowed BOOL NOT NULL,
  invokable_status STRING NOT NULL,
  zdr_allowed BOOL NOT NULL,
  lifecycle_tier STRING NOT NULL,
  eol_date DATE,
  deprecation_notice_days INT64,
  migration_target_model STRING,
  min_cache_tokens INT64,
  effective_from TIMESTAMP NOT NULL,
  effective_to TIMESTAMP,
  staged_at TIMESTAMP NOT NULL
)
CLUSTER BY source_region, provider, model
OPTIONS (description = 'Scalar SCD-2 allowed model policy snapshot transferred per region for standalone Hub lifecycle views.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_workload_thresholds` (
  source_region STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  apphub_application_id STRING NOT NULL,
  display_name STRING,
  cost_center STRING,
  sla_latency_ms FLOAT64 NOT NULL,
  max_tool_calls INT64,
  max_repeated_tool_calls INT64,
  monthly_budget_usd FLOAT64,
  is_external_counterparty BOOL,
  storage_usd_per_outcome FLOAT64,
  autonomy_tier STRING,
  lifecycle_track_policy STRING,
  funded_gsus FLOAT64,
  spillover_tier STRING,
  pt_commitment_months INT64,
  updated_at TIMESTAMP NOT NULL,
  effective_from TIMESTAMP,
  effective_to TIMESTAMP,
  staged_at TIMESTAMP NOT NULL
)
CLUSTER BY source_region, apphub_application_id
OPTIONS (description = 'Email-free workload threshold snapshot transferred per region for standalone Hub FinOps views.');

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_batches` (
  source_region STRING NOT NULL,
  batch_id STRING NOT NULL,
  window_from_time TIMESTAMP NOT NULL,
  window_to_time TIMESTAMP NOT NULL,
  watermark_from_time TIMESTAMP NOT NULL,
  watermark_to_time TIMESTAMP NOT NULL,
  transport_mode STRING NOT NULL,
  trace_eval_count INT64 NOT NULL,
  outcome_count INT64 NOT NULL,
  outcome_trace_count INT64 NOT NULL,
  eval_verdict_count INT64 NOT NULL,
  sme_label_count INT64 NOT NULL,
  bq_query_job_count INT64 NOT NULL,
  tombstone_count INT64 NOT NULL,
  staging_run_count INT64 NOT NULL,
  open_waterfall_count INT64 NOT NULL,
  open_kpi_count INT64 NOT NULL,
  manifest_sha256 STRING NOT NULL,
  transferred_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(transferred_at)
CLUSTER BY source_region, batch_id
OPTIONS (description = 'Idempotent per-region transfer watermark and row-count audit log for the Hub Transfer Port (ADR-055, ADR-056).');
