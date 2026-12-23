-- Regional-Only Gold Stored State Tables (`ADR-048`, `ADR-054`, `ADR-055`, `ADR-056`, `SQL-014`).
-- Deployed only in `regional-eval` and colocated `gold` modes; excluded from standalone `gold-hub`,
-- which consumes text-free equivalents exclusively through `${GOLD_HANDOFF_DATASET}`.
-- Sensitive judge rationale (`eval_results.reasoning_trace`) and owner contact email (`workload_owners`)
-- live in `${GOLD_INTERNAL_DATASET}` behind 2-hop Authorized Views (`SQL-014`).

CREATE SCHEMA IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}`
OPTIONS (
  description = 'Hidden trace/outcome-grain Gold staging, owner contact, and judge rationale tables accessed via Authorized Views in agent_eval.'
);

CREATE TABLE IF NOT EXISTS `agent_eval.workload_thresholds` (
  apphub_application_id STRING NOT NULL OPTIONS (description = 'Registered application ID joining to app_registry.'),
  display_name STRING OPTIONS (description = 'Optional human-readable workload title.'),
  cost_center STRING OPTIONS (description = 'FinOps chargeback cost center override when capacity_allocations is absent.'),
  sla_latency_ms FLOAT64 NOT NULL OPTIONS (description = 'Gold SLA turn latency threshold in milliseconds.'),
  max_tool_calls INT64 OPTIONS (description = 'Gold per-turn tool-loop cap (defaults to 8 when NULL).'),
  max_repeated_tool_calls INT64 OPTIONS (description = 'Gold per-turn identical (tool_name, args_sha256) repeat cap (defaults to 0 when NULL).'),
  monthly_budget_usd FLOAT64 OPTIONS (description = 'Monthly AI & evaluation budget cap in USD.'),
  is_external_counterparty BOOL OPTIONS (description = 'TRUE when the workload represents an external counterparty excluded from internal CPVO.'),
  storage_usd_per_outcome FLOAT64 OPTIONS (description = 'Optional per-outcome WORM/storage cost override in USD (defaults to 0.000020 when NULL).'),
  autonomy_tier STRING OPTIONS (description = 'Operational autonomy tier (ASSISTIVE, HUMAN_IN_LOOP, HUMAN_ON_LOOP, BOUNDED_AUTONOMOUS, FULLY_AUTONOMOUS).'),
  lifecycle_track_policy STRING OPTIONS (description = 'Allowed model lifecycle policy for PT commitments (long_term_ga_only, short_term_ga_allowed, preview_allowed).'),
  funded_gsus FLOAT64 OPTIONS (description = 'Fallback contracted GSU entitlement when capacity_allocations has no active row.'),
  spillover_tier STRING OPTIONS (description = 'Configured PayGo spillover tier (priority, standard, flex).'),
  pt_commitment_months INT64 OPTIONS (description = 'Provisioned Throughput commitment term in months.'),
  updated_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC last threshold update timestamp.'),
  effective_from TIMESTAMP OPTIONS (description = 'Optional SCD-2 inclusive UTC validity start timestamp (NULL applies retroactively).'),
  effective_to TIMESTAMP OPTIONS (description = 'Optional SCD-2 exclusive UTC validity end timestamp (NULL means currently active).')
)
CLUSTER BY apphub_application_id
OPTIONS (
  description = 'Gold-owned SLA, loop-cap, budget, and PT lifecycle governance thresholds keyed by application (owner email isolated in agent_eval_internal.workload_owners).'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.workload_owners` (
  apphub_application_id STRING NOT NULL OPTIONS (description = 'Registered application ID joining to app_registry and workload_thresholds.'),
  owner_email STRING OPTIONS (description = 'Technical owner contact email isolated from open agent_eval readers (SQL-014).'),
  updated_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC last owner contact update timestamp.')
)
CLUSTER BY apphub_application_id
OPTIONS (
  description = 'Restricted technical owner contact emails separated from open agent_eval.workload_thresholds (SQL-014).'
);

ALTER TABLE `agent_eval.workload_thresholds`
  ADD COLUMN IF NOT EXISTS max_repeated_tool_calls INT64 OPTIONS (description = 'Gold per-turn identical (tool_name, args_sha256) repeat cap (defaults to 0 when NULL).'),
  ADD COLUMN IF NOT EXISTS effective_from TIMESTAMP OPTIONS (description = 'Optional SCD-2 inclusive UTC validity start timestamp (NULL applies retroactively).'),
  ADD COLUMN IF NOT EXISTS effective_to TIMESTAMP OPTIONS (description = 'Optional SCD-2 exclusive UTC validity end timestamp (NULL means currently active).');

CREATE TABLE IF NOT EXISTS `agent_eval.sme_labels` (
  label_id STRING NOT NULL OPTIONS (description = 'Unique SME calibration label identifier.'),
  trace_id STRING NOT NULL OPTIONS (description = 'Audited trace identifier.'),
  outcome_id STRING OPTIONS (description = 'Business outcome identifier (outcome.id).'),
  apphub_application_id STRING NOT NULL OPTIONS (description = 'Application identifier.'),
  rubric_id STRING NOT NULL OPTIONS (description = 'Calibrated rubric identifier.'),
  rubric_version STRING OPTIONS (description = 'Pinned rubric version at calibration time.'),
  rater_id STRING NOT NULL OPTIONS (description = 'Primary or consensus human SME rater identifier.'),
  rater_a_id STRING OPTIONS (description = 'First blind independent human SME rater identifier.'),
  rater_b_id STRING OPTIONS (description = 'Second blind independent human SME rater identifier.'),
  adjudicator_id STRING OPTIONS (description = 'Optional tie-break human SME adjudicator identifier.'),
  sampling_stratum STRING OPTIONS (description = 'Population stratum for stratum-specific Se_h / Sp_h calibration.'),
  rule0_pass BOOL NOT NULL OPTIONS (description = 'Whether the trace passed deterministic Gold execution gates.'),
  rater_a_score INT64 OPTIONS (description = 'First blind SME 4-point ordinal rating (1..4).'),
  rater_b_score INT64 OPTIONS (description = 'Second blind SME 4-point ordinal rating (1..4).'),
  human_ordinal_score INT64 OPTIONS (description = 'Adjudicated or consensus SME 4-point ordinal rating (1..4).'),
  human_pass BOOL OPTIONS (description = 'SME binary pass ground truth.'),
  judge_ordinal_score INT64 OPTIONS (description = 'Autorater 4-point ordinal rating on the same trace.'),
  judge_pass BOOL OPTIONS (description = 'Autorater binary pass prediction on the same trace.'),
  judge_model_snapshot_id STRING OPTIONS (description = 'Pinned judge model snapshot ID when calibrated.'),
  judge_prompt_sha256 STRING OPTIONS (description = 'Pinned judge system-prompt SHA-256 when calibrated.'),
  calibration_snapshot_id STRING OPTIONS (description = 'Pinned agent/skill/corpus/model snapshot digest for STALE_CALIBRATION invalidation.'),
  context_layer_sha256 STRING OPTIONS (description = 'Pinned external knowledge/ontology SHA-256 or version for context drift checks.'),
  validation_expiry_date DATE OPTIONS (description = 'Optional MRM SR 11-7 calibration TTL expiry date.'),
  labeled_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC SME annotation timestamp.')
)
PARTITION BY DATE(labeled_at)
CLUSTER BY apphub_application_id, rubric_id
OPTIONS (
  description = 'Dual-blind human SME audit labels for stratum-specific TPR, TNR, Youden J, Gwet AC2, and cut-point agreement.'
);

ALTER TABLE `agent_eval.sme_labels`
  ADD COLUMN IF NOT EXISTS outcome_id STRING,
  ADD COLUMN IF NOT EXISTS rubric_version STRING,
  ADD COLUMN IF NOT EXISTS rater_a_id STRING,
  ADD COLUMN IF NOT EXISTS rater_b_id STRING,
  ADD COLUMN IF NOT EXISTS adjudicator_id STRING,
  ADD COLUMN IF NOT EXISTS sampling_stratum STRING,
  ADD COLUMN IF NOT EXISTS rater_a_score INT64,
  ADD COLUMN IF NOT EXISTS rater_b_score INT64,
  ADD COLUMN IF NOT EXISTS judge_model_snapshot_id STRING,
  ADD COLUMN IF NOT EXISTS judge_prompt_sha256 STRING,
  ADD COLUMN IF NOT EXISTS calibration_snapshot_id STRING,
  ADD COLUMN IF NOT EXISTS context_layer_sha256 STRING,
  ADD COLUMN IF NOT EXISTS validation_expiry_date DATE;

CREATE TABLE IF NOT EXISTS `agent_eval.bq_query_jobs` (
  job_id STRING NOT NULL OPTIONS (description = 'BigQuery job_id from INFORMATION_SCHEMA.JOBS_BY_PROJECT.'),
  apphub_application_id STRING NOT NULL OPTIONS (description = 'Attributed application identifier from job labels or tool_calls.'),
  outcome_id STRING OPTIONS (description = 'Optional business outcome identifier from job labels or tool_calls.'),
  total_bytes_billed INT64 NOT NULL OPTIONS (description = 'Bytes billed for on-demand query pricing ($6.25/TiB).'),
  total_slot_ms INT64 NOT NULL OPTIONS (description = 'Slot milliseconds consumed for capacity-slot pricing.'),
  pricing_mode STRING NOT NULL OPTIONS (description = 'on_demand or capacity_slot.'),
  query_cost_usd FLOAT64 NOT NULL OPTIONS (description = 'Attributed BigQuery execution cost in USD.'),
  created_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC BigQuery job creation timestamp.')
)
PARTITION BY DATE(created_at)
CLUSTER BY apphub_application_id, pricing_mode
OPTIONS (
  description = 'Reconciled INFORMATION_SCHEMA.JOBS query scan/slot costs folded into Gold CPVO.'
);

CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.eval_results` (
  eval_id STRING NOT NULL OPTIONS (description = 'Unique evaluation record ID.'),
  eval_run_id STRING OPTIONS (description = 'Logical run identifier grouping traces evaluated in one batch or experiment.'),
  trace_id STRING NOT NULL OPTIONS (description = 'Evaluated W3C trace identifier.'),
  outcome_id STRING OPTIONS (description = 'Business outcome identifier (outcome.id).'),
  apphub_application_id STRING NOT NULL OPTIONS (description = 'Resolved application identifier.'),
  rubric_id STRING NOT NULL OPTIONS (description = 'Rubric identifier from agent_eval.rubrics.'),
  rubric_version STRING OPTIONS (description = 'Pinned semantic rubric version.'),
  judge_model STRING NOT NULL OPTIONS (description = 'Autorater model identifier (gemini-3.8-flash or gemini-4-argon).'),
  judge_model_snapshot_id STRING OPTIONS (description = 'Pinned immutable judge model snapshot identifier.'),
  judge_prompt_sha256 STRING OPTIONS (description = 'Pinned SHA-256 digest of the rendered judge system prompt.'),
  seed INT64 OPTIONS (description = 'Deterministic judge sampling seed.'),
  sampling_stratum STRING NOT NULL OPTIONS (description = 'Sampling reason: FULL_100PCT, SAMPLE_10PCT, CANARY_5PCT, LAST_1H, or ERROR_OR_SLA_TAIL.'),
  rule0_pass BOOL NOT NULL OPTIONS (description = 'Trace-level deterministic Gold gate status at evaluation time.'),
  reasoning_trace STRING OPTIONS (description = 'Step-by-step rationale emitted before ordinal_score (or rejection status on REJECTED rows).'),
  ordinal_score INT64 OPTIONS (description = '4-point ordinal rubric score (1..4; NULL when judge_status = REJECTED).'),
  binary_pass BOOL OPTIONS (description = 'Deterministic threshold outcome (ordinal_score >= passing_score; NULL when judge_status = REJECTED).'),
  judge_status STRING OPTIONS (description = 'Judge outcome status: SCORED or REJECTED (S-19).'),
  judge_input_tokens INT64 NOT NULL OPTIONS (description = 'Prompt tokens consumed by the judge call.'),
  judge_output_tokens INT64 NOT NULL OPTIONS (description = 'Completion tokens consumed by the judge call.'),
  judge_thinking_tokens INT64 NOT NULL OPTIONS (description = 'Reasoning tokens consumed by the judge call.'),
  case_id STRING OPTIONS (description = 'Optional golden test case_id for paired offline candidate comparisons.'),
  shadow_of_trace_id STRING OPTIONS (description = 'Optional baseline trace_id for live shadow A/B comparisons.'),
  experiment_id STRING OPTIONS (description = 'Optional live migration experiment identifier.'),
  variant_id STRING OPTIONS (description = 'Optional candidate arm or variant identifier.'),
  eval_split STRING OPTIONS (description = 'Optional train or holdout split label.'),
  policy_sha256 STRING OPTIONS (description = 'SHA-256 hash of active policy text for zero-day amendment drift tracking.'),
  amended_clause_ids STRING OPTIONS (description = 'Comma-separated clause IDs modified under the active policy revision.'),
  target_clause_id STRING OPTIONS (description = 'Optional clause identifier evaluated by this trace/rubric pair for clause-scoped NFR gating.'),
  is_synthetic BOOL OPTIONS (description = 'TRUE for synthetic/simulated judge rows excluded from production calibration and verified-outcome gates.'),
  evaluated_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC judge execution timestamp.')
)
PARTITION BY DATE(evaluated_at)
CLUSTER BY apphub_application_id, rubric_id, trace_id
OPTIONS (
  description = 'In-region Gold evaluation results with rationale text, provenance, REJECTED retention (S-19), and paired A/B keys.'
);

ALTER TABLE `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.eval_results`
  ADD COLUMN IF NOT EXISTS outcome_id STRING,
  ADD COLUMN IF NOT EXISTS rubric_version STRING,
  ADD COLUMN IF NOT EXISTS judge_model_snapshot_id STRING,
  ADD COLUMN IF NOT EXISTS judge_prompt_sha256 STRING,
  ADD COLUMN IF NOT EXISTS seed INT64,
  ADD COLUMN IF NOT EXISTS judge_status STRING,
  ADD COLUMN IF NOT EXISTS case_id STRING,
  ADD COLUMN IF NOT EXISTS shadow_of_trace_id STRING,
  ADD COLUMN IF NOT EXISTS experiment_id STRING,
  ADD COLUMN IF NOT EXISTS variant_id STRING,
  ADD COLUMN IF NOT EXISTS eval_split STRING,
  ADD COLUMN IF NOT EXISTS policy_sha256 STRING,
  ADD COLUMN IF NOT EXISTS amended_clause_ids STRING,
  ADD COLUMN IF NOT EXISTS target_clause_id STRING,
  ADD COLUMN IF NOT EXISTS is_synthetic BOOL;

CREATE TABLE IF NOT EXISTS `agent_eval.fleet_case_outcomes` (
  run_id STRING NOT NULL OPTIONS (description = 'Fleet evaluation run identifier.'),
  case_id STRING NOT NULL OPTIONS (description = 'Deterministic test case identifier within run_id.'),
  app STRING NOT NULL OPTIONS (description = 'Target App Hub application identifier.'),
  case_type STRING NOT NULL OPTIONS (description = 'Cohort slice label for the fleet case.'),
  outcome_id STRING OPTIONS (description = 'outcome.id returned via x-outcome-id header (NULL for unregistered shadow workload).'),
  trace_id STRING NOT NULL OPTIONS (description = 'Root W3C trace_id returned via x-trace-id header.'),
  observed_status STRING NOT NULL OPTIONS (description = 'Observed outcome status returned by the live service.'),
  http_status INT64 NOT NULL OPTIONS (description = 'HTTP response status code.'),
  recorded_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC completion timestamp recorded by the fleet runner.')
)
CLUSTER BY run_id, app, outcome_id
OPTIONS (
  description = 'In-region mapping from fleet run IDs to outcome_id and trace_id filters used by judge-sql --run-id.'
);
