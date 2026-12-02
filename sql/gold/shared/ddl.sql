-- Shared Gold Stored State Tables (`ADR-048`, `ADR-049`, `ADR-057`).
-- SCD-2 registries (`app_registry`, `tools`, `skill_registry`, `capacity_pools`,
-- `capacity_allocations`, `allowed_models`) live in `silver_ref`.
-- Regional-only state (`sme_labels`, `bq_query_jobs`, `eval_results`, `fleet_case_outcomes`)
-- lives in `sql/gold/regional/ddl.sql`.

CREATE SCHEMA IF NOT EXISTS `agent_eval`
OPTIONS (
  description = 'BQ Eval Gold Evaluation, Monitoring, and Cost add-ons over Silver views (ADR-048, ADR-049).'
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
  owner_email STRING OPTIONS (description = 'Technical owner contact email.'),
  updated_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC last threshold update timestamp.')
)
CLUSTER BY apphub_application_id
OPTIONS (
  description = 'Gold-owned SLA, loop-cap, budget, and PT lifecycle governance thresholds keyed by application.'
);

ALTER TABLE `agent_eval.workload_thresholds`
  ADD COLUMN IF NOT EXISTS max_repeated_tool_calls INT64 OPTIONS (description = 'Gold per-turn identical (tool_name, args_sha256) repeat cap (defaults to 0 when NULL).');

CREATE TABLE IF NOT EXISTS `agent_eval.rubrics` (
  rubric_id STRING NOT NULL OPTIONS (description = 'Unique rubric identifier (e.g., groundedness_4pt_v1).'),
  rubric_version STRING OPTIONS (description = 'Semantic rubric version (defaults to 1.0).'),
  title STRING NOT NULL OPTIONS (description = 'Human-readable rubric title.'),
  dimension STRING NOT NULL OPTIONS (description = 'Quality dimension evaluated by this rubric.'),
  passing_score INT64 NOT NULL OPTIONS (description = 'Minimum passing ordinal score on the 1..4 scale.'),
  judge_model STRING NOT NULL OPTIONS (description = 'Default autorater model endpoint for this rubric.'),
  rubric_prompt STRING NOT NULL OPTIONS (description = 'Full system prompt instructions for the autorater.')
)
CLUSTER BY rubric_id
OPTIONS (
  description = 'Gold rubric catalog containing 4-point ordinal judge definitions.'
);

ALTER TABLE `agent_eval.rubrics`
  ADD COLUMN IF NOT EXISTS rubric_version STRING OPTIONS (description = 'Semantic rubric version (defaults to 1.0).');

CREATE TABLE IF NOT EXISTS `agent_eval.model_pricing_catalog` (
  model_name STRING NOT NULL OPTIONS (description = 'Public model name (gemini-3.8-flash, gemini-4-argon, text-embedding-005, claude-sonnet-4-6, etc.).'),
  provider STRING OPTIONS (description = 'Model provider family: google, anthropic, or self_hosted.'),
  lifecycle_track STRING OPTIONS (description = 'GA lifecycle track: long_term_ga, short_term_ga, preview, or legacy_sunset.'),
  effective_start TIMESTAMP NOT NULL OPTIONS (description = 'Inclusive pricing effective start timestamp.'),
  effective_end TIMESTAMP NOT NULL OPTIONS (description = 'Exclusive pricing effective end timestamp.'),
  input_usd_per_1m FLOAT64 NOT NULL OPTIONS (description = 'Uncached input token price per 1M tokens (<=200K total context).'),
  cached_input_usd_per_1m FLOAT64 NOT NULL OPTIONS (description = 'Cached prefix token price per 1M tokens (<=200K total context).'),
  cache_write_5m_usd_per_1m FLOAT64 OPTIONS (description = '5m ephemeral cache-write price per 1M tokens (1.25x input on 3P models).'),
  cache_write_1h_usd_per_1m FLOAT64 OPTIONS (description = '1h ephemeral cache-write price per 1M tokens (2.0x input on 3P models).'),
  output_usd_per_1m FLOAT64 NOT NULL OPTIONS (description = 'Output and thinking token price per 1M tokens (<=200K total context).'),
  long_context_threshold_tokens INT64 OPTIONS (description = 'Total context cliff threshold in tokens (200000 for 1P Gemini; NULL for flat SKUs).'),
  long_context_input_usd_per_1m FLOAT64 NOT NULL OPTIONS (description = 'Uncached input price per 1M tokens above threshold (>200K).'),
  long_context_cached_usd_per_1m FLOAT64 NOT NULL OPTIONS (description = 'Cached input price per 1M tokens above threshold (>200K).'),
  long_context_output_usd_per_1m FLOAT64 NOT NULL OPTIONS (description = 'Output/thinking price per 1M tokens above threshold (>200K).'),
  burndown_uncached_weight FLOAT64 NOT NULL OPTIONS (description = 'Standard uncached input burndown multiplier (1.0).'),
  burndown_cached_weight FLOAT64 NOT NULL OPTIONS (description = 'Standard cached input burndown multiplier (0.1).'),
  burndown_cache_write_5m_weight FLOAT64 OPTIONS (description = '5m cache-write burndown multiplier (1.0 1P, 1.25 3P).'),
  burndown_cache_write_1h_weight FLOAT64 OPTIONS (description = '1h cache-write burndown multiplier (1.0 1P, 2.0 3P).'),
  burndown_output_weight FLOAT64 NOT NULL OPTIONS (description = 'Standard output/thinking burndown multiplier (4.0 1P, 5.0 3P).'),
  burndown_long_uncached_weight FLOAT64 NOT NULL OPTIONS (description = 'Long-context (>200K) uncached input multiplier (2.0 1P, 1.0 3P).'),
  burndown_long_cached_weight FLOAT64 NOT NULL OPTIONS (description = 'Long-context (>200K) cached input multiplier (0.2 1P, 0.1 3P).'),
  burndown_long_output_weight FLOAT64 NOT NULL OPTIONS (description = 'Long-context (>200K) output/thinking multiplier (7.5 1P, 5.0 3P).'),
  priority_paygo_multiplier FLOAT64 OPTIONS (description = 'Priority PayGo billing multiplier (1.8x).'),
  flex_paygo_multiplier FLOAT64 OPTIONS (description = 'Flex/Batch PayGo billing multiplier (0.5x).'),
  min_cache_tokens INT64 OPTIONS (description = 'Minimum prompt token floor required for prefix caching.')
)
CLUSTER BY model_name
OPTIONS (
  description = 'Effective-dated 1P/3P/embeddings SKU pricing, PayGo multipliers, cache floors, and GSU burndown weights.'
);

ALTER TABLE `agent_eval.model_pricing_catalog`
  ADD COLUMN IF NOT EXISTS provider STRING,
  ADD COLUMN IF NOT EXISTS lifecycle_track STRING,
  ADD COLUMN IF NOT EXISTS cache_write_5m_usd_per_1m FLOAT64,
  ADD COLUMN IF NOT EXISTS cache_write_1h_usd_per_1m FLOAT64,
  ADD COLUMN IF NOT EXISTS burndown_cache_write_5m_weight FLOAT64,
  ADD COLUMN IF NOT EXISTS burndown_cache_write_1h_weight FLOAT64,
  ADD COLUMN IF NOT EXISTS priority_paygo_multiplier FLOAT64,
  ADD COLUMN IF NOT EXISTS flex_paygo_multiplier FLOAT64,
  ADD COLUMN IF NOT EXISTS min_cache_tokens INT64;
