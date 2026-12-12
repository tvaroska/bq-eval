-- Shared Open Cost & Attribution Views (`ADR-048`, `ADR-055`, `ADR-056`).
-- Deployed identically in `regional-eval`, `gold-hub`, and colocated `gold` modes via relation placeholders.
-- Zero references to `silver_restricted`, `silver_internal`, `silver_open`, `silver_ref`, or Bronze tables.

CREATE OR REPLACE VIEW `agent_eval.v_trace_waterfall` AS
SELECT
  ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
  trace_id, span_id, parent_span_id, span_name, apphub_application_id, business_unit, cost_center, service_name,
  agent_name, otel_span_kind, span_kind, model_name, provider, lifecycle_track, tool_name, tool_call_status,
  status_code, span_call_ok, finops_traffic_type, serving_traffic_type, request_type_header, http_status_code,
  outcome_id, outcome_owner, source_mode, skill_id, skill_version, session_id, turn_index, start_time, end_time,
  receive_time, latency_ms, ingestion_lag_ms, input_tokens, cached_input_tokens, cache_write_5m_tokens,
  cache_write_1h_tokens, uncached_input_tokens, output_tokens, thinking_tokens, min_cache_tokens,
  meets_min_cache_floor, is_long_context_cliff, weighted_burndown_tokens, span_cost_usd, sandbox_cpu_sec,
  sandbox_mem_gb_sec, caller_retry_count, gateway_failover_attempts, pool_id, runtime_pool_id, tier_source,
  thought_signature_present, tool_definitions_sha256
FROM ${TRACE_WATERFALL_SOURCE}
WHERE start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR);

CREATE OR REPLACE VIEW `agent_eval.v_bq_query_cost_attribution` AS
SELECT
  source_region,
  apphub_application_id,
  COUNT(*) AS query_job_count,
  COUNTIF(pricing_mode IN ('on_demand_tool_fallback', 'capacity_slot_tool_fallback')) AS unlinked_tool_query_count,
  SUM(total_bytes_billed) AS total_bytes_billed,
  SUM(total_slot_ms) AS total_slot_ms,
  SUM(
    COALESCE(
      NULLIF(query_cost_usd, 0.0),
      IF(
        STARTS_WITH(pricing_mode, 'capacity_slot'),
        (total_slot_ms / 3600000.0) * 0.04,
        (total_bytes_billed / 1099511627776.0) * 6.25
      )
    )
  ) AS bq_query_cost_usd
FROM `${BQ_QUERY_JOBS_EFFECTIVE_RELATION}`
WHERE created_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  AND created_at <= CURRENT_TIMESTAMP()
GROUP BY 1, 2;

CREATE OR REPLACE VIEW `agent_eval.v_infra_cost_estimate` AS
WITH active_wt AS (
  SELECT ${HANDOFF_SOURCE_REGION_EXPR} AS source_region, apphub_application_id, storage_usd_per_outcome, is_external_counterparty
  FROM `${WORKLOAD_THRESHOLDS_RELATION}`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ${HANDOFF_SOURCE_REGION_EXPR}, apphub_application_id
    ORDER BY updated_at DESC, COALESCE(storage_usd_per_outcome, -1.0) DESC, IF(COALESCE(is_external_counterparty, FALSE), 1, 0) DESC, sla_latency_ms DESC
  ) = 1
),
nw AS (
  SELECT w.source_region, w.outcome_id, w.trace_id, w.span_id, w.parent_span_id, COALESCE(w.service_name, 'agent-service') AS svc,
    COALESCE(w.outcome_owner, w.apphub_application_id) AS app_id, w.start_time, w.latency_ms,
    COALESCE(w.sandbox_cpu_sec, 0.0) AS scpu, COALESCE(w.sandbox_mem_gb_sec, 0.0) AS smem,
    CASE WHEN UPPER(TRIM(COALESCE(w.otel_span_kind, 'INTERNAL'))) IN ('1', 'INTERNAL', 'SPAN_KIND_INTERNAL') THEN 'INTERNAL' WHEN UPPER(TRIM(COALESCE(w.otel_span_kind, 'INTERNAL'))) IN ('2', 'SERVER', 'SPAN_KIND_SERVER') THEN 'SERVER' ELSE 'OTHER' END AS nok,
    wt.storage_usd_per_outcome AS stg, COALESCE(wt.is_external_counterparty, FALSE) AS icp
  FROM `agent_eval.v_trace_waterfall` AS w
  LEFT JOIN active_wt AS wt ON w.source_region = wt.source_region AND COALESCE(w.outcome_owner, w.apphub_application_id) = wt.apphub_application_id
  WHERE w.outcome_id IS NOT NULL
),
rk AS (
  SELECT nw.*, ROW_NUMBER() OVER (PARTITION BY nw.source_region, nw.trace_id, nw.svc ORDER BY CASE WHEN nw.nok = 'SERVER' THEN 0 WHEN nw.nok = 'INTERNAL' THEN 1 ELSE 2 END, IF(nw.parent_span_id IS NULL, 0, 1), nw.start_time ASC, nw.span_id ASC) AS srn
  -- Exclude external counterparties from internal CPVO infrastructure estimates (`sql/gold/regional/ddl.sql`).
  FROM nw WHERE NOT nw.icp
),
oi AS (
  SELECT w.outcome_id,
    w.source_region,
    ANY_VALUE(CASE WHEN w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1 THEN w.app_id END) AS apphub_application_id,
    SUM(CASE WHEN w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1 THEN w.latency_ms / 1000.0 ELSE 0.0 END) AS total_server_seconds,
    SUM(CASE WHEN w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1 THEN (w.latency_ms / 1000.0) * 0.000053 ELSE 0.0 END)
      + SUM((GREATEST(0.0, w.scpu) * 0.000024) + (GREATEST(0.0, w.smem) * 0.0000025)) AS estimated_compute_usd,
    MAX(CASE WHEN w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1 AND w.stg >= 0.0 THEN w.stg END) AS explicit_storage_usd,
    COALESCE(MAX(CASE WHEN w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1 AND w.stg >= 0.0 THEN w.stg END), 0.000020) AS estimated_storage_usd
  FROM rk AS w GROUP BY w.outcome_id, w.source_region
  HAVING COUNTIF(w.nok IN ('SERVER', 'INTERNAL') AND w.srn = 1) > 0
)
SELECT source_region, outcome_id, apphub_application_id, total_server_seconds, estimated_compute_usd,
  explicit_storage_usd, estimated_storage_usd, estimated_compute_usd + estimated_storage_usd AS estimated_infra_cost_usd
FROM oi;

CREATE OR REPLACE VIEW `agent_eval.v_attribution_coverage` AS
SELECT
  w.source_region,
  w.apphub_application_id,
  COUNT(DISTINCT w.trace_id) AS total_traces,
  COUNT(DISTINCT IF(w.outcome_id IS NOT NULL AND w.outcome_id != '', w.trace_id, NULL)) AS attributed_traces,
  COUNT(DISTINCT IF(w.outcome_id IS NULL OR w.outcome_id = '', w.trace_id, NULL)) AS unattributed_traces,
  COUNTIF(w.span_cost_usd IS NULL) AS unpriced_spans,
  SUM(IF(w.outcome_id IS NOT NULL AND w.outcome_id != '', COALESCE(w.span_cost_usd, 0.0), 0.0)) AS attributed_spend_usd,
  SUM(IF(w.outcome_id IS NULL OR w.outcome_id = '', COALESCE(w.span_cost_usd, 0.0), 0.0)) AS unattributed_spend_usd,
  COUNTIF(w.finops_traffic_type NOT IN ('production_inference', 'conflict_escalation', 'agent_gym_eval', 'autorater_judge', 'optimize')) AS unclassified_traffic_spans,
  SUM(IF(w.finops_traffic_type NOT IN ('production_inference', 'conflict_escalation', 'agent_gym_eval', 'autorater_judge', 'optimize'), COALESCE(w.span_cost_usd, 0.0), 0.0)) AS unclassified_traffic_spend_usd,
  IF(COUNTIF(w.span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(w.span_cost_usd)) AS total_spend_usd,
  IF(
    COUNTIF(w.span_cost_usd IS NULL) > 0,
    100.0 * COALESCE(SAFE_DIVIDE(COUNT(DISTINCT IF(w.outcome_id IS NOT NULL AND w.outcome_id != '', w.trace_id, NULL)), NULLIF(COUNT(DISTINCT w.trace_id), 0)), 0.0),
    100.0 * COALESCE(SAFE_DIVIDE(SUM(IF(w.outcome_id IS NOT NULL AND w.outcome_id != '', w.span_cost_usd, 0.0)), NULLIF(SUM(w.span_cost_usd), 0.0)), SAFE_DIVIDE(COUNT(DISTINCT IF(w.outcome_id IS NOT NULL AND w.outcome_id != '', w.trace_id, NULL)), NULLIF(COUNT(DISTINCT w.trace_id), 0)), 0.0)
  ) AS attribution_coverage_pct,
  (
    w.apphub_application_id != 'unregistered_app' AND COUNTIF(w.span_cost_usd IS NULL) = 0
    AND 100.0 * COALESCE(SAFE_DIVIDE(SUM(IF(w.outcome_id IS NOT NULL AND w.outcome_id != '', w.span_cost_usd, 0.0)), NULLIF(SUM(w.span_cost_usd), 0.0)), SAFE_DIVIDE(COUNT(DISTINCT IF(w.outcome_id IS NOT NULL AND w.outcome_id != '', w.trace_id, NULL)), NULLIF(COUNT(DISTINCT w.trace_id), 0)), 0.0) >= 99.0
  ) AS passes_coverage_gate
FROM `agent_eval.v_trace_waterfall` AS w
GROUP BY w.source_region, w.apphub_application_id;

CREATE OR REPLACE VIEW `agent_eval.v_counterparty_spend` AS
WITH active_wt AS (
  SELECT ${HANDOFF_SOURCE_REGION_EXPR} AS source_region, apphub_application_id, is_external_counterparty
  FROM `${WORKLOAD_THRESHOLDS_RELATION}`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ${HANDOFF_SOURCE_REGION_EXPR}, apphub_application_id
    ORDER BY updated_at DESC, IF(COALESCE(is_external_counterparty, FALSE), 1, 0) DESC, sla_latency_ms DESC
  ) = 1
)
SELECT
  w.source_region,
  w.apphub_application_id, w.service_name, w.agent_name, COALESCE(w.source_mode, 'UNSPECIFIED') AS source_mode,
  COUNT(DISTINCT w.trace_id) AS distinct_traces, COUNT(*) AS span_count,
  SUM(w.input_tokens) AS total_input_tokens, SUM(w.output_tokens) AS total_output_tokens, SUM(w.thinking_tokens) AS total_thinking_tokens,
  IF(COUNTIF(w.span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(w.span_cost_usd)) AS external_model_cost_usd
FROM `agent_eval.v_trace_waterfall` AS w
LEFT JOIN active_wt AS wt ON w.source_region = wt.source_region AND w.apphub_application_id = wt.apphub_application_id
WHERE COALESCE(wt.is_external_counterparty, FALSE)
GROUP BY 1, 2, 3, 4, 5;
