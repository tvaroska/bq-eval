-- Cost columns of a settled turn: tokens and USD by traffic bucket, sampling scale and funding.
-- Last of the three chained table functions: it reads `gold_trace_tail_classes` once, plus the allocations
-- that no earlier link reads, and it fixes the column order the staging procedures and views rely on.

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_trace_sql_evaluation`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
-- Read SCD-2 capacity_allocations as of trace_start_time so re-running old windows keeps historical funding.
WITH trace_alloc AS (
  SELECT
    t.*,
    MAX(ca.cost_center) OVER (PARTITION BY t.trace_id) AS alloc_cost_center,
    SUM(ca.funded_units) OVER (PARTITION BY t.trace_id) AS alloc_funded_gsus
  FROM `agent_eval.gold_trace_tail_classes`(from_time, to_time) AS t
  LEFT JOIN `${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_allocations` AS ca
    ON t.apphub_application_id = ca.app_id
    AND ca.app_id IS NOT NULL
    AND ca.effective_from <= t.trace_start_time
    AND (ca.effective_to IS NULL OR t.trace_start_time < ca.effective_to)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY t.trace_id
    ORDER BY IF(ca.allocation_id IS NOT NULL, 0, 1) ASC, ca.effective_from DESC, ca.allocation_id ASC
  ) = 1
),
costed AS (
  SELECT
    t.*,
    COALESCE(t.alloc_cost_center, t.threshold_cost_center, 'UNASSIGNED') AS cost_center,
    COALESCE(t.alloc_funded_gsus, t.threshold_funded_gsus, 0.0) AS funded_gsus,
    COALESCE(t.calls_spillover_count, 0) AS spillover_span_count,
    COALESCE(t.calls_hit_cliff, FALSE) AS hit_long_context_cliff,
    COALESCE(t.calls_meet_cache_floor, TRUE) AS meets_min_cache_floor,
    COALESCE(t.calls_min_cache_tokens, 0) AS min_cache_tokens,
    IF(
      t.eval_run_id IS NOT NULL
      AND t.trace_traffic_type IS NULL
      AND NOT COALESCE(t.calls_have_attested_traffic_type, FALSE),
      'agent_gym_eval',
      CASE LEAST(
        COALESCE(t.calls_min_traffic_priority, 99),
        IF(
          t.span_count > COALESCE(t.calls_weighted_span_count, 0)
          OR COALESCE(t.calls_weighted_span_count, 0) = 0,
          CASE COALESCE(t.trace_traffic_type, 'production_inference')
            WHEN 'production_inference' THEN 1
            WHEN 'conflict_escalation' THEN 2
            WHEN 'agent_gym_eval' THEN 3
            WHEN 'autorater_judge' THEN 4
            WHEN 'optimize' THEN 5
            ELSE 6
          END,
          99
        )
      )
        WHEN 1 THEN 'production_inference'
        WHEN 2 THEN 'conflict_escalation'
        WHEN 3 THEN 'agent_gym_eval'
        WHEN 4 THEN 'autorater_judge'
        WHEN 5 THEN 'optimize'
        ELSE COALESCE(t.calls_max_traffic_type, t.trace_traffic_type, 'production_inference')
      END
    ) AS primary_traffic_type,
    COALESCE(t.calls_input_tokens, 0) AS total_input_tokens,
    COALESCE(t.calls_cached_input_tokens, 0) AS total_cached_input_tokens,
    COALESCE(t.calls_uncached_input_tokens, 0) AS total_uncached_input_tokens,
    COALESCE(t.calls_output_tokens, 0) AS total_output_tokens,
    COALESCE(t.calls_thinking_tokens, 0) AS total_thinking_tokens,
    COALESCE(t.calls_weighted_burndown_tokens, 0.0) AS weighted_burndown_tokens,
    IF(
      COALESCE(t.calls_unpriced_count, 0) > 0,
      NULL,
      IF(
        t.eval_run_id IS NOT NULL
        AND t.trace_traffic_type IS NULL
        AND NOT COALESCE(t.calls_have_attested_traffic_type, FALSE),
        0.0,
        COALESCE(t.calls_production_usd, 0.0)
      )
    ) AS production_inference_usd,
    COALESCE(t.calls_escalation_usd, IF(COALESCE(t.calls_unpriced_count, 0) > 0, NULL, 0.0)) AS conflict_escalation_usd,
    IF(
      COALESCE(t.calls_unpriced_count, 0) > 0,
      NULL,
      COALESCE(t.calls_gym_usd, 0.0)
      + IF(
        t.eval_run_id IS NOT NULL AND t.trace_traffic_type IS NULL
        AND NOT COALESCE(t.calls_have_attested_traffic_type, FALSE),
        COALESCE(t.calls_production_usd, 0.0),
        0.0
      )
    ) AS agent_gym_eval_usd,
    COALESCE(t.calls_judge_usd, IF(COALESCE(t.calls_unpriced_count, 0) > 0, NULL, 0.0)) AS span_autorater_judge_usd,
    COALESCE(t.calls_optimize_usd, IF(COALESCE(t.calls_unpriced_count, 0) > 0, NULL, 0.0)) AS optimize_usd,
    COALESCE(t.calls_unclassified_usd, IF(COALESCE(t.calls_unpriced_count, 0) > 0, NULL, 0.0)) AS unclassified_usd,
    COALESCE(t.calls_unpriced_count, 0) AS unpriced_spans,
    IF(COALESCE(t.calls_unpriced_count, 0) > 0, CAST(NULL AS FLOAT64), COALESCE(t.calls_total_cost_usd, 0.0)) AS trace_span_cost_usd,
    -- Sampled apps divide by sampling_probability and fail closed to NULL when missing, never 1.0 (`ADR-043`).
    COALESCE(t.registry_sampling_mode, 'full') AS sampling_mode,
    CASE
      WHEN COALESCE(t.registry_sampling_mode, 'full') = 'full' THEN 1.0
      WHEN t.sampling_probability IS NOT NULL AND t.sampling_probability > 0.0
        THEN SAFE_DIVIDE(1.0, t.sampling_probability)
      ELSE NULL
    END AS scaled_trace_weight,
    CASE
      WHEN COALESCE(t.calls_unpriced_count, 0) > 0 THEN NULL
      WHEN COALESCE(t.registry_sampling_mode, 'full') = 'full' THEN COALESCE(t.calls_total_cost_usd, 0.0)
      WHEN t.sampling_probability IS NOT NULL AND t.sampling_probability > 0.0
        THEN SAFE_DIVIDE(COALESCE(t.calls_total_cost_usd, 0.0), t.sampling_probability)
      ELSE NULL
    END AS scaled_trace_span_cost_usd,
    SAFE_DIVIDE(COALESCE(t.calls_cached_input_tokens, 0), NULLIF(COALESCE(t.calls_input_tokens, 0), 0)) AS cache_hit_ratio,
    SAFE_DIVIDE(
      COALESCE(t.calls_thinking_tokens, 0),
      NULLIF(COALESCE(t.calls_output_tokens, 0) + COALESCE(t.calls_thinking_tokens, 0), 0)
    ) AS thinking_token_ratio
  FROM trace_alloc AS t
)
SELECT
  b.trace_id, b.apphub_application_id, b.app_identity_bound, b.unregistered_app,
  b.effective_risk_tier, b.risk_tier, b.outcome_id, b.multiple_outcome_ids, b.outcome_owner,
  b.source_mode, b.skill_id, b.skill_version, b.skill_sha256, b.protected_block_sha256,
  b.mounted_skills, b.tool_definitions_sha256, b.conversation_id, b.previous_interaction_id,
  b.case_id, b.eval_run_id, b.eval_split, b.shadow_of_trace_id, b.experiment_id, b.variant_id,
  b.resolved_requester_id, b.has_attested_requester, b.identity_spoof_detected,
  b.business_unit, b.sla_latency_ms, b.cost_center, b.funded_gsus,
  b.trace_start_time, b.trace_end_time, b.trace_receive_time, b.trace_latency_ms, b.ingestion_lag_ms,
  b.span_count, b.model_call_count, b.tool_call_count, b.repeated_tool_call_count,
  b.tool_error_count, b.http_429_count, b.spillover_span_count, b.content_missing_call_count,
  b.platform_guardrail_blocks, b.silent_empty_rag_count, b.unauthorized_write_count, b.orphan_commit_count,
  b.sample_args_sha256, b.sample_approved_args_sha256, b.agent_version,
  b.identity_gate_pass, b.skill_gate_pass,
  b.rule0_pass,
  b.escalated_to_high_reasoning, b.is_loop_or_error_tail,
  b.is_healthy_slow_tail, b.tail_root_cause, b.tail_class,
  b.hit_long_context_cliff, b.meets_min_cache_floor, b.min_cache_tokens, b.primary_traffic_type,
  b.total_input_tokens, b.total_cached_input_tokens, b.total_uncached_input_tokens,
  b.total_output_tokens, b.total_thinking_tokens, b.weighted_burndown_tokens,
  b.production_inference_usd, b.conflict_escalation_usd, b.agent_gym_eval_usd,
  b.span_autorater_judge_usd, b.optimize_usd, b.unclassified_usd,
  b.unpriced_spans, b.trace_span_cost_usd,
  b.sampling_mode, b.sampling_probability, b.scaled_trace_weight, b.scaled_trace_span_cost_usd,
  b.cache_hit_ratio, b.thinking_token_ratio, b.missing_parent_count, b.orphaned_activity_alert,
  b.rule0_fail_reason, b.context_layer_sha256
FROM costed AS b
);

CREATE OR REPLACE VIEW `agent_eval.v_trace_sql_evaluation` AS
SELECT *
FROM `agent_eval.gold_trace_sql_evaluation`(
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
  CURRENT_TIMESTAMP()
);
