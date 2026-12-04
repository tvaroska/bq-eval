-- Turns handed to the judges: the rule-gate result per turn and the `AI.EVALUATE_AGENT` input rows.
-- Both read the finished chain through `v_trace_sql_evaluation`, so they are created after its last link.

CREATE OR REPLACE VIEW `agent_eval.v_step1_trace_eval` AS
SELECT
  trace_id, apphub_application_id, outcome_id, outcome_owner, source_mode,
  skill_id, skill_version, business_unit, cost_center,
  trace_start_time, trace_end_time, trace_receive_time, trace_latency_ms, ingestion_lag_ms,
  span_count, tool_call_count, tool_error_count, content_missing_call_count,
  rule0_pass AS step1_pass, tail_class, hit_long_context_cliff,
  total_input_tokens, total_cached_input_tokens, total_uncached_input_tokens,
  total_output_tokens, total_thinking_tokens, cache_hit_ratio,
  weighted_burndown_tokens, unpriced_spans, trace_span_cost_usd AS trace_cost_usd
FROM `agent_eval.v_trace_sql_evaluation`;

CREATE OR REPLACE VIEW `agent_eval.v_eval_agent_turns` AS
SELECT
  t.trace_id,
  t.outcome_id,
  t.apphub_application_id,
  t.business_unit,
  t.trace_start_time,
  t.trace_latency_ms,
  t.rule0_pass AS step1_pass,
  t.trace_span_cost_usd AS trace_cost_usd,
  JSON_OBJECT(
    'trace_id', t.trace_id,
    'turn_prompt', p.turn_prompt,
    'turn_context', p.turn_context,
    'turn_output', p.turn_output,
    'step_outputs', p.step_outputs
  ) AS trace
FROM `agent_eval.v_trace_sql_evaluation` AS t
INNER JOIN `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.trace_payloads`(
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
  CURRENT_TIMESTAMP()
) AS p
  ON t.trace_id = p.trace_id
WHERE t.content_missing_call_count = 0
  AND COALESCE(p.turn_prompt_read_whole, TRUE)
  AND COALESCE(p.turn_context_read_whole, TRUE)
  AND COALESCE(p.turn_output_read_whole, TRUE)
  AND COALESCE(p.step_outputs_read_whole, TRUE);
