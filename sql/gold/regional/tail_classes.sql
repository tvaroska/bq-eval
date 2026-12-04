-- Monitoring classes for failed or slow turns: which turns sit in the tail and why (`tail_root_cause`).
-- Second of the three chained table functions: it reads `gold_trace_rule_gate` once and no base table.

CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_trace_tail_classes`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
WITH tail_inputs AS (
  SELECT
    g.*,
    COALESCE(g.threshold_sla_latency_ms, 5000.0) AS sla_latency_ms,
    (
      COALESCE(g.calls_http_429_count, 0)
      + COALESCE(g.tool_429_count, 0)
      + IF(
        COALESCE(g.trace_throttle_count, 0) > 0
        AND COALESCE(g.calls_http_429_count, 0) + COALESCE(g.tool_429_count, 0) = 0,
        1,
        0
      )
    ) AS http_429_count,
    (g.trace_escalated OR COALESCE(g.calls_has_escalation, FALSE)) AS escalated_to_high_reasoning,
    (
      COALESCE(g.calls_http_429_count, 0)
      + COALESCE(g.tool_429_count, 0)
      + COALESCE(g.trace_throttle_count, 0)
    ) > 0 AS any_429,
    (
      g.tool_error_count > 0
      OR (
        COALESCE(g.calls_http_429_count, 0)
        + COALESCE(g.tool_429_count, 0)
        + COALESCE(g.trace_throttle_count, 0)
      ) > 0
      OR g.trace_escalated
      OR COALESCE(g.calls_has_escalation, FALSE)
      OR g.repeated_tool_call_count > 0
      OR g.silent_empty_rag_count > 0
    ) AS is_loop_or_error_tail
  FROM `agent_eval.gold_trace_rule_gate`(from_time, to_time) AS g
)
SELECT
  b.*,
  (NOT b.is_loop_or_error_tail AND b.trace_latency_ms > b.sla_latency_ms) AS is_healthy_slow_tail,
  CASE
    WHEN b.tool_error_count > 0 THEN 'TOOL_ERROR'
    WHEN b.any_429 THEN 'HTTP_429'
    WHEN b.silent_empty_rag_count > 0 THEN 'SILENT_EMPTY_RAG'
    WHEN b.repeated_tool_call_count > 0 THEN 'REPEATED_TOOL_LOOP'
    WHEN b.escalated_to_high_reasoning THEN 'ESCALATED'
    WHEN b.trace_latency_ms > b.sla_latency_ms THEN 'HEALTHY_SLOW'
    ELSE 'NONE'
  END AS tail_root_cause,
  CASE
    WHEN b.is_loop_or_error_tail THEN 'LOOP_OR_ERROR_TAIL'
    WHEN b.trace_latency_ms > b.sla_latency_ms THEN 'HEALTHY_SLOW'
    ELSE 'HEALTHY'
  END AS tail_class
FROM tail_inputs AS b
);
