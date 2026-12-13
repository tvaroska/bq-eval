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

-- Zero-token deterministic equivalence clustering over ordered first-2-step tool routes and evidence digests.
-- Runs in `ci_only`, `regional-eval`, and `gold` modes so sweeps and Step-2 judges can pick 1 representative per cluster.
CREATE OR REPLACE VIEW `agent_eval.v_step2_trace_equivalence_clusters` AS
WITH ordered_tools AS (
  SELECT
    trace_id,
    ROW_NUMBER() OVER (
      PARTITION BY trace_id
      ORDER BY start_time ASC, span_id ASC
    ) AS step_idx,
    CONCAT(
      COALESCE(NULLIF(TRIM(tool_name), ''), NULLIF(TRIM(operation_name), ''), 'unknown_tool'),
      ':',
      COALESCE(NULLIF(TRIM(span_status), ''), 'UNSET')
    ) AS tool_step_sig,
    CONCAT(
      COALESCE(NULLIF(TRIM(tool_name), ''), NULLIF(TRIM(operation_name), ''), 'unknown_tool'),
      '|',
      COALESCE(NULLIF(TRIM(data_source_id), ''), ''),
      '|',
      COALESCE(NULLIF(TRIM(corpus_digest), ''), ''),
      '|',
      COALESCE(NULLIF(TRIM(args_sha256), ''), ''),
      '|',
      COALESCE(NULLIF(TRIM(memory_sha256), ''), ''),
      '|',
      IF(results IS NOT NULL AND TRIM(results) != '', TO_HEX(SHA256(TRIM(results))), '')
    ) AS tool_evidence_sig
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.tool_calls`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
),
tool_route_agg AS (
  SELECT
    trace_id,
    COUNT(*) AS tool_step_count,
    STRING_AGG(
      IF(step_idx <= 2, tool_step_sig, NULL),
      ' -> '
      ORDER BY step_idx ASC
    ) AS first_2_tool_route,
    STRING_AGG(
      tool_evidence_sig,
      '\n'
      ORDER BY step_idx ASC
    ) AS tool_evidence_concat
  FROM ordered_tools
  GROUP BY trace_id
),
payload_evidence AS (
  SELECT
    trace_id,
    IF(
      NULLIF(TRIM(COALESCE(NULLIF(TO_JSON_STRING(media_uris), 'null'), '')), '') IS NOT NULL,
      TO_HEX(SHA256(TRIM(TO_JSON_STRING(media_uris)))),
      ''
    ) AS media_uris_sha256
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.trace_payloads`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY trace_id
    ORDER BY
      LENGTH(COALESCE(NULLIF(TO_JSON_STRING(media_uris), 'null'), '')) DESC,
      COALESCE(NULLIF(TO_JSON_STRING(media_uris), 'null'), '') DESC
  ) = 1
),
trace_digests AS (
  SELECT
    t.trace_id,
    t.outcome_id,
    t.apphub_application_id,
    COALESCE(t.eval_run_id, 'default_run') AS eval_run_id,
    COALESCE(t.variant_id, t.skill_sha256, t.apphub_application_id) AS candidate_id,
    t.case_id,
    t.business_unit,
    t.trace_start_time,
    t.rule0_pass,
    t.tail_class,
    COALESCE(tra.tool_step_count, 0) AS tool_step_count,
    COALESCE(tra.first_2_tool_route, 'NO_TOOLS') AS first_2_tool_route,
    TO_HEX(SHA256(COALESCE(tra.first_2_tool_route, 'NO_TOOLS'))) AS tool_route_digest,
    TO_HEX(SHA256(CONCAT(
      COALESCE(NULLIF(TRIM(t.context_layer_sha256), ''), ''), '|',
      COALESCE(tra.tool_evidence_concat, ''), '|',
      COALESCE(pe.media_uris_sha256, '')
    ))) AS evidence_digest
  FROM `agent_eval.v_trace_sql_evaluation` AS t
  LEFT JOIN tool_route_agg AS tra
    ON t.trace_id = tra.trace_id
  LEFT JOIN payload_evidence AS pe
    ON t.trace_id = pe.trace_id
),
clustered AS (
  SELECT
    d.*,
    TO_HEX(SHA256(CONCAT(
      d.apphub_application_id, '|',
      d.eval_run_id, '|',
      d.candidate_id, '|',
      COALESCE(d.case_id, ''), '|',
      IF(d.rule0_pass, '1', '0'), '|',
      d.tool_route_digest, '|',
      d.evidence_digest
    ))) AS equivalence_cluster_id
  FROM trace_digests AS d
)
SELECT
  c.trace_id,
  c.outcome_id,
  c.apphub_application_id,
  c.eval_run_id,
  c.candidate_id,
  c.case_id,
  c.business_unit,
  c.trace_start_time,
  c.rule0_pass,
  c.tail_class,
  c.tool_step_count,
  c.first_2_tool_route,
  c.tool_route_digest,
  c.evidence_digest,
  c.equivalence_cluster_id,
  COUNT(*) OVER (PARTITION BY c.equivalence_cluster_id) AS cluster_size,
  ROW_NUMBER() OVER (
    PARTITION BY c.equivalence_cluster_id
    ORDER BY c.trace_start_time ASC, c.trace_id ASC
  ) AS cluster_rank,
  (
    ROW_NUMBER() OVER (
      PARTITION BY c.equivalence_cluster_id
      ORDER BY c.trace_start_time ASC, c.trace_id ASC
    ) = 1
  ) AS is_cluster_representative,
  FIRST_VALUE(c.trace_id) OVER (
    PARTITION BY c.equivalence_cluster_id
    ORDER BY c.trace_start_time ASC, c.trace_id ASC
  ) AS representative_trace_id
FROM clustered AS c;
