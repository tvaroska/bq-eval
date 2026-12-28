-- Gold Step 3: Text-Free Verdict Adapter, Paired A/B & Case-ID Comparisons, and Clause-Scoped Policy NFR Gate (`ADR-048`, `ADR-049`, `ADR-055`, `ADR-056`, `ADR-057`).
-- In-region `eval_results` table DDL lives in `sql/gold/regional/ddl.sql`.

CREATE OR REPLACE VIEW `agent_eval.v_eval_verdicts_text_free` AS
SELECT
  ${VERDICTS_SOURCE_REGION_EXPR} AS source_region,
  eval_id,
  eval_run_id,
  trace_id,
  outcome_id,
  apphub_application_id,
  rubric_id,
  rubric_version,
  judge_model,
  judge_model_snapshot_id,
  judge_prompt_sha256,
  seed,
  sampling_stratum,
  rule0_pass,
  ordinal_score,
  binary_pass,
  judge_status,
  judge_input_tokens,
  judge_output_tokens,
  judge_thinking_tokens,
  case_id,
  shadow_of_trace_id,
  experiment_id,
  variant_id,
  eval_split,
  policy_sha256,
  amended_clause_ids,
  target_clause_id,
  is_synthetic,
  evaluated_at
FROM `${VERDICTS_SOURCE_RELATION}`;

CREATE OR REPLACE VIEW `agent_eval.v_step3_paired_run_comparison` AS
WITH normalized_results AS (
  SELECT
    e.source_region,
    e.eval_id,
    COALESCE(e.eval_run_id, FORMAT_TIMESTAMP('%Y-%m-%d', e.evaluated_at)) AS eval_run_id,
    e.apphub_application_id,
    e.rubric_id,
    e.rubric_version,
    e.judge_model_snapshot_id,
    e.trace_id,
    COALESCE(e.shadow_of_trace_id, e.case_id, e.trace_id) AS pair_key,
    e.experiment_id,
    e.variant_id,
    e.eval_split,
    e.rule0_pass,
    e.ordinal_score,
    e.binary_pass,
    COALESCE(e.judge_status, 'SCORED') AS judge_status,
    (COALESCE(e.judge_status, 'SCORED') = 'SCORED' AND e.binary_pass IS NOT NULL) AS is_scored,
    e.judge_prompt_sha256,
    e.policy_sha256,
    e.amended_clause_ids,
    e.target_clause_id,
    e.evaluated_at
  FROM `agent_eval.v_eval_verdicts_text_free` AS e
  WHERE NOT COALESCE(e.is_synthetic, FALSE)
),
wt_rows AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    apphub_application_id,
    max_tool_calls,
    sla_latency_ms,
    updated_at,
    effective_from,
    effective_to
  FROM `${WORKLOAD_THRESHOLDS_RELATION}`
),
deduped_results AS (
  SELECT
    n.*,
    COALESCE(wt.max_tool_calls, 8) AS turn_tool_cap
  FROM (
    SELECT *
    FROM normalized_results
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY source_region, apphub_application_id, eval_run_id, pair_key, rubric_id
      ORDER BY evaluated_at DESC, eval_id DESC
    ) = 1
  ) AS n
  LEFT JOIN wt_rows AS wt
    ON n.source_region = wt.source_region
    AND n.apphub_application_id = wt.apphub_application_id
    AND (wt.effective_from IS NULL OR wt.effective_from <= n.evaluated_at)
    AND (wt.effective_to IS NULL OR n.evaluated_at < wt.effective_to)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY n.source_region, n.apphub_application_id, n.eval_run_id, n.pair_key, n.rubric_id
    ORDER BY
      IF(wt.apphub_application_id IS NOT NULL, 0, 1) ASC,
      COALESCE(wt.effective_from, TIMESTAMP '1970-01-01 00:00:00 UTC') DESC,
      wt.updated_at DESC,
      COALESCE(wt.max_tool_calls, -1) DESC,
      wt.sla_latency_ms DESC
  ) = 1
),
run_starts AS (
  SELECT
    source_region,
    apphub_application_id,
    rubric_id,
    eval_run_id,
    MIN(evaluated_at) AS run_started_at
  FROM deduped_results
  GROUP BY source_region, apphub_application_id, rubric_id, eval_run_id
),
run_pairs AS (
  SELECT DISTINCT
    b.source_region,
    b.apphub_application_id,
    b.rubric_id,
    b.eval_run_id AS baseline_run_id,
    c.eval_run_id AS candidate_run_id
  FROM deduped_results AS b
  INNER JOIN run_starts AS bs
    ON b.source_region = bs.source_region
    AND b.apphub_application_id = bs.apphub_application_id
    AND b.rubric_id = bs.rubric_id
    AND b.eval_run_id = bs.eval_run_id
  INNER JOIN deduped_results AS c
    ON b.source_region = c.source_region
    AND b.apphub_application_id = c.apphub_application_id
    AND b.rubric_id = c.rubric_id
    AND b.eval_run_id != c.eval_run_id
    AND (
      b.pair_key = c.pair_key
      OR (b.experiment_id IS NOT NULL AND b.experiment_id = c.experiment_id)
    )
  INNER JOIN run_starts AS cs
    ON c.source_region = cs.source_region
    AND c.apphub_application_id = cs.apphub_application_id
    AND c.rubric_id = cs.rubric_id
    AND c.eval_run_id = cs.eval_run_id
  WHERE b.is_scored
    AND (
      bs.run_started_at < cs.run_started_at
      OR (
        bs.run_started_at = cs.run_started_at
        AND b.eval_run_id < c.eval_run_id
      )
    )
),
waterfall_trace_agg AS (
  SELECT
    source_region,
    trace_id,
    SUM(IF(finops_traffic_type != 'autorater_judge', COALESCE(input_tokens, 0), 0)) AS agent_input_tokens,
    SUM(IF(finops_traffic_type != 'autorater_judge', COALESCE(output_tokens, 0), 0)) AS agent_output_tokens,
    SUM(IF(finops_traffic_type != 'autorater_judge', COALESCE(thinking_tokens, 0), 0)) AS agent_thinking_tokens,
    SUM(
      IF(
        finops_traffic_type != 'autorater_judge',
        COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0) + COALESCE(thinking_tokens, 0),
        0
      )
    ) AS agent_total_tokens,
    IF(COUNTIF(span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(span_cost_usd)) AS span_cost_usd,
    SUM(COALESCE(caller_retry_count, 0)) AS caller_retry_count,
    LOGICAL_OR(COALESCE(is_long_context_cliff, FALSE)) AS hit_long_context_cliff,
    MAX(skill_sha256) AS skill_sha256,
    MAX(tool_definitions_sha256) AS tool_definitions_sha256
  FROM `agent_eval.v_trace_waterfall`
  GROUP BY source_region, trace_id
),
step3_trace_eval_agg AS (
  SELECT
    ${STEP3_TRACES_SOURCE_REGION_EXPR} AS source_region,
    trace_id,
    MAX(COALESCE(repeated_tool_call_count, 0)) AS repeated_tool_call_count,
    MAX(context_layer_sha256) AS context_layer_sha256
  FROM `${STEP3_TRACES_RELATION}`
  GROUP BY 1, 2
)
SELECT
  base.source_region,
  base.apphub_application_id,
  base.rubric_id,
  rp.baseline_run_id,
  rp.candidate_run_id,
  base.trace_id,
  cand.trace_id AS candidate_trace_id,
  base.pair_key,
  COALESCE(cand.experiment_id, base.experiment_id) AS experiment_id,
  cand.variant_id AS candidate_variant_id,
  COALESCE(cand.eval_split, base.eval_split) AS eval_split,
  COALESCE(cand.target_clause_id, base.target_clause_id) AS target_clause_id,
  base.policy_sha256 AS baseline_policy_sha256,
  cand.policy_sha256 AS candidate_policy_sha256,
  (cand.trace_id IS NOT NULL AND base.policy_sha256 IS DISTINCT FROM cand.policy_sha256) AS policy_changed,
  cand.amended_clause_ids,
  (
    cand.trace_id IS NOT NULL
    AND (base.policy_sha256 IS DISTINCT FROM cand.policy_sha256)
    AND COALESCE(cand.target_clause_id, base.target_clause_id) IS NOT NULL
    AND STRPOS(
      CONCAT(',', REPLACE(COALESCE(cand.amended_clause_ids, ''), ' ', ''), ','),
      CONCAT(',', COALESCE(cand.target_clause_id, base.target_clause_id), ',')
    ) > 0
  ) AS is_clause_amended,
  base.ordinal_score AS baseline_score,
  IF(COALESCE(cand.is_scored, FALSE), cand.ordinal_score, CAST(NULL AS INT64)) AS candidate_score,
  base.rule0_pass AS baseline_rule0_pass,
  cand.rule0_pass AS candidate_rule0_pass,
  base.binary_pass AS baseline_pass,
  IF(COALESCE(cand.is_scored, FALSE), cand.binary_pass, CAST(NULL AS BOOL)) AS candidate_pass,
  cand.judge_status AS candidate_judge_status,
  (cand.trace_id IS NULL OR NOT COALESCE(cand.is_scored, FALSE)) AS candidate_missing_or_unscored,
  (base.binary_pass AND COALESCE(cand.is_scored, FALSE) AND NOT cand.binary_pass) AS is_negative_flip,
  (
    base.binary_pass
    AND COALESCE(cand.is_scored, FALSE)
    AND NOT cand.binary_pass
    AND NOT (
      (base.policy_sha256 IS DISTINCT FROM cand.policy_sha256)
      AND COALESCE(cand.target_clause_id, base.target_clause_id) IS NOT NULL
      AND STRPOS(
        CONCAT(',', REPLACE(COALESCE(cand.amended_clause_ids, ''), ' ', ''), ','),
        CONCAT(',', COALESCE(cand.target_clause_id, base.target_clause_id), ',')
      ) > 0
    )
  ) AS is_unamended_negative_flip,
  (NOT base.binary_pass AND COALESCE(cand.is_scored, FALSE) AND cand.binary_pass) AS is_positive_flip,
  (cand_wf.trace_id IS NOT NULL) AS candidate_has_waterfall,
  COALESCE(cand_wf.agent_input_tokens, 0) AS agent_input_tokens,
  COALESCE(cand_wf.agent_output_tokens, 0) AS agent_output_tokens,
  COALESCE(cand_wf.agent_thinking_tokens, 0) AS agent_thinking_tokens,
  COALESCE(cand_wf.agent_total_tokens, 0) AS agent_total_tokens,
  cand_wf.span_cost_usd AS span_cost_usd,
  COALESCE(cand_te.repeated_tool_call_count, 0) AS repeated_tool_call_count,
  COALESCE(cand_wf.caller_retry_count, 0) AS caller_retry_count,
  COALESCE(cand_wf.hit_long_context_cliff, FALSE) AS hit_long_context_cliff,
  (base_wf.trace_id IS NOT NULL) AS baseline_has_waterfall,
  COALESCE(base_wf.agent_total_tokens, 0) AS baseline_agent_total_tokens,
  base_wf.span_cost_usd AS baseline_span_cost_usd,
  COALESCE(base_te.repeated_tool_call_count, 0) AS baseline_repeated_tool_call_count,
  COALESCE(base_wf.caller_retry_count, 0) AS baseline_caller_retry_count,
  COALESCE(base_wf.hit_long_context_cliff, FALSE) AS baseline_hit_long_context_cliff,
  IF(
    base_wf.span_cost_usd IS NOT NULL AND cand_wf.span_cost_usd IS NOT NULL,
    cand_wf.span_cost_usd - base_wf.span_cost_usd,
    CAST(NULL AS FLOAT64)
  ) AS span_cost_delta_usd,
  IF(
    cand.trace_id IS NOT NULL AND base_wf.trace_id IS NOT NULL AND cand_wf.trace_id IS NOT NULL,
    cand_wf.caller_retry_count - base_wf.caller_retry_count,
    CAST(NULL AS INT64)
  ) AS caller_retry_delta,
  IF(
    cand.trace_id IS NOT NULL AND base_te.trace_id IS NOT NULL AND cand_te.trace_id IS NOT NULL,
    cand_te.repeated_tool_call_count - base_te.repeated_tool_call_count,
    CAST(NULL AS INT64)
  ) AS repeated_tool_call_delta,
  base_wf.skill_sha256 AS baseline_skill_sha256,
  cand_wf.skill_sha256 AS candidate_skill_sha256,
  base_wf.tool_definitions_sha256 AS baseline_tool_definitions_sha256,
  cand_wf.tool_definitions_sha256 AS candidate_tool_definitions_sha256,
  base_te.context_layer_sha256 AS baseline_context_layer_sha256,
  cand_te.context_layer_sha256 AS candidate_context_layer_sha256,
  base.turn_tool_cap AS baseline_turn_tool_cap,
  cand.turn_tool_cap AS candidate_turn_tool_cap,
  (cand.trace_id IS NOT NULL AND base_te.context_layer_sha256 IS DISTINCT FROM cand_te.context_layer_sha256) AS context_drift_detected,
  (
    cand.trace_id IS NOT NULL
    AND base_wf.trace_id IS NOT NULL
    AND cand_wf.trace_id IS NOT NULL
    AND base_te.trace_id IS NOT NULL
    AND cand_te.trace_id IS NOT NULL
    AND base_wf.skill_sha256 IS NOT DISTINCT FROM cand_wf.skill_sha256
    AND base_wf.tool_definitions_sha256 IS NOT DISTINCT FROM cand_wf.tool_definitions_sha256
    AND base_te.context_layer_sha256 IS NOT DISTINCT FROM cand_te.context_layer_sha256
    AND base.judge_prompt_sha256 IS NOT DISTINCT FROM cand.judge_prompt_sha256
    AND base.turn_tool_cap = cand.turn_tool_cap
  ) AS scaffold_parity_ok,
  base.rubric_version AS baseline_rubric_version,
  cand.rubric_version AS candidate_rubric_version,
  base.judge_model_snapshot_id AS baseline_judge_model_snapshot_id,
  cand.judge_model_snapshot_id AS candidate_judge_model_snapshot_id,
  base.judge_prompt_sha256 AS baseline_judge_prompt_sha256,
  cand.judge_prompt_sha256 AS candidate_judge_prompt_sha256
FROM run_pairs AS rp
INNER JOIN deduped_results AS base
  ON base.source_region = rp.source_region
  AND base.apphub_application_id = rp.apphub_application_id
  AND base.rubric_id = rp.rubric_id
  AND base.eval_run_id = rp.baseline_run_id
  AND base.is_scored
LEFT JOIN deduped_results AS cand
  ON cand.source_region = rp.source_region
  AND cand.apphub_application_id = rp.apphub_application_id
  AND cand.rubric_id = rp.rubric_id
  AND cand.eval_run_id = rp.candidate_run_id
  AND cand.pair_key = base.pair_key
LEFT JOIN waterfall_trace_agg AS base_wf
  ON base_wf.source_region = base.source_region
  AND base_wf.trace_id = base.trace_id
LEFT JOIN step3_trace_eval_agg AS base_te
  ON base_te.source_region = base.source_region
  AND base_te.trace_id = base.trace_id
LEFT JOIN waterfall_trace_agg AS cand_wf
  ON cand_wf.source_region = cand.source_region
  AND cand_wf.trace_id = cand.trace_id
LEFT JOIN step3_trace_eval_agg AS cand_te
  ON cand_te.source_region = cand.source_region
  AND cand_te.trace_id = cand.trace_id;
