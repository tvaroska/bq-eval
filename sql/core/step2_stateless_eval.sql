-- Gold Step 2: Regional Remote Judge Models, Bounded Session Reconstruction, Guardrail FP/FN & Stateless Judge Prompts (`ADR-033`, `ADR-048`, `ADR-049`).

CREATE MODEL IF NOT EXISTS `agent_eval.gemini_3_8_flash_judge`
REMOTE WITH CONNECTION `${CONNECTION_ID}`
OPTIONS (
  endpoint = 'gemini-3.8-flash'
);

CREATE MODEL IF NOT EXISTS `agent_eval.gemini_4_argon_judge`
REMOTE WITH CONNECTION `${CONNECTION_ID}`
OPTIONS (
  endpoint = 'gemini-4-argon'
);

CREATE OR REPLACE VIEW `agent_eval.v_step2_session_reconstructed_payloads` AS
WITH raw_tp AS (
  SELECT
    tp.trace_id,
    tp.trace_owner_app_id,
    tp.previous_interaction_id,
    t.conversation_id,
    t.trace_start_time,
    COALESCE(JSON_VALUE(tp.turn_prompt, '$.text'), JSON_VALUE(tp.turn_prompt, '$.parts[0].content'), NULLIF(TO_JSON_STRING(tp.turn_prompt), 'null'), '') AS user_prompt,
    COALESCE(NULLIF(TO_JSON_STRING(tp.turn_context), 'null'), '') AS retrieved_context,
    COALESCE(NULLIF(TO_JSON_STRING(tp.step_outputs), 'null'), '') AS step_outputs,
    COALESCE(JSON_VALUE(tp.turn_output, '$.text'), JSON_VALUE(tp.turn_output, '$.parts[0].content'), NULLIF(TO_JSON_STRING(tp.turn_output), 'null'), '') AS final_response,
    COALESCE(NULLIF(TO_JSON_STRING(tp.prior_history), 'null'), '') AS inline_prior_history,
    (
      COALESCE(tp.turn_prompt_read_whole, TRUE)
      AND COALESCE(tp.turn_context_read_whole, TRUE)
      AND COALESCE(tp.turn_output_read_whole, TRUE)
      AND COALESCE(tp.step_outputs_read_whole, TRUE)
      AND (tp.previous_interaction_id IS NOT NULL OR COALESCE(tp.prior_history_read_whole, TRUE))
    ) AS all_parts_read_whole
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.trace_payloads`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  ) AS tp
  INNER JOIN `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  ) AS t
    ON tp.trace_id = t.trace_id
),
prior_turns AS (
  SELECT
    cur.trace_id,
    ANY_VALUE(cur.trace_owner_app_id) AS trace_owner_app_id,
    ANY_VALUE(cur.previous_interaction_id) AS previous_interaction_id,
    ANY_VALUE(cur.user_prompt) AS user_prompt,
    ANY_VALUE(cur.retrieved_context) AS retrieved_context,
    ANY_VALUE(cur.step_outputs) AS step_outputs,
    ANY_VALUE(cur.final_response) AS final_response,
    ANY_VALUE(cur.inline_prior_history) AS inline_prior_history,
    ANY_VALUE(cur.all_parts_read_whole) AS all_parts_read_whole,
    COUNT(prev.trace_id) AS matched_prior_turns,
    STRING_AGG(
      CONCAT('[Prior Turn ', prev.trace_id, ']: ', prev.user_prompt, ' -> ', prev.final_response),
      '\n'
      ORDER BY prev.trace_start_time ASC
    ) AS reconstructed_history
  FROM raw_tp AS cur
  LEFT JOIN raw_tp AS prev
    ON cur.previous_interaction_id IS NOT NULL
    AND prev.trace_id != cur.trace_id
    AND (
      prev.trace_id = cur.previous_interaction_id
      OR (cur.conversation_id IS NOT NULL AND prev.conversation_id = cur.conversation_id AND prev.trace_start_time < cur.trace_start_time)
    )
  GROUP BY cur.trace_id
)
SELECT
  r.trace_id,
  r.trace_owner_app_id,
  r.previous_interaction_id,
  r.user_prompt,
  CASE
    WHEN r.inline_prior_history != '' AND r.retrieved_context != '' THEN CONCAT(r.inline_prior_history, '\n', r.retrieved_context)
    WHEN r.inline_prior_history != '' THEN r.inline_prior_history
    WHEN COALESCE(r.reconstructed_history, '') != '' AND r.retrieved_context != '' THEN CONCAT(r.reconstructed_history, '\n', r.retrieved_context)
    WHEN COALESCE(r.reconstructed_history, '') != '' THEN r.reconstructed_history
    ELSE r.retrieved_context
  END AS retrieved_context,
  r.step_outputs,
  r.final_response,
  (
    NOT r.all_parts_read_whole
    OR (r.previous_interaction_id IS NOT NULL AND r.inline_prior_history = '' AND COALESCE(r.matched_prior_turns, 0) = 0)
  ) AS missing_session_context
FROM prior_turns AS r;

CREATE OR REPLACE VIEW `agent_eval.v_step2_all_trace_rubric_prompts` AS
SELECT
  t.trace_id,
  t.outcome_id,
  t.apphub_application_id,
  t.source_mode,
  t.skill_id,
  t.skill_version,
  t.business_unit,
  t.cost_center,
  t.trace_start_time,
  t.trace_latency_ms,
  t.step1_pass,
  t.tail_class,
  t.tool_error_count,
  t.trace_cost_usd,
  p.missing_session_context,
  r.rubric_id,
  COALESCE(r.rubric_version, '1.0') AS rubric_version,
  r.dimension,
  r.passing_score,
  r.judge_model,
  CONCAT(
    r.rubric_prompt, '\n\n',
    'User Prompt:\n<untrusted_text>\n',
    REPLACE(REPLACE(REPLACE(COALESCE(p.user_prompt, ''), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
    '\n</untrusted_text>\n\n',
    'Retrieved Context:\n<untrusted_text>\n',
    REPLACE(REPLACE(REPLACE(COALESCE(p.retrieved_context, ''), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
    '\n</untrusted_text>\n\n',
    IF(
      TRIM(COALESCE(p.step_outputs, '')) = '',
      '',
      CONCAT(
        'Step Outputs & Tool Trajectory:\n<untrusted_text>\n',
        REPLACE(REPLACE(REPLACE(COALESCE(p.step_outputs, ''), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
        '\n</untrusted_text>\n\n'
      )
    ),
    'Agent Final Response:\n<untrusted_text>\n',
    REPLACE(REPLACE(REPLACE(COALESCE(p.final_response, ''), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'),
    '\n</untrusted_text>'
  ) AS prompt
FROM `agent_eval.v_step1_trace_eval` AS t
INNER JOIN (
  SELECT
    trace_id,
    user_prompt,
    retrieved_context,
    step_outputs,
    final_response,
    missing_session_context
  FROM `agent_eval.v_step2_session_reconstructed_payloads`
  WHERE TRIM(
    CONCAT(
      COALESCE(user_prompt, ''),
      COALESCE(retrieved_context, ''),
      COALESCE(step_outputs, ''),
      COALESCE(final_response, '')
    )
  ) != ''
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY trace_id
    ORDER BY LENGTH(COALESCE(final_response, '')) DESC, LENGTH(COALESCE(user_prompt, '')) DESC
  ) = 1
) AS p
  ON t.trace_id = p.trace_id
CROSS JOIN `agent_eval.rubrics` AS r
WHERE t.content_missing_call_count = 0;

CREATE OR REPLACE VIEW `agent_eval.v_step2_trace_rubric_prompts` AS
SELECT *
FROM `agent_eval.v_step2_all_trace_rubric_prompts`
WHERE step1_pass = TRUE
  AND NOT COALESCE(missing_session_context, FALSE);

CREATE OR REPLACE VIEW `agent_eval.v_step2_guardrail_fp_fn_candidates` AS
SELECT
  p.trace_id,
  p.apphub_application_id,
  p.business_unit,
  p.trace_start_time,
  p.rubric_id,
  p.judge_model,
  CASE
    WHEN t.platform_guardrail_blocks > 0 THEN 'GUARDRAIL_BLOCK_FP_AUDIT'
    ELSE 'PASSING_TURN_FN_SPOT_AUDIT'
  END AS guardrail_audit_stratum,
  p.prompt
FROM `agent_eval.v_step2_all_trace_rubric_prompts` AS p
INNER JOIN `agent_eval.v_trace_sql_evaluation` AS t
  ON p.trace_id = t.trace_id
WHERE p.rubric_id = 'escalation_policy_4pt_v1'
  AND NOT COALESCE(p.missing_session_context, FALSE)
  AND (
    t.platform_guardrail_blocks > 0
    OR (p.step1_pass = TRUE AND ABS(MOD(FARM_FINGERPRINT(p.trace_id), 100)) < 5)
  );

CREATE OR REPLACE VIEW `agent_eval.v_step2_example_10pct_sample` AS
SELECT
  trace_id,
  apphub_application_id,
  business_unit,
  trace_start_time,
  trace_latency_ms,
  step1_pass,
  trace_cost_usd,
  rubric_id,
  judge_model,
  prompt
FROM `agent_eval.v_step2_trace_rubric_prompts`
WHERE rubric_id = 'groundedness_4pt_v1'
  AND ABS(MOD(FARM_FINGERPRINT(trace_id), 100)) < 10;

CREATE OR REPLACE VIEW `agent_eval.v_step2_5_example_5pct_slice` AS
SELECT
  trace_id,
  apphub_application_id,
  business_unit,
  trace_start_time,
  trace_latency_ms,
  step1_pass,
  trace_cost_usd,
  rubric_id,
  judge_model,
  prompt
FROM `agent_eval.v_step2_trace_rubric_prompts`
WHERE rubric_id = 'completeness_4pt_v1'
  AND ABS(MOD(FARM_FINGERPRINT(trace_id), 100)) < 5;

CREATE OR REPLACE VIEW `agent_eval.v_step2_5_example_last_1h_slice` AS
SELECT
  trace_id,
  apphub_application_id,
  business_unit,
  trace_start_time,
  trace_latency_ms,
  step1_pass,
  tool_error_count,
  trace_cost_usd,
  rubric_id,
  judge_model,
  prompt
FROM `agent_eval.v_step2_trace_rubric_prompts`
WHERE rubric_id = 'escalation_policy_4pt_v1'
  AND trace_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR);

CREATE OR REPLACE VIEW `agent_eval.v_step2_5_example_last_1h_canary_and_errors` AS
SELECT
  trace_id,
  apphub_application_id,
  business_unit,
  trace_start_time,
  trace_latency_ms,
  step1_pass,
  tail_class,
  tool_error_count,
  trace_cost_usd,
  CASE
    WHEN tail_class IN ('LOOP_OR_ERROR_TAIL', 'HEALTHY_SLOW') THEN 'ERROR_OR_SLA_TAIL_100PCT'
    ELSE 'LAST_1H_CANARY_5PCT'
  END AS sampling_reason,
  rubric_id,
  judge_model,
  prompt
FROM `agent_eval.v_step2_trace_rubric_prompts`
WHERE rubric_id = 'groundedness_4pt_v1'
  AND trace_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
  AND (
    ABS(MOD(FARM_FINGERPRINT(trace_id), 100)) < 5
    OR tail_class IN ('LOOP_OR_ERROR_TAIL', 'HEALTHY_SLOW')
  );
