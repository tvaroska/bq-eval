-- Gold Step-1 Cost per Outcome, Enterprise CPVO, and Live Summary Adapter Views (`ADR-033`, `ADR-048`, `ADR-049`, `ADR-054`).
-- Calibrated summary math lives in the single shared `sql/core/gold_calibrated_summary.sql` body.

CREATE OR REPLACE VIEW `agent_eval.v_step1_cost_per_outcome` AS
SELECT
  apphub_application_id,
  business_unit,
  cost_center,
  COUNT(*) AS total_traces,
  COUNTIF(rule0_pass) AS step1_passing_traces,
  AVG(IF(rule0_pass, 1.0, 0.0)) AS step1_pass_rate,
  AVG(IF(tool_error_count = 0, 1.0, 0.0)) AS tool_success_rate,
  APPROX_QUANTILES(trace_latency_ms, 100)[OFFSET(95)] AS p95_latency_ms,
  COALESCE(AVG(cache_hit_ratio), 0.0) AS avg_cache_hit_ratio,
  SUM(unpriced_spans) AS unpriced_spans,
  IF(SUM(unpriced_spans) > 0, NULL, SUM(trace_span_cost_usd)) AS total_cost_usd,
  IF(SUM(unpriced_spans) > 0, NULL, SAFE_DIVIDE(SUM(trace_span_cost_usd), COUNT(*))) AS cost_per_trace_usd,
  IF(SUM(unpriced_spans) > 0, NULL, SAFE_DIVIDE(SUM(trace_span_cost_usd), NULLIF(COUNTIF(rule0_pass), 0))) AS step1_cost_per_outcome_usd
FROM `agent_eval.v_trace_sql_evaluation`
GROUP BY 1, 2, 3;

CREATE OR REPLACE VIEW `agent_eval.v_enterprise_cost_per_verified_outcome` AS
WITH jo AS (
  SELECT
    outcome_id,
    LOGICAL_AND(IF(s2, binary_pass, NULL)) AS s2_ok,
    COUNTIF(jc IS NULL) AS uj_c,
    SUM(jc) AS ej_u
  FROM `agent_eval.v_eval_verdict_priced`
  WHERE outcome_id IS NOT NULL
  GROUP BY 1
),
jt AS (
  SELECT
    trace_id,
    LOGICAL_AND(IF(s2, binary_pass, NULL)) AS s2_ok,
    COUNTIF(jc IS NULL) AS uj_c,
    SUM(jc) AS ej_u
  FROM `agent_eval.v_eval_verdict_priced`
  WHERE outcome_id IS NULL
  GROUP BY 1
),
ols AS (
  SELECT
    primary_outcome_id,
    linked_outcome_id,
    SAFE_DIVIDE(1.0, COUNT(*) OVER (PARTITION BY primary_outcome_id)) AS lsh
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
),
wft AS (
  SELECT
    w0.*,
    ROW_NUMBER() OVER (
      PARTITION BY w0.trace_id, COALESCE(w0.service_name, 'agent-service')
      ORDER BY CASE w0.ok WHEN 'S' THEN 0 WHEN 'I' THEN 1 ELSE 2 END, IF(w0.parent_span_id IS NULL, 0, 1), w0.start_time, w0.span_id
    ) AS srn,
    ROW_NUMBER() OVER (
      PARTITION BY w0.outcome_id
      ORDER BY IF(NOT w0.icp AND w0.ok IN ('S', 'I'), 0, 1), w0.start_time, w0.span_id
    ) AS orn,
    ROW_NUMBER() OVER (PARTITION BY w0.outcome_id, w0.trace_id ORDER BY w0.start_time, w0.span_id) AS trn,
    (MIN(w0.outcome_id) OVER (PARTITION BY w0.trace_id) = MAX(w0.outcome_id) OVER (PARTITION BY w0.trace_id)) AS o1,
    MAX(CASE WHEN NOT w0.icp AND w0.ok IN ('S', 'I') AND w0.pst >= 0.0 THEN w0.pst END) OVER (PARTITION BY w0.outcome_id) AS pest
  FROM (
    SELECT
      w.*,
      wp.storage_usd_per_outcome AS pst,
      COALESCE(wp.is_external_counterparty, FALSE) AS icp,
      CASE UPPER(TRIM(COALESCE(w.otel_span_kind, 'INTERNAL')))
        WHEN '1' THEN 'I'
        WHEN 'INTERNAL' THEN 'I'
        WHEN 'SPAN_KIND_INTERNAL' THEN 'I'
        WHEN '2' THEN 'S'
        WHEN 'SERVER' THEN 'S'
        WHEN 'SPAN_KIND_SERVER' THEN 'S'
        ELSE 'O'
      END AS ok
    FROM `agent_eval.v_trace_waterfall` AS w
    LEFT JOIN `agent_eval.workload_thresholds` AS wp
      ON COALESCE(w.outcome_owner, w.apphub_application_id) = wp.apphub_application_id
    WHERE w.outcome_id IS NOT NULL
  ) AS w0
),
ew AS (
  SELECT
    COALESCE(ols.linked_outcome_id, w.outcome_id) AS eoid,
    (ols.linked_outcome_id IS NULL) AS dl,
    COALESCE(ols.lsh, 1.0) AS csh,
    w.*,
    IF(
      NOT w.icp,
      (
        IF(w.ok IN ('S', 'I') AND w.srn = 1, (w.latency_ms / 1000.0) * 0.000053, 0.0)
        + GREATEST(0.0, COALESCE(w.sandbox_cpu_sec, 0.0)) * 0.000024
        + GREATEST(0.0, COALESCE(w.sandbox_mem_gb_sec, 0.0)) * 0.0000025
      ) * COALESCE(ols.lsh, 1.0),
      0.0
    ) AS cu,
    IF(NOT w.icp AND w.ok IN ('S', 'I') AND w.orn = 1, COALESCE(w.pest, 0.000020) * COALESCE(ols.lsh, 1.0), 0.0) AS su,
    IF(NOT w.icp AND w.ok IN ('S', 'I') AND w.orn = 1, COALESCE(ols.lsh, 1.0), 0.0) AS ssh,
    (NOT w.icp AND w.ok IN ('S', 'I') AND w.orn = 1 AND w.pest IS NOT NULL) AS hes
  FROM wft AS w
  LEFT JOIN ols ON w.outcome_id = ols.primary_outcome_id
),
os0 AS (
  SELECT
    w.eoid AS oid,
    COALESCE(o.outcome_owner, w.outcome_owner, w.apphub_application_id, 'unregistered_app') AS aid,
    COALESCE(w.source_mode, o.source_mode, 'UNSPECIFIED') AS sm,
    w.agent_name AS an,
    COALESCE(o.outcome_status, 'open') AS ost,
    (
      LOGICAL_AND(COALESCE(o.outcome_status, 'open') = 'succeeded' AND COALESCE(o.is_verified, FALSE) AND COALESCE(jo.s2_ok, TRUE))
      AND COALESCE(LOGICAL_AND(IF(w.dl AND w.o1, jt.s2_ok, NULL)), TRUE)
    ) AS g_ok,
    COUNT(DISTINCT w.trace_id) AS tc,
    COUNT(*) AS sc,
    SUM(CAST(ROUND(w.input_tokens * w.csh) AS INT64)) AS in_t,
    SUM(CAST(ROUND(w.output_tokens * w.csh) AS INT64)) AS ou_t,
    SUM(CAST(ROUND(w.thinking_tokens * w.csh) AS INT64)) AS th_t,
    COUNTIF(w.span_cost_usd IS NULL) + COALESCE(MAX(jo.uj_c), 0) + SUM(IF(w.dl AND w.o1 AND w.trn = 1, COALESCE(jt.uj_c, 0), 0)) AS unp,
    IF(COUNTIF(w.finops_traffic_type != 'autorater_judge' AND w.span_cost_usd IS NULL) > 0, NULL, SUM(IF(w.finops_traffic_type != 'autorater_judge', w.span_cost_usd * w.csh, 0.0))) AS m_u,
    IF(COUNTIF(w.finops_traffic_type = 'autorater_judge' AND w.span_cost_usd IS NULL) > 0, NULL, SUM(IF(w.finops_traffic_type = 'autorater_judge', w.span_cost_usd * w.csh, 0.0))) AS sj_u,
    COALESCE(MAX(jo.ej_u), 0.0) AS ejo_u,
    SUM(IF(w.dl AND w.o1 AND w.trn = 1, COALESCE(jt.ej_u, 0.0), 0.0)) AS ejt_u,
    MAX(wt.storage_usd_per_outcome) AS ast,
    SUM(w.cu) AS scu,
    SUM(w.su) AS ssu,
    SUM(w.ssh) AS sssh,
    LOGICAL_OR(w.hes) AS shes
  FROM ew AS w
  LEFT JOIN `agent_eval.v_outcomes` AS o ON w.eoid = o.outcome_id
  LEFT JOIN jo ON w.eoid = jo.outcome_id
  LEFT JOIN jt ON w.dl AND w.trace_id = jt.trace_id
  LEFT JOIN `agent_eval.workload_thresholds` AS wt
    ON COALESCE(o.outcome_owner, w.outcome_owner, w.apphub_application_id, 'unregistered_app') = wt.apphub_application_id
  WHERE NOT COALESCE(wt.is_external_counterparty, FALSE)
  GROUP BY 1, 2, 3, 4, 5
),
wos AS (
  SELECT
    os.*,
    (MIN(IF(os.g_ok, 1, 0)) OVER (PARTITION BY os.oid) = 1) AS is_v,
    (os.ejo_u + SUM(os.ejt_u) OVER (PARTITION BY os.oid)) AS oj_u,
    SUM(os.sc) OVER (PARTITION BY os.oid) AS out_sp,
    SUM(os.sc) OVER (PARTITION BY os.aid) AS app_sp,
    SUM(COALESCE(os.sj_u, 0.0)) OVER (PARTITION BY os.oid) AS out_sj,
    SUM(os.scu) OVER (PARTITION BY os.oid) AS out_cu,
    SUM(os.ssu) OVER (PARTITION BY os.oid) AS out_su,
    SUM(os.sssh) OVER (PARTITION BY os.oid) AS out_ssh,
    MAX(IF(os.shes, 1, 0)) OVER (PARTITION BY os.oid) = 1 AS out_es
  FROM os0 AS os
),
aos AS (
  SELECT
    os.*,
    os.sj_u + GREATEST(0.0, os.oj_u - os.out_sj) * COALESCE(SAFE_DIVIDE(os.sc, os.out_sp), 0.0) AS j_u,
    (os.out_cu + IF(os.out_es, os.out_su, COALESCE(os.ast * NULLIF(os.out_ssh, 0.0), NULLIF(os.out_su, 0.0), 0.0)))
      * COALESCE(SAFE_DIVIDE(os.sc, os.out_sp), 0.0) AS inf_u,
    COALESCE(qc.bq_query_cost_usd, 0.0) * COALESCE(SAFE_DIVIDE(os.sc, os.app_sp), 0.0) AS bq_u
  FROM wos AS os
  LEFT JOIN `agent_eval.v_bq_query_cost_attribution` AS qc ON os.aid = qc.apphub_application_id
)
SELECT
  os.aid AS apphub_application_id,
  os.sm AS source_mode,
  os.an AS agent_name,
  COUNT(DISTINCT os.oid) AS total_outcomes,
  COUNT(DISTINCT IF(os.is_v, os.oid, NULL)) AS verified_outcomes,
  COUNT(DISTINCT IF(NOT os.is_v, os.oid, NULL)) AS unverified_or_failed_outcomes,
  SUM(os.tc) AS total_traces,
  SUM(os.in_t) AS total_input_tokens,
  SUM(os.ou_t) AS total_output_tokens,
  SUM(os.th_t) AS total_thinking_tokens,
  SUM(os.unp) AS unpriced_spans,
  IF(SUM(os.unp) > 0, NULL, SUM(os.m_u)) AS measured_model_cost_usd,
  IF(SUM(os.unp) > 0, NULL, SUM(os.j_u)) AS measured_judge_cost_usd,
  SUM(os.inf_u) AS estimated_infra_cost_usd,
  SUM(os.bq_u) AS bq_query_cost_usd,
  IF(SUM(os.unp) > 0, NULL, SUM(os.m_u + os.j_u)) AS total_ai_cost_usd,
  IF(SUM(os.unp) > 0, NULL, SUM(os.m_u + os.j_u + os.inf_u + os.bq_u)) AS total_cost_with_infra_usd,
  IF(SUM(os.unp) > 0, NULL, SAFE_DIVIDE(SUM(os.m_u + os.j_u), NULLIF(COUNT(DISTINCT IF(os.is_v, os.oid, NULL)), 0))) AS cost_per_verified_outcome_ai_usd,
  IF(SUM(os.unp) > 0, NULL, SAFE_DIVIDE(SUM(os.m_u + os.j_u + os.inf_u + os.bq_u), NULLIF(COUNT(DISTINCT IF(os.is_v, os.oid, NULL)), 0))) AS cost_per_verified_outcome_usd
FROM aos AS os
GROUP BY 1, 2, 3;

-- Live trace-eval adapter projecting `v_trace_sql_evaluation` + `trace_payloads` into the shared summary input shape.
CREATE OR REPLACE VIEW `agent_eval.v_live_summary_trace_eval` AS
WITH tpw AS (
  SELECT
    trace_id,
    previous_interaction_id AS tpp,
    COALESCE(TO_JSON_STRING(prior_history), '') IN ('', 'null') AS eh,
    NOT (
      COALESCE(turn_prompt_read_whole, TRUE)
      AND COALESCE(turn_context_read_whole, TRUE)
      AND COALESCE(turn_output_read_whole, TRUE)
      AND COALESCE(step_outputs_read_whole, TRUE)
      AND (previous_interaction_id IS NOT NULL OR COALESCE(prior_history_read_whole, TRUE))
    ) AS badp
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.trace_payloads`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
),
base AS (
  SELECT
    te.*,
    (tp.trace_id IS NOT NULL) AS htp,
    COALESCE(tp.tpp, te.previous_interaction_id) AS eff_prev_id,
    (ptp.trace_id IS NOT NULL) AS ptm,
    COALESCE(tp.eh, TRUE) AS eh,
    COALESCE(tp.badp, FALSE) AS badp
  FROM `agent_eval.v_trace_sql_evaluation` AS te
  LEFT JOIN tpw AS tp ON te.trace_id = tp.trace_id
  LEFT JOIN (SELECT DISTINCT trace_id FROM tpw) AS ptp
    ON COALESCE(tp.tpp, te.previous_interaction_id) IS NOT NULL
    AND COALESCE(tp.tpp, te.previous_interaction_id) != te.trace_id
    AND ptp.trace_id = COALESCE(tp.tpp, te.previous_interaction_id)
),
with_conv AS (
  SELECT
    b.*,
    MIN(IF(b.htp, b.trace_start_time, NULL)) OVER (PARTITION BY b.conversation_id) AS cmts
  FROM base AS b
)
SELECT
  w.trace_id,
  w.apphub_application_id,
  w.business_unit,
  w.effective_risk_tier,
  w.risk_tier,
  w.outcome_id,
  w.outcome_owner,
  w.conversation_id,
  w.eff_prev_id AS previous_interaction_id,
  w.trace_start_time,
  w.trace_end_time,
  w.trace_latency_ms,
  w.span_count,
  w.model_call_count,
  w.tool_call_count,
  w.tool_error_count,
  w.http_429_count,
  w.content_missing_call_count,
  w.platform_guardrail_blocks,
  w.rule0_pass,
  w.is_loop_or_error_tail,
  w.is_healthy_slow_tail,
  w.primary_traffic_type,
  w.weighted_burndown_tokens,
  w.production_inference_usd,
  w.conflict_escalation_usd,
  w.agent_gym_eval_usd,
  w.span_autorater_judge_usd,
  w.optimize_usd,
  w.unclassified_usd,
  w.unpriced_spans,
  w.trace_span_cost_usd,
  w.sampling_mode,
  w.sampling_probability,
  w.scaled_trace_weight,
  w.cache_hit_ratio,
  w.htp AS has_trace_payload,
  w.eh AS empty_prior_history,
  w.badp AS payload_read_incomplete,
  COALESCE(w.ptm OR (w.conversation_id IS NOT NULL AND w.cmts < w.trace_start_time), FALSE) AS prior_turn_matched
FROM with_conv AS w;

-- Live app-level outcome rollup adapter feeding `gold_calibrated_summary.sql` with M:N `outcome_links` splits.
CREATE OR REPLACE VIEW `agent_eval.v_live_summary_app_outcomes` AS
WITH jo AS (
  SELECT
    outcome_id,
    LOGICAL_AND(IF(s2, binary_pass, NULL)) AS s2_ok,
    COUNTIF(jc IS NULL) AS uj_c,
    SUM(jc) AS ej_u
  FROM `agent_eval.v_eval_verdict_priced`
  WHERE outcome_id IS NOT NULL
  GROUP BY 1
),
jt AS (
  SELECT
    trace_id,
    LOGICAL_AND(IF(s2, binary_pass, NULL)) AS s2_ok,
    COUNTIF(jc IS NULL) AS uj_c,
    SUM(jc) AS ej_u
  FROM `agent_eval.v_eval_verdict_priced`
  WHERE outcome_id IS NULL
  GROUP BY 1
),
ro AS (
  SELECT *
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
  QUALIFY ROW_NUMBER() OVER (PARTITION BY outcome_id ORDER BY is_closed DESC, close_time DESC) = 1
),
oe AS (
  SELECT
    outcome_id,
    LOGICAL_AND(
      JSON_VALUE(labels, '$.evaluation_score_label') IS NULL
      OR LOWER(JSON_VALUE(labels, '$.evaluation_score_label')) IN ('true', 'verified', 'pass')
    ) AS eok
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
  WHERE outcome_id IS NOT NULL AND event_type IN ('outcome.closed', 'gen_ai.evaluation.result')
  GROUP BY 1
),
ols AS (
  SELECT
    primary_outcome_id,
    linked_outcome_id,
    SAFE_DIVIDE(1.0, COUNT(*) OVER (PARTITION BY primary_outcome_id)) AS lsh
  FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
)
SELECT
  app_id,
  COUNT(DISTINCT oid) AS otc,
  COUNT(DISTINCT IF(is_v, oid, NULL)) AS ovc,
  IF(SUM(unp) > 0, CAST(NULL AS FLOAT64), SUM(ai_s)) AS ai_u,
  IF(SUM(unp) > 0, CAST(NULL AS FLOAT64), SUM(ai_s + inf_s)) AS ai_inf_u
FROM (
  SELECT
    os.oid,
    os.app_id,
    (MIN(IF(os.g_ok, 1, 0)) OVER (PARTITION BY os.oid) = 1) AS is_v,
    os.unp,
    COALESCE(os.m_u, 0.0)
      + COALESCE(os.sj_u, 0.0)
      + GREATEST(0.0, (os.ejo_u + SUM(os.ejt_u) OVER (PARTITION BY os.oid)) - SUM(COALESCE(os.sj_u, 0.0)) OVER (PARTITION BY os.oid))
        * COALESCE(SAFE_DIVIDE(os.sc, SUM(os.sc) OVER (PARTITION BY os.oid)), 0.0) AS ai_s,
    (
      SUM(os.scu) OVER (PARTITION BY os.oid)
      + IF(
        MAX(IF(os.shes, 1, 0)) OVER (PARTITION BY os.oid) = 1,
        SUM(os.ssu) OVER (PARTITION BY os.oid),
        COALESCE(os.ast * NULLIF(SUM(os.sssh) OVER (PARTITION BY os.oid), 0.0), NULLIF(SUM(os.ssu) OVER (PARTITION BY os.oid), 0.0), 0.0)
      )
    ) * COALESCE(SAFE_DIVIDE(os.sc, SUM(os.sc) OVER (PARTITION BY os.oid)), 0.0) AS inf_s
  FROM (
    SELECT
      x.eoid AS oid,
      x.app_id,
      (
        LOGICAL_AND(
          COALESCE(o.is_closed, FALSE)
          AND COALESCE(o.outcome_status, 'unknown') = 'succeeded'
          AND COALESCE(o.trace_count, 0) > 0
          AND o.root_error_trace_count = 0
          AND o.failed_trace_count = 0
          AND o.rootless_trace_count = 0
          AND COALESCE(oe.eok, TRUE)
          AND x.r0_ok
          AND COALESCE(jo.s2_ok, TRUE)
        )
        AND COALESCE(LOGICAL_AND(IF(x.dl AND x.o1, jt.s2_ok, NULL)), TRUE)
      ) AS g_ok,
      COUNT(*) AS sc,
      COUNTIF(x.span_cost_usd IS NULL) + COALESCE(MAX(jo.uj_c), 0) + SUM(IF(x.dl AND x.o1 AND x.trn = 1, COALESCE(jt.uj_c, 0), 0)) AS unp,
      SUM(IF(x.finops_traffic_type != 'autorater_judge', COALESCE(x.span_cost_usd, 0.0) * x.lsh, 0.0)) AS m_u,
      SUM(IF(x.finops_traffic_type = 'autorater_judge', COALESCE(x.span_cost_usd, 0.0) * x.lsh, 0.0)) AS sj_u,
      COALESCE(MAX(jo.ej_u), 0.0) AS ejo_u,
      SUM(IF(x.dl AND x.o1 AND x.trn = 1, COALESCE(jt.ej_u, 0.0), 0.0)) AS ejt_u,
      MAX(wt.storage_usd_per_outcome) AS ast,
      SUM(
        IF(
          NOT x.icp,
          (
            IF(x.ok IN ('S', 'I') AND x.srn = 1, (x.latency_ms / 1000.0) * 0.000053, 0.0)
            + GREATEST(0.0, COALESCE(x.sandbox_cpu_sec, 0.0)) * 0.000024
            + GREATEST(0.0, COALESCE(x.sandbox_mem_gb_sec, 0.0)) * 0.0000025
          ) * x.lsh,
          0.0
        )
      ) AS scu,
      SUM(IF(NOT x.icp AND x.ok IN ('S', 'I') AND x.orn = 1, COALESCE(x.pest, 0.000020) * x.lsh, 0.0)) AS ssu,
      SUM(IF(NOT x.icp AND x.ok IN ('S', 'I') AND x.orn = 1, x.lsh, 0.0)) AS sssh,
      LOGICAL_OR(NOT x.icp AND x.ok IN ('S', 'I') AND x.orn = 1 AND x.pest IS NOT NULL) AS shes
    FROM (
      SELECT
        w.*,
        COALESCE(ols.linked_outcome_id, w.outcome_id) AS eoid,
        (ols.linked_outcome_id IS NULL) AS dl,
        COALESCE(ols.lsh, 1.0) AS lsh,
        COALESCE(
          o0.outcome_owner,
          IF(o0.outcome_id IS NOT NULL AND ols.linked_outcome_id IS NULL, w.fbo, NULL),
          w.outcome_owner,
          w.apphub_application_id,
          'unregistered_app'
        ) AS app_id
      FROM (
        SELECT
          w0.*,
          ROW_NUMBER() OVER (
            PARTITION BY w0.trace_id, COALESCE(w0.service_name, 'agent-service')
            ORDER BY CASE w0.ok WHEN 'S' THEN 0 WHEN 'I' THEN 1 ELSE 2 END, IF(w0.parent_span_id IS NULL, 0, 1), w0.start_time, w0.span_id
          ) AS srn,
          ROW_NUMBER() OVER (
            PARTITION BY w0.outcome_id
            ORDER BY IF(NOT w0.icp AND w0.ok IN ('S', 'I'), 0, 1), w0.start_time, w0.span_id
          ) AS orn,
          ROW_NUMBER() OVER (PARTITION BY w0.outcome_id, w0.trace_id ORDER BY w0.start_time, w0.span_id) AS trn,
          MAX(w0.apphub_application_id) OVER (PARTITION BY w0.outcome_id) AS fbo,
          (MIN(w0.outcome_id) OVER (PARTITION BY w0.trace_id) = MAX(w0.outcome_id) OVER (PARTITION BY w0.trace_id)) AS o1,
          (
            MIN(IF(w0.rule0_pass, 1, 0)) OVER (PARTITION BY w0.trace_id) = 1
            AND COUNTIF(w0.span_kind IN ('execute_tool', 'retrieval')) OVER (PARTITION BY w0.trace_id) <= COALESCE(w0.mtc, 8)
          ) AS r0_ok,
          MAX(CASE WHEN NOT w0.icp AND w0.ok IN ('S', 'I') AND w0.pst >= 0.0 THEN w0.pst END) OVER (PARTITION BY w0.outcome_id) AS pest
        FROM (
          SELECT
            wf.*,
            wp.storage_usd_per_outcome AS pst,
            COALESCE(wp.is_external_counterparty, FALSE) AS icp,
            wtr.max_tool_calls AS mtc,
            CASE UPPER(TRIM(COALESCE(wf.otel_span_kind, 'INTERNAL')))
              WHEN '1' THEN 'I'
              WHEN 'INTERNAL' THEN 'I'
              WHEN 'SPAN_KIND_INTERNAL' THEN 'I'
              WHEN '2' THEN 'S'
              WHEN 'SERVER' THEN 'S'
              WHEN 'SPAN_KIND_SERVER' THEN 'S'
              ELSE 'O'
            END AS ok
          FROM `agent_eval.v_trace_waterfall` AS wf
          LEFT JOIN `agent_eval.workload_thresholds` AS wp
            ON COALESCE(wf.outcome_owner, wf.apphub_application_id) = wp.apphub_application_id
          LEFT JOIN `agent_eval.workload_thresholds` AS wtr
            ON wf.apphub_application_id = wtr.apphub_application_id
          WHERE wf.outcome_id IS NOT NULL
        ) AS w0
      ) AS w
      LEFT JOIN ols ON w.outcome_id = ols.primary_outcome_id
      LEFT JOIN ro AS o0 ON COALESCE(ols.linked_outcome_id, w.outcome_id) = o0.outcome_id
    ) AS x
    LEFT JOIN ro AS o ON x.eoid = o.outcome_id
    LEFT JOIN oe ON x.eoid = oe.outcome_id
    LEFT JOIN jo ON x.eoid = jo.outcome_id
    LEFT JOIN jt ON x.dl AND x.trace_id = jt.trace_id
    LEFT JOIN `agent_eval.workload_thresholds` AS wt ON x.app_id = wt.apphub_application_id
    WHERE NOT COALESCE(wt.is_external_counterparty, FALSE)
    GROUP BY 1, 2
  ) AS os
)
GROUP BY 1;
