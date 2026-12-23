-- Gold Step-1 Cost per Outcome, Shared Effective Outcome TVFs, and Live Summary Adapters (`ADR-033`, `ADR-048`, `ADR-049`, `ADR-054`).
-- Outcome roll-up lives in `sql/gold/shared/outcome_rollup.sql`; calibrated summary lives in `sql/gold/shared/calibrated_summary.sql`.

CREATE OR REPLACE VIEW `agent_eval.v_step1_cost_per_outcome` AS
WITH weighted_traces AS (
  SELECT
    apphub_application_id,
    business_unit,
    cost_center,
    trace_id,
    rule0_pass,
    tool_error_count,
    trace_latency_ms,
    cache_hit_ratio,
    unpriced_spans,
    trace_span_cost_usd,
    sampling_mode,
    scaled_trace_weight,
    COALESCE(scaled_trace_weight, 1.0) AS eff_w
  FROM `agent_eval.v_trace_sql_evaluation`
),
ranked_latency AS (
  -- Inverse-sampling_probability weighted 95th percentile; excludes NULL latency from weights and fails closed on missing sampled weights.
  SELECT
    w.*,
    SUM(IF(w.trace_latency_ms IS NOT NULL, w.eff_w, 0.0)) OVER (
      PARTITION BY w.apphub_application_id, w.business_unit, w.cost_center
      ORDER BY IF(w.trace_latency_ms IS NULL, 1, 0) ASC, w.trace_latency_ms ASC, w.trace_id ASC
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cum_w,
    SUM(IF(w.trace_latency_ms IS NOT NULL, w.eff_w, 0.0)) OVER (
      PARTITION BY w.apphub_application_id, w.business_unit, w.cost_center
    ) AS tot_w,
    COUNTIF(COALESCE(w.sampling_mode, 'sampled') != 'full' AND w.scaled_trace_weight IS NULL) OVER (
      PARTITION BY w.apphub_application_id, w.business_unit, w.cost_center
    ) AS missing_weight_cnt
  FROM weighted_traces AS w
)
SELECT
  apphub_application_id,
  business_unit,
  cost_center,
  COUNT(*) AS total_traces,
  COUNTIF(rule0_pass) AS step1_passing_traces,
  AVG(IF(rule0_pass, 1.0, 0.0)) AS step1_pass_rate,
  AVG(IF(tool_error_count = 0, 1.0, 0.0)) AS tool_success_rate,
  IF(
    MAX(missing_weight_cnt) > 0 OR MAX(tot_w) <= 0.0,
    CAST(NULL AS FLOAT64),
    MIN(IF(trace_latency_ms IS NOT NULL AND cum_w >= 0.95 * tot_w, trace_latency_ms, NULL))
  ) AS p95_latency_ms,
  COALESCE(AVG(cache_hit_ratio), 0.0) AS avg_cache_hit_ratio,
  SUM(unpriced_spans) AS unpriced_spans,
  IF(SUM(unpriced_spans) > 0, NULL, SUM(trace_span_cost_usd)) AS total_cost_usd,
  IF(SUM(unpriced_spans) > 0, NULL, SAFE_DIVIDE(SUM(trace_span_cost_usd), COUNT(*))) AS cost_per_trace_usd,
  IF(SUM(unpriced_spans) > 0, NULL, SAFE_DIVIDE(SUM(trace_span_cost_usd), NULLIF(COUNTIF(rule0_pass), 0))) AS step1_cost_per_outcome_usd
FROM ranked_latency
GROUP BY 1, 2, 3;

-- Single authoritative effective outcome-slice TVF shared by live views and regional staging/hand-off.
-- Applies M:N `outcome_links` shares, strict `gold_trace_sql_evaluation.rule0_pass`, per-outcome ownership, and entry-span infra.
CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_effective_outcome_slices`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  WITH ro AS (
    SELECT *
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcomes_open`(from_time, to_time)
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY outcome_id
      ORDER BY is_closed DESC, close_time DESC, open_time DESC, COALESCE(outcome_status, '') DESC
    ) = 1
  ),
  te AS (
    SELECT trace_id, apphub_application_id, business_unit, source_mode, rule0_pass
    FROM `agent_eval.gold_trace_sql_evaluation`(from_time, to_time)
  ),
  ols AS (
    -- Split M:N linked incident spend evenly across linked outcomes by default (`specs/gold.md`).
    SELECT
      primary_outcome_id,
      linked_outcome_id,
      SAFE_DIVIDE(1.0, COUNT(*) OVER (PARTITION BY primary_outcome_id)) AS lsh
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(from_time, to_time)
  ),
  wft AS (
    SELECT
      w0.*,
      ROW_NUMBER() OVER (
        PARTITION BY w0.trace_id, COALESCE(w0.service_name, 'agent-service')
        ORDER BY CASE w0.ok WHEN 'S' THEN 0 WHEN 'I' THEN 1 ELSE 2 END,
          IF(w0.parent_span_id IS NULL, 0, 1), w0.start_time, w0.span_id
      ) AS srn,
      ROW_NUMBER() OVER (
        PARTITION BY w0.outcome_id
        ORDER BY IF(NOT w0.icp AND w0.ok IN ('S', 'I'), 0, 1), w0.start_time, w0.span_id
      ) AS orn,
      MAX(CASE WHEN NOT w0.icp AND w0.ok IN ('S', 'I') AND w0.pst >= 0.0 THEN w0.pst END)
        OVER (PARTITION BY w0.outcome_id) AS pest
    FROM (
      SELECT
        w.trace_id,
        w.span_id,
        w.parent_span_id,
        w.apphub_application_id,
        w.business_unit,
        w.service_name,
        w.agent_name,
        w.otel_span_kind,
        w.finops_traffic_type,
        w.outcome_id,
        w.outcome_owner,
        w.source_mode,
        w.start_time,
        w.latency_ms,
        w.input_tokens,
        w.output_tokens,
        w.thinking_tokens,
        w.span_cost_usd,
        w.sandbox_cpu_sec,
        w.sandbox_mem_gb_sec,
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
      FROM `agent_eval.gold_trace_waterfall`(from_time, to_time) AS w
      LEFT JOIN `agent_eval.workload_thresholds` AS wp
        ON COALESCE(w.outcome_owner, w.apphub_application_id) = wp.apphub_application_id
        AND (wp.effective_from IS NULL OR wp.effective_from <= w.start_time)
        AND (wp.effective_to IS NULL OR w.start_time < wp.effective_to)
      WHERE w.outcome_id IS NOT NULL
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY w.trace_id, w.span_id
        ORDER BY
          IF(wp.apphub_application_id IS NOT NULL, 0, 1) ASC,
          COALESCE(wp.effective_from, TIMESTAMP '1970-01-01 00:00:00 UTC') DESC,
          wp.updated_at DESC,
          COALESCE(wp.storage_usd_per_outcome, -1.0) DESC,
          IF(COALESCE(wp.is_external_counterparty, FALSE), 1, 0) DESC,
          wp.sla_latency_ms DESC
      ) = 1
    ) AS w0
  ),
  ev_d AS (
    SELECT
      outcome_id,
      trace_id,
      LOGICAL_AND(
        NOT (
          event_type IN ('outcome.closed', 'gen_ai.evaluation.result')
          AND JSON_VALUE(labels, '$.evaluation_score_label') IS NOT NULL
          AND LOWER(JSON_VALUE(labels, '$.evaluation_score_label')) NOT IN ('true', 'verified', 'pass')
        )
      ) AS ev_ok
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(from_time, to_time)
    WHERE outcome_id IS NOT NULL
    GROUP BY 1, 2
  ),
  comb AS (
    SELECT
      TRUE AS is_w,
      COALESCE(ols.linked_outcome_id, w.outcome_id) AS eoid,
      COALESCE(ols.lsh, 1.0) AS csh,
      w.outcome_id AS raw_oid,
      w.trace_id,
      TRUE AS ev_ok,
      w.apphub_application_id,
      w.business_unit,
      w.agent_name,
      w.finops_traffic_type,
      w.outcome_owner,
      w.source_mode,
      w.start_time,
      w.input_tokens,
      w.output_tokens,
      w.thinking_tokens,
      w.span_cost_usd,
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
    UNION ALL
    SELECT
      FALSE AS is_w,
      e.outcome_id AS eoid,
      1.0 AS csh,
      e.outcome_id AS raw_oid,
      e.trace_id,
      e.ev_ok,
      CAST(NULL AS STRING) AS apphub_application_id,
      CAST(NULL AS STRING) AS business_unit,
      CAST(NULL AS STRING) AS agent_name,
      CAST(NULL AS STRING) AS finops_traffic_type,
      CAST(NULL AS STRING) AS outcome_owner,
      CAST(NULL AS STRING) AS source_mode,
      CAST(NULL AS TIMESTAMP) AS start_time,
      0 AS input_tokens,
      0 AS output_tokens,
      0 AS thinking_tokens,
      CAST(NULL AS FLOAT64) AS span_cost_usd,
      0.0 AS cu,
      0.0 AS su,
      0.0 AS ssh,
      FALSE AS hes
    FROM ev_d AS e
  ),
  ew AS (
    SELECT
      c.*,
      COALESCE(t.rule0_pass, FALSE) AS tr_r0,
      SUM(IF(c.raw_oid = c.eoid AND c.trace_id IS NOT NULL, 1, 0)) OVER (PARTITION BY c.eoid) AS g_mtc,
      COALESCE(
        MIN(IF(c.raw_oid = c.eoid AND c.trace_id IS NOT NULL, IF(COALESCE(t.rule0_pass, FALSE), 1, 0), NULL))
          OVER (PARTITION BY c.eoid) = 1,
        FALSE
      ) AS g_ar0,
      COALESCE(
        MIN(IF(c.raw_oid = c.eoid, IF(c.ev_ok, 1, 0), NULL)) OVER (PARTITION BY c.eoid) = 1,
        TRUE
      ) AS g_ev_ok,
      MAX(IF(c.raw_oid = c.eoid, t.source_mode, NULL)) OVER (PARTITION BY c.eoid) AS g_sm,
      MAX(IF(c.raw_oid = c.eoid, t.apphub_application_id, NULL)) OVER (PARTITION BY c.eoid) AS g_fo,
      MAX(IF(c.raw_oid = c.eoid, t.business_unit, NULL)) OVER (PARTITION BY c.eoid) AS g_fbu
    FROM comb AS c
    LEFT JOIN te AS t ON c.trace_id IS NOT NULL AND c.trace_id = t.trace_id
  ),
  os_raw AS (
    SELECT
      w.eoid AS outcome_id,
      COALESCE(o.outcome_owner, w.g_fo, w.outcome_owner, w.apphub_application_id, 'unregistered_app') AS apphub_application_id,
      COALESCE(w.source_mode, w.g_sm, 'UNSPECIFIED') AS source_mode,
      COALESCE(w.agent_name, 'primary-agent') AS agent_name,
      COALESCE(o.outcome_status, IF(COALESCE(o.is_closed, FALSE), 'unknown', 'open')) AS outcome_status,
      COALESCE(MAX(o.business_unit), MAX(w.g_fbu), MAX(w.business_unit), 'unassigned_bu') AS business_unit,
      COALESCE(
        LOGICAL_AND(
          COALESCE(o.is_closed, FALSE)
          AND COALESCE(o.outcome_status, 'unknown') = 'succeeded'
          AND (COALESCE(w.g_mtc, 0) = 0 OR COALESCE(w.g_ar0, FALSE))
          AND o.root_error_trace_count = 0
          AND o.failed_trace_count = 0
          AND o.rootless_trace_count = 0
          AND COALESCE(w.g_ev_ok, TRUE)
          AND w.tr_r0
        ),
        FALSE
      ) AS det_ok,
      COALESCE(MAX(o.close_time), MAX(o.open_time), MIN(w.start_time)) AS slice_activity_time,
      COUNT(DISTINCT w.trace_id) AS trace_count,
      COUNT(*) AS span_count,
      SUM(CAST(ROUND(w.input_tokens * w.csh) AS INT64)) AS input_tokens,
      SUM(CAST(ROUND(w.output_tokens * w.csh) AS INT64)) AS output_tokens,
      SUM(CAST(ROUND(w.thinking_tokens * w.csh) AS INT64)) AS thinking_tokens,
      COUNTIF(w.span_cost_usd IS NULL) AS unpriced_spans,
      IF(
        COUNTIF(w.finops_traffic_type != 'autorater_judge' AND w.span_cost_usd IS NULL) > 0,
        CAST(NULL AS FLOAT64),
        SUM(IF(w.finops_traffic_type != 'autorater_judge', w.span_cost_usd * w.csh, 0.0))
      ) AS model_cost_usd,
      IF(
        COUNTIF(w.finops_traffic_type = 'autorater_judge' AND w.span_cost_usd IS NULL) > 0,
        CAST(NULL AS FLOAT64),
        SUM(IF(w.finops_traffic_type = 'autorater_judge', w.span_cost_usd * w.csh, 0.0))
      ) AS span_judge_cost_usd,
      SUM(w.cu) AS scu,
      SUM(w.su) AS ssu,
      SUM(w.ssh) AS sssh,
      LOGICAL_OR(w.hes) AS shes
    FROM ew AS w
    LEFT JOIN ro AS o ON w.eoid = o.outcome_id
    WHERE w.is_w
    GROUP BY 1, 2, 3, 4, 5
  ),
  os0 AS (
    SELECT *
    FROM (
      SELECT
        r.*,
        wt.storage_usd_per_outcome AS ast,
        COALESCE(wt.is_external_counterparty, FALSE) AS is_external_counterparty
      FROM os_raw AS r
      LEFT JOIN `agent_eval.workload_thresholds` AS wt
        ON r.apphub_application_id = wt.apphub_application_id
        AND (wt.effective_from IS NULL OR wt.effective_from <= r.slice_activity_time)
        AND (wt.effective_to IS NULL OR r.slice_activity_time < wt.effective_to)
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY r.outcome_id, r.apphub_application_id, r.source_mode, r.agent_name, r.outcome_status
        ORDER BY
          IF(wt.apphub_application_id IS NOT NULL, 0, 1) ASC,
          COALESCE(wt.effective_from, TIMESTAMP '1970-01-01 00:00:00 UTC') DESC,
          wt.updated_at DESC,
          COALESCE(wt.storage_usd_per_outcome, -1.0) DESC,
          IF(COALESCE(wt.is_external_counterparty, FALSE), 1, 0) DESC,
          wt.sla_latency_ms DESC
      ) = 1
    )
    WHERE NOT is_external_counterparty
  ),
  wos AS (
    SELECT
      os.*,
      (MIN(IF(os.det_ok, 1, 0)) OVER (PARTITION BY os.outcome_id) = 1) AS is_verified,
      MAX(os.slice_activity_time) OVER (PARTITION BY os.outcome_id) AS activity_time,
      SUM(os.span_count) OVER (PARTITION BY os.outcome_id) AS out_sp,
      SUM(os.scu) OVER (PARTITION BY os.outcome_id) AS out_cu,
      SUM(os.ssu) OVER (PARTITION BY os.outcome_id) AS out_su,
      SUM(os.sssh) OVER (PARTITION BY os.outcome_id) AS out_ssh,
      MAX(IF(os.shes, 1, 0)) OVER (PARTITION BY os.outcome_id) = 1 AS out_es
    FROM os0 AS os
  )
  SELECT
    os.outcome_id,
    os.apphub_application_id,
    os.business_unit,
    os.source_mode,
    os.agent_name,
    os.outcome_status,
    os.is_verified,
    os.activity_time,
    os.trace_count,
    os.span_count,
    os.input_tokens,
    os.output_tokens,
    os.thinking_tokens,
    os.unpriced_spans,
    IF(os.unpriced_spans > 0, CAST(NULL AS FLOAT64), os.model_cost_usd) AS model_cost_usd,
    IF(os.unpriced_spans > 0, CAST(NULL AS FLOAT64), os.span_judge_cost_usd) AS span_judge_cost_usd,
    IF(
      os.unpriced_spans > 0,
      CAST(NULL AS FLOAT64),
      COALESCE(os.model_cost_usd, 0.0) + COALESCE(os.span_judge_cost_usd, 0.0)
    ) AS ai_cost_usd,
    (os.out_cu + IF(os.out_es, os.out_su, COALESCE(os.ast * NULLIF(os.out_ssh, 0.0), NULLIF(os.out_su, 0.0), 0.0)))
      * COALESCE(SAFE_DIVIDE(os.span_count, os.out_sp), 0.0) AS infra_cost_usd
  FROM wos AS os
);

-- Single authoritative effective-outcome to trace membership bridge carrying pro-rata trace-verdict cost shares.
CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_effective_outcome_traces`(
  from_time TIMESTAMP,
  to_time TIMESTAMP
) AS (
  WITH raw_spans AS (
    SELECT 1 AS prio, trace_id, span_id, outcome_id AS raw_oid, start_time, CAST(NULL AS STRING) AS t_bu, CAST(NULL AS STRING) AS t_oid
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.model_calls`(from_time, to_time)
    UNION ALL
    SELECT 2 AS prio, trace_id, span_id, outcome_id AS raw_oid, start_time, CAST(NULL AS STRING) AS t_bu, CAST(NULL AS STRING) AS t_oid
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.tool_calls_open`(from_time, to_time)
    UNION ALL
    SELECT 3 AS prio, trace_id, COALESCE(root_span_id, CONCAT('root:', trace_id)) AS span_id, outcome_id AS raw_oid, trace_start_time AS start_time, business_unit AS t_bu, outcome_id AS t_oid
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`(from_time, to_time)
  ),
  dedup_spans AS (
    SELECT
      COALESCE(raw_oid, MAX(t_oid) OVER (PARTITION BY trace_id)) AS raw_outcome_id,
      trace_id,
      MAX(t_bu) OVER (PARTITION BY trace_id) AS business_unit,
      start_time,
      ROW_NUMBER() OVER (
        PARTITION BY trace_id, span_id
        ORDER BY prio ASC, start_time ASC, COALESCE(raw_oid, '') ASC
      ) AS span_rn
    FROM raw_spans
  ),
  all_raw AS (
    SELECT
      raw_outcome_id,
      trace_id,
      MAX(business_unit) AS business_unit,
      1 AS is_span,
      CAST(COUNT(*) AS FLOAT64) AS span_cnt,
      MIN(start_time) AS first_activity_time
    FROM dedup_spans
    WHERE span_rn = 1 AND raw_outcome_id IS NOT NULL AND trace_id IS NOT NULL
    GROUP BY 1, 2
    UNION ALL
    SELECT
      outcome_id AS raw_outcome_id,
      trace_id,
      CAST(NULL AS STRING) AS business_unit,
      0 AS is_span,
      1.0 AS span_cnt,
      MIN(event_time) AS first_activity_time
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`(from_time, to_time)
    WHERE outcome_id IS NOT NULL AND trace_id IS NOT NULL
    GROUP BY 1, 2
  ),
  ols AS (
    SELECT
      primary_outcome_id,
      linked_outcome_id,
      SAFE_DIVIDE(1.0, COUNT(*) OVER (PARTITION BY primary_outcome_id)) AS lsh
    FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.outcome_links`(from_time, to_time)
  ),
  linked AS (
    SELECT
      COALESCE(ols.linked_outcome_id, r.raw_outcome_id) AS outcome_id,
      r.trace_id,
      r.business_unit,
      r.is_span,
      r.span_cnt * COALESCE(ols.lsh, 1.0) AS raw_weight,
      r.first_activity_time
    FROM all_raw AS r
    LEFT JOIN ols ON r.raw_outcome_id = ols.primary_outcome_id
  ),
  dedup AS (
    SELECT
      outcome_id,
      trace_id,
      MAX(business_unit) AS business_unit,
      COALESCE(SUM(IF(is_span = 1, raw_weight, NULL)), MAX(raw_weight)) AS raw_weight,
      MIN(first_activity_time) AS activity_time
    FROM linked
    GROUP BY 1, 2
  )
  SELECT
    d.outcome_id,
    d.trace_id,
    COALESCE(d.business_unit, 'unassigned_bu') AS business_unit,
    SAFE_DIVIDE(d.raw_weight, SUM(d.raw_weight) OVER (PARTITION BY d.trace_id)) AS verdict_cost_share,
    d.activity_time
  FROM dedup AS d
);

CREATE OR REPLACE VIEW `agent_eval.v_live_outcome_slices` AS
SELECT
  '${SOURCE_REGION}' AS source_region,
  s.*
FROM `agent_eval.gold_effective_outcome_slices`(
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
  CURRENT_TIMESTAMP()
) AS s;

CREATE OR REPLACE VIEW `agent_eval.v_live_outcome_traces` AS
SELECT
  '${SOURCE_REGION}' AS source_region,
  ot.*
FROM `agent_eval.gold_effective_outcome_traces`(
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
  CURRENT_TIMESTAMP()
) AS ot;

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
tr_scope AS (
  SELECT
    trace_id,
    COALESCE(trace_owner_app_id, 'unregistered_app') AS app_key,
    COALESCE(business_unit, '') AS bu_key,
    COALESCE(tenant_id, '') AS tenant_key,
    (
      is_turn IS TRUE
      AND (model_call_count > 0 OR tool_call_count > 0)
      AND content_missing_call_count < (model_call_count + tool_call_count)
    ) AS has_prior_payload
  FROM `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces`(
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR),
    CURRENT_TIMESTAMP()
  )
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY trace_id
    ORDER BY
      trace_start_time ASC,
      COALESCE(trace_owner_app_id, '') ASC,
      COALESCE(business_unit, '') ASC,
      COALESCE(tenant_id, '') ASC
  ) = 1
),
base AS (
  SELECT
    te.*,
    COALESCE(cur_tr.tenant_key, '') AS tenant_key,
    (tp.trace_id IS NOT NULL) AS htp,
    COALESCE(tp.tpp, te.previous_interaction_id) AS eff_prev_id,
    (ptp.trace_id IS NOT NULL) AS ptm,
    COALESCE(tp.eh, TRUE) AS eh,
    COALESCE(tp.badp, FALSE) AS badp
  FROM `agent_eval.gold_trace_sql_evaluation`(
    TIMESTAMP_SUB(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), INTERVAL 24 HOUR),
    CURRENT_TIMESTAMP()
  ) AS te
  LEFT JOIN tr_scope AS cur_tr ON te.trace_id = cur_tr.trace_id
  LEFT JOIN tpw AS tp ON te.trace_id = tp.trace_id
  LEFT JOIN (
    SELECT trace_id, app_key, bu_key, tenant_key
    FROM tr_scope
    WHERE has_prior_payload IS TRUE
    GROUP BY 1, 2, 3, 4
  ) AS ptp
    ON COALESCE(tp.tpp, te.previous_interaction_id) IS NOT NULL
    AND COALESCE(tp.tpp, te.previous_interaction_id) != te.trace_id
    AND ptp.trace_id = COALESCE(tp.tpp, te.previous_interaction_id)
    AND ptp.app_key = COALESCE(cur_tr.app_key, te.apphub_application_id)
    AND ptp.bu_key = COALESCE(cur_tr.bu_key, '')
    AND ptp.tenant_key = COALESCE(cur_tr.tenant_key, '')
),
with_conv AS (
  SELECT
    b.*,
    MIN(IF(b.htp, b.trace_start_time, NULL)) OVER (
      PARTITION BY b.apphub_application_id, b.business_unit, b.tenant_key, b.conversation_id
    ) AS cmts
  FROM base AS b
)
SELECT
  '${SOURCE_REGION}' AS source_region,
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
  w.repeated_tool_call_count,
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
  w.context_layer_sha256,
  w.htp AS has_trace_payload,
  w.eh AS empty_prior_history,
  w.badp AS payload_read_incomplete,
  COALESCE(w.ptm OR (w.conversation_id IS NOT NULL AND w.cmts < w.trace_start_time), FALSE) AS prior_turn_matched
FROM with_conv AS w;
