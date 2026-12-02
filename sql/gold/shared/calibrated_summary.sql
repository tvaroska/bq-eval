-- Single Region-Keyed Calibrated Evaluation & FinOps Summary Template (`ADR-033`, `ADR-048`, `ADR-054`, `ADR-056`).
-- Scans `${SUMMARY_TRACES_RELATION}` exactly once (linear chain, zero CTE fan-out) so live, regional staged,
-- and standalone Hub views plan cleanly on BigQuery while suppressing known out-of-window verdicts and
-- failing closed on true orphan verdicts.

CREATE OR REPLACE VIEW `agent_eval.v_agent_eval_and_finops_summary` AS
WITH raw_dp AS (
  SELECT *
  FROM `${SUMMARY_VERDICTS_RELATION}`
  WHERE evaluated_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
),
ler_all AS (
  SELECT
    source_region,
    apphub_application_id AS app_id,
    rubric_id,
    trace_id,
    binary_pass,
    judge_model_snapshot_id,
    judge_prompt_sha256,
    rubric_version
  FROM raw_dp
  WHERE sc_ok AND (ordinal_score IS NULL OR ordinal_score BETWEEN 1 AND 4)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_region, apphub_application_id, trace_id, rubric_id
    ORDER BY evaluated_at DESC
  ) = 1
),
v_per_trace AS (
  SELECT
    source_region,
    trace_id,
    MAX(apphub_application_id) AS v_app_id,
    COUNTIF(jc IS NULL) AS v_uj_c,
    SUM(COALESCE(jc, 0.0)) AS v_ej_u,
    TRUE AS has_any_v
  FROM raw_dp
  GROUP BY 1, 2
),
app_rubrics AS (
  SELECT DISTINCT source_region, apphub_application_id AS app_id, rubric_id
  FROM raw_dp
  WHERE sc_ok
),
spine AS (
  SELECT
    src.*,
    SUM(src.v_uj_c) OVER (PARTITION BY src.source_region, src.app_id) AS app_auj_c,
    SUM(src.v_ej_u) OVER (PARTITION BY src.source_region, src.app_id) AS app_aej_u,
    MAX(IF(src.has_any_v, 1, 0)) OVER (PARTITION BY src.source_region, src.app_id) AS app_has_v
  FROM (
    SELECT
      COALESCE(t.source_region, vp.source_region) AS source_region,
      COALESCE(t.trace_id, vp.trace_id) AS trace_id,
      (t.trace_id IS NOT NULL) AS has_trace,
      (
        t.trace_id IS NOT NULL
        AND t.trace_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
        AND t.trace_start_time < CURRENT_TIMESTAMP()
      ) AS in_win,
      COALESCE(t.apphub_application_id, vp.v_app_id) AS app_id,
      t.effective_risk_tier,
      t.trace_latency_ms,
      t.tool_error_count,
      t.rule0_pass,
      t.primary_traffic_type IN ('production_inference', 'conflict_escalation') AS isp,
      (
        t.primary_traffic_type IN ('production_inference', 'conflict_escalation')
        AND COALESCE(t.rule0_pass, FALSE)
      ) AS pr0,
      (COALESCE(t.is_loop_or_error_tail, FALSE) OR COALESCE(t.is_healthy_slow_tail, FALSE)) AS ist,
      CASE
        WHEN COALESCE(t.sampling_mode, 'full') = 'full' THEN 1.0
        WHEN t.scaled_trace_weight IS NOT NULL THEN t.scaled_trace_weight
        WHEN t.sampling_probability IS NOT NULL AND t.sampling_probability > 0.0
          THEN SAFE_DIVIDE(1.0, t.sampling_probability)
        ELSE CAST(NULL AS FLOAT64)
      END AS eff_wt,
      t.weighted_burndown_tokens,
      t.production_inference_usd,
      t.conflict_escalation_usd,
      t.agent_gym_eval_usd,
      t.span_autorater_judge_usd,
      t.optimize_usd,
      t.unclassified_usd,
      t.unpriced_spans,
      t.cache_hit_ratio,
      t.has_trace_payload,
      t.empty_prior_history,
      t.payload_read_incomplete,
      t.previous_interaction_id,
      t.prior_turn_matched,
      COALESCE(vp.v_uj_c, 0) AS v_uj_c,
      COALESCE(vp.v_ej_u, 0.0) AS v_ej_u,
      COALESCE(vp.has_any_v, FALSE) AS has_any_v
    FROM `${SUMMARY_TRACES_RELATION}` AS t
    FULL OUTER JOIN v_per_trace AS vp
      ON t.source_region = vp.source_region
      AND t.trace_id = vp.trace_id
    WHERE t.trace_id IS NULL
      OR (
        t.trace_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
        AND t.trace_start_time < CURRENT_TIMESTAMP()
      )
  ) AS src
),
tm_raw AS (
  SELECT
    s.source_region,
    s.app_id,
    ar.rubric_id AS jmr_id,
    MIN(IF(s.in_win, s.effective_risk_tier, NULL)) AS eff_rt,
    COUNTIF(s.in_win) AS tot_t,
    COUNTIF(s.in_win AND s.isp) AS prod_t,
    COUNTIF(s.in_win AND s.pr0) AS pr0_t,
    COUNTIF(s.in_win AND s.pr0 AND s.eff_wt IS NULL) AS m_wt,
    COUNTIF(
      s.in_win
      AND s.pr0
      AND s.has_trace_payload
      AND (
        s.payload_read_incomplete
        OR (s.previous_interaction_id IS NOT NULL AND s.empty_prior_history AND NOT s.prior_turn_matched)
      )
    ) AS msess,
    COUNTIF(s.in_win AND s.pr0 AND s.ist) AS tp_c,
    COUNTIF(s.in_win AND s.pr0 AND NOT s.ist) AS hp_c,
    SUM(IF(s.in_win AND s.pr0 AND s.ist, COALESCE(s.eff_wt, 0.0), 0.0)) AS tw,
    SUM(IF(s.in_win AND s.pr0 AND NOT s.ist, COALESCE(s.eff_wt, 0.0), 0.0)) AS hw,
    COUNTIF(s.in_win AND s.pr0 AND ea.trace_id IS NOT NULL AND s.ist) AS tj_c,
    SAFE_DIVIDE(
      SUM(CASE WHEN s.in_win AND s.pr0 AND ea.trace_id IS NOT NULL AND s.ist THEN s.eff_wt * IF(ea.binary_pass, 1.0, 0.0) END),
      NULLIF(SUM(CASE WHEN s.in_win AND s.pr0 AND ea.trace_id IS NOT NULL AND s.ist THEN s.eff_wt END), 0.0)
    ) AS t_pr,
    COUNTIF(s.in_win AND s.pr0 AND ea.trace_id IS NOT NULL AND NOT s.ist) AS hj_c,
    SAFE_DIVIDE(
      SUM(CASE WHEN s.in_win AND s.pr0 AND ea.trace_id IS NOT NULL AND NOT s.ist THEN s.eff_wt * IF(ea.binary_pass, 1.0, 0.0) END),
      NULLIF(SUM(CASE WHEN s.in_win AND s.pr0 AND ea.trace_id IS NOT NULL AND NOT s.ist THEN s.eff_wt END), 0.0)
    ) AS h_pr,
    COUNTIF(s.in_win AND ea.trace_id IS NOT NULL) AS m_cnt,
    COUNTIF(NOT s.has_trace AND ea.trace_id IS NOT NULL) AS orphan_cnt,
    AVG(IF(s.in_win, IF(s.rule0_pass, 1.0, 0.0), NULL)) AS r0_pr,
    AVG(IF(s.in_win, IF(s.tool_error_count = 0, 1.0, 0.0), NULL)) AS ts_r,
    MAX(IF(s.in_win AND s.pr0, ea.judge_model_snapshot_id, NULL)) AS jsn,
    MAX(IF(s.in_win AND s.pr0, ea.judge_prompt_sha256, NULL)) AS jps,
    MAX(IF(s.in_win AND s.pr0, ea.rubric_version, NULL)) AS jrv,
    APPROX_QUANTILES(IF(s.in_win, s.trace_latency_ms, NULL), 100)[OFFSET(95)] AS p95_ms,
    COALESCE(AVG(IF(s.in_win, s.cache_hit_ratio, NULL)), 0.0) AS chr,
    SUM(IF(s.in_win, COALESCE(s.weighted_burndown_tokens, 0.0), 0.0)) AS wbt,
    SUM(IF(s.in_win, COALESCE(s.unpriced_spans, 0), 0)) AS tr_unp,
    IF(COUNTIF(s.in_win AND s.production_inference_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(IF(s.in_win, s.production_inference_usd, 0.0))) AS pi_u,
    IF(COUNTIF(s.in_win AND s.conflict_escalation_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(IF(s.in_win, s.conflict_escalation_usd, 0.0))) AS ce_u,
    IF(COUNTIF(s.in_win AND s.agent_gym_eval_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(IF(s.in_win, s.agent_gym_eval_usd, 0.0))) AS ag_u,
    IF(COUNTIF(s.in_win AND s.span_autorater_judge_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(IF(s.in_win, s.span_autorater_judge_usd, 0.0))) AS saj_u,
    IF(COUNTIF(s.in_win AND s.optimize_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(IF(s.in_win, s.optimize_usd, 0.0))) AS op_u,
    IF(COUNTIF(s.in_win AND s.unclassified_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(IF(s.in_win, s.unclassified_usd, 0.0))) AS un_u,
    MAX(s.app_auj_c) AS auj_c,
    IF(MAX(s.app_auj_c) > 0, CAST(NULL AS FLOAT64), MAX(s.app_aej_u)) AS aej_u,
    MAX(s.app_has_v) = 1 AS has_app_v
  FROM spine AS s
  LEFT JOIN app_rubrics AS ar
    ON s.source_region = ar.source_region
    AND s.app_id = ar.app_id
  LEFT JOIN ler_all AS ea
    ON ar.rubric_id IS NOT NULL
    AND s.source_region = ea.source_region
    AND s.app_id = ea.app_id
    AND s.trace_id = ea.trace_id
    AND ar.rubric_id = ea.rubric_id
  GROUP BY 1, 2, 3
),
tm AS (
  SELECT
    r.*,
    IF(r.m_cnt + r.orphan_cnt > 0, r.jmr_id, CAST(NULL AS STRING)) AS eff_jmr_id,
    IF(r.m_cnt + r.orphan_cnt > 0, r.jmr_id, 'groundedness_4pt_v1') AS rubric_id,
    MAX(IF(r.m_cnt + r.orphan_cnt > 0, 1, 0)) OVER (PARTITION BY r.source_region, r.app_id) AS app_has_active_rubric,
    ROW_NUMBER() OVER (PARTITION BY r.source_region, r.app_id ORDER BY COALESCE(r.jmr_id, '')) AS app_rn
  FROM tm_raw AS r
  WHERE r.tot_t > 0
),
jmr AS (
  SELECT
    m.*,
    (m.tj_c + m.hj_c) AS jsmp,
    IF(
      m.eff_jmr_id IS NULL,
      FALSE,
      m.m_wt > 0
      OR (m.tj_c + m.hj_c) = 0
      OR (m.hp_c = 0 AND m.tp_c = 0)
      OR (m.hp_c > 0 AND (m.hj_c = 0 OR m.hj_c > m.hp_c))
      OR (m.tp_c > 0 AND (m.tj_c = 0 OR m.tj_c > m.tp_c))
      OR (m.hp_c = 0 AND m.hj_c > 0)
      OR (m.tp_c = 0 AND m.tj_c > 0)
      OR m.orphan_cnt > 0
    ) AS incs,
    SAFE_DIVIDE(m.hw, NULLIF(m.hw + m.tw, 0.0)) AS wh,
    SAFE_DIVIDE(m.tw, NULLIF(m.hw + m.tw, 0.0)) AS wt,
    SAFE_DIVIDE(m.h_pr * m.hj_c + 1.920729410347062, m.hj_c + 3.841458820694124) AS hp_a,
    SAFE_DIVIDE(m.t_pr * m.tj_c + 1.920729410347062, m.tj_c + 3.841458820694124) AS tp_a,
    sc.tp,
    sc.fn,
    sc.tn,
    sc.fp,
    sc.tpr,
    sc.tnr,
    sc.yj,
    sc.mexp,
    sc.ssn,
    sc.sps,
    sc.srv,
    COALESCE(sc.opairs, 0) AS opairs,
    sc.bca,
    COALESCE(sc.dpairs, 0) AS dpairs,
    sc.gac2,
    sc.sac2,
    sc.htpr,
    sc.htnr,
    sc.hse_a,
    sc.hsp_a,
    sc.hv_se,
    sc.hv_sp,
    COALESCE(sc.hok, FALSE) AS hok,
    sc.ttpr,
    sc.ttnr,
    sc.tse_a,
    sc.tsp_a,
    sc.tv_se,
    sc.tv_sp,
    COALESCE(sc.tok, FALSE) AS tok
  FROM tm AS m
  LEFT JOIN `agent_eval.v_eval_calibration_metrics` AS sc
    ON m.source_region = sc.source_region
    AND m.app_id = sc.app_id
    AND m.eff_jmr_id = sc.rubric_id
  WHERE (m.m_cnt + m.orphan_cnt > 0) OR (m.app_has_active_rubric = 0 AND m.app_rn = 1)
),
aa AS (
  SELECT
    ${APP_REGISTRY_SOURCE_REGION_EXPR} AS source_region,
    app_id,
    risk_tier,
    validation_expiry_date
  FROM `${APP_REGISTRY_RELATION}`
  WHERE effective_to IS NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY ${APP_REGISTRY_SOURCE_REGION_EXPR}, app_id ORDER BY effective_from DESC) = 1
),
cb AS (
  SELECT
    jm.*,
    jm.tr_unp + COALESCE(jm.auj_c, 0) AS unp,
    COALESCE(jm.eff_rt, ar.risk_tier, 'RL-1') AS risk_tier,
    IF(COALESCE(jm.eff_rt, ar.risk_tier, 'RL-1') = 'RL-1', 100, 10) AS min_req,
    CASE COALESCE(jm.eff_rt, ar.risk_tier, 'RL-1')
      WHEN 'RL-1' THEN 0.85
      WHEN 'RL-2' THEN 0.85
      WHEN 'RL-4' THEN 0.75
      WHEN 'RL-5' THEN 0.75
      ELSE 0.80
    END AS req_ac2,
    IF(
      jm.eff_jmr_id IS NULL OR jm.incs OR NOT ((jm.hp_c = 0 OR jm.hok) AND (jm.tp_c = 0 OR jm.tok)),
      CAST(NULL AS FLOAT64),
      COALESCE(jm.wh * LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(jm.h_pr + jm.htnr - 1.0, jm.htpr + jm.htnr - 1.0))), 0.0)
        + COALESCE(jm.wt * LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(jm.t_pr + jm.ttnr - 1.0, jm.ttpr + jm.ttnr - 1.0))), 0.0)
    ) AS st_th,
    IF(
      jm.eff_jmr_id IS NULL OR jm.incs,
      CAST(NULL AS FLOAT64),
      COALESCE(jm.wh * jm.h_pr, 0.0) + COALESCE(jm.wt * jm.t_pr, 0.0)
    ) AS rj_pr,
    IF(
      jm.hp_c > 0 AND jm.hok,
      LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(jm.hp_a + jm.hsp_a - 1.0, jm.hse_a + jm.hsp_a - 1.0))),
      0.0
    ) AS hth_a,
    IF(
      jm.tp_c > 0 AND jm.tok,
      LEAST(1.0, GREATEST(0.0, SAFE_DIVIDE(jm.tp_a + jm.tsp_a - 1.0, jm.tse_a + jm.tsp_a - 1.0))),
      0.0
    ) AS tth_a,
    (
      (ar.validation_expiry_date IS NOT NULL AND ar.validation_expiry_date < CURRENT_DATE('UTC'))
      OR (jm.mexp IS NOT NULL AND jm.mexp < CURRENT_DATE('UTC'))
      OR (jm.ssn IS NOT NULL AND jm.jsn IS NOT NULL AND jm.ssn != jm.jsn)
      OR (jm.sps IS NOT NULL AND jm.jps IS NOT NULL AND jm.sps != jm.jps)
      OR (jm.srv IS NOT NULL AND jm.jrv IS NOT NULL AND jm.srv != jm.jrv)
    ) AS is_st,
    IF(
      jm.saj_u IS NULL OR (COALESCE(jm.has_app_v, FALSE) AND jm.aej_u IS NULL),
      CAST(NULL AS FLOAT64),
      GREATEST(jm.saj_u, COALESCE(jm.aej_u, 0.0))
    ) AS aj_u,
    COALESCE(qc.bq_query_cost_usd, 0.0) AS bq_u,
    COALESCE(ao.otc, 0) AS otc,
    COALESCE(ao.ovc, 0) AS ovc,
    SAFE_DIVIDE(ao.ai_u, NULLIF(ao.ovc, 0)) AS ocpvo_ai,
    IF(
      ao.ai_inf_u IS NULL,
      CAST(NULL AS FLOAT64),
      SAFE_DIVIDE(ao.ai_inf_u + COALESCE(qc.bq_query_cost_usd, 0.0), NULLIF(ao.ovc, 0))
    ) AS ocpvo_u
  FROM jmr AS jm
  LEFT JOIN aa AS ar ON jm.source_region = ar.source_region AND jm.app_id = ar.app_id
  LEFT JOIN `agent_eval.v_bq_query_cost_attribution` AS qc
    ON jm.source_region = qc.source_region AND jm.app_id = qc.apphub_application_id
  LEFT JOIN `${SUMMARY_OUTCOMES_RELATION}` AS ao
    ON jm.source_region = ao.source_region AND jm.app_id = ao.app_id
),
wig AS (
  SELECT
    cb.*,
    IF(
      cb.gac2 IS NULL,
      CAST(NULL AS BOOL),
      cb.opairs >= cb.min_req
      AND cb.gac2 >= cb.req_ac2
      AND COALESCE(cb.bca, 0.0) >= 0.85
      AND (cb.dpairs = 0 OR (cb.dpairs >= cb.min_req AND COALESCE(cb.sac2, 0.0) >= cb.req_ac2))
    ) AS pirr
  FROM cb
),
st AS (
  SELECT
    g.*,
    CASE
      WHEN g.msess > 0 THEN 'MISSING_SESSION_CONTEXT'
      WHEN g.jsmp = 0 THEN 'UNJUDGED'
      WHEN g.is_st THEN 'STALE_CALIBRATION'
      WHEN g.incs
        OR g.st_th IS NULL
        OR g.rj_pr IS NULL
        OR g.jsmp < g.min_req
        OR (g.hp_c > 0 AND g.hj_c < 5)
        OR (g.tp_c > 0 AND g.tj_c < 5)
        OR COALESCE(g.pirr, FALSE) IS FALSE
        OR g.tpr IS NULL
        OR g.tnr IS NULL
        OR (g.tp + g.fn) < 5
        OR (g.tn + g.fp) < 5
        OR g.yj <= 1e-6 THEN 'UNCALIBRATED'
      ELSE 'CALIBRATED'
    END AS cal_st
  FROM wig AS g
),
ci AS (
  SELECT
    s.*,
    IF(s.cal_st != 'CALIBRATED', CAST(NULL AS FLOAT64), s.st_th) AS th_rg,
    COALESCE(
      s.wh * (s.hth_a + 2.0 * 3.841458820694124 * (s.hth_a * s.hv_se - (1.0 - s.hth_a) * s.hv_sp)),
      0.0
    ) + COALESCE(
      s.wt * (s.tth_a + 2.0 * 3.841458820694124 * (s.tth_a * s.tv_se - (1.0 - s.tth_a) * s.tv_sp)),
      0.0
    ) AS ci_ctr,
    SQRT(
      COALESCE(
        POW(s.wh, 2) * SAFE_DIVIDE(
          SAFE_DIVIDE(s.hp_a * (1.0 - s.hp_a), s.hj_c + 3.841458820694124)
            + POW(s.hth_a, 2) * s.hv_se
            + POW(1.0 - s.hth_a, 2) * s.hv_sp,
          POW(s.hse_a + s.hsp_a - 1.0, 2)
        ),
        0.0
      ) + COALESCE(
        POW(s.wt, 2) * SAFE_DIVIDE(
          SAFE_DIVIDE(s.tp_a * (1.0 - s.tp_a), s.tj_c + 3.841458820694124)
            + POW(s.tth_a, 2) * s.tv_se
            + POW(1.0 - s.tth_a, 2) * s.tv_sp,
          POW(s.tse_a + s.tsp_a - 1.0, 2)
        ),
        0.0
      )
    ) AS ci_se,
    (s.pi_u + s.ce_u + s.ag_u + s.aj_u + s.op_u + s.bq_u + s.un_u) AS tot_sp
  FROM st AS s
)
SELECT
  c.source_region,
  c.app_id AS apphub_application_id,
  c.rubric_id,
  c.risk_tier,
  c.req_ac2 AS required_ac2_gate,
  c.tot_t AS total_traces,
  c.prod_t AS production_traces,
  c.r0_pr AS rule0_pass_rate,
  c.ts_r AS tool_success_rate,
  c.p95_ms AS p95_latency_ms,
  c.chr AS avg_cache_hit_ratio,
  c.wbt AS total_weighted_burndown_tokens,
  c.msess AS missing_session_context_count,
  c.jsmp AS judged_samples,
  c.cal_st AS calibration_status,
  c.gac2 AS gwet_ac2,
  c.sac2 AS sme_vs_sme_ac2,
  c.bca AS binary_cutpoint_agreement,
  c.pirr AS passes_irr_gate,
  c.rj_pr AS raw_judge_pass_rate,
  c.th_rg AS calibrated_pass_rate,
  IF(
    c.cal_st != 'CALIBRATED',
    CAST(NULL AS FLOAT64),
    LEAST(1.0, GREATEST(0.0, c.ci_ctr - 1.959963984540054 * c.ci_se))
  ) AS calibrated_ci_95_lower,
  IF(
    c.cal_st != 'CALIBRATED',
    CAST(NULL AS FLOAT64),
    LEAST(1.0, GREATEST(0.0, c.ci_ctr + 1.959963984540054 * c.ci_se))
  ) AS calibrated_ci_95_upper,
  c.unp AS unpriced_spans,
  c.pi_u AS production_inference_usd,
  c.ce_u AS conflict_escalation_usd,
  c.ag_u AS agent_gym_eval_usd,
  c.aj_u AS autorater_judge_usd,
  c.op_u AS optimize_usd,
  c.bq_u AS bq_query_cost_usd,
  c.un_u AS unclassified_usd,
  IF(c.unp > 0, CAST(NULL AS FLOAT64), c.tot_sp) AS total_spend_usd,
  CASE
    WHEN c.unp > 0 OR c.th_rg IS NULL OR c.th_rg <= 0.0 OR c.pr0_t = 0 THEN CAST(NULL AS FLOAT64)
    ELSE SAFE_DIVIDE(c.tot_sp, c.pr0_t * c.th_rg)
  END AS cost_per_verified_outcome_usd,
  c.otc AS outcome_total_count,
  c.ovc AS outcome_verified_count,
  c.ocpvo_ai AS outcome_cost_per_verified_ai_usd,
  c.ocpvo_u AS outcome_cost_per_verified_usd
FROM ci AS c;
