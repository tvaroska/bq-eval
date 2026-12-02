-- Gold Shared Region-Keyed Priced Verdicts, SME Calibration, Hub Governance & Health Views (`ADR-054`, `ADR-055`, `ADR-056`).
-- Hand-off table DDL lives in `sql/core/gold_handoff_ddl.sql` under `${GOLD_HANDOFF_DATASET}`.
-- Strict open-only boundary: zero references to `silver_restricted`, `silver_internal`,
-- `agent_eval_internal`, Bronze landing tables, restricted tenant identifiers, or judge rationale text.

CREATE OR REPLACE VIEW `agent_eval.v_eval_verdict_priced` AS
WITH da AS (
  SELECT
    e.*,
    REGEXP_REPLACE(
      REGEXP_REPLACE(REGEXP_REPLACE(TRIM(e.judge_model), r'@.*$', ''), r'^.*/', ''),
      r'-(?:\d{3}|ga|rc|qcd|preview)$',
      ''
    ) AS jmn,
    (COALESCE(e.judge_status, 'SCORED') = 'SCORED' AND e.binary_pass IS NOT NULL) AS sc_ok,
    ROW_NUMBER() OVER (
      PARTITION BY
        e.source_region,
        e.trace_id,
        e.rubric_id,
        IF(
          COALESCE(e.judge_status, 'SCORED') = 'SCORED'
          AND e.binary_pass IS NOT NULL
          AND (e.ordinal_score IS NULL OR e.ordinal_score BETWEEN 1 AND 4),
          0,
          1
        )
      ORDER BY e.evaluated_at DESC
    ) AS lrn
  FROM (
    SELECT *
    FROM `agent_eval.v_eval_verdicts_text_free`
    WHERE NOT COALESCE(is_synthetic, FALSE)
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY source_region, COALESCE(eval_run_id, FORMAT_TIMESTAMP('%Y-%m-%d', evaluated_at)), trace_id, rubric_id
      ORDER BY IF(COALESCE(judge_status, 'SCORED') = 'SCORED' AND binary_pass IS NOT NULL, 0, 1) ASC, evaluated_at DESC
    ) = 1
  ) AS e
)
SELECT
  e.source_region,
  e.eval_id,
  e.eval_run_id,
  e.apphub_application_id,
  e.rubric_id,
  e.rubric_version,
  e.trace_id,
  e.outcome_id,
  e.judge_model_snapshot_id,
  e.judge_prompt_sha256,
  e.evaluated_at,
  e.ordinal_score,
  e.binary_pass,
  e.sc_ok,
  e.lrn,
  (e.sc_ok AND (e.ordinal_score IS NULL OR e.ordinal_score BETWEEN 1 AND 4) AND e.lrn = 1) AS s2,
  IF(
    e.judge_input_tokens IS NULL OR e.judge_output_tokens IS NULL OR (m.model_name IS NULL AND d.model_name IS NULL),
    CAST(NULL AS FLOAT64),
    ((e.judge_input_tokens / 1e6) * COALESCE(m.input_usd_per_1m, d.input_usd_per_1m))
      + (((e.judge_output_tokens + COALESCE(e.judge_thinking_tokens, 0)) / 1e6) * COALESCE(m.output_usd_per_1m, d.output_usd_per_1m))
  ) AS jc
FROM da AS e
LEFT JOIN `agent_eval.model_pricing_catalog` AS m
  ON e.jmn = m.model_name AND e.evaluated_at >= m.effective_start AND e.evaluated_at < m.effective_end
LEFT JOIN `agent_eval.v_default_model_pricing` AS d
  ON e.jmn = d.model_name
QUALIFY ROW_NUMBER() OVER (PARTITION BY e.source_region, e.eval_id ORDER BY m.effective_start DESC, m.effective_end ASC) = 1;

-- Single authoritative per-(source_region, app, rubric) SME calibration, stratum Se/Sp, Gwet AC2, and cut-point agreement view (`ADR-033`, `ADR-056`).
CREATE OR REPLACE VIEW `agent_eval.v_eval_calibration_metrics` AS
WITH src_sme AS (
  SELECT
    ${SME_LABELS_SOURCE_REGION_EXPR} AS source_region,
    apphub_application_id,
    rubric_id,
    rubric_version,
    sampling_stratum,
    rule0_pass,
    rater_a_score,
    rater_b_score,
    human_ordinal_score,
    human_pass,
    judge_ordinal_score,
    judge_pass,
    judge_model_snapshot_id,
    judge_prompt_sha256,
    validation_expiry_date
  FROM `${SME_LABELS_RELATION}`
  WHERE rule0_pass = TRUE
),
ssc AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    sb,
    SAFE_DIVIDE(tp, NULLIF(hp, 0)) AS stpr,
    SAFE_DIVIDE(tn, NULLIF(hn, 0)) AS stnr,
    SAFE_DIVIDE(tp + 1.0, hp + 2.0) AS se_a,
    SAFE_DIVIDE(tn + 1.0, hn + 2.0) AS sp_a,
    SAFE_DIVIDE(SAFE_DIVIDE(tp + 1.0, hp + 2.0) * (1.0 - SAFE_DIVIDE(tp + 1.0, hp + 2.0)), hp + 2.0) AS v_se,
    SAFE_DIVIDE(SAFE_DIVIDE(tn + 1.0, hn + 2.0) * (1.0 - SAFE_DIVIDE(tn + 1.0, hn + 2.0)), hn + 2.0) AS v_sp,
    (
      hp >= 5
      AND hn >= 5
      AND COALESCE(SAFE_DIVIDE(tp, NULLIF(hp, 0)) + SAFE_DIVIDE(tn, NULLIF(hn, 0)) - 1.0, 0.0) > 1e-6
      AND (SAFE_DIVIDE(tp + 1.0, hp + 2.0) + SAFE_DIVIDE(tn + 1.0, hn + 2.0) - 1.0) > 1e-6
    ) AS ok
  FROM (
    SELECT
      source_region,
      apphub_application_id AS app_id,
      rubric_id,
      CASE
        WHEN sampling_stratum IN ('ERROR_OR_SLA_TAIL', 'LOOP_OR_ERROR_TAIL', 'HEALTHY_SLOW') THEN 'T'
        WHEN sampling_stratum IN ('HEALTHY_POPULATION', 'HEALTHY', 'FULL_POPULATION')
          OR STARTS_WITH(COALESCE(sampling_stratum, ''), 'CANARY_') THEN 'H'
      END AS sb,
      COUNTIF(human_pass AND judge_pass) AS tp,
      COUNTIF(NOT human_pass AND NOT judge_pass) AS tn,
      COUNTIF(human_pass) AS hp,
      COUNTIF(NOT human_pass) AS hn
    FROM src_sme
    WHERE sampling_stratum IS NOT NULL
      AND human_pass IS NOT NULL
      AND judge_pass IS NOT NULL
    GROUP BY 1, 2, 3, 4
  )
  WHERE sb IS NOT NULL
),
ssp AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    MAX(IF(sb = 'H', stpr, NULL)) AS htpr,
    MAX(IF(sb = 'H', stnr, NULL)) AS htnr,
    MAX(IF(sb = 'H', se_a, NULL)) AS hse_a,
    MAX(IF(sb = 'H', sp_a, NULL)) AS hsp_a,
    MAX(IF(sb = 'H', v_se, NULL)) AS hv_se,
    MAX(IF(sb = 'H', v_sp, NULL)) AS hv_sp,
    LOGICAL_OR(sb = 'H' AND ok) AS hok,
    MAX(IF(sb = 'T', stpr, NULL)) AS ttpr,
    MAX(IF(sb = 'T', stnr, NULL)) AS ttnr,
    MAX(IF(sb = 'T', se_a, NULL)) AS tse_a,
    MAX(IF(sb = 'T', sp_a, NULL)) AS tsp_a,
    MAX(IF(sb = 'T', v_se, NULL)) AS tv_se,
    MAX(IF(sb = 'T', v_sp, NULL)) AS tv_sp,
    LOGICAL_OR(sb = 'T' AND ok) AS tok
  FROM ssc
  GROUP BY 1, 2, 3
),
so AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    on_c,
    bca,
    pa,
    (26.0 / 27.0) * (p1 * (1.0 - p1) + p2 * (1.0 - p2) + p3 * (1.0 - p3) + p4 * (1.0 - p4)) AS pe
  FROM (
    SELECT
      s.source_region,
      s.apphub_application_id AS app_id,
      s.rubric_id,
      COUNT(*) AS on_c,
      AVG(IF((s.human_ordinal_score >= COALESCE(r.passing_score, 3)) = (s.judge_ordinal_score >= COALESCE(r.passing_score, 3)), 1.0, 0.0)) AS bca,
      AVG(1.0 - POW(CAST(s.human_ordinal_score - s.judge_ordinal_score AS FLOAT64) / 3.0, 2)) AS pa,
      AVG(IF(s.human_ordinal_score = 1, 0.5, 0.0) + IF(s.judge_ordinal_score = 1, 0.5, 0.0)) AS p1,
      AVG(IF(s.human_ordinal_score = 2, 0.5, 0.0) + IF(s.judge_ordinal_score = 2, 0.5, 0.0)) AS p2,
      AVG(IF(s.human_ordinal_score = 3, 0.5, 0.0) + IF(s.judge_ordinal_score = 3, 0.5, 0.0)) AS p3,
      AVG(IF(s.human_ordinal_score = 4, 0.5, 0.0) + IF(s.judge_ordinal_score = 4, 0.5, 0.0)) AS p4
    FROM src_sme AS s
    LEFT JOIN `agent_eval.rubrics` AS r ON s.rubric_id = r.rubric_id
    WHERE s.human_ordinal_score BETWEEN 1 AND 4
      AND s.judge_ordinal_score BETWEEN 1 AND 4
    GROUP BY 1, 2, 3
  )
),
sd AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    dn_c,
    pa,
    (26.0 / 27.0) * (p1 * (1.0 - p1) + p2 * (1.0 - p2) + p3 * (1.0 - p3) + p4 * (1.0 - p4)) AS pe
  FROM (
    SELECT
      source_region,
      apphub_application_id AS app_id,
      rubric_id,
      COUNT(*) AS dn_c,
      AVG(1.0 - POW(CAST(rater_a_score - rater_b_score AS FLOAT64) / 3.0, 2)) AS pa,
      AVG(IF(rater_a_score = 1, 0.5, 0.0) + IF(rater_b_score = 1, 0.5, 0.0)) AS p1,
      AVG(IF(rater_a_score = 2, 0.5, 0.0) + IF(rater_b_score = 2, 0.5, 0.0)) AS p2,
      AVG(IF(rater_a_score = 3, 0.5, 0.0) + IF(rater_b_score = 3, 0.5, 0.0)) AS p3,
      AVG(IF(rater_a_score = 4, 0.5, 0.0) + IF(rater_b_score = 4, 0.5, 0.0)) AS p4
    FROM src_sme
    WHERE rater_a_score BETWEEN 1 AND 4
      AND rater_b_score BETWEEN 1 AND 4
    GROUP BY 1, 2, 3
  )
),
scm AS (
  SELECT
    source_region,
    app_id,
    rubric_id,
    tp,
    fn,
    tn,
    fp,
    SAFE_DIVIDE(tp, NULLIF(tp + fn, 0)) AS tpr,
    SAFE_DIVIDE(tn, NULLIF(tn + fp, 0)) AS tnr,
    mexp,
    ssn,
    sps,
    srv
  FROM (
    SELECT
      source_region,
      apphub_application_id AS app_id,
      rubric_id,
      COUNTIF(hj AND human_pass AND judge_pass) AS tp,
      COUNTIF(hj AND human_pass AND NOT judge_pass) AS fn,
      COUNTIF(hj AND NOT human_pass AND NOT judge_pass) AS tn,
      COUNTIF(hj AND NOT human_pass AND judge_pass) AS fp,
      MIN(validation_expiry_date) AS mexp,
      MAX(judge_model_snapshot_id) AS ssn,
      MAX(judge_prompt_sha256) AS sps,
      MAX(rubric_version) AS srv
    FROM (
      SELECT *, (human_pass IS NOT NULL AND judge_pass IS NOT NULL) AS hj
      FROM src_sme
    )
    GROUP BY 1, 2, 3
  )
)
SELECT
  cm.source_region,
  cm.app_id,
  cm.rubric_id,
  cm.tp,
  cm.fn,
  cm.tn,
  cm.fp,
  cm.tpr,
  cm.tnr,
  (cm.tpr + cm.tnr - 1.0) AS yj,
  cm.mexp,
  cm.ssn,
  cm.sps,
  cm.srv,
  COALESCE(o.on_c, 0) AS opairs,
  o.bca,
  COALESCE(d.dn_c, 0) AS dpairs,
  CASE
    WHEN COALESCE(o.on_c, 0) = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(1.0 - o.pe) < 1e-12 THEN 1.0
    ELSE SAFE_DIVIDE(o.pa - o.pe, 1.0 - o.pe)
  END AS gac2,
  CASE
    WHEN COALESCE(d.dn_c, 0) = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(1.0 - d.pe) < 1e-12 THEN 1.0
    ELSE SAFE_DIVIDE(d.pa - d.pe, 1.0 - d.pe)
  END AS sac2,
  p.htpr,
  p.htnr,
  p.hse_a,
  p.hsp_a,
  p.hv_se,
  p.hv_sp,
  COALESCE(p.hok, FALSE) AS hok,
  p.ttpr,
  p.ttnr,
  p.tse_a,
  p.tsp_a,
  p.tv_se,
  p.tv_sp,
  COALESCE(p.tok, FALSE) AS tok
FROM scm AS cm
LEFT JOIN so AS o ON cm.source_region = o.source_region AND cm.app_id = o.app_id AND cm.rubric_id = o.rubric_id
LEFT JOIN sd AS d ON cm.source_region = d.source_region AND cm.app_id = d.app_id AND cm.rubric_id = d.rubric_id
LEFT JOIN ssp AS p ON cm.source_region = p.source_region AND cm.app_id = p.app_id AND cm.rubric_id = p.rubric_id;

-- Hub-side effective risk tier adapter matching `v_regional_app_effective_risk_tier` without `silver_open`.
CREATE OR REPLACE VIEW `agent_eval.v_hub_app_effective_risk_tier` AS
SELECT
  source_region,
  apphub_application_id,
  COUNT(*) AS trace_cnt,
  MIN(COALESCE(effective_risk_tier, risk_tier, 'RL-3b')) AS effective_risk_tier
FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval`
WHERE trace_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  AND trace_start_time < CURRENT_TIMESTAMP()
GROUP BY 1, 2;

-- Per-region hand-off freshness, staging refusal visibility, and tombstone audit health view (`ADR-056`).
CREATE OR REPLACE VIEW `agent_eval.v_hub_handoff_health` AS
WITH latest_batch AS (
  SELECT
    source_region,
    batch_id AS last_batch_id,
    watermark_from_time AS last_watermark_from_time,
    watermark_to_time AS last_watermark_to_time,
    transport_mode AS last_transport_mode,
    transferred_at AS last_transferred_at
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_batches`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY source_region ORDER BY transferred_at DESC, batch_id DESC) = 1
),
latest_run AS (
  SELECT
    source_region,
    run_id AS last_staging_run_id,
    run_status AS last_staging_status,
    refusal_reason AS last_refusal_reason,
    staged_at AS last_staging_at
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY source_region ORDER BY staged_at DESC, run_id DESC) = 1
),
run_counts AS (
  SELECT
    source_region,
    COUNT(*) AS total_staging_runs,
    COUNTIF(run_status = 'SUCCEEDED') AS succeeded_staging_runs,
    COUNTIF(run_status = 'REFUSED') AS refused_staging_runs
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs`
  WHERE staged_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  GROUP BY 1
),
tomb_counts AS (
  SELECT
    source_region,
    COUNT(*) AS tombstone_count
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_tombstones`
  WHERE staged_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  GROUP BY 1
),
regions AS (
  SELECT source_region FROM latest_batch
  UNION DISTINCT
  SELECT source_region FROM latest_run
  UNION DISTINCT
  SELECT source_region FROM tomb_counts
)
SELECT
  r.source_region,
  b.last_batch_id,
  b.last_transport_mode,
  b.last_watermark_from_time,
  b.last_watermark_to_time,
  b.last_transferred_at,
  lr.last_staging_run_id,
  COALESCE(lr.last_staging_status, 'UNKNOWN') AS last_staging_status,
  lr.last_refusal_reason,
  lr.last_staging_at,
  COALESCE(rc.total_staging_runs, 0) AS total_staging_runs,
  COALESCE(rc.succeeded_staging_runs, 0) AS succeeded_staging_runs,
  COALESCE(rc.refused_staging_runs, 0) AS refused_staging_runs,
  COALESCE(tc.tombstone_count, 0) AS tombstone_count,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), COALESCE(b.last_transferred_at, lr.last_staging_at), MINUTE) AS staleness_minutes,
  CASE
    WHEN COALESCE(lr.last_staging_status, 'UNKNOWN') = 'REFUSED' THEN 'STAGING_REFUSED'
    WHEN b.last_transferred_at IS NULL THEN 'NEVER_TRANSFERRED'
    WHEN COALESCE(rc.refused_staging_runs, 0) > 0 THEN 'DEGRADED_RECENT_REFUSAL'
    ELSE 'HEALTHY'
  END AS health_status
FROM regions AS r
LEFT JOIN latest_batch AS b ON r.source_region = b.source_region
LEFT JOIN latest_run AS lr ON r.source_region = lr.source_region
LEFT JOIN run_counts AS rc ON r.source_region = rc.source_region
LEFT JOIN tomb_counts AS tc ON r.source_region = tc.source_region;
