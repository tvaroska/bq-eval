-- Hub Outward Contract Views: Capacity Burndown (Live & Staged), App Risk Governance & LOB Model Lifecycle (`ADR-056`, `ADR-057`, `ADR-058`).
-- Pinned column-for-column against `sql/gold/schema/outward/*.json`; every view keys on `source_region`.
-- Deployed in `gold-hub` and colocated `gold` modes under strict open-only boundaries.

CREATE OR REPLACE VIEW `agent_eval.v_capacity_hourly_burndown_export` AS
SELECT
  w.source_region,
  TIMESTAMP_TRUNC(w.start_time, HOUR) AS usage_hour,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', TIMESTAMP_TRUNC(w.start_time, HOUR)) AS timestamp,
  w.apphub_application_id,
  w.apphub_application_id AS tenant,
  w.model_name,
  w.model_name AS model,
  w.finops_traffic_type,
  w.serving_traffic_type,
  COUNT(DISTINCT w.trace_id) AS distinct_traces,
  COUNT(*) AS span_count,
  COUNTIF(w.status_code = 'OK') AS ok_span_count,
  COUNTIF(w.status_code = 'ERROR') AS error_span_count,
  COUNTIF(w.http_status_code = 429) AS http_429_count,
  COUNTIF(UPPER(COALESCE(w.serving_traffic_type, 'STANDARD')) IN ('PRIORITY', 'STANDARD', 'FLEX')) AS spillover_span_count,
  SUM(w.input_tokens) AS input_tokens,
  SUM(w.cached_input_tokens) AS cached_input_tokens,
  SUM(w.cached_input_tokens) AS cached_tokens,
  SUM(w.cache_write_5m_tokens) AS cache_write_5m_tokens,
  SUM(w.cache_write_1h_tokens) AS cache_write_1h_tokens,
  SUM(w.uncached_input_tokens) AS uncached_input_tokens,
  SUM(w.output_tokens) AS output_tokens,
  SUM(w.thinking_tokens) AS thinking_tokens,
  SUM(w.thinking_tokens) AS thoughts_tokens,
  COUNTIF(w.is_long_context_cliff) AS long_context_cliff_spans,
  SUM(w.weighted_burndown_tokens) AS weighted_burndown_tokens,
  SUM(w.weighted_burndown_tokens) AS precomputed_weighted_burndown_tokens,
  IF(COUNTIF(w.span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(w.span_cost_usd)) AS total_cost_usd
FROM `agent_eval.v_trace_waterfall` AS w
WHERE w.model_name IS NOT NULL
  AND w.model_name != 'none'
GROUP BY
  w.source_region,
  usage_hour,
  timestamp,
  w.apphub_application_id,
  w.model_name,
  w.finops_traffic_type,
  w.serving_traffic_type;

CREATE OR REPLACE VIEW `agent_eval.v_staged_capacity_hourly_burndown_export` AS
SELECT
  ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
  usage_hour,
  timestamp,
  apphub_application_id,
  tenant,
  model_name,
  model,
  finops_traffic_type,
  serving_traffic_type,
  SUM(distinct_traces) AS distinct_traces,
  SUM(span_count) AS span_count,
  SUM(ok_span_count) AS ok_span_count,
  SUM(error_span_count) AS error_span_count,
  SUM(http_429_count) AS http_429_count,
  SUM(spillover_span_count) AS spillover_span_count,
  SUM(input_tokens) AS input_tokens,
  SUM(cached_input_tokens) AS cached_input_tokens,
  SUM(cached_tokens) AS cached_tokens,
  SUM(cache_write_5m_tokens) AS cache_write_5m_tokens,
  SUM(cache_write_1h_tokens) AS cache_write_1h_tokens,
  SUM(uncached_input_tokens) AS uncached_input_tokens,
  SUM(output_tokens) AS output_tokens,
  SUM(thinking_tokens) AS thinking_tokens,
  SUM(thoughts_tokens) AS thoughts_tokens,
  SUM(long_context_cliff_spans) AS long_context_cliff_spans,
  SUM(weighted_burndown_tokens) AS weighted_burndown_tokens,
  SUM(precomputed_weighted_burndown_tokens) AS precomputed_weighted_burndown_tokens,
  IF(COUNTIF(total_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(total_cost_usd)) AS total_cost_usd
FROM `${STAGED_OPEN_KPI_RELATION}`
GROUP BY
  source_region,
  usage_hour,
  timestamp,
  apphub_application_id,
  tenant,
  model_name,
  model,
  finops_traffic_type,
  serving_traffic_type;

CREATE OR REPLACE VIEW `agent_eval.v_app_risk_governance` AS
WITH active_apps AS (
  SELECT
    ${APP_REGISTRY_SOURCE_REGION_EXPR} AS source_region,
    app_id,
    risk_tier,
    effective_from
  FROM `${APP_REGISTRY_RELATION}`
  WHERE effective_to IS NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ${APP_REGISTRY_SOURCE_REGION_EXPR}, app_id
    ORDER BY effective_from DESC
  ) = 1
),
active_wt AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    apphub_application_id,
    autonomy_tier,
    lifecycle_track_policy,
    funded_gsus,
    pt_commitment_months,
    spillover_tier
  FROM `${WORKLOAD_THRESHOLDS_RELATION}`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ${HANDOFF_SOURCE_REGION_EXPR}, apphub_application_id
    ORDER BY updated_at DESC
  ) = 1
),
active_alloc AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    app_id,
    SUM(funded_units) AS alloc_funded_gsus
  FROM `${CAPACITY_ALLOCATIONS_RELATION}`
  WHERE effective_to IS NULL AND app_id IS NOT NULL
  GROUP BY 1, 2
),
app_models AS (
  SELECT
    w.source_region,
    w.apphub_application_id,
    w.model_name,
    ANY_VALUE(w.lifecycle_track) AS model_lifecycle_track,
    COUNT(*) AS model_span_count
  FROM `agent_eval.v_trace_waterfall` AS w
  WHERE w.model_name IS NOT NULL AND w.model_name != 'none'
  GROUP BY 1, 2, 3
),
judged_rubrics AS (
  SELECT DISTINCT source_region, apphub_application_id, rubric_id
  FROM `agent_eval.v_eval_verdicts_text_free`
  WHERE COALESCE(judge_status, 'SCORED') = 'SCORED'
    AND binary_pass IS NOT NULL
    AND NOT COALESCE(is_synthetic, FALSE)
),
rubric_irr_gov AS (
  SELECT
    tet.source_region,
    tet.apphub_application_id,
    CASE
      WHEN jr.rubric_id IS NULL OR COALESCE(cm.opairs, 0) = 0 THEN CAST(NULL AS FLOAT64)
      ELSE cm.gac2
    END AS gwet_ac2,
    CASE
      WHEN jr.rubric_id IS NULL OR COALESCE(cm.opairs, 0) = 0 THEN CAST(NULL AS BOOL)
      ELSE
        cm.opairs >= IF(COALESCE(tet.effective_risk_tier, aa.risk_tier, 'RL-1') = 'RL-1', 100, 10)
        AND cm.gac2
          >= CASE COALESCE(tet.effective_risk_tier, aa.risk_tier, 'RL-1') WHEN 'RL-1' THEN 0.85 WHEN 'RL-2' THEN 0.85 WHEN 'RL-4' THEN 0.75 WHEN 'RL-5' THEN 0.75 ELSE 0.80 END
        AND COALESCE(cm.bca, 0.0) >= 0.85
        AND (
          COALESCE(cm.dpairs, 0) = 0
          OR (
            cm.dpairs >= IF(COALESCE(tet.effective_risk_tier, aa.risk_tier, 'RL-1') = 'RL-1', 100, 10)
            AND COALESCE(cm.sac2, 0.0)
              >= CASE COALESCE(tet.effective_risk_tier, aa.risk_tier, 'RL-1') WHEN 'RL-1' THEN 0.85 WHEN 'RL-2' THEN 0.85 WHEN 'RL-4' THEN 0.75 WHEN 'RL-5' THEN 0.75 ELSE 0.80 END
          )
        )
    END AS passes_irr_gate
  FROM `${TRACE_EFF_TIER_RELATION}` AS tet
  LEFT JOIN active_apps AS aa ON tet.source_region = aa.source_region AND tet.apphub_application_id = aa.app_id
  LEFT JOIN judged_rubrics AS jr ON tet.source_region = jr.source_region AND tet.apphub_application_id = jr.apphub_application_id
  LEFT JOIN `agent_eval.v_eval_calibration_metrics` AS cm
    ON tet.source_region = cm.source_region
    AND tet.apphub_application_id = cm.app_id
    AND jr.rubric_id = cm.rubric_id
),
app_irr AS (
  SELECT
    source_region,
    apphub_application_id,
    CASE
      WHEN COUNTIF(gwet_ac2 IS NULL) > 0 THEN CAST(NULL AS FLOAT64)
      ELSE MIN(gwet_ac2)
    END AS gwet_ac2,
    CASE
      WHEN COUNTIF(passes_irr_gate IS NULL) > 0 THEN CAST(NULL AS BOOL)
      ELSE LOGICAL_AND(passes_irr_gate)
    END AS passes_irr_gate
  FROM rubric_irr_gov
  GROUP BY 1, 2
)
SELECT
  r.source_region,
  r.app_id AS apphub_application_id,
  COALESCE(r.risk_tier, 'RL-3b') AS risk_tier,
  COALESCE(wt.autonomy_tier, 'HUMAN_IN_LOOP') AS autonomy_tier,
  COALESCE(wt.lifecycle_track_policy, 'long_term_ga_only') AS lifecycle_track_policy,
  COALESCE(ca.alloc_funded_gsus, wt.funded_gsus, 0.0) AS funded_gsus,
  COALESCE(wt.pt_commitment_months, 0) AS pt_commitment_months,
  COALESCE(wt.spillover_tier, 'standard') AS spillover_tier,
  am.model_name,
  COALESCE(am.model_lifecycle_track, 'long_term_ga') AS model_lifecycle_track,
  CASE COALESCE(r.risk_tier, 'RL-3b')
    WHEN 'RL-1' THEN 0.85
    WHEN 'RL-2' THEN 0.85
    WHEN 'RL-3a' THEN 0.80
    WHEN 'RL-3b' THEN 0.80
    WHEN 'RL-4' THEN 0.75
    WHEN 'RL-5' THEN 0.75
    ELSE 0.80
  END AS required_ac2_gate,
  s.gwet_ac2,
  IF(
    s.gwet_ac2 IS NULL,
    CAST(NULL AS BOOL),
    COALESCE(s.passes_irr_gate, FALSE)
    AND s.gwet_ac2 >= CASE COALESCE(r.risk_tier, 'RL-3b')
      WHEN 'RL-1' THEN 0.85
      WHEN 'RL-2' THEN 0.85
      WHEN 'RL-3a' THEN 0.80
      WHEN 'RL-3b' THEN 0.80
      WHEN 'RL-4' THEN 0.75
      WHEN 'RL-5' THEN 0.75
      ELSE 0.80
    END
  ) AS passes_ac2_gate,
  NOT (
    (
      COALESCE(wt.pt_commitment_months, 0) >= 3
      OR (COALESCE(ca.alloc_funded_gsus, wt.funded_gsus, 0.0) > 0.0 AND COALESCE(wt.lifecycle_track_policy, 'long_term_ga_only') = 'long_term_ga_only')
    )
    AND COALESCE(am.model_lifecycle_track, 'long_term_ga') IN ('short_term_ga', 'preview', 'legacy_sunset')
  ) AS pt_commitment_allowed
FROM active_apps AS r
LEFT JOIN active_wt AS wt ON r.source_region = wt.source_region AND r.app_id = wt.apphub_application_id
LEFT JOIN active_alloc AS ca ON r.source_region = ca.source_region AND r.app_id = ca.app_id
LEFT JOIN app_models AS am ON r.source_region = am.source_region AND r.app_id = am.apphub_application_id
LEFT JOIN app_irr AS s ON r.source_region = s.source_region AND r.app_id = s.apphub_application_id;

CREATE OR REPLACE VIEW `agent_eval.v_lob_model_lifecycle_export` AS
WITH active_apps AS (
  SELECT ${HANDOFF_SOURCE_REGION_EXPR} AS source_region, app_id, business_unit, risk_tier
  FROM `${APP_REGISTRY_RELATION}`
  WHERE effective_to IS NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY ${HANDOFF_SOURCE_REGION_EXPR}, app_id ORDER BY effective_from DESC) = 1
),
active_allowed AS (
  SELECT
    ${HANDOFF_SOURCE_REGION_EXPR} AS source_region,
    model,
    MAX(lifecycle_tier) AS lifecycle_tier,
    MIN(eol_date) AS eol_date,
    MAX(migration_target_model) AS migration_target_model,
    LOGICAL_AND(zdr_allowed) AS zdr_allowed
  FROM `${ALLOWED_MODELS_RELATION}`
  WHERE effective_to IS NULL
  GROUP BY 1, 2
)
SELECT
  w.source_region,
  COALESCE(ar.business_unit, w.business_unit, 'unassigned_bu') AS business_unit,
  w.apphub_application_id,
  COALESCE(ar.risk_tier, 'RL-3b') AS risk_tier,
  w.model_name,
  w.provider,
  COALESCE(am.lifecycle_tier, w.lifecycle_track, 'long_term_ga') AS lifecycle_track,
  am.eol_date,
  am.migration_target_model,
  COALESCE(am.zdr_allowed, TRUE) AS zdr_allowed,
  COUNT(*) AS call_count,
  SUM(w.weighted_burndown_tokens) AS weighted_burndown_tokens,
  IF(COUNTIF(w.span_cost_usd IS NULL) > 0, CAST(NULL AS FLOAT64), SUM(w.span_cost_usd)) AS total_cost_usd
FROM `agent_eval.v_trace_waterfall` AS w
LEFT JOIN active_apps AS ar ON w.source_region = ar.source_region AND w.apphub_application_id = ar.app_id
LEFT JOIN active_allowed AS am
  ON w.source_region = am.source_region
  AND IF(
    STARTS_WITH(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(w.model_name), r'@.*$', ''), r'^.*/', ''), 'text-embedding-'),
    REGEXP_REPLACE(REGEXP_REPLACE(REGEXP_REPLACE(TRIM(w.model_name), r'@.*$', ''), r'^.*/', ''), r'-(?:ga|rc|qcd|preview)$', ''),
    REGEXP_REPLACE(
      REGEXP_REPLACE(REGEXP_REPLACE(TRIM(w.model_name), r'@.*$', ''), r'^.*/', ''),
      r'-(?:\d{3}|ga|rc|qcd|preview)$',
      ''
    )
  ) = am.model
WHERE w.model_name IS NOT NULL AND w.model_name != 'none'
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10;
