-- Hub-Only Effective Risk Tier and Per-Region Hand-Off Health Views (`ADR-055`, `ADR-056`, `ADR-057`).
-- Deployed in `gold-hub` and colocated `gold` modes only; excluded from `regional-eval`.
-- Strict open-only boundary: reads exclusively `${GOLD_HANDOFF_DATASET}` scalar tables.

CREATE OR REPLACE VIEW `agent_eval.v_hub_app_effective_risk_tier` AS
SELECT
  source_region,
  apphub_application_id,
  COUNT(*) AS trace_cnt,
  MIN(COALESCE(effective_risk_tier, risk_tier, 'RL-1')) AS effective_risk_tier
FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval`
WHERE trace_start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR)
  AND trace_start_time < CURRENT_TIMESTAMP()
GROUP BY 1, 2;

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
    COALESCE(sanitized_value_count, 0) AS last_sanitized_value_count,
    staged_at AS last_staging_at
  FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY source_region ORDER BY staged_at DESC, run_id DESC) = 1
),
run_counts AS (
  SELECT
    source_region,
    COUNT(*) AS total_staging_runs,
    COUNTIF(run_status = 'SUCCEEDED') AS succeeded_staging_runs,
    COUNTIF(run_status = 'REFUSED') AS refused_staging_runs,
    SUM(COALESCE(sanitized_value_count, 0)) AS total_sanitized_values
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
  SELECT source_region FROM tomb_counts${HUB_EXPECTED_REGIONS_SQL}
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
  COALESCE(lr.last_sanitized_value_count, 0) AS last_sanitized_value_count,
  COALESCE(rc.total_sanitized_values, 0) AS total_sanitized_values,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), COALESCE(b.last_transferred_at, lr.last_staging_at), MINUTE) AS staleness_minutes,
  CASE
    -- Refusal names what to fix so it beats stalled; stalled must never hide behind degraded or healthy.
    WHEN b.last_transferred_at IS NULL AND lr.last_staging_at IS NULL AND COALESCE(tc.tombstone_count, 0) = 0 THEN 'NEVER_STAGED'
    WHEN COALESCE(lr.last_staging_status, 'UNKNOWN') = 'REFUSED' THEN 'STAGING_REFUSED'
    WHEN b.last_transferred_at IS NULL THEN 'NEVER_TRANSFERRED'
    WHEN TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), COALESCE(b.last_transferred_at, lr.last_staging_at), MINUTE) > ${HANDOFF_STALENESS_MINUTES} THEN 'STALLED'
    WHEN COALESCE(rc.refused_staging_runs, 0) > 0 THEN 'DEGRADED_RECENT_REFUSAL'
    ELSE 'HEALTHY'
  END AS health_status
FROM regions AS r
LEFT JOIN latest_batch AS b ON r.source_region = b.source_region
LEFT JOIN latest_run AS lr ON r.source_region = lr.source_region
LEFT JOIN run_counts AS rc ON r.source_region = rc.source_region
LEFT JOIN tomb_counts AS tc ON r.source_region = tc.source_region;
