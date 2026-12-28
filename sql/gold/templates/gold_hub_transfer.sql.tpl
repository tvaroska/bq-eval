-- Single Authoritative Region-to-Hub Watermark Transfer Template (`ADR-055`, `ADR-056`, `ADR-057`, `ADR-058`).
-- Rendered identically by Python same-location, Mode-3 GCS bridge, offline runner, and Terraform `templatefile(...)`.
-- The hand-off dataset is the only regional dataset read, so the transfer account needs no other regional grant.
-- Source: ${source_project}.${source_handoff_dataset} -> Hub: ${hub_project}.${hub_handoff_dataset}

-- @section:declarations
DECLARE v_from TIMESTAMP DEFAULT ${from_expr};
DECLARE v_to TIMESTAMP DEFAULT ${to_expr};
-- Expand active lookback to cover late-arriving verdicts, query jobs, and 1m bursts even during narrow windows.
DECLARE v_active_from TIMESTAMP DEFAULT LEAST(v_from, TIMESTAMP_SUB(v_to, INTERVAL ${active_window_hours} HOUR));
DECLARE v_batch STRING DEFAULT ${batch_expr};
-- Epoch floor before a region has any committed Hub transfer batch (`ADR-056`).
DECLARE v_wm_from TIMESTAMP DEFAULT TIMESTAMP '1970-01-01 00:00:00.000000 UTC';
DECLARE v_wm_to TIMESTAMP DEFAULT TIMESTAMP '1970-01-01 00:00:00.000000 UTC';
DECLARE v_refused BOOL DEFAULT FALSE;

-- @section:watermark_lookup
-- Advance from the Hub's last committed staged_at watermark so backfilled or >2h late regional rows are never missed.
SET v_wm_from = COALESCE(
  (
    SELECT MAX(watermark_to_time)
    FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_batches`
    WHERE source_region = '${source_region}'
  ),
  TIMESTAMP '1970-01-01 00:00:00.000000 UTC'
);

-- @section:extract_temp_tables
-- Snapshot all 18 regional hand-off tables into session temp tables before starting the Hub commit transaction.
-- The run log goes first and always carries the region's newest run, whatever the window or watermark.
CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_staging_runs AS
SELECT ${cols_staging_runs}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_staging_runs`
WHERE source_region = '${source_region}'
  AND (
    staged_at > v_wm_from
    OR (window_from_time >= v_from AND window_to_time <= v_to)
    OR staged_at = (
      SELECT MAX(staged_at)
      FROM `${source_project}.${source_handoff_dataset}.gold_handoff_staging_runs`
      WHERE source_region = '${source_region}'
    )
  );

-- A region whose newest staging run was refused could not prove its rows complete, so the other 17 tables
-- bring nothing until a later run succeeds. The run log still crosses: it is how the Hub learns of the refusal.
SET v_refused = COALESCE(
  (
    SELECT LOGICAL_OR(run_status = 'REFUSED')
    FROM _xfer_gold_handoff_staging_runs
    WHERE staged_at = (SELECT MAX(staged_at) FROM _xfer_gold_handoff_staging_runs)
  ),
  FALSE
);

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_trace_eval AS
SELECT ${cols_trace_eval}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_trace_eval`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (
    staged_at > v_wm_from
    OR (window_from_time >= v_from AND window_to_time <= v_to)
    OR (trace_start_time >= v_from AND trace_start_time < v_to)
  );

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_outcomes AS
SELECT ${cols_outcomes}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_outcomes`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (
    staged_at > v_wm_from
    OR (window_from_time >= v_from AND window_to_time <= v_to)
    OR (activity_time >= v_from AND activity_time < v_to)
  );

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_outcome_traces AS
SELECT ${cols_outcome_traces}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_outcome_traces`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (
    staged_at > v_wm_from
    OR (window_from_time >= v_from AND window_to_time <= v_to)
    OR (activity_time >= v_from AND activity_time < v_to)
    OR outcome_id IN (SELECT DISTINCT outcome_id FROM _xfer_gold_handoff_outcomes)
  );

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_tombstones AS
SELECT ${cols_tombstones}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_tombstones`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (staged_at > v_wm_from OR (window_from_time >= v_from AND window_to_time <= v_to));

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_open_waterfall AS
SELECT ${cols_open_waterfall}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_open_waterfall`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (
    staged_at > v_wm_from
    OR (window_from_time >= v_from AND window_to_time <= v_to)
    OR (start_time >= v_from AND start_time < v_to)
  );

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_open_kpi AS
SELECT ${cols_open_kpi}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_open_kpi`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (
    staged_at > v_wm_from
    OR (window_from_time >= v_from AND window_to_time <= v_to)
    OR (usage_hour >= TIMESTAMP_TRUNC(v_from, HOUR) AND usage_hour < TIMESTAMP_ADD(TIMESTAMP_TRUNC(v_to, HOUR), INTERVAL 1 HOUR))
  );

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_request_reconciliation AS
SELECT ${cols_request_reconciliation}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_request_reconciliation`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (
    staged_at > v_wm_from
    OR (window_from_time >= v_from AND window_to_time <= v_to)
    OR (usage_hour >= TIMESTAMP_TRUNC(v_from, HOUR) AND usage_hour < TIMESTAMP_ADD(TIMESTAMP_TRUNC(v_to, HOUR), INTERVAL 1 HOUR))
  );

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_nudge_events AS
SELECT ${cols_nudge_events}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_nudge_events`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (
    staged_at > v_wm_from
    OR (window_from_time >= v_from AND window_to_time <= v_to)
    OR (event_time >= v_from AND event_time < v_to)
  );

-- Verdicts, query jobs and burst metrics: everything staged since the watermark plus the active look-back,
-- which the Hub replaces whole so edits and deletions inside it follow.
CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_eval_verdicts AS
SELECT ${cols_eval_verdicts}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_eval_verdicts`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (staged_at > v_wm_from OR (evaluated_at >= v_active_from AND evaluated_at < v_to));

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_bq_query_jobs AS
SELECT ${cols_bq_query_jobs}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_bq_query_jobs`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (staged_at > v_wm_from OR (created_at >= v_active_from AND created_at < v_to));

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_burst_metrics_1m AS
SELECT ${cols_burst_metrics_1m}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_burst_metrics_1m`
WHERE NOT v_refused
  AND source_region = '${source_region}'
  AND (staged_at > v_wm_from OR (minute_utc >= v_active_from AND minute_utc < v_to));

-- Labels, thresholds and the four catalogues are whole regional snapshots: read whole, replaced whole.
CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_sme_labels AS
SELECT ${cols_sme_labels}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_sme_labels`
WHERE NOT v_refused AND source_region = '${source_region}';

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_app_registry AS
SELECT ${cols_app_registry}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_app_registry`
WHERE NOT v_refused AND source_region = '${source_region}';

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_capacity_pools AS
SELECT ${cols_capacity_pools}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_capacity_pools`
WHERE NOT v_refused AND source_region = '${source_region}';

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_capacity_allocations AS
SELECT ${cols_capacity_allocations}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_capacity_allocations`
WHERE NOT v_refused AND source_region = '${source_region}';

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_allowed_models AS
SELECT ${cols_allowed_models}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_allowed_models`
WHERE NOT v_refused AND source_region = '${source_region}';

CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_workload_thresholds AS
SELECT ${cols_workload_thresholds}
FROM `${source_project}.${source_handoff_dataset}.gold_handoff_workload_thresholds`
WHERE NOT v_refused AND source_region = '${source_region}';

-- @section:commit_transaction
-- The storage bridge runs this section at the Hub without the extract section, so the refusal is read again
-- from the run log that crossed.
SET v_refused = COALESCE(
  (
    SELECT LOGICAL_OR(run_status = 'REFUSED')
    FROM _xfer_gold_handoff_staging_runs
    WHERE staged_at = (SELECT MAX(staged_at) FROM _xfer_gold_handoff_staging_runs)
  ),
  FALSE
);

-- Advance the watermark only as far as both regional writers have published (open 13 tables vs
-- restricted 5 tables); a writer absent from the extract is omitted from MIN so single-writer
-- regions still advance, and a refused region keeps its watermark.
SET v_wm_to = IF(
  v_refused,
  v_wm_from,
  GREATEST(
    v_wm_from,
    COALESCE(
      (
        SELECT MIN(writer_ts)
        FROM (
          SELECT MAX(ts) AS writer_ts
          FROM (
            ${open_writer_watermark_sql}
          )
          UNION ALL
          SELECT MAX(ts) AS writer_ts
          FROM (
            ${restricted_writer_watermark_sql}
          )
        )
      ),
      v_wm_from
    )
  )
);

BEGIN TRANSACTION;
  DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_staging_runs`
  WHERE source_region = '${source_region}'
    AND run_id IN (SELECT DISTINCT run_id FROM _xfer_gold_handoff_staging_runs);
  INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_staging_runs` (${cols_staging_runs})
  SELECT ${cols_staging_runs} FROM _xfer_gold_handoff_staging_runs;

  -- The window-scoped and whole-snapshot deletes below would empty the Hub's copy of a refused region.
  IF NOT v_refused THEN
    -- Upsert tombstones monotonically first (never wiping strictly newer Hub tombstones on older replays)
    -- so both existing and same-batch tombstones guard trace/outcome inserts below.
    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_tombstones`
    WHERE source_region = '${source_region}'
      AND staged_at IN (SELECT DISTINCT staged_at FROM _xfer_gold_handoff_tombstones);
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_tombstones` (${cols_tombstones})
    SELECT ${cols_tombstones} FROM _xfer_gold_handoff_tombstones;

    -- Apply regional deletion tombstones before upserting refreshed slices; guard inserts
    -- against strictly newer Hub tombstones so out-of-order replays cannot resurrect deleted rows.
    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_outcomes`
    WHERE source_region = '${source_region}'
      AND outcome_id IN (SELECT DISTINCT entity_id FROM _xfer_gold_handoff_tombstones WHERE entity_type = 'outcome');

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_outcome_traces`
    WHERE source_region = '${source_region}'
      AND outcome_id IN (SELECT DISTINCT entity_id FROM _xfer_gold_handoff_tombstones WHERE entity_type = 'outcome');

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_trace_eval`
    WHERE source_region = '${source_region}'
      AND trace_id IN (SELECT DISTINCT entity_id FROM _xfer_gold_handoff_tombstones WHERE entity_type = 'trace');

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_trace_eval`
    WHERE source_region = '${source_region}'
      AND (
        (window_from_time >= v_from AND window_to_time <= v_to)
        OR (trace_start_time >= v_from AND trace_start_time < v_to)
        OR trace_id IN (SELECT DISTINCT trace_id FROM _xfer_gold_handoff_trace_eval)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_trace_eval` (${cols_trace_eval})
    SELECT ${cols_trace_eval} FROM _xfer_gold_handoff_trace_eval AS x
    WHERE NOT EXISTS (
      SELECT 1 FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_tombstones` AS tb
      WHERE tb.source_region = '${source_region}' AND tb.entity_type = 'trace'
        AND tb.entity_id = x.trace_id AND tb.staged_at > x.staged_at
    );

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_outcomes`
    WHERE source_region = '${source_region}'
      AND (
        (window_from_time >= v_from AND window_to_time <= v_to)
        OR (activity_time >= v_from AND activity_time < v_to)
        OR outcome_id IN (SELECT DISTINCT outcome_id FROM _xfer_gold_handoff_outcomes)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_outcomes` (${cols_outcomes})
    SELECT ${cols_outcomes} FROM _xfer_gold_handoff_outcomes AS x
    WHERE NOT EXISTS (
      SELECT 1 FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_tombstones` AS tb
      WHERE tb.source_region = '${source_region}' AND tb.entity_type = 'outcome'
        AND tb.entity_id = x.outcome_id AND tb.staged_at > x.staged_at
    );

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_outcome_traces`
    WHERE source_region = '${source_region}'
      AND (
        (window_from_time >= v_from AND window_to_time <= v_to)
        OR (activity_time >= v_from AND activity_time < v_to)
        OR outcome_id IN (SELECT DISTINCT outcome_id FROM _xfer_gold_handoff_outcome_traces)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_outcome_traces` (${cols_outcome_traces})
    SELECT ${cols_outcome_traces} FROM _xfer_gold_handoff_outcome_traces AS x
    WHERE NOT EXISTS (
      SELECT 1 FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_tombstones` AS tb
      WHERE tb.source_region = '${source_region}' AND tb.entity_type = 'outcome'
        AND tb.entity_id = x.outcome_id AND tb.staged_at > x.staged_at
    );

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_eval_verdicts`
    WHERE source_region = '${source_region}'
      AND (
        (evaluated_at >= v_active_from AND evaluated_at < v_to)
        OR eval_id IN (SELECT DISTINCT eval_id FROM _xfer_gold_handoff_eval_verdicts)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_eval_verdicts` (${cols_eval_verdicts})
    SELECT ${cols_eval_verdicts} FROM _xfer_gold_handoff_eval_verdicts;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_sme_labels`
    WHERE source_region = '${source_region}';
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_sme_labels` (${cols_sme_labels})
    SELECT ${cols_sme_labels} FROM _xfer_gold_handoff_sme_labels;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_bq_query_jobs`
    WHERE source_region = '${source_region}'
      AND (
        (created_at >= v_active_from AND created_at < v_to)
        OR job_id IN (SELECT DISTINCT job_id FROM _xfer_gold_handoff_bq_query_jobs)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_bq_query_jobs` (${cols_bq_query_jobs})
    SELECT ${cols_bq_query_jobs} FROM _xfer_gold_handoff_bq_query_jobs;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_open_waterfall`
    WHERE source_region = '${source_region}'
      AND (
        (window_from_time >= v_from AND window_to_time <= v_to)
        OR (start_time >= v_from AND start_time < v_to)
        OR trace_id IN (SELECT DISTINCT trace_id FROM _xfer_gold_handoff_open_waterfall)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_open_waterfall` (${cols_open_waterfall})
    SELECT ${cols_open_waterfall} FROM _xfer_gold_handoff_open_waterfall;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_open_kpi`
    WHERE source_region = '${source_region}'
      AND (
        (window_from_time >= v_from AND window_to_time <= v_to)
        OR usage_hour IN (SELECT DISTINCT usage_hour FROM _xfer_gold_handoff_open_kpi)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_open_kpi` (${cols_open_kpi})
    SELECT ${cols_open_kpi} FROM _xfer_gold_handoff_open_kpi;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_request_reconciliation`
    WHERE source_region = '${source_region}'
      AND (
        (window_from_time >= v_from AND window_to_time <= v_to)
        OR usage_hour IN (SELECT DISTINCT usage_hour FROM _xfer_gold_handoff_request_reconciliation)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_request_reconciliation` (${cols_request_reconciliation})
    SELECT ${cols_request_reconciliation} FROM _xfer_gold_handoff_request_reconciliation;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_nudge_events`
    WHERE source_region = '${source_region}'
      AND (
        (window_from_time >= v_from AND window_to_time <= v_to)
        OR (event_time >= v_from AND event_time < v_to)
        OR event_id IN (SELECT DISTINCT event_id FROM _xfer_gold_handoff_nudge_events)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_nudge_events` (${cols_nudge_events})
    SELECT ${cols_nudge_events} FROM _xfer_gold_handoff_nudge_events;

    -- A minute staged past the watermark may lie outside the active look-back: replace it whole as well.
    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_burst_metrics_1m`
    WHERE source_region = '${source_region}'
      AND (
        (minute_utc >= v_active_from AND minute_utc < v_to)
        OR minute_utc IN (SELECT DISTINCT minute_utc FROM _xfer_gold_handoff_burst_metrics_1m)
      );
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_burst_metrics_1m` (${cols_burst_metrics_1m})
    SELECT ${cols_burst_metrics_1m} FROM _xfer_gold_handoff_burst_metrics_1m;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_app_registry`
    WHERE source_region = '${source_region}';
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_app_registry` (${cols_app_registry})
    SELECT ${cols_app_registry} FROM _xfer_gold_handoff_app_registry;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_capacity_pools`
    WHERE source_region = '${source_region}';
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_capacity_pools` (${cols_capacity_pools})
    SELECT ${cols_capacity_pools} FROM _xfer_gold_handoff_capacity_pools;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_capacity_allocations`
    WHERE source_region = '${source_region}';
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_capacity_allocations` (${cols_capacity_allocations})
    SELECT ${cols_capacity_allocations} FROM _xfer_gold_handoff_capacity_allocations;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_allowed_models`
    WHERE source_region = '${source_region}';
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_allowed_models` (${cols_allowed_models})
    SELECT ${cols_allowed_models} FROM _xfer_gold_handoff_allowed_models;

    DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_workload_thresholds`
    WHERE source_region = '${source_region}';
    INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_workload_thresholds` (${cols_workload_thresholds})
    SELECT ${cols_workload_thresholds} FROM _xfer_gold_handoff_workload_thresholds;
  END IF;

  DELETE FROM `${hub_project}.${hub_handoff_dataset}.gold_handoff_batches`
  WHERE source_region = '${source_region}' AND batch_id = v_batch;
  INSERT INTO `${hub_project}.${hub_handoff_dataset}.gold_handoff_batches` (${cols_batches})
  SELECT
    '${source_region}' AS source_region,
    v_batch AS batch_id,
    v_from AS window_from_time,
    v_to AS window_to_time,
    v_wm_from AS watermark_from_time,
    v_wm_to AS watermark_to_time,
    '${transport_mode}' AS transport_mode,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_trace_eval) AS trace_eval_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_outcomes) AS outcome_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_outcome_traces) AS outcome_trace_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_eval_verdicts) AS eval_verdict_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_sme_labels) AS sme_label_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_bq_query_jobs) AS bq_query_job_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_tombstones) AS tombstone_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_staging_runs) AS staging_run_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_open_waterfall) AS open_waterfall_count,
    (SELECT COUNT(*) FROM _xfer_gold_handoff_open_kpi) AS open_kpi_count,
    -- @expr:manifest_sha256_start
    TO_HEX(SHA256(CONCAT(
      '${source_region}|', v_batch, '|',
      FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S UTC', v_from), '|',
      FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S UTC', v_to), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_trace_eval) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_outcomes) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_outcome_traces) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_eval_verdicts) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_sme_labels) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_bq_query_jobs) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_tombstones) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_staging_runs) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_open_waterfall) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_open_kpi) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_request_reconciliation) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_nudge_events) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_burst_metrics_1m) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_app_registry) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_capacity_pools) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_capacity_allocations) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_allowed_models) AS STRING), '|',
      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_workload_thresholds) AS STRING), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(trace_id, ''), '|', COALESCE(apphub_application_id, ''), '|', COALESCE(business_unit, ''), '|',
          COALESCE(effective_risk_tier, ''), '|', COALESCE(outcome_id, ''), '|',
          CASE WHEN rule0_pass IS NULL THEN '' WHEN rule0_pass THEN '1' ELSE '0' END, '|',
          IF(trace_span_cost_usd IS NULL, '', CAST(CAST(ROUND(trace_span_cost_usd * 1000000.0) AS INT64) AS STRING)), '|',
          IF(weighted_burndown_tokens IS NULL, '', CAST(CAST(ROUND(weighted_burndown_tokens * 1000000.0) AS INT64) AS STRING)), '|',
          COALESCE(CAST(span_count AS STRING), ''), '|', COALESCE(CAST(model_call_count AS STRING), ''), '|',
          CASE WHEN has_trace_payload IS NULL THEN '' WHEN has_trace_payload THEN '1' ELSE '0' END, '|',
          CASE WHEN prior_turn_matched IS NULL THEN '' WHEN prior_turn_matched THEN '1' ELSE '0' END
        ))) AS rh FROM _xfer_gold_handoff_trace_eval
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(outcome_id, ''), '|', COALESCE(apphub_application_id, ''), '|', COALESCE(business_unit, ''), '|',
          COALESCE(outcome_status, ''), '|',
          CASE WHEN is_verified IS NULL THEN '' WHEN is_verified THEN '1' ELSE '0' END, '|',
          COALESCE(CAST(trace_count AS STRING), ''), '|',
          IF(model_cost_usd IS NULL, '', CAST(CAST(ROUND(model_cost_usd * 1000000.0) AS INT64) AS STRING)), '|',
          IF(span_judge_cost_usd IS NULL, '', CAST(CAST(ROUND(span_judge_cost_usd * 1000000.0) AS INT64) AS STRING)), '|',
          IF(ai_cost_usd IS NULL, '', CAST(CAST(ROUND(ai_cost_usd * 1000000.0) AS INT64) AS STRING)), '|',
          IF(infra_cost_usd IS NULL, '', CAST(CAST(ROUND(infra_cost_usd * 1000000.0) AS INT64) AS STRING))
        ))) AS rh FROM _xfer_gold_handoff_outcomes
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(outcome_id, ''), '|', COALESCE(trace_id, ''), '|', COALESCE(business_unit, ''), '|',
          IF(verdict_cost_share IS NULL, '', CAST(CAST(ROUND(verdict_cost_share * 1000000.0) AS INT64) AS STRING))
        ))) AS rh FROM _xfer_gold_handoff_outcome_traces
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(eval_id, ''), '|', COALESCE(trace_id, ''), '|', COALESCE(apphub_application_id, ''), '|',
          COALESCE(rubric_id, ''), '|', COALESCE(rubric_version, ''), '|', COALESCE(judge_model_snapshot_id, ''), '|',
          COALESCE(judge_prompt_sha256, ''), '|', COALESCE(sampling_stratum, ''), '|',
          CASE WHEN rule0_pass IS NULL THEN '' WHEN rule0_pass THEN '1' ELSE '0' END, '|',
          COALESCE(CAST(ordinal_score AS STRING), ''), '|',
          CASE WHEN binary_pass IS NULL THEN '' WHEN binary_pass THEN '1' ELSE '0' END, '|',
          COALESCE(judge_status, ''), '|',
          CASE WHEN is_synthetic IS NULL THEN '' WHEN is_synthetic THEN '1' ELSE '0' END
        ))) AS rh FROM _xfer_gold_handoff_eval_verdicts
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(label_id, ''), '|', COALESCE(trace_id, ''), '|', COALESCE(apphub_application_id, ''), '|',
          COALESCE(rubric_id, ''), '|', COALESCE(rubric_version, ''), '|', COALESCE(rater_a_id, ''), '|',
          COALESCE(rater_b_id, ''), '|', COALESCE(CAST(human_ordinal_score AS STRING), ''), '|',
          CASE WHEN human_pass IS NULL THEN '' WHEN human_pass THEN '1' ELSE '0' END, '|',
          COALESCE(CAST(judge_ordinal_score AS STRING), ''), '|',
          CASE WHEN judge_pass IS NULL THEN '' WHEN judge_pass THEN '1' ELSE '0' END, '|',
          COALESCE(judge_model_snapshot_id, ''), '|', COALESCE(judge_prompt_sha256, ''), '|',
          COALESCE(CAST(validation_expiry_date AS STRING), '')
        ))) AS rh FROM _xfer_gold_handoff_sme_labels
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(job_id, ''), '|', COALESCE(apphub_application_id, ''), '|', COALESCE(outcome_id, ''), '|',
          COALESCE(CAST(total_bytes_billed AS STRING), ''), '|', COALESCE(CAST(total_slot_ms AS STRING), ''), '|',
          COALESCE(pricing_mode, ''), '|',
          IF(query_cost_usd IS NULL, '', CAST(CAST(ROUND(query_cost_usd * 1000000.0) AS INT64) AS STRING))
        ))) AS rh FROM _xfer_gold_handoff_bq_query_jobs
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(entity_type, ''), '|', COALESCE(entity_id, ''), '|', COALESCE(reason, '')
        ))) AS rh FROM _xfer_gold_handoff_tombstones
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(run_id, ''), '|', COALESCE(run_status, ''), '|', COALESCE(refusal_reason, ''), '|',
          COALESCE(CAST(trace_eval_count AS STRING), ''), '|', COALESCE(CAST(outcome_count AS STRING), ''), '|',
          COALESCE(CAST(sanitized_value_count AS STRING), '')
        ))) AS rh FROM _xfer_gold_handoff_staging_runs
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(trace_id, ''), '|', COALESCE(span_id, ''), '|', COALESCE(apphub_application_id, ''), '|',
          COALESCE(model_name, ''), '|', COALESCE(status_code, ''), '|',
          CASE WHEN span_call_ok IS NULL THEN '' WHEN span_call_ok THEN '1' ELSE '0' END, '|',
          COALESCE(serving_traffic_type, ''), '|', COALESCE(CAST(input_tokens AS STRING), ''), '|',
          COALESCE(CAST(output_tokens AS STRING), ''), '|',
          IF(weighted_burndown_tokens IS NULL, '', CAST(CAST(ROUND(weighted_burndown_tokens * 1000000.0) AS INT64) AS STRING)), '|',
          IF(span_cost_usd IS NULL, '', CAST(CAST(ROUND(span_cost_usd * 1000000.0) AS INT64) AS STRING)), '|',
          IF(pt_weighted_burndown_tokens IS NULL, '', CAST(CAST(ROUND(pt_weighted_burndown_tokens * 1000000.0) AS INT64) AS STRING)), '|',
          IF(paygo_weighted_burndown_tokens IS NULL, '', CAST(CAST(ROUND(paygo_weighted_burndown_tokens * 1000000.0) AS INT64) AS STRING)), '|',
          IF(paygo_span_cost_usd IS NULL, '', CAST(CAST(ROUND(paygo_span_cost_usd * 1000000.0) AS INT64) AS STRING))
        ))) AS rh FROM _xfer_gold_handoff_open_waterfall
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          IF(usage_hour IS NULL, '', FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S UTC', usage_hour)), '|',
          COALESCE(apphub_application_id, ''), '|', COALESCE(model_name, ''), '|',
          COALESCE(finops_traffic_type, ''), '|', COALESCE(serving_traffic_type, ''), '|',
          COALESCE(CAST(span_count AS STRING), ''), '|', COALESCE(CAST(input_tokens AS STRING), ''), '|',
          COALESCE(CAST(output_tokens AS STRING), ''), '|',
          IF(weighted_burndown_tokens IS NULL, '', CAST(CAST(ROUND(weighted_burndown_tokens * 1000000.0) AS INT64) AS STRING)), '|',
          IF(total_cost_usd IS NULL, '', CAST(CAST(ROUND(total_cost_usd * 1000000.0) AS INT64) AS STRING))
        ))) AS rh FROM _xfer_gold_handoff_open_kpi
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          IF(usage_hour IS NULL, '', FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S UTC', usage_hour)), '|',
          COALESCE(apphub_application_id, ''), '|', COALESCE(model_name, ''), '|',
          COALESCE(CAST(otel_span_count AS STRING), ''), '|', COALESCE(CAST(server_request_count AS STRING), ''), '|',
          COALESCE(CAST(server_rate_limit_429_count AS STRING), ''), '|', COALESCE(CAST(server_capacity_contention_429_count AS STRING), ''), '|',
          COALESCE(CAST(tier_downgrade_count AS STRING), ''), '|', COALESCE(CAST(tier_backup_escalation_count AS STRING), ''), '|',
          COALESCE(CAST(otel_total_tokens AS STRING), ''), '|', COALESCE(CAST(server_total_tokens AS STRING), ''), '|',
          COALESCE(reconciliation_status, '')
        ))) AS rh FROM _xfer_gold_handoff_request_reconciliation
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(event_id, ''), '|', COALESCE(trace_owner_app_id, ''), '|',
          COALESCE(nudge_id, ''), '|', COALESCE(event_type, ''), '|', COALESCE(feedback_reason, '')
        ))) AS rh FROM _xfer_gold_handoff_nudge_events
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          IF(minute_utc IS NULL, '', FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S UTC', minute_utc)), '|',
          COALESCE(runtime_pool_id, ''), '|', COALESCE(trace_owner_app_id, ''), '|', COALESCE(risk_tier, ''), '|',
          IF(weighted_burndown_units IS NULL, '', CAST(CAST(ROUND(weighted_burndown_units * 1000000.0) AS INT64) AS STRING)), '|',
          IF(committed_capacity_units IS NULL, '', CAST(CAST(ROUND(committed_capacity_units * 1000000.0) AS INT64) AS STRING)), '|',
          IF(peak_burst_ratio IS NULL, '', CAST(CAST(ROUND(peak_burst_ratio * 1000000.0) AS INT64) AS STRING)), '|',
          COALESCE(CAST(http_429_count AS STRING), ''), '|',
          COALESCE(CAST(rate_limit_429_count AS STRING), ''), '|',
          COALESCE(CAST(capacity_contention_429_count AS STRING), '')
        ))) AS rh FROM _xfer_gold_handoff_burst_metrics_1m
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(app_id, ''), '|', COALESCE(apphub_application_id, ''), '|', COALESCE(environment, ''), '|',
          COALESCE(owner, ''), '|', COALESCE(business_unit, ''), '|', COALESCE(risk_tier, ''), '|',
          COALESCE(sampling_mode, ''), '|', COALESCE(CAST(validation_expiry_date AS STRING), '')
        ))) AS rh FROM _xfer_gold_handoff_app_registry
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(order_id, ''), '|', COALESCE(pool_id, ''), '|', COALESCE(runtime_pool_id, ''), '|',
          COALESCE(model, ''), '|', COALESCE(region, ''), '|',
          IF(committed_units IS NULL, '', CAST(CAST(ROUND(committed_units * 1000000.0) AS INT64) AS STRING)), '|',
          IF(unit_rate IS NULL, '', CAST(CAST(ROUND(unit_rate * 1000000.0) AS INT64) AS STRING)), '|',
          IF(reserved_capacity_tpm IS NULL, '', CAST(CAST(ROUND(reserved_capacity_tpm * 1000000.0) AS INT64) AS STRING)), '|',
          COALESCE(renewal_type, ''), '|', COALESCE(CAST(expiry_date AS STRING), '')
        ))) AS rh FROM _xfer_gold_handoff_capacity_pools
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(allocation_id, ''), '|', COALESCE(pool_id, ''), '|', COALESCE(runtime_pool_id, ''), '|',
          COALESCE(app_id, ''), '|', COALESCE(cost_center, ''), '|',
          IF(funded_units IS NULL, '', CAST(CAST(ROUND(funded_units * 1000000.0) AS INT64) AS STRING))
        ))) AS rh FROM _xfer_gold_handoff_capacity_allocations
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(provider, ''), '|', COALESCE(model, ''), '|', COALESCE(region, ''), '|',
          COALESCE(environment, ''), '|', COALESCE(business_unit, ''), '|', COALESCE(risk_tier, ''), '|',
          COALESCE(app_id, ''), '|',
          CASE WHEN is_allowed IS NULL THEN '' WHEN is_allowed THEN '1' ELSE '0' END, '|',
          COALESCE(invokable_status, ''), '|',
          CASE WHEN zdr_allowed IS NULL THEN '' WHEN zdr_allowed THEN '1' ELSE '0' END, '|',
          COALESCE(lifecycle_tier, ''), '|', COALESCE(CAST(eol_date AS STRING), ''), '|',
          COALESCE(migration_target_model, '')
        ))) AS rh FROM _xfer_gold_handoff_allowed_models
      )), 'empty'), '|',
      COALESCE((SELECT TO_HEX(SHA256(STRING_AGG(rh, ',' ORDER BY rh))) FROM (
        SELECT TO_HEX(SHA256(CONCAT(
          COALESCE(apphub_application_id, ''), '|', COALESCE(cost_center, ''), '|',
          IF(sla_latency_ms IS NULL, '', CAST(CAST(ROUND(sla_latency_ms * 1000000.0) AS INT64) AS STRING)), '|',
          COALESCE(CAST(max_tool_calls AS STRING), ''), '|',
          IF(monthly_budget_usd IS NULL, '', CAST(CAST(ROUND(monthly_budget_usd * 1000000.0) AS INT64) AS STRING)), '|',
          CASE WHEN is_external_counterparty IS NULL THEN '' WHEN is_external_counterparty THEN '1' ELSE '0' END, '|',
          IF(funded_gsus IS NULL, '', CAST(CAST(ROUND(funded_gsus * 1000000.0) AS INT64) AS STRING)), '|',
          COALESCE(lifecycle_track_policy, ''), '|',
          IF(effective_from IS NULL, '', FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S UTC', effective_from)), '|',
          IF(effective_to IS NULL, '', FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S UTC', effective_to))
        ))) AS rh FROM _xfer_gold_handoff_workload_thresholds
      )), 'empty')
    )))
    -- @expr:manifest_sha256_end
    AS manifest_sha256,
    CURRENT_TIMESTAMP() AS transferred_at;
COMMIT TRANSACTION;
