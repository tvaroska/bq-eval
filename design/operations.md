---
type: atom
up: "bq-eval.md"
tags: [bq-eval, operations]
---

# Operations & Runbook

> Day-1 deployment, scheduled pipelines, hand-off health triage, blind SME calibration, and BigQuery receipt verification across per-region perimeters and regional Gold Hubs (`ADR-048`–`ADR-083`).

## 1. Deployment Topologies (`bq-eval bootstrap`)

Product CLI commands (`bootstrap`, `transfer-handoff`, `capacity-export`, `sme-kit`) run on a base install (`uv sync --frozen`, no `sqlglot` or demo packages); add `--extra runner`, `--extra demo`, or `--extra dev` for the offline SQL runner, demo workbench, or test suite (`ADR-071`). All four modes render from one authoritative `SQL_MANIFEST` (`17` Silver + `35` Gold `.sql` files under `sql/silver/` and `sql/gold/{shared,regional,hub,outward}/`) and one typed `DeploySettings` contract, through the renderer the offline runner also uses (`ADR-062`):

| Mode | Where It Deploys | What It Creates | Primary Callers |
| :--- | :--- | :--- | :--- |
| `--mode silver` | Regional telemetry project | `4` Silver datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`), optional `workflow_events_{sor,platform,app}_dataset` landing datasets, V8 JS JCS UDFs, capacity tables/views, wrapper views | Silver readers, custom add-ons |
| `--mode regional-eval` | Regional perimeter project | Full Silver + regional Gold DDL/gates/judges/quota guard/staging procedures + `agent_eval_handoff` tables + regional outward views (`v_gold_worm_snapshot_candidates`, `v_optimizer_gold_export`) | Regional staging SA, local judges, 2-hop BU/tenant analysts |
| `--mode gold-hub` | Empty standalone `US` or `EU` Hub project (`0` stand-ins) | `agent_eval_handoff` (`19` schema-pinned tables) + `agent_eval.cloud_billing_focus_export` + shared/Hub Gold views (`34` Hub views: `2` static lookup views `v_default_model_pricing` and `v_risk_tier_agreement_gates`, plus `32` `source_region`-keyed views incl. `v_wasted_spend_and_latency_monitoring`, `v_hub_monitoring_hygiene`, `v_hub_three_pool_cost_per_verified_outcome`, `v_focus_billing_reconciliation`, and `v_focus_billing_region_summary`) + Hub outward views (`v_capacity_hourly_burndown_export`, `v_staged_capacity_hourly_burndown_export`, `v_app_risk_governance`, `v_lob_model_lifecycle_export`) | FinOps, fleet SLA dashboards, `capacity-export` |
| `--mode gold` | Co-located single-project sandbox/small estate | Full Silver + regional Gold + Hub Gold + all outward views in one project | Dev, staging, single-region estates |

### Bootstrap & Re-Authorization Sequence

1. **Provision datasets, KMS/WORM, IAM, audit logs, and optional VPC-SC via Terraform (`terraform/main.tf`, `terraform/iam_and_security.tf`, `ADR-077`):**
   - Use `deployment_profile = "regulated_prod"` for production (locks GCS WORM retention, enforces `deletion_protection = true`, requires KMS CMEK, requires non-empty operational service accounts on all four scheduled queries, and auto-enables Data Access audit logs across BigQuery, GCS, and Cloud KMS).
   - By default (`create_service_accounts = true`, `manage_dataset_iam = true`), Terraform provisions four dedicated least-privilege service accounts (`open_staging`, `restricted_staging`, `judge`, and region-hashed `handoff_transfer` in `hub_project_id`) and binds additive `google_bigquery_dataset_iam_member` roles (Open SA has zero grants on `silver_restricted`/`silver_internal`/`agent_eval_internal`; Hub Transfer SA reads regional `agent_eval_handoff` only). Pass explicit `*_service_account_email` overrides or set `create_service_accounts = false` / `manage_dataset_iam = false` in co-located estates.
   - Pass optional `eval_reader_members`, `handoff_reader_members`, and per-tier `workflow_events_{sor,platform,app}_writer_members` lists to bind BI readers and isolated event writers declaratively; set `enable_vpc_sc_perimeter = true` with `project_number` and `vpc_sc_access_policy_id` to attach a dry-run (`vpc_sc_dry_run = true`) or enforced VPC-SC perimeter.
   - **Optional isolated `workflow_events` landing datasets (`ADR-068`):** To isolate event writers by dataset, set `workflow_events_{sor,platform,app}_dataset_id` in Terraform (creating `google_bigquery_dataset.workflow_events_landing`) and pass the matching `workflow_events_{sor,platform,app}_dataset` settings on `DeploySettings` (defaulting to `silver_internal`). Bind `workflow_events_{sor,platform,app}_writer_members` strictly per trust tier; `bq-eval bootstrap --apply` automatically applies 2-hop routine auth (`events_landed`, `trace_aux_agg`, `outcome_links`) on each landing dataset.
   - **Post-bootstrap declarative view authorization (Pass 2):** After `bq-eval bootstrap --apply` creates the Gold views, optionally set `manage_authorized_views = true` in Terraform to manage the 5 `agent_eval_internal` and 3 `silver_internal` `google_bigquery_dataset_access` entries declaratively (matching `build_gold_view_authorizations`).
2. **Validate offline before touching BigQuery:**
   ```bash
   uv run bq-eval bootstrap --mode regional-eval --project-id <region-proj> --source-region us-central1
   uv run bq-eval bootstrap --mode gold-hub --project-id <hub-proj>
   ```
3. **Dry-run and apply (automatic 2-hop routine and view re-authorization):**
   ```bash
   uv run bq-eval bootstrap --mode regional-eval --project-id <region-proj> --location US --source-region us-central1 --rap-grantee group:bq-eval-readers@example.com --apply
   uv run bq-eval bootstrap --mode gold-hub --project-id <hub-proj> --location US --apply
   ```
   - **Critical BigQuery invariant (`ADR-035`):** `CREATE OR REPLACE TABLE FUNCTION` silently drops routine authorization on linked `_AllSpans`/`_AllLogs` datasets while keeping the access entry listed. Always re-apply routine authorizations (`bq-eval bootstrap --apply` does this automatically) after any SQL update.
4. **Seed SCD-2 reference catalogs & entitlements (`silver_ref`, `silver_internal`):**
   - Load `app_registry`, `tools`, `skill_registry`, `capacity_pools`, `capacity_allocations`, and `allowed_models` with valid `(effective_from, effective_to)` windows.
   - Populate `silver_internal.unit_entitlements` with `(principal_email, business_unit, tenant_id)` (`'*'` for BU-wide access; `'__unowned__'` for admin/audit; never assign tenant-scoped rows to the regional staging SA).

## 2. Scheduled Jobs & Transfer Cadence

Production dashboards must read **staged** (`v_staged_agent_eval_and_finops_summary`, `~1.6s` in `--mode regional-eval`/`--mode gold`) or **Hub** (`v_agent_eval_and_finops_summary` in standalone `--mode gold-hub`, `~1.2s`; aliased as `v_hub_agent_eval_and_finops_summary` in co-located `--mode gold`) summaries rather than unmaterialized regional live `v_agent_eval_and_finops_summary` (which hits BigQuery's single-view planner complexity ceiling when combining restricted trace-payload TVFs and outcome roll-ups).

| Job | Cadence | Service Account | Action |
| :--- | :--- | :--- | :--- |
| `refresh_gold_open_staging` (`terraform/main.tf`) | Every `5–15m` | Open-only staging SA (reads `silver_open`, `silver_ref` and `agent_eval`; zero `silver_restricted` / `silver_internal` access) | Refreshes `gold_staged_open_{waterfall,kpi}` and publishes 13 of the 18 transferred hand-off tables in one transaction: `gold_handoff_{open_waterfall,open_kpi,request_reconciliation,nudge_events}` plus the nine copies `gold_handoff_{eval_verdicts,sme_labels,bq_query_jobs,burst_metrics_1m,workload_thresholds,app_registry,capacity_pools,capacity_allocations,allowed_models}` |
| `refresh_gold_restricted_staging` (`terraform/main.tf`) | Every `5–15m` | Single regional all-unit staging SA (`tenant_id = '*'` across all BUs + `'__unowned__'`) | Runs completeness guards, refreshes hidden `agent_eval_internal.gold_staged_*` (behind 2-hop `v_staged_*` views), writes tenant-free hand-off rows, tombstones, and `gold_handoff_staging_runs` |
| `bq-eval transfer-handoff` / `hub_handoff_transfer` (`terraform/main.tf`) | Every `15–60m` per region | Hub transfer SA (`READER` on regional `agent_eval_handoff` only; job creation and `EDITOR` on Hub `agent_eval_handoff`; `gcs_bridge` adds job creation in the regional project, write to the staging prefix and Hub read of it) | Executes `sql/gold/templates/gold_hub_transfer.sql.tpl`, which reads the regional hand-off dataset only, advancing from the region's `gold_handoff_batches` watermark (`bq_same_location` for same-location projects; `gcs_bridge` Parquet for cross-location/sovereign regions) |
| `run_daily_quota_guarded_judge` (`terraform/main.tf`) | Daily / hourly | Regional judge SA (`silver_restricted` reader + Vertex AI connection user) | Runs `AI.GENERATE_TABLE` (or Preview `AI.EVALUATE_AGENT` when allow-listed) inside per-app token caps |
| `bq_query_jobs` sync *(external customer job; not provisioned by `terraform/main.tf`)* | Hourly | Billing reader SA | Syncs `INFORMATION_SCHEMA.JOBS_BY_PROJECT` rows into regional `agent_eval.bq_query_jobs` |
| `cloud_billing_focus_export` sync (`build_focus_billing_sync_sql`, `ADR-077`) | Daily / hourly on Hub | Hub billing reader SA | Runs idempotent natural-grain `MERGE` from Google Cloud's BigQuery `FOCUS 1.2` export (`gcp_billing_export_focus_*`) into `agent_eval.cloud_billing_focus_export` so `v_focus_billing_reconciliation` and `v_focus_billing_region_summary` reconcile modeled 3-pool spend against invoiced/net-realized spend (`<= 2.0%` tolerance) |

### Manual Watermark Transfer Commands

```bash
# Same-location BigQuery SQL transfer (renders & runs sql/gold/templates/gold_hub_transfer.sql.tpl):
uv run bq-eval transfer-handoff \
  --source-region us-central1 \
  --from-time 2026-11-25T09:00:00Z --to-time 2026-11-25T11:00:00Z \
  --source-project <region-proj> --hub-project <hub-proj> --apply

# Cross-location / sovereign Mode-3 GCS Parquet bridge:
uv run bq-eval transfer-handoff \
  --source-region europe-west2 \
  --from-time 2026-11-25T09:00:00Z --to-time 2026-11-25T11:00:00Z \
  --source-project <region-proj> --hub-project <hub-proj> \
  --transport gcs_bridge --staging-gcs-uri gs://<hub-bridge-bucket>/handoff --apply
```

Transfers are idempotent per `(source_region, window_from_time, window_to_time)`: re-running a window deletes and replaces only that region's affected keys inside one BigQuery `BEGIN TRANSACTION / COMMIT TRANSACTION` block while verifying the 18-table `manifest_sha256`, advancing a low-water watermark across the open (13-table) and restricted (5-table) writers (`ADR-068`), and applying monotonic tombstone guards (`tb.staged_at > x.staged_at`). Backfilling an older window via `refresh_gold_restricted_staging` evaluates outcome merges and late links at the high-water succeeded `window_to_time` (`v_outcome_as_of`) so later merges and links are never rewound while `gold_handoff_staging_runs` history is retained.

### Upgrading an Existing Deployment (`ADR-061`)

Nine hand-off tables gained the column `staged_at`: `gold_handoff_{eval_verdicts,sme_labels,bq_query_jobs,burst_metrics_1m,workload_thresholds,app_registry,capacity_pools,capacity_allocations,allowed_models}`. `CREATE TABLE IF NOT EXISTS` does not add a column and `ALTER` on hand-off tables is not allowed, so an existing region and Hub take these steps once, with the scheduled staging and transfer jobs paused:

1. Drop the nine tables in the regional hand-off dataset and in the Hub hand-off dataset.
2. Run the bootstrap again with `--apply`, in the region (`--mode regional-eval`) and at the Hub (`--mode gold-hub`); it recreates the nine tables with `staged_at`.
3. Apply Terraform again so the scheduled transfer query is rendered from the new template, and reduce the transfer account's regional grant to the hand-off dataset.
4. Run `refresh_gold_open_staging` once, then one `transfer-handoff`. The staging run refills the nine regional tables and the transfer refills the Hub.

Verdicts, query jobs and burst minutes older than the staging look-back (`gold_lookback_hours`, default `720`) come back only if that staging run's window starts earlier. A script that passes `--source-gold-dataset`, `--source-silver-ref-dataset` or `--source-silver-open-dataset` to `transfer-handoff` fails: the three flags are gone. These steps were read from the SQL and the contract; they have not been run on BigQuery or Terraform.

### Upgrading an Existing Deployment (`ADR-063`, `ADR-066`)

Two steps, once per region. They were read from the SQL; they have not been run on BigQuery or Terraform.

1. **Authorize the calibration status view.** The views `v_live_judge_calibration_status`, `v_staged_judge_calibration_status` and `v_hub_judge_calibration_status` now read the traces relation, the registry and the hand-off tables in the summary's place. A deployment that authorized the summary view on a dataset authorizes the status view of the same variant on that dataset too; the repository's authorization lists name neither view. Routine authorizations are applied again as after any SQL update: the function that reads the trace and log datasets for events is now `events_landed`, and `gold_trace_rule_gate` reads `silver_open` and `silver_ref`.
2. **Empty the region's hand-off rows and stage again.** An id that fails the string rule and was staged before this change stays at the Hub under its old value and arrives again under its digest, so that outcome or trace exists twice. With the scheduled staging and transfer jobs paused, delete the region's rows from the transferred hand-off tables, in the regional hand-off dataset and in the Hub copy, then run `refresh_gold_open_staging` and `refresh_gold_restricted_staging` once and one `transfer-handoff`. Rows older than the staging look-back (`gold_lookback_hours`, default `720`) come back only if that staging run's window starts earlier. Whether the Hub's batch log needs a reset for this was not checked.

After the upgrade a reader of `v_outcomes.is_verified` or of a verified count must accept `NULL` (`ADR-065`). An allow-list rule is closed by setting `effective_to`; a rule edited in place or deleted changes old windows when they are evaluated again (`ADR-067`).

## 3. Monitoring `v_hub_handoff_health` & Incident Triage

- **Hub view (`--mode gold-hub` / `--mode gold`):** `SELECT * FROM <hub_project>.agent_eval.v_hub_handoff_health ORDER BY source_region;` — exposes `health_status`, `staleness_minutes`, `last_staging_status`, and `last_refusal_reason` across all seen regions plus any regions configured via `hub_expected_regions` on `DeploySettings` (`ADR-068`).
- **Regional view (`--mode regional-eval`):** `SELECT * FROM <region_project>.agent_eval.v_regional_handoff_staging_health;` — exposes `staging_health_status`, `staging_staleness_minutes`, `last_staging_status`, and `last_refusal_reason` (same states except `NEVER_TRANSFERRED`, since no Hub batch table exists in the region).

| Status (`health_status` / `staging_health_status`) | Meaning | Diagnostic Query & Recovery |
| :--- | :--- | :--- |
| `NEVER_STAGED` | Expected region (via `hub_expected_regions`) or empty regional log has zero staging runs, batches, and tombstones | Verify `refresh_gold_open_staging` and `refresh_gold_restricted_staging` schedules and IAM in the region, then run both once and run `transfer-handoff`. |
| `STAGING_REFUSED` | Latest regional staging run failed a completeness guard (`run_status = 'REFUSED'`); transfer brings the run log only while the other 17 tables and watermark hold (`ADR-061`). Ranks ahead of `STALLED` so operators see the root cause. | Query `SELECT staged_at, run_status, refusal_reason FROM <region>.agent_eval_handoff.gold_handoff_staging_runs ORDER BY staged_at DESC LIMIT 10` (also shown in `last_refusal_reason`), apply the exact fix below for `refusal_reason`, re-run `refresh_gold_restricted_staging`, then re-run `transfer-handoff`. |
| `NEVER_TRANSFERRED` *(Hub view only)* | Staging runs or tombstones exist for `source_region`, but zero rows exist in `gold_handoff_batches` | Run an initial `bq-eval transfer-handoff --apply` for the region and confirm `v_hub_handoff_health` transitions to `HEALTHY`. |
| `STALLED` | `staleness_minutes` (Hub) or `staging_staleness_minutes` (regional) exceeds `handoff_staleness_minutes` (default `120` min; `ADR-068`) | Check Cloud Scheduler / BigQuery Data Transfer logs, regional staging job history, transfer SA read grant on regional `agent_eval_handoff`, and `gcs_bridge` bucket permissions, then re-run staging and `transfer-handoff`. |
| `DEGRADED_RECENT_REFUSAL` | Latest staging run succeeded and is within `handoff_staleness_minutes`, but earlier `REFUSED` runs remain in `gold_handoff_staging_runs` within the look-back window | Confirm `gold_handoff_staging_runs` (`ORDER BY staged_at DESC`) has no skipped `[window_from_time, window_to_time)` windows; backfill any skipped window via `refresh_gold_restricted_staging` (safe via `v_outcome_as_of`), then run `transfer-handoff`. |
| `HEALTHY` | Latest staging run succeeded, at least one batch transferred (Hub), within `handoff_staleness_minutes` (`120` min default), and zero recent refusals | Routine monitoring only; track `staleness_minutes` / `staging_staleness_minutes` trend. |

### Actionable Fixes by `gold_handoff_staging_runs.refusal_reason`

1. **`caller has zero unit_entitlements`:** Insert `(principal_email, business_unit, '*')` rows for the regional staging SA in `silver_internal.unit_entitlements` covering every active business unit plus `'__unowned__'`.
2. **`tenant-scoped caller cannot publish full-unit or tenant-free hand-off rows`:** Replace any non-`'*'` `tenant_id` entitlement row for the staging SA in `silver_internal.unit_entitlements` with `tenant_id = '*'`.
3. **`open vs restricted settled trace count mismatch for entitled units`:** Verify `silver_restricted` routine authorizations on `_AllSpans` and `silver_internal`, confirm `unit_entitlements` covers all active BUs, wait one settle cycle if caused by late span arrival, and re-run `refresh_gold_restricted_staging`.
4. **`active outcome(s) span business units outside caller entitlements`:** Add `tenant_id = '*'` entitlements in `silver_internal.unit_entitlements` for every business unit participating in cross-BU outcomes (plus `'__unowned__'`), then re-run `refresh_gold_restricted_staging`.
5. **`settled outcome trace(s) visible in silver_open are missing from silver_restricted`:** Re-apply routine authorizations (`bq-eval bootstrap --mode regional-eval --project-id <region-proj> --source-region <region> --apply`) and verify `unit_entitlements` covers the look-back window's units, then re-run `refresh_gold_restricted_staging`.

## 4. Blind Dual-Human SME Calibration Workflow

Scorecard calibration stays **fail-closed** (`NULL` calibrated pass rates and `CPVO`) until blind dual-human SME sheets meet risk-tier `AC2` (`RL-1/2 >= 0.85`, `RL-3 >= 0.80`, `RL-4/5 >= 0.75`), binary cut-point agreement (`>= 0.85`), and sample floors (`>= 100` regulated `RL-1`/`RL-2`, `>= 10` lower `RL-3`..`RL-5`; `ADR-078`). File/CSV/HTML I/O lives in `bq_eval/cli/sme_io.py` (also wrapped by `scripts/blind_sme_kit.py`), while pure scoring and SQL generation live in `bq_eval/core/engine/sme_kit.py` (`ADR-071`).

1. **Export in-region blind cases** (writes `rater_a_blind_sheet.csv`, `rater_b_blind_sheet.csv`, offline workbench HTML, and a `0600` sealed key map; raw prompts stay in-region):
   ```bash
   uv run bq-eval sme-kit export \
     --traces-jsonl <regional_traces.jsonl> \
     --out-dir <in_region_kit_dir> \
     --sealed-key-out <in_region_sealed_key.json>
   ```
2. **Collect two independent human rater sheets** using the bundled offline HTML workbench or the exported `rater_a_blind_sheet.csv` and `rater_b_blind_sheet.csv` templates inside `<in_region_kit_dir>`.
3. **Import and generate regional `agent_eval.sme_labels` SQL load script:**
   ```bash
   uv run bq-eval sme-kit import \
     --rater-a-csv <in_region_kit_dir>/rater_a_blind_sheet.csv \
     --rater-b-csv <in_region_kit_dir>/rater_b_blind_sheet.csv \
     --rater-a-id sme-a --rater-b-id sme-b \
     --sealed-key <in_region_sealed_key.json> \
     --receipt-out <in_region_kit_dir>/receipt.json \
     --bq-sql-out <in_region_kit_dir>/load_sme_labels.sql
   ```
4. **Verify calibration propagation:** Run `transfer-handoff` and query `v_eval_calibration_metrics` per `(source_region, apphub_application_id, rubric_id)` confirming `passes_irr_gate = TRUE` and `calibration_status = 'CALIBRATED'`.

## 5. Outward Consumers & BigQuery Receipt Verification

- **Capacity v1.3 export (`capacity` repo contract):**
  ```bash
  uv run bq-eval capacity-export \
    --project-id <hub-proj> --dataset-id agent_eval \
    --gold-handoff-dataset agent_eval_handoff --prefer-staged
  ```
  Every section of the `v1.3` envelope (`three_pool_chargeback.rows`, per-region `residual_schedule_requests`, `burst_metrics_1m`, `app_risk_governance`, `lob_model_lifecycle`) carries explicit `source_region` without mutating `apphub_application_id` or pooling cross-region TPM. The reservation given with `--provisioned-gsus` (and `--reserved-fixed-cost-usd`, `--reserved-pt-capacity-tokens`) is one reservation split between the regions: each region is charged and sized against its own slice, and a region without a sizing request is listed in `regions_without_schedule_request` (`ADR-059`).
- **Regulated WORM snapshots:** Export rows from regional `v_gold_worm_snapshot_candidates` (which includes `source_region` and `snapshot_sha256`) to the retention-locked GCS WORM bucket provisioned by `terraform/main.tf` while keeping per-subject RTBF DEKs in regional KMS.
- **Two-project live BigQuery proof (`ADR-072`):** Run the automated region-to-hub proof driver (provisions labelled `bq_eval_proof=region_hub_live` datasets, impersonates an ephemeral transfer SA with read on regional `agent_eval_handoff` only, runs same-location and `gcs_bridge` parity checks, writes `benchmarks/results/region_hub_live_receipt.json`, and tears down resources unless `--keep` is passed; use `--teardown-only` to clean up after an interrupted run):
  ```bash
  uv run python -B scripts/run_region_hub_live_proof.py \
    --region-project <region-proj> --hub-project <hub-proj> \
    --location US --source-region us-central1 --log-out /tmp/region_hub_live.log
  ```
- **Live BigQuery receipt freshness (`sql_file_sha256` covers `sql/**/*.sql` and `sql/**/*.tpl`):**
  - Never overwrite historical `sql_file_sha256` entries in `benchmarks/results/m20_silver_gold_live_receipt.json` without executing a new live BigQuery proof. When SQL changes before the next live run, keep the historical hashes intact with `"sql_changed_since_live_capture": true` and a descriptive `"live_capture_scope"`.
  - After a live two-project dry-run and apply, regenerate both receipts and `benchmarks/results/SHA256SUMS`:
    ```bash
    uv run python -m scripts.bq_dry_run --project-id <region-proj> --hub-project-id <hub-proj> --receipt-out benchmarks/results/bq_dry_run_receipt.json
    uv run python -m scripts.write_live_receipt --live-input <live_capture.json>
    ```

## 6. Record of the Two-Project Region-to-Hub Live Run (measured 2026-12-01, `ADR-056`)

Record of a past run, kept as measured.

- **Live capture scope (`3a1f689`, pre-`ADR-057`):** The live measurements below were captured on commit `3a1f689` (`m20_silver_gold_live_receipt.json`, `"sql_changed_since_live_capture": true`). Subsequent `ADR-057` Gold SQL reorganization (`sql/gold/{shared,regional,hub,outward}/`), per-region Hub key expansion across all `26` non-pricing Hub views, unused-object removal, and readable `eval_gates.sql` rewrite are verified via the offline BigQuery-SQL runner and schema/AST/Terraform gates pending the next live BigQuery dry-run/apply.
- **Split deploy modes & zero stand-ins (`3a1f689`):** Deployed `--mode regional-eval --apply` (`169` statements, `685` Silver schema columns) into a regional BigQuery project and `--mode gold-hub --apply` (`62` statements, `404` schema columns, `0` stand-in tables) into an empty Hub project (`US`), both passing with zero errors (`benchmarks/results/m20_silver_gold_live_receipt.json`, bound to `sql_file_sha256` alongside `benchmarks/results/bq_dry_run_receipt.json`).
- **Watermark transfer parity (`bq_same_location` + `gcs_bridge`):** Executed regional single all-unit staging (`refresh_gold_open_staging` + `refresh_gold_restricted_staging`), then transferred all `18` scalar hand-off tables + `gold_handoff_batches` (`19` schemas) across the two projects via both `bq_same_location` and Mode-3 `gcs_bridge` Parquet transport. `v_staged_agent_eval_and_finops_summary` (region) and standalone Hub `v_agent_eval_and_finops_summary` (aliased as `v_hub_agent_eval_and_finops_summary` in co-located `--mode gold`) matched bit-exact across all `37` columns (`12` traces, `12` judged, `CALIBRATED`, `7` verified outcomes, `0.00433993 USD` CPVO), `v_enterprise_cost_per_verified_outcome` matched `v_hub_cost_per_verified_outcome`, `v_hub_handoff_health` reported `HEALTHY`, and all standalone Hub FinOps views populated without Silver dependencies.
- **Unmaterialized live summary planner ceiling:** Live unmaterialized `v_live_summary_trace_eval` (`30.4 s`), `v_live_outcome_slices` (`55.5 s`), `v_live_outcome_traces` (`7.6 s`), `v_live_outcome_rollup` (`48.0 s`), `v_outcomes` (`68.6 s`), and `v_skill_lineage_roi` all execute cleanly on BigQuery. Combining both unmaterialized restricted trace-payload TVFs and multi-span outcome roll-up inside unmaterialized regional live `v_agent_eval_and_finops_summary` exceeds BigQuery's single-view query-planning ceiling (`Not enough resources for query planning - query is too complex`), confirming why production dashboards read staged `v_staged_agent_eval_and_finops_summary` (`~1.6 s`) or standalone Hub `v_agent_eval_and_finops_summary` (`~1.2 s`; `v_hub_agent_eval_and_finops_summary` in `--mode gold`).
- **Since this run (clean-commit live proof measured 2026-12-13 on `935aa2e`, `v0.7.0-rc3`, `ADR-072`–`ADR-075`, `benchmarks/results/region_hub_live_receipt.json`):** Re-executed end-to-end across two US BigQuery projects (`git_dirty: false`, `sql_changed_since_live_capture: false`, exact SHA-256 across all `52` `.sql`/`.tpl` files: `17` Silver, `33` Gold incl. `regional_nines_and_frontier.sql`, `1` transfer `.tpl`, `1` demo loadgen; supersedes 2026-12-05 `19bcec3`): deployed `regional-eval` (`187` stmts, `0` failed) and empty `gold-hub` (`56` stmts, `0` stand-ins), verified `staged_summary_parity` (`v_agent_eval_and_finops_summary` on Hub matched regional `v_staged_agent_eval_and_finops_summary` bit-exact across `2` rows and `0` diff columns), passed `events_open_3level` (`5` rows), `rule_gate_chain` (`9` rows), `timestamp_tvf_column` (`2` rows), `step3_uncalibrated_null_check` (`0` non-`NULL` uncalibrated rows), and `hub_health_sanitization_check` (`1` row), ran impersonated `bq_same_location` and non-empty `gcs_bridge` Parquet transfers with `AccessDenied` on `agent_eval_internal.eval_results` and `silver_restricted`, audited `0` free-text leaks across all `18` Hub tables (`region_restricted_present: true`), queried all `29` Hub views cleanly (`13` matched `equal` against region incl. 2-hop `v_eval_verdicts_text_free`, `15` Hub-only populated incl. `v_focus_three_pool_hourly_chargeback`, `v_app_risk_governance`, `v_lob_model_lifecycle_export`, `1` `PlanError` on unmaterialized regional `v_agent_eval_and_finops_summary` while Hub returned `2` rows), confirmed unmaterialized regional live sub-views `v_live_outcome_rollup`, `v_outcomes`, and `v_skill_lineage_roi` stay `PlanError`, and completed spotless auto-teardown of all `11` datasets, ephemeral transfer SA, and bridge bucket ([open questions](../specs/open-questions.md)).
- **Latest clean-commit live proof (`proof09`, measured 2026-12-23 on `4f58874`, `M19-F` + `M19.5`/`ADR-083`, `benchmarks/results/region_hub_live_receipt.json`; supersedes 2026-12-18 `proof08` on `693942c`):** Re-executed end-to-end across two US BigQuery projects (`git_dirty: false`, `sql_changed_since_live_capture: false`, exact SHA-256 across all `54` `.sql`/`.tpl` files): deployed `regional-eval` (`198` stmts, `0` failed) and empty `gold-hub` (`62` stmts, `0` stand-ins), matched `staged_summary_parity` bit-exact (`2` rows, `0` diffs), passed impersonated `bq_same_location` and `gcs_bridge` transfers (`AccessDenied` on `agent_eval_internal.eval_results` and `silver_restricted`), audited `0` free-text leaks across all `18` Hub tables, executed all `34/34` Hub views cleanly (incl. `M19.5` `v_wasted_spend_and_latency_monitoring` `2` rows `equal`, `v_hub_monitoring_hygiene` `2` rows, `v_live_slo_and_429_breaches` `2` rows, `finops_cost.sql` `v_focus_three_pool_hourly_chargeback` `3` rows, `v_hub_three_pool_cost_per_verified_outcome` `2` rows, `v_focus_billing_reconciliation` `3` rows, `v_focus_billing_region_summary` `1` row, `v_default_model_pricing` `11` rows `equal`, and Hub `v_step3_policy_nfr_gate` `0` rows — while unmaterialized regional live `v_step3_policy_nfr_gate`, `v_agent_eval_and_finops_summary`, `v_live_outcome_rollup`, `v_outcomes`, and `v_skill_lineage_roi` stay `PlanError`), and completed clean auto-teardown of all `11` datasets, ephemeral SA, and bridge bucket.
- **EU pair, live Terraform & non-owner routine-auth proof (measured 2026-12-18 on `1f6c0cb`):** Re-ran `run_region_hub_live_proof.py` across two EU BigQuery projects (`location: EU`, `source_region: europe-west1`, `euproof01`), reproducing identical `191`/`60` statement deploys, `0` stand-ins, `staged_summary_parity` `equal` (`2` rows, `0` diffs), both `bq_same_location` and EU `gcs_bridge` Parquet transfers, `AccessDenied` on `agent_eval_internal.eval_results` and `silver_restricted`, `0` free-text leaks across `18` Hub tables, and `32/32` Hub views cleanly. Verified non-owner routine auth on the live EU datasets with zero-Bronze SAs: `silver_open.events_open` (via `events_base` -> `events_landed`) returned `200`/`5` rows (`403` on direct `_AllSpans`, `_AllLogs`, `events_landed`), and a fresh SA with `READER` only on `agent_eval` + `silver_restricted` + `rap_unit_entitlements` returned `200`/`9` rows on both `gold_trace_rule_gate` and `gold_trace_sql_evaluation` (`403` on direct Bronze, `silver_internal`, `silver_ref`, and `silver_open`; failed closed to `0` rows outside `rap_unit_entitlements_caller`). Executed live `terraform apply` + `0`-drift re-plan + `terraform destroy` (`54/54` resources: `4` Silver + `3` Gold datasets, `3` Split-SA accounts with additive ACLs, `3` Data Access audit configs, Vertex connection, CEL BigLake IAM, Hive BigLake `shape3_payloads`, WORM bucket, regional Cloud Logging bucket `bq_eval_logs` + `obs_logs` linked dataset, and `3` hibernated schedules), fixing regional `log_bucket_id` (`"_Default"` only in `global`, `"bq_eval_logs"` regionally) and `shape3_payloads` `ignore_changes` (`21/21` `terraform test` passing). All ephemeral EU datasets, SAs, and bridge bucket were torn down cleanly.
