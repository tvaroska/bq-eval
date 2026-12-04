---
type: atom
up: "bq-eval.md"
tags: [bq-eval, operations]
---

# Operations & Runbook

> Day-1 deployment, scheduled pipelines, hand-off health triage, blind SME calibration, and BigQuery receipt verification across per-region perimeters and regional Gold Hubs (`ADR-048`–`ADR-067`).

## 1. Deployment Topologies (`bq-eval bootstrap`)

All four modes render from one authoritative `SQL_MANIFEST` (`17` Silver + `31` Gold `.sql` files under `sql/silver/` and `sql/gold/{shared,regional,hub,outward}/`) and one typed `DeploySettings` contract, through the renderer the offline runner also uses (`ADR-062`):

| Mode | Where It Deploys | What It Creates | Primary Callers |
| :--- | :--- | :--- | :--- |
| `--mode silver` | Regional telemetry project | `4` Silver datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`), V8 JS JCS UDFs, capacity tables/views, wrapper views | Silver readers, custom add-ons |
| `--mode regional-eval` | Regional perimeter project | Full Silver + regional Gold DDL/gates/judges/quota guard/staging procedures + `agent_eval_handoff` tables + regional outward views (`v_gold_worm_snapshot_candidates`, `v_optimizer_gold_export`) | Regional staging SA, local judges, 2-hop BU/tenant analysts |
| `--mode gold-hub` | Empty standalone `US` or `EU` Hub project (`0` stand-ins) | `agent_eval_handoff` (`19` schema-pinned tables) + shared/Hub Gold views (`27` Hub views: `v_default_model_pricing` + `26` `source_region`-keyed views) + Hub outward views (`v_capacity_hourly_burndown_export`, `v_staged_capacity_hourly_burndown_export`, `v_app_risk_governance`, `v_lob_model_lifecycle_export`) | FinOps, fleet SLA dashboards, `capacity-export` |
| `--mode gold` | Co-located single-project sandbox/small estate | Full Silver + regional Gold + Hub Gold + all outward views in one project | Dev, staging, single-region estates |

### Bootstrap & Re-Authorization Sequence

1. **Provision datasets, KMS/WORM, and IAM via Terraform (`terraform/`):**
   - Use `deployment_profile = "regulated_prod"` for production (locks GCS WORM retention, enforces `deletion_protection = true`).
   - Grant dataset reader IAM on `agent_eval` / `agent_eval_handoff` explicitly to operator/BI reader principals outside base Terraform.
   - Grant the Hub transfer account read on the regional `agent_eval_handoff` and on no other regional dataset, plus job creation and write on the Hub `agent_eval_handoff` (`ADR-061`). No Terraform resource creates this account or a dataset grant, and these grants have not been tested on BigQuery.
2. **Validate offline before touching BigQuery:**
   ```bash
   uv run bq-eval bootstrap --mode regional-eval --project-id <region-proj> --source-region us-central1
   uv run bq-eval bootstrap --mode gold-hub --project-id <hub-proj>
   ```
3. **Dry-run and apply (automatic 2-hop routine and view re-authorization):**
   ```bash
   uv run bq-eval bootstrap --mode regional-eval --project-id <region-proj> --source-region us-central1 --apply
   uv run bq-eval bootstrap --mode gold-hub --project-id <hub-proj> --apply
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

Transfers are idempotent per `(source_region, window_from_time, window_to_time)`: re-running a window deletes and replaces only that region's affected keys inside one BigQuery `BEGIN TRANSACTION / COMMIT TRANSACTION` block while verifying the 18-table `manifest_sha256` and applying monotonic tombstone guards (`tb.staged_at > x.staged_at`). Backfilling an older window via `refresh_gold_restricted_staging` evaluates outcome merges and late links at the high-water succeeded `window_to_time` (`v_outcome_as_of`) so later merges and links are never rewound.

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

Query `SELECT * FROM <hub_project>.agent_eval.v_hub_handoff_health ORDER BY source_region;` to audit every region feeding a Gold Hub (or `SELECT * FROM <region_project>.agent_eval.v_regional_handoff_staging_health;` inside `--mode regional-eval` when no Hub is deployed):

| `health_status` | Meaning | Diagnostic Query & Recovery |
| :--- | :--- | :--- |
| `HEALTHY` | Latest staging run succeeded, at least one batch transferred, and zero refused staging runs recorded | Check numeric `staleness_minutes` alongside `HEALTHY` (alert when `staleness_minutes > 1560`, i.e. `> 26h`, by checking Cloud Scheduler / BigQuery Data Transfer logs, source dataset IAM, and `gcs_bridge` bucket permissions, then re-running `transfer-handoff`). |
| `STAGING_REFUSED` | While this lasts, a transfer brings the run log only; the other 17 hand-off tables and the watermark stay as they are (`ADR-061`). Latest regional staging run failed one of the five fail-closed guards (`zero unit_entitlements`, `tenant-scoped caller`, `open vs restricted settled trace count mismatch`, `active outcome(s) span business units outside caller entitlements`, or `settled outcome trace(s) visible in silver_open are missing from silver_restricted`) | Inspect `SELECT * FROM <region>.agent_eval_handoff.gold_handoff_staging_runs ORDER BY staged_at DESC LIMIT 10`. Fix `unit_entitlements` (ensure staging SA holds `tenant_id = '*'` for all active BUs + `'__unowned__'`) or trace arrival skew, re-run `refresh_gold_restricted_staging`, then re-run `transfer-handoff`; what was staged during the refusal crosses then. |
| `DEGRADED_RECENT_REFUSAL` | Latest staging run succeeded and batches transferred, but earlier refused staging runs remain in `gold_handoff_staging_runs` | Confirm `gold_handoff_staging_runs` (`ORDER BY staged_at DESC`) shows no missing settled time windows between the refused run and the latest `SUCCEEDED` run; backfilling any skipped `[from_time, to_time)` window safely preserves later outcome merges/links via `v_outcome_as_of`, then run `transfer-handoff`. |
| `NEVER_TRANSFERRED` | Staging runs or tombstones exist for `source_region`, but zero rows exist in `gold_handoff_batches` | Run an initial `bq-eval transfer-handoff --apply` for the region and verify `v_hub_handoff_health` transitions to `HEALTHY`. |

## 4. Blind Dual-Human SME Calibration Workflow

Scorecard calibration stays **fail-closed** (`NULL` calibrated pass rates and `CPVO`) until blind dual-human SME sheets meet risk-tier `AC2` (`RL-1/2 >= 0.85`, `RL-3 >= 0.80`, `RL-4/5 >= 0.75`), binary cut-point agreement (`>= 0.85`), and sample floors (`>= 10` default, `>= 100` `RL-1`).

1. **Export in-region blind cases** (writes salted opaque IDs + `0600` sealed key map; raw prompts stay in-region):
   ```bash
   uv run bq-eval sme-kit export \
     --traces-jsonl <regional_traces.jsonl> \
     --out-dir <in_region_kit_dir> \
     --sealed-key-out <in_region_sealed_key.json>
   ```
2. **Collect two independent human rater sheets** using the bundled offline HTML workbench or CSV templates inside `<in_region_kit_dir>`.
3. **Import and generate regional `agent_eval.sme_labels` SQL load script:**
   ```bash
   uv run bq-eval sme-kit import \
     --rater-a-csv <in_region_kit_dir>/rater_a.csv \
     --rater-b-csv <in_region_kit_dir>/rater_b.csv \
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
- **Since this run:** the live roll-up, the live outcome list and the live skill lineage view also read the calibration status view (`ADR-065`). Whether they still plan on BigQuery is not measured ([open questions](../specs/open-questions.md)).
