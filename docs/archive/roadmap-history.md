# `bq-eval` — Roadmap Archive

Implemented milestones and completed passes moved from [`../roadmap.md`](../roadmap.md). Full architectural decision records live in [`../../DECISIONS.md`](../../DECISIONS.md) (`ADR-001`–`ADR-079`, `ADR-081`–`ADR-083`; `ADR-080` parked).

## v0.7.0-rc6 (M19.6)

*Archived from [`../roadmap.md`](../roadmap.md) on 2026-12-29 (`7a3d253`, `1bc5935`, pushed `2026-12-29`; technical preview).*

> Publication review, 2026-12-29. Fix the numbers before adding features. Add the two failure cases and two controls in PUB-1/2 to the suite. Verified offline + fresh uncached PyPI wheel install; no new cloud run or human ratings.

- [x] **PUB-1 (P0): Keep tuning cases out of calibration.** *(`1bc5935`; shipped `v0.7.0-rc6`)* — Selected calibration trace IDs once in `bq_eval/core/engine/sme_discovery.py` (`select_calibration_traces`) for `sme_kit.py`, `sme_merge.py`, and `bq_eval/cli/sme_io.py`; kept non-tuning `rule0_pass=False` audit rows (filtered by calibration views), emitted no-op SQL on discovery/invalid packs, and returned zeroed confusion metrics on all-`JUDGE_DEV` panels. Verified in `tests/test_sme_kit_provenance_parity.py` (120/40 split -> 120/100%, 160 control -> 160/100%, pre-seeded 24-case discovery -> 0 added rows, all-`JUDGE_DEV` -> 0 rows/metrics).
- [x] **PUB-2 (P0): Bill every purchased hour.** *(`1bc5935`; shipped `v0.7.0-rc6`)* — Expanded bounded paid `capacity_pools` orders across purchased dates in `sql/gold/hub/finops_cost.sql` (clamping open-ended orders to `${GOLD_LOOKBACK_HOURS}`); intersected full, omitted, and half-bounded windows plus zero-traffic and idle active-pool regions in `capacity_export.py`, `regional_capacity_export.py`, and `bq_eval/cli/capacity_cmd.py`. Verified unfiltered in SQL and independently in Python in `tests/test_m19_finops_regressions.py` (`(9,)` -> 30/20, `(8, 10)` -> 30/10, `()` -> 30/30, historical `>720h` clock, and 2-region idle pool `$150` / `5` units).
- [x] **S-6 (P0): Disclose default sizing.** *(`1bc5935`; shipped `v0.7.0-rc6`)* — Promoted from M20. Used explicit `--provisioned-gsus` or uniform positive integer `capacity_pools.committed_units` in `bq_eval/cli/capacity_cmd.py`, stamping `reservation_assumed=true` on fallback units (`4`) or missing pool-derived cost/capacity (preserving explicit overrides under `AC-11`). Aligned `design/capacity.md` with `specs/capacity.md`. Verified in `tests/test_m195_h3_finops_monitoring.py`.
- [x] **PUB-3 (P0): Lead with one reproducible result.** *(`1bc5935`; shipped `v0.7.0-rc6`)* — Led `README.md` (`789w` prose) with `golden-4app` (`62.94% [12.46%, 87.12%]`, withheld `100.0%` on `docubridge-underwriting`, four blank `m2-live` scores). Distinguished rules-only counts from calibrated outcomes, labeled synthetic/proxy ratings and illustrative savings, and dropped the `1/N` cache ceiling in `bq_eval/demo/pipeline.py`, `bq_eval/demo/render/view.py`, and `bq_eval/demo/render/cards.py`. Verified in `tests/test_doc_contract.py` and `collect_showcase_signals.py --no-chrome`.
- [x] **PUB-4 (P0): Verify the distributed package.** *(`1bc5935`; shipped `v0.7.0-rc6`)* — Added `hatch_build.py` custom wheel hook emitting a duplicate-checked `SHA256SUMS` covering only the five bundled receipts; refreshed `bq_dry_run_receipt.json` (`187` checked, `29` skipped) and `SHA256SUMS`. Verified unpacked wheel checksums in `tests/test_bootstrap_and_infra.py`, plus fresh uncached PyPI install of `bq-eval[demo]` outside checkout reproducing `PUB-3` without cloud credentials (`5/5` `SHA256SUMS` OK).
- [x] **PUB-5 (P0): Release one corrected candidate.** *(`1bc5935`, tag `v0.7.0-rc6` pushed `2026-12-29`; `v0.7.0-rc5` kept at `5b3a143`)* — Included `T-2` from `7a3d253`, replayed `tests/test_dynamic_finops_and_cleanup.py` (`5/5`) against the installed wheel, passed `bash scripts/gate.sh` (`966` pytest, `0` skipped, `26` Terraform, `14` smokes, JCS parity), matched fresh-checkout README demo output, matched `0.7.0rc6` across `pyproject.toml`, `bq_eval/__init__.py`, `uv.lock`, wheel metadata, and CLI, and killed `7/7` `/tmp` mutants. Announced only as a technical preview (no new cloud run or human ratings).

## v0.7.0-rc5 (M19.5)

*Archived from [`../roadmap.md`](../roadmap.md) on 2026-12-24 (`12d6373..82ded84`, `ADR-083`).*

> All `25` remaining 2026-12-09 `P2`–`P4` defects (`H-1`–`H-4`) plus verified security, calibration, FinOps, Monitoring, WORM, and Terraform hardening items implemented and live-proved on BigQuery (`ADR-083`, `4f58874`, `proof09`, `sql_changed_since_live_capture: false`) and Cloud Build (`82ded84`).

- [x] **H-1 (Security, Access Defaults, Auth & Hand-Off Sanitization — `AC-6`, `AC-8`, `ARCH-005`, `ARCH-016`, `ARCH-019`, `SQL-016`)** *(`ADR-083`, `4f58874`, live US `proof09`; shipped `v0.7.0-rc5`)* — Explicit `--location`/`--rap-grantee` defaults; ADC + timed `gcloud` fallback via `obtain_gcp_access_token` (`0` untimed `print-access-token` calls in `scripts/`); `SQL-016` unified SHA-256 `app_id`/owner/SME-rater sanitization (`99`/`179`) + SSN/IBAN `CODE_PATTERN` guard; `AC-6` multi-part identifier + `EXECUTE IMMEDIATE` checks ([`bootstrap.py`](../../bq_eval/deploy/engine/bootstrap.py), [`test_identifier_check_shapes.py`](../../tests/test_identifier_check_shapes.py)); `AC-8` `EXECUTE IMMEDIATE`, `TRUNCATE`/`DROP`, & scoped aliases ([`sql_read_set.py`](../../bq_eval/core/engine/sql_read_set.py)); `ARCH-005`/`ARCH-019` dotted Bronze project-ID rejection & explicit BigLake routine-auth error; `ARCH-016` fixed HTTP `500` on `OSError` ([`server.py`](../../bq_eval/cli/server.py)).
- [x] **H-2 (Calibration, Judge Provenance & WORM Integrity — `AC-4`, `AC-10`, `ARCH-003`, `ARCH-006`, `ARCH-015`, `SQL-017`)** *(`ADR-083`, `4f58874`, live US `proof09`; shipped `v0.7.0-rc5`)* — `AC-4`/`ARCH-006`/`ARCH-015` duplicate-rater rejection, `\n`/`\r` SQL escaping, & `n_pos`/`n_neg`/`dual_pairs` receipt reasons ([`sme_kit.py`](../../bq_eval/core/engine/sme_kit.py)); `ARCH-003` missing `risk_tier -> RL-1` ([`results.py`](../../bq_eval/core/contract/results.py)); `AC-10` parameterized `gold_lookback_hours`, deterministic turn tie-break, & failure-first sampling ([`judge_multi.py`](../../bq_eval/core/engine/judge_multi.py)); `SQL-017` `>200K` judge tier ([`calibration_views.sql`](../../sql/gold/shared/calibration_views.sql)) & `allowed_models` join ([`quota_guard.sql`](../../sql/gold/regional/quota_guard.sql)); expanded WORM `snapshot_sha256` & `(source_region, trace_id, rubric_id)` `latest_verdict` ([`regional_audit_and_optimizer.sql`](../../sql/gold/outward/regional_audit_and_optimizer.sql)); atomic `RubricSpec` guard ([`rubrics.py`](../../bq_eval/core/contract/rubrics.py)); Terraform GCS WORM archiver + per-subject RTBF DEK ([`main.tf`](../../terraform/main.tf)).
- [x] **H-3 (FinOps, Capacity Export, Monitoring & Upload Port — `AC-11`, `ARCH-013`, `ARCH-014`, `ARCH-017`, `SQL-018`)** *(`ADR-083`, `4f58874`, live US `proof09`; shipped `v0.7.0-rc5`)* — `AC-11` `reservation_assumed` on unconfigured `--project-id` exports (omitted when `False`; sibling `capacity` `313/313` green); `ARCH-013` unified `paygo_spillover_usd_per_1m_by_app` & model-split demand isolation ([`regional_capacity_export.py`](../../bq_eval/finops/engine/regional_capacity_export.py)); `ARCH-014` timezone-aware timestamps, `allow_nan=False`, & `StorageWriter.supports_parquet` ([`hook.py`](../../bq_eval/upload/engine/hook.py)); `ARCH-017` mode-aware `summary_view` ([`ports.py`](../../bq_eval/core/engine/ports.py), [`bq_client.py`](../../bq_eval/deploy/engine/bq_client.py)); `SQL-018` SCD-2 `effective_from`/`effective_to` on `workload_thresholds`; hot scalar trace labels (`traces`/`traces_open`); Cost (`finops_cost.sql`) vs Monitoring (`finops_monitoring.sql`) split; `v_wasted_spend_and_latency_monitoring` (TTFT, critical-path ratio, wasted `429`/retry/guardrail/error spend), predictive multi-window burn (`<= 4`), `v_hub_monitoring_hygiene` (`remote_fragment_pending`, dark agents, missing identity), weighted p95 (`outcome_adapters.sql`), A/B cost/retry/`scaffold_parity_ok`/context-drift checks, optimizer `retry_rate`/cost/latency gates, & Terraform isolated scheduled-query slot reservation (`24/24` `*.tftest.hcl`).
- [x] **H-4 (SQL Ceiling, Runner Fidelity, Dead Code & Gate Parity — `SQL-019`, `SQL-020`, `AC-7`, `ARCH-021`, `ARCH-022`, `ARCH-023`, `TST-01`, `TST-05`)** *(`ADR-083`, `4f58874`, live US `proof09`; shipped `v0.7.0-rc5`)* — `SQL-019` split prior-turn helpers into [`staging_restricted_sources.sql`](../../sql/gold/regional/staging_restricted_sources.sql) (`staging_restricted.sql` `31,837 B <= 35,000 B`); `SQL-020` reclassified 5 SQLite stand-ins; `AC-7` removed dead `rel_proj_ds` & validated `validation_expiry_date`; `ARCH-021`/`ARCH-022` deleted `Shape3CacheMode`, unused placeholders (`PREFIX`, `LIVE_OUTCOME_ROLLUP_RELATION`, `DATASET_ID`), & 1:1 wrappers, burning suppressions `127 -> 114`; `ARCH-023` ported [`run_m16_live_proof.py`](../../scripts/run_m16_live_proof.py) off `otel_spans`; `TST-01` wired `terraform test` into [`gate.sh`](../../scripts/gate.sh); `TST-05` probed all `99` app columns (`0` `NOT_PROBED` in [`test_handoff_string_classes.py`](../../tests/test_handoff_string_classes.py)).

## v0.7.0-rc4 (M0)

*Archived from [`../roadmap.md`](../roadmap.md) on 2026-12-23 (`d8ecfd2..d5cf271`, `ADR-076`–`ADR-079`, `ADR-081`–`ADR-082`).*

> Source: 2026-12-14 review against the reference deck. Both items change SQL and land before `M19-B`.

- [x] **M0-1 (Three-Pool SQL = Python — `ADR-082`)** *(`693942c`, live US `proof08`; shipped `v0.7.0-rc4`)* — Added `reserved_capacity_tpm` to `capacity_pools` ([`tables.sql`](../../sql/silver/capacity/tables.sql), schema, hand-off & transfer digests); allocated Pool 1 / Pool 2 / `platform_idle` vs `reserved_capacity_tpm * 60.0` over `GENERATE_TIMESTAMP_ARRAY` hours in [`finops_monitoring.sql`](../../sql/gold/hub/finops_monitoring.sql); derived reservations via `reservation_from_capacity_pools` ([`capacity_export.py`](../../bq_eval/finops/engine/capacity_export.py), [`capacity_cmd.py`](../../bq_eval/cli/capacity_cmd.py)). Verified in [`test_engine_sql_parity.py`](../../tests/test_engine_sql_parity.py): partial/empty-hour parity plus `78+27+15+22=142` USD.
- [x] **M0-2 (Pool Cost per Verified Outcome & `>7`-Day Windows — `ADR-082`)** *(`693942c`, live US `proof08`; shipped `v0.7.0-rc4`)* — Added `v_hub_three_pool_cost_per_verified_outcome` (`NULL` until `CALIBRATED`) in [`cpvo_views.sql`](../../sql/gold/hub/cpvo_views.sql); raised export cap `168h -> 8,784h` (`720h` default) across [`chargeback.py`](../../bq_eval/finops/contract/chargeback.py) and `capacity`. Verified in [`test_m0_outcome_linked_finops.py`](../../tests/test_m0_outcome_linked_finops.py) and `capacity/tests/test_ingestion.py` (`504h`).

## v0.7.0-rc3

*Consolidated from `specs/open-defects*.md` on 2026-12-14 (`935aa2e`, `d8ecfd2`, `ADR-073`–`ADR-075`).*

- Closed all `6` parked Dec-4 calibration, precedence, and hand-off sanitization defects (`ADR-073`: calibrated `v_step3_eval_runs`, per-verdict calibration in `outcome_rollup.sql`, scope -> `effective_from DESC` -> `DENY` allow-list precedence, unified SHA-256 join keys, and `sanitized_value_count`).
- Closed all `8` Stage-1 P0 defects (`ADR-074`: unresolved `REJECTED` fail-closed, write-approval SoD/TTL/single-use/orphan checks, tenant-scoped session history, mandatory blind dual-human IRR on all tiers, fail-closed `STALE_CALIBRATION`, synthetic isolation, bounded query-cost lookback, and `DeploySettings` identifier guards).
- Closed all `29` Dec-9 review P0/P1 defects (`5` P0: `AC-1`, `SQ-2`, `SQ-5`, `SQ-6`, `SQL-002`; `24` P1: `AC-2/SQ-3`, `AC-3`, `AC-5`, `ARCH-001`, `ARCH-004`, `ARCH-007`, `ARCH-008`, `ARCH-010`, `ARCH-011`, `SQ-1`, `SQ-4`, `SQL-008`–`SQL-015`, `TA-1`, `TA-2`, `TS-1`, `TS-2`, `TST-02`, plus 2 Dec-11 fail-open SQL checks in `regional_nines_and_frontier.sql`, `ADR-075`) and moved `eval_results` & `workload_owners` into `agent_eval_internal` behind 2-hop Authorized Views.
- Recorded clean-commit two-project live BigQuery proof (`935aa2e`, `benchmarks/results/region_hub_live_receipt.json`: `187`/`56` stmts, `0` stand-ins, `29/29` Hub views, `AccessDenied` on `agent_eval_internal.eval_results` & `silver_restricted`, `0` free-text leaks, auto-teardown) and shipped stdlib parallel pytest execution (`859` tests).

## v0.7.0-rc2

*Consolidated on 2026-12-14 (`ADR-052`–`ADR-072`).*

- Split Gold deployment into four explicit modes (`silver`, `regional-eval`, `gold-hub`, `gold`) with one SQL renderer (`ADR-062`), job-grouped `sql/gold/{shared,regional,hub,outward}/` layout (`ADR-063`), rendered 4-mode read/write-set validation (`ADR-070`), and one tier per test (`ADR-064`).
- Consolidated region-to-hub hand-off onto a single regional `agent_eval_handoff` dataset (`ADR-055`, `ADR-061`), single executed watermark transfer template (`gold_hub_transfer.sql.tpl`), low-water watermark + `STALLED`/`NEVER_STAGED` health (`ADR-068`), per-region Hub keys (`ADR-057`), `90`-column string sanitization (`ADR-066`), as-of-call allow-list (`ADR-067`), fail-closed calibrated `is_verified` (`ADR-065`), and typed `capacity` `v1.3` reservation splits (`ADR-059`).

## v0.7.0-rc1

*Shipped `348949a` (`2026-11-27`) plus local Nov 28 review fixes (`257eb7c`..`95d637f`, `ADR-048`–`ADR-051`).*

- Completed Gold-on-Silver (`M19-0`..`M19-3b`), retired legacy SQLite/BQAA paths, shipped inline V8 `LANGUAGE js` RFC 8785 JCS (`ADR-048`), single-pass `< 10`-scan Silver rollups, Split-SA `5–15m` Gold `TEMP TABLE` staging (`M20-0`), and live restricted-SA 2-hop Authorized View isolation receipt (`benchmarks/results/m20_silver_gold_live_receipt.json`).
- Closed all `6` P0 (`S-27`–`S-31`, `T-19`), `15` P1 (`S-32`–`S-35`, `A-22`–`A-27`, `T-20`–`T-24`), and `8` P2 (`S-36`–`S-38`, `A-28`–`A-30`, `T-25`–`T-26`) Nov 28 review findings.

## v0.6.0 (M18)

*Shipped `535f454` (`2026-11-26`).*

- Delivered single-domain GCP Silver core (`12` SQL files, `17` JSON schemas, JCS UDFs, 4-dataset 2-hop routine auth), `< 5s` CPU offline SQL runner, Shape-3 asynchronous reference upload hook, Terraform/Cloud Build hardening, and live BigQuery + Cloud Build parity.

## v0.4.1 (Pre-M18)

*Shipped prior to `M18`.*

- Closed `M16` provenance gaps (`T-10`, `T-14`, `T-15`), migrated `spec/` to `specs/`, and aligned repository documentation structure with `full`-tier hygiene.

## v0.4.0 (M8-M15)

*Shipped prior to Silver migration.*

- Hardened receipt truth, workbench UI, parameterized bootstrap with Terraform and Docker, 3-pool `FOCUS 1.2` chargeback, package and SQL modularization, P0 math fixes, gate hardening, and `>200K` cliff cache-write pricing.

## v0.3.0 (M7)

*Shipped prior to `v0.4.0`.*

- Shipped 4-tab `bq-eval serve` workbench, `343`-run live fleet receipt, and versioned `capacity` & `docubridge` wire contracts.

## v0.2.3 (M6)

*Shipped prior to `v0.3.0`.*

- Added sampling debiasing, boundary-safe confidence intervals, offline parity checks, canonical rubrics, pricing catalog, and Apache-2.0 `LICENSE`.

## v0.2.2

*Shipped prior to `v0.2.3`.*

- Hardened SQL contracts, native SQL Gwet's `AC2`, daily quota guard, and `343`-run live BigQuery verification.

## v0.2.0 (M5)

*Shipped prior to `v0.2.2`.*

- Introduced dual capture paths (light and full) and dual judge engines.

## v0.1.0 (M1-M4)

*Initial release.*

- Delivered single-store DDL, calibration parity, FinOps & `FOCUS 1.2`, offline showcase copy, and time-shifted load generator.
