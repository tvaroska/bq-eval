# `bq-eval` — Roadmap Archive

Implemented milestones and completed passes moved from [`../roadmap.md`](../roadmap.md). Full architectural decision records live in [`../../DECISIONS.md`](../../DECISIONS.md) (`ADR-001`–`ADR-079`, `ADR-081`–`ADR-082`; `ADR-080` parked).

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
