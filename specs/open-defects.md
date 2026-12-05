---
type: atom
related:
  - "open-questions.md"
  - "gold.md"
  - "silver.md"
  - "capacity.md"
  - "clouds.md"
tags: [bq-eval]
---

# Open Code & Documentation Defects

> Companion to [open-questions.md](open-questions.md) (`docs/roadmap.md` is retired). Tracks verified code, security, calibration, FinOps, and repository-documentation defects left open after the 2026-12-05 multi-role audit. Items already recorded in [open-questions.md](open-questions.md) are cross-referenced rather than duplicated.

## Security, Dataset Isolation & Privacy

- **Judge rationale and owner email remain in `agent_eval`:** `agent_eval.eval_results.reasoning_trace` (`sql/gold/regional/ddl.sql:92,106`) and `agent_eval.workload_thresholds.owner_email` (`:20`) reside in the same dataset read by open staging and standard `agent_eval` readers rather than `agent_eval_internal` behind a 2-hop authorized view. The 2026-12-01 `403/200` isolation probe granted `READER` on `agent_eval` without probing direct `eval_results` reads.
- **Terraform omits IAM, service accounts, VPC-SC, and audit logs:** `terraform/main.tf` declares zero service accounts (`service_account_name` defaults to `null` on all four scheduled queries), zero BigQuery dataset IAM grants, zero VPC-SC perimeter rules, and zero `iam_audit_config` Data Access log resources. Two-hop authorized routines/views live only in imperative CLI calls (`bq_eval/deploy/engine/silver_deploy.py`).
- **Unsafe regional residency and access defaults:** `terraform/main.tf` sets `_Default` log bucket and `obs_logs` to `location = "global"`; `dataset_location` and CLI `--location` default to `"US"`; KMS CMEK defaults to optional (`kms_key_name = ""`); CLI `--rap-grantee` defaults to `allAuthenticatedUsers`, conflicting with domain-restricted sharing policies.
- **Cross-tenant `conversation_id` bleed in judge history (`sql/gold/regional/local_judges.sql:62-69`):** `prior_turns` self-joins `raw_tp` on `conversation_id` with no `tenant_id`, `business_unit`, or `trace_owner_app_id` equality predicate, allowing reused session IDs to mix prior turns across tenants under a full-unit scheduled judge service account (`tenant_id = '*'`).
- **Hand-off string leakage extensions (see [open-questions.md](open-questions.md) for `name`, `operator`/`pipeline`, and unsalted digest items):** `CODE_PATTERN` (`64` chars) passes unhashed numeric/hyphenated identifiers matching SSNs or IBANs; `gold_handoff_sme_labels.{rater_id, rater_a_id, rater_b_id, adjudicator_id}` and `gold_handoff_app_registry.owner` cross unchecked; `origin/main` (`v0.7.0-rc2`) has zero staging-level string checks (`12/117` app-written / `12/135` total open Silver `STRING` columns; `5/56` hand-off via Silver inheritance).
- **Non-binding tamper-evidence hashes:** `gold_hub_transfer.sql.tpl:429-454` computes `manifest_sha256` over region, batch, timestamps, and 18 `COUNT(*)` totals only (no row/payload digest). `sql/gold/outward/regional_audit_and_optimizer.sql:85-93` computes WORM `snapshot_sha256` over 7 fields (`trace_id`, `outcome_id`, `skill_sha256`, `protected_block_sha256`, `rule0_pass`, `sample_args_sha256`, `sample_approved_args_sha256`), omitting judge scores/verdicts, model/rubric versions, and `unauthorized_write_count`; `latest_verdict` partitions by `trace_id` alone (dropping multi-rubric scores), `lock_worm_retention` defaults to `false`, and no WORM archiver job is wired.

## Rule Gate & Outward Governance

- **Outward governance fail-open defaults (`sql/gold/outward/hub_capacity_and_governance.sql`):** `v_lob_model_lifecycle_export` defaults missing `zdr_allowed` to `TRUE` (`:313`) and missing `lifecycle_track` to `'long_term_ga'` (`:310`), while unregistered applications default to `'RL-3b'` instead of `'RL-1'` (`:267`). `v_app_risk_governance` omits `is_stale`, Youden's J, and per-stratum usability checks.
- **Model allow-list scope omission (`sql/gold/regional/eval_gates.sql:281-295`):** Beyond `ALLOW` outranking newer `DENY` (recorded in [open-questions.md](open-questions.md)), the join matches only `model` and `app_id`, ignoring `region`, `environment`, `business_unit`, and `risk_tier`.
- **Skill hash pin passes on `NULL` and stays outside `rule0_pass` (`sql/gold/regional/eval_gates.sql:487-531,599-603,639`):** `skill_pin_ok` evaluates `TRUE` when `st0.skill_sha256 IS NULL`, and neither `core_rule0_fail_code` nor `rule0_pass` checks `skill_pin_ok`.
- **Write-approval guard gaps (`sql/gold/regional/eval_gates.sql:93,182-194`):** `approved_expires_at IS NULL` never expires; SoD compares `actor_id != user_id` case-sensitively and ignores `platform_user_id`; `event_dup_count` deduplicates only within the current staging window (allowing cross-window replay).
- **Synthetic trace leak & empty-baseline pass in Step-3 views (`sql/gold/shared/verdicts_and_ab.sql`):** `v_step3_eval_runs` (`:52-76`) never filters `is_synthetic = TRUE` rows (in addition to reporting uncalibrated `verified_outcome_rate`), and `v_step3_policy_nfr_gate` (`:242-252`) returns `passes_nfr_gate = TRUE` on zero baseline passing traces.

## Calibration & Model Risk Governance

- **Dual-rater agreement bypass (`sme_vs_sme_pairs = 0`):** `sql/gold/shared/calibration_status.sql:452-458`, `sql/gold/outward/hub_capacity_and_governance.sql:161-167`, and `bq_eval/core/engine/calibration.py:535` pass `passes_irr_gate = TRUE` when `sme_vs_sme_pairs = 0` (`sme_ac2 is None`), and `calibration_views.sql` lacks a `rater_a_id IS DISTINCT FROM rater_b_id` check.
- **Disarmed `STALE_CALIBRATION` and snapshot masking:** `calibration_status.sql:412-430` treats `NULL` expiry/snapshot/prompt/rubric fields as non-stale, while `quota_guard.sql` and `bq_eval/core/engine/sme_kit.py` emit `NULL` for those provenance/expiry columns. Comparing `MAX()` snapshot IDs masks mixed snapshots, and `sme_labels.calibration_snapshot_id` is never read.
- **Unjudged / all-rejected outcomes in `outcome_rollup.sql`:** `WHERE judged_samples > 0` skips applications with zero scored verdicts (including all-`REJECTED` verdicts), leaving `is_verified = TRUE` and non-`NULL` CPVO (`origin/main` `v0.7.0-rc2` lacks the `uncalibrated_apps` guard entirely).
- **Low-sample statistical power:** The `n = 10` minimum for `RL-2`..`RL-5` yields `22.9–100.0 pp` Rogan-Gladen 95% confidence interval widths; keeping `MIN_CALIBRATED_REF_PER_CLASS = 5` lets an imbalanced `RL-1` `n = 100` (`95/5`) panel yield `36.3–38.6 pp` widths.

## FinOps, Chargeback & Cross-Cloud

- **Three divergent `cost_per_verified_outcome_usd` SQL formulas:** `sql/gold/hub/cpvo_views.sql:50` divides `total_cost_with_infra_usd` by `verified_outcomes`; `sql/gold/shared/calibrated_summary.sql:82` divides `spend_usd` by `production_rules_pass_traces * calibrated_pass_rate`; `sql/gold/regional/cpvo_views.sql:240` (`v_skill_lineage_roi`) divides `model_and_infra_cost_usd` (excluding judge and query scan cost) by `verified_outcomes`.
- **SQL vs. Python three-pool chargeback divergence:** `sql/gold/hub/finops_monitoring.sql:241,248-262` omits Pool 1/2 USD, splits Pool 3 spillover by demand share instead of Python's capacity share (`bq_eval/finops/engine/chargeback_three_pool.py`), and hardcodes `13..23 UTC` as daytime.
- **`capacity-export` window cap (`bq_eval/cli/capacity_cmd.py:121-126`):** `--max-hours` defaults to `168` hours with no `--from-time`/`--to-time` slice flags against `720`-hour Gold views, blocking single-call monthly closes.
- **Iceberg metadata URI validator (`bq_eval/core/contract/deploy_settings.py`):** Regex accepts `gs://` only and rejects `s3://` and `abfss://` URIs.

## Release, Live Proof & Repository Documentation Drift

- **Package & WORM version lag:** `pyproject.toml:7` and `regional_audit_and_optimizer.sql` still stamp `0.7.0rc1` while the public tag is `v0.7.0-rc2`.
- **Pinned test-count drift:** Working tree `pytest --collect-only` collects `744` tests while `README.md`, `AGENTS.md`, and `DECISIONS.md` pin `742`.
- **Uncommitted opt-in event datasets vs. tagged `v0.7.0-rc2`:** Separate `WORKFLOW_EVENTS_*_DATASET` variables exist only in the working tree; `origin/main` (`d04d1b7`) and local `HEAD` (`6d71743`) hardcode `SILVER_INTERNAL_DATASET` in `sql/silver/workflow_events.sql`.
- **Breaking hand-off schema delta & superseded receipt:** `benchmarks/results/m20_silver_gold_live_receipt.json` (`3a1f689`) recorded `404` Hub columns vs. `413` current (`staged_at` added to 9 tables; requires drop and recreate), carries `sql_changed_since_live_capture: true`, and records Hub `~1.2s` latency only in a prose note rather than a structured timing field. Re-run `scripts/run_region_hub_live_proof.py` on two live BigQuery projects before cutting the next release tag.
- **Silver schema file count precision:** `sql/silver/schema/` holds `22` JSON schemas plus `labels_registry.json` (`23` `.json` files); clarify when quoting file counts.
- **Dirty working-tree reconciliation:** Reconcile local `HEAD` (`6d71743`) and uncommitted working-tree changes into a clean, signed tag aligned with `pyproject.toml` before external release.
