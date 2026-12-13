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

- **Judge rationale and owner email isolation (resolved, `ADR-075`, verified live 2026-12-13):** `eval_results` (carrying `reasoning_trace`) and `workload_owners` (`owner_email`) now live in `${GOLD_INTERNAL_DATASET}` behind 2-hop Authorized Views (`v_eval_verdicts_text_free`, `v_gold_worm_snapshot_candidates`), with `manifest_validator.py` blocking direct open-only reads; `region_hub_live_receipt.json` (`935aa2e`) verified transfer-SA `AccessDenied` on `agent_eval_internal.eval_results` and `8`-row parity on `v_eval_verdicts_text_free`.
- **Terraform omits IAM, service accounts, VPC-SC, and audit logs:** `terraform/main.tf` declares zero service accounts (`service_account_name` defaults to `null` on all four scheduled queries), zero BigQuery dataset IAM grants, zero VPC-SC perimeter rules, and zero `iam_audit_config` Data Access log resources. Two-hop authorized routines/views live only in imperative CLI calls (`bq_eval/deploy/engine/silver_deploy.py`).
- **Unsafe regional residency and access defaults (Terraform residency/CMEK resolved, `ADR-075`; CLI defaults open):** `terraform/main.tf` now parameterizes `log_bucket_location` (defaulting to `var.region`) and enforces KMS CMEK and non-global logging preconditions under `regulated_prod`. CLI `--location` (`US`) and `--rap-grantee` (`allAuthenticatedUsers`) defaults remain P2 cleanup items.
- **Cross-tenant `conversation_id` bleed in judge history (resolved, `ADR-074`):** `sql/gold/regional/local_judges.sql`, `outcome_adapters.sql`, and `staging_restricted.sql` now scope `conversation_id` and `previous_interaction_id` joins/partitions by `(app, business_unit, tenant_id)`.
- **Hand-off string leakage extensions (see [open-questions.md](open-questions.md) for `name`, `operator`/`pipeline`, and unsalted digest items):** `CODE_PATTERN` (`64` chars) passes unhashed numeric/hyphenated identifiers matching SSNs or IBANs; `gold_handoff_sme_labels.{rater_id, rater_a_id, rater_b_id, adjudicator_id}` and `gold_handoff_app_registry.owner` cross unchecked (prior `v0.7.0-rc2` lacked staging-level string checks; `v0.7.0-rc3` enforces `90` hand-off column checks while those P2 columns stay open).
- **Non-binding tamper-evidence hashes (transfer manifest resolved, `ADR-075`; WORM snapshot open):** `gold_hub_transfer.sql.tpl` now computes order-independent per-table content digests across all 18 transferred tables inside `manifest_sha256` and fails closed on equal-timestamp refusal ties via `LOGICAL_OR`. `sql/gold/outward/regional_audit_and_optimizer.sql:85-93` WORM `snapshot_sha256` still covers 7 fields, `latest_verdict` partitions by `trace_id` alone, and no WORM archiver job is wired (P2).
- **CLI auth scripts bypass ADC via untimed `gcloud` subprocesses:** `scripts/m16_vertex_otel_probe.py:33-45` (`gcloud_access_token`) and `scripts/convert_inspect_eval_traces.py:521-533` (`_gcloud_access_token`) call `gcloud auth print-access-token` with no `timeout=` and no ADC path because `pyproject.toml` declares zero `google-auth` dependency (unlike `bq_eval/deploy/engine/region_hub_proof_cli.py:140-166`, which invokes `gcloud` intentionally for `--impersonate-service-account`). Either adopt `google-auth` ADC (`google.auth.default()`) or document keeping a `timeout=15` CLI helper.

## Rule Gate & Outward Governance

- **Outward governance fail-open defaults (resolved, `ADR-075`):** `v_app_risk_governance.passes_ac2_gate` now derives directly from `${STEP3_CALIBRATION_STATUS_RELATION}` (NULL on `STALE_CALIBRATION`/incomplete/unjudged), and `v_lob_model_lifecycle_export` defaults missing risk tier, lifecycle track, and ZDR to `'RL-1'`, `'unknown'`, and `FALSE`.
- **Model allow-list scope omission (resolved, `ADR-075`):** `sql/gold/regional/eval_gates.sql` now strips `@version` suffixes and enforces `app_id`, `provider`, `region`, `environment`, `business_unit`, and `risk_tier` scope with `*`/`NULL` wildcards.
- **Skill hash pin passes on `NULL` and stays outside `rule0_pass` (resolved, `ADR-075`):** `sql/gold/regional/eval_gates.sql` now fails `skill_pin_ok` on missing or mismatched `skill_sha256` when pinned and maps it to `SKILL_PIN` inside `rule0_pass`.
- **Write-approval guard gaps (resolved within `${GOLD_LOOKBACK_HOURS}`, `ADR-074`, `ADR-075`):** `eval_gates.sql` now scans approvals and prior mutating tool calls over `${GOLD_LOOKBACK_HOURS}` so sliding 2h windows preserve pre-window approvals and catch cross-window replays; multi-approver quorums and `model.approved` are explicitly scoped to the Preventive Port (`CRITICAL.md`, `specs/gold.md`).
- **Empty-baseline pass (resolved, `ADR-075`); A/B cost/retry & context-drift extensions (open P2):** `v_step3_policy_nfr_gate` now returns `NULL` `unamended_nfr` and `passes_nfr_gate = FALSE` when `baseline_passing_traces = 0`. A/B agent-trace cost/retry columns (`v_step3_paired_run_comparison`), optimizer cost/retry thresholds, and external context-drift tests remain P2 items.

## Calibration & Model Risk Governance

- **Dual-rater agreement bypass (resolved, `ADR-074`):** `calibration_status.sql`, `hub_capacity_and_governance.sql`, `calibration_views.sql`, and `calibration.py` now require blind dual-human pairs (`sme_vs_sme_pairs >= min_required_samples`, distinct non-blank `LOWER(TRIM(rater_a_id)) != LOWER(TRIM(rater_b_id))`) on all risk tiers.
- **Disarmed `STALE_CALIBRATION` and snapshot masking (resolved, `ADR-074`):** `calibration_views.sql` and `calibration_status.sql` now fail closed to `STALE_CALIBRATION` on `NULL`/mixed provenance (`judge_model_snapshot_id`, `judge_prompt_sha256`, `rubric_version`, `calibration_snapshot_id`) and missing/expired TTL; `quota_guard.sql` and `sme_kit.py` now populate provenance and `seed = 42`.
- **All-`REJECTED` verdicts in `outcome_rollup.sql` (resolved, `ADR-074`):** Unresolved `REJECTED` verdicts and apps with only `REJECTED` verdicts now fail closed to `is_verified = NULL` while preserving zero-verdict rules-only behavior (`ADR-065`).
- **Low-sample statistical power:** The `n = 10` minimum for `RL-2`..`RL-5` yields `22.9–100.0 pp` Rogan-Gladen 95% confidence interval widths; keeping `MIN_CALIBRATED_REF_PER_CLASS = 5` lets an imbalanced `RL-1` `n = 100` (`95/5`) panel yield `36.3–38.6 pp` widths.

## FinOps, Chargeback & Cross-Cloud

- **Divergent CPVO formulas & paired-gate `NULL` collapse masking (resolved, `ADR-075`, `ADR-076`):** `v_skill_lineage_roi` folds judge and BigQuery query costs into `cost_per_verified_outcome_usd` matching `v_hub_cost_per_verified_outcome`, and `v_step3_policy_nfr_gate` (moved to `sql/gold/shared/step3_eval_runs.sql` after `calibration_status.sql`) plus `PairedPolicyGateSummary` now surface `calibration_status`, `baseline_verified_outcomes`/`candidate_verified_outcomes` (`NULL` when uncalibrated vs. `0` when calibrated with zero verified outcomes), arm/paired CPVO status (`REGRESSION_TO_ZERO_VERIFIED_OUTCOMES`, `ZERO_VERIFIED_OUTCOMES`, `RECOVERED_FROM_ZERO_VERIFIED_OUTCOMES`, `VALID`, `UNPRICED`, `UNCALIBRATED`), and `cpvo_delta_usd`.
- **SQL vs. Python three-pool chargeback divergence (resolved, `ADR-075`):** `sql/gold/hub/finops_monitoring.sql` now publishes `pool_hourly_fixed_cost_usd`, `pool1_active_pt_usd`, `pool2_waterfill_pt_usd`, and `pool2_unutilized_idle_usd`, matches Python's capacity-entitlement spillover rule when PT capacity is observed, and computes region-aware daytime hours.
- **`capacity-export` window cap (resolved, `ADR-075`):** `bq-eval capacity-export` now accepts `--from-time` and `--to-time` (filtering both BigQuery and offline burndown reads) plus `--location`.
- **Iceberg metadata URI validator (`bq_eval/core/contract/deploy_settings.py`):** Regex accepts `gs://` only and rejects `s3://` and `abfss://` URIs.

## Release, Live Proof & Repository Documentation Drift

- **Package & WORM version lag (resolved, `v0.7.0-rc3`):** `pyproject.toml`, `bq_eval/__init__.py`, `README.md`, `AGENTS.md`, and `${PACKAGE_VERSION}` in `regional_audit_and_optimizer.sql` now stamp `0.7.0rc3` / `v0.7.0-rc3`.
- **Pinned test-count drift (resolved):** `test_published_figures_and_live_receipt_derived_from_repo` pins `AGENTS.md` dynamically to the collected count (`859` tests in `v0.7.0-rc3`).
- **Opt-in event datasets (`WORKFLOW_EVENTS_*_DATASET`, resolved for `v0.7.0-rc3`):** Committed on `main` (`935aa2e`).
- **Hand-off live proof freshness (resolved, `935aa2e`):** `benchmarks/results/region_hub_live_receipt.json` (`935aa2e`, `git_dirty: false`, `sql_changed_since_live_capture: false`, `187`/`56` stmts, `29/29` Hub views) supersedes `m20_silver_gold_live_receipt.json` (`3a1f689`, preserved with `sql_changed_since_live_capture: true`).
- **Silver schema file count precision (resolved):** `README.md` and `AGENTS.md` specify `22` JSON schemas plus `labels_registry.json`.
- **Working-tree reconciliation (resolved for `v0.7.0-rc3`):** Reconciled cleanly on `main` (`935aa2e` + live receipt commit) ahead of tagging `v0.7.0-rc3`.
