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
- **Cross-tenant `conversation_id` bleed in judge history (resolved, `ADR-074`):** `sql/gold/regional/local_judges.sql`, `outcome_adapters.sql`, and `staging_restricted.sql` now scope `conversation_id` and `previous_interaction_id` joins/partitions by `(app, business_unit, tenant_id)`.
- **Hand-off string leakage extensions (see [open-questions.md](open-questions.md) for `name`, `operator`/`pipeline`, and unsalted digest items):** `CODE_PATTERN` (`64` chars) passes unhashed numeric/hyphenated identifiers matching SSNs or IBANs; `gold_handoff_sme_labels.{rater_id, rater_a_id, rater_b_id, adjudicator_id}` and `gold_handoff_app_registry.owner` cross unchecked; `origin/main` (`v0.7.0-rc2`) has zero staging-level string checks (`12/117` app-written / `12/135` total open Silver `STRING` columns; `5/56` hand-off via Silver inheritance).
- **Non-binding tamper-evidence hashes:** `gold_hub_transfer.sql.tpl:429-454` computes `manifest_sha256` over region, batch, timestamps, and 18 `COUNT(*)` totals only (no row/payload digest). `sql/gold/outward/regional_audit_and_optimizer.sql:85-93` computes WORM `snapshot_sha256` over 7 fields (`trace_id`, `outcome_id`, `skill_sha256`, `protected_block_sha256`, `rule0_pass`, `sample_args_sha256`, `sample_approved_args_sha256`), omitting judge scores/verdicts, model/rubric versions, and `unauthorized_write_count`; `latest_verdict` partitions by `trace_id` alone (dropping multi-rubric scores), `lock_worm_retention` defaults to `false`, and no WORM archiver job is wired.
- **CLI auth scripts bypass ADC via untimed `gcloud` subprocesses:** `scripts/m16_vertex_otel_probe.py:33-45` (`gcloud_access_token`) and `scripts/convert_inspect_eval_traces.py:521-533` (`_gcloud_access_token`) call `gcloud auth print-access-token` with no `timeout=` and no ADC path because `pyproject.toml` declares zero `google-auth` dependency (unlike `bq_eval/deploy/engine/region_hub_proof_cli.py:140-166`, which invokes `gcloud` intentionally for `--impersonate-service-account`). Either adopt `google-auth` ADC (`google.auth.default()`) or document keeping a `timeout=15` CLI helper.

## Rule Gate & Outward Governance

- **Outward governance fail-open defaults (`sql/gold/outward/hub_capacity_and_governance.sql`):** `v_lob_model_lifecycle_export` defaults missing `zdr_allowed` to `TRUE` (`:313`) and missing `lifecycle_track` to `'long_term_ga'` (`:310`), while unregistered applications default to `'RL-3b'` instead of `'RL-1'` (`:267`). `v_app_risk_governance` omits `is_stale`, Youden's J, and per-stratum usability checks.
- **Model allow-list scope omission (`sql/gold/regional/eval_gates.sql:281-295`):** Beyond `ALLOW` outranking newer `DENY` (recorded in [open-questions.md](open-questions.md)), the join matches only `model` and `app_id`, ignoring `region`, `environment`, `business_unit`, and `risk_tier`.
- **Skill hash pin passes on `NULL` and stays outside `rule0_pass` (`sql/gold/regional/eval_gates.sql:487-531,599-603,639`):** `skill_pin_ok` evaluates `TRUE` when `st0.skill_sha256 IS NULL`, and neither `core_rule0_fail_code` nor `rule0_pass` checks `skill_pin_ok`.
- **Write-approval guard gaps (in-window gaps resolved, `ADR-074`; cross-window replay open):** `sql/gold/regional/eval_gates.sql` now enforces `duplicate_count = 0`, `conflict_count = 0`, single-use `event_id` across mutating tool spans, mandatory non-`NULL` `approved_expires_at`, case-insensitive SoD against `COALESCE(platform_user_id, user_id, tc.user_id)`, and `action_id IS NULL` orphan commits. Cross-window replay across distinct staging windows remains open (requires persisted approval ledger).
- **Empty-baseline pass & cost/retry blindness in A/B and optimizer gates (`sql/gold/shared/verdicts_and_ab.sql:177-209`, `sql/gold/outward/regional_audit_and_optimizer.sql:154`; Step-3 synthetic leak resolved, `ADR-074`):** `v_step3_eval_runs` now partitions dedup by `is_synthetic` and excludes synthetic verdicts from production counts and pass rates (`ADR-074`), while `v_step3_policy_nfr_gate` still returns `passes_nfr_gate = TRUE` on zero baseline passing traces. Additionally, `v_step3_paired_run_comparison` / `v_step3_policy_nfr_gate` only surface `judge_input_tokens` (omitting agent trace tokens, `span_cost_usd`, `repeated_tool_call_count`, `caller_retry_count`, and `hit_long_context_cliff`), `v_optimizer_gold_export.ci_only_pareto_score` reduces to accuracy-only `AVG(IF(tc.rule0_pass, 1.0, 0.0))` (and `run_ci_only_eval()` lacks CPVO/retry thresholds), and neither `eval_gates.sql` nor `calibration_status.sql` pins `context_layer_sha256` / `ontology_version` to trip `STALE_CALIBRATION` on external context drift.

## Calibration & Model Risk Governance

- **Dual-rater agreement bypass (resolved, `ADR-074`):** `calibration_status.sql`, `hub_capacity_and_governance.sql`, `calibration_views.sql`, and `calibration.py` now require blind dual-human pairs (`sme_vs_sme_pairs >= min_required_samples`, distinct non-blank `LOWER(TRIM(rater_a_id)) != LOWER(TRIM(rater_b_id))`) on all risk tiers.
- **Disarmed `STALE_CALIBRATION` and snapshot masking (resolved, `ADR-074`):** `calibration_views.sql` and `calibration_status.sql` now fail closed to `STALE_CALIBRATION` on `NULL`/mixed provenance (`judge_model_snapshot_id`, `judge_prompt_sha256`, `rubric_version`, `calibration_snapshot_id`) and missing/expired TTL; `quota_guard.sql` and `sme_kit.py` now populate provenance and `seed = 42`.
- **All-`REJECTED` verdicts in `outcome_rollup.sql` (resolved, `ADR-074`):** Unresolved `REJECTED` verdicts and apps with only `REJECTED` verdicts now fail closed to `is_verified = NULL` while preserving zero-verdict rules-only behavior (`ADR-065`).
- **Low-sample statistical power:** The `n = 10` minimum for `RL-2`..`RL-5` yields `22.9–100.0 pp` Rogan-Gladen 95% confidence interval widths; keeping `MIN_CALIBRATED_REF_PER_CLASS = 5` lets an imbalanced `RL-1` `n = 100` (`95/5`) panel yield `36.3–38.6 pp` widths.

## FinOps, Chargeback & Cross-Cloud

- **Three divergent `cost_per_verified_outcome_usd` SQL formulas & `NULL` collapse masking:** `sql/gold/hub/cpvo_views.sql:50` divides `total_cost_with_infra_usd` by `verified_outcomes`; `sql/gold/shared/calibrated_summary.sql:82` divides `spend_usd` (including `optimize_usd` and `agent_gym_eval_usd`) by `production_rules_pass_traces * calibrated_pass_rate`; `sql/gold/regional/cpvo_views.sql:240` (`v_skill_lineage_roi`) divides `model_and_infra_cost_usd` (excluding judge and query scan cost) by `verified_outcomes`. Additionally, `hub/cpvo_views.sql:49-50` returns `NULL` via `NULLIF(verified_outcomes, 0)` both when `is_verified IS NULL` (`UNCALIBRATED`) and when a calibrated candidate collapses to `verified_outcomes = 0` (`total_outcomes > 0`), so paired regression gates must distinguish `UNCALIBRATED` (`NULL`) from `ZERO_VERIFIED_OUTCOMES` (`0`).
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
