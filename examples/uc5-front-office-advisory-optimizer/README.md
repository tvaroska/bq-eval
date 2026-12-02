# Example: Use Case 5 — Front-Office Advisory & Continual Optimization

> End-to-end documentation blueprint composing [Use Case 5](../../specs/use-cases/front-office-advisory-optimizer.md) across hybrid cloud/on-premises advisory inference (`RL-2`), multi-nudge structured outputs (`nudge_id`), sub-5-second `CI_ONLY` skill optimization (`400–800` rollouts), authoritative compliance-block pinning (`skill_registry`), and holdout-gated promotion. **Status:** documentation walkthrough only (no runnable advisory agent or optimizer CLI ships inside this folder).

## 1. Topology & Flow

- **Two-speed optimization loop:**
  1. **Fast candidate search (`< 5s`):** Offline sweeps (`bq_eval.traffic_type = 'optimize'`, `eval_split = 'train'`, `optimizer_mode = 'in_origin' | 'twin_sandbox'`) run via the Local/CI Eval Runner Port (`CI_ONLY` Pareto score `ci_only_pareto_score`) without polling BigQuery.
  2. **Holdout & prod promotion (`>= 5m`):** BigQuery Gold checks disjoint `holdout` `case_id` splits, verifies authoritative `skill_registry` compliance pins (`BLOCK_DRIFT`), checks prefix-cache floors, and joins delayed `T+1` conversions.
- **Serving isolation:** Daytime `RL-2` Provisioned Throughput blocks `optimize` / `agent_gym_eval` traffic at the Preventive Gateway Port and audits violations in Gold Cost.

```mermaid
flowchart LR
  Opt["Offline Skill Optimizer (train split, 400–800 rollouts)"] -->|"Fast < 5s loop"| Runner["Local/CI Eval Runner (CI_ONLY, run_ci_only_eval)"]
  Adv["Hybrid Advisory Agent (multi-nudge_id + On-Prem/Cloud tools)"] -->|"Prod RL-2 + workflow_events"| Bronze["Bronze (_AllSpans, requests, workflow_events_app/sor)"]
  Runner --> Bronze
  Bronze --> SilverGold["Silver -> Gold (BLOCK_DRIFT, v_optimizer_gold_export, v_nudge_feedback_summary, PT isolation)"]
```

## 2. Bronze Configuration (`presets/` & Open Ports)

| Surface | Target Reference | Required Configuration & Attributes |
|---|---|---|
| Agent & hybrid relay | [`adk-2.14`](../../presets/agents/README.md), Collector Adapter Port, or Mode 3 Relay ([clouds.md](../../specs/clouds.md)) | Propagate `traceparent` and `x-client-request-id` across cloud LLM and on-premises tool hops; emit `bq_eval.thought_signature_present`, `bq_eval.upstream_endpoint_location`, and `min_cache_tokens` prefix stats. |
| Skill & optimizer lineage | Span attributes & `skill_registry` ([attributes.md](../../specs/attributes.md)) | Stamp `gen_ai.skill.name`, `bq_eval.skill_version`, `bq_eval.skill_sha256`, `bq_eval.protected_block_sha256`, `bq_eval.mounted_skills`, `bq_eval.eval_split` (`train \| holdout`), `bq_eval.eval_run_id`, `candidate_id`, `optimizer_mode`, and `bq_eval.traffic_type = 'optimize'` on sweeps. |
| Multi-nudge & feedback | `step_outputs` & `workflow_events` | Stamp `bq_eval.nudge_id` per structured recommendation inside `step_outputs`; collect advisor `feedback.thumbs_up` / `feedback.thumbs_down` (`bq_eval.feedback_reason`) and authoritative SoR `recommendation.accepted` / `recommendation.rejected` events. |

## 3. Silver Tables Read

- [`sql/silver/spans.sql`](../../sql/silver/spans.sql), [`model_calls.sql`](../../sql/silver/model_calls.sql), [`traces.sql`](../../sql/silver/traces.sql): extracts `skill_sha256`, `protected_block_sha256`, `mounted_skills`, `eval_run_id`, `eval_split`, `thought_signature_present`, and registers `unregistered_skill` against SCD-2 `skill_registry`.
- [`sql/silver/trace_payloads.sql`](../../sql/silver/trace_payloads.sql) & [`events.sql`](../../sql/silver/events.sql): keys multi-part `step_outputs` by `span_id` with optional `nudge_id` and deduplicates events by `(source_class, event_id)`.

## 4. Gold Add-On Pipeline & Key Checks

- **Deterministic compliance-block guard & export ([`eval_gates.sql`](../../sql/gold/regional/eval_gates.sql), [`regional_audit_and_optimizer.sql`](../../sql/gold/outward/regional_audit_and_optimizer.sql)):** `gold_trace_sql_evaluation` fails closed on `UNREG_SKILL` and `BLOCK_DRIFT` (`protected_block_sha256` mismatch against authoritative `skill_registry`); `v_optimizer_gold_export` outputs `source_region`, `optimizer_mode`, `protected_block_verified`, `mounted_skills`, `split_disjoint_verified`, `ci_only_pareto_score`, `min_cache_tokens`, and `passes_prefix_cache_floor`.
- **Offline `< 5s` optimizer port ([`bq_eval/runner/engine/eval_adapter.py`](../../bq_eval/runner/engine/eval_adapter.py)):** `run_ci_only_eval()` runs Silver + `v_optimizer_gold_export` locally in `< 5s` warm CPU time with `CI_ONLY` tagging.
- **Nudge & PT isolation views ([`finops_monitoring.sql`](../../sql/gold/hub/finops_monitoring.sql)):** `v_nudge_feedback_summary` summarizes feedback per `(source_region, nudge_id)`; `v_focus_three_pool_hourly_chargeback` emits `daytime_pt_eval_optimize_violation`.

## 5. Current Implementation Status vs. Target Walkthrough

| Layer | Implemented in `bq-eval` Today | Missing / Pending Before End-to-End Execution |
|---|---|---|
| **Bronze / Fixtures** | `recorded_alllogs_eval.jsonl` (1 thumbs row without `nudge_id`); `workflow_events_app` fixture (`SYNTHETIC_UNTIL_RECORDED`); schema columns for skills/splits/nudges | Live multi-`nudge_id` traces (`0` recorded); `400–800`-rollout OTel optimizer harness; on-prem -> Hub mTLS relay fixtures |
| **Silver / Gold** | `UNREG_SKILL`/`BLOCK_DRIFT` gates, `v_optimizer_gold_export`, `run_ci_only_eval()` (`< 5s` warm disk-cached; cold process exceeds 5s), `v_nudge_feedback_summary` | `v_optimizer_gold_export` outputs `CAST(NULL AS FLOAT64) AS calibrated_holdout_pass_rate` ([regional_audit_and_optimizer.sql](../../sql/gold/outward/regional_audit_and_optimizer.sql)); `(trace_id, nudge_id, user_id)` feedback deduplication (`events.sql` dedups `(source_class, event_id)` only); `mounted_skills` cross-split contamination enforcement; `T+1` conversion feed & SQL; aligning `v_nudge_feedback_summary` (`outcome.converted` vs `recommendation.accepted`); timezone-aware Pacific Time check (currently hardcodes UTC `13..23` in [finops_monitoring.sql](../../sql/gold/hub/finops_monitoring.sql)) |
| **Live Calibration** | Offline benchmark export unit tests | Blind SME human sheets (`0` collected) and delayed `T+1` conversion reconciliation receipts |
