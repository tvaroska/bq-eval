---
type: atom
related:
  - "../use-cases.md"
tags: [bq-eval, use-cases]
---

# Use Case 4: Regulated Decision, Action & Stateful Fiduciary Workflow

> A regulated enterprise `RL-1` workload governing both **(Track A) multi-week stateful fiduciary & compliance-heavy advice with zero system-of-record writes** and **(Track B) policy-governed transactions executing state-changing system-of-record writes behind HITL approval gates** — enforcing Preventive Request-Path enforcement, `tenant_id` Row Access Policies, bounded session-context reconstruction (`MISSING_SESSION_CONTEXT`), memory lineage, ACL empty-RAG and guardrail FP/FN audits, fail-closed HITL/SoD/quorum/idempotency checks, reverse orphan-commit reconciliation, dual-SME `SR 11-7` calibration, PII-free GCS Object-Lock WORM + RTBF snapshots, and strict regression/parity gates.

## Agent & Workload Profile

| Dimension | Description |
|---|---|
| **Purpose** | Execute regulated (`RL-1`) client-facing or operational workflows spanning **Track A (Zero-Write Stateful Fiduciary & Compliance Decisioning)** — wealth-wellness coaching, trade-surveillance triage, AML `SAR` preparation, and credit adverse-action guidance where pure-text advice carries regulatory liability with `mutating_tool_call_count = 0` — and **Track B (State-Changing SoR Actions)** — approvals, claims/credit adjustments, payouts, or access provisioning mutating systems of record. |
| **Tools, memory & state** | **Track A:** stateful turn APIs (`bq_eval.previous_interaction_id`, `state_mode = 'stateful_cmek_platform' \| 'stateful_cmek_gateway'`), cross-session memory (`memory_*`), ACL-filtered vector retrieval (`data_source_id`, `corpus_digest`, `acl_dropped_count`), explicit `Guide` -> `Answer` `state.transition`s, dozens of layered guardrails, and warm handoffs to licensed human advisors.<br>**Track B:** state-mutating tools (`tools.writes_state = true`) behind HITL sign-off (`outcome.approved`, notional multi-approver quorums) and idempotent SoR APIs (chained optionally from document extraction via `outcome.parent_id`). |
| **Lifecycle & perimeters** | Multi-week cross-session journeys (`Track A`) and asynchronous pause/resume write workflows (`Track B`), keeping isolated private SoR `workflow_events` perimeters, write-IAM-attested OBO (`RFC 8787` `aud`; unattested fallback prohibited), multi-region `US`/`EU` Hubs with location-matched CMEK, per-tenant `unit_entitlements.tenant_id` caller filtering on `light` `silver_restricted` functions + Row Access Policies on stored tables (`ADR-044`, `ADR-047`), and PII-masked LLM judge prompts. |
| **Governance, WORM & parity** | Mandatory `RL-1` controls (`payload_profile = 'regulated_worm'`, `sampling_mode = 'full'`, mandatory SCD-2): MRM release gate (`model.approved`), stratified dual-SME calibration (`>= 100` judged floor), PII-free **GCS Object-Lock + CMEK** WORM archives with per-subject RTBF crypto-shredding DEKs, `0.0%` negative-flip release gates (`Track B`), and `< 2%` cohort/demographic parity (`Track A`). |

## Telemetry & Data Expectations

- **Business outcome, memory lineage & state transitions**: Link multi-week stateful journeys (`previous_interaction_id` on delta turns, `memory_op` `read | write | update | delete`, `memory_id`, `memory_sha256`, `memory_source_provenance`, `Guide`/`Answer` `state.transition`, `handling.started`/`ended`) and multi-trace pause/resume write transactions (`rejected | denied | abandoned | escalated`) under `outcome.id`.
- **Isolated authoritative SoR ingestion**: Ingest authoritative approval (`outcome.approved` with raw `action_args`, `approved_expires_at`, approver `actor_id`s), MRM release (`model.approved`), and committed-write (`action.committed` with `action_args` and `sor_signature_ref`; Silver computes RFC 8785 hashes) events into the isolated SoR `workflow_events` table over private connectivity.
- **Attested write, OBO, ACL retrieval & guardrail signals**: Emit write-IAM-attested structured OBO claims (`identity_attested = true`, `auth_method`, `issuer`, `aud`, `delegation_chain_hash`, `tenant_id`), execution-time RFC 8785 `bq_eval.args_sha256` (`args_hash_attested = true`), `action_id`, `idempotency_key`, retrieval metadata (`data_source_id`, `corpus_digest`, `acl_dropped_count`), and structured `guardrail.intervention` (`control_id`, `control_layer`, `control_action`).
- **PII-free WORM audit snapshots**: Export immutable snapshots to **GCS Bucket Retention-Lock + CMEK** archives (freezing SQL, rubric, judge snapshot, prompt hash, `calibration_snapshot_id`, SCD-2 reference JSON, policy verdicts, input digests, hashes, `sor_signature_ref`, and `snapshot_sha256` — zero raw PII, paired with per-subject DEKs for RTBF).

## Required Checks, Alerts & Views

1. **Bounded Gold session reconstruction, deterministic fiduciary/domain gates & silent empty-RAG alerts (`Track A`)**
   - Reconstruct Turns `1..k-1` and active memory state over a bounded lookback window into PII-masked `<untrusted_text>` before judging Turn `k` (failing closed with `MISSING_SESSION_CONTEXT` when prior context is missing).
   - Run 100%-coverage SQL rules checking statutory numeric thresholds/plan rules against `turn_context`, prohibited-entity/ticker constraints, `Guide`/`Answer` `state.transition` invariants, **silent empty-RAG alerts** (`acl_dropped_count == retrieved_count` when pre-ACL matches existed), and regulated domain rubrics (AML `SAR` completeness, negative-class miss backtesting, credit adverse-action reason codes, explainability) — never failing `Track A` turns on write-only HITL SoD checks when `writes_state = false`.
2. **Fail-closed write authorization, Maker-Checker SoD, quorums, idempotency & reverse orphan-commit audit (`Track B`)**
   - Fail closed on unregistered tools, unattested `user.id`, missing sampling metadata, or rootless mutating traces. Match every `writes_state` execution to authoritative `outcome.approved` on `action_id`, RFC 8785 `approved_args_sha256 = args_sha256`, valid TTL (`approved_expires_at`), Maker-Checker SoD (`actor_id != user_id`) + notional quorums, single-use `event_id`, `idempotency_key` duplicate-mutation checks against `action.committed`, and authoritative `model.approved` MRM release status.
   - Run **reverse `action.committed -> tool_calls` reconciliation** to catch committed SoR writes dropped at the `65,533 B` OTLP span limit.
3. **Guardrail FP/FN judging & audit-grade `SR 11-7` dual-SME calibration**
   - Judge stratified samples of `guardrail.intervention` (`action = 'block'`) turns for false-positive over-refusals per `control_id` alongside false-negative audits on passing turns. Enforce stratum-specific $Se_h/Sp_h$ Rogan-Gladen + joint CIs, dual-blind `SME-vs-SME AC2` and `judge-vs-SME AC2 >= 0.80` **plus binary pass/fail cut-point agreement**, `RL-1` (`>= 100` judged) sample floors, deterministic pinned independent judges (`temperature = 0`, `seed`, snapshot ID, `zdr_allowed`), and expanded expiry triggers.
4. **Tenant PII isolation, GCS WORM + RTBF, non-regression & parity gates**
   - Enforce per-tenant isolation via `unit_entitlements.tenant_id` (`light` `silver_restricted`) + Row Access Policies (`ADR-044`, `ADR-047`), PII-free GCS Retention-Lock WORM snapshots (`snapshot_sha256`) + per-subject RTBF DEKs, `0.0%` negative-flip release gates (`Track B`), and `< 2%` cohort/demographic parity (`Track A`).
5. **True cost per verified outcome (`CPVO`)**
   - Attribute vector-retrieval, memory-store, `previous_interaction_id` cache cliffs, escalated/denied/failed attempts, and `100%` judge spend into `CPVO`.
