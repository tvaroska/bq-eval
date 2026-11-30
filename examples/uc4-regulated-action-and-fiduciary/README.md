# Example: Use Case 4 — Regulated Decision, Action & Stateful Fiduciary

> End-to-end documentation blueprint composing [Use Case 4](../../specs/use-cases/regulated-action-and-fiduciary.md) across `RL-1` **Track A (Zero-Write Multi-Week Stateful Advice / Fiduciary)** and **Track B (HITL-Gated System-of-Record Writes)** with split-SA tenant isolation, bounded session reconstruction, stratified `SR 11-7` calibration, and PII-free GCS Retention-Lock WORM archives. **Status:** documentation walkthrough only (no runnable banking/advisory service ships inside this folder).

## 1. Topology & Flow

- **Track A (Zero-Write Fiduciary):** Multi-week stateful journeys (`bq_eval.previous_interaction_id`, `state_mode`, `memory_*`), ACL-filtered vector retrieval, `Guide`/`Answer` transitions, layered guardrails, and zero mutating tools (`mutating_tool_call_count = 0`).
- **Track B (Write HITL):** State-changing `tools.writes_state = true` tools gated by Preventive Request-Path Enforcement Ports upstream and fail-closed detective HITL/SoD/quorum/idempotency + reverse orphan-commit checks downstream (`payload_profile = 'regulated_worm'`, `sampling_mode = 'full'`).

```mermaid
flowchart LR
  User["Regulated User / OBO JWT"] --> Proxy["Preventive Proxy Port (OBO + Inline HITL/JCS + DLP)"]
  Proxy -->|"Track A (delta turns, memory_*)"| Trace["Bronze (_AllSpans + Shape 3 WORM Bucket)"]
  Proxy -->|"Track B (writes_state)"| SoR["Isolated SoR workflow_events_sor (outcome.approved, action.committed, model.approved)"]
  Trace --> Silver["Silver (silver_restricted + unit_entitlements)"]
  SoR --> Silver
  Silver --> Gold["Regional Eval & Gold Hub (gold_eval_gates, gold_staging_restricted Auth Views, Local Judges/SME, WORM Candidates)"]
```

## 2. Bronze Configuration (`presets/` & Open Ports)

| Surface | Target Reference | Required Configuration & Attributes |
|---|---|---|
| Platform identity & OBO | Gateway / Tool Proxy landing (`ADR-034`, [attributes.md](../../specs/attributes.md)) | Emit `bq_eval.identity_attested = true` (derived by landing place), `user.id`, `bq_eval.tenant_id`, structured OBO (`auth_method`, `auth_issuer`, `auth_audience`, `delegation_chain_hash`), execution-time RFC 8785 `bq_eval.args_sha256`, `bq_eval.action_id`, and `bq_eval.idempotency_key` (`args_hash_attested = true`). |
| Track A stateful & RAG | Agent span & retrieval telemetry ([use-cases/regulated-action-and-fiduciary.md](../../specs/use-cases/regulated-action-and-fiduciary.md)) | Emit `bq_eval.previous_interaction_id` on delta turns, `bq_eval.state_mode`, `bq_eval.memory_op` / `memory_id` / `memory_sha256` / `memory_source_provenance`, `gen_ai.data_source.id`, `bq_eval.corpus_digest`, and `bq_eval.acl_dropped_count`. |
| Fail-closed WORM hook | [`AsyncReferenceUploadHook`](../../bq_eval/upload/engine/hook.py) | Set `payload_profile = 'regulated_worm'` so full queues, timeouts, or write errors raise `AuditEnqueueError` / `AuditWriteError` rather than silently dropping audit evidence. |
| Authoritative SoR events | [`sor-approval-commit`](../../presets/events/README.md) (`workflow_events_sor`) | Write `outcome.approved` (raw `action_args`, `approved_expires_at`, `actor_id`), `action.committed` (`action_args`, `sor_signature_ref`), `model.approved`, and `state.transition` (`state_transition_to = 'Guide' \| 'Answer'`) into the isolated SoR table; Silver computes RFC 8785 hashes. |

## 3. Silver Tables Read

- [`sql/silver/traces.sql`](../../sql/silver/traces.sql), [`tool_calls.sql`](../../sql/silver/tool_calls.sql), [`trace_payloads.sql`](../../sql/silver/trace_payloads.sql), [`events.sql`](../../sql/silver/events.sql): enforce per-BU/tenant `unit_entitlements` filtering inside `silver_restricted` functions (`silver_open` excludes raw IDs, hashes, digests, and Shape-3 buckets).
- [`sql/silver/jcs.sql`](../../sql/silver/jcs.sql): V8 `LANGUAGE js` deterministic RFC 8785 canonicalizer matching Python upload hooks (`10,000/10,000` vectors & `873 ms` live parity receipt).

## 4. Gold Add-On Pipeline & Key Checks

- **Deterministic gates ([`gold_eval_gates.sql`](../../sql/core/gold_eval_gates.sql)):** `gold_trace_sql_evaluation` enforces `UNREG_TOOL`, `UNAUTH_WRITE` (HITL `action_id` + RFC 8785 hash + TTL + SoD `actor_id != user_id` + single-use `event_id` + `action.committed`), reverse `ORPHAN_COMMIT` (`action.committed -> tool_calls` catching `> 65,532 B` OTLP span drops), and `EMPTY_RAG`.
- **2-hop tenant isolation ([`gold_staging_restricted.sql`](../../sql/core/gold_staging_restricted.sql)):** Populates hidden `agent_eval_internal` tables and exposes `v_staged_trace_eval` + `v_staged_agent_eval_and_finops_summary` Authorized Views (`m20_silver_gold_live_receipt.json` verified `HTTP 403` direct / `HTTP 200` entitled / `0` cross-tenant leaks on single-project US BQ).
- **Session reconstruction, guardrail FP/FN & calibration ([`step2_stateless_eval.sql`](../../sql/core/step2_stateless_eval.sql), [`summary_views.sql`](../../sql/core/summary_views.sql)):** `v_step2_session_reconstructed_payloads` (`MISSING_SESSION_CONTEXT`), `v_step2_guardrail_fp_fn_candidates`, Lang-Reiczigel stratified CIs, `RL-1 >= 100` `AC2 >= 0.85` IRR gate, and `pii_perturbation_invariance_4pt_v1` rubric.
- **WORM schema & Terraform ([`gold_eval_gates.sql`](../../sql/core/gold_eval_gates.sql), [`ddl.sql`](../../sql/core/ddl.sql), [`terraform/main.tf`](../../terraform/main.tf)):** `v_gold_worm_snapshot_candidates` (`gold_eval_gates.sql:189`) -> `agent_eval.gold_worm_snapshots` (`ddl.sql`) paired with GCS bucket retention policy + `rtbf_subject_keys` Cloud KMS keyring.

## 5. Current Implementation Status vs. Target Walkthrough

| Layer | Implemented in `bq-eval` Today | Missing / Pending Before End-to-End Execution |
|---|---|---|
| **Bronze / Fixtures** | Fail-closed `regulated_worm` JSONL hook; `test_silver_gold_fixture_parity.py` checks synthetic `wealth-advisor-uc9` (`MODEL_DENY`, `IDENTITY_GATE`) & `payments-agent` | Live recorded `previous_interaction_id`, `Memory Bank`, `state.transition`, and `workflow_events_sor` fixtures (`100%` synthetic in `manifest.json` today); runnable `sor-approval-commit` preset |
| **Silver / Gold** | Rule 0 HITL/SoD/`ttl`/reverse `ORPHAN_COMMIT`/`EMPTY_RAG`; bounded session reconstruction; 2-hop Auth Views; RFC 8785 V8 JCS; `gold_worm_snapshots` DDL + candidates view | Executable GCS Retention-Lock WORM exporter CLI + KMS DEK shredder (`gold_eval_gates.sql:190` hardcodes `'v0.7.0'`); Gold SQL for `idempotency_key` dupes, notional multi-approver quorums, `model.approved` MRM gate, `Guide`/`Answer` `state.transition`, `< 2%` parity & statutory-threshold checks, PII masking in judge prompts, and AML/SAR/Credit rubrics |
| **Live Verification** | `m20_silver_gold_live_receipt.json` (single-project US BQ Auth Views & V8 JCS) | Dual-blind human SME calibration (`0` sheets, `RL-1 >= 100` stays `UNJUDGED`), live Cloud KMS CMEK, org VPC-SC 2-hop Auth, and multi-project SoR perimeters |
