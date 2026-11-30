---
type: atom
related:
  - "../use-cases.md"
tags: [bq-eval, use-cases]
---

# Use Case 1: Corporate Assistant

> One managed enterprise employee assistant serving tens of thousands of workers across strictly self-service HR/procedure lookups (`RL-3`), drafting, enterprise research, `100 MB` inline document uploads, async research tasks, and dynamically selected workspace tools — combining sub-minute missing-`user.id` and self-only OBO enforcement with TTFT/latency tracking, per-user spend and cache-cliff monitoring, inline DLP observability, live A/B model migration gating, citations/disclaimer checks, and user feedback. *(Enterprise software engineering and coding-agent SDLC workflows are covered separately in [Use Case 7](enterprise-devai.md).)*

## Agent & Workload Profile

| Dimension | Description |
|---|---|
| **Purpose** | Internal corporate employee assistant spanning both structured self-service procedure/HR lookups (for example, vacation allowance and company policy Q&A) and general knowledge work (drafting, summarizing, deep research, large inline uploads `up to 100 MB`, and dynamically selected enterprise tools). |
| **Access scope & risk tier** | **Tiered `RL-3` / `RL-4`:** personal HR/employee-record tools remain **strictly self-service only (`RL-3`)** with zero manager, HR-admin, or delegate exceptions; general drafting, search, and workspace tools run under `RL-3` / `RL-4` behind central gateway controls. |
| **Tools & model flow** | Enterprise MCP and workspace tools (procedures search, personal HR lookup behind signed OBO `authz_mode = 'token_enforced'` rather than trusting LLM-supplied `user_id` parameters, plus dynamically retrieved productivity tools). Supports multi-stage tool-planner looping followed by a dedicated final-answer handoff (`thought_signature_present` preserved), interactive multi-turn sessions, and async deep-research jobs; no standardized multi-step transaction outcome. |
| **Cloud, serving & custody** | Managed multi-model fleet routed through a central gateway across regional cache-pinned pools and global PayGo pools (`attempts = 1` caller retry discipline to prevent boundary retry storms); gateway-attested `user.id` required (`ephemeral_sample` payload inspection where permitted; ZDR traffic stays in text-free objects and is not scored; optional org/cost-center rollup via Gold directory join). |
| **Traffic shape** | Interactive daytime baseline with sharp **month-boundary spikes** (near-zero off-hours baseline) and wide variance in prompt length, attachment size, dynamic tool selection, and prefix-cache reuse. |

## Telemetry & Data Expectations

- **Attested identity & OBO claims**: Mandate gateway/identity-proxy attested `user.id` on every trace (`bq_eval.identity_attested = true`, structured OBO claims `auth_method`/`issuer`/`aud`/`delegation_chain_hash`, and `authz_mode = 'token_enforced'` for personal tools; unattested fallback fails closed on `RL-3`).
- **Correlation, handoff & live A/B migration**: Capture OTel GenAI + MCP traces (`execute_tool` / MCP sessions, both planner and answer stages), `gen_ai.conversation.id`, `x-client-request-id`, `upstream_endpoint_location`, `thought_signature_present`, and live A/B migration keys (`bq_eval.shadow_of_trace_id`, `bq_eval.experiment_id`, `bq_eval.variant_id`) so interactive model migrations pair without pre-authored `case_id`s.
- **Large inline uploads & dynamic tool selection**: Emit `bq_eval.document.bytes`, `bq_eval.document.page_count`, and `bq_eval.attachment_sha256` from the Gateway Inline-Artifact Port (never buffering `100 MB` attachments in SDK telemetry hooks), alongside open-safe tool-catalog signals (`tool_definitions_sha256`, `available_tool_count`, `selected_tool_names`).
- **Latency, cache, feedback & guardrails**: Capture end-to-end latency, streaming TTFT (`gen_ai.response.time_to_first_chunk`), input/output/cached tokens (`5m`/`1h` cache-write splits), loop counts, `feedback.thumbs_up` / `feedback.thumbs_down` (`bq_eval.feedback_reason`), and structured inline DLP/safety `guardrail.intervention` events (`control_id`, `layer`, `action`).

## Required Checks, Alerts & Views

1. **Preventive `< 1m` missing-`user.id` guard, 5-minute audit & self-service access evaluation**
   - Block or alert on missing `user.id` in `< 1m` inside the Preventive Request-Path Enforcement Port and run BQ Eval's 5-minute audit over Silver. Fail closed on unattested `RL-3` personal-tool traces (`identity_attested != true`) and verify `token_enforced` OBO subject binding (or `parameter_matched` fallback on legacy parameter-keyed tools) with zero delegation exceptions.
2. **Calibrated accuracy, groundedness, citations & mandatory disclaimers**
   - Evaluate with a calibrated rubric whether answers reflect retrieved procedures and personal lookups without fabricating numbers/rules, enforce grounded citations/source links from retrieved outputs, and verify mandatory final-answer disclaimers.
3. **Latency, prefix-cache cliffs & retry-storm monitoring**
   - Separate interactive TTFT and E2E latency from async deep-research jobs; monitor planner tool loops, `thought_signature_present` preservation across stage handoffs, `caller_retry_count` (`attempts = 1`) during month-boundary spikes, dynamic tool-retriever misses (`available_tool_count` vs. `selected_tool_names`), and `tool_definitions_sha256`/regional-vs-global prefix-cache cliff collapses.
4. **Per-user spend, secrets/PII & inline DLP audit**
   - Report per-user spend (total, average, heavy-tail, optional org rollup, and inline-attachment size bands), scan `1x` turn deltas for exposed secrets/PII where payloads are stored, and audit structured `guardrail.intervention` verdicts separately from runtime crashes (`app_failed`).
5. **User feedback & live interactive A/B migration gating**
   - Track thumbs up/down rates (`thumbs_down` tail oversampling, click-rate bias awareness, and structured `feedback_reason`) alongside live paired A/B or shadow model migration evaluation (`shadow_of_trace_id`, `experiment_id`, `variant_id`).
