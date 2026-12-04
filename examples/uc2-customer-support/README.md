# Example: Use Case 2 — Customer Support Agent

> End-to-end documentation blueprint composing [Use Case 2](../../specs/use-cases/customer-support.md) across asynchronous multi-turn email/chat, multi-agent delegation, isolated code-generation sandboxes, warm human handoffs, and SLO-driven capacity exports. **Status:** documentation walkthrough only (no runnable support orchestrator code ships inside this folder).

## 1. Topology & Flow

- **Risk tier & SLAs:** Multi-agent orchestrator coordinating domain specialists and a sandboxed code runner (`RL-2`/`RL-3`) under **`<= 1m` initial acknowledgment/rejection SLA** and **`<= 24h` net ticket closure SLA**.
- **Trust boundaries:** Mail gateway owns inbound `DKIM`/`DMARC` tenant verification; inline DLP/safety checks live in the Preventive Request-Path Enforcement Port ahead of `sends_external_reply` tool execution; BQ Eval runs detective audits `>= 5m` later.

```mermaid
flowchart LR
  Mail["Inbound Email / Chat (DKIM/DMARC)"] --> Orch["Orchestrator Agent (outcome.id)"]
  Orch -->|"Pre-ticket filter"| Rej["outcome.rejected + Auto-Reply (0 tickets)"]
  Orch -->|"Investigate"| Spec["Domain Specialists + Runbook Lookup + Code Sandbox"]
  Spec -->|"Missing runbook / warm handoff"| Hum["Human Escalation (handling.started/ended)"]
  Spec -->|"Inline DLP Port -> sends_external_reply"| Bronze["Bronze (_AllSpans + workflow_events_{sor,platform})"]
  Bronze --> SilverGold["Silver -> Gold (Rule 0, SANDBOX_ERR, SLO, CPVO -> capacity)"]
```

## 2. Bronze Configuration (`presets/` & Open Ports)

| Surface | Target Reference | Required Configuration & Attributes |
|---|---|---|
| Multi-agent tracing | [`adk-2.14`](../../presets/agents/README.md), [`langgraph`](../../presets/agents/README.md), or Collector Port ([shapes.md](../../specs/shapes.md)) | Propagate `traceparent` + `outcome.id` across every orchestrator, specialist, and async resume turn; emit `bq_eval.tenant_id`, `bq_eval.escalation_reason` (`missing_runbook \| failure \| low_confidence \| policy_threshold`), and `gen_ai.data_source.id` for runbook queries. |
| Sandbox telemetry | Tool span attributes ([attributes.md](../../specs/attributes.md)) | On `tools.executes_code` calls, emit `bq_eval.sandbox.status` (`ok \| timeout \| error \| policy_blocked`), `bq_eval.sandbox.cpu_sec`, and `bq_eval.sandbox.mem_gb_sec` cleanly separated from LLM wall-clock duration. |
| Authoritative lifecycle events | [`workflow_events`](../../presets/events/README.md) (`workflow_events_sor`, `workflow_events_platform`) | Record `outcome.opened`, `outcome.rejected`, `outcome.acknowledged`, `outcome.ticket_created`, `outcome.waiting_customer`, `outcome.customer_replied`, `outcome.escalated`, `handling.started` / `handling.ended`, `outcome.closed`, and `guardrail.intervention` before `sends_external_reply`. |

## 3. Silver Tables Read

- [`sql/silver/events.sql`](../../sql/silver/events.sql), [`sql/silver/outcomes.sql`](../../sql/silver/outcomes.sql) & [`sql/silver/outcome_links.sql`](../../sql/silver/outcome_links.sql): projects full asynchronous ticket lifecycle transitions, human-wait windows, and `outcome_links`.
- [`sql/silver/tool_calls.sql`](../../sql/silver/tool_calls.sql): projects `sandbox_cpu_sec`, `sandbox_mem_gb_sec`, `sandbox_status`, and `data_source_id` joined against SCD-2 `tools` (`executes_code`, `creates_ticket`, `sends_external_reply`).
- [`sql/silver/traces.sql`](../../sql/silver/traces.sql): binds multi-tenant `tenant_id` (`silver_restricted` only) and `guardrail_intervention_count`.

## 4. Gold Add-On Pipeline & Key Checks

- **Deterministic sandbox & escalation rules ([`eval_gates.sql`](../../sql/gold/regional/eval_gates.sql)):** `SANDBOX_ERR` fails turns whenever isolated code execution errors, times out, or is blocked (`Rule 0`); [`escalation_policy_4pt_v1`](../../sql/gold/shared/rubrics.csv) and `groundedness_4pt_v1` score abstention and citation fidelity.
- **SLO & `CPVO` outputs ([`cpvo_views.sql`](../../sql/gold/regional/cpvo_views.sql), [`finops_monitoring.sql`](../../sql/gold/hub/finops_monitoring.sql), [`hub_capacity_and_governance.sql`](../../sql/gold/outward/hub_capacity_and_governance.sql)):** `v_enterprise_cost_per_verified_outcome` folds orchestrator, specialist, sandbox compute (`sandbox_cpu_sec`, `sandbox_mem_gb_sec`), rejected/escalated spend, and autorater spend into `CPVO` (while `v_cost_per_verified_outcome` computes AI + infra-rate CPVO without `sandbox_*`); `v_live_slo_and_429_breaches` tracks latency/throttle SLA signals and `hub_capacity_and_governance.sql` feeds capacity sizing.

## 5. Current Implementation Status vs. Target Walkthrough

| Layer | Implemented in `bq-eval` Today | Missing / Pending Before End-to-End Execution |
|---|---|---|
| **Bronze / Fixtures** | `sandbox_*` schema columns (`spans`, `tool_calls`) and synthetic support/insurance golden templates ([`golden_seeds.py`](../../bq_eval/demo/golden_seeds.py)) | Live recorded multi-agent support traces (`0` in [`manifest.json`](../../tests/fixtures/silver/manifest.json)); `DKIM`/`DMARC` inbound mail adapter; live sandbox container OTel fixture |
| **Silver / Gold** | Rule-0 `SANDBOX_ERR`, `escalation_policy_4pt_v1`, `v_live_slo_and_429_breaches`, `v_enterprise_cost_per_verified_outcome` | Gold SQL for `DKIM`/`DMARC` tenant verification, pre-ticket `outcome.rejected` + auto-reply verification, missing-runbook vs. matched-runbook escalation comparison, warm-handoff packet completeness, and `1m` ack / `24h` net closure timer SQL |
| **Live Calibration** | Offline `retail-2app` twin ([bundles.py](../../bq_eval/demo/bundles.py)) | Blind dual-human SME calibration sheets (`0` collected) and live `capacity` feedback loop for `1m`/`24h` SLO tuning |
