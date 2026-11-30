---
type: reference
related:
  - "layers.md"
  - "silver.md"
  - "gold.md"
  - "features.md"
  - "open-questions.md"
  - "use-cases/corporate-assistant.md"
  - "use-cases/customer-support.md"
  - "use-cases/document-extraction.md"
  - "use-cases/regulated-action-and-fiduciary.md"
  - "use-cases/front-office-advisory-optimizer.md"
  - "use-cases/sre-rca.md"
  - "use-cases/enterprise-devai.md"
  - "use-cases/multi-cloud-fleet-and-gateway.md"
tags: [bq-eval, use-cases]
---

# Use Cases

> Concrete agent workloads (`UC1`–`UC7`) and the shared enterprise platform topology (`UC8`) that BQ Eval must support (`ADR-053`). Each note is status-free and solution-free: it captures only topology, serving and traffic profile, telemetry inputs, and what must be evaluated, monitored, or cost-attributed. See [features.md](features.md) for how each requirement is addressed across Silver, Gold, and the extensions.

## Agent Workloads (`UC1`–`UC7`)

| # | Use Case | Topology & Flow | Serving & Traffic | Key Checks & Alerts |
|---|---|---|---|---|
| 1 | [Corporate assistant](use-cases/corporate-assistant.md) | Enterprise MCP/workspace tools (self-only personal lookups + dynamic productivity tools), multi-stage planner -> answer handoff, `100 MB` uploads (coding split to `UC7`) | GCP/central gateway (`RL-3` / `RL-4`), interactive daytime + month-boundary peaks (`attempts = 1`) | Preventive `< 1m` missing-`user.id` + 5m audit; self-only `token_enforced` OBO; accuracy, citations, disclaimer; TTFT vs. async latency; `thought_signature` & cache cliffs; inline DLP; live A/B `shadow_of_trace_id`; thumbs & per-user spend |
| 2 | [Customer support agent](use-cases/customer-support.md) | Multi-agent orchestrator + domain specialists + isolated code sandbox + warm human handoff | Multi-turn email/chat; `<= 1m` ack SLA, `<= 24h` closure SLA; open capacity baselines | `DKIM`/`DMARC` sender auth; pre-ticket `rejected` + auto-reply; missing-runbook escalation; inline DLP before external reply; detective sandbox audit; warm handoff packets; strict `CPVO` & SLO recommendations |
| 3 | [High-volume document extraction](use-cases/document-extraction.md) | Pure document extraction; 2-tier cascade (primary -> stronger LLM on failure or low confidence) | Agent batch / gateway-ingested PDFs (few to 250 pages), `FLEX` or off-peak PT; total cost is primary driver | `>200K` `(input + cache_read)` cliff pricing; stratified eval + ECE + confidence-gated review; worst-chunk `MIN(model_confidence)`; cheaper-model total-cost & `FLEX`-vs-idle-PT arbitrage; `outcome.parent_id` chaining |
| 4 | [Regulated decision, action & stateful fiduciary](use-cases/regulated-action-and-fiduciary.md) | **Track A (Zero-Write Advice/Decision):** stateful `previous_interaction_id`, `memory_*`, ACL RAG, `Guide`/`Answer`, AML/SAR/Credit.<br>**Track B (Write HITL):** `writes_state` SoR mutations behind HITL quorums | Multi-week stateful journeys & async pause/resume (`RL-1`); private SoR `workflow_events`; `US`/`EU` Hub + GCS WORM | Bounded Gold session reconstruction (`MISSING_SESSION_CONTEXT`); silent empty-RAG & fiduciary rules; guardrail FP/FN; preventive + detective HITL/SoD/quorums/`idempotency_key`/`model.approved` & reverse `action.committed`; per-tenant RAPs; `>= 100` `SR 11-7` calibration; PII-free GCS WORM + RTBF; `0.0%` flips & `< 2%` parity |
| 5 | [Front-office advisory & continual optimization](use-cases/front-office-advisory-optimizer.md) | Hybrid cloud/on-prem advisory agent with multi-nudge structured outputs + offline skill optimizer (`400–800` rollouts) | Business-hours interactive PT (`RL-2`) + off-peak `optimize` sweeps across `train`/`holdout` splits | Authoritative `skill_registry` `protected_block_sha256` pin; `< 5s` Local/CI Runner Port for sweeps; `train`/`holdout` disjointness & `mounted_skills` isolation; per-`nudge_id` feedback; `min_cache_tokens` floor guard; delayed `T+1` conversion joins; PT isolation |
| 6 | [Agentic SRE root-cause analysis](use-cases/sre-rca.md) | Incident-investigation agents querying multi-PiB log/data warehouses & drafting post-mortems | M:N incident correlation (`outcome_links`); `5–10x` outage spikes on shared enterprise warehouse | Full `CPVO` reconciled via `db.query.job_id` / `INFORMATION_SCHEMA.JOBS` (`bytes_billed`/`slot_ms`); query-retry oscillation caps; bounded `enterprise` `MERGE` + concrete `max_bytes_billed` slot breakers; `T+7..30d` delayed `postmortem.verified` reconciliation |
| 7 | [Enterprise DevAI & ephemeral coding containers](use-cases/enterprise-devai.md) | Coding agents (multi-SDK incl. `Claude Agent SDK`) editing workspaces, running builds/tests/SAST inside ephemeral containers | High-velocity (`300x/day`) local dev & CI PR loops (`RL-4`/`RL-5`) | `< 5s` Local/CI Eval Runner Port (`CI_ONLY`); `tools.modifies_workspace` vs. `writes_state` split; `devai.diff_stats`/`test_summary`/`sast_findings` & container `cpu_sec`/`mem_gb_sec`; `code.accepted`/`reverted`/`pr.abandoned` events; `workspace_session_id` continuity |

## Platform Topology (`UC8`)

| # | Use Case | Topology & Span | Serving & Pool Dynamics | Key Checks & Alerts |
|---|---|---|---|---|
| 8 | [Multi-cloud fleet governance & central LLM gateway](use-cases/multi-cloud-fleet-and-gateway.md) | `100%`-gateway-mediated inference (`200+` apps across AWS, GCP, on-prem; `RL-1`..`RL-5`, `runtime_lane`s, Option A/B `state_mode`) + `100M+` bulk `embeddings` | `US`/`EU` Hub + sovereign/non-GCP spokes (Hub Transfer Port, Borderless Iceberg V2, In-Cloud Judge Port); FCFS PT (`FIXED_TERM` + `AUTO_RENEW`) -> `1.8x` Priority -> Standard shedding | Two-Speed Registry dark-agent reconciliation; MNPI `barrier_domain`, scoped `allowed_models` EOL/LOB & Pre-GA lane guards; sibling non-LLM table; `x-client-request-id` `1:N` joins & `trace_owner_app_id`; `100 MB` streaming + inline DLP; 3-pool `FOCUS 1.2` + `order_id` pro-rata + invoice reconciliation; 3P `inferred_ambiguous`; per-cloud $Se/Sp$; `burst_metrics_1m` -> `capacity`; embeddings pools |
