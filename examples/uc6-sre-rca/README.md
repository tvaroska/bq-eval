# Example: Use Case 6 — Agentic SRE Root-Cause Analysis

> End-to-end documentation blueprint composing [Use Case 6](../../specs/use-cases/sre-rca.md) across incident-investigation agents querying multi-petabyte log/trace warehouses, M:N incident correlation (`outcome_links`), `INFORMATION_SCHEMA.JOBS` warehouse-compute reconciliation, concrete outage slot circuit breakers, and delayed `T+7d..30d` post-mortem verification. **Status:** documentation walkthrough only (no runnable SRE RCA agent ships inside this folder).

## 1. Topology & Flow

- **M:N correlation & compute reality:** Multiple RCA runs map to one Sev-1 incident and one diagnostic trace spans linked alerts (`outcome.linked` -> `outcome_links`), while BigQuery scan/slot burn (`db.query.job_id`) frequently dwarfs LLM token spend.
- **Outage safety boundary:** Bounded `enterprise` `MERGE` partition pruning, `max_bytes_billed` caps, and pre-flight reservation-utilization checks ensure BQ Eval never starves live incident response slots during `5–10x` traffic spikes (`RL-2`/`RL-3`).

```mermaid
flowchart LR
  Inc["Sev-1 Alerts (M:N outcome.linked)"] --> Agent["SRE RCA Agent (Warehouse SQL + Metrics Tools)"]
  Agent -->|"db.query.job_id"| BQ["BigQuery Multi-PiB Warehouse (INFORMATION_SCHEMA.JOBS)"]
  Agent -->|"OTLP Spans"| Bronze["Bronze (_AllSpans + workflow_events_sor)"]
  BQ --> Jobs["agent_eval.bq_query_jobs"]
  Bronze --> Silver["Silver (tool_calls, outcome_links, events)"]
  Jobs --> Gold["Gold (v_bq_query_cost_attribution, v_enterprise_cost_per_verified_outcome)"]
  Silver --> Gold
```

## 2. Bronze Configuration (`presets/` & Open Ports)

| Surface | Target Reference | Required Configuration & Attributes |
|---|---|---|
| Agent & SQL tool spans | Collector Adapter Port ([attributes.md](../../specs/attributes.md)) | Emit `db.query.job_id`, `db.query.bytes_scanned`, `db.query.bytes_billed`, and `db.query.slot_ms` on warehouse query `execute_tool` spans alongside execution-time RFC 8785 `bq_eval.args_sha256` for runaway query loop detection. |
| M:N & delayed post-mortems | [`incident-postmortem`](../../presets/events/README.md) (`workflow_events_sor`) | Emit primary `outcome.id` on spans, secondary links via `outcome.linked` (`linked_outcome_id` in `payload_json`), and delayed authoritative `postmortem.verified` events `7–30 days` post-incident. |
| Authoritative BQ billing | [`sql/gold/regional/ddl.sql`](../../sql/gold/regional/ddl.sql) | Periodically sync `INFORMATION_SCHEMA.JOBS_BY_PROJECT` rows (`job_id`, `total_bytes_billed`, `total_slot_ms`, `pricing_mode`, `query_cost_usd`) into `agent_eval.bq_query_jobs`. |

## 3. Silver Tables Read

- [`sql/silver/tool_calls.sql`](../../sql/silver/tool_calls.sql) (`tool_calls`, `tool_calls_open`): projects `job_id`, `bytes_scanned`, `bytes_billed`, `slot_ms`, and `repeat_number` / `args_sha256`.
- [`sql/silver/events.sql`](../../sql/silver/events.sql), [`sql/silver/outcomes.sql`](../../sql/silver/outcomes.sql) & [`sql/silver/outcome_links.sql`](../../sql/silver/outcome_links.sql): projects `outcome.linked` -> `outcome_links` and incident lifecycle rows.

## 4. Gold Add-On Pipeline & Key Checks

- **Warehouse compute & M:N `CPVO` ([`cost_views.sql`](../../sql/gold/shared/cost_views.sql), [`cpvo_views.sql`](../../sql/gold/regional/cpvo_views.sql)):** `v_bq_query_cost_attribution` reconciles `bq_query_jobs` against `tool_calls_open.job_id`; `v_enterprise_cost_per_verified_outcome` allocates multi-incident spend via `outcome_links` (`1 / N` shares) and folds BigQuery scan/slot USD + LLM + judge cost into `CPVO` (`m16_live_cloud_proof.json` verified live query-cost attribution rows).
- **Repeated query bounds ([`ddl.sql`](../../sql/gold/regional/ddl.sql), [`eval_gates.sql`](../../sql/gold/regional/eval_gates.sql)):** `workload_thresholds.max_repeated_tool_calls` bounds identical repeated warehouse queries (`TOOL_LOOP`).

## 5. Current Implementation Status vs. Target Walkthrough

| Layer | Implemented in `bq-eval` Today | Missing / Pending Before End-to-End Execution |
|---|---|---|
| **Bronze / Fixtures** | `db.query.*` Silver schema/columns; `outcome_links` view; `m16_live_cloud_proof.json` synthetic query-job proof (`200` + `138` jobs) | Zero SRE RCA trace fixtures (`outcome_links` returned `0` rows in `m20` live receipt); `incident-postmortem` runnable adapter (`presets/events/` README only); multi-PiB outage replay fixture |
| **Silver / Gold** | `bq_query_jobs` DDL, `v_bq_query_cost_attribution`, `v_enterprise_cost_per_verified_outcome` (M:N `1/N` allocation) | `T+7d..30d` **`postmortem.verified` reconciliation SQL** (`0` SQL references today) joining persisted Gold snapshots past `light` TTLs; concrete `max_bytes_billed` / reservation slot circuit breakers; query-retry oscillation checks beyond identical-arg repeats |
| **Live Verification** | Query-job cost reconciliation on scratch BQ (`m16`) | Live incident-response trace capture, outage spike shedding, and delayed post-mortem ground-truth scoring |
