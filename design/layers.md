---
type: reference
up: "bq-eval.md"
down:
  - "silver.md"
  - "gold.md"
  - "clouds.md"
  - "capacity.md"
tags: [bq-eval, layers]
---

# Layers

> How Bronze, Silver, and Gold fit together, what runs where, and which way the dependencies point. Requirements: [specs/layers.md](../specs/layers.md).

```
Per-Region Perimeter (Prompts, outputs & PII stay local; --mode silver | regional-eval)
┌──────────────────────────────────────────────────────────────────────────────────────────┐
│ Preventive Request-Path Port (Inline Gateways: <1m safety/auth, 1s/10s 429, x-request)  │
│         │ attested receipts & spans                                                      │
│         ▼                                                                                │
│ Agents & Approvals ──▶ Bronze (Traces + 3x workflow_events)                              │
│                            │                                                             │
│                            ▼                                                             │
│                        Silver Core (4 isolated datasets, V8 JS JCS, SCD-2 silver_ref)    │
│                         ├─ silver_open ──────────────────────┐                           │
│                         └─ silver_restricted ──▶ Local Eval  ├─ Text-Free Metrics &      │
│                               (Rule 0, Judges & Blind SME) ──┘  Scores (v_eval_verdicts) │
└──────────────────────────────────────────────────────────────┼───────────────────────────┘
                                                               ▼
Consolidated Regional Gold Hub (US/EU Protected BigQuery; --mode gold-hub | gold)
  Cloud Rates + Open Metrics + Text-Free Scores ──▶ Calibrated SLAs, 3-Pool FOCUS 1.2 & CPVO
                                                     └─▶ capacity v1.1 / Optimizer / GCS WORM

Local/CI Eval Runner Port (<5s CI_ONLY): translates the exact Silver + Gold SQL offline
```

## Bronze

Bronze rests on **two telemetry pillars** left in place: **Traces** (spans in `_AllSpans`, OTel feedback/gateway logs in `_AllLogs`, and referenced content in BigLake storage) and **Events** (three VPC-SC-isolated 20-column `workflow_events` tables for systems of record, platform controls, and applications). Gateway and tool-proxy spans land in a trace store applications cannot write to, and that landing place — never a self-declared attribute — is what makes their facts verified (`ADR-034`). To simplify adoption without locking out custom stacks (`ADR-052`), version-pinned out-of-the-box configs live under [`presets/`](../presets/README.md) (`agents/`, `gateways/`, `events/`, shared per system type and gated on recorded traces), complete end-to-end workloads live under [`examples/`](../examples/README.md), and non-conforming frameworks, coding SDKs, custom gateways, or legacy systems normalize upstream through the **Upstream Bronze / OTel Collector Adapter Port** before landing.

## Silver

Silver is defined by **one logical BigQuery SQL contract**. A single-pass span router classifies up to three accepted telemetry shapes into internal `spans`, and the published views (`model_calls`, `tool_calls`, `events`, `trace_payloads`, `traces`, `outcomes`, `outcome_links`) sit over Bronze and three SCD-2 reference tables (`app_registry`, `tools`, `skill_registry`) maintained through the **Two-Speed CI/CD Dual-Registry Ingestion Port**. Physical layout (`ADR-048`) separates **four datasets** (`silver_internal` for `spans`, `jcs_*` inline V8 `DETERMINISTIC LANGUAGE js` UDFs + SQL `SHA256`, `unit_entitlements`, and the three `workflow_events` copies; `silver_ref` for SCD-2 reference tables; `silver_restricted`, where in the default profile each function keeps only the caller's `(business_unit, tenant_id)` via `unit_entitlements` and row policies cover stored tables, `ADR-044`, `ADR-047`; and `silver_open`, isolated via 2-hop routine authorization with zero access to `silver_internal` or Shape-3 buckets and supporting multi-project landing zones and split compaction SAs). The default (`light`) profile deploys each object via `bq-eval bootstrap --mode silver` (or `--mode regional-eval` alongside in-region Gold evaluation) as a table function of an explicit time window, with fixed-window wrapper views; the high-volume (`enterprise`) profile is design only, with a stored text-free span base under the same functions as the candidate (`ADR-035`). See [silver](silver.md).

Silver reads no prices and sets no pass.

## Gold & Adjacent Ports

- **Gold add-ons (detective `>= 5m`):** Each add-on (Evaluation, Monitoring, Cost) is separate and optional, reads only published Silver views, defines its own pass, enforces concrete slot/scan circuit breakers, and keeps daily stored results (with PII-free **GCS Bucket Retention-Lock + CMEK** WORM exports + RTBF crypto-shredding for regulated tiers). See [gold](gold.md).
- **Preventive Request-Path Enforcement Port:** Synchronous blocking (`< 1m` identity guards, inline RFC 8785/SoD/TTL, DLP/safety blocking, `allowed_models` rejection, `1s/10s` `429` shedding, `100 MB` streaming, daytime-PT blocking of `optimize`) executes in gateways and tool proxies — never BigQuery SQL.
- **Local/CI Eval Runner Port (`< 5s` `CI_ONLY`):** Executes the exact Silver SQL translator + deterministic Gold `Rule 0` locally over OTLP fixtures for DevAI PR merge gates and offline optimizer sweeps.

| Add-on | Reads | Adds |
|---|---|---|
| Evaluation | `traces`, `outcomes`, `outcome_links`, `model_calls`, `tool_calls`, `events`, `trace_payloads`, SCD-2 refs | Completed turns, deterministic policy/HITL/MNPI/fiduciary checks, session reconstruction, deterministic judges, stratified `SR 11-7` calibration, GCS WORM snapshots, Optimizer Port |
| Monitoring | `traces_open`, `outcomes_open`, `model_calls`, `tool_calls_open`, `events_open`, SCD-2 refs | Latency, TTFT, loops, dynamic tool churn, `thought_signature` & session rollups, throttling, SLAs, settled/skew checks |
| Cost | `traces_open`, `outcomes_open`, `outcome_links`, `model_calls`, `tool_calls_open`, SCD-2 refs | Per-attempt `1:N` pricing, 3-pool `FOCUS 1.2` + invoice reconciliation, `INFORMATION_SCHEMA.JOBS` warehouse compute, `CPVO`, `capacity` export |

## Dependency rule

Dependencies point one way: Gold reads published Silver views, open twins, and reference tables; Silver reads Bronze and reference tables. No add-on reads Bronze, raw `spans`, or another add-on's internals. Cross-repo tools consume versioned **Ports, Adapters and Contracts** only (`ADR-001`).

## Where Python and UDFs are allowed

Silver runs inside BigQuery SQL with zero external Python services; fallback RFC 8785 (JCS) canonical hashing uses deterministic inline V8 JavaScript UDFs (`jcs_canonicalize`, `jcs_tool_args_canonicalize` via `DETERMINISTIC LANGUAGE js` wrapped by native SQL `BYTE_LENGTH <= 65,532` and `TO_HEX(SHA256(...))`, zero external connection, CMEK- and Query-Cache-compatible; `ADR-041`, `ADR-048`). Gold uses Python only where SQL cannot express the calculation (preferring in-BigQuery Python stored procedures). Deployment tooling, the Local/CI Eval Runner CLI, and the reference async Hive-partitioned (`dt`/`hr`) BigLake upload hook (`bq_eval/upload/`) run outside BigQuery.

## Extensions

The core is one location-aligned processing domain (defaulting to a `US` or `EU` multi-region Hub). Two modular extensions add to it without changing the core:

- **More than one cloud or region:** non-GCP clouds (AWS/Azure Apache Iceberg V2 via Borderless Lakehouse or Cross-Cloud Connections, `ADR-046`) and sovereign single-region GCP spokes run the same Silver contract and In-Cloud Judge Port locally, federating or staging text-free open rows and verdicts (`v_eval_verdicts_text_free`) into regional BigQuery Gold Hubs (`--mode gold-hub`). See [clouds](clouds.md).
- **Capacity and governance:** custom-proxy `1:N` `requests` (`x-client-request-id`), `burst_metrics_1m`, SCD-2 `capacity_pools`/`capacity_allocations` (3-pool `FOCUS 1.2` + invoice reconciliation + pro-rata `order_id` splits), and extended `allowed_models`. See [capacity](capacity.md).
