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
                                                     └─▶ capacity v1.3 / Optimizer / GCS WORM

Local/CI Eval Runner Port (<5s CI_ONLY): translates the exact Silver + Gold SQL offline
```

## Bronze

Bronze rests on **two telemetry pillars** left in place: **Traces** (spans in `_AllSpans`, OTel feedback/gateway logs in `_AllLogs`, and referenced content in BigLake storage) and **Events** (three VPC-SC-isolated 20-column `workflow_events` tables for systems of record, platform controls, and applications). Gateway and tool-proxy spans land in a trace store applications cannot write to, and that landing place — never a self-declared attribute — is what makes their facts verified (`ADR-034`). To simplify adoption without locking out custom stacks (`ADR-052`), version-pinned out-of-the-box configs live under [`presets/`](../presets/README.md) (`agents/`, `gateways/`, `events/`, shared per system type and gated on recorded traces), complete end-to-end workloads live under [`examples/`](../examples/README.md), and non-conforming frameworks, coding SDKs, custom gateways, or legacy systems normalize upstream through the **Upstream Bronze / OTel Collector Adapter Port** before landing.

## Silver

Silver is defined by **one logical BigQuery SQL contract**. A single-pass span router classifies up to three accepted telemetry shapes into internal `spans`, and the published views (`model_calls`, `tool_calls`, `events`, `trace_payloads`, `traces`, `outcomes`, `outcome_links`) sit over Bronze and three SCD-2 reference tables (`app_registry`, `tools`, `skill_registry`) maintained through the **Two-Speed CI/CD Dual-Registry Ingestion Port**. Physical layout (`ADR-048`) separates **four datasets** (`silver_internal` for `spans`, `jcs_*` inline V8 `DETERMINISTIC LANGUAGE js` UDFs + SQL `SHA256`, `unit_entitlements`, and the three `workflow_events` copies; `silver_ref` for SCD-2 reference tables; `silver_restricted`, where in the default profile each function keeps only the caller's `(business_unit, tenant_id)` via `unit_entitlements` and row policies cover stored tables, `ADR-044`, `ADR-047`; and `silver_open`, isolated via 2-hop routine authorization with zero access to `silver_internal` or Shape-3 buckets and supporting multi-project landing zones and split compaction SAs). The default (`light`) profile deploys each object via `bq-eval bootstrap --mode silver` (or `--mode regional-eval` alongside in-region Gold evaluation) as a table function of an explicit time window, with fixed-window wrapper views; the high-volume (`enterprise`) profile (`ADR-081`, amending `ADR-035`) appends settled windows into `silver_internal.spans_settled` with `APPENDS()`/MV support (implemented offline in `enterprise_silver.py`; multi-PiB live soak pending). See [silver](silver.md).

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

Dependencies point one way: Gold reads published Silver views, open twins, and reference tables; Silver reads Bronze and reference tables. No add-on reads Bronze, raw `spans`, or another add-on's internals. Cross-repo tools consume versioned **Ports, Adapters and Contracts** only (`ADR-001`). A Gold Hub reads the regional hand-off dataset only, never regional Gold or Silver: the region publishes all 18 transferred tables there (`ADR-061`).

## One SQL renderer for deploy and the offline runner (`ADR-062`)

Deploy and the offline runner fill the SQL with the same code, so the text a test executes is the text deploy sends.

- **Settings:** `DeploySettings` (`bq_eval/core/contract/deploy_settings.py`) is the one settings type passed whole to render/deploy/runner entry points (`ADR-062`, `ADR-068`, `ADR-071`), including `handoff_staleness_minutes`, `hub_expected_regions`, and optional `workflow_events_{sor,platform,app}_dataset`. It sits in `core` because `runner` may import `core` only.
- **Renderer & side validator:** `bq_eval/core/engine/sql_render.py` holds the one placeholder table (`placeholder_values`), the one render function (`render_sql`) and the one ordered statement list of a mode (`bootstrap_statements`). `bq_eval/core/engine/sql_read_set.py` checks rendered read/write-sets across all four modes at both deploy validation and runner start (`ADR-070`). `bq_eval/deploy/engine/bootstrap.py` keeps the dry-run skip rule and offline validators; `BigQueryEvalBackend` lives in `bq_eval/deploy/engine/bq_client.py` (`ADR-071`), while `HourlyBurndownBackend` lives in `bq_eval/core/engine/ports.py` and row parsers live in `bq_eval/core/engine/summary_rows.py`.
- **Runner:** `register_bootstrap` (`bq_eval/runner/engine/bronze_bridge.py`) registers that list on the runner, while stateless fixture coercion/DDL loaders live in `bq_eval/runner/engine/fixtures.py` (`ADR-071`). The CI-only profile renders the same list and keeps the statements of its files. `register_silver_file` and `load_silver_manifest` accept optional `settings` and render via `render_sql`.
- **Offline settings value:** `OFFLINE_DEPLOY_SETTINGS` (`bq_eval/runner/contract/spec.py`) equals the deploy defaults in every field but four: platform traces are read from `platform_traces._AllSpans` and platform logs from `platform_logs._AllLogs`, where the fixtures load gateway spans and logs.
- **Look-back:** `gold_lookback_hours` is 720 offline, as in deploy. A fixture row older than 30 days before the runner's clock is outside the Gold views that use the look-back.
- **Text helpers & SME I/O:** `bq_eval/core/engine/sql_text.py` holds the one statement splitter, single-pass comment-and-literal stripper (`strip_sql_comments_and_literals`, `ADR-070`), token skipper, balanced-parens extractor, and top-level comma splitter; `bq_eval/core/engine/handoff_schema.py` holds the one loader of the pinned hand-off schemas. Pure SME kit logic lives in `bq_eval/core/engine/sme_kit.py` while file/CSV/HTML I/O lives in `bq_eval/cli/sme_io.py` (`ADR-071`). `split_procedure_body` (`bq_eval/runner/engine/procedures.py`) stays a second loop over the same token skipper so `IF ... END IF` and `WHILE ... END WHILE` stay whole.
- **Disk cache:** the key of the runner's cached warehouse covers every field of `placeholder_values(OFFLINE_DEPLOY_SETTINGS)`, the path and bytes of each boot file, and the engine fingerprint (the runner's engine modules, `sqlglot` version, and core contract/render/validator modules incl. `sql_read_set.py`).
- **Check:** `tests/test_sql_render_parity.py` compares the texts handed to the runner's `register_sql` with `bootstrap_statements` and with deploy's `render_bootstrap_statements` in the four modes, for the cached warehouse boot and for single-file registration. It pins the four fields, one defining module per placeholder name and one definition of each text helper.
- **What the check does not show:** that a statement behaves the same in both engines. The runner translates each statement to SQLite, does not execute `CREATE SCHEMA`, `CREATE MODEL`, `CREATE EXTERNAL TABLE` or row access policies, and runs its own Python code for the JavaScript hash functions (`bq_eval/runner/engine/silver_udfs.py`). The transfer template keeps its own renderer (`bq_eval/core/engine/handoff_template.py`), filled at transfer time. What is left open is in [open-questions.md](../specs/open-questions.md).

## Where Python and UDFs are allowed

Silver runs inside BigQuery SQL with zero external Python services; fallback RFC 8785 (JCS) canonical hashing uses deterministic inline V8 JavaScript UDFs (`jcs_canonicalize`, `jcs_tool_args_canonicalize` via `DETERMINISTIC LANGUAGE js` wrapped by native SQL `BYTE_LENGTH <= 65,532` and `TO_HEX(SHA256(...))`, zero external connection, CMEK- and Query-Cache-compatible; `ADR-041`, `ADR-048`). Gold uses Python only where SQL cannot express the calculation (preferring in-BigQuery Python stored procedures). Deployment tooling, the Local/CI Eval Runner CLI, and the reference async Hive-partitioned (`dt`/`hr`) BigLake upload hook (`bq_eval/upload/`) run outside BigQuery.

## Extensions

The core is one location-aligned processing domain (defaulting to a `US` or `EU` multi-region Hub). Two modular extensions add to it without changing the core:

- **More than one cloud or region:** non-GCP clouds (AWS/Azure Apache Iceberg V2 via Borderless Lakehouse or Cross-Cloud Connections, `ADR-046`) and sovereign single-region GCP spokes run the same Silver contract and In-Cloud Judge Port locally, federating or staging text-free open rows and verdicts (`v_eval_verdicts_text_free`) into regional BigQuery Gold Hubs (`--mode gold-hub`). See [clouds](clouds.md).
- **Capacity and governance:** custom-proxy `1:N` `requests` (`x-client-request-id`), `burst_metrics_1m`, SCD-2 `capacity_pools`/`capacity_allocations` (3-pool `FOCUS 1.2` + invoice reconciliation + pro-rata `order_id` splits), and extended `allowed_models`. See [capacity](capacity.md).

## Settled items that were open questions (`ADR-029`–`ADR-033`)

- **Hub region & residency (`ADR-031`):** Multi-region (`US` or `EU`) is the default Hub topology with strict per-domain location/CMEK alignment (never mix `US` and `us-east4` in one query domain); non-hub sovereign/single regions act as spokes via the Hub Transfer Port.
- **Regulated WORM & RTBF (`ADR-031`):** Regulated snapshots export to PII-free **GCS Bucket Retention-Lock + CMEK** archives (not BigQuery tables alone) paired with per-subject crypto-shredding DEKs for RTBF (`terraform/main.tf`, `sql/gold/outward/regional_audit_and_optimizer.sql`, `v_gold_worm_snapshot_candidates`).
- **Fast local/CI gates (`ADR-032`):** Sub-5s DevAI PR gates and offline optimizer sweeps run through the **Local/CI Eval Runner Port** (`CI_ONLY`), never polling BigQuery.
- **Cross-cloud skew (`ADR-031`):** Hub views flag split traces whose remote spoke `transfer_watermark_utc` has not yet advanced as `remote_fragment_pending = true`.
- **Outcome status (`ADR-029`):** `rejected | denied` added alongside `guardrail.intervention` and synced into cross-repo `EVAL-P11`.

## SQL files by job (`ADR-063`)

- **Silver:** `events_landed.sql` (the internal function that reads the three `workflow_events_*` tables, guardrail span events and evaluation log rows), `events.sql` (`events_base` with the closing spans, `events`, `events_open`), `outcome_links.sql`.
- **Rule gate:** three table functions, each reading the previous once: `gold_trace_rule_gate` (`eval_gates.sql`: every base read, the settle filter, the clauses), `gold_trace_tail_classes` (`tail_classes.sql`), `gold_trace_sql_evaluation` (`trace_cost.sql`: cost columns and the public 86-column output). `judge_turn_views.sql` holds the two views that feed the judges.
- **Cost:** `cost_views.sql`, `trace_waterfall.sql`, `request_reconciliation.sql`.
- **Staging:** `staging_open_sources.sql` (one source per hand-off table the open procedure writes) and `staging_open.sql` (the procedure); `staging_restricted_sources.sql` (the staged tables, the `v_staged_*` views, four helper functions) and `staging_restricted.sql` (the procedure, which builds its hand-off rows from temporary snapshots).
- **Calibration status:** `sql/gold/shared/calibration_status.sql`, one view per variant, created before the roll-up in every mode.

## Test tiers (`ADR-064`)

The tiers are markers in `pyproject.toml`: `unit` (no SQL on the offline runner, also when the tier runs alone), `slow` (5 s or more in the whole-suite run of 2026-12-03), `sql_runner` (every other test). `tier_problem` and `pytest_collection_modifyitems` in `tests/conftest.py` stop collection with a usage error that names a test with no tier or two. Shared helpers live in `tests/support.py` (`ADR-072`). `copy_runner` (`bq_eval/runner/engine/bronze_bridge.py`) copies a registered warehouse, so tests pay bootstrap registration once per mode, region and session user. `-m unit` is the inner loop and `-m "not slow"` the middle run.
