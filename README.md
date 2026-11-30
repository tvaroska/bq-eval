# BQ Eval

Evaluate, govern, and meter AI agent unit costs across clouds without moving raw prompts. Agents fail with HTTP 200 OK, and without real numbers, cost, quality, and availability turn into guesswork. Keep prompts, outputs, and PII inside each regional perimeter while consolidating text-free metrics and scores in BigQuery to make decisions with data.

![BQ Eval Architecture Overview](docs/assets/architecture_overview.svg)

## Architecture Across Per-Region Perimeters and Gold Hubs

1. **Your Systems & Bronze (in place):** Agents, inline gateways, and approval tools stay where they run. Gateways enforce live safety, access rules, and `1s/10s` `429` shedding locally (`Preventive Request-Path Enforcement Port`). **Traces** (`_AllSpans`, `_AllLogs`, BigLake Hive-partitioned Parquet/Iceberg payloads) and **Events** (three isolated 20-column `workflow_events` tables where landing location sets writer authority) remain in each cloud's native telemetry store across GCP, AWS, Azure, and on-prem (`presets/` + open Bronze **Ports, Adapters and Contracts**).
2. **Silver Core (in-region neutral facts):** One BigQuery SQL contract (`sql/silver/`, `22` JSON schemas) runs `< 10` base scans/view with inline V8 `LANGUAGE js` RFC 8785 JCS canonicalizers and `< 10`-scan rollups. Four isolated datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`) separate shareable **Open Metrics** from business-unit/tenant-filtered **Restricted Data** via 2-hop routine authorization, carrying zero prices and zero pass flags.
3. **Local Judges, Blind SME Review & Offline CI:** Inside each regional perimeter (`--mode regional-eval`), deterministic SQL rules check every settled turn before sampled local judges (`AI.GENERATE_TABLE` or Preview `AI.EVALUATE_AGENT`) and blind dual-human SME spot-checks (`scripts/blind_sme_kit.py`) inspect Restricted Data locally. Pre-merge checks run in a `< 5s` CPU warm/disk-cached offline BigQuery-SQL runner (`bq_eval/runner/`, `CI_ONLY`).
4. **Consolidated Regional Gold Hubs (BigQuery):** Separate `US` or `EU` protected BigQuery Hubs (`--mode gold-hub`, or co-located `--mode gold`) receive six schema-checked, text-free hand-off tables (`gold_handoff_{trace_eval,outcomes,outcome_traces,eval_verdicts,sme_labels,bq_query_jobs}` plus `gold_handoff_batches` audit receipts) inside a dedicated `agent_eval_handoff` dataset via the `Hub Transfer Port` (`bq-eval transfer-handoff`), combining them with Open Metrics and Cloud Rates for Rogan-Gladen calibration (blanking uncalibrated scorecard pass rates rather than halting live traffic), fleet SLAs, 3-pool `FOCUS 1.2` chargeback, Cost per Verified Outcome (`CPVO`), `capacity` `v1.1` sizing exports, and PII-free GCS Retention-Lock WORM archives.

## Why Not Copy Traces Into an Eval Silo?

Copying production prompts, tool arguments, and PII into a separate evaluation SaaS duplicates sensitive data across security perimeters and detaches quality scores from Cloud Billing rates, retries, and business outcomes. Trusting raw LLM-as-a-judge pass rates without human ground truth masks systematic judge bias during model risk audits, while overloading live gateways with warehouse billing queries couples live availability to catalog refresh lag. BQ Eval keeps raw text in-region, separates sub-second gateway admission from `>= 5m` settled warehouse audits, and prices every attempt against verified outcomes.

## Built Today vs. Current Limits (`v0.7.0-rc1`)

- **Proven on BigQuery (`benchmarks/results/m20_silver_gold_live_receipt.json`):** Single-domain GCP Silver core + capacity extension (`--mode silver`) and co-located Silver-backed Gold Evaluation, Monitoring, and 3-pool `FOCUS 1.2` Cost views (`--mode gold`), Split-SA staging with 2-hop Authorized View isolation, Shape-3 reference upload hook (`bq_eval/upload/`), and V8 JS JCS parity (`11` spec vectors + `15` edge guards).
- **Verified offline in CI (not yet run on BigQuery):** Split `--mode regional-eval` and `--mode gold-hub` deployments, dedicated `agent_eval_handoff` exact-column contracts (`7` JSON schemas), per-business-unit staging with `caller_entitlements()` and open-metrics completeness guards, and the `Hub Transfer Port` (`bq-eval transfer-handoff` same-location SQL + Mode-3 GCS Parquet bridge, exercised end-to-end across two regions in the offline runner).
- **Disclosed synthetic and unverified limits:** `15` of `17` Silver manifest fixtures (`requests`, `burst_metrics_1m`, `workflow_events_*`, `platform_spans`, registries; leaving `outcomes*` views synthetic-only) remain `SYNTHETIC_UNTIL_RECORDED`; **`0` blind dual-human SME sheets collected yet** (`m2-live` uses model-vs-model proxy labels, and production `passes_irr_gate` fails closed until dual-human sheets import); org-level VPC-SC, live Cloud KMS CMEK, non-GCP Apache Iceberg spoke compute (`ADR-046` Modes 2–3), and high-volume `enterprise` compaction remain open ([open questions](specs/open-questions.md)).

## Documentation

- **Requirements (`specs/`):** [Layers](specs/layers.md) · [Silver](specs/silver.md) · [Gold](specs/gold.md) · [Features](specs/features.md) · [Shapes](specs/shapes.md) · [Attributes](specs/attributes.md) · [Use cases (`UC1`–`UC8`)](specs/use-cases.md) · [Clouds](specs/clouds.md) · [Capacity](specs/capacity.md) · [Open questions](specs/open-questions.md)
- **Design (`design/`):** [Overview](design/bq-eval.md) · [Layers](design/layers.md) · [Silver](design/silver.md) · [Gold](design/gold.md) · [Capacity](design/capacity.md) · [Clouds](design/clouds.md)
- **Paved Road & Governance:** [Presets (`presets/`)](presets/README.md) ([Agents](presets/agents/README.md) · [Gateways](presets/gateways/README.md) · [Events](presets/events/README.md)) · [Examples (`examples/`)](examples/README.md) · [Critical rules](CRITICAL.md) · [Decisions (`ADR-001`–`ADR-055`)](DECISIONS.md)

## Quick Start

```bash
uv sync --frozen --extra dev
bash scripts/gate.sh
node scripts/verify_jcs_js_parity.mjs
uv run bq-eval bootstrap --mode regional-eval --project-id demo-proj
uv run bq-eval bootstrap --mode gold-hub --project-id demo-proj
uv run bq-eval transfer-handoff --source-region us-central1 --from-time 2026-11-25T09:00:00Z --to-time 2026-11-25T11:00:00Z --source-project demo-region --hub-project demo-hub
uv run bq-eval demo --html-out /tmp/bq_eval_scorecard.html
uv run bq-eval serve --port 8080
```
