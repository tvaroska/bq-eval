# BQ Eval

Evaluate, govern, and meter AI agent unit costs across clouds without moving raw prompts. Agents fail with HTTP 200 OK, and without real numbers, cost, quality, and availability turn into guesswork. Keep prompts, outputs, and PII inside each regional perimeter while consolidating text-free metrics and scores in BigQuery to make decisions with data.

![BQ Eval Architecture Overview](docs/assets/architecture_overview.svg)

## Architecture Across Per-Region Perimeters and Gold Hubs

1. **Your Systems & Bronze (in place):** Agents, inline gateways, and approvals stay where they run. Gateways enforce local safety, access rules, and `1s/10s` `429` shedding (`Preventive Request-Path Enforcement Port`). **Traces** (`_AllSpans`, `_AllLogs`, BigLake Hive Parquet/Iceberg payloads) and **Events** (three isolated 20-column `workflow_events` tables where landing sets authority) stay in native cloud stores across GCP, AWS, Azure, and on-prem (`presets/` + open Bronze **Ports, Adapters and Contracts**).
2. **Silver Core (in-region neutral facts):** One BigQuery SQL contract (`sql/silver/`, `22` JSON schemas) runs `< 10` base scans/view with inline V8 `LANGUAGE js` RFC 8785 JCS canonicalizers and `< 10`-scan rollups. Four datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`) split **Open Metrics** from unit-filtered **Restricted Data** via 2-hop routine auth, with zero prices or pass flags.
3. **Local Judges, Blind SME Review & Offline CI:** Inside each region (`--mode regional-eval`), deterministic SQL rules check every settled turn before sampled local judges (`AI.GENERATE_TABLE` or Preview `AI.EVALUATE_AGENT`) and blind dual-human SME spot-checks (`bq-eval sme-kit`) inspect Restricted Data locally. Pre-merge checks run in a `< 5s` CPU warm/disk-cached offline BigQuery-SQL runner (`bq_eval/runner/`, `CI_ONLY`).
4. **Consolidated Regional Gold Hubs (BigQuery):** Separate `US` or `EU` Hubs (`--mode gold-hub`, empty-project ready with zero stand-ins, or co-located `--mode gold`) ingest `18` text-free hand-off tables plus `gold_handoff_batches` (`19` schemas) in `agent_eval_handoff` via one shared template (`sql/gold/templates/gold_hub_transfer.sql.tpl`). All `26` non-pricing Hub views and all `6` outward contracts (`capacity` `v1.3`, optimizer, audit) key on `source_region` so regions sharing an `apphub_application_id` never pool.

## Why Not Copy Traces Into an Eval Silo?

Copying raw prompts, tool arguments, and PII into an external eval SaaS duplicates sensitive data across perimeters and detaches quality scores from Cloud Billing rates, retries, and business outcomes. Trusting uncalibrated LLM judges masks systematic bias during model risk audits, while overloading gateways with billing queries couples uptime to catalog lag. BQ Eval keeps raw text in-region, separates sub-second gateway admission from `>= 5m` warehouse audits, and prices every attempt against verified outcomes.

## Built Today vs. Current Limits (`v0.7.0-rc1`)

- **Historical BigQuery proof (`3a1f689`, pre-`ADR-057`, `benchmarks/results/m20_silver_gold_live_receipt.json`):** Captured live on 2026-12-01 across two US BigQuery projects (`--mode regional-eval` + empty-project `--mode gold-hub`, `0` stand-ins), verifying `18`-table `bq_same_location` and `gcs_bridge` Parquet transfers, `37`-column summary and `CPVO` parity, 2-hop Authorized View isolation (`403`/`200`), Shape-3 uploads (`bq_eval/upload/`), and V8 JS JCS (`11` spec vectors + `15` edge guards). Dashboards read staged (`~1.6s`) and Hub (`~1.2s`) summaries because unmaterialized live `v_agent_eval_and_finops_summary` hits BigQuery's planner ceiling. After `ADR-057` reorganized Gold SQL and added `source_region` keys, the receipt is marked `sql_changed_since_live_capture: true` until the next live run.
- **Verified offline in CI (current tree):** Content-enforced `SQL_MANIFEST` across `sql/gold/{shared,regional,hub,outward}/`, single executed `gold_hub_transfer.sql.tpl` across CLI/GCS bridge/Terraform/offline runner, backfill-safe staging, deduped thresholds, two-region shared-app isolation across all `26` non-pricing Hub views, `19` hand-off + `6` outward schemas, readable `eval_gates.sql` (`<= 32,768 B`), `bq-eval sme-kit`, `capacity` `v1.3` splitting one reservation between regions (`ADR-059`), a short-code check on `12` open Silver strings (`ADR-060`), a hand-off the transfer reads from one regional dataset (`ADR-061`), one SQL renderer for deploy and the offline runner (`ADR-062`), and fast `-m unit` tier.
- **Disclosed synthetic and unverified limits:** `15` of `17` Silver manifest fixtures (`requests`, `burst_metrics_1m`, `workflow_events_*`, `platform_spans`, registries; leaving `outcomes*` synthetic-only) remain `SYNTHETIC_UNTIL_RECORDED`; **`0` blind dual-human SME sheets collected yet** (`m2-live` uses proxy labels; production `passes_irr_gate` fails closed until sheets import); the text check covers `12` of `117` application-written strings in open Silver objects; `ADR-059`–`ADR-062` have not run on BigQuery or Terraform; org VPC-SC, live KMS CMEK, non-GCP Iceberg spokes (`ADR-046`), and `enterprise` compaction stay open ([open questions](specs/open-questions.md)).

## Documentation

- **Requirements (`specs/`):** [Layers](specs/layers.md) · [Silver](specs/silver.md) · [Gold](specs/gold.md) · [Features](specs/features.md) · [Shapes](specs/shapes.md) · [Attributes](specs/attributes.md) · [Use cases (`UC1`–`UC8`)](specs/use-cases.md) · [Clouds](specs/clouds.md) · [Capacity](specs/capacity.md) · [Open questions](specs/open-questions.md)
- **Design & Ops (`design/`):** [Overview](design/bq-eval.md) · [Layers](design/layers.md) · [Silver](design/silver.md) · [Gold](design/gold.md) · [Capacity](design/capacity.md) · [Clouds](design/clouds.md) · [Operations](design/operations.md)
- **Paved Road & Governance:** [Presets (`presets/`)](presets/README.md) ([Agents](presets/agents/README.md) · [Gateways](presets/gateways/README.md) · [Events](presets/events/README.md)) · [Examples (`examples/`)](examples/README.md) · [Critical rules](CRITICAL.md) · [Decisions (`ADR-001`–`ADR-062`)](DECISIONS.md)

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
