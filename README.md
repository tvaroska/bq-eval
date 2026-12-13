# BQ Eval

Evaluate, govern, and meter AI agent unit costs across clouds without moving raw prompts. Agents fail with HTTP 200 OK; keeping prompts, outputs, and PII inside each regional perimeter while consolidating text-free metrics and scores in BigQuery turns cost, quality, and safety into measurable facts.

![BQ Eval Architecture Overview](docs/assets/architecture_overview.svg)

## What Runs Where

1. **Bronze (in place):** Agents, inline gateways, and approvals stay where they run. Gateways handle live blocking and `429` shedding. Traces (`_AllSpans`, `_AllLogs`, BigLake Shape-3 payloads) and three isolated `workflow_events` tables stay in native cloud stores (`presets/` + Bronze **Ports, Adapters and Contracts**).
2. **Silver (per region):** `17` BigQuery SQL files (`22` JSON schemas) normalize traces into neutral facts with single-pass routing and inline V8 JS RFC 8785 hashing. Four datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`) isolate open metrics from unit-filtered restricted data via 2-hop routine auth, with zero prices or pass flags.
3. **Regional Gold & Local Judges (per region):** `--mode regional-eval` runs deterministic SQL rules on 100% of settled turns before local judges (`AI.GENERATE_TABLE` / `AI.EVALUATE_AGENT`) and blind dual-human SME review (`bq-eval sme-kit`) inspect restricted text locally.
4. **Consolidated Gold Hub (BigQuery):** `--mode gold-hub` (`US`/`EU`, zero stand-ins, or co-located `--mode gold`) ingests `18` text-free hand-off tables plus `gold_handoff_batches` (`19` schemas) from regional `agent_eval_handoff` via `sql/gold/templates/gold_hub_transfer.sql.tpl`. All `27` region-keyed Hub views (plus `2` static lookup views) and `8` outward contracts (`capacity` `v1.3`, optimizer, WORM, march-of-nines) isolate regions sharing an app ID.
5. **Where "Verified" Is Decided:** `sql/gold/shared/calibration_status.sql` determines whether each region, app, and rubric is `CALIBRATED`. `sql/gold/shared/outcome_rollup.sql` sets `is_verified`: outcomes pass only when rules pass and no calibrated judge fails; uncalibrated judges fail closed to `NULL` so verified counts and CPVO stay blank.

## Why Not Copy Traces Into an Eval Silo?

Copying raw prompts, tool arguments, and PII into an external SaaS duplicates sensitive data across perimeters and detaches quality scores from billing rates, retries, and business outcomes. Uncalibrated judges hide bias during model risk audits, while billing queries on gateways couple uptime to catalog lag. BQ Eval keeps raw text in-region, separates live gateway admission from `>= 5m` warehouse audits, and prices every attempt against verified outcomes.

## Built Today vs. Current Limits (`v0.7.0-rc3`)

- **Two-project live BigQuery proof (`benchmarks/results/region_hub_live_receipt.json`, `935aa2e`, `git_dirty: false`, `sql_changed_since_live_capture: true` post-`ADR-076`):** Ran `scripts/run_region_hub_live_proof.py` across two US projects (`regional-eval` `187` stmts + empty `gold-hub` `56` stmts, `0` stand-ins), matching Hub `v_agent_eval_and_finops_summary` bit-exact (`2` rows, `0` diffs) against regional `v_staged_agent_eval_and_finops_summary`, passing impersonated `bq_same_location` + non-empty `gcs_bridge` transfers (`AccessDenied` on `agent_eval_internal.eval_results` and `silver_restricted`), `0` free-text leaks across `18` Hub tables, `29/29` Hub views (`13` equal incl. 2-hop `v_eval_verdicts_text_free`, `15` Hub-only populated, `1` Hub `2`-row summary whose unmaterialized regional view stays `PlanError`), 5 probes (`events_open_3level`, `rule_gate_chain`, `timestamp_tvf_column`, uncalibrated Step-3 `NULL`, Hub sanitization count), and auto-teardown (3 other unmaterialized regional live sub-views stay `PlanError`). Historical `3a1f689` receipt (`m20_silver_gold_live_receipt.json`, V8 JS JCS `11` spec vectors + `15` edge guards) stays preserved with `sql_changed_since_live_capture: true`.
- **Verified offline (`864` tests):** Rendered read/write-set checked across all four modes (`493` statements, `0` findings, `19` of `20` boundary mutations rejected), one SQL renderer for deploy and the `< 5s` CPU warm/disk-cached offline BigQuery-SQL runner (`CI_ONLY`), low-water watermark with `STALLED`/`NEVER_STAGED` health, `90` hand-off string checks, fail-closed `is_verified`, as-of-call allow-lists, and `capacity` `v1.3` reservation splits.
- **Disclosed limits:** `15` of `17` Silver manifest fixtures remain `SYNTHETIC_UNTIL_RECORDED`; **`0` blind dual-human SME sheets collected yet** (production fails closed until sheets import); VPC-SC, live CMEK, non-GCP spokes, and `enterprise` compaction stay open ([open questions](specs/open-questions.md)).

## Which Tests to Run

- **Python / docs:** `uv run --offline --no-sync pytest -m unit -q`
- **SQL / runner:** `uv run --offline --no-sync pytest -m "not slow" -q`
- **Full gate:** `bash scripts/gate.sh` (lint, types, AST, all `864` tests in parallel, 14 CLI smokes)

## Documentation

- **Start here:** [Overview](design/bq-eval.md) · [Operations](design/operations.md) · [Critical rules](CRITICAL.md) · [Decisions (`ADR-001`–`ADR-076`)](DECISIONS.md)
- **Specs:** [Layers](specs/layers.md) · [Silver](specs/silver.md) · [Gold](specs/gold.md) · [Features](specs/features.md) · [Shapes](specs/shapes.md) · [Attributes](specs/attributes.md) · [Use cases](specs/use-cases.md) · [Clouds](specs/clouds.md) · [Capacity](specs/capacity.md) · [Open questions](specs/open-questions.md)
- **Design:** [Layers](design/layers.md) · [Silver](design/silver.md) · [Gold](design/gold.md) · [Capacity](design/capacity.md) · [Clouds](design/clouds.md) · [Presets](presets/README.md) · [Examples](examples/README.md)

## Quick Start

Base install (`uv sync --frozen`) runs all product CLI commands; add `--extra runner`, `--extra demo`, or `--extra dev` for offline SQL, demo workbench, or tests.

```bash
# Install full dev environment (base + runner + demo + tests)
uv sync --frozen --extra dev
# Run full lint, type, AST, test, and CLI smoke gate
bash scripts/gate.sh
# Verify V8 JS vs Python RFC 8785 JCS parity
node scripts/verify_jcs_js_parity.mjs
# Validate rendered regional Silver + Gold SQL offline
uv run bq-eval bootstrap --mode regional-eval --project-id demo-proj
# Validate rendered standalone Gold Hub SQL offline
uv run bq-eval bootstrap --mode gold-hub --project-id demo-proj
# Preview rendered Hub transfer SQL
uv run bq-eval transfer-handoff --source-region us-central1 --from-time 2026-11-25T09:00:00Z --to-time 2026-11-25T11:00:00Z --source-project demo-region --hub-project demo-hub
# Build offline scorecard HTML from bundled m2-live corpus
uv run bq-eval demo --html-out /tmp/bq_eval_scorecard.html
# Launch local scorecard UI on loopback port 8080
uv run bq-eval serve --port 8080
```
