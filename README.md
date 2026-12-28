# BQ Eval

Evaluate, govern, and meter AI agent unit costs across clouds without moving raw prompts. Agents fail with HTTP 200 OK; keeping prompts, outputs, and PII inside each regional perimeter while consolidating text-free metrics and scores in BigQuery turns cost, quality, and safety into measurable facts. *(Apache-2.0 open-source reference blueprint; not an official Google Cloud product.)*

![BQ Eval Architecture Overview](docs/assets/architecture_overview.svg)

## What Runs Where

1. **Bronze (in place):** Agents, gateways, and approvals stay where they run; gateways handle live blocking and `429` shedding. Traces (`_AllSpans`, `_AllLogs`, Shape-3 BigLake payloads) and three isolated `workflow_events` tables stay in native stores (`presets/` + Bronze **Ports, Adapters and Contracts**).
2. **Silver (per region):** `17` BigQuery SQL files (`22` JSON schemas) normalize traces into neutral facts via single-pass routing and inline V8 JS RFC 8785 hashing. Four datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`) isolate open metrics from restricted data via 2-hop routine auth, with zero prices or pass flags.
3. **Regional Gold & Local Judges (per region):** `--mode regional-eval` runs SQL rules on 100% of settled turns before local judges (`AI.GENERATE_TABLE` / `AI.EVALUATE_AGENT`) and blind SME review (`bq-eval sme-kit`) inspect restricted text locally, publishing `4` regional outward views (WORM audit, optimizer, `v_pass_hat_k`, `v_march_of_nines_frontier`).
4. **Consolidated Gold Hub (BigQuery):** `--mode gold-hub` (`US`/`EU`, zero stand-ins, or co-located `--mode gold`) ingests `18` text-free hand-off tables plus `gold_handoff_batches` (`19` schemas) via `sql/gold/templates/gold_hub_transfer.sql.tpl` alongside Cloud Billing `FOCUS 1.2` rows. All `32` region-keyed Hub views (plus `2` static views) and `4` Hub outward contracts (`capacity` `v1.3` live/staged burndown, risk governance, model lifecycle; `8` total) isolate regions sharing an app ID.
5. **Where "Verified" Is Decided:** `sql/gold/shared/calibration_status.sql` marks each region, app, and rubric `CALIBRATED`. `sql/gold/shared/outcome_rollup.sql` sets `is_verified`: outcomes pass when rules pass and no calibrated judge fails; uncalibrated judges fail closed to `NULL` so verified counts and CPVO stay blank.

## Why Not Copy Traces Into an Eval Silo?

Copying raw prompts and PII into an external SaaS duplicates sensitive data across perimeters and detaches quality from billing. BQ Eval keeps text in-region, separates gateway blocking from `>= 5m` warehouse audits, and prices every attempt against verified outcomes.

## Built Today vs. Current Limits (`v0.7.0-rc5`)

- **Live BigQuery & Terraform proof (`benchmarks/results/region_hub_live_receipt.json`, `4f58874`, `git_dirty: false`, `sql_changed_since_live_capture: true` after local M19 SQL edits):** Ran `scripts/run_region_hub_live_proof.py` on US (`proof09`, `regional-eval` `198` stmts, empty `gold-hub` `62` stmts, `0` stand-ins, `34/34` Hub views) and EU (`europe-west1`) pairs, matching staged summary (`2` rows, `0` diffs), impersonated `bq_same_location` + `gcs_bridge` transfers (`AccessDenied` on restricted sources), non-owner routine auth, `0` Hub leaks (`18` tables), and live `terraform apply`/0-drift/`destroy` (`54/54`; regional live sub-views stay `PlanError`). Historical `3a1f689` receipt (`m20_silver_gold_live_receipt.json`, JCS `11` spec vectors + `15` edge guards) preserved.
- **Verified offline (`960` tests):** Rendered 4-mode read/write-set (`0` findings, `19/20` mutations rejected), `< 5s` CPU warm/disk-cached offline BigQuery-SQL runner (`CI_ONLY`), low-water watermark (`STALLED`/`NEVER_STAGED`), `99` hand-off string checks (`179` total), fail-closed `is_verified`, SCD-2 thresholds & allow-lists, 3-pool parity + CPVO + `>7`-day exports (`ADR-082`), `FOCUS 1.2` billing reconciliation, native `inference_request` + `DEFERRED`/`OFFPEAK` + `429` split + Gemini 4 pricing (`ADR-079`), `M19.5` TTFT/waste/burn/hygiene/WORM hardening (`ADR-083`), Terraform (`26` plan tests), and `capacity` `v1.3` splits.
- **Disclosed limits:** `16` of `19` Silver manifest fixtures remain `SYNTHETIC_UNTIL_RECORDED` (incl. PT/429 `_AllLogs`); **`0` blind dual-human SME sheets collected yet** (production fails closed until imported); live VPC-SC, live CMEK, non-GCP spokes, and `enterprise` soak open ([open questions](specs/open-questions.md)).

## Which Tests to Run

- **Python / docs:** `uv run --offline --no-sync pytest -m unit -q`
- **SQL / runner:** `uv run --offline --no-sync pytest -m "not slow" -q`
- **Full gate:** `bash scripts/gate.sh` (lint, types, AST, all `960` tests in parallel, `terraform test`, 14 smokes)

## Documentation

- **Start here:** [Overview](design/bq-eval.md) · [Roadmap](docs/roadmap.md) · [Operations](design/operations.md) · [Critical rules](CRITICAL.md) · [Decisions (`ADR-001`–`ADR-083`)](DECISIONS.md)
- **Specs:** [Layers](specs/layers.md) · [Silver](specs/silver.md) · [Gold](specs/gold.md) · [Features](specs/features.md) · [Shapes](specs/shapes.md) · [Attributes](specs/attributes.md) · [Use cases](specs/use-cases.md) · [Clouds](specs/clouds.md) · [Capacity](specs/capacity.md) · [Open questions](specs/open-questions.md)
- **Design:** [Layers](design/layers.md) · [Silver](design/silver.md) · [Gold](design/gold.md) · [Capacity](design/capacity.md) · [Clouds](design/clouds.md) · [Presets](presets/README.md) · [Examples](examples/README.md)

## Quick Start

Base install (`uv sync --frozen`) runs all product CLI commands; add `--extra runner`, `--extra demo`, or `--extra dev` for offline SQL, demo workbench, or tests.

```bash
# Install dev environment (base + runner + demo + tests)
uv sync --frozen --extra dev
# Run full lint, type, AST, test, Terraform, and smoke gate
bash scripts/gate.sh
# Verify V8 JS vs Python RFC 8785 JCS parity
node scripts/verify_jcs_js_parity.mjs
# Validate regional Silver + Gold SQL offline
uv run bq-eval bootstrap --mode regional-eval --project-id demo-proj
# Validate standalone Gold Hub SQL offline
uv run bq-eval bootstrap --mode gold-hub --project-id demo-proj
# Preview rendered Hub transfer SQL
uv run bq-eval transfer-handoff --source-region us-central1 --from-time 2026-11-25T09:00:00Z --to-time 2026-11-25T11:00:00Z --source-project demo-region --hub-project demo-hub
# Build offline scorecard HTML from m2-live corpus
uv run bq-eval demo --html-out /tmp/bq_eval_scorecard.html
# Launch local scorecard UI
uv run bq-eval serve --port 8080
```
