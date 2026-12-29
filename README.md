# BQ Eval

Evaluate, govern, and meter AI agent unit costs across clouds without moving raw prompts. Prompts, outputs, and PII stay inside each regional perimeter while text-free metrics and scores roll up in BigQuery. *(Apache-2.0 open-source reference blueprint; technical preview `v0.7.0-rc6`, not production-ready and not an official Google Cloud product.)*

![BQ Eval Architecture Overview](docs/assets/architecture_overview.svg)

## Quick Start: Reproduce One Result

Run the offline demo with no cloud credentials:

```bash
uv sync --frozen --extra demo
uv run bq-eval demo --corpus golden-4app
```

Expected scorecard summary (synthetic ratings; `0` human sheets; savings modeled, illustrative):

| Application | Traces | Rules-Only Pass | Status | Raw Judge | Calibrated Pass [95% CI] | CPVO |
| :--- | ---: | ---: | :--- | ---: | :--- | ---: |
| `claims-triage-langgraph` | 20 | 75.0% | `UNJUDGED` | NULL | NULL (Fail-Closed) | NULL |
| `docubridge-underwriting` | 20 | 75.0% | `UNCALIBRATED` | 100.0% | NULL (Fail-Closed) | NULL |
| `quoting-concierge-adk` | 20 | 100.0% | `CALIBRATED` | 75.0% | 62.94% [12.46%, 87.12%] | $0.0060 |
| `unregistered_app` | 20 | 75.0% | `UNJUDGED` | NULL | NULL (Fail-Closed) | NULL |

- **Why `100.0%` is withheld (`docubridge-underwriting`):** Five of 15 rule-passing traces sit in the slow tail (`6,400 ms > 5,000 ms` SLA) with no stratum-specific SME confusion matrix (only the healthy stratum is seeded), so stratified calibration fails closed to `NULL`.
- **Why `75.0%` becomes `62.94%` (`quoting-concierge-adk`):** All 20 traces are healthy; Rogan-Gladen adjusts raw `75.0%` for the synthetic judge's sensitivity (`87/89`) and specificity (`7/11`). The wide 95% interval (`12.46–87.12%`) reflects small sample size (`n = 20`, `11` negative references).
- **Default demo (`uv run bq-eval demo`, corpus `m2-live`):** Intentionally outputs four blank (`NULL`) calibrated scores: three `UNJUDGED` apps and one `STALE_CALIBRATION` (`kyc-address-verification`, proxy ratings lacking dual-human provenance/expiry), plus illustrative 3-tier savings.

## What Runs Where

1. **Bronze (in place):** Agents, gateways, and approvals stay where they run; gateways handle live blocking and `429` shedding. Traces and three isolated `workflow_events` tables stay in native stores (`presets/` + Bronze **Ports, Adapters and Contracts**).
2. **Silver (per region):** `17` BigQuery SQL files (`22` JSON schemas) normalize traces into neutral facts with inline V8 JS RFC 8785 hashing across four datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`), zero prices or pass flags.
3. **Regional Gold & Local Judges (per region):** `--mode regional-eval` runs deterministic SQL rules before local judges and blind SME review (`bq-eval sme-kit`) inspect restricted text locally.
4. **Consolidated Gold Hub (BigQuery):** `--mode gold-hub` (`US`/`EU`, zero stand-ins, or co-located `--mode gold`) ingests `18` text-free hand-off tables plus `gold_handoff_batches` alongside Cloud Billing `FOCUS 1.2` rows across `32` region-keyed views, `2` static views, and `8` outward contracts (`capacity` `v1.3`).
5. **Where "Verified" Is Decided:** `sql/gold/shared/calibration_status.sql` marks each region, app, and rubric `CALIBRATED`. `sql/gold/shared/outcome_rollup.sql` fails closed to `NULL` whenever a judge is uncalibrated, distinct from deterministic rules-only counts.

## Why Not Copy Traces Into an Eval Silo?

Copying raw prompts and PII into an external SaaS duplicates sensitive data across perimeters and detaches quality from billing. BQ Eval keeps text in-region, separates gateway blocking from `>= 5m` warehouse audits, and prices every attempt against verified outcomes.

## Built Today vs. Current Limits (`v0.7.0-rc6` Technical Preview)

- **Live BigQuery & Terraform proof (`benchmarks/results/region_hub_live_receipt.json`, `4f58874`, `sql_changed_since_live_capture: true`):** Prior US (`proof09`, `198` regional / `62` Hub stmts, `0` stand-ins, `34/34` Hub views) and EU (`europe-west1`) runs passed with `0` Hub leaks and `54/54` Terraform apply/destroy (regional live sub-views stay `PlanError`). Historical `3a1f689` receipt (`11` spec vectors + `15` edge guards) is preserved; SQL edits since `4f58874` await a fresh M19 proof.
- **Verified offline:** `< 5s` CPU warm/disk-cached offline BigQuery-SQL runner (`CI_ONLY`), `99` hand-off string checks (`179` total), rendered 4-mode read/write-set checks, 3-pool hourly billing parity, `FOCUS 1.2` billing reconciliation, native `inference_request` adapter, Terraform plan tests (`26`), and unpacked wheel checksum verification.
- **Disclosed limits:** `16` of `19` Silver manifest fixtures remain `SYNTHETIC_UNTIL_RECORDED`; **`0` blind dual-human SME sheets collected yet** (production fails closed); live VPC-SC, live CMEK, non-GCP spokes, and `enterprise` soak stay open ([open questions](specs/open-questions.md)).

## Documentation

- **Start here:** [Overview](design/bq-eval.md) · [Roadmap](docs/roadmap.md) · [Operations](design/operations.md) · [Critical rules](CRITICAL.md) · [Decisions (`ADR-001`–`ADR-083`)](DECISIONS.md)
- **Specs:** [Layers](specs/layers.md) · [Silver](specs/silver.md) · [Gold](specs/gold.md) · [Features](specs/features.md) · [Shapes](specs/shapes.md) · [Attributes](specs/attributes.md) · [Use cases](specs/use-cases.md) · [Clouds](specs/clouds.md) · [Capacity](specs/capacity.md) · [Open questions](specs/open-questions.md)
- **Design:** [Layers](design/layers.md) · [Silver](design/silver.md) · [Gold](design/gold.md) · [Capacity](design/capacity.md) · [Clouds](design/clouds.md) · [Presets](presets/README.md) · [Examples](examples/README.md)

```bash
# Install dev environment and run full gate (lint, types, AST, pytest, Terraform, 14 smokes)
uv sync --frozen --extra dev && bash scripts/gate.sh
# Validate SQL offline and export HTML scorecard
uv run bq-eval bootstrap --mode regional-eval --project-id demo-proj
uv run bq-eval bootstrap --mode gold-hub --project-id demo-proj
uv run bq-eval demo --corpus golden-4app --html-out /tmp/bq_eval_scorecard.html
uv run bq-eval serve --port 8080
```
