---
type: root
down:
  - "layers.md"
  - "operations.md"
  - "adr-archive.md"
  - "adr-archive-2.md"
  - "adr-archive-3.md"
tags: [bq-eval]
---

# BQ Eval

> Agents fail quietly: the request succeeds and the answer is wrong, slow or expensive. BQ Eval reads the traces agents already emit, where they already land, and exposes a small set of views that evaluation, monitoring and cost can be built on.

**Why it exists.** Teams that run agents already collect traces. What they lack is a shared, checked view of those traces that does not require a new pipeline, a new store, or code in every agent.

**How it works.** Three layers across per-region perimeters and consolidated regional Gold Hubs. Bronze is the telemetry (Traces and Events), left in place where agents and inline gateways run. Silver is the core: SQL in BigQuery that normalizes every accepted telemetry shape into neutral Open Metrics and local Restricted Data with zero prices or pass flags. Inside each regional perimeter (`--mode regional-eval`), deterministic SQL gates, sampled local judges, and blind human SME reviews inspect Restricted Data locally so raw prompts and PII never cross borders; consolidated regional BigQuery Gold Hubs (`--mode gold-hub`, or co-located `--mode gold`) join text-free scores, Open Metrics, and Cloud Rates for calibrated fleet SLAs, 3-pool `FOCUS 1.2` chargeback, and Cost per Verified Outcome. See [layers](layers.md).

**What is in these notes.** The requirements are in [specs/](../specs/layers.md). These notes describe how the design meets them, including day-1 deployment and triage in [operations](operations.md). Version-pinned out-of-the-box Bronze configs live in [presets/](../presets/README.md), complete end-to-end use cases live in [examples/](../examples/README.md), and empirical live-verification boundaries live in [open-questions.md](../specs/open-questions.md).
