# Examples (`examples/`)

> Complete end-to-end use-case walkthroughs combining [`presets/`](../presets/README.md), BigQuery Silver, and Gold add-ons ([`specs/use-cases.md`](../specs/use-cases.md)).

Standalone framework configs, gateway/Collector configs, and Bronze event adapters live under [`presets/`](../presets/README.md). This folder holds **full workload compositions** that trace each use case from telemetry capture through Silver normalization and Gold evaluation, monitoring, or cost attribution.

## Runnable Today

| Example | Scope | How to run |
|---|---|---|
| [`run_showcase_demo.py`](run_showcase_demo.py) | End-to-end offline Silver + Gold evaluation, calibration, and CPVO FinOps showcase over the bundled `m2-live` corpus | `uv run python examples/run_showcase_demo.py` |
| [`run_shape3_upload_hook.py`](run_shape3_upload_hook.py) | Standalone Shape-3 asynchronous Hive-partitioned (`dt`/`hr`) reference upload hook with RFC 8785 JCS hashing (`bq_eval/upload/`) | `uv run python examples/run_shape3_upload_hook.py` |

## Use-Case Walkthroughs (`UC1`–`UC8`, Documentation Only)

Each folder below documents the Bronze wiring, Silver tables read, Gold views/rubrics/gates, and current implementation gaps for one target use case (`0` runnable agent code ships inside these folders yet):

| UC | Folder | Spec | Core Focus |
|---|---|---|---|
| **UC1** | [`uc1-corporate-assistant/`](uc1-corporate-assistant/README.md) | [corporate-assistant.md](../specs/use-cases/corporate-assistant.md) | ADK/MCP workspace tools, `RL-3` OBO, `100 MB` gateway uploads, session lineage, live A/B `shadow_of_trace_id` |
| **UC2** | [`uc2-customer-support/`](uc2-customer-support/README.md) | [customer-support.md](../specs/use-cases/customer-support.md) | Multi-agent email/chat support, `DKIM`/`DMARC`, pre-ticket filter, code sandbox, warm handoff, `1m`/`24h` SLAs |
| **UC3** | [`uc3-document-extraction/`](uc3-document-extraction/README.md) | [document-extraction.md](../specs/use-cases/document-extraction.md) | Batch PDF extraction (`up to 250p`), 2-tier model cascade, `> 200K` cliffs, `FLEX` arbitrage, confidence calibration |
| **UC4** | [`uc4-regulated-action-and-fiduciary/`](uc4-regulated-action-and-fiduciary/README.md) | [regulated-action-and-fiduciary.md](../specs/use-cases/regulated-action-and-fiduciary.md) | `RL-1` Track A stateful fiduciary + Track B HITL/SoD/quorums, reverse commits, 2-hop Auth Views, `SR 11-7` & GCS WORM |
| **UC5** | [`uc5-front-office-advisory-optimizer/`](uc5-front-office-advisory-optimizer/README.md) | [front-office-advisory-optimizer.md](../specs/use-cases/front-office-advisory-optimizer.md) | Hybrid multi-nudge advisory (`nudge_id`), `< 5s` `CI_ONLY` optimizer sweeps, `skill_registry` compliance pins, `T+1` conversions |
| **UC6** | [`uc6-sre-rca/`](uc6-sre-rca/README.md) | [sre-rca.md](../specs/use-cases/sre-rca.md) | Multi-PiB warehouse RCA, `INFORMATION_SCHEMA.JOBS` `CPVO`, M:N `outcome_links`, slot breakers, `T+7d..30d` post-mortems |
| **UC7** | [`uc7-enterprise-devai/`](uc7-enterprise-devai/README.md) | [enterprise-devai.md](../specs/use-cases/enterprise-devai.md) | Ephemeral coding containers (`Claude Agent SDK`), `< 5s` PR gates, `modifies_workspace` split, `ci.verified`, container `CPVO` |
| **UC8** | [`uc8-multi-cloud-fleet-and-gateway/`](uc8-multi-cloud-fleet-and-gateway/README.md) | [multi-cloud-fleet-and-gateway.md](../specs/use-cases/multi-cloud-fleet-and-gateway.md) | Multi-cloud Hub federation (`Mode 1–3`), `1:N` gateway `requests`, dark agents, `allowed_models`, 3-pool `FOCUS 1.2`, `embeddings` |
