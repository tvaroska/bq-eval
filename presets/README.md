# Presets (`presets/`)

> Version-pinned, out-of-the-box Bronze configurations that feed `bq-eval` Silver with zero Silver SQL changes.

`bq-eval` separates **paved-road building blocks** (`presets/`) from **complete end-to-end use cases** ([`examples/`](../examples/README.md)) and **open Bronze contracts** ([`specs/shapes.md`](../specs/shapes.md), [`specs/layers.md`](../specs/layers.md)):

| Directory | Pillar | What lives here |
|---|---|---|
| [`agents/`](agents/README.md) | Bronze — Traces | Version-pinned agent framework and OTel capture configurations (e.g., Google ADK, LangGraph, Pydantic AI, OpenAI Agents SDK) targeting Shape 1, Shape 2 (`otel_inline`), or Shape 3 (`otel_ref`). |
| [`gateways/`](gateways/README.md) | Bronze — Traces & Platform Controls | Turnkey LLM/tool gateway and OTel Collector configs (e.g., LiteLLM + OTel Collector) mapping caller/team metadata to `bq_eval.caller_app_id`, propagating `x-client-request-id`, and routing to the platform trace project (`source_class = 'platform'`). |
| [`events/`](events/README.md) | Bronze — Events | Shared per-system-type adapters normalizing external webhooks, CI/CD logs, or System-of-Record records into the fixed 20-column `workflow_events_{sor,platform,app}` tables ([`workflow_events.json`](../sql/silver/schema/workflow_events.json)). |

## Rules (`ADR-052`)

1. **Recorded-trace gate:** A preset counts as **verified** only when backed by a live recorded fixture under `tests/fixtures/silver/` ([`specs/open-questions.md`](../specs/open-questions.md)).
2. **Shared by system type, not per app:** One gateway or CI adapter serves every application behind that system; self-contained apps need zero event adapters.
3. **Open escape hatch:** Any custom framework, proxy, or legacy system outside `presets/` targets the two stable Bronze Ports directly (one of the three OTel trace shapes, or the 20-column `workflow_events` contract) without touching Silver SQL.
