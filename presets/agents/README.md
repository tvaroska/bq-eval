# Agent Presets (`presets/agents/`)

> Version-pinned agent SDK and OpenTelemetry configurations producing an accepted Silver telemetry shape out of the box ([`specs/shapes.md`](../../specs/shapes.md#supported-setups)).

## Contract

- Each preset pins an exact framework version, optional instrumentation add-on version, and OTel environment variables targeting **Shape 2 (`otel_inline`)**, **Shape 3 (`otel_ref` + `bq_eval/upload/`)**, or legacy **Shape 1 (`ADK` Format 1)**.
- Application-supplied attributes (`user.id`, `outcome.*`, `bq_eval.*`, and streaming `gen_ai.response.time_to_first_chunk`) are documented explicitly because framework defaults omit them.
- A preset is promoted from **planned** to **verified** only after a live recorded trace lands under `tests/fixtures/silver/`.

## Target Preset Matrix

| Preset target | Pinned baseline | Target shape | Fixture proof |
|---|---|---|---|
| `adk-2.14` ([`otel.env`](adk-2.14/otel.env), [`shape3_upload.json`](adk-2.14/shape3_upload.json)) | Google ADK `>= 2.14.0` | Shape 1 (opt-in), Shape 2 (`SPAN_ONLY`), Shape 3 (`bq_eval/upload/`) | Recorded (`tests/fixtures/silver/recorded_allspans.jsonl` & `recorded_shape3/`) |
| `langgraph` | `langchain >= 0.3.22` + `opentelemetry-instrumentation-genai-langchain 1.3b0` | Shape 2 / Shape 3 | Pending live recording |
| `openai-agents` | `openai-agents >= 0.3.3` + `opentelemetry-instrumentation-openai-agents-v2 0.1.0` | Shape 2 | Pending live recording |
| `pydantic-ai` | `pydantic-ai >= 2.73` (`Agent.instrument_all()`) | Shape 2 | Pending live recording |
| `strands` | `strands >= 1.66` (`gen_ai_latest_experimental,gen_ai_span_attributes_only`) | Shape 2 | Pending live recording |
| `ms-agent-framework` | Microsoft Agent Framework `>= 1.26` (`ENABLE_SENSITIVE_DATA=true`) | Shape 2 | Pending live recording |
