# Gateway Presets (`presets/gateways/`)

> Turnkey LLM/tool gateway and OTel Collector configurations for caller attribution, `1:N` request logging, and platform-class provenance ([`specs/shapes.md`](../../specs/shapes.md), [`specs/capacity.md`](../../specs/capacity.md)).

## Trust Boundary Rule (`ADR-034`, `ADR-052`)

Cloud Trace (`_AllSpans`) has no server-verified writer column. A gateway sharing an application's `_AllSpans` table cannot self-declare `source_class = 'platform'`; Silver assigns `source_class` strictly from the landing place (`sql/silver/spans.sql`):

- **Platform-attested mode:** Export gateway OTLP traces to the dedicated `${PLATFORM_TRACES_DATASET_ID}` project/table (and platform events to `workflow_events_platform`) where applications have zero write IAM.
- **Single-project dev mode:** Gateway spans landing in the shared `_AllSpans` table still carry `service.name`, `x-client-request-id`, and `bq_eval.caller_app_id`, but stay `source_class = 'application'` (unattested for `RL-1`–`RL-3` Gold gates).

## Target Preset Matrix

| Preset target | Pinned baseline | What the preset configures | Fixture proof |
|---|---|---|---|
| `litellm-otel` ([`collector-config.yaml`](litellm-otel-collector/collector-config.yaml)) | LiteLLM `>= 1.110` (`LITELLM_OTEL_V2`, `OTEL_SEMCONV_STABILITY_OPT_IN=gen_ai_latest_experimental`) + OTel Collector | Maps virtual-key/team metadata to `bq_eval.caller_app_id`, preserves `x-client-request-id`, captures `SPAN_ONLY` or Shape-3 refs, and routes OTLP to the platform trace project | Target template (`Pending live recording`) |
| `vertex-inference-logging` ([`headers-config.yaml`](vertex-inference-logging/headers-config.yaml)) | Native Gemini platform `aiplatform.googleapis.com/inference_request` (GA `2026-10-30`) | Propagates `x-goog-agent-platform-observability-label-*` and `x-vertex-ai-llm-*request-type` headers into `silver_open.requests` with server `ptCharged*` burndown, 3P Claude `tier_source = 'server'`, and `429` cause split (`ADR-079`) | Recorded live (`24` rows, `2026-12-23`: `16` `_AllLogs` + `8` `entries.list`; PT `ptCharged*`, served `DEFERRED`/`OFFPEAK`/`PRIORITY` & reason-bearing `429`s unrecorded/synthetic) |
| `custom-gateway-collector` | Any proxy emitting structured `inference_request` logs + OTel Collector | Normalizes `1:N` gateway attempts (`requests`), `burst_metrics_1m`, `state_mode`, and `guardrail.intervention` into platform landing tables | Pending live recording |
