# Native Gemini Platform Inference Request Logging Preset (`aiplatform.googleapis.com/inference_request`)

> Header propagation and Cloud Logging routing preset for native Gemini platform **Inference Request Metadata Logging** (public GA `2026-10-30`, `ADR-079`). Feeds `silver_open.requests` directly from `_AllLogs` without requiring a custom central LLM gateway.

## Header Propagation Contract

Propagate these HTTP request headers on Gemini (`generateContent`, `streamGenerateContent`) and partner Anthropic Claude (`rawPredict`, `streamRawPredict`) calls so `sql/silver/capacity/requests.sql` correlates every server-attested log row with `app_registry`, OTel spans, and FinOps lanes:

| Header | Mapped Silver Field | Purpose |
|---|---|---|
| `x-goog-agent-platform-observability-label-application` | `trace_owner_app_id` (via `app_registry`) | Caller application ID for chargeback and governance |
| `x-goog-agent-platform-observability-label-client-request-id` | `client_request_id` | Mandatory `1:N` join key back to `model_calls` |
| `x-goog-agent-platform-observability-label-span-id` | `span_id` | Caller span ID when W3C `traceparent` is absent |
| `x-goog-agent-platform-observability-label-traffic-type` | `traffic_type` | FinOps lane (`production_inference`, `agent_gym_eval`, `autorater_judge`, `optimize`, `conflict_escalation`) |
| `x-vertex-ai-llm-request-type` | `labels.request_type_header`, `requested_serving_tier` | `dedicated` (hard PT-only), `shared` (bypass PT), or unset (PT-first with spillover) |
| `x-vertex-ai-llm-shared-request-type` | `labels.shared_request_type_header`, `requested_serving_tier` | Shared spillover or direct tier (`priority`, `standard`, `deferred`, `offpeak`, legacy `flex`) |

## Operational Caveats & Documented Exclusions

1. **Supported endpoints only:** Native `aiplatform.googleapis.com/inference_request` covers Gemini `generateContent` / `streamGenerateContent` and Anthropic Claude `rawPredict` / `streamRawPredict`. It **excludes** OpenAI-compatible `chatCompletions`, `embedContent`, `predict`, fine-tuned endpoints, Batch Prediction jobs, custom serving containers, and client-cancelled calls — route those through a gateway emitting structured `inference_request` logs or OTel spans.
2. **Error rows omit `trafficType` and `usageMetadata`:** On failed calls (e.g., gRPC `error.code = 8` `RESOURCE_EXHAUSTED` -> HTTP `429`), native logs omit `trafficType` and `usageMetadata`. `requests.sql` keeps tokens and `serving_tier` `NULL`, classifies `throttle_cause` from `error.reason` (`rate_limit_exceeded` vs. `capacity_contention`), and keeps `tier_source` honest (`inferred_ambiguous` / `inferred`).
3. **Claude quirks handled in SQL:**
   - `model_user_id = 'count-tokens'` and `method = 'CountTokens'` log as usage-less entries and are filtered out in `requests.sql`.
   - `rawPredictDetails.usageMetadata.input_tokens` is **exclusive** of cache read/write tokens; `requests.sql` converts it to inclusive prompt tokens.
   - Partner Claude endpoints append `"standard"` into `httpHeaders["x-vertex-ai-llm-request-type"].values[]`; `requests.sql` scans the full array (`"dedicated"` / `"shared"` ahead of `"standard"`).
4. **Authoritative PT burndown & 3P tier certainty:** When positive `provisionedThroughput.{ptChargedInputTokenCount,ptChargedOutputTokenCount}` (`sum > 0`) is present, `gold_call_costs` prefers server-attested `weighted_burndown_units` over SKU recomputation (zero-charged spillover rows fall back to recomputed PayGo burndown). When native `trafficType` is present on 3P Claude calls, `tier_source` upgrades from `inferred_ambiguous` to `server`.
5. **Landing isolation (`ADR-034`):** Route `aiplatform.googleapis.com/inference_request` via a Cloud Logging sink into `${PLATFORM_LOGS_DATASET_ID}.${PLATFORM_LOGS_TABLE_ID}` where application service accounts hold zero write IAM.

See [`headers-config.yaml`](headers-config.yaml) for copy-paste SDK/gateway header templates.
