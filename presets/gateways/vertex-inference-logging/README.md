# Native Gemini Platform Inference Request Logging Preset (`aiplatform.googleapis.com/inference_request`)

> Header propagation and Cloud Logging routing preset for native Gemini platform **Inference Request Metadata Logging** (public GA `2026-10-30`, `ADR-079`). Feeds `silver_open.requests` directly from `_AllLogs` without requiring a custom central LLM gateway.

## Header Propagation Contract

Propagate these HTTP request headers on Gemini (`generateContent`, `streamGenerateContent`) and partner Anthropic Claude (`rawPredict`, `streamRawPredict`) calls so `sql/silver/capacity/requests.sql` correlates every server-attested log row with `app_registry`, OTel spans, and FinOps lanes:

| Header | Mapped Silver Field | Purpose |
|---|---|---|
| `x-goog-agent-platform-observability-label-application` | `trace_owner_app_id` (via `app_registry`) | Caller application ID for chargeback and governance |
| `x-goog-agent-platform-observability-label-client-request-id` | `client_request_id` | Mandatory `1:N` join key back to `model_calls` |
| `x-goog-agent-platform-observability-label-trace-id` | `trace_id` | Caller 32-hex trace ID (required; W3C `traceparent` did not populate `LogEntry.trace` in live captures) |
| `x-goog-agent-platform-observability-label-span-id` | `span_id` | Caller 16-hex span ID (required; W3C `traceparent` did not populate `LogEntry.span_id` in live captures) |
| `x-goog-agent-platform-observability-label-traffic-type` | `traffic_type` | FinOps lane (`production_inference`, `agent_gym_eval`, `autorater_judge`, `optimize`, `conflict_escalation`) |
| `x-vertex-ai-llm-request-type` | `labels.request_type_header`, `requested_serving_tier` | `dedicated` (hard PT-only), `shared` (bypass PT), or unset (PT-first with spillover) |
| `x-vertex-ai-llm-shared-request-type` | `labels.shared_request_type_header`, `requested_serving_tier` | Shared spillover or direct tier (`priority`, `standard`, `deferred`, `offpeak`, legacy `flex`) |

## Operational Caveats & Documented Exclusions

1. **Supported endpoints only:** Native `aiplatform.googleapis.com/inference_request` covers Gemini `generateContent` / `streamGenerateContent` and Anthropic Claude `rawPredict` / `streamRawPredict`. It **excludes** Gemini `countTokens`, OpenAI-compatible `chatCompletions`, `embedContent`, `predict`, fine-tuned endpoints, Batch Prediction jobs, custom serving containers, and client-cancelled calls; route those through a gateway emitting structured `inference_request` logs or OTel spans.
2. **Error rows omit `trafficType`, `usageMetadata`, and (in live captures) `error.reason`:** On failed calls (e.g., gRPC `error.code = 8` `RESOURCE_EXHAUSTED` -> HTTP `429`), native logs omit `trafficType` and `usageMetadata`. In the `2026-12-23` live capture (`tests/fixtures/silver/recorded_alllogs_native_inference_requests.jsonl`), Gemini and Claude `dedicated` `429`s and a Claude TPM-quota `429` all logged `severity = "ERROR"`, `error.code = 8`, and the generic message `"Resource has been exhausted (e.g. check quota)."` with no `error.reason` or `error.details`. `requests.sql` keeps tokens and `serving_tier` `NULL`, classifies `throttle_cause` (`rate_limit_exceeded` vs. `capacity_contention`) only when `error.reason` / `error.details[0].reason` is present (otherwise `NULL`), and keeps `tier_source` honest (`inferred_ambiguous` / `inferred`).
3. **Observed live wire shape (`2026-12-23`):**
   - `method` is `SCREAMING_SNAKE_CASE` (`GENERATE_CONTENT`, `STREAM_GENERATE_CONTENT`, `RAW_PREDICT`, `STREAM_RAW_PREDICT`), and `requestStartTime` carries 8 to 9 fractional digits; `requests.sql` truncates beyond 6 digits before `SAFE_CAST(... AS TIMESTAMP)` because BigQuery rejects sub-microsecond strings.
   - `resource.labels` carries `resource_container` and `publisher` (no `project_id`); `requests.sql` falls back to `resource_container` for `billing_project_id` and reads `LOWER(publisher)` for `provider`.
   - Thinking-only Gemini responses (HTTP `MAX_TOKENS`; `finishReason` is not logged) omit `candidatesTokenCount` (`output_tokens = NULL`, `reasoning_tokens` populated).
   - Served `ON_DEMAND_FLEX` was recorded live; `deferred`, `offpeak`, and `priority` headers all returned `ON_DEMAND` in this capture, so served `ON_DEMAND_{DEFERRED,OFFPEAK,PRIORITY}` remain unrecorded.
   - W3C `traceparent` alone left `LogEntry.trace` and `span_id` empty on both Gemini and Claude; propagate `...-trace-id` and `...-span-id` explicitly.
   - In the `2026-12-23` capture, per-model `setPublisherModelConfig` emitted logs on single-region `us-east5` Claude endpoints, whereas per-model `global` emitted zero logs and project-wide `setPublisherModelConfig` logged `global` traffic; verify emission in Cloud Logging after enabling.
4. **Claude quirks handled in SQL:**
   - Unlike Gemini `:countTokens` (not logged), Anthropic `count-tokens:rawPredict` logs as `method = "RAW_PREDICT"` with `model_user_id = "count-tokens"` and empty `rawPredictDetails: {}`; `requests.sql` filters out `model_user_id = 'count-tokens'` and `method` in `('counttokens', 'count_tokens')`.
   - `rawPredictDetails.usageMetadata.input_tokens` is **exclusive** of cache read/write tokens; `requests.sql` converts it to inclusive prompt tokens (verified live on 5m cache write, 5m cache read, and 1h cache write).
   - On live `us-east5` Claude HTTP `200` calls, `httpHeaders["x-vertex-ai-llm-request-type"].values` logged `["standard"]` both when unset and when `shared` was sent (replacing `shared`), so `requests.sql` leaves `requested_serving_tier` `NULL` instead of fabricating a caller-requested tier, and `gold_inference_request_reconciliation` excludes `request_type_header = 'standard'` from both `pt_eligible_involuntary_spillover_count` and `intentional_shared_bypass_count` without letting it mask `shared`/`dedicated` or span headers; `dedicated` stayed `["dedicated"]` on `429`, and `requests.sql` still scans the full array (`"dedicated"` / `"shared"` ahead of `"standard"`) when multiple values are present.
5. **Authoritative PT burndown & 3P tier certainty:** When positive `provisionedThroughput.{ptChargedInputTokenCount,ptChargedOutputTokenCount}` (`sum > 0`) is present, `gold_call_costs` prefers server-attested `weighted_burndown_units` over SKU recomputation (zero-charged spillover rows fall back to recomputed PayGo burndown; PT `ptCharged*` rows remain synthetic until captured on a PT reservation). When native `trafficType` is present on 3P Claude calls, `tier_source` upgrades from `inferred_ambiguous` to `server`.
6. **Landing isolation (`ADR-034`):** Route `aiplatform.googleapis.com/inference_request` via a Cloud Logging sink into `${PLATFORM_LOGS_DATASET_ID}.${PLATFORM_LOGS_TABLE_ID}` where application service accounts hold zero write IAM.

See [`headers-config.yaml`](headers-config.yaml) for copy-paste SDK/gateway header templates.
