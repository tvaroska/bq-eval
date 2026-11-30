# Example: Use Case 1 — Corporate Assistant

> End-to-end documentation blueprint composing [Use Case 1](../../specs/use-cases/corporate-assistant.md) across Bronze capture (`presets/`), Silver normalization, and Gold evaluation/monitoring add-ons. **Status:** documentation walkthrough only (no runnable sample agent files ship inside this folder).

## 1. Topology & Flow

- **Risk tier & custody:** Tiered `RL-3` (self-service HR/employee-record tools, fail closed without attested identity) and `RL-4` (general workspace/research tools); ZDR turns remain text-free and unscored.
- **Traffic profile:** Interactive daytime baseline with sharp month-boundary spikes (`attempts = 1` caller retry discipline) plus async deep-research tasks and live interactive `shadow_of_trace_id` A/B model migrations.

```mermaid
flowchart LR
  App["Corporate Assistant (ADK + MCP Tools)"] -->|"OTLP Shape 2/3"| Gw["Central Gateway & Inline-Artifact Port"]
  Gw -->|"Preventive < 1m user.id + DLP"| Bronze["Bronze (_AllSpans + Shape 3 Ref Bucket)"]
  Bronze --> Silver["Silver (spans, model_calls, tool_calls, events, trace_payloads, traces)"]
  Silver --> Gold["Gold (gold_eval_gates, v_interaction_session_lineage, step2_stateless_eval, step3_daily_quota_guard)"]
```

## 2. Bronze Configuration (`presets/` & Open Ports)

| Surface | Target Reference | Required Configuration & Attributes |
|---|---|---|
| Agent instrumentation | [`adk-2.14`](../../presets/agents/README.md) or Open Trace Shapes ([shapes.md](../../specs/shapes.md)) | Emit `invoke_agent`, model calls, MCP `execute_tool` spans, `gen_ai.conversation.id`, `gen_ai.response.time_to_first_chunk`, `bq_eval.thought_signature_present`, `bq_eval.tool_definitions_sha256`, `bq_eval.available_tool_count`, `bq_eval.selected_tool_names`, and optional live A/B keys (`bq_eval.shadow_of_trace_id`, `bq_eval.experiment_id`, `bq_eval.variant_id`). |
| Gateway & inline uploads | [`litellm-otel`](../../presets/gateways/README.md) & Gateway Inline-Artifact Port ([attributes.md](../../specs/attributes.md)) | Stamp `x-client-request-id`, `bq_eval.caller_app_id`, `bq_eval.upstream_endpoint_location`, gateway-attested `user.id` (`bq_eval.identity_attested = true`, structured OBO claims + `bq_eval.authz_mode = 'token_enforced'`), `bq_eval.document.bytes` (`up to 100 MB`), `bq_eval.document.page_count`, `bq_eval.attachment_sha256`, and `guardrail.intervention` events into the platform landing place. |
| Large payloads | [`bq_eval/upload/engine/hook.py`](../../bq_eval/upload/engine/hook.py) | Route oversized prompts/outputs (`> 65,532 B`) via Shape 3 BigLake Hive partitions (`dt=YYYY-MM-DD/hr=HH/`) rather than truncating attributes (`100 MB` attachments stream through the gateway, never through SDK hooks). |
| Non-span events | Self-contained (`0` external SoR adapters required) | Capture thumbs feedback (`feedback.thumbs_up`, `feedback.thumbs_down`, `bq_eval.feedback_reason`) via OTel `gen_ai.evaluation.result` logs or `workflow_events_app`. |

## 3. Silver Tables Read

- [`sql/silver/traces.sql`](../../sql/silver/traces.sql) (`traces`, `traces_open`), [`model_calls.sql`](../../sql/silver/model_calls.sql), & [`trace_payloads.sql`](../../sql/silver/trace_payloads.sql): `identity_attested`, structured OBO fields, `thought_signature_present` (`spans.sql`, `model_calls.sql`, `capacity/requests.sql`), `tool_definitions_sha256`, `document_bytes`, `shadow_of_trace_id`, and `guardrail_intervention_count`.
- [`sql/silver/spans.sql`](../../sql/silver/spans.sql) & [`sql/silver/events.sql`](../../sql/silver/events.sql): separates platform-attested `guardrail.intervention` verdicts from runtime `app_failed` flags and deduplicates thumbs feedback.
- Shared SCD-2 references ([`specs/layers.md`](../../specs/layers.md)): `app_registry`, `tools` (`reads/modifies` flags, zero SoR `writes_state`), and optional deployment directory join for org/cost-center spend rollups.

## 4. Gold Add-On Pipeline & Key Checks

- **Deterministic gates ([`gold_eval_gates.sql`](../../sql/core/gold_eval_gates.sql)):** 5-minute audit over Silver failing closed on unattested `RL-3` traces (`IDENTITY_GATE`), root/tool errors (`ROOT_ERR`, `TOOL_ERR`, `TOOL_CAP`, `TOOL_LOOP`), and missing content.
- **Session, churn & guardrail FP/FN ([`capacity_views.sql`](../../sql/finops/capacity_views.sql), [`step2_stateless_eval.sql`](../../sql/core/step2_stateless_eval.sql)):** `v_interaction_session_lineage` tracks `thought_signature_present` and `tool_definitions_churn_detected`; `v_step2_guardrail_fp_fn_candidates` audits `guardrail.intervention` (`control_action = 'block'`) FP/FN rates; [`step2_rubrics.csv`](../../sql/core/step2_rubrics.csv) provides `groundedness_4pt_v1`, `completeness_4pt_v1`, and `tool_trajectory_4pt_v1`.
- **Quota & cost ([`step3_daily_quota_guard.sql`](../../sql/core/step3_daily_quota_guard.sql), [`gold_cost_views.sql`](../../sql/core/gold_cost_views.sql)):** `gold_call_costs` prices `> 200K` context cliffs and separates gateway failovers from client retries (`caller_retry_count`).

## 5. Current Implementation Status vs. Target Walkthrough

| Layer | Implemented in `bq-eval` Today | Missing / Pending Before End-to-End Execution |
|---|---|---|
| **Bronze / Fixtures** | `recorded_allspans.jsonl` (ADK Format 1 & 2), `recorded_alllogs_eval.jsonl` (1 row), `recorded_shape3/` (3-span probe), `adk-2.14` spec | Runnable `presets/` YAML/Python files; `100 MB` Gateway Inline-Artifact port; `supports_parquet=True` Shape-3 writer ([hook.py](../../bq_eval/upload/engine/hook.py)); `attempts = 1` month-end spike harness |
| **Silver / Gold** | Core Rule 0, `v_interaction_session_lineage`, `> 200K` cliffs, `step3_daily_quota_guard`, `v_step2_guardrail_fp_fn_candidates` | Gold SQL enforcing `token_enforced` vs `parameter_matched` OBO binding, mandatory disclaimers/citations, retriever-miss (`available_tool_count` vs `selected_tool_names`), and per-user spend views |
| **Live Calibration** | Offline showcase replay ([`run_showcase_demo.py`](../run_showcase_demo.py)) and single-project sandbox receipt ([`m20_silver_gold_live_receipt.json`](../../benchmarks/results/m20_silver_gold_live_receipt.json)) | Blind dual-human SME sheets (`0` collected yet), live `shadow_of_trace_id` A/B traffic, and org directory join example |
