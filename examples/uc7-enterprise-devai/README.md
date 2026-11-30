# Example: Use Case 7 — Enterprise DevAI & Ephemeral Coding Containers

> End-to-end documentation blueprint composing [Use Case 7](../../specs/use-cases/enterprise-devai.md) across multi-SDK coding agents (including `Claude Agent SDK` and IDE/CLI harnesses) running in ephemeral containers at `300x/day` release velocity — combining zero-ceremony Collector normalization, `< 5s` `CI_ONLY` PR gates, `modifies_workspace` vs `writes_state` SoR boundaries, SDLC webhooks, and container compute `CPVO`. **Status:** documentation walkthrough only (no runnable coding agent or webhook code ships inside this folder).

## 1. Topology & Flow

- **Dual execution speeds (`RL-4`/`RL-5`):** Pre-merge PR loops execute Silver + deterministic Gold checks locally in `< 5s` (`CI_ONLY`) via `bq_eval/runner/`; BigQuery Gold asynchronously computes fleet merge rates, revert/abandon ratios, and LLM + container `CPVO`.
- **Workspace boundary:** Coding edits declare `tools.modifies_workspace = true` (not `tools.writes_state = true`) so file patches never trigger regulated SoR HITL Approval/SoD failures.

```mermaid
flowchart LR
  Dev["Coding Agent (Claude Agent SDK / IDE / Container)"] -->|"OTLP Spans"| Col["Sidecar OTel Collector Adapter Port"]
  Col -->|"< 5s PR Gate"| LocalCI["Local/CI Eval Runner (CI_ONLY, run_ci_only_eval)"]
  Col -->|"OTLP + sandbox.* + devai.*"| Bronze["Bronze (_AllSpans)"]
  Git["Git / CI Webhooks"] -->|"ci.verified, code.reverted, pr.abandoned"| SoR["workflow_events_sor / workflow_events_app"]
  Bronze --> SilverGold["Silver (spans, tool_calls, events) -> Gold DevAI Analytics"]
  SoR --> SilverGold
```

## 2. Bronze Configuration (`presets/` & Open Ports)

| Surface | Target Reference | Required Configuration & Attributes |
|---|---|---|
| Container Collector Port | Collector Adapter Port ([shapes.md](../../specs/shapes.md), [use-cases/enterprise-devai.md](../../specs/use-cases/enterprise-devai.md)) | Auto-normalize spans into General OTel GenAI shape; stamp `user.id`, `gen_ai.response.id`, `gen_ai.response.time_to_first_chunk`, `bq_eval.workspace_session_id` (across container restarts), `outcome.*`, and RFC 8785 `bq_eval.args_sha256` cleanly in the sidecar. |
| SDLC & container metrics | Span / tool attributes ([attributes.md](../../specs/attributes.md)) | Emit `bq_eval.devai.diff_stats`, `bq_eval.devai.test_summary`, `bq_eval.devai.sast_findings` (JSON strings, restricted Silver only), `bq_eval.tool_definitions_sha256` / `selected_tool_names`, `bq_eval.sandbox.status`, `bq_eval.sandbox.cpu_sec`, and `bq_eval.sandbox.mem_gb_sec`. |
| Git / CI webhook adapter | [`github-ci-webhook`](../../presets/events/README.md) (`workflow_events`) | Emit authoritative `ci.verified` (exclusively into `workflow_events_sor` from an isolated CI service) plus `test.failed`, `sast.blocked`, `code.accepted`, `code.reverted`, and `pr.abandoned`. |
| Registry fast lane | SCD-2 `tools` ([layers.md](../../specs/layers.md)) | Route additive `RL-4`/`RL-5` and `modifies_workspace` tools through the automated CI/CD Dual-Registry Ingestion Port fast lane. |

## 3. Silver Tables Read

- [`sql/silver/spans.sql`](../../sql/silver/spans.sql), [`tool_calls.sql`](../../sql/silver/tool_calls.sql), [`traces.sql`](../../sql/silver/traces.sql): lifts `devai_diff_stats`, `devai_test_summary`, `devai_sast_findings` (restricted only), `workspace_session_id`, `workspace_edit_count`, `sandbox_cpu_sec`, `sandbox_mem_gb_sec`, `sandbox_status`, and `tool_definitions_sha256`.
- [`sql/silver/events.sql`](../../sql/silver/events.sql): generic `event_type` pass-through carrying SDLC `workflow_events` records (canonical names defined in [`specs/attributes.md`](../../specs/attributes.md) and [`presets/events/README.md`](../../presets/events/README.md), with synthetic `ci.verified` rows in [`manifest.json`](../../tests/fixtures/silver/manifest.json)).

## 4. Gold Add-On Pipeline & Key Checks

- **Pre-merge `< 5s` gate ([`eval_adapter.py`](../../bq_eval/runner/engine/eval_adapter.py)):** `run_ci_only_eval()` runs Silver + `v_optimizer_gold_export` locally in `< 5s` warm CPU time tagged `CI_ONLY`.
- **Container sandbox flag ([`gold_eval_gates.sql`](../../sql/core/gold_eval_gates.sql)):** `SANDBOX_ERR` catches sandbox errors/timeouts; `v_interaction_session_lineage` tracks dynamic `tool_definitions_sha256` churn.

## 5. Current Implementation Status vs. Target Walkthrough

| Layer | Implemented in `bq-eval` Today | Missing / Pending Before End-to-End Execution |
|---|---|---|
| **Bronze / Fixtures** | Restricted Silver columns (`devai_diff_stats`, `devai_test_summary`, `devai_sast_findings`, `workspace_session_id`, `sandbox_*`); generic `events.sql` `event_type` pass-through (with synthetic `ci.verified` fixture rows) | Zero `Claude Agent SDK` or ephemeral container OTel Collector adapter/presets; `0` recorded DevAI traces or live SDLC `workflow_events` fixtures; unbuilt `github-ci-webhook` adapter |
| **Silver / Gold** | Warm `< 5s` `run_ci_only_eval()` SQLite runner (`CI_ONLY` mode) | **All** Gold SQL queries reading `devai_*`, `ci.verified`, `code.accepted`, `code.reverted`, `sast.blocked`, or `pr.abandoned`; explicit Gold `tools.modifies_workspace` vs `writes_state` gate checks; edit-compile-test oscillation budgets; merged-PR DevAI `CPVO` view combining tokens + `cpu_sec`/`mem_gb_sec` |
| **Live Calibration** | Offline runner parity unit tests (`262` pytest baseline) | Any live SDLC trace captures, container telemetry runs, or CI webhook replays |
