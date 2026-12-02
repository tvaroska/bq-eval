# Architectural Decisions (`DECISIONS.md`)

## ADR-001: Repository Separation & Cross-Repo Boundaries (`bq-eval` vs. `agent-evals` vs. `capacity`)
- **Decision**: Keep three repositories decoupled behind versioned **Ports, Adapters and Contracts**: (1) `bq-eval` owns Bronze/Silver SQL + Gold evaluation, monitoring, and cost add-ons; (2) `agent-evals` owns normative `EVAL-P01`–`EVAL-P11` standards, MRM playbooks, and `eval-audit`; (3) `capacity` owns Newsvendor sizing, sub-minute burst physics, gateway routing/shedding policies, and billing actuation over exported `bq-eval` payloads (never naming `bq-eval` views directly).

## ADR-002: Progressive Zero-Table Step 1 -> Step 3 View Ladder *(Superseded by `ADR-010`)*
- **Summary**: Replaced by price-free Silver core + Gold add-ons.

## ADR-003: Cross-Cloud Collector Forwarding & `'unregistered_app'` Defaults *(Superseded by `ADR-010`)*
- **Summary**: Replaced by in-cloud residency and `NULL` for missing fields.

## ADR-004: Fail-Closed Rogan-Gladen Calibration, Rule Pre-Screening & Gwet's `AC2` *(Amended by `ADR-030`, `ADR-033`)*
- **Decision**: Run deterministic SQL gates before LLM judging; sample `5–10%` passing baseline + `100%` passing slow/throttled tails; report conditional ($\hat{\theta}_{\text{RG}}$) and unconditional pass rates over rule-passing judged traces (billing `100%` of judge runs); fail closed to `NULL` on empty strata, missed floors, or $J / J' \le 10^{-6}$; pair Quadratic `AC2` with 95% CIs (`ADR-033` adds stratum-specific $Se_h/Sp_h$, joint CIs, and binary cut-point agreement).

## ADR-005: Portable, Customer-Agnostic Repository Hygiene
- **Decision**: Enforce AST and text hygiene gates (`tests/test_repo_hygiene.py`, `tests/test_isolation_guard.py`) blocking internal codenames, shortlinks, bug IDs, workstation paths, `file://` URIs, `.github/workflows/`, escaping links, and forbidden upward imports.

## ADR-006: Outcome-Adjusted Cost, `>200K` Cliffs & Zero-Fabrication Model Selection *(Amended by `ADR-032`)*
- **Decision**: Separate spend into 6 buckets (`production_inference`, `conflict_escalation`, `agent_gym_eval`, `autorater_judge`, `optimize`, `unclassified`), price each call first (`>200K` cliffs on `input + cache_read`), divide total spend (incl. failures, escalations, `100%` judge spend) by verified outcomes, enforce `0.0%` negative flips (`UC5`), and evaluate cascades (`UC4`) on combined cost above the calibrated floor.

## ADR-007: Dedicated Capacity & `FOCUS 1.2` Chargeback *(Amended by `ADR-028`, `ADR-032`)*
- **Decision**: Attribute dedicated capacity via `FOCUS 1.2` multi-pool rules (active-hours funded share, off-peak backfill, unallocated idle, Priority/Standard PayGo spillover, reconciled to Cloud Billing) and route batch evals to off-peak valleys.

## ADR-008: Dual-Path `BQAA` `agent_events` + `_AllLogs` Switchboard *(Superseded by `ADR-011`)*
- **Summary**: Replaced by the three shapes in [`specs/shapes.md`](specs/shapes.md).

## ADR-009: Hand-Written Offline SQLite Runtime Twin *(Superseded by `ADR-010`)*
- **Summary**: Replaced by translating the single BigQuery SQL implementation offline (`ADR-032` promotes it to the Local/CI Eval Runner Port).

## ADR-010: Bronze and Silver Core in BigQuery, Gold Add-Ons on Top *(Amended by `ADR-012`–`ADR-047`)*
- **Decision**: Core is Bronze (telemetry in place) + Silver SQL in BigQuery (zero prices, zero verdicts, `NULL` for missing, one-way trust on self-reported failures). Gold add-ons read only published Silver views. BigQuery SQL is the single Silver implementation.

## ADR-011: At Most Three Telemetry Shapes & Content by Reference *(Amended by `ADR-026`, `ADR-028`, `ADR-032`, `ADR-036`)*
- **Decision**: Silver reads at most three shapes in BigQuery SQL ([`specs/shapes.md`](specs/shapes.md)): legacy ADK, OTel GenAI inline, and OTel GenAI by reference (`file_data` URIs stay in place). Non-conforming frameworks, coding SDKs, and custom gateways normalize via the Collector Port.

## ADR-012: Table-Function Silver Default (`light`) with Optional Span Base *(Amended by `ADR-035`)*
- **Summary**: Default (`light`) publishes explicit-window table functions over Bronze; `enterprise` (design only) tests an append-only text-free span base against incremental tables.

## ADR-013: Typed Silver Views and `tools` Table *(Amended by `ADR-019`, `ADR-020`, `ADR-023`, `ADR-032`)*
- **Summary**: Established typed Silver views (`model_calls`, `tool_calls`, `events`, `trace_payloads`, `traces`, `outcomes`) and factual `tools` flags; `requests` moved to capacity (`ADR-023`).

## ADR-014: Non-Blocking Tool-Call Counts in Silver; Loop Rules in Gold *(Amended by `ADR-020`)*
- **Summary**: Kept tool-call/repeat counts in Silver and thresholds/pass rules in Gold.

## ADR-015: Standard-First Telemetry Attributes (OTel + `EVAL-P11` + Minimal `bq_eval.*`) *(Amended by `ADR-039`, `ADR-045`)*
- **Decision**: Read OTel (`v1.45+`), OTel GenAI (`v0.1+`), MCP, A2A, and cloud attributes verbatim, preserve `EVAL-P11` `outcome.*`, and confine custom keys strictly to `bq_eval.*` ([`specs/attributes.md`](specs/attributes.md)).

## ADR-016: Turn-Scoped `trace_payloads` Delta Contract *(Amended by `ADR-020`, `ADR-027`, `ADR-045`)*
- **Summary**: One `trace_payloads` row per content-bearing turn splitting `prior_history` from turn deltas (`turn_prompt`, `turn_context`, `turn_output`, `step_outputs`, `media_uris`).

## ADR-017: In-Cloud Identity Residency & Zero Hot Stores *(Amended by `ADR-021`, `ADR-028`, `ADR-029`, `ADR-031`)*
- **Summary**: Raw identities stay in-cloud; no hot external databases; `>= 5m` BigQuery floor; out-of-band KMS-HMAC hashes for cross-cloud joins.

## ADR-018: Call-Level Join/Lineage Keys & Operational-vs-Calibration Boundary *(Amended by `ADR-028`, `ADR-032`)*
- **Summary**: Added call join keys; separated operational `events` feedback from Gold SME labels.

## ADR-019: Factual Tool Capabilities, Payload-Bound HITL Approvals & Scoped `capacity_pools` *(Amended by `ADR-028`, `ADR-029`, `ADR-032`)*
- **Summary**: Kept factual flags in `tools`, bound `outcome.approved` via `action_id` + hash, split capacity tables, added `capacity` exports.

## ADR-020: Silver Publishes Counts and Facts Only; Each Add-On Defines Its Own Pass
- **Decision**: Silver holds zero pass/threshold logic (`output_kind`, turn TTFT, wait sums, `is_settled`, slow flags live in Gold). Evaluation default: completed turn = root OK and not `app_failed`; verified outcome = every trace completed (or closing trace when retries expected).

## ADR-021: Read Windows, 5-Minute Floor and SLA Clocks from Trace Start *(Amended by `ADR-035`, `ADR-037`)*
- **Summary**: Explicit-window reads (`start_time` inside `spans`), Gold snapshots, `>= 5m` floor, SLA clock from trace start.

## ADR-022: Input Table for Non-Span Records, Authority by Table & RFC 8785 Hashes *(Amended by `ADR-034`, `ADR-041`)*
- **Summary**: Isolated `workflow_events` copies (authority by table); `action_args` hashed in Silver via RFC 8785 JCS.

## ADR-023: One-Domain Core; Clouds, Capacity and Governance as Modular Extensions *(Amended by `ADR-028`, `ADR-030`, `ADR-031`)*
- **Summary**: Modular core isolating multi-cloud ([`specs/clouds.md`](specs/clouds.md)) and capacity ([`specs/capacity.md`](specs/capacity.md)).

## ADR-024: Long Text by Reference, Completeness Facts, Reference Data & Access *(Amended by `ADR-026`–`ADR-031`, `ADR-045`)*
- **Summary**: Content by reference, per-part `*_read_whole`, tool-flagged `turn_context`, fail-closed `sampling_probability`.

## ADR-025: Six Row Rules *(Amended by `ADR-026`, `ADR-029`, `ADR-032`–`ADR-034`, `ADR-037`, `ADR-045`)*
- **Summary**: Reply text, confidence rollup (`min_model_confidence`), agent attribution, child/`mcp.session.id` fold, turn-prompt delta, root `user.id`.

## ADR-026: Split Open/Restricted Datasets & Single-Pass `spans` *(Amended by `ADR-031`, `ADR-035`, `ADR-038`)*
- **Summary**: Separate `silver_open`/`silver_restricted`; single-pass `SELECT` over `_AllSpans` folding ADK Format 1 `call_llm`+`generate_content`.

## ADR-027: BigLake Hive-Partitioned Shape 3 & Execution-Time RFC 8785 Hashing *(Amended by `ADR-036`, `ADR-038`, `ADR-041`, `ADR-045`)*
- **Summary**: BigLake (`WITH CONNECTION`) + Hive date/hour partitions with static predicates; async uploads; execution-time JCS `bq_eval.args_sha256`.

## ADR-028: `1:N` Gateway `requests`, SCD-2 Governance, Hub Transfer Port & Collector Port *(Amended by `ADR-031`, `ADR-032`, `ADR-046`)*
- **Decision**: Price each `1:N` `requests` attempt before aggregating to `model_calls` (`gateway_failover_attempts` vs `caller_retry_count`); add `burst_metrics_1m` + SCD-2 windows; connect non-GCP open rows via `ADR-046` with KMS-HMAC + In-Cloud Judge Port; normalize non-conforming SDKs via Collector Port.

## ADR-029: Fail-Closed Completeness, Attested OBO, Guardrail Separation & WORM Snapshots *(Amended by `ADR-031`–`ADR-034`, `ADR-037`, `ADR-043`)*
- **Decision**: Keep `sampling_probability = NULL` fail-closed; alert rootless mutating traces; block unregistered tools in regulated flows; derive `identity_attested`/`args_hash_attested` from write-IAM provenance; bind `tool_name` + args in JCS hashes; enforce SoD/TTL/single-use + `action.committed`; add `guardrail.intervention`, `rejected | denied`, and WORM snapshots.

## ADR-030: Typed Non-LLM Spans, Optimizer Port, Dual-SME MRM & Enterprise Use Cases
- **Decision**: Project `embeddings` -> `model_calls`, retrieval/memory + DB compute -> `tool_calls`, `system_instructions`/`tool_definitions` -> `trace_payloads`, optimizer lineage -> `traces`, `outcome.linked` -> `events`; add Optimizer Export Port, dual-SME adjudication, calibration expiry, PT eval isolation, and slot backpressure.

## ADR-031: Multi-Region Hub, Location Alignment, Multi-Project Security, Bounded `MERGE` & WORM/RTBF *(Amended by `ADR-035`, `ADR-044`, `ADR-046`)*
- **Decision**: (1) Default Hub to `US`/`EU` multi-region (or single region matching Lakehouse + CCI, `ADR-046`) with aligned KMS CMEK ([`specs/clouds.md`](specs/clouds.md)). (2) Restrict `outcome.subject`, enforce per-BU/tenant access (`ADR-044`, `ADR-047`), require `DATE(start_time)` pruning on `MERGE`, bounded lookbacks, and `max_bytes_billed` + `JOBS` slot breakers. (3) Export regulated snapshots to PII-free GCS Retention-Lock + CMEK with per-subject RTBF DEKs.

## ADR-032: Preventive Port, Two-Speed Registry, `< 5s` Runner & Gateway/FinOps Hardening *(Amended by `ADR-034`, `ADR-039`, `ADR-045`, `ADR-046`)*
- **Decision**: (1) Gateways enforce live writes, DLP, `allowed_models`, `1s/10s` `429` shedding, daytime PT `optimize`, and `100 MB` streaming; promote offline SQL translator to `< 5s` Local/CI Eval Runner Port (`CI_ONLY`). (2) Add SCD-2 `skill_registry`, split `modifies_workspace` vs `writes_state`, add Two-Speed registry + dark-agent sync, require OBO + `authz_mode`, check `action.committed -> tool_calls`. (3) Mandate `x-client-request-id` + `(trace_id, span_id)` `1:N` joins, `trace_owner_app_id`, `state_mode`, `inferred_ambiguous`, 3-pool `FOCUS 1.2`, `burst_metrics_1m`, `allowed_models` ([`specs/capacity.md`](specs/capacity.md)).

## ADR-033: `SR 11-7` Stratified Calibration, Stateful Memory, Guardrail FP/FN & Workload Split *(Amended by `ADR-049`)*
- **Decision**: (1) Stratum $Se_h/Sp_h$ Rogan-Gladen + joint CIs + $[0,1]$ clamp; fail-closed `AC2` + cut-point (`ADR-049`); `RL-1 >= 100` floors + SME tie-break; deterministic independent judges (`temp=0`, `seed`, snapshot/prompt hashes, `zdr_allowed`); expanded expiry; `min_model_confidence`. (2) Add `memory_*`, `state.transition`, bounded session reconstruction (`MISSING_SESSION_CONTEXT`), PII-masked prompts, guardrail FP/FN, MNPI `barrier_domain` + empty-RAG alerts, `shadow_of_trace_id`, `nudge_id`, `outcome_links`, `db.query.job_id`/`JOBS`, delayed truth.

## ADR-034: Silver Keeps What It Saw; "Verified" Comes From Provenance
- **Decision**: Silver publishes root `user_id` + `user_id_source`; Gold picks requester when platform spans differ and gates unverified IDs by tier. Writer class (`system_of_record | platform | application`) comes from landing place, deriving `identity_attested`, `args_hash_attested`, `traffic_type_attested` (never self-reported). Regulated setups isolate gateway/proxy spans from app writes; control verdicts require platform spans or `workflow_events_platform` (cloud runtime spans excluded).

## ADR-035: Explicit Read Windows; High-Volume Profile Is Design Only
- **Decision**: Published objects are `(from_time, to_time)` TVFs with no stored data (views are thin wrappers). Traces belong to first span's window, read with margin, settled after `end + margin + settle_time`; Gold keeps settled windows only. `enterprise` (append-only text-free span base) is design-only. Measured: literal/param windows prune through TVFs; Bronze routine auth must be re-applied per TVF.

## ADR-036: Content Is Required; Calls Without It Are Kept, Not Scored *(Amended by `ADR-042`)*
- **Decision**: Shape routing keys on content (inline or by reference); contentless calls stay in text-free objects with `content_missing` (counted in cost/monitoring, unscored by eval). Span kinds come from operation names; non-GenAI spans stay `'other'`.

## ADR-037: Root, Turn and Clock
- **Decision**: Trace root = earliest app-emitted span (excluding cloud runtime spans), carrying `user.id`. Turns have `>= 1` agent/model/tool span. SLA clock starts at earliest stored span. Silver publishes incompleteness facts (`missing_parent_count`, `> read_margin`, arrival time); Gold alerts on settled gaps.

## ADR-038: Open Twins Carry No Hash Material *(Amended by `ADR-045`)*
- **Decision**: Argument hashes, approvals, commits, and digests publish in `silver_restricted` only. Both `tool_calls` and `tool_calls_open` expose per-trace `repeat_number`; `tool_calls_open` omits `idempotency_key`, `corpus_digest`, `memory_*`, `devai_*`.

## ADR-039: Bounded Columns, Labels and Column Corrections *(Amended by `ADR-045`)*
- **Decision**: Formula/join/filter keys get typed columns; slice-only attributes ride in `JSON` `labels` (`labels_registry.json`; `*_open` keeps open-safe keys). `model_calls` splits request/response IDs and models; `caller_retry_count` tracks SDK retries; `traces.user_turn_count > 1` marks multi-turn traces.

## ADR-040: Application Identity Through the Registry, Bound to the Landing Place
- **Decision**: `app_registry` maps `apphub.application.id` else `service.name` + `deployment.environment(.name)`, leaves misses unregistered, and binds landing places (off-place spans flagged unbound -> strictest Gold tier).

## ADR-041: One Hashed Object; Declared Hash Source *(Amended by `ADR-045`)*
- **Decision**: Hashed object = `tool_name` + executed args (`action_args` hashed by Silver via RFC 8785 JCS; writers never send hashes). Tool hashes record source (`proxy | silver | application | none`, `args_hash_attested` on `proxy` only). First arrival per `event_id` counts; differing repeats flag conflicts.

## ADR-042: Tokens Mean a Model Call; Duplicate Spans Keep the Latest *(Amended by `ADR-045`)*
- **Decision**: Positive-token spans set `is_model_call = true` (innermost only when nested); ADK Format 1 (`call_llm` -> `generate_content`) lifts request/response/session onto the inner row. `spans` keeps latest arrival per `(trace_id, span_id)` and counts duplicates.

## ADR-043: Declared "Full" Is Not Scaled
- **Decision**: Gold skips scaling when `sampling_mode = full`; missing `sampling_probability` leaves scaled totals `NULL` beside observed totals.

## ADR-044: Business Units Are Separated Inside the Restricted Functions *(Amended by `ADR-045`)*
- **Decision**: Restricted TVFs filter to caller BUs via `unit_entitlements` (mapping `NULL` BU to `'__unowned__'` for admin/audit); row policies stay on stored tables (measured unsupported on linked datasets/views/TVFs).

## ADR-045: Committed Silver Schemas, JSON Typing, Payload/Event/Outcome Rules & Fixes
- **Decision**: Ship Silver JSON schemas + `labels_registry.json` (`sql/silver/schema/`): (1) internal `spans` stays text-free; (2) structured cols use `JSON`, child counts default `0`, `traces` token sums are `NULL` when `model_call_count = 0`, subject-less bools `NULL`, `embeddings` set `content_missing = false`, precedence is gateway -> root -> earliest; (3) `trace_payloads` builds `turn_context` + 5 `*_read_whole` flags; (4) `events` lifts `linked_outcome_id`/`outcome_status`/`feedback_reason`/`state_transition_to` (`ci.verified` SoR-only), and `outcomes` sets `extends_outside_window`.

## ADR-046: Tiered Multi-Cloud Routing (Cross-Cloud Connections, Borderless Lakehouse & Staged Hub Transfer)
- **Decision**: Retire BigQuery Omni spoke SQL; route spokes via 3 modes ([`specs/clouds.md`](specs/clouds.md)) leaving single-domain Silver unchanged: (1) **Direct Cross-Cloud Bronze (`RL-4`–`RL-5`)**: S3/ADLS Parquet/Iceberg via Cross-Cloud Connections or Borderless Lakehouse (`P.C.N.T`) with `ADR-044` filtering; (2) **Zero-Copy Federated `*_open` Spokes (`RL-1`–`RL-3` regional CCI Hub)**: in-cloud Silver + In-Cloud Judge Port (`ADR-041` JCS) + federated `*_open` Iceberg V2 (`restrictNonCmekServices`); (3) **Staged `Hub Transfer Port`**: `STS -> GCS -> LOAD DATA` for `US`/`EU` Hubs, Azure gaps, and sovereign spokes.

## ADR-047: `M18-0` Span Edge Cases, Event Ties, Hash-Free Open Twins, Outcome Close Order & Entitlements
- **Decision**: (1) Positive-token tool spans keep `span_kind = 'tool_call'` + `is_model_call = true`; (2) non-convention zero-token ops stay `span_kind = 'other'`, unflagged; (3) same-timestamp `workflow_events` ties break by row lex order (`conflict_count > 0`); (4) single-cloud `silver_open` omits `*_hash` (`ADR-038`); (5) multi-day `outcomes` pick close by `system_of_record > platform > application`, earliest `event_time` (`event_id` asc), deduplicated in Gold; (6) `unit_entitlements` holds `(principal_email, business_unit, tenant_id)` (`'*'` / tenant) + `'__unowned__'` admin SA.

## ADR-048: Silver Dataset Layout, Window Constants, V8 JS JCS UDF & Bootstrap Mode *(Amended by `ADR-049`, `M20-0`)*
- **Decision**: (1) Four datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`) isolate 2-hop routines; (2) deploy constants (`read_margin=60m`, `settle_time=5m`, `outcome_lookback_days=30d`) keep `37x` pruning; (3) JSONL fixtures + SQL live in `sql/silver/`; (4) inline V8 `LANGUAGE js` JCS canonicalizers (`<= 65532` B + SQL `SHA256`) replace Managed Python (`7.8x` slower, no CMEK/Cache; `10,000/10,000` parity + `node:22-slim` CI).

## ADR-049: Gold Requester Precedence, Fail-Closed IRR Gate, Capacity/Gold Datasets & Legacy Retirement (`M19`)
- **Decision**: (1) Gold resolves `COALESCE(platform_user_id, user_id)`, fails closed on spoofed or unattested `RL-1`–`RL-3` (`unbound`/`unregistered` = `RL-1`). (2) `passes_irr_gate` fails closed (`NULL` rate/`CPVO`) if `AC2` (`0.85`/`0.80`/`0.75`), binary cut (`0.85`), or floors (`10`, `100` `RL-1`) miss. (3) Capacity tables -> `silver_ref`, `requests` + `burst_metrics_1m` -> `silver_open`, Gold -> `agent_eval` via `bootstrap --mode silver|regional-eval|gold-hub|gold`.

## ADR-050: Tail Alignment, Causal Loop/Empty-RAG Rule-0 Gates & `step_outputs` Exposure
- **Decision**: (1) Align `build_ai_generate_table_judge_sql()` and `v_agent_eval_and_finops_summary` tail predicates (`tool_error_count`, `http_429_count`, `escalated_to_high_reasoning`, `repeated_tool_call_count`, `silent_empty_rag_count`, `trace_latency_ms > sla_latency_ms`) + `tail_class`/`tail_root_cause`. (2) Gate `rule0_pass` on repeated-call caps and `silent_empty_rag_count = 0`. (3) Expose XML-escaped `step_outputs`; `v_step2_5_example_5pct_slice` uses `completeness_4pt_v1`.

## ADR-051: Gold Rule-0 Completed-Turn Error Policy, Regulated Upload Delivery & Offline Runner Cache Budget
- **Decision**: (1) `rule0_pass` requires settled `is_turn`, `root_status != 'ERROR'`, `NOT app_failed`, `tool_error_count = 0`, `n429_err = 0`, `NOT orphaned_activity_alert` (`HTTP_429` tail vs. `MODEL_ERR`). (2) `regulated_worm` `Shape3ReferenceUploadHook` adds retries, `on_write_error`, non-daemon worker, idempotent writes, and fail-closed `flush()`/`close()`. (3) `< 5s` Local/CI runner uses content-addressed JSON/SQLite caches (`BQ_EVAL_RUNNER_CACHE_DIR`, `< 0.2s` warm).

## ADR-052: Paved-Road `presets/` vs. Full Use Cases (`examples/`) & Open Ports
- **Decision**: Separate reusable, version-pinned Bronze configs (`presets/agents/`, `presets/gateways/`, `presets/events/`, gated on recorded traces) from end-to-end use cases (`examples/`). Non-standard systems target open Bronze Trace and 20-column `workflow_events` Ports directly with zero Silver SQL edits.

## ADR-053: Consolidate Target Use Cases (`UC1`–`UC11` -> `UC1`–`UC8`) Preserving 100% Feature Coverage
- **Decision**: Consolidate [`specs/use-cases.md`](specs/use-cases.md) to 8 UCs (`UC1`–`UC7` workloads + `UC8` platform) keeping 100% of `F01`–`F34`: merge old `UC1`+`UC3` -> `UC1`, `UC5`+`UC9` -> `UC4`, `UC10`+`UC11` -> `UC8`; keep existing fixture IDs unchanged.

## ADR-054: Region-to-Hub Gold Hand-Off, Single Outcome Roll-Up & Summary Body *(Amended by `ADR-055`, `ADR-056`)*
- **Decision**: Publish tenant-free `gold_handoff_*` + `v_eval_verdicts_text_free` beside 2-hop `v_staged_*`; share `gold_effective_outcome_{slices,traces}`, `gold_outcome_rollup.sql` (`${GOLD_LOOKBACK_HOURS}` bound), `gold_calibrated_summary.sql`, and waterfall `span_call_ok`; `gold-hub` blocks restricted/`tenant_id`/direct `eval_results`.

## ADR-055: Dedicated Hand-Off Dataset, Unit-Safe Staging, Exact-Column Schemas & Hub Transfer Port *(Amended by `ADR-056`)*
- **Decision**: Isolate text-free Hub inputs inside `agent_eval_handoff` (`gold_handoff_ddl.sql`), drop regional raw tables from `--mode gold-hub`, add 2-hop `caller_entitlements()` + fail-closed staging completeness guards, pin exact `(name, type, mode)` hand-off JSON schemas (`sql/core/schema/`), and ship `bq-eval transfer-handoff` (same-location SQL, Mode-3 GCS Parquet bridge, offline adapter).

## ADR-056: Watermark Transfer, Per-Region Hub Keys, Single Staging SA, Standalone Hub Closure, Typed Manifest & Outward Contracts
- **Decision**: (1) **Single regional all-unit staging SA**: `refresh_gold_restricted_staging` runs as one regional all-unit SA (aligned with Terraform) while 2-hop `v_staged_*` Authorized Views enforce per-BU/tenant read isolation; staging records `gold_handoff_staging_runs` (`SUCCEEDED`/`REFUSED`) and `gold_handoff_tombstones` for merged/superseded outcomes, back-dates scans by `SETTLE_MINUTES`, and surfaces `v_hub_handoff_health` (`HEALTHY`/`STAGING_REFUSED`/`STALE`). (2) **Watermark transfer & region-keyed Hub**: CLI, Terraform, and offline runner share one template (`sql/core/templates/gold_hub_transfer.sql.tpl`) advancing via `gold_handoff_batches` watermarks (catching late traces, removals, and verdict/job edits); every Hub view, dedup `QUALIFY`, outcome roll-up, and SME calibration query keys on `(source_region, ...)`. (3) **Standalone `gold-hub` closure & SQL manifest**: Hand off `18` scalar tables (adding open waterfall/KPI, request reconciliation, nudges, `burst_metrics_1m`, and `5` ref catalogs) + `gold_handoff_batches` (`19` schemas) so `--mode gold-hub` deploys into an empty project with `0` stand-ins; unify deploy/runner order in `SQL_MANIFEST` + typed `DeploySettings`, split Gold SQL by execution side (`20` files), and point `v_outcomes`/`v_skill_lineage_roi` at `v_live_outcome_rollup`. (4) **Outward contracts & SME package**: Pin `5` outward view JSON schemas (`sql/core/schema/outward/`), typed `CapacityExportEnvelopeV1_1` + `BigQueryEvalBackend` CLI, packaged `bq-eval sme-kit`, and `sql_file_sha256`-hashed live receipts.
