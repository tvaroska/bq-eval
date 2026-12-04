---
type: atom
up: "bq-eval.md"
tags: [bq-eval, decisions]
---

# Architectural Decisions Archive (`ADR-001`–`ADR-057`)

> Archived decisions (`ADR-001`–`ADR-057`). `ADR-058`–`ADR-062` are in [`adr-archive-2.md`](adr-archive-2.md). The active decisions (`ADR-063`–`ADR-067`) live in [`DECISIONS.md`](../DECISIONS.md).

## ADR-001: Repository Separation & Cross-Repo Boundaries (`bq-eval` vs. `agent-evals` vs. `capacity`)
- **Decision**: Decouple three repos behind versioned **Ports, Adapters and Contracts**: `bq-eval` owns Bronze/Silver SQL + Gold add-ons; `agent-evals` owns `EVAL-P01`–`EVAL-P11`, MRM playbooks, and `eval-audit`; `capacity` owns Newsvendor sizing, burst physics, shedding policies, and billing actuation over exported payloads (never naming `bq-eval` views).

## ADR-002: Progressive Zero-Table Step 1 -> Step 3 View Ladder *(Superseded by `ADR-010`)*
- **Summary**: Replaced by price-free Silver core + Gold add-ons.

## ADR-003: Cross-Cloud Collector Forwarding & `'unregistered_app'` Defaults *(Superseded by `ADR-010`)*
- **Summary**: Replaced by in-cloud residency and `NULL` for missing fields.

## ADR-004: Fail-Closed Rogan-Gladen Calibration, Rule Pre-Screening & Gwet's `AC2` *(Amended by `ADR-030`, `ADR-033`)*
- **Decision**: Run SQL gates before judging; sample `5–10%` passing baseline + `100%` passing tails; report conditional ($\hat{\theta}_{\text{RG}}$) and unconditional pass rates (billing `100%` judge spend); fail closed to `NULL` on empty strata, missed floors, or $J / J' \le 10^{-6}$; pair Quadratic `AC2` with 95% CIs (`ADR-033` adds stratum $Se_h/Sp_h$, joint CIs, binary cut-point).

## ADR-005: Portable, Customer-Agnostic Repository Hygiene
- **Decision**: Enforce AST and text hygiene gates (`tests/test_repo_hygiene.py`, `tests/test_isolation_guard.py`) blocking internal codenames, shortlinks, bug IDs, workstation paths, `file://` URIs, `.github/workflows/`, escaping links, and forbidden upward imports.

## ADR-006: Outcome-Adjusted Cost, `>200K` Cliffs & Zero-Fabrication Model Selection *(Amended by `ADR-032`)*
- **Decision**: Separate spend into 6 buckets (`production_inference`, `conflict_escalation`, `agent_gym_eval`, `autorater_judge`, `optimize`, `unclassified`), price each call first (`>200K` on `input + cache_read`), divide total spend (incl. failures, escalations, `100%` judge spend) by verified outcomes, enforce `0.0%` negative flips (`UC5`), and evaluate cascades (`UC4`) on combined cost.

## ADR-007: Dedicated Capacity & `FOCUS 1.2` Chargeback *(Amended by `ADR-028`, `ADR-032`)*
- **Decision**: Attribute dedicated capacity via `FOCUS 1.2` multi-pool rules (active funded share, off-peak backfill, unallocated idle, Priority/Standard PayGo spillover, reconciled to Cloud Billing) and route batch evals to off-peak valleys.

## ADR-008: Dual-Path `BQAA` `agent_events` + `_AllLogs` Switchboard *(Superseded by `ADR-011`)*
- **Summary**: Replaced by the three shapes in [`specs/shapes.md`](../specs/shapes.md).

## ADR-009: Hand-Written Offline SQLite Runtime Twin *(Superseded by `ADR-010`)*
- **Summary**: Replaced by translating the single BigQuery SQL implementation offline (`ADR-032` promotes it to the Local/CI Eval Runner Port).

## ADR-010: Bronze and Silver Core in BigQuery, Gold Add-Ons on Top *(Amended by `ADR-012`–`ADR-047`)*
- **Decision**: Core is Bronze (in place) + Silver SQL in BigQuery (zero prices, zero verdicts, `NULL` for missing, one-way failure trust). Gold add-ons read only published Silver views. BigQuery SQL is the single Silver implementation.

## ADR-011: At Most Three Telemetry Shapes & Content by Reference *(Amended by `ADR-026`, `ADR-028`, `ADR-032`, `ADR-036`)*
- **Decision**: Silver reads at most three shapes ([`specs/shapes.md`](../specs/shapes.md)): legacy ADK, OTel GenAI inline, and OTel GenAI by reference (`file_data` URIs stay in place). Other frameworks/gateways normalize via the Collector Port.

## ADR-012: Table-Function Silver Default (`light`) with Optional Span Base *(Amended by `ADR-035`)*
- **Summary**: Default (`light`) publishes explicit-window TVFs over Bronze; `enterprise` (design only) tests an append-only span base.

## ADR-013: Typed Silver Views and `tools` Table *(Amended by `ADR-019`, `ADR-020`, `ADR-023`, `ADR-032`)*
- **Summary**: Established typed Silver views (`model_calls`, `tool_calls`, `events`, `trace_payloads`, `traces`, `outcomes`) and factual `tools` flags; `requests` moved to capacity (`ADR-023`).

## ADR-014: Non-Blocking Tool-Call Counts in Silver; Loop Rules in Gold *(Amended by `ADR-020`)*
- **Summary**: Kept tool-call/repeat counts in Silver and thresholds/pass rules in Gold.

## ADR-015: Standard-First Telemetry Attributes (OTel + `EVAL-P11` + Minimal `bq_eval.*`) *(Amended by `ADR-039`, `ADR-045`)*
- **Decision**: Read OTel (`v1.45+`), OTel GenAI (`v0.1+`), MCP, A2A, and cloud attributes verbatim, keep `EVAL-P11` `outcome.*`, and confine custom keys strictly to `bq_eval.*` ([`specs/attributes.md`](../specs/attributes.md)).

## ADR-016: Turn-Scoped `trace_payloads` Delta Contract *(Amended by `ADR-020`, `ADR-027`, `ADR-045`)*
- **Summary**: One `trace_payloads` row per content-bearing turn splitting `prior_history` from turn deltas.

## ADR-017: In-Cloud Identity Residency & Zero Hot Stores *(Amended by `ADR-021`, `ADR-028`, `ADR-029`, `ADR-031`)*
- **Summary**: Raw identities stay in-cloud; no hot external DBs; `>= 5m` BigQuery floor; out-of-band KMS-HMAC hashes for cross-cloud joins.

## ADR-018: Call-Level Join/Lineage Keys & Operational-vs-Calibration Boundary *(Amended by `ADR-028`, `ADR-032`)*
- **Summary**: Added call join keys; separated operational `events` feedback from Gold SME labels.

## ADR-019: Factual Tool Capabilities, Payload-Bound HITL Approvals & Scoped `capacity_pools` *(Amended by `ADR-028`, `ADR-029`, `ADR-032`)*
- **Summary**: Kept factual flags in `tools`, bound `outcome.approved` via `action_id` + hash, split capacity tables, added `capacity` exports.

## ADR-020: Silver Publishes Counts and Facts Only; Each Add-On Defines Its Own Pass
- **Decision**: Silver holds zero pass/threshold logic (`output_kind`, TTFT, wait sums, `is_settled`, slow flags live in Gold). Completed turn = root OK and not `app_failed`; verified outcome = every trace completed (or closing trace when retries expected).

## ADR-021: Read Windows, 5-Minute Floor and SLA Clocks from Trace Start *(Amended by `ADR-035`, `ADR-037`)*
- **Summary**: Explicit-window reads (`start_time` inside `spans`), Gold snapshots, `>= 5m` floor, SLA clock from trace start.

## ADR-022: Input Table for Non-Span Records, Authority by Table & RFC 8785 Hashes *(Amended by `ADR-034`, `ADR-041`)*
- **Summary**: Isolated `workflow_events` copies (authority by table); `action_args` hashed in Silver via RFC 8785 JCS.

## ADR-023: One-Domain Core; Clouds, Capacity and Governance as Modular Extensions *(Amended by `ADR-028`, `ADR-030`, `ADR-031`)*
- **Summary**: Modular core isolating multi-cloud ([`specs/clouds.md`](../specs/clouds.md)) and capacity ([`specs/capacity.md`](../specs/capacity.md)).

## ADR-024: Long Text by Reference, Completeness Facts, Reference Data & Access *(Amended by `ADR-026`–`ADR-031`, `ADR-045`)*
- **Summary**: Content by reference, per-part `*_read_whole`, tool-flagged `turn_context`, fail-closed `sampling_probability`.

## ADR-025: Six Row Rules *(Amended by `ADR-026`, `ADR-029`, `ADR-032`–`ADR-034`, `ADR-037`, `ADR-045`)*
- **Summary**: Reply text, confidence rollup (`min_model_confidence`), agent attribution, child/`mcp.session.id` fold, turn-prompt delta, root `user.id`.

## ADR-026: Split Open/Restricted Datasets & Single-Pass `spans` *(Amended by `ADR-031`, `ADR-035`, `ADR-038`)*
- **Summary**: Separate `silver_open`/`silver_restricted`; single-pass `SELECT` over `_AllSpans` folding ADK Format 1 `call_llm`+`generate_content`.

## ADR-027: BigLake Hive-Partitioned Shape 3 & Execution-Time RFC 8785 Hashing *(Amended by `ADR-036`, `ADR-038`, `ADR-041`, `ADR-045`)*
- **Summary**: BigLake (`WITH CONNECTION`) + Hive date/hour partitions with static predicates; async uploads; execution-time JCS `bq_eval.args_sha256`.

## ADR-028: `1:N` Gateway `requests`, SCD-2 Governance, Hub Transfer Port & Collector Port *(Amended by `ADR-031`, `ADR-032`, `ADR-046`)*
- **Decision**: Price each `1:N` `requests` attempt before collapsing (`gateway_failover_attempts` vs `caller_retry_count`); add `burst_metrics_1m` + SCD-2 windows; connect non-GCP open rows via `ADR-046` with KMS-HMAC + In-Cloud Judge Port; normalize SDKs via Collector Port.

## ADR-029: Fail-Closed Completeness, Attested OBO, Guardrail Separation & WORM Snapshots *(Amended by `ADR-031`–`ADR-034`, `ADR-037`, `ADR-043`)*
- **Decision**: Fail closed on `sampling_probability = NULL`, rootless mutating traces, and unregistered regulated tools; derive `*_attested` from landing place; bind `tool_name` + args in JCS; enforce SoD/TTL/single-use + `action.committed`; add `guardrail.intervention`, `rejected | denied`, and WORM snapshots.

## ADR-030: Typed Non-LLM Spans, Optimizer Port, Dual-SME MRM & Enterprise Use Cases
- **Decision**: Project `embeddings` -> `model_calls`, retrieval/memory + DB compute -> `tool_calls`, `system_instructions`/`tool_definitions` -> `trace_payloads`, optimizer lineage -> `traces`, `outcome.linked` -> `events`; add Optimizer Export Port, dual-SME adjudication, calibration expiry, PT eval isolation, and slot backpressure.

## ADR-031: Multi-Region Hub, Location Alignment, Multi-Project Security, Bounded `MERGE` & WORM/RTBF *(Amended by `ADR-035`, `ADR-044`, `ADR-046`)*
- **Decision**: Default Hub to `US`/`EU` multi-region (or single region matching Lakehouse + CCI, `ADR-046`) with aligned KMS CMEK; restrict `outcome.subject`, enforce per-BU/tenant access (`ADR-044`, `ADR-047`), require `DATE(start_time)` pruning on `MERGE` + `max_bytes_billed`/slot breakers; export WORM to PII-free GCS Retention-Lock + CMEK with per-subject RTBF DEKs.

## ADR-032: Preventive Port, Two-Speed Registry, `< 5s` Runner & Gateway/FinOps Hardening *(Amended by `ADR-034`, `ADR-039`, `ADR-045`, `ADR-046`)*
- **Decision**: Gateways enforce live writes, DLP, `allowed_models`, `1s/10s` `429` shedding, daytime PT `optimize`, `100 MB` streaming; promote translator to `< 5s` Local/CI Runner (`CI_ONLY`); add SCD-2 `skill_registry`, split `modifies_workspace`/`writes_state`, add Two-Speed registry + OBO + `action.committed -> tool_calls`; mandate `x-client-request-id` `1:N` joins, `trace_owner_app_id`, `state_mode`, `inferred_ambiguous`, 3-pool `FOCUS 1.2`, `burst_metrics_1m`, `allowed_models`.

## ADR-033: `SR 11-7` Stratified Calibration, Stateful Memory, Guardrail FP/FN & Workload Split *(Amended by `ADR-049`)*
- **Decision**: Stratum $Se_h/Sp_h$ Rogan-Gladen + joint CIs + $[0,1]$ clamp; fail-closed `AC2` + cut-point (`ADR-049`); `RL-1 >= 100` floors + SME tie-break; deterministic independent judges (`temp=0`, `seed`, hashes, `zdr_allowed`); expanded expiry; `min_model_confidence`; `memory_*`, `state.transition`, bounded session reconstruction, guardrail FP/FN, MNPI `barrier_domain`, empty-RAG alerts, `shadow_of_trace_id`, `nudge_id`, `outcome_links`, `db.query.job_id`, delayed truth.

## ADR-034: Silver Keeps What It Saw; "Verified" Comes From Provenance
- **Decision**: Silver publishes root `user_id` + `user_id_source`; Gold picks requester when platform spans differ and gates by tier. Writer class (`system_of_record | platform | application`) comes from landing place, deriving `identity_attested`, `args_hash_attested`, `traffic_type_attested`. Control verdicts require platform spans or `workflow_events_platform`.

## ADR-035: Explicit Read Windows; High-Volume Profile Is Design Only
- **Decision**: Published objects are `(from_time, to_time)` TVFs with no stored data (views are thin wrappers); Gold keeps settled windows only; `enterprise` is design-only. Measured: literal/param windows prune through TVFs; Bronze routine auth must be re-applied after `CREATE OR REPLACE`.

## ADR-036: Content Is Required; Calls Without It Are Kept, Not Scored *(Amended by `ADR-042`)*
- **Decision**: Shape routing keys on content; contentless calls stay in text-free objects with `content_missing` (priced/monitored, unscored). Non-GenAI spans stay `'other'`.

## ADR-037: Root, Turn and Clock
- **Decision**: Trace root = earliest app-emitted span (excluding cloud runtime spans); turns have `>= 1` agent/model/tool span; SLA clock starts at earliest stored span; Silver publishes incompleteness facts (`missing_parent_count`, arrival time) and Gold alerts on settled gaps.

## ADR-038: Open Twins Carry No Hash Material *(Amended by `ADR-045`)*
- **Decision**: Argument hashes, approvals, commits, and digests publish in `silver_restricted` only. Both `tool_calls` and `tool_calls_open` expose per-trace `repeat_number`; `tool_calls_open` omits `idempotency_key`, `corpus_digest`, `memory_*`, `devai_*`.

## ADR-039: Bounded Columns, Labels and Column Corrections *(Amended by `ADR-045`)*
- **Decision**: Formula/join/filter keys get typed columns; slice-only attributes ride in `JSON` `labels` (`labels_registry.json`). `model_calls` splits request/response IDs and models; `caller_retry_count` tracks SDK retries; `traces.user_turn_count > 1` marks multi-turn traces.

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
- **Decision**: Ship Silver JSON schemas + `labels_registry.json` (`sql/silver/schema/`): internal `spans` text-free; structured cols `JSON`; child counts default `0`; `traces` token sums `NULL` when `model_call_count = 0`; subject-less bools `NULL`; `embeddings` `content_missing = false`; precedence gateway -> root -> earliest; 5 `*_read_whole` flags; lift `linked_outcome_id`/`outcome_status`/`feedback_reason`/`state_transition_to`; `outcomes.extends_outside_window`.

## ADR-046: Tiered Multi-Cloud Routing (Cross-Cloud Connections, Borderless Lakehouse & Staged Hub Transfer)
- **Decision**: Retire BigQuery Omni spoke SQL; route spokes via 3 modes ([`specs/clouds.md`](../specs/clouds.md)): (1) Direct Cross-Cloud Bronze (`RL-4`–`RL-5`, `P.C.N.T`, `ADR-044`); (2) Zero-Copy Federated `*_open` Iceberg V2 + In-Cloud Judge Port (`RL-1`–`RL-3` regional CCI Hub, `restrictNonCmekServices`); (3) Staged Hub Transfer Port (`STS -> GCS -> LOAD DATA`) for `US`/`EU` Hubs, Azure gaps, and sovereign spokes.

## ADR-047: `M18-0` Span Edge Cases, Event Ties, Hash-Free Open Twins, Outcome Close Order & Entitlements
- **Decision**: Positive-token tool spans keep `span_kind = 'tool_call'` + `is_model_call = true`; zero-token non-convention ops stay `'other'`; same-timestamp `workflow_events` ties break lexically; single-cloud `silver_open` omits `*_hash`; `outcomes` break closes by `system_of_record > platform > application`, earliest `event_time`/`event_id`; `unit_entitlements` holds `(principal_email, business_unit, tenant_id)` + `'__unowned__'`.

## ADR-048: Silver Dataset Layout, Window Constants, V8 JS JCS UDF & Bootstrap Mode *(Amended by `ADR-049`, `M20-0`)*
- **Decision**: Four datasets (`silver_internal`, `silver_ref`, `silver_open`, `silver_restricted`) isolate 2-hop routines; deploy constants (`60m`/`5m`/`30d`) keep `37x` pruning; inline V8 `LANGUAGE js` JCS canonicalizers (`<= 65532` B + SQL `SHA256`) replace Managed Python (`7.8x` slower, no CMEK/Cache; `10,000/10,000` parity + `node:22-slim` CI).

## ADR-049: Gold Requester Precedence, Fail-Closed IRR Gate, Capacity/Gold Datasets & Legacy Retirement (`M19`)
- **Decision**: Gold resolves `COALESCE(platform_user_id, user_id)`, fails closed on spoofed/unattested `RL-1`–`RL-3` (`unbound`/`unregistered` = `RL-1`); `passes_irr_gate` fails closed unless `AC2` (`0.85`/`0.80`/`0.75`), cut-point (`0.85`), and floors (`10`, `100` `RL-1`) pass; capacity tables -> `silver_ref`, `requests`/`burst_metrics_1m` -> `silver_open`, Gold -> `agent_eval` via `bootstrap --mode silver|regional-eval|gold-hub|gold`.

## ADR-050: Tail Alignment, Causal Loop/Empty-RAG Rule-0 Gates & `step_outputs` Exposure
- **Decision**: Align `build_ai_generate_table_judge_sql()` and summary monitoring on loop/empty-RAG/429/escalation `tail_root_cause`; gate `rule0_pass` on repeated-call caps and `silent_empty_rag_count = 0`; expose XML-escaped `step_outputs`.

## ADR-051: Gold Rule-0 Completed-Turn Error Policy, Regulated Upload Delivery & Offline Runner Cache Budget
- **Decision**: `rule0_pass` requires settled `is_turn`, `root_status != 'ERROR'`, `NOT app_failed`, `tool_error_count = 0`, `non_429_err_cnt = 0`, `NOT orphaned_activity_alert` (`HTTP_429` tail vs. `MODEL_ERR`); `regulated_worm` `AsyncReferenceUploadHook` adds retries, `on_write_error`, non-daemon worker, idempotent writes, fail-closed `flush()`/`close()`; `< 5s` Local/CI runner uses content-addressed disk caches (`BQ_EVAL_RUNNER_CACHE_DIR`).

## ADR-052: Paved-Road `presets/` vs. Full Use Cases (`examples/`) & Open Ports
- **Decision**: Separate reusable version-pinned Bronze configs (`presets/{agents,gateways,events}/`, gated on recorded traces) from full use cases (`examples/`). Non-standard systems target open Bronze Trace and 20-column `workflow_events` Ports directly.

## ADR-053: Consolidate Target Use Cases (`UC1`–`UC11` -> `UC1`–`UC8`) Preserving 100% Feature Coverage
- **Decision**: Consolidate [`specs/use-cases.md`](../specs/use-cases.md) to 8 UCs (`UC1`–`UC7` workloads + `UC8` platform) keeping 100% of `F01`–`F34` and existing fixture IDs unchanged.

## ADR-054: Region-to-Hub Gold Hand-Off, Single Outcome Roll-Up & Summary Body *(Amended by `ADR-055`–`ADR-058`, `ADR-065`, `ADR-066`)*
- **Context**: Live, staged, and Hub summary/CPVO queries previously duplicated SQL across three files and mixed restricted `tenant_id` / raw judge `reasoning_trace` fields with Hub-bound metrics.
- **Decision**: Publish tenant-free `gold_handoff_*` tables + `v_eval_verdicts_text_free` beside 2-hop `v_staged_*` views; render live, staged, and Hub outcome roll-ups and calibrated summaries from single shared SQL templates (`outcome_rollup.sql`, `calibrated_summary.sql`); block restricted refs, `tenant_id`, and direct `eval_results` reads in `gold-hub`.
- **Alternatives rejected**: Maintaining hand-synced regional/Hub SQL copies (caused verified-outcome and cost drift); reading `silver_restricted` from Hub views (violates residency).
- **Consequences**: One summary body guarantees 37-column live/staged/Hub parity; template variant rendering becomes mandatory in both deploy and offline runner pipelines.

## ADR-055: Dedicated Hand-Off Dataset, Unit-Safe Staging, Exact-Column Schemas & Hub Transfer Port *(Amended by `ADR-056`–`ADR-058`, `ADR-061`)*
- **Context**: Placing hand-off tables inside `agent_eval` blurred IAM boundaries with regional raw tables, and column drift between DDL, staging `INSERT`s, and transfer scripts could fail silently at runtime.
- **Decision**: Isolate text-free Hub inputs inside `agent_eval_handoff`, drop regional raw tables from `--mode gold-hub`, add 2-hop `caller_entitlements()` + fail-closed staging completeness guards, pin exact `(name, type, mode)` hand-off JSON schemas (`sql/gold/schema/`), and ship `bq-eval transfer-handoff` (same-location SQL, Mode-3 GCS Parquet bridge, offline adapter).
- **Alternatives rejected**: Column-less `INSERT INTO ... SELECT *` (breaks on column reorder) and `ALTER TABLE` schema migrations on hand-off tables (drifts from Terraform/JSON contracts).
- **Consequences**: Every schema edit must update JSON, DDL, staging `INSERT`, and transfer together; offline bootstrap validation rejects any single-side drift before BigQuery deployment.

## ADR-056: Watermark Transfer, Per-Region Hub Keys, Single Staging SA, Standalone Hub Closure & Outward Contracts *(Amended by `ADR-057`, `ADR-058`, `ADR-061`)*
- **Context**: Per-BU staging SAs deadlocked cross-BU outcomes, fixed-window transfers dropped late-arriving traces and outcome merges, standalone `--mode gold-hub` required regional stand-ins, and outward consumers lacked pinned column schemas.
- **Decision**: Run `refresh_gold_restricted_staging` as one regional all-unit SA (2-hop `v_staged_*` views enforce BU/tenant isolation) logging `gold_handoff_staging_runs` + `gold_handoff_tombstones` into `v_hub_handoff_health`; transfer `18` scalar tables + `gold_handoff_batches` (`19` schemas) via watermark template (`gold_hub_transfer.sql.tpl`) with `0` stand-ins in empty-project `gold-hub`; unify deploy/runner order in `SQL_MANIFEST` + `DeploySettings`; pin outward view schemas, packaged `bq-eval sme-kit`, `BigQueryEvalBackend` CLI, and `sql_file_sha256` receipts.
- **Alternatives rejected**: Per-BU staging service accounts (deadlocked cross-BU outcomes whenever two BUs shared an outcome); fixed-window transfers without watermarks (silently dropped `> 2h` late arrivals and merges); re-transferring full look-back windows on every run (high slot cost); keeping `scripts/blind_sme_kit.py` outside the wheel (breaks packaged installs).
- **Consequences**: Proven live across two GCP projects on `3a1f689` (`0` stand-ins, `37`-col parity); requires single-template execution and complete per-region keys across every Hub FinOps/cost view (`ADR-057`, `ADR-058`).

## ADR-057: Complete Per-Region Hub Isolation, Single Executed Transfer Template, Gold SQL Reorganization & Honest Receipts *(Amended by `ADR-058`)*
- **Context**: The 2026-12-01 architecture code review found `12` Hub cost/FinOps/monitoring views still pooling multi-region rows when two regions share an `apphub_application_id`, a duplicated Python transfer copy in `handoff_adapter.py`, flat `sql/core/` + `sql/finops/` folders with unenforced `SqlManifestEntry.side`, a compacted single-line `eval_gates.sql`, `4` unused tables + `4` dead example views, and `sql_file_sha256` omitting `.tpl` files.
- **Decision**: Add `source_region` across all `12` remaining Hub views (all `26` non-pricing Hub views and all outward JSON schemas now key on `source_region`), execute `gold_hub_transfer.sql.tpl` directly in `handoff_adapter.py` via shared `handoff_template.py`, reorganize `23` Gold `.sql` files under `sql/gold/{shared,regional,hub,outward}/`, rewrite `eval_gates.sql` cleanly under `32,768 B`, delete `4` unused tables + `4` dead example views, include `sql/**/*.tpl` in receipt hashes, mark `m20_silver_gold_live_receipt.json` honestly as `"sql_changed_since_live_capture": true` (`3a1f689`), and add [`design/operations.md`](operations.md).
- **Alternatives rejected**: Leaving `handoff_adapter.py` as a Python mirror of `.tpl` (guaranteed drift); keeping `v_gold_worm_snapshot_candidates` / `v_optimizer_gold_export` inside `eval_gates.sql` (mixed outward contracts with internal gates); prefixing `apphub_application_id` with `region:` in `v1.1` chargeback rows (short-lived workaround replaced by `v1.2` in `ADR-058`); regenerating historical live receipt hashes offline (dishonest provenance).
- **Consequences**: Two-region shared-`apphub_application_id` tests verify zero cross-region pooling across all `26` non-pricing Hub views and single-template execution; live BigQuery re-proof remains explicitly pending until the next two-project apply/dry-run.
