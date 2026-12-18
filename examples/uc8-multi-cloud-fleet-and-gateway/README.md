# Example: Use Case 8 — Multi-Cloud Fleet Governance & Central LLM Gateway

> End-to-end documentation blueprint composing [Use Case 8](../../specs/use-cases/multi-cloud-fleet-and-gateway.md) across centralized `100%`-mediated inference (`200+` AWS, GCP, and on-premises apps + `100M+` bulk `embeddings`), [clouds.md](../../specs/clouds.md) Hub-and-spoke federation (`Mode 1–3`, Borderless Iceberg V2, `In-Cloud Judge Port`), Two-Speed Dual-Registry dark-agent reconciliation, MNPI `barrier_domain` & `allowed_models`, Option A/B neutral `state_mode`, and 3-pool `FOCUS 1.2` billing + [capacity.md](../../specs/capacity.md) exports. **Status:** documentation walkthrough only (no runnable gateway proxy or multi-cloud sync code ships inside this folder).

## 1. Topology & Flow

- **Hub-and-spoke custody:** Raw prompts and direct user PII stay inside the cloud/perimeter where they landed (`US`/`EU` multi-region Hub default; `Mode 2` Borderless Iceberg V2 + `In-Cloud Judge Port` or `Mode 3` Hub Transfer Port + mTLS On-Prem Collector; ZDR traffic `store = false` stays text-free and unscored).
- **Gateway vs. `bq-eval` vs. `capacity` boundary (`ADR-001`):** Gateways enforce `< 1m` admission, `allowed_models`, DLP, `100 MB` streaming, and `~2 ms` `429` shedding; `bq-eval` audits attested metadata, 3-pool `FOCUS 1.2` pro-rata chargeback, and exports `burst_metrics_1m`; `capacity` optimizes sizing/shedding rules.

```mermaid
flowchart LR
  Apps["200+ Apps (AWS / GCP / On-Prem + Bulk Embeddings)"] --> Gw["Central Gateway Port (1:N requests, OBO, DLP, 429 shedding)"]
  Gw -->|"Mode 1–3 / Iceberg V2 / KMS-HMAC"| Hub["Hub Silver (silver_open + silver_restricted + capacity extension)"]
  Reg["Two-Speed Dual-Registry Port (app_registry, allowed_models, capacity_*)"] --> Hub
  Hub --> Gold["Gold Fleet & FinOps (v_inference_request_reconciliation, v_app_risk_governance, v_focus_three_pool_hourly_chargeback, v_lob_model_lifecycle_export)"]
```

## 2. Bronze Configuration (`presets/` & Open Ports)

| Surface | Target Reference | Required Configuration & Attributes |
|---|---|---|
| Gateway & proxy | [`litellm-otel`](../../presets/gateways/README.md), [`custom-gateway-collector`](../../presets/gateways/README.md) ([capacity.md](../../specs/capacity.md)) | Route gateway OTLP to the dedicated platform trace project (`source_class = 'platform'`); stamp `x-client-request-id`, `traceparent`, `bq_eval.caller_app_id` (`trace_owner_app_id`), `attempt_index`, `bq_eval.serving_tier`, `tier_source` (`server \| inferred \| inferred_ambiguous`), `bq_eval.state_mode`, `bq_eval.runtime_lane`, `bq_eval.upstream_endpoint_location`, and `burst_metrics_1m`. |
| Non-GCP spokes & on-prem | Multi-cloud Ports ([clouds.md](../../specs/clouds.md)) | In-VPC Silver on AWS/Azure (`ADR-041` parity), KMS-HMAC `hmac_key_version`, `In-Cloud Judge Port`, and mTLS On-Prem Collector relay stamping `(spoke_id, transfer_watermark_utc, batch_id)`. |
| Dual-Registry & `allowed_models` | SCD-2 reference tables ([silver.md](../../specs/silver.md), [layers.md](../../specs/layers.md)) | Populate `app_registry` (`risk_tier`, `payload_profile`, `barrier_domain`, `runtime_lane`), `capacity_pools` (`FIXED_TERM`/`AUTO_RENEW` `order_id` -> `runtime_pool_id`), `capacity_allocations`, and scoped `allowed_models` (`zdr_allowed`, `lifecycle_tier`, `eol_date`, `migration_target_model`). |

## 3. Silver Tables Read

- [`sql/silver/capacity/requests.sql`](../../sql/silver/capacity/requests.sql) & [`tables.sql`](../../sql/silver/capacity/tables.sql): projects `1:N` gateway `requests` attempts (`5m`/`1h` cache splits), `burst_metrics_1m`, `capacity_pools`, `capacity_allocations`, and `allowed_models`.
- [`sql/silver/traces.sql`](../../sql/silver/traces.sql), [`spans.sql`](../../sql/silver/spans.sql), [`trace_payloads.sql`](../../sql/silver/trace_payloads.sql), & [`model_calls.sql`](../../sql/silver/model_calls.sql): projects `embeddings` (`spans.sql`/`traces.sql`/`trace_payloads.sql` explicit handling and `operation_name` in `model_calls.sql`) alongside `chat`/`generate_content`, plus `barrier_domain`, `runtime_lane`, and `state_mode`.

## 4. Gold Add-On Pipeline & Key Checks

- **Gateway `1:N` reconciliation ([`cost_views.sql`](../../sql/gold/regional/cost_views.sql), [`request_reconciliation.sql`](../../sql/gold/regional/request_reconciliation.sql), [`finops_monitoring.sql`](../../sql/gold/hub/finops_monitoring.sql)):** `gold_call_costs` prices each upstream `requests` attempt before aggregating; `v_inference_request_reconciliation` separates gateway failovers from `caller_retry_count` and surfaces honest 3P `inferred_ambiguous` tiering.
- **3-pool `FOCUS 1.2`, lifecycle & SLOs ([`finops_monitoring.sql`](../../sql/gold/hub/finops_monitoring.sql), [`hub_capacity_and_governance.sql`](../../sql/gold/outward/hub_capacity_and_governance.sql), [`chargeback_three_pool.py`](../../bq_eval/finops/engine/chargeback_three_pool.py)):** `v_app_risk_governance` enforces `allowed_models` & `short_term_ga` PT blocks; `v_focus_three_pool_hourly_chargeback` attributes pro-rata `FIXED_TERM`/`AUTO_RENEW` pool shares; `v_live_slo_and_429_breaches` and sanitized `v_lob_model_lifecycle_export` track throttles and model EOLs.

## 5. Current Implementation Status vs. Target Walkthrough

| Layer | Implemented in `bq-eval` Today | Missing / Pending Before End-to-End Execution |
|---|---|---|
| **Bronze / Fixtures** | `22` Silver schemas; synthetic gateway/capacity/allowed-models fixtures ([`manifest.json`](../../tests/fixtures/silver/manifest.json), all `SYNTHETIC_UNTIL_RECORDED`) | Runnable `presets/gateways/` configs (`litellm-otel`, `custom-gateway-collector` both `Pending live recording`); `100 MB` streaming + inline DLP gateway traces; `100M+` bulk `embeddings` saturation fixtures |
| **Silver / Gold** | Single-cloud GCP FinOps/gateway Gold SQL (`v_inference_request_reconciliation`, `v_app_risk_governance`, `v_focus_three_pool_hourly_chargeback`, `v_hub_three_pool_cost_per_verified_outcome`, `v_live_slo_and_429_breaches`, `v_lob_model_lifecycle_export`), Hub Cloud Billing `FOCUS 1.2` reconciliation (`v_focus_billing_reconciliation` incl. `workload_id = NULL` -> `__unmapped_subscription__`, `ADR-077`), and offline `enterprise` Silver builders (`enterprise_silver.py`, `ADR-081`) + Mode 1–3 SQL builders (`multicloud_port.py`) | **Live non-GCP spoke execution (`ADR-046` Modes 1–3) & live Cloud Billing feed remain unprobed:** live AWS/Azure Iceberg V2 `requests`, Spark/Trino JCS conformance, `In-Cloud Judge Port`, mTLS On-Prem Relay, KMS-HMAC, Two-Speed Dual-Registry sync, `remote_fragment_pending`, per-cloud $Se/Sp$; Gold SQL for MNPI `barrier_domain`, Pre-GA lane enforcement, dark-agent `eval_results` reconciliation, sibling non-LLM table, multi-PiB `enterprise` live soak, and timezone-aware PT hours (`finops_monitoring.sql` checks UTC `13..23`) |
| **Live Calibration** | `region_hub_live_receipt.json` (2026-12-18 US & EU two-project BigQuery proofs, `32/32` Hub views, `0` leaks, plus live `terraform apply`/`destroy` `54/54`), `m16_live_cloud_proof.json`, and historical `m20` receipt | Multi-project org VPC-SC perimeters, live Cloud KMS CMEK, live Cloud Billing export feed, non-GCP spoke proofs, and blind SME calibration sheets (`0` collected) |
