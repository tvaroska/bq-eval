---
type: atom
up: "layers.md"
tags: [bq-eval, silver, capacity, extension]
---

# Extension: capacity and governance

> How custom-proxy `requests`, 3-pool `FOCUS 1.2` chargeback, and scoped model governance are built alongside [Silver](silver.md) without bloating the core or breaking `ADR-001` repository separation. Contract: [specs/capacity.md](../specs/capacity.md).

## Custom Proxy Bronze Contract, `requests` view & `1:N` failover reconciliation

`requests` is an open-safe SQL table function (`silver_open.requests(from_time, to_time)` with thin `v_requests_24h` wrapper and zero `*_open` twin, `ADR-049`, or bounded incremental partitioned table in `enterprise` mode) over central LLM gateway or model-server request logs (`_AllLogs` `inference_request` on GCP, S3 Parquet/Iceberg proxy logs on AWS), emitting one row per upstream attempt keyed by **`(x-client-request-id, span_id, attempt_index)`**:

- **Mandatory correlation & caller ownership:** Because frameworks omit `gen_ai.response.id` and failed `429` legs have none, the gateway propagates `x-client-request-id` + `traceparent` (`trace_id`, `span_id`) across every attempt and stamps caller/desk `trace_owner_app_id` (taking precedence over the proxy's own root service name).
- **Option A / Option B neutrality (`state_mode`):** Carries `state_mode` (`stateless_chat | stateful_cmek_platform | stateful_cmek_gateway | zdr_stateless`) so thin stateless proxies (Option A) and dual-lane stateful `/interactions` proxies (Option B) emit identical Silver/Gold and `FOCUS 1.2` chargeback records.
- **Price per attempt, then collapse:** Gold prices **each `requests` attempt individually** (using its actual `serving_tier`, `upstream_endpoint_location`, `>200K` cliffs keyed on `input_tokens + cache_read_tokens`, weighted burndown units `1x/0.1x/4x` vs. `2x/0.2x/7.5x`, and `5m`/`1h` cache splits) and collapses to one summary per `(x-client-request-id, span_id)` before joining `model_calls`. `gateway_failover_attempts` stays strictly separated from illegal SDK `caller_retry_count` storms (`attempts > 1`).
- **Honest 3P `inferred_ambiguous` tiering:** When `emits_traffic_type = false` on a third-party server where shared pools can spill downstream without signaling it, `requests` emits `tier_source = 'inferred_ambiguous'` (never falsely claiming deterministic `'inferred'`), leaving aggregate 3P PT-vs-PayGo split to Cloud Billing reconciliation.

## Scoped SCD-2 governance & 3-pool `FOCUS 1.2` reconciliation

`capacity_pools`, `capacity_allocations`, and `allowed_models` live in `silver_ref` (`ADR-049`, alongside `burst_metrics_1m` in `silver_open`) and enforce mandatory SCD-2 `(effective_from, effective_to)` windows joined at `call.start_time`:

- **`capacity_pools` & merged FCFS `order_id` attribution:** Maps individual commercial `order_id`s (`renewal_type = FIXED_TERM | AUTO_RENEW`, `expiry_date`, `committed_units`, `unit_rate`, `min_cache_tokens`, `supports_priority_paygo`, `emits_traffic_type`) to their shared FCFS `runtime_pool_id`. Gold attributes merged-pool usage **pro-rata by `committed_units`** (or explicit priority policy) so expiring fixed-term renewal exposure stays isolated from auto-renew orders.
- **3-pool spillover & Cloud Billing invoice reconciliation (`ADR-077`):** Splits spend explicitly across (1) **Base PT** (active-hours funded share, off-peak backfill credit, unallocated idle pool), (2) **`1.8x` Priority PayGo spillover**, and (3) **Standard/Flex PayGo** (`v_focus_three_pool_hourly_chargeback`), and reconciles modeled Gold totals on the Hub against normalized Cloud Billing `FOCUS 1.2` export rows (`agent_eval.cloud_billing_focus_export`, synced via natural-grain `MERGE` from `build_focus_billing_sync_sql` in `bq_eval/finops/engine/billing_reconciliation.py`). `v_focus_billing_reconciliation` surfaces daily `(source_region, billing_date, apphub_application_id)` deltas (`<= 2.0%` `RECONCILED` vs. `DRIFT_ALERT`, `NO_BILLING_DATA`, `UNPRICED_MODELED_SPEND`, `UNMODELED_BILLING_SPEND`), breaks out `Tax` separately (`focus_tax_usd`) and flags unmapped `workload_id IS NULL` subscription/PT rows as `__unmapped_subscription__` (`UNMAPPED_SUBSCRIPTION_SPEND`); `v_focus_billing_region_summary` rolls mapped and unmapped subscription spend together at `(source_region, billing_date)` so region-level PT commitments reconcile against total modeled 3-pool spend.
- **Extended `allowed_models` & sanitized LOB lifecycle export:** Scoped by `(provider, model, region, environment, business_unit, risk_tier, app_id)` with `is_allowed`, `invokable_status` (`active | drain | circuit_broken`), `zdr_allowed`, `lifecycle_tier`, `eol_date`, `deprecation_notice_days`, `migration_target_model`, and `min_cache_tokens`. Publishes a sanitized LOB lifecycle export (zero raw project/order IDs).

## Sub-minute `burst_metrics_1m` & bidirectional `bq-eval` <-> `capacity` contract

Sub-minute weighted burndown (`1s`/`10s` for 1P; `30s`/`60s` for 3P), involuntary vs. burst spillover counters, and `~2 ms` live `429` shedding run inside the **Preventive Request-Path Enforcement Port** (gateway/collector), writing the fixed `burst_metrics_1m` BigQuery rollup schema (`minute_utc`, `runtime_pool_id`, `trace_owner_app_id`, `risk_tier`, `window_sec`, `weighted_burndown_units`, `committed_capacity_units`, `peak_burst_ratio`, `pt/priority/standard/involuntary_spillover_requests`, `http_429_count`, `gateway_failover_count`, `caller_retry_count`).

Per `ADR-001`, `bq-eval` never actuates live shedding: it exports hourly `FOCUS 1.2` chargeback + `burst_metrics_1m` + `RL-1`..`RL-5` risk tiers to `capacity`, which computes Newsvendor PT sizing and gateway admission policies.

## Capacity export `1.3`: one reservation, several regions (`ADR-059`)

`bq-eval capacity-export` loads typed rows and calls `build_capacity_export` in `bq_eval/finops/engine/regional_capacity_export.py`. The command module (`bq_eval/cli/capacity_cmd.py`) parses arguments, runs the queries and prints; it holds no arithmetic. Inputs and envelope are `CapacityExportInputs` and `CapacityExportEnvelope` in `bq_eval/finops/contract/capacity_export.py`.

1. **Shares.** `reservation_shares` returns exact fractions that add up to one: funded weight over the total; when no region is funded, demand over the total; with no demand, equal parts. Funded weight is the sum of the positive governance `funded_gsus` of the region's registered applications that have demand in the window.
2. **Slices.** `split_reservation_by_region` applies the same shares to the bill, the token capacity and the units. Units are whole: largest remainder first, a tie to the region that sorts first.
3. **Chargeback.** Each region runs the three-pool allocator against its own slice only. An application without a governance figure gets an equal part of the region's slice (slice divided by registered applications) for the overflow rule.
4. **Reported figure.** `combine_regional_chargebacks` reports the input `reserved_pt_fixed_cost_usd` and measures `reconciliation_drift_usd` against it, so a region charged more or less than its slice shows up as drift.
5. **Sizing requests and markers.** A region gets a `residual_schedule_requests` entry for its units when it has demand on the export's model and at least one whole unit. Otherwise it gets a `regions_without_schedule_request` marker with `reason` (`OTHER_MODEL` or `NO_PROVISIONED_UNITS`), its units and its highest-burndown model. The envelope refuses a region with chargeback rows and neither. The marker key is left out of the JSON when empty, so a single-region export differs from `1.2` only in the version line. A model named with `--model` that no region uses still fails.
6. **Region label.** Burst rows read from the regional `burst_metrics_1m` carry no region and take the export's region; rows read from `gold_handoff_burst_metrics_1m` carry `source_region`. An export of several regions refuses a row without a region.
7. **Cost centre.** Candidates are `declared` (workload thresholds or a corpus) and `business_unit` (the lifecycle view). The order is: declared for the region, declared without a region, business unit for the region, business unit without a region, `UNASSIGNED`.

`test_regional_parts_add_up_to_the_reservation` in `tests/test_capacity_regional_split.py` holds the rule that the regional parts add up to the reservation, for 6 named and 60 generated sets of regions. Sibling `capacity` reads versions `1.0` to `1.3`; `capacity collect --bq-eval-export <file>` takes one region's request as the scenario's schedule request, and `--bq-eval-region` names the region when the file holds several. Measured on the offline runner; the export has not run against BigQuery since the change.
