"""CLI handler for `bq-eval capacity-export` (typed v1.2 FOCUS, governance & lifecycle export)."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, timedelta
from pathlib import Path
from typing import cast

from bq_eval.core.engine.ports import BigQueryEvalBackend, QueryRunner
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.demo.contract.results import ScenarioCorpusBundle
from bq_eval.demo.pipeline import (
    CorpusChoice,
    build_golden_4app_bundle,
    build_retail_2app_bundle,
    load_m2_live_bundle,
    load_scenario_bundle,
)
from bq_eval.deploy.engine.bq_client import bq_cli_query_runner
from bq_eval.finops.contract.capacity_export import (
    CAPACITY_EXPORT_SCHEMA_VERSION,
    AppRiskGovernanceRow,
    BurstMetric1mRow,
    CapacityExportEnvelopeV1_2,
    LobModelLifecycleRow,
)
from bq_eval.finops.contract.chargeback import ThreePoolChargebackSummary, ThreePoolFocusRow
from bq_eval.finops.contract.results import HourlyBurndownExportRow
from bq_eval.finops.engine.capacity_export import hourly_burndown_rows
from bq_eval.finops.engine.chargeback_three_pool import (
    TrafficLane,
    allocate_focus_three_pool_hourly_chargeback,
    build_regional_capacity_residual_schedule_requests,
    contiguous_utc_hours,
    parse_utc_hour,
    traffic_lane_for_finops_type,
)
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.eval_adapter import (
    OfflineEvalBackend,
    open_silver_gold_runner,
    populate_runner_from_spans,
)

_BURST_SELECT_COLS = (
    "minute_utc, runtime_pool_id, trace_owner_app_id, risk_tier, window_sec, "
    "weighted_burndown_units, committed_capacity_units, peak_burst_ratio, "
    "pt_requests, priority_spillover_requests, standard_spillover_requests, "
    "involuntary_spillover_requests, http_429_count, gateway_failover_count, caller_retry_count"
)
_DEFAULT_WAREHOUSE_HOURLY_TOKENS_PER_GSU = 1_800_000.0
_DEFAULT_WAREHOUSE_FIXED_COST_PER_GSU_HOUR_USD = 2.50


def register_capacity_export_subparser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """Attach the `capacity-export` subcommand to the root `bq-eval` CLI parser."""
    cap_p = sub.add_parser(
        "capacity-export",
        help="Emit typed v1.2 3-pool FOCUS 1.2 chargeback, governance, lifecycle, and per-region schedule JSON.",
    )
    cap_p.add_argument(
        "--corpus",
        choices=("m2-live", "golden-4app", "retail-2app"),
        default="m2-live",
        help="Built-in offline scenario corpus when --project-id is omitted (default: m2-live).",
    )
    cap_p.add_argument(
        "--scenario-file",
        type=Path,
        default=None,
        help="Optional path to a custom ScenarioCorpusBundle JSON file (offline mode).",
    )
    cap_p.add_argument(
        "--project-id",
        default=None,
        help="Optional GCP Project ID to query live/staged BigQuery views via BigQueryEvalBackend.",
    )
    cap_p.add_argument(
        "--dataset-id",
        default="agent_eval",
        help="Gold BigQuery dataset ID when --project-id is set (default: agent_eval).",
    )
    cap_p.add_argument(
        "--silver-open-dataset",
        default="silver_open",
        help="Silver open dataset ID for burst_metrics_1m when --project-id is set (default: silver_open).",
    )
    cap_p.add_argument(
        "--gold-handoff-dataset",
        default=None,
        help="Optional Gold Hub hand-off dataset to read burst metrics from gold_handoff_burst_metrics_1m.",
    )
    cap_p.add_argument(
        "--prefer-staged",
        action="store_true",
        help="Read v_staged_capacity_hourly_burndown_export instead of live burndown in BigQuery mode.",
    )
    cap_p.add_argument(
        "--model",
        default=None,
        help="Model name for the residual schedule payload (defaults to highest-burndown model).",
    )
    cap_p.add_argument(
        "--provisioned-gsus",
        type=int,
        default=4,
        help="Provisioned GSU count for the residual schedule request (default: 4).",
    )
    cap_p.add_argument(
        "--reserved-fixed-cost-usd",
        type=float,
        default=None,
        help="Optional fixed reserved PT cost override in USD.",
    )
    cap_p.add_argument(
        "--reserved-pt-capacity-tokens",
        type=float,
        default=None,
        help="Optional total reserved PT burndown tokens over the export window (warehouse mode).",
    )
    cap_p.add_argument(
        "--safety-headroom",
        type=float,
        default=0.85,
        help="Maximum utilization ratio for off-peak scavenging (0.1 < r <= 1.0, default: 0.85).",
    )
    cap_p.add_argument(
        "--max-hours",
        type=int,
        default=168,
        help="Maximum contiguous UTC hours permitted in one export window (default: 168).",
    )


def _load_corpus_bundle(corpus: CorpusChoice, scenario_file: Path | None) -> ScenarioCorpusBundle:
    if scenario_file is not None:
        return load_scenario_bundle(scenario_file)
    if corpus == "retail-2app":
        return build_retail_2app_bundle()
    if corpus == "golden-4app":
        return build_golden_4app_bundle()
    if corpus == "m2-live":
        return load_m2_live_bundle()
    raise ValueError(
        f"Unsupported corpus '{corpus}'. Expected m2-live, golden-4app, or retail-2app."
    )


def _query_governance_and_lifecycle_offline(
    bundle: ScenarioCorpusBundle,
) -> tuple[
    Sequence[Mapping[str, object]],
    Sequence[Mapping[str, object]],
    Sequence[Mapping[str, object]],
]:
    max_end = max(s.end_time.astimezone(UTC) for s in bundle.spans)
    now_dt = max_end + timedelta(minutes=10)
    cfg = RunnerConfig(
        current_date_utc=now_dt.strftime("%Y-%m-%d"),
        current_timestamp_utc=now_dt.isoformat(),
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        populate_runner_from_spans(runner, bundle.spans)
        burst = runner.query(
            f"SELECT 'local' AS source_region, {_BURST_SELECT_COLS} FROM `silver_open.burst_metrics_1m` "  # noqa: S608
            "ORDER BY minute_utc, runtime_pool_id"
        ).rows
        gov = runner.query(
            "SELECT * FROM `agent_eval.v_app_risk_governance` ORDER BY source_region, apphub_application_id"
        ).rows
        lob = runner.query(
            "SELECT * FROM `agent_eval.v_lob_model_lifecycle_export` "
            "ORDER BY source_region, business_unit, apphub_application_id, model_name"
        ).rows
    return burst, gov, lob


def _query_governance_and_lifecycle_warehouse(
    backend: BigQueryEvalBackend,
    *,
    silver_open_dataset: str,
    gold_handoff_dataset: str | None,
) -> tuple[
    Sequence[Mapping[str, object]],
    Sequence[Mapping[str, object]],
    Sequence[Mapping[str, object]],
    dict[tuple[str, str], str],
    dict[str, str],
]:
    p = backend.project_id
    d = backend.dataset_id
    if gold_handoff_dataset:
        ho = validate_sql_identifier(gold_handoff_dataset, "gold_handoff_dataset")
        burst_rel = f"`{p}.{ho}.gold_handoff_burst_metrics_1m`"
        burst_sql = (
            f"SELECT source_region, {_BURST_SELECT_COLS} FROM {burst_rel} "  # noqa: S608
            "ORDER BY source_region, minute_utc, runtime_pool_id"
        )
        threshold_sql = (
            f"SELECT source_region, apphub_application_id, cost_center "  # noqa: S608
            f"FROM `{p}.{ho}.gold_handoff_workload_thresholds` WHERE cost_center IS NOT NULL"
        )
    else:
        so = validate_sql_identifier(silver_open_dataset, "silver_open_dataset")
        burst_rel = f"`{p}.{so}.burst_metrics_1m`"
        burst_sql = (
            f"SELECT {_BURST_SELECT_COLS} FROM {burst_rel} ORDER BY minute_utc, runtime_pool_id"  # noqa: S608
        )
        threshold_sql = (
            f"SELECT apphub_application_id, cost_center FROM `{p}.{d}.workload_thresholds` "  # noqa: S608
            "WHERE cost_center IS NOT NULL"
        )
    burst = backend.run_query(burst_sql)
    gov = backend.run_query(
        f"SELECT * FROM `{p}.{d}.v_app_risk_governance` ORDER BY source_region, apphub_application_id"  # noqa: S608
    )
    lob = backend.run_query(
        f"SELECT * FROM `{p}.{d}.v_lob_model_lifecycle_export` "  # noqa: S608
        "ORDER BY source_region, business_unit, apphub_application_id, model_name"
    )
    threshold_rows = backend.run_query(threshold_sql)
    regional_threshold_cc: dict[tuple[str, str], str] = {}
    default_threshold_cc: dict[str, str] = {}
    for r in threshold_rows:
        app_id = str(r.get("apphub_application_id") or "")
        cc = str(r.get("cost_center") or "")
        if not app_id or not cc:
            continue
        default_threshold_cc[app_id] = cc
        region = str(r.get("source_region") or "")
        if region:
            regional_threshold_cc[(region, app_id)] = cc
    return burst, gov, lob, regional_threshold_cc, default_threshold_cc


def _funded_gsus_by_app_for_region(
    gov_rows: Sequence[Mapping[str, object]],
    region: str,
    registered_apps: set[str],
    provisioned_gsus: int,
) -> dict[str, float]:
    gov_funded: dict[str, float] = {}
    for row in gov_rows:
        if str(row.get("source_region") or "local") != region:
            continue
        raw_app = str(row.get("apphub_application_id") or "")
        raw_funded = row.get("funded_gsus")
        if raw_app and raw_funded is not None:
            val = float(str(raw_funded))
            if val > 0.0:
                gov_funded[raw_app] = val
    per_app_gsus = float(provisioned_gsus) / len(registered_apps) if registered_apps else 0.0
    return {app_id: gov_funded.get(app_id, per_app_gsus) for app_id in sorted(registered_apps)}


def _merge_regional_chargebacks(
    summaries: Sequence[ThreePoolChargebackSummary],
) -> ThreePoolChargebackSummary:
    all_rows: list[ThreePoolFocusRow] = []
    for summary in summaries:
        all_rows.extend(summary.rows)
    fixed_total = sum(s.reserved_pt_fixed_cost_usd for s in summaries)
    paygo_total = sum(s.total_paygo_spillover_usd for s in summaries)
    allocated_total = sum(s.total_allocated_usd for s in summaries)
    return ThreePoolChargebackSummary(
        rows=tuple(all_rows),
        reserved_pt_fixed_cost_usd=fixed_total,
        total_paygo_spillover_usd=paygo_total,
        total_allocated_usd=allocated_total,
        reconciliation_drift_usd=abs(allocated_total - (fixed_total + paygo_total)),
        prod_total_usd=sum(s.prod_total_usd for s in summaries),
        eval_total_usd=sum(s.eval_total_usd for s in summaries),
        optimize_total_usd=sum(s.optimize_total_usd for s in summaries),
        platform_idle_usd=sum(s.platform_idle_usd for s in summaries),
    )


def _assemble_envelope(  # noqa: PLR0913
    *,
    corpus_id: str,
    hourly_rows: Sequence[HourlyBurndownExportRow],
    burst_rows: Sequence[Mapping[str, object]],
    gov_rows: Sequence[Mapping[str, object]],
    lob_rows: Sequence[Mapping[str, object]],
    app_cost_centers: Mapping[str, str],
    regional_cost_centers: Mapping[tuple[str, str], str] | None = None,
    model: str | None,
    provisioned_gsus: int,
    reserved_fixed_cost_usd: float,
    reserved_pt_capacity_tokens: float,
    safety_headroom: float,
    max_hours: int,
) -> CapacityExportEnvelopeV1_2:
    if not hourly_rows:
        raise ValueError("Selected source produced no hourly burndown rows.")

    grid = contiguous_utc_hours(
        [r.timestamp or r.usage_hour for r in hourly_rows],
        max_hours=max_hours,
    )
    hour_index = {h: idx for idx, h in enumerate(grid)}
    demand_by_region: dict[str, dict[tuple[str, TrafficLane], list[float]]] = {}
    registered_by_region: dict[str, set[str]] = {}
    model_totals: dict[str, float] = {}
    for row in hourly_rows:
        h_dt = parse_utc_hour(row.timestamp or row.usage_hour)
        idx = hour_index.get(h_dt)
        if idx is None:
            continue
        lane = traffic_lane_for_finops_type(row.finops_traffic_type)
        reg_demand = demand_by_region.setdefault(row.source_region, {})
        series = reg_demand.setdefault((row.apphub_application_id, lane), [0.0] * len(grid))
        series[idx] += row.weighted_burndown_tokens
        if row.model_name and row.model_name != "none":
            model_totals[row.model_name] = (
                model_totals.get(row.model_name, 0.0) + row.weighted_burndown_tokens
            )
        reg_apps = registered_by_region.setdefault(row.source_region, set())
        if row.apphub_application_id != "unregistered_app":
            reg_apps.add(row.apphub_application_id)

    selected_model = model
    if selected_model is None:
        if not model_totals:
            raise ValueError("No priced model spans found for capacity export.")
        selected_model = max(sorted(model_totals), key=lambda m: model_totals[m])

    regions = sorted(demand_by_region)
    reg_cc_map = regional_cost_centers or {}
    funded_by_region = {
        region: _funded_gsus_by_app_for_region(
            gov_rows, region, registered_by_region.get(region, set()), provisioned_gsus
        )
        for region in regions
    }
    region_weights = {r: sum(funded_by_region[r].values()) for r in regions}
    total_weight = sum(region_weights.values())

    # Allocate 3-pool FOCUS chargeback per region so PT reservations never waterfill across regions.
    regional_summaries: list[ThreePoolChargebackSummary] = []
    for region in regions:
        share = (
            region_weights[region] / total_weight
            if total_weight > 0.0 and region_weights[region] > 0.0
            else 1.0 / len(regions)
        )
        reg_apps_in_demand = {app_id for app_id, _ in demand_by_region[region]}
        resolved_cc = {
            app_id: reg_cc_map.get((region, app_id), app_cost_centers.get(app_id, "UNASSIGNED"))
            for app_id in reg_apps_in_demand
        }
        regional_summaries.append(
            allocate_focus_three_pool_hourly_chargeback(
                hourly_demand_by_app_lane=demand_by_region[region],
                app_cost_centers=resolved_cc,
                funded_gsus_by_app=funded_by_region[region],
                hourly_reserved_pt_capacity_tokens=(reserved_pt_capacity_tokens * share)
                / len(grid),
                reserved_pt_fixed_cost_usd=reserved_fixed_cost_usd * share,
                source_region=region,
            )
        )
    chargeback = _merge_regional_chargebacks(regional_summaries)
    schedule_reqs = build_regional_capacity_residual_schedule_requests(
        hourly_rows,
        model=selected_model,
        provisioned_gsus=provisioned_gsus,
        grid=grid,
        safety_headroom_ratio=safety_headroom,
        max_hours=max_hours,
    )
    return CapacityExportEnvelopeV1_2(
        schema_version=CAPACITY_EXPORT_SCHEMA_VERSION,
        corpus_id=corpus_id,
        model=selected_model,
        hours=tuple(h.strftime("%Y-%m-%dT%H:%M:%SZ") for h in grid),
        three_pool_chargeback=chargeback,
        residual_schedule_requests=schedule_reqs,
        burst_metrics_1m=tuple(BurstMetric1mRow.model_validate(dict(r)) for r in burst_rows),
        app_risk_governance=tuple(AppRiskGovernanceRow.model_validate(dict(r)) for r in gov_rows),
        lob_model_lifecycle=tuple(LobModelLifecycleRow.model_validate(dict(r)) for r in lob_rows),
    )


def build_capacity_export_envelope(
    args: argparse.Namespace,
    *,
    query_runner: QueryRunner | None = None,
) -> CapacityExportEnvelopeV1_2:
    """Build a typed v1.2 capacity export envelope from BigQuery (`--project-id`) or an offline corpus."""
    project_id = getattr(args, "project_id", None)
    if project_id:
        dataset_id = str(getattr(args, "dataset_id", "agent_eval"))
        runner_fn = query_runner or bq_cli_query_runner(str(project_id))
        backend = BigQueryEvalBackend(
            project_id=str(project_id),
            dataset_id=dataset_id,
            query_runner=runner_fn,
        )
        hourly_rows = hourly_burndown_rows(
            backend, prefer_staged=bool(getattr(args, "prefer_staged", False))
        )
        burst_rows, gov_rows, lob_rows, regional_threshold_cc, default_threshold_cc = (
            _query_governance_and_lifecycle_warehouse(
                backend,
                silver_open_dataset=str(getattr(args, "silver_open_dataset", "silver_open")),
                gold_handoff_dataset=getattr(args, "gold_handoff_dataset", None),
            )
        )
        hours_count = max(
            1,
            len(
                contiguous_utc_hours(
                    [r.timestamp or r.usage_hour for r in hourly_rows],
                    max_hours=int(args.max_hours),
                )
            ),
        )
        cap_tokens = (
            float(args.reserved_pt_capacity_tokens)
            if getattr(args, "reserved_pt_capacity_tokens", None) is not None
            else float(args.provisioned_gsus)
            * _DEFAULT_WAREHOUSE_HOURLY_TOKENS_PER_GSU
            * hours_count
        )
        fixed_cost = (
            float(args.reserved_fixed_cost_usd)
            if args.reserved_fixed_cost_usd is not None
            else float(args.provisioned_gsus)
            * _DEFAULT_WAREHOUSE_FIXED_COST_PER_GSU_HOUR_USD
            * hours_count
        )
        app_cc: dict[str, str] = {}
        reg_cc: dict[tuple[str, str], str] = {}
        for r in lob_rows:
            app_id = str(r.get("apphub_application_id") or "")
            if not app_id:
                continue
            bu = str(r.get("business_unit") or "UNASSIGNED")
            app_cc[app_id] = bu
            region = str(r.get("source_region") or "")
            if region:
                reg_cc[(region, app_id)] = bu
        app_cc.update(default_threshold_cc)
        reg_cc.update(regional_threshold_cc)
        return _assemble_envelope(
            corpus_id=f"bigquery:{backend.project_id}.{backend.dataset_id}",
            hourly_rows=hourly_rows,
            burst_rows=burst_rows,
            gov_rows=gov_rows,
            lob_rows=lob_rows,
            app_cost_centers=app_cc,
            regional_cost_centers=reg_cc,
            model=args.model,
            provisioned_gsus=int(args.provisioned_gsus),
            reserved_fixed_cost_usd=fixed_cost,
            reserved_pt_capacity_tokens=cap_tokens,
            safety_headroom=float(args.safety_headroom),
            max_hours=int(args.max_hours),
        )

    bundle = _load_corpus_bundle(cast(CorpusChoice, args.corpus), args.scenario_file)
    hourly_rows = hourly_burndown_rows(OfflineEvalBackend(), bundle.spans)
    burst_rows, gov_rows, lob_rows = _query_governance_and_lifecycle_offline(bundle)
    fixed_cost = (
        float(args.reserved_fixed_cost_usd)
        if args.reserved_fixed_cost_usd is not None
        else bundle.reserved_pt_fixed_cost_usd
    )
    cap_tokens = (
        float(args.reserved_pt_capacity_tokens)
        if getattr(args, "reserved_pt_capacity_tokens", None) is not None
        else bundle.reserved_pt_capacity_tokens
    )
    return _assemble_envelope(
        corpus_id=bundle.corpus_id,
        hourly_rows=hourly_rows,
        burst_rows=burst_rows,
        gov_rows=gov_rows,
        lob_rows=lob_rows,
        app_cost_centers=bundle.app_cost_centers,
        model=args.model,
        provisioned_gsus=int(args.provisioned_gsus),
        reserved_fixed_cost_usd=fixed_cost,
        reserved_pt_capacity_tokens=cap_tokens,
        safety_headroom=float(args.safety_headroom),
        max_hours=int(args.max_hours),
    )


def run_capacity_export_command(args: argparse.Namespace) -> int:
    """Run `bq-eval capacity-export` and print deterministic schema v1.2 JSON."""
    envelope = build_capacity_export_envelope(args)
    print(json.dumps(envelope.model_dump(mode="json"), indent=2, sort_keys=True))
    return 0
