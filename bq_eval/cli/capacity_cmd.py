"""CLI handler for `bq-eval capacity-export` (typed v1.3 FOCUS, governance & lifecycle export)."""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.engine.ports import QueryRunner, WarehouseEvalBackend
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.deploy.engine.bq_client import BigQueryEvalBackend, bq_cli_query_runner
from bq_eval.finops.contract.capacity_export import (
    CapacityExportEnvelope,
    CapacityExportInputs,
)
from bq_eval.finops.contract.chargeback import MAX_EXPORT_WINDOW_HOURS
from bq_eval.finops.engine.capacity_export import (
    hourly_burndown_rows,
    resolve_capacity_pool_reservation,
    summarize_observed_hub_chargeback,
)
from bq_eval.finops.engine.regional_capacity_export import build_capacity_export

_BURST_SELECT_COLS = (
    "minute_utc, runtime_pool_id, trace_owner_app_id, risk_tier, window_sec, "
    "weighted_burndown_units, committed_capacity_units, peak_burst_ratio, "
    "pt_requests, priority_spillover_requests, standard_spillover_requests, "
    "involuntary_spillover_requests, http_429_count, rate_limit_429_count, "
    "capacity_contention_429_count, gateway_failover_count, caller_retry_count"
)

_Rows = Sequence[Mapping[str, object]]
OfflineCapacityLoader = Callable[
    [str, Path | None, int, float | None, float | None],
    dict[str, object],
]


def register_capacity_export_subparser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """Attach the `capacity-export` subcommand to the root `bq-eval` CLI parser."""
    cap_p = sub.add_parser(
        "capacity-export",
        help=(
            "Emit typed v1.3 3-pool FOCUS 1.2 chargeback, governance, lifecycle, and per-region "
            "schedule JSON from BigQuery (--project-id) or an offline demo corpus (--corpus)."
        ),
    )
    cap_p.add_argument(
        "--corpus",
        choices=("m2-live", "golden-4app", "retail-2app"),
        default="m2-live",
        help=(
            "Offline demo corpus used as fallback when --project-id is omitted "
            "(default: m2-live; requires the optional 'demo' extra)."
        ),
    )
    cap_p.add_argument(
        "--scenario-file",
        type=Path,
        default=None,
        help="Optional path to a custom ScenarioCorpusBundle JSON file (offline demo mode).",
    )
    cap_p.add_argument(
        "--project-id",
        default=None,
        help=(
            "GCP Project ID to query live/staged BigQuery views via BigQueryEvalBackend "
            "(omit to fall back to the offline --corpus demo mode)."
        ),
    )
    cap_p.add_argument(
        "--dataset-id",
        default="agent_eval",
        help="Gold BigQuery dataset ID when --project-id is set (default: agent_eval).",
    )
    cap_p.add_argument(
        "--location",
        default="US",
        help="BigQuery location when --project-id is set (default: US).",
    )
    cap_p.add_argument(
        "--from-time",
        default=None,
        help="Optional inclusive UTC ISO-8601 window start to slice <= max-hours from 720h views.",
    )
    cap_p.add_argument(
        "--to-time",
        default=None,
        help="Optional exclusive UTC ISO-8601 window end to slice <= max-hours from 720h views.",
    )
    cap_p.add_argument(
        "--silver-open-dataset",
        default="silver_open",
        help="Silver open dataset ID for burst_metrics_1m when --project-id is set (default: silver_open).",
    )
    cap_p.add_argument(
        "--silver-ref-dataset",
        default="silver_ref",
        help="Silver reference dataset ID for capacity_pools when --project-id is set (default: silver_ref).",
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
        default=None,
        help=(
            "Provisioned GSU count of the reservation, split between regions "
            "(in --project-id mode, defaults to uniform positive integer capacity_pools.committed_units "
            "when known; otherwise falls back to 4 and stamps reservation_assumed=true even if cost "
            "or capacity tokens are known)."
        ),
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
        default=720,
        help=(
            "Maximum contiguous UTC hours permitted in one export window "
            f"(default: 720, max: {MAX_EXPORT_WINDOW_HOURS})."
        ),
    )


def _as_dicts(rows: _Rows) -> list[dict[str, object]]:
    return [dict(r) for r in rows]


def _optional_float(args: argparse.Namespace, name: str) -> float | None:
    raw = getattr(args, name, None)
    return None if raw is None else float(raw)


def _optional_iso_utc(args: argparse.Namespace, name: str) -> str | None:
    raw = getattr(args, name, None)
    if raw is None or not str(raw).strip():
        return None
    parsed = datetime.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"--{name.replace('_', '-')} must include a timezone offset or 'Z'.")
    return parsed.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class _CapacityExportRequest:
    """Validated settings built once from parsed `capacity-export` CLI arguments."""

    corpus: str
    scenario_file: Path | None
    deploy_settings: DeploySettings | None
    use_handoff_burst: bool
    prefer_staged: bool
    model: str | None
    provisioned_gsus: int
    explicit_provisioned_gsus: bool
    reserved_fixed_cost_usd: float | None
    reserved_pt_capacity_tokens: float | None
    safety_headroom: float
    max_hours: int
    from_time: str | None
    to_time: str | None


def _capacity_request_from_args(args: argparse.Namespace) -> _CapacityExportRequest:
    raw_project = getattr(args, "project_id", None)
    raw_handoff = getattr(args, "gold_handoff_dataset", None)
    from_time = _optional_iso_utc(args, "from_time")
    to_time = _optional_iso_utc(args, "to_time")
    if from_time is not None and to_time is not None and from_time >= to_time:
        raise ValueError(
            f"--from-time ({from_time}) must be strictly before --to-time ({to_time})."
        )
    deploy_settings = (
        DeploySettings(
            project_id=str(raw_project),
            dataset_id=str(getattr(args, "dataset_id", "agent_eval")),
            location=str(getattr(args, "location", "US")),
            silver_open_dataset=str(getattr(args, "silver_open_dataset", "silver_open")),
            silver_ref_dataset=str(getattr(args, "silver_ref_dataset", "silver_ref")),
            gold_handoff_dataset=str(raw_handoff) if raw_handoff else "agent_eval_handoff",
        )
        if raw_project
        else None
    )
    raw_gsus = getattr(args, "provisioned_gsus", None)
    return _CapacityExportRequest(
        corpus=str(getattr(args, "corpus", "m2-live")),
        scenario_file=getattr(args, "scenario_file", None),
        deploy_settings=deploy_settings,
        use_handoff_burst=bool(raw_handoff),
        prefer_staged=bool(getattr(args, "prefer_staged", False)),
        model=getattr(args, "model", None),
        provisioned_gsus=4 if raw_gsus is None else int(raw_gsus),
        explicit_provisioned_gsus=raw_gsus is not None,
        reserved_fixed_cost_usd=_optional_float(args, "reserved_fixed_cost_usd"),
        reserved_pt_capacity_tokens=_optional_float(args, "reserved_pt_capacity_tokens"),
        safety_headroom=float(args.safety_headroom),
        max_hours=int(args.max_hours),
        from_time=from_time,
        to_time=to_time,
    )


def _filter_rows_by_window(
    rows: Sequence[object],
    *,
    from_time: str | None,
    to_time: str | None,
    attr_or_key: str,
) -> list[object]:
    if from_time is None and to_time is None:
        return list(rows)
    lo = datetime.fromisoformat(from_time.replace("Z", "+00:00")) if from_time else None
    hi = datetime.fromisoformat(to_time.replace("Z", "+00:00")) if to_time else None
    kept: list[object] = []
    for item in rows:
        raw_ts = (
            item.get(attr_or_key) if isinstance(item, Mapping) else getattr(item, attr_or_key, None)
        )
        if raw_ts is None:
            continue
        ts = datetime.fromisoformat(str(raw_ts).replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)
        if lo is not None and ts < lo:
            continue
        if hi is not None and ts >= hi:
            continue
        kept.append(item)
    return kept


def _load_offline_rows(
    req: _CapacityExportRequest,
    offline_loader: OfflineCapacityLoader | None,
) -> dict[str, object]:
    if offline_loader is None:
        raise ValueError(
            "'capacity-export' offline corpus mode requires the optional 'demo' extra; "
            "pass --project-id to query BigQuery or install `pip install 'bq-eval[demo]'`."
        )
    loaded = offline_loader(
        req.corpus,
        req.scenario_file,
        req.provisioned_gsus,
        req.reserved_fixed_cost_usd,
        req.reserved_pt_capacity_tokens,
    )
    if req.from_time is not None or req.to_time is not None:
        hourly = loaded.get("hourly_rows")
        burst = loaded.get("burst_rows")
        loaded = {
            **loaded,
            "hourly_rows": _filter_rows_by_window(
                hourly if isinstance(hourly, Sequence) else (),
                from_time=req.from_time,
                to_time=req.to_time,
                attr_or_key="usage_hour",
            ),
            "burst_rows": _filter_rows_by_window(
                burst if isinstance(burst, Sequence) else (),
                from_time=req.from_time,
                to_time=req.to_time,
                attr_or_key="minute_utc",
            ),
        }
    return loaded


def _select_sql(columns: str, relation: str, *, suffix: str = "") -> str:
    tail = f" {suffix}" if suffix else ""
    return f"SELECT {columns} FROM {relation}{tail}"  # noqa: S608


def _query_warehouse_sections(
    backend: WarehouseEvalBackend,
    settings: DeploySettings,
    *,
    use_handoff_burst: bool,
    from_time: str | None = None,
    to_time: str | None = None,
) -> tuple[_Rows, _Rows, _Rows, _Rows, _Rows]:
    p = backend.project_id
    d = backend.dataset_id
    burst_preds: list[str] = []
    if from_time is not None:
        burst_preds.append(f"minute_utc >= TIMESTAMP '{from_time}'")
    if to_time is not None:
        burst_preds.append(f"minute_utc < TIMESTAMP '{to_time}'")
    burst_where = f"WHERE {' AND '.join(burst_preds)} " if burst_preds else ""
    if use_handoff_burst:
        ho = validate_sql_identifier(settings.gold_handoff_dataset, "gold_handoff_dataset")
        burst_sql = _select_sql(
            f"source_region, {_BURST_SELECT_COLS}",
            f"`{p}.{ho}.gold_handoff_burst_metrics_1m`",
            suffix=f"{burst_where}ORDER BY source_region, minute_utc, runtime_pool_id",
        )
        threshold_sql = _select_sql(
            "source_region, apphub_application_id, cost_center",
            f"`{p}.{ho}.gold_handoff_workload_thresholds`",
            suffix="WHERE cost_center IS NOT NULL AND effective_to IS NULL",
        )
        pools_sql = _select_sql(
            "source_region, model, committed_units, unit_rate, "
            "reserved_capacity_tpm, effective_from, effective_to",
            f"`{p}.{ho}.gold_handoff_capacity_pools`",
            suffix="ORDER BY source_region, runtime_pool_id, order_id",
        )
    else:
        so = validate_sql_identifier(settings.silver_open_dataset, "silver_open_dataset")
        sr = validate_sql_identifier(settings.silver_ref_dataset, "silver_ref_dataset")
        burst_sql = _select_sql(
            _BURST_SELECT_COLS,
            f"`{p}.{so}.burst_metrics_1m`",
            suffix=f"{burst_where}ORDER BY minute_utc, runtime_pool_id",
        )
        threshold_sql = _select_sql(
            "apphub_application_id, cost_center",
            f"`{p}.{d}.workload_thresholds`",
            suffix="WHERE cost_center IS NOT NULL AND effective_to IS NULL",
        )
        pools_sql = _select_sql(
            "region AS source_region, model, committed_units, unit_rate, "
            "reserved_capacity_tpm, effective_from, effective_to",
            f"`{p}.{sr}.capacity_pools`",
            suffix="ORDER BY runtime_pool_id, order_id",
        )
    burst = backend.run_query(burst_sql)
    gov = backend.run_query(
        _select_sql(
            "*",
            f"`{p}.{d}.v_app_risk_governance`",
            suffix="ORDER BY source_region, apphub_application_id",
        )
    )
    lob = backend.run_query(
        _select_sql(
            "*",
            f"`{p}.{d}.v_lob_model_lifecycle_export`",
            suffix="ORDER BY source_region, business_unit, apphub_application_id, model_name",
        )
    )
    return burst, gov, lob, backend.run_query(threshold_sql), backend.run_query(pools_sql)


def _cost_center_candidates(rows: _Rows, column: str, origin: str) -> list[dict[str, object]]:
    return [
        {
            "source_region": str(r.get("source_region") or "") or None,
            "apphub_application_id": str(r["apphub_application_id"]),
            "cost_center": str(r[column]),
            "origin": origin,
        }
        for r in rows
        if r.get("apphub_application_id") and r.get(column)
    ]


def _load_warehouse_rows(
    req: _CapacityExportRequest,
    settings: DeploySettings,
    query_runner: QueryRunner | None,
) -> dict[str, object]:
    backend = BigQueryEvalBackend(
        project_id=settings.project_id,
        dataset_id=settings.dataset_id,
        query_runner=query_runner
        or bq_cli_query_runner(settings.project_id, location=settings.location),
    )
    hourly_rows = hourly_burndown_rows(
        backend,
        prefer_staged=req.prefer_staged,
        from_time=req.from_time,
        to_time=req.to_time,
    )
    burst, gov, lob, thresholds, pools = _query_warehouse_sections(
        backend,
        settings,
        use_handoff_burst=req.use_handoff_burst,
        from_time=req.from_time,
        to_time=req.to_time,
    )
    # Bind the target model before matching `capacity_pools` (`S-3`), intersect the requested window
    # (or overlapping bounded orders) (`PUB-2`), and take purchased whole units or flag default 4 (`S-6`).
    res = resolve_capacity_pool_reservation(
        hourly_rows,
        pools,
        model=req.model,
        from_time=req.from_time,
        to_time=req.to_time,
        max_hours=req.max_hours,
        fixed_cost_override_usd=req.reserved_fixed_cost_usd,
        capacity_tokens_override=req.reserved_pt_capacity_tokens,
    )
    hourly_fixed, hourly_cap = res.hourly_fixed_usd, res.hourly_capacity_tokens
    fixed_cost_usd = (
        req.reserved_fixed_cost_usd
        if req.reserved_fixed_cost_usd is not None
        else (sum(hourly_fixed) if hourly_fixed is not None else None)
    )
    capacity_tokens = (
        req.reserved_pt_capacity_tokens
        if req.reserved_pt_capacity_tokens is not None
        else (sum(hourly_cap) if hourly_cap is not None else None)
    )
    if req.explicit_provisioned_gsus:
        provisioned_gsus = req.provisioned_gsus
        reservation_assumed = False
    elif res.committed_units is not None:
        provisioned_gsus = res.committed_units
        reservation_assumed = fixed_cost_usd is None or capacity_tokens is None
    else:
        provisioned_gsus = 4
        reservation_assumed = True
    grid_from = res.grid[0].strftime("%Y-%m-%dT%H:%M:%SZ") if res.grid else req.from_time
    grid_to = (
        (res.grid[-1] + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        if res.grid
        else req.to_time
    )
    observed_rows: _Rows = ()
    if (hourly_rows or res.active_regions) and grid_from is not None and grid_to is not None:
        observed_sql = _select_sql(
            "source_region, apphub_application_id, cost_center, traffic_lane, "
            "total_weighted_burndown_tokens, pool1_active_pt_usd, pool2_waterfill_pt_usd, "
            "pool2_unutilized_idle_usd, pool3_involuntary_spillover_usd, "
            "pool3_tenant_burst_spillover_usd",
            f"`{backend.project_id}.{backend.dataset_id}.v_focus_three_pool_hourly_chargeback`",
            suffix=(
                f"WHERE usage_hour >= TIMESTAMP '{grid_from}' AND usage_hour < TIMESTAMP '{grid_to}'"
            ),
        )
        observed_rows = backend.run_query(observed_sql)
    observed_chargeback, observed_status = summarize_observed_hub_chargeback(observed_rows)
    return {
        "corpus_id": f"bigquery:{backend.project_id}.{backend.dataset_id}",
        "model": res.selected_model,
        "hourly_rows": hourly_rows,
        "from_time": grid_from,
        "to_time": grid_to,
        "reservation_regions": res.active_regions,
        "burst_rows": _as_dicts(burst),
        "governance_rows": _as_dicts(gov),
        "lifecycle_rows": _as_dicts(lob),
        "cost_centers": [
            *_cost_center_candidates(thresholds, "cost_center", "declared"),
            *_cost_center_candidates(lob, "business_unit", "business_unit"),
        ],
        "reservation": {
            "provisioned_gsus": provisioned_gsus,
            "reserved_pt_fixed_cost_usd": fixed_cost_usd,
            "reserved_pt_capacity_tokens": capacity_tokens,
            "hourly_reserved_pt_fixed_cost_usd": hourly_fixed,
            "hourly_reserved_pt_capacity_tokens": hourly_cap,
            "reservation_assumed": reservation_assumed,
        },
        "observed_chargeback": observed_chargeback,
        "observed_chargeback_status": observed_status,
    }


def build_capacity_export_envelope(
    args: argparse.Namespace,
    *,
    query_runner: QueryRunner | None = None,
    offline_loader: OfflineCapacityLoader | None = None,
) -> CapacityExportEnvelope:
    """Load rows from BigQuery (`--project-id`) or an injected offline loader and build the v1.3 export.

    In: parsed `capacity-export` arguments, an optional BigQuery query runner for tests, and an
    optional offline demo loader injected by the CLI entrypoint when `--project-id` is omitted.
    Out: the typed envelope from `build_capacity_export`. Fails with `ValueError` when rows do not
    fit their contract or the engine refuses the inputs.
    """
    req = _capacity_request_from_args(args)
    loaded = (
        _load_warehouse_rows(req, req.deploy_settings, query_runner)
        if req.deploy_settings is not None
        else _load_offline_rows(req, offline_loader)
    )
    return build_capacity_export(
        CapacityExportInputs.model_validate(
            {
                **loaded,
                "model": req.model or loaded.get("model"),
                "safety_headroom_ratio": req.safety_headroom,
                "max_hours": req.max_hours,
            }
        )
    )


def run_capacity_export_command(
    args: argparse.Namespace,
    *,
    offline_loader: OfflineCapacityLoader | None = None,
) -> int:
    """Run `bq-eval capacity-export` and print deterministic schema v1.3 JSON."""
    envelope = build_capacity_export_envelope(args, offline_loader=offline_loader)
    print(json.dumps(envelope.model_dump(mode="json"), indent=2, sort_keys=True))
    return 0
