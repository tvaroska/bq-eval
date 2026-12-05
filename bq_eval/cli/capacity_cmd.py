"""CLI handler for `bq-eval capacity-export` (typed v1.3 FOCUS, governance & lifecycle export)."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, cast

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.engine.ports import QueryRunner, WarehouseEvalBackend
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.deploy.engine.bq_client import BigQueryEvalBackend, bq_cli_query_runner
from bq_eval.finops.contract.capacity_export import (
    CapacityExportEnvelope,
    CapacityExportInputs,
)
from bq_eval.finops.engine.capacity_export import hourly_burndown_rows
from bq_eval.finops.engine.regional_capacity_export import build_capacity_export

if TYPE_CHECKING:
    from bq_eval.demo.contract.results import ScenarioCorpusBundle
    from bq_eval.demo.pipeline import CorpusChoice

_BURST_SELECT_COLS = (
    "minute_utc, runtime_pool_id, trace_owner_app_id, risk_tier, window_sec, "
    "weighted_burndown_units, committed_capacity_units, peak_burst_ratio, "
    "pt_requests, priority_spillover_requests, standard_spillover_requests, "
    "involuntary_spillover_requests, http_429_count, gateway_failover_count, caller_retry_count"
)

_Rows = Sequence[Mapping[str, object]]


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
        help="Provisioned GSU count of the reservation, split between regions (default: 4).",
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
    from bq_eval.demo.pipeline import (
        build_golden_4app_bundle,
        build_retail_2app_bundle,
        load_m2_live_bundle,
        load_scenario_bundle,
    )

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


def _as_dicts(rows: _Rows) -> list[dict[str, object]]:
    return [dict(r) for r in rows]


def _optional_float(args: argparse.Namespace, name: str) -> float | None:
    raw = getattr(args, name, None)
    return None if raw is None else float(raw)


def _query_offline_sections(bundle: ScenarioCorpusBundle) -> tuple[_Rows, _Rows, _Rows]:
    from bq_eval.runner.contract.spec import RunnerConfig
    from bq_eval.runner.engine.eval_adapter import (
        open_silver_gold_runner,
        populate_runner_from_spans,
    )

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
            f"SELECT {_BURST_SELECT_COLS} FROM `silver_open.burst_metrics_1m` "  # noqa: S608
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
    reserved_fixed_cost_usd: float | None
    reserved_pt_capacity_tokens: float | None
    safety_headroom: float
    max_hours: int


def _capacity_request_from_args(args: argparse.Namespace) -> _CapacityExportRequest:
    raw_project = getattr(args, "project_id", None)
    raw_handoff = getattr(args, "gold_handoff_dataset", None)
    deploy_settings = (
        DeploySettings(
            project_id=str(raw_project),
            dataset_id=str(getattr(args, "dataset_id", "agent_eval")),
            silver_open_dataset=str(getattr(args, "silver_open_dataset", "silver_open")),
            gold_handoff_dataset=str(raw_handoff) if raw_handoff else "agent_eval_handoff",
        )
        if raw_project
        else None
    )
    return _CapacityExportRequest(
        corpus=str(getattr(args, "corpus", "m2-live")),
        scenario_file=getattr(args, "scenario_file", None),
        deploy_settings=deploy_settings,
        use_handoff_burst=bool(raw_handoff),
        prefer_staged=bool(getattr(args, "prefer_staged", False)),
        model=getattr(args, "model", None),
        provisioned_gsus=int(args.provisioned_gsus),
        reserved_fixed_cost_usd=_optional_float(args, "reserved_fixed_cost_usd"),
        reserved_pt_capacity_tokens=_optional_float(args, "reserved_pt_capacity_tokens"),
        safety_headroom=float(args.safety_headroom),
        max_hours=int(args.max_hours),
    )


def _load_offline_rows(req: _CapacityExportRequest) -> dict[str, object]:
    try:
        from bq_eval.runner.engine.eval_adapter import OfflineEvalBackend

        bundle = _load_corpus_bundle(cast("CorpusChoice", req.corpus), req.scenario_file)
        hourly_rows = hourly_burndown_rows(OfflineEvalBackend(), bundle.spans)
        burst, gov, lob = _query_offline_sections(bundle)
    except ModuleNotFoundError as exc:
        if exc.name and exc.name.split(".", 1)[0] == "sqlglot":
            raise ValueError(
                f"'capacity-export' offline corpus mode requires the optional 'demo' extra "
                f"(missing '{exc.name}'); pass --project-id to query BigQuery or install "
                "`pip install 'bq-eval[demo]'`."
            ) from exc
        raise
    return {
        "corpus_id": bundle.corpus_id,
        "hourly_rows": hourly_rows,
        "burst_rows": _as_dicts(burst),
        "governance_rows": _as_dicts(gov),
        "lifecycle_rows": _as_dicts(lob),
        "cost_centers": [
            {"apphub_application_id": app_id, "cost_center": cost_center}
            for app_id, cost_center in bundle.app_cost_centers.items()
            if app_id and cost_center
        ],
        "reservation": {
            "provisioned_gsus": req.provisioned_gsus,
            "reserved_pt_fixed_cost_usd": (
                bundle.reserved_pt_fixed_cost_usd
                if req.reserved_fixed_cost_usd is None
                else req.reserved_fixed_cost_usd
            ),
            "reserved_pt_capacity_tokens": (
                bundle.reserved_pt_capacity_tokens
                if req.reserved_pt_capacity_tokens is None
                else req.reserved_pt_capacity_tokens
            ),
        },
    }


def _query_warehouse_sections(
    backend: WarehouseEvalBackend,
    settings: DeploySettings,
    *,
    use_handoff_burst: bool,
) -> tuple[_Rows, _Rows, _Rows, _Rows]:
    p = backend.project_id
    d = backend.dataset_id
    if use_handoff_burst:
        ho = validate_sql_identifier(settings.gold_handoff_dataset, "gold_handoff_dataset")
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
        so = validate_sql_identifier(settings.silver_open_dataset, "silver_open_dataset")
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
    return burst, gov, lob, backend.run_query(threshold_sql)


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
        query_runner=query_runner or bq_cli_query_runner(settings.project_id),
    )
    hourly_rows = hourly_burndown_rows(backend, prefer_staged=req.prefer_staged)
    burst, gov, lob, thresholds = _query_warehouse_sections(
        backend,
        settings,
        use_handoff_burst=req.use_handoff_burst,
    )
    return {
        "corpus_id": f"bigquery:{backend.project_id}.{backend.dataset_id}",
        "hourly_rows": hourly_rows,
        "burst_rows": _as_dicts(burst),
        "governance_rows": _as_dicts(gov),
        "lifecycle_rows": _as_dicts(lob),
        "cost_centers": [
            *_cost_center_candidates(thresholds, "cost_center", "declared"),
            *_cost_center_candidates(lob, "business_unit", "business_unit"),
        ],
        "reservation": {
            "provisioned_gsus": req.provisioned_gsus,
            "reserved_pt_fixed_cost_usd": req.reserved_fixed_cost_usd,
            "reserved_pt_capacity_tokens": req.reserved_pt_capacity_tokens,
        },
    }


def build_capacity_export_envelope(
    args: argparse.Namespace,
    *,
    query_runner: QueryRunner | None = None,
) -> CapacityExportEnvelope:
    """Load rows from BigQuery (`--project-id`) or an offline corpus and build the v1.3 export.

    In: parsed `capacity-export` arguments and, for tests, a query runner to use in place of
    the `bq` command. Out: the typed envelope from `build_capacity_export`. Fails with
    `ValueError` when rows do not fit their contract or the engine refuses the inputs.
    """
    req = _capacity_request_from_args(args)
    loaded = (
        _load_warehouse_rows(req, req.deploy_settings, query_runner)
        if req.deploy_settings is not None
        else _load_offline_rows(req)
    )
    return build_capacity_export(
        CapacityExportInputs.model_validate(
            {
                **loaded,
                "model": req.model,
                "safety_headroom_ratio": req.safety_headroom,
                "max_hours": req.max_hours,
            }
        )
    )


def run_capacity_export_command(args: argparse.Namespace) -> int:
    """Run `bq-eval capacity-export` and print deterministic schema v1.3 JSON."""
    envelope = build_capacity_export_envelope(args)
    print(json.dumps(envelope.model_dump(mode="json"), indent=2, sort_keys=True))
    return 0
