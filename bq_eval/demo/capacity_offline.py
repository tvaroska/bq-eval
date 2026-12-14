"""Offline demo-corpus loader for `bq-eval capacity-export` (optional `[demo]` extra)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, timedelta
from pathlib import Path
from typing import cast

from bq_eval.demo.contract.results import ScenarioCorpusBundle
from bq_eval.demo.pipeline import (
    CorpusChoice,
    build_golden_4app_bundle,
    build_retail_2app_bundle,
    load_m2_live_bundle,
    load_scenario_bundle,
)
from bq_eval.finops.engine.capacity_export import hourly_burndown_rows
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
    "involuntary_spillover_requests, http_429_count, rate_limit_429_count, "
    "capacity_contention_429_count, gateway_failover_count, caller_retry_count"
)

_Rows = Sequence[Mapping[str, object]]


def load_corpus_bundle(corpus: CorpusChoice, scenario_file: Path | None) -> ScenarioCorpusBundle:
    """Load one named built-in demo corpus or a custom ScenarioCorpusBundle JSON file."""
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


def _query_offline_sections(bundle: ScenarioCorpusBundle) -> tuple[_Rows, _Rows, _Rows]:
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


def load_offline_capacity_rows(
    corpus: str,
    scenario_file: Path | None,
    provisioned_gsus: int,
    reserved_fixed_cost_usd: float | None,
    reserved_pt_capacity_tokens: float | None,
) -> dict[str, object]:
    """Replay an offline demo corpus into raw rows for `CapacityExportInputs`."""
    bundle = load_corpus_bundle(cast("CorpusChoice", corpus), scenario_file)
    hourly_rows = hourly_burndown_rows(OfflineEvalBackend(), bundle.spans)
    burst, gov, lob = _query_offline_sections(bundle)
    return {
        "corpus_id": bundle.corpus_id,
        "hourly_rows": hourly_rows,
        "burst_rows": [dict(r) for r in burst],
        "governance_rows": [dict(r) for r in gov],
        "lifecycle_rows": [dict(r) for r in lob],
        "cost_centers": [
            {"apphub_application_id": app_id, "cost_center": cost_center}
            for app_id, cost_center in bundle.app_cost_centers.items()
            if app_id and cost_center
        ],
        "reservation": {
            "provisioned_gsus": provisioned_gsus,
            "reserved_pt_fixed_cost_usd": (
                bundle.reserved_pt_fixed_cost_usd
                if reserved_fixed_cost_usd is None
                else reserved_fixed_cost_usd
            ),
            "reserved_pt_capacity_tokens": (
                bundle.reserved_pt_capacity_tokens
                if reserved_pt_capacity_tokens is None
                else reserved_pt_capacity_tokens
            ),
        },
    }
