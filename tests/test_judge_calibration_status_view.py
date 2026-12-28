"""The calibration status view of every variant agrees with the summary that reads it."""

from __future__ import annotations

import pytest

from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.engine.sql_eval import (
    SUMMARY_BINDING_HUB,
    SUMMARY_BINDING_HUB_ALIAS,
    SUMMARY_BINDING_LIVE,
    SUMMARY_BINDING_STAGED,
    SummaryViewBinding,
)
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import make_eval_result_row, make_span, seed_sme_confusion
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)

_KEY = ("source_region", "apphub_application_id", "rubric_id")
_STATUSES = {
    "CALIBRATED",
    "UNCALIBRATED",
    "STALE_CALIBRATION",
    "UNJUDGED",
    "MISSING_SESSION_CONTEXT",
}
_TENANCY = {"gcp.apphub.business_unit": "retail", "bq_eval.tenant_id": "tenant-0"}


def _seed_judged_and_unjudged_app(region: OfflineSqlRunner) -> None:
    """Load twelve judged traces of `judged-app` with review labels and two of `unjudged-app`."""
    judged = [
        make_span(
            f"tr-judged-{i:02d}",
            f"sp-judged-{i:02d}",
            app_id="judged-app",
            offset_s=i,
            base_time=BASE_TIME,
            attributes=_TENANCY,
        )
        for i in range(12)
    ]
    unjudged = [
        make_span(
            f"tr-unjudged-{i:02d}",
            f"sp-unjudged-{i:02d}",
            app_id="unjudged-app",
            offset_s=40 + i,
            base_time=BASE_TIME,
            attributes=_TENANCY,
        )
        for i in range(2)
    ]
    populate_runner_from_spans(region, [*judged, *unjudged])
    region.load_rows(
        "agent_eval_internal.eval_results",
        [
            make_eval_result_row(
                f"ev-{span.trace_id}",
                "run-1",
                span.trace_id,
                "judged-app",
                passed=i % 4 != 0,
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
            for i, span in enumerate(judged)
        ],
        append=True,
    )
    seed_sme_confusion(region, "judged-app", ConfusionMatrix(tp=16, fn=1, tn=8, fp=1))


def _statuses_matching_summary(
    runner: OfflineSqlRunner, binding: SummaryViewBinding
) -> dict[tuple[object, ...], str]:
    """Check one variant and return its status per (region, application, rubric)."""
    status = runner.query(
        f"SELECT * FROM `{binding.calibration_status_view_name}`"  # noqa: S608
    )
    summary = runner.query(f"SELECT * FROM `{binding.view_name}`")  # noqa: S608
    status_by_key = {tuple(row[k] for k in _KEY): row for row in status.rows}
    summary_by_key = {tuple(row[k] for k in _KEY): row for row in summary.rows}
    assert len(status.rows) > 0
    assert len(status_by_key) == len(status.rows), "one row per (region, application, rubric)"
    assert status_by_key.keys() == summary_by_key.keys()
    assert set(status.columns) - set(summary.columns) == {
        "production_rules_pass_traces",
        "judge_is_calibrated",
        "calibrated_judge_model_snapshot_id",
        "calibrated_judge_prompt_sha256",
        "calibrated_rubric_version",
    }
    for key, row in status_by_key.items():
        for column in status.columns:
            if column in summary.columns:
                assert row[column] == summary_by_key[key][column], (binding.view_name, key, column)
    return {key: str(row["calibration_status"]) for key, row in status_by_key.items()}


@pytest.mark.sql_runner
def test_calibration_status_view_has_the_summary_status_in_every_variant() -> None:
    """Live, staged and hub status views: one row per key, same status and numbers as the summary."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_judged_and_unjudged_app(region)
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )

        live = _statuses_matching_summary(region, SUMMARY_BINDING_LIVE)
        staged = _statuses_matching_summary(region, SUMMARY_BINDING_STAGED)
        hub_alias = _statuses_matching_summary(region, SUMMARY_BINDING_HUB_ALIAS)
        standalone_hub = _statuses_matching_summary(hub, SUMMARY_BINDING_HUB)

    assert live == staged == hub_alias == standalone_hub
    assert set(live.values()) <= _STATUSES
    assert set(live) == {
        ("us-central1", "judged-app", "groundedness_4pt_v1"),
        ("us-central1", "unjudged-app", "groundedness_4pt_v1"),
    }
    assert live[("us-central1", "unjudged-app", "groundedness_4pt_v1")] == "UNJUDGED"
    assert live[("us-central1", "judged-app", "groundedness_4pt_v1")] != "UNJUDGED"
