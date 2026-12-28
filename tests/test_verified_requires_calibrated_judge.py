"""One rule for "verified": a judge that scored an application without being calibrated makes
that application's verified outcomes unknown, in the live, staged and hub variants alike."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from typing import Any

import pytest
from pydantic import ValidationError

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import ConfusionMatrix, SQLTraceEvalSummary
from bq_eval.core.engine.sql_eval import (
    OUTCOME_BINDING_HUB,
    OUTCOME_BINDING_LIVE,
    OUTCOME_BINDING_STAGED,
    SUMMARY_BINDING_HUB,
    SUMMARY_BINDING_LIVE,
    SUMMARY_BINDING_STAGED,
    outcome_rollup_placeholders,
)
from bq_eval.core.engine.summary_rows import mapping_to_summary
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import SQL_DIR, make_eval_result_row, make_span, seed_sme_confusion
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)

_REGION = "us-central1"
_UNCALIBRATED = "judged-uncalibrated-app"
_CALIBRATED = "judged-calibrated-app"
_UNJUDGED = "unjudged-app"
_VARIANTS = ("live", "staged", "hub", "colocated-hub")

Rows = list[dict[str, Any]]
Variant = dict[str, Rows]


def _seed_three_applications(region: OfflineSqlRunner) -> None:
    """Load one region with an application of each kind.

    `_UNCALIBRATED`: 12 closed outcomes with a passing verdict each and one outcome that was
    never closed; no review labels. `_CALIBRATED`: 12 closed outcomes, 11 passing verdicts and
    one failing, plus review labels that calibrate the judge. `_UNJUDGED`: three closed
    outcomes and one never closed, no verdict at all.
    """
    spans: list[OTelGenAISpanRecord] = []
    events: list[dict[str, object]] = []
    verdicts: list[dict[str, object]] = []

    def add(app_id: str, tag: str, closed: int, *, never_closed: int, failing: int | None) -> None:
        for i in range(closed + never_closed):
            trace_id, outcome_id = f"tr-{tag}-{i:02d}", f"out-{tag}-{i:02d}"
            spans.append(
                make_span(
                    trace_id,
                    f"sp-{tag}-{i:02d}",
                    app_id=app_id,
                    outcome_id=outcome_id,
                    offset_s=len(spans),
                    base_time=BASE_TIME,
                )
            )
            if i >= closed:
                continue
            events.append(
                {
                    "event_id": f"ev-{tag}-{i:02d}",
                    "event_time": "2026-11-25T10:05:00+00:00",
                    "event_type": "outcome.closed",
                    "source_system": "core_ledger",
                    "outcome_id": outcome_id,
                    "trace_id": trace_id,
                    "payload_json": json.dumps(
                        {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
                    ),
                }
            )
            if app_id != _UNJUDGED:
                verdicts.append(
                    make_eval_result_row(
                        f"ver-{tag}-{i:02d}",
                        f"run-{tag}",
                        trace_id,
                        app_id,
                        passed=i != failing,
                        evaluated_at="2026-11-25T10:06:00+00:00",
                    )
                )

    add(_UNCALIBRATED, "uncal", 12, never_closed=1, failing=None)
    add(_CALIBRATED, "cal", 12, never_closed=0, failing=11)
    add(_UNJUDGED, "plain", 3, never_closed=1, failing=None)
    populate_runner_from_spans(region, spans)
    region.load_rows("silver_internal.workflow_events_sor", events, append=True)
    region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
    seed_sme_confusion(
        region,
        _CALIBRATED,
        ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
        sampling_stratum="HEALTHY_POPULATION",
    )


def _select_all(runner: OfflineSqlRunner, view: str) -> Rows:
    return [dict(row) for row in runner.query(f"SELECT * FROM `agent_eval.{view}`").rows]  # noqa: S608


@pytest.fixture(scope="module")
def variants() -> Iterator[dict[str, Variant]]:
    """Rows of the summary, the roll-up and the cost-per-outcome views of every variant."""
    with (
        open_regional_runner(source_region=_REGION) as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_three_applications(region)
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region=_REGION, from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        yield {
            "live": {
                "summary": _select_all(region, "v_agent_eval_and_finops_summary"),
                "rollup": _select_all(region, "v_live_outcome_rollup"),
                "v_enterprise_cost_per_verified_outcome": _select_all(
                    region, "v_enterprise_cost_per_verified_outcome"
                ),
                "v_cost_per_verified_outcome": _select_all(region, "v_cost_per_verified_outcome"),
                "v_skill_lineage_roi": _select_all(region, "v_skill_lineage_roi"),
                "v_outcomes": _select_all(region, "v_outcomes"),
            },
            "staged": {
                "summary": _select_all(region, "v_staged_agent_eval_and_finops_summary"),
                "rollup": _select_all(region, "v_staged_outcome_rollup"),
            },
            "hub": {
                "summary": _select_all(hub, "v_agent_eval_and_finops_summary"),
                "rollup": _select_all(hub, "v_hub_outcome_rollup"),
                "v_hub_cost_per_verified_outcome": _select_all(
                    hub, "v_hub_cost_per_verified_outcome"
                ),
            },
            "colocated-hub": {
                "summary": _select_all(region, "v_hub_agent_eval_and_finops_summary"),
                "rollup": _select_all(region, "v_hub_outcome_rollup"),
                "v_hub_cost_per_verified_outcome": _select_all(
                    region, "v_hub_cost_per_verified_outcome"
                ),
            },
        }


_COST_VIEWS = (
    "v_enterprise_cost_per_verified_outcome",
    "v_cost_per_verified_outcome",
    "v_skill_lineage_roi",
    "v_hub_cost_per_verified_outcome",
)
_PER_VERIFIED_COLUMNS = (
    "cost_per_verified_outcome_ai_usd",
    "cost_per_verified_outcome_usd",
    "human_reviews_per_verified_outcome",
    "unverified_or_failed_outcomes",
)
_COST_VIEW_COUNT = {"live": 3, "staged": 0, "hub": 1, "colocated-hub": 1}


def _of_app(rows: Rows, app_id: str) -> Rows:
    return [row for row in rows if row["apphub_application_id"] == app_id]


def _summary_row(variant: Variant, app_id: str) -> dict[str, Any]:
    (row,) = _of_app(variant["summary"], app_id)
    return row


def _verified_by_outcome(rows: Rows, app_id: str) -> dict[str, bool | None]:
    flags = {
        str(row["outcome_id"]): None if row["is_verified"] is None else bool(row["is_verified"])
        for row in _of_app(rows, app_id)
    }
    assert len(flags) == len(_of_app(rows, app_id))
    return flags


def _cost_view_rows(variant: Variant, app_id: str) -> list[tuple[str, dict[str, Any]]]:
    """Rows of `app_id` in every cost-per-outcome view the variant has; each view must hold one."""
    found: list[tuple[str, dict[str, Any]]] = []
    for view in _COST_VIEWS:
        if view in variant:
            rows = _of_app(variant[view], app_id)
            assert rows, view
            found.extend((view, row) for row in rows)
    return found


@pytest.mark.sql_runner
@pytest.mark.parametrize("name", _VARIANTS)
def test_uncalibrated_judge_leaves_verified_outcomes_unknown(
    variants: Mapping[str, Variant], name: str
) -> None:
    variant = variants[name]
    summary = _summary_row(variant, _UNCALIBRATED)
    assert summary["calibration_status"] == "UNCALIBRATED"
    assert summary["judged_samples"] == 12
    assert summary["outcome_total_count"] == 13
    assert summary["outcome_verified_count"] is None
    assert summary["outcome_cost_per_verified_ai_usd"] is None
    assert summary["outcome_cost_per_verified_usd"] is None

    flags = _verified_by_outcome(variant["rollup"], _UNCALIBRATED)
    assert flags.pop("out-uncal-12") is False, "an outcome that fails the rules is known to fail"
    assert len(flags) == 12 and set(flags.values()) == {None}

    cost_rows = _cost_view_rows(variant, _UNCALIBRATED)
    assert len({view for view, _ in cost_rows}) == _COST_VIEW_COUNT[name]
    for view, row in cost_rows:
        assert row["total_outcomes"] == 13, view
        assert row["verified_outcomes"] is None, view
        for column in _PER_VERIFIED_COLUMNS:
            assert row.get(column) is None, (view, column)


@pytest.mark.sql_runner
@pytest.mark.parametrize("name", _VARIANTS)
def test_calibrated_judge_counts_and_a_failing_verdict_removes_the_outcome(
    variants: Mapping[str, Variant], name: str
) -> None:
    variant = variants[name]
    summary = _summary_row(variant, _CALIBRATED)
    assert summary["calibration_status"] == "CALIBRATED"
    assert summary["outcome_total_count"] == 12
    assert summary["outcome_verified_count"] == 11
    assert summary["outcome_cost_per_verified_ai_usd"] > 0.0
    assert summary["outcome_cost_per_verified_usd"] >= summary["outcome_cost_per_verified_ai_usd"]

    flags = _verified_by_outcome(variant["rollup"], _CALIBRATED)
    assert flags.pop("out-cal-11") is False
    assert len(flags) == 11 and set(flags.values()) == {True}

    for view, row in _cost_view_rows(variant, _CALIBRATED):
        assert row["verified_outcomes"] == 11, view
        assert row["cost_per_verified_outcome_usd"] > 0.0, view
        if "unverified_or_failed_outcomes" in row:
            assert row["unverified_or_failed_outcomes"] == 1, view


@pytest.mark.sql_runner
@pytest.mark.parametrize("name", _VARIANTS)
def test_application_without_verdicts_keeps_the_rules_only_count(
    variants: Mapping[str, Variant], name: str
) -> None:
    variant = variants[name]
    summary = _summary_row(variant, _UNJUDGED)
    assert summary["calibration_status"] == "UNJUDGED"
    assert summary["judged_samples"] == 0
    assert summary["outcome_total_count"] == 4
    assert summary["outcome_verified_count"] == 3
    assert summary["outcome_cost_per_verified_ai_usd"] > 0.0

    flags = _verified_by_outcome(variant["rollup"], _UNJUDGED)
    assert flags.pop("out-plain-03") is False
    assert len(flags) == 3 and set(flags.values()) == {True}

    for view, row in _cost_view_rows(variant, _UNJUDGED):
        assert row["verified_outcomes"] == 3, view
        assert row["cost_per_verified_outcome_usd"] > 0.0, view


@pytest.mark.sql_runner
@pytest.mark.parametrize("name", _VARIANTS)
def test_only_the_uncalibrated_application_of_a_region_is_blank(
    variants: Mapping[str, Variant], name: str
) -> None:
    variant = variants[name]
    expected_blank = {_UNCALIBRATED: True, _CALIBRATED: False, _UNJUDGED: False}
    assert {
        str(row["apphub_application_id"]): row["outcome_verified_count"] is None
        for row in variant["summary"]
    } == expected_blank
    for view in _COST_VIEWS:
        if view in variant:
            blank_by_app = {
                str(row["apphub_application_id"]): row["verified_outcomes"] is None
                for row in variant[view]
            }
            assert blank_by_app == expected_blank, view
    assert {row["source_region"] for row in variant["summary"]} == {_REGION}


@pytest.mark.sql_runner
def test_live_outcome_list_shows_unknown_not_false(variants: Mapping[str, Variant]) -> None:
    flags = {
        str(row["outcome_id"]): None if row["is_verified"] is None else bool(row["is_verified"])
        for row in variants["live"]["v_outcomes"]
    }
    assert flags["out-uncal-00"] is None
    assert flags["out-uncal-12"] is False
    assert flags["out-cal-00"] is True
    assert flags["out-cal-11"] is False
    assert flags["out-plain-00"] is True
    assert flags["out-plain-03"] is False


@pytest.mark.sql_runner
def test_typed_summary_row_keeps_the_blank(variants: Mapping[str, Variant]) -> None:
    """A NULL count reaches the typed row and its JSON form as a blank, never as 0."""
    row = _summary_row(variants["staged"], _UNCALIBRATED)
    summary = mapping_to_summary(row)
    assert summary.outcome_verified_count is None
    assert summary.model_dump(mode="json")["outcome_verified_count"] is None
    assert (
        mapping_to_summary(_summary_row(variants["staged"], _CALIBRATED)).outcome_verified_count
        == 11
    )

    without_column = {key: value for key, value in row.items() if key != "outcome_verified_count"}
    assert mapping_to_summary(without_column).outcome_verified_count == 0

    with pytest.raises(ValidationError, match="judge not calibrated"):
        SQLTraceEvalSummary.model_validate(
            {**summary.model_dump(), "outcome_cost_per_verified_usd": 0.01}
        )


@pytest.mark.unit
def test_rollup_reads_the_status_view_of_its_own_variant_and_states_the_rule_once() -> None:
    for rollup, summary in (
        (OUTCOME_BINDING_LIVE, SUMMARY_BINDING_LIVE),
        (OUTCOME_BINDING_STAGED, SUMMARY_BINDING_STAGED),
        (OUTCOME_BINDING_HUB, SUMMARY_BINDING_HUB),
    ):
        assert rollup.calibration_status_relation == summary.calibration_status_view_name
        assert (
            outcome_rollup_placeholders(rollup)["OUTCOME_CALIBRATION_STATUS_RELATION"]
            == summary.calibration_status_view_name
        )

    gold = SQL_DIR / "gold"
    rollup_sql = (gold / "shared" / "outcome_rollup.sql").read_text(encoding="utf-8")
    assert rollup_sql.count("${OUTCOME_CALIBRATION_STATUS_RELATION}") == 1
    assert rollup_sql.count("NOT COALESCE(judge_is_calibrated, FALSE)") == 1
    for reader in (
        gold / "shared" / "calibrated_summary.sql",
        gold / "hub" / "cpvo_views.sql",
        gold / "regional" / "cpvo_views.sql",
    ):
        reader_sql = reader.read_text(encoding="utf-8")
        assert "'CALIBRATED'" not in reader_sql, reader.name
        assert "judged_samples >" not in reader_sql, reader.name


@pytest.mark.sql_runner
def test_step3_eval_runs_verified_outcome_rate_requires_calibrated_judge() -> None:
    """`v_step3_eval_runs.verified_outcome_rate` is NULL for UNCALIBRATED and STALE_CALIBRATION, numeric for CALIBRATED."""
    stale_app = "judged-stale-app"
    with (
        open_regional_runner(source_region=_REGION) as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        spans: list[OTelGenAISpanRecord] = []
        verdicts: list[dict[str, object]] = []
        for app_id, tag, failing in (
            (_UNCALIBRATED, "s3u", None),
            (stale_app, "s3s", None),
            (_CALIBRATED, "s3c", 11),
        ):
            for i in range(12):
                tid, oid = f"tr-{tag}-{i:02d}", f"out-{tag}-{i:02d}"
                spans.append(
                    make_span(
                        tid,
                        f"sp-{tag}-{i:02d}",
                        app_id=app_id,
                        outcome_id=oid,
                        offset_s=len(spans),
                        base_time=BASE_TIME,
                    )
                )
                verdicts.append(
                    make_eval_result_row(
                        f"ver-{tag}-{i:02d}",
                        f"run-{tag}",
                        tid,
                        app_id,
                        passed=i != failing,
                        evaluated_at="2026-11-25T10:06:00+00:00",
                    )
                )
        populate_runner_from_spans(region, spans)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(
            region,
            _CALIBRATED,
            ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
            sampling_stratum="HEALTHY_POPULATION",
        )
        seed_sme_confusion(
            region,
            stale_app,
            ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
            sampling_stratum="HEALTHY_POPULATION",
        )
        region.conn.execute(
            "UPDATE agent_eval__sme_labels SET validation_expiry_date = '2020-01-01' "
            "WHERE apphub_application_id = ?",
            (stale_app,),
        )
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region=_REGION, from_time=WINDOW_FROM, to_time=WINDOW_TO
        )

        for label, runner in (("regional", region), ("hub", hub)):
            statuses = {
                str(r["apphub_application_id"]): str(r["calibration_status"])
                for r in _select_all(runner, "v_agent_eval_and_finops_summary")
            }
            assert statuses[_UNCALIBRATED] == "UNCALIBRATED", label
            assert statuses[stale_app] == "STALE_CALIBRATION", label
            assert statuses[_CALIBRATED] == "CALIBRATED", label

            runs = {
                str(r["apphub_application_id"]): r for r in _select_all(runner, "v_step3_eval_runs")
            }
            assert runs[_UNCALIBRATED]["verified_outcome_rate"] is None, label
            assert float(str(runs[_UNCALIBRATED]["rubric_pass_rate"])) == pytest.approx(1.0), label
            assert runs[stale_app]["verified_outcome_rate"] is None, label
            assert float(str(runs[stale_app]["rubric_pass_rate"])) == pytest.approx(1.0), label
            assert float(str(runs[_CALIBRATED]["verified_outcome_rate"])) == pytest.approx(
                11.0 / 12.0
            ), label


@pytest.mark.sql_runner
def test_cross_app_uncalibrated_failing_verdict_does_not_poison_calibrated_slice() -> None:
    """Across all 4 variants, a failing verdict from an uncalibrated app fails closed to NULL on the calibrated app's slice."""
    shared_outcome = "out-shared-cross-app"
    gym_app = "nonprod-judged-app"
    gym_outcome = "out-nonprod-verdict"
    with (
        open_regional_runner(source_region=_REGION) as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        spans: list[OTelGenAISpanRecord] = []
        events: list[dict[str, object]] = []
        verdicts: list[dict[str, object]] = []

        # Calibrated app: 12 passing outcomes + 1 trace participating in `shared_outcome`.
        for i in range(12):
            tid, oid = f"tr-xcal-{i:02d}", f"out-xcal-{i:02d}"
            spans.append(
                make_span(
                    tid,
                    f"sp-xcal-{i:02d}",
                    app_id=_CALIBRATED,
                    outcome_id=oid,
                    offset_s=i,
                    base_time=BASE_TIME,
                )
            )
            events.append(
                {
                    "event_id": f"ev-xcal-{i:02d}",
                    "event_time": "2026-11-25T10:05:00+00:00",
                    "event_type": "outcome.closed",
                    "source_system": "core_ledger",
                    "outcome_id": oid,
                    "trace_id": tid,
                    "payload_json": json.dumps(
                        {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
                    ),
                }
            )
            verdicts.append(
                make_eval_result_row(
                    f"ver-xcal-{i:02d}",
                    "run-xcal",
                    tid,
                    _CALIBRATED,
                    passed=True,
                    evaluated_at="2026-11-25T10:06:00+00:00",
                )
            )

        # Shared outcome: trace A on `_CALIBRATED` (passing), trace B on `_UNCALIBRATED` (FAILING verdict).
        spans.append(
            make_span(
                "tr-shared-cal",
                "sp-shared-cal",
                app_id=_CALIBRATED,
                outcome_id=shared_outcome,
                offset_s=30,
                base_time=BASE_TIME,
            )
        )
        spans.append(
            make_span(
                "tr-shared-uncal",
                "sp-shared-uncal",
                app_id=_UNCALIBRATED,
                outcome_id=shared_outcome,
                offset_s=31,
                base_time=BASE_TIME,
            )
        )
        events.append(
            {
                "event_id": "ev-shared-close",
                "event_time": "2026-11-25T10:05:00+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": shared_outcome,
                "trace_id": "tr-shared-cal",
                "payload_json": json.dumps(
                    {
                        "outcome_status": "succeeded",
                        "evaluation_score_label": "verified",
                        "outcome_owner": _CALIBRATED,
                    }
                ),
            }
        )
        verdicts.append(
            make_eval_result_row(
                "ver-shared-cal",
                "run-shared",
                "tr-shared-cal",
                _CALIBRATED,
                passed=True,
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
        )
        verdicts.append(
            make_eval_result_row(
                "ver-shared-uncal-fail",
                "run-shared",
                "tr-shared-uncal",
                _UNCALIBRATED,
                passed=False,
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
        )

        # Non-production trace with a failing verdict (`calibration_status = 'UNJUDGED'`, `judged_samples = 0`).
        spans.append(
            make_span(
                "tr-gym-fail",
                "sp-gym-fail",
                app_id=gym_app,
                outcome_id=gym_outcome,
                offset_s=40,
                base_time=BASE_TIME,
                attributes={"bq_eval.traffic_type": "agent_gym_eval"},
            )
        )
        events.append(
            {
                "event_id": "ev-gym-close",
                "event_time": "2026-11-25T10:05:00+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": gym_outcome,
                "trace_id": "tr-gym-fail",
                "payload_json": json.dumps(
                    {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
                ),
            }
        )
        verdicts.append(
            make_eval_result_row(
                "ver-gym-fail",
                "run-gym",
                "tr-gym-fail",
                gym_app,
                passed=False,
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
        )

        populate_runner_from_spans(region, spans)
        region.load_rows("silver_internal.workflow_events_sor", events, append=True)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(
            region,
            _CALIBRATED,
            ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
            sampling_stratum="HEALTHY_POPULATION",
        )
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region=_REGION, from_time=WINDOW_FROM, to_time=WINDOW_TO
        )

        rollups = {
            "live": _select_all(region, "v_live_outcome_rollup"),
            "staged": _select_all(region, "v_staged_outcome_rollup"),
            "hub": _select_all(hub, "v_hub_outcome_rollup"),
            "colocated-hub": _select_all(region, "v_hub_outcome_rollup"),
        }
        for variant_name, rows in rollups.items():
            shared_by_app = {
                str(r["apphub_application_id"]): r["is_verified"]
                for r in rows
                if r["outcome_id"] == shared_outcome
            }
            assert shared_by_app == {_CALIBRATED: None}, variant_name
            gym_rows = [r for r in rows if r["outcome_id"] == gym_outcome]
            assert len(gym_rows) == 1 and gym_rows[0]["is_verified"] is None, variant_name


@pytest.mark.sql_runner
def test_a1_step3_eval_runs_and_policy_nfr_gate_bind_verification_to_run_provenance() -> None:
    """`A-1`: rescoring traces with a calibrated snapshot never verifies an older stale-snapshot run."""
    spans = [
        make_span(
            f"tr-a1-{i:02d}",
            f"sp-a1-{i:02d}",
            app_id="a1-app",
            offset_s=i,
            attributes={"bq_eval.case_id": f"case-a1-{i:02d}"},
            base_time=BASE_TIME,
        )
        for i in range(12)
    ]
    verdicts: list[dict[str, object]] = []
    for i in range(12):
        verdicts.append(
            make_eval_result_row(
                f"ev-a1-old-{i:02d}",
                "run-stale",
                f"tr-a1-{i:02d}",
                "a1-app",
                sampling_stratum="HEALTHY_POPULATION",
                passed=True,
                judge_model_snapshot_id="gemini-3.8-flash-stale",
                evaluated_at="2026-11-25T10:05:00+00:00",
            )
            | {"case_id": f"case-a1-{i:02d}"}
        )
        verdicts.append(
            make_eval_result_row(
                f"ev-a1-new-{i:02d}",
                "run-cal",
                f"tr-a1-{i:02d}",
                "a1-app",
                sampling_stratum="HEALTHY_POPULATION",
                passed=i < 6,
                judge_model_snapshot_id="gemini-3.8-flash-001",
                evaluated_at="2026-11-25T10:10:00+00:00",
            )
            | {"case_id": f"case-a1-{i:02d}"}
        )
    with (
        open_regional_runner(source_region=_REGION) as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(region, spans)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(
            region,
            "a1-app",
            ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
            sampling_stratum="HEALTHY_POPULATION",
        )
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region=_REGION, from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        for label, runner in (("region", region), ("hub", hub)):
            runs = {
                str(r["eval_run_id"]): dict(r)
                for r in runner.query(
                    "SELECT eval_run_id, rubric_pass_rate, verified_outcome_rate "
                    "FROM `agent_eval.v_step3_eval_runs` WHERE apphub_application_id = 'a1-app'"
                ).rows
            }
            assert float(str(runs["run-stale"]["rubric_pass_rate"])) == pytest.approx(1.0), label
            assert runs["run-stale"]["verified_outcome_rate"] is None, label
            assert float(str(runs["run-cal"]["verified_outcome_rate"])) == pytest.approx(0.5), label

            gate = runner.query(
                "SELECT calibration_status, baseline_verified_outcomes, candidate_verified_outcomes, "
                "baseline_cpvo_usd, cpvo_delta_usd, baseline_cpvo_status, paired_cpvo_status "
                "FROM `agent_eval.v_step3_policy_nfr_gate` "
                "WHERE apphub_application_id = 'a1-app' "
                "AND baseline_run_id = 'run-stale' AND candidate_run_id = 'run-cal'"
            ).rows[0]
            assert gate["baseline_verified_outcomes"] is None, label
            assert gate["baseline_cpvo_usd"] is None, label
            assert gate["cpvo_delta_usd"] is None, label
            assert gate["baseline_cpvo_status"] == "UNCALIBRATED", label
            assert gate["paired_cpvo_status"] == "UNCALIBRATED", label
            assert int(str(gate["candidate_verified_outcomes"])) == 6, label
