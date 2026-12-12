"""Parity tests for unified verified-outcome roll-up, links, multi-outcome verdicts, and 720h look-back."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import FinOpsTrafficType, GenAISpanKind, OTelGenAISpanRecord
from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix
from bq_eval.core.engine.cost import compute_span_cost_usd
from bq_eval.demo.capacity_offline import load_corpus_bundle as _load_corpus_bundle
from bq_eval.deploy.engine.bootstrap import render_bootstrap_statements
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import (
    BRONZE_LOG_EXTRA_COLS,
    BRONZE_SPAN_EXTRA_COLS,
    SHAPE3_EXTRA_COLS,
    copy_runner,
    populate_runner_from_spans,
)
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import make_eval_result_row, make_span, seed_sme_confusion
from tests.support import CALIBRATING_LABELS, calibrating_traffic, open_isolated_gold_hub_runner

_SUMMARY_VIEWS: tuple[str, ...] = (
    "agent_eval.v_agent_eval_and_finops_summary",
    "agent_eval.v_staged_agent_eval_and_finops_summary",
    "agent_eval.v_hub_agent_eval_and_finops_summary",
)
_CPVO_METRICS: tuple[str, ...] = (
    "total_outcomes",
    "verified_outcomes",
    "unverified_or_failed_outcomes",
    "unpriced_spans",
    "measured_model_cost_usd",
    "measured_judge_cost_usd",
    "estimated_infra_cost_usd",
    "total_ai_cost_usd",
    "total_cost_with_infra_usd",
    "cost_per_verified_outcome_ai_usd",
    "ai_cost_per_verified_outcome_usd",
    "cost_per_verified_outcome_usd",
    "cpvo_status",
)


_720H_TEMPLATE: OfflineSqlRunner | None = None


def _get_720h_template() -> OfflineSqlRunner:
    global _720H_TEMPLATE
    if _720H_TEMPLATE is not None:
        return _720H_TEMPLATE
    tmpl = OfflineSqlRunner(RunnerConfig(default_dataset="agent_eval"))
    tmpl.load_rows("obs_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
    tmpl.load_rows("platform_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
    tmpl.load_rows("obs_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
    tmpl.load_rows("platform_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
    tmpl.load_rows("silver_restricted.shape3_payloads", (), extra_columns=SHAPE3_EXTRA_COLS)
    for _, stmt in render_bootstrap_statements(
        DeploySettings(
            mode="gold",
            project_id="showcase-project",
            platform_traces_dataset_id="platform_traces",
            platform_traces_table_id="_AllSpans",
            platform_logs_dataset_id="platform_logs",
            platform_logs_table_id="_AllLogs",
            gold_lookback_hours=720,
        )
    ):
        tmpl.register_sql(stmt)
    tmpl.clear_temp_stages()
    _720H_TEMPLATE = tmpl
    return tmpl


def _open_720h_gold_runner(
    *,
    current_date_utc: str = "2026-11-25",
    current_timestamp_utc: str = "2026-11-25T12:00:00+00:00",
) -> OfflineSqlRunner:
    """Clone full `bootstrap --mode gold` with deployment-default 720-hour look-back."""
    return copy_runner(
        _get_720h_template(),
        RunnerConfig(
            current_date_utc=current_date_utc,
            current_timestamp_utc=current_timestamp_utc,
            default_dataset="agent_eval",
        ),
    )


def _assert_row_equal(
    actual: Mapping[str, Any],
    expected: Mapping[str, Any],
    columns: Sequence[str],
    *,
    context: str,
) -> None:
    for col in columns:
        lhs = actual[col]
        rhs = expected[col]
        if lhs is None or rhs is None:
            assert lhs is None and rhs is None, f"{context}.{col}: {lhs!r} != {rhs!r}"
        elif isinstance(lhs, (int, float)) and isinstance(rhs, (int, float)):
            assert float(lhs) == pytest.approx(float(rhs), rel=1e-9, abs=1e-12), (
                f"{context}.{col}: {lhs!r} != {rhs!r}"
            )
        else:
            assert lhs == rhs, f"{context}.{col}: {lhs!r} != {rhs!r}"


def _query_by_app(
    runner: OfflineSqlRunner, view_name: str
) -> tuple[tuple[str, ...], dict[str, dict[str, Any]]]:
    res = runner.query(f"SELECT * FROM `{view_name}` ORDER BY apphub_application_id")  # noqa: S608
    return res.columns, {str(r["apphub_application_id"]): dict(r) for r in res.rows}


def _query_slice_cpvo(
    runner: OfflineSqlRunner,
    view_name: str,
) -> dict[tuple[str, str, str], dict[str, Any]]:
    res = runner.query(
        f"SELECT * FROM `{view_name}` ORDER BY apphub_application_id, source_mode, agent_name"  # noqa: S608
    )
    return {
        (str(r["apphub_application_id"]), str(r["source_mode"]), str(r["agent_name"])): dict(r)
        for r in res.rows
    }


def _aggregate_rollup_by_app(runner: OfflineSqlRunner, view_name: str) -> dict[str, dict[str, Any]]:
    # Same reading as the cost-per-outcome views: one outcome of unknown verification makes the count unknown.
    verified = (
        "IF(LOGICAL_OR(is_verified IS NULL), NULL, "
        "COUNT(DISTINCT IF(is_verified, outcome_id, NULL)))"
    )
    res = runner.query(
        f"SELECT apphub_application_id, "  # noqa: S608
        "COUNT(DISTINCT outcome_id) AS total_outcomes, "
        f"{verified} AS verified_outcomes, "
        f"COUNT(DISTINCT outcome_id) - {verified} AS unverified_or_failed_outcomes, "
        "SUM(unpriced_spans) AS unpriced_spans, "
        "IF(LOGICAL_OR(has_unpriced), NULL, SUM(measured_model_cost_usd)) AS measured_model_cost_usd, "
        "IF(LOGICAL_OR(has_unpriced), NULL, SUM(measured_judge_cost_usd)) AS measured_judge_cost_usd, "
        "SUM(estimated_infra_cost_usd) AS estimated_infra_cost_usd, "
        "IF(LOGICAL_OR(has_unpriced), NULL, SUM(measured_model_cost_usd + measured_judge_cost_usd)) "
        "  AS total_ai_cost_usd, "
        "IF(LOGICAL_OR(has_unpriced), NULL, "
        "  SUM(measured_model_cost_usd + measured_judge_cost_usd + estimated_infra_cost_usd + bq_query_cost_usd)) "
        "  AS total_cost_with_infra_usd, "
        "IF(LOGICAL_OR(has_unpriced), NULL, "
        "  SAFE_DIVIDE(SUM(measured_model_cost_usd + measured_judge_cost_usd), "
        f"    NULLIF({verified}, 0))) "
        "  AS cost_per_verified_outcome_ai_usd, "
        "IF(LOGICAL_OR(has_unpriced), NULL, "
        "  SAFE_DIVIDE(SUM(measured_model_cost_usd + measured_judge_cost_usd), "
        f"    NULLIF({verified}, 0))) "
        "  AS ai_cost_per_verified_outcome_usd, "
        "IF(LOGICAL_OR(has_unpriced), NULL, "
        "  SAFE_DIVIDE(SUM(measured_model_cost_usd + measured_judge_cost_usd + estimated_infra_cost_usd + bq_query_cost_usd), "
        f"    NULLIF({verified}, 0))) "
        "  AS cost_per_verified_outcome_usd, "
        f"CASE WHEN {verified} IS NULL THEN 'UNCALIBRATED' "
        f"WHEN COUNT(DISTINCT outcome_id) > 0 AND {verified} = 0 THEN 'ZERO_VERIFIED_OUTCOMES' "
        f"WHEN {verified} > 0 AND NOT LOGICAL_OR(has_unpriced) THEN 'VALID' "
        "ELSE 'UNCALIBRATED' END AS cpvo_status "
        f"FROM `{view_name}` GROUP BY 1 ORDER BY 1"
    )
    return {str(r["apphub_application_id"]): dict(r) for r in res.rows}


def _query_hub_cpvo_by_app(runner: OfflineSqlRunner) -> dict[str, dict[str, Any]]:
    res = runner.query(
        "SELECT * FROM `agent_eval.v_hub_cost_per_verified_outcome` ORDER BY apphub_application_id"
    )
    return {str(r["apphub_application_id"]): dict(r) for r in res.rows}


def _close_event(
    event_id: str,
    outcome_id: str,
    trace_id: str | None,
    *,
    event_time: str = "2026-11-25T10:05:00+00:00",
) -> dict[str, object]:
    return {
        "event_id": event_id,
        "event_time": event_time,
        "event_type": "outcome.closed",
        "source_system": "core_ledger",
        "outcome_id": outcome_id,
        "trace_id": trace_id,
        "payload_json": json.dumps(
            {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
        ),
    }


def _link_event(
    event_id: str,
    primary_outcome_id: str,
    linked_outcome_id: str,
    trace_id: str,
) -> dict[str, object]:
    return {
        "event_id": event_id,
        "event_time": "2026-11-25T10:05:00+00:00",
        "event_type": "outcome.linked",
        "source_system": "core_ledger",
        "outcome_id": primary_outcome_id,
        "trace_id": trace_id,
        "payload_json": json.dumps({"linked_outcome_id": linked_outcome_id}),
    }


@pytest.mark.slow
@pytest.mark.parametrize("corpus", ("m2-live", "golden-4app", "retail-2app"))
def test_all_bundled_corpora_36_column_parity_with_720h_lookback(
    corpus: Literal["m2-live", "golden-4app", "retail-2app"],
) -> None:
    """Live, staged, and hub agree across all 36 summary columns and all 3 CPVO views on every bundled corpus."""
    bundle = _load_corpus_bundle(corpus, None)
    min_ts = min(s.start_time for s in bundle.spans) - timedelta(minutes=5)
    max_ts = max(s.end_time for s in bundle.spans) + timedelta(minutes=15)

    with _open_720h_gold_runner() as runner:
        populate_runner_from_spans(runner, bundle.spans)
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            min_ts.isoformat(),
            max_ts.isoformat(),
        )

        cols_live, live_rows = _query_by_app(runner, _SUMMARY_VIEWS[0])
        cols_staged, staged_rows = _query_by_app(runner, _SUMMARY_VIEWS[1])
        cols_hub, hub_rows = _query_by_app(runner, _SUMMARY_VIEWS[2])
        assert cols_live == cols_staged == cols_hub
        assert len(cols_live) == 39
        assert set(live_rows) == set(staged_rows) == set(hub_rows)
        for app_id in sorted(live_rows):
            _assert_row_equal(
                staged_rows[app_id],
                live_rows[app_id],
                cols_live,
                context=f"{corpus}/{app_id}/staged",
            )
            _assert_row_equal(
                hub_rows[app_id], live_rows[app_id], cols_live, context=f"{corpus}/{app_id}/hub"
            )

        live_rollup_cpvo = _aggregate_rollup_by_app(runner, "agent_eval.v_live_outcome_rollup")
        staged_rollup_cpvo = _aggregate_rollup_by_app(runner, "agent_eval.v_staged_outcome_rollup")
        hub_cpvo = _query_hub_cpvo_by_app(runner)
        ent_slices = _query_slice_cpvo(runner, "agent_eval.v_enterprise_cost_per_verified_outcome")
        compat_slices = _query_slice_cpvo(runner, "agent_eval.v_cost_per_verified_outcome")
        assert set(live_rollup_cpvo) == set(staged_rollup_cpvo) == set(hub_cpvo)
        assert set(ent_slices) == set(compat_slices)
        for key in sorted(ent_slices):
            _assert_row_equal(
                compat_slices[key], ent_slices[key], _CPVO_METRICS, context=f"{corpus}/{key}/compat"
            )
        for app_id in sorted(live_rollup_cpvo):
            _assert_row_equal(
                staged_rollup_cpvo[app_id],
                live_rollup_cpvo[app_id],
                _CPVO_METRICS,
                context=f"{corpus}/{app_id}/staged_cpvo",
            )
            _assert_row_equal(
                hub_cpvo[app_id],
                live_rollup_cpvo[app_id],
                _CPVO_METRICS,
                context=f"{corpus}/{app_id}/hub_cpvo",
            )

        if corpus == "m2-live":
            meridian = live_rows["meridian-loan-consolidation"]
            assert int(str(meridian["outcome_total_count"])) == 18
            assert int(str(meridian["outcome_verified_count"])) == 10
            assert int(str(hub_cpvo["meridian-loan-consolidation"]["verified_outcomes"])) == 10


def _build_links_multi_outcome_fixture() -> tuple[
    list[OTelGenAISpanRecord],
    list[dict[str, object]],
    list[BqQueryCostRow],
    list[dict[str, object]],
    float,
    float,
]:
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    basic_specs = (
        ("tr-lc-p1", "sp-lc-p1", "links-closed", "out-lc-P", 0),
        ("tr-lc-p2", "sp-lc-p2", "links-closed", "out-lc-P", 5),
        ("tr-lc-a", "sp-lc-a", "links-closed", "out-lc-A", 10),
        ("tr-lc-b", "sp-lc-b", "links-closed", "out-lc-B", 15),
        ("tr-lu-p", "sp-lu-p", "links-unclosed", "out-lu-P", 20),
        ("tr-mo-1", "sp-mo-root", "multi-out-app", "out-mo-X", 30),
        ("tr-sj-1", "sp-sj-model", "span-judge-app", "out-sj-1", 40),
    )
    spans: list[OTelGenAISpanRecord] = [
        *[
            make_span(tr, sp, app_id=app, outcome_id=oid, offset_s=off, base_time=base)
            for tr, sp, app, oid, off in basic_specs
        ],
        make_span(
            "tr-mo-1",
            "sp-mo-tool",
            parent_span_id="sp-mo-root",
            span_kind=GenAISpanKind.EXECUTE_TOOL,
            app_id="multi-out-app",
            outcome_id="out-mo-Y",
            model_name="none",
            tool_name="lookup_ledger",
            input_tokens=0,
            cached_input_tokens=0,
            output_tokens=0,
            thinking_tokens=0,
            offset_s=31,
            base_time=base,
        ),
        make_span(
            "tr-sj-judge",
            "sp-sj-judge",
            app_id="span-judge-app",
            outcome_id="out-sj-1",
            finops_traffic_type=FinOpsTrafficType.AUTORATER_JUDGE,
            input_tokens=5000,
            cached_input_tokens=0,
            output_tokens=500,
            thinking_tokens=0,
            offset_s=41,
            base_time=base,
        ),
    ]
    events = [
        _close_event("ev-lc-P", "out-lc-P", "tr-lc-p1"),
        _close_event("ev-lc-A", "out-lc-A", "tr-lc-a"),
        _close_event("ev-lc-B", "out-lc-B", "tr-lc-b"),
        _link_event("ev-lc-PA", "out-lc-P", "out-lc-A", "tr-lc-p1"),
        _link_event("ev-lc-PB", "out-lc-P", "out-lc-B", "tr-lc-p1"),
        _close_event("ev-lu-P", "out-lu-P", "tr-lu-p"),
        _link_event("ev-lu-1", "out-lu-P", "out-lu-U1", "tr-lu-p"),
        _link_event("ev-lu-2", "out-lu-P", "out-lu-U2", "tr-lu-p"),
        _close_event("ev-mo-X", "out-mo-X", "tr-mo-1"),
        _close_event("ev-mo-Y", "out-mo-Y", "tr-mo-1"),
        _close_event("ev-sj-1", "out-sj-1", "tr-sj-1"),
    ]
    bq_jobs = [
        BqQueryCostRow(
            job_id="job-lc-1",
            apphub_application_id="links-closed",
            outcome_id="out-lc-A",
            total_bytes_billed=1024**3,
            total_slot_ms=500,
            pricing_mode="on_demand",
            query_cost_usd=0.01,
        )
    ]
    late_verdicts = [
        make_eval_result_row(
            "ev-mo-fail",
            "run-late",
            "tr-mo-1",
            "multi-out-app",
            passed=False,
            input_tokens=600,
            output_tokens=60,
            evaluated_at="2026-11-25T10:20:00+00:00",
        ),
        make_eval_result_row(
            "ev-sj-pass",
            "run-late",
            "tr-sj-1",
            "span-judge-app",
            passed=True,
            input_tokens=400,
            output_tokens=40,
            evaluated_at="2026-11-25T10:20:00+00:00",
        ),
    ]
    # A failing verdict counts only from a calibrated judge: without this traffic and the review labels
    # seeded by the test, the outcomes of `multi-out-app` would be unknown instead of failed.
    calibrating_spans, calibrating_verdicts = calibrating_traffic(
        "multi-out-app", tag="mo", base_time=base
    )
    spans.extend(calibrating_spans)
    late_verdicts.extend(calibrating_verdicts)
    spans_by_id = {s.span_id: s for s in spans}
    return (
        spans,
        events,
        bq_jobs,
        late_verdicts,
        compute_span_cost_usd(spans_by_id["sp-sj-model"]),
        compute_span_cost_usd(spans_by_id["sp-sj-judge"]),
    )


def _assert_all_modes_equal(
    cols: Sequence[str],
    summary_by_mode: Mapping[str, Mapping[str, Mapping[str, Any]]],
    cpvo_by_mode: Mapping[str, Mapping[str, Mapping[str, Any]]],
) -> None:
    live_sum = summary_by_mode["live"]
    live_cpvo = cpvo_by_mode["live"]
    for label, rows in summary_by_mode.items():
        assert set(rows) == set(live_sum), f"Summary app set mismatch for {label}"
        for app_id in sorted(live_sum):
            _assert_row_equal(rows[app_id], live_sum[app_id], cols, context=f"{app_id}/{label}")
    for label, rows in cpvo_by_mode.items():
        assert set(rows) == set(live_cpvo), f"CPVO app set mismatch for {label}"
        for app_id in sorted(live_cpvo):
            _assert_row_equal(
                rows[app_id], live_cpvo[app_id], _CPVO_METRICS, context=f"{app_id}/{label}_cpvo"
            )


@pytest.mark.sql_runner
def test_links_multi_outcome_verdicts_and_span_judge_parity_on_isolated_hub() -> None:
    """Closed/unclosed outcome links, multi-outcome trace verdicts, and hub span-level judge cost match across all modes."""
    spans, events, bq_jobs, late_verdicts, expected_sj_model_usd, expected_sj_judge_usd = (
        _build_links_multi_outcome_fixture()
    )

    with _open_720h_gold_runner() as region:
        populate_runner_from_spans(region, spans, bq_query_jobs=bq_jobs)
        region.load_rows("silver_internal.workflow_events_sor", events, append=True)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T09:00:00+00:00",
            "2026-11-25T11:00:00+00:00",
        )
        region.load_rows("agent_eval_internal.eval_results", late_verdicts, append=True)
        seed_sme_confusion(region, "multi-out-app", CALIBRATING_LABELS)

        cols_live, live_rows = _query_by_app(region, _SUMMARY_VIEWS[0])
        _, staged_rows = _query_by_app(region, _SUMMARY_VIEWS[1])
        _, coloc_hub_rows = _query_by_app(region, _SUMMARY_VIEWS[2])
        live_rollup_cpvo = _aggregate_rollup_by_app(region, "agent_eval.v_live_outcome_rollup")
        staged_rollup_cpvo = _aggregate_rollup_by_app(region, "agent_eval.v_staged_outcome_rollup")
        coloc_hub_cpvo = _query_hub_cpvo_by_app(region)
        ent_slices = _query_slice_cpvo(region, "agent_eval.v_enterprise_cost_per_verified_outcome")
        compat_slices = _query_slice_cpvo(region, "agent_eval.v_cost_per_verified_outcome")
        assert set(ent_slices) == set(compat_slices)
        for key in sorted(ent_slices):
            _assert_row_equal(
                compat_slices[key], ent_slices[key], _CPVO_METRICS, context=f"{key}/compat"
            )

        assert "unregistered_app" not in coloc_hub_rows
        assert int(str(live_rows["links-closed"]["outcome_total_count"])) == 2
        assert int(str(live_rows["links-closed"]["outcome_verified_count"])) == 2
        assert int(str(live_rows["links-unclosed"]["outcome_total_count"])) == 2
        assert int(str(live_rows["links-unclosed"]["outcome_verified_count"])) == 0
        assert live_rows["links-unclosed"]["outcome_cost_per_verified_usd"] is None
        assert int(str(live_rows["multi-out-app"]["outcome_total_count"])) == 2
        assert live_rows["multi-out-app"]["calibration_status"] == "CALIBRATED"
        assert int(str(live_rows["multi-out-app"]["outcome_verified_count"])) == 0
        assert live_rows["multi-out-app"]["outcome_cost_per_verified_usd"] is None

        # Span-level judge cost must stay separated from model cost and absorb smaller eval_results judge cost (1x, not 2x).
        sj_cpvo = coloc_hub_cpvo["span-judge-app"]
        assert float(str(sj_cpvo["measured_model_cost_usd"])) == pytest.approx(
            expected_sj_model_usd, abs=1e-12
        )
        assert float(str(sj_cpvo["measured_judge_cost_usd"])) == pytest.approx(
            expected_sj_judge_usd, abs=1e-12
        )
        assert float(str(sj_cpvo["total_ai_cost_usd"])) == pytest.approx(
            expected_sj_model_usd + expected_sj_judge_usd, abs=1e-12
        )

        with open_isolated_gold_hub_runner() as hub:
            # The transfer reads the regional hand-off dataset only: verdicts written after restricted
            # staging, query jobs and catalogues cross once open staging has published them.
            region.call_procedure(
                "agent_eval.refresh_gold_open_staging",
                "2026-11-25T09:00:00+00:00",
                "2026-11-25T11:00:00+00:00",
            )
            transfer_region_to_hub_offline(
                region,
                hub,
                source_region="local",
                from_time="2026-11-25T09:00:00+00:00",
                to_time="2026-11-25T11:00:00+00:00",
            )
            _, iso_hub_rows = _query_by_app(hub, "agent_eval.v_agent_eval_and_finops_summary")
            iso_hub_cpvo = _query_hub_cpvo_by_app(hub)
            _assert_all_modes_equal(
                cols_live,
                {
                    "live": live_rows,
                    "staged": staged_rows,
                    "coloc_hub": coloc_hub_rows,
                    "iso_hub": iso_hub_rows,
                },
                {
                    "live": live_rollup_cpvo,
                    "staged": staged_rollup_cpvo,
                    "coloc_hub": coloc_hub_cpvo,
                    "iso_hub": iso_hub_cpvo,
                },
            )


def _build_720h_lookback_fixtures() -> tuple[
    list[OTelGenAISpanRecord], list[dict[str, object]], list[dict[str, object]]
]:
    old_base = datetime(2026, 10, 1, 10, 0, 0, tzinfo=UTC)
    boundary_base = datetime(2026, 10, 26, 11, 0, 0, tzinfo=UTC)
    new_base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        *[
            make_span(
                f"tr-old-{i}",
                f"sp-old-{i}",
                app_id="window-app",
                outcome_id=f"out-old-{i}",
                offset_s=i,
                base_time=old_base,
            )
            for i in range(4)
        ],
        make_span(
            "tr-old-4",
            "sp-old-4",
            app_id="window-app",
            outcome_id="out-old-4",
            offset_s=0,
            base_time=boundary_base,
        ),
        *[
            make_span(
                f"tr-new-{i:02d}",
                f"sp-new-{i:02d}",
                app_id="window-app",
                outcome_id=f"out-new-{i:02d}",
                offset_s=i,
                base_time=new_base,
            )
            for i in range(12)
        ],
    ]
    events = [
        *[
            _close_event(
                f"ev-old-{i}",
                f"out-old-{i}",
                f"tr-old-{i}",
                event_time="2026-10-01T10:05:00+00:00",
            )
            for i in range(4)
        ],
        _close_event("ev-old-4", "out-old-4", "tr-old-4", event_time="2026-10-26T11:05:00+00:00"),
        *[
            _close_event(
                f"ev-new-{i:02d}",
                f"out-new-{i:02d}",
                f"tr-new-{i:02d}",
                event_time="2026-11-25T10:05:00+00:00",
            )
            for i in range(12)
        ],
    ]
    verdicts = [
        *[
            make_eval_result_row(
                f"ver-old-{i}",
                "run-old",
                f"tr-old-{i}",
                "window-app",
                evaluated_at="2026-10-01T10:10:00+00:00",
            )
            for i in range(4)
        ],
        make_eval_result_row(
            "ver-old-4",
            "run-boundary",
            "tr-old-4",
            "window-app",
            evaluated_at="2026-10-26T13:00:00+00:00",
        ),
        *[
            make_eval_result_row(
                f"ver-new-{i:02d}",
                "run-new",
                f"tr-new-{i:02d}",
                "window-app",
                evaluated_at="2026-11-25T10:10:00+00:00",
            )
            for i in range(12)
        ],
    ]
    return spans, events, verdicts


@pytest.mark.sql_runner
def test_720h_lookback_excludes_stale_staged_rows_without_orphan_verdict_trip() -> None:
    """With 720h look-back, staged/hub summaries and CPVO drop >30d rows and keep in-window apps CALIBRATED."""
    spans, events, verdicts = _build_720h_lookback_fixtures()
    with _open_720h_gold_runner() as runner:
        populate_runner_from_spans(runner, spans)
        runner.load_rows("silver_internal.workflow_events_sor", events, append=True)
        runner.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(
            runner,
            "window-app",
            ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
            sampling_stratum="HEALTHY_POPULATION",
        )
        # Stage stale Oct-1, boundary Oct-26 (-721h), and current Nov-25 windows into staged/hand-off tables.
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-10-01T09:00:00+00:00",
            "2026-10-01T11:00:00+00:00",
        )
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-10-26T10:00:00+00:00",
            "2026-10-26T12:00:00+00:00",
        )
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T09:00:00+00:00",
            "2026-11-25T11:00:00+00:00",
        )
        assert (
            len(runner.query("SELECT * FROM `agent_eval_handoff.gold_handoff_trace_eval`").rows)
            == 17
        )
        assert (
            len(runner.query("SELECT * FROM `agent_eval_handoff.gold_handoff_outcomes`").rows) == 17
        )

        cols_live, live_rows = _query_by_app(runner, _SUMMARY_VIEWS[0])
        _, staged_rows = _query_by_app(runner, _SUMMARY_VIEWS[1])
        _, hub_rows = _query_by_app(runner, _SUMMARY_VIEWS[2])
        assert int(str(live_rows["window-app"]["total_traces"])) == 12
        assert int(str(live_rows["window-app"]["outcome_total_count"])) == 12
        assert int(str(live_rows["window-app"]["outcome_verified_count"])) == 12
        assert live_rows["window-app"]["calibration_status"] == "CALIBRATED"
        _assert_row_equal(
            staged_rows["window-app"], live_rows["window-app"], cols_live, context="720h/staged"
        )
        _assert_row_equal(
            hub_rows["window-app"], live_rows["window-app"], cols_live, context="720h/hub"
        )

        live_rollup_cpvo = _aggregate_rollup_by_app(runner, "agent_eval.v_live_outcome_rollup")
        staged_rollup_cpvo = _aggregate_rollup_by_app(runner, "agent_eval.v_staged_outcome_rollup")
        hub_cpvo = _query_hub_cpvo_by_app(runner)
        ent_slices = _query_slice_cpvo(runner, "agent_eval.v_enterprise_cost_per_verified_outcome")
        compat_slices = _query_slice_cpvo(runner, "agent_eval.v_cost_per_verified_outcome")
        assert int(str(hub_cpvo["window-app"]["total_outcomes"])) == 12
        for key in sorted(ent_slices):
            _assert_row_equal(
                compat_slices[key], ent_slices[key], _CPVO_METRICS, context=f"720h/{key}/compat"
            )
        _assert_row_equal(
            staged_rollup_cpvo["window-app"],
            live_rollup_cpvo["window-app"],
            _CPVO_METRICS,
            context="720h/staged_cpvo",
        )
        _assert_row_equal(
            hub_cpvo["window-app"],
            live_rollup_cpvo["window-app"],
            _CPVO_METRICS,
            context="720h/hub_cpvo",
        )


@pytest.mark.sql_runner
def test_linked_primary_verdict_and_incremental_multi_window_and_cross_bu_fail_closed() -> None:
    """Verdicts stamped with linked primary `outcome_id`, multi-window outcomes, and cross-BU staging fail closed."""
    w1_base = datetime(2026, 11, 25, 10, 15, 0, tzinfo=UTC)
    w2_base = datetime(2026, 11, 25, 11, 15, 0, tzinfo=UTC)
    span_specs = (
        ("tr-pv-p", "sp-pv-p", "linked-verdict-app", "out-pv-P", 0, w1_base),
        ("tr-pv-a", "sp-pv-a", "linked-verdict-app", "out-pv-A", 5, w1_base),
        ("tr-pv-b", "sp-pv-b", "linked-verdict-app", "out-pv-B", 10, w1_base),
        ("tr-lr-1", "sp-lr-1", "long-run-app", "out-lr-1", 20, w1_base),
        ("tr-lr-2", "sp-lr-2", "long-run-app", "out-lr-1", 0, w2_base),
        ("tr-xbu-1", "sp-xbu-1", "bu-alpha-app", "out-xbu-1", 30, w1_base),
        ("tr-xbu-2", "sp-xbu-2", "bu-beta-app", "out-xbu-1", 35, w1_base),
    )
    spans = [
        make_span(tr, sp, app_id=app, outcome_id=oid, offset_s=off, base_time=bt)
        for tr, sp, app, oid, off, bt in span_specs
    ]
    # The failing verdict must come from a calibrated judge to fail the linked outcomes.
    calibrating_spans, calibrating_verdicts = calibrating_traffic(
        "linked-verdict-app", tag="pv", base_time=w1_base
    )
    spans.extend(calibrating_spans)
    events = [
        _close_event("ev-pv-P", "out-pv-P", "tr-pv-p", event_time="2026-11-25T10:20:00+00:00"),
        _close_event("ev-pv-A", "out-pv-A", "tr-pv-a", event_time="2026-11-25T10:20:00+00:00"),
        _close_event("ev-pv-B", "out-pv-B", "tr-pv-b", event_time="2026-11-25T10:20:00+00:00"),
        _link_event("ev-pv-PA", "out-pv-P", "out-pv-A", "tr-pv-p"),
        _link_event("ev-pv-PB", "out-pv-P", "out-pv-B", "tr-pv-p"),
        _close_event("ev-lr-close", "out-lr-1", "tr-lr-2", event_time="2026-11-25T11:20:00+00:00"),
        _close_event(
            "ev-xbu-close", "out-xbu-1", "tr-xbu-2", event_time="2026-11-25T10:25:00+00:00"
        ),
    ]
    verdicts = [
        make_eval_result_row(
            "ver-pv-fail",
            "run-pv",
            "tr-pv-p",
            "linked-verdict-app",
            outcome_id="out-pv-P",
            passed=False,
            input_tokens=600,
            output_tokens=60,
            evaluated_at="2026-11-25T10:25:00+00:00",
        ),
        *calibrating_verdicts,
    ]

    with _open_720h_gold_runner() as runner:
        populate_runner_from_spans(runner, spans)
        seed_sme_confusion(runner, "linked-verdict-app", CALIBRATING_LABELS)
        runner.conn.execute(
            "UPDATE silver_ref__app_registry SET business_unit = 'bu_alpha' WHERE app_id IN ('bu-alpha-app', 'long-run-app')"
        )
        runner.conn.execute(
            "UPDATE silver_ref__app_registry SET business_unit = 'bu_beta' WHERE app_id = 'bu-beta-app'"
        )
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {"principal_email": "runner@example.invalid", "business_unit": bu, "tenant_id": "*"}
                for bu in ("bu_alpha", "bu_beta")
            ],
            append=True,
        )
        runner.load_rows("silver_internal.workflow_events_sor", events, append=True)
        runner.load_rows("agent_eval_internal.eval_results", verdicts, append=True)

        # Stage Window 1 then Window 2 incrementally; Window 2 must preserve Trace 1 on `out-lr-1`.
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T10:00:00+00:00",
            "2026-11-25T11:00:00+00:00",
        )
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T11:00:00+00:00",
            "2026-11-25T12:00:00+00:00",
        )

        cols_live, live_rows = _query_by_app(runner, _SUMMARY_VIEWS[0])
        _, hub_rows = _query_by_app(runner, _SUMMARY_VIEWS[2])
        live_cpvo = _aggregate_rollup_by_app(runner, "agent_eval.v_live_outcome_rollup")
        hub_cpvo = _query_hub_cpvo_by_app(runner)

        # Linked primary verdict with populated `outcome_id='out-pv-P'` must fail BOTH linked targets + count 1x judge cost.
        assert int(str(live_rows["linked-verdict-app"]["outcome_total_count"])) == 2
        assert live_rows["linked-verdict-app"]["calibration_status"] == "CALIBRATED"
        assert int(str(live_rows["linked-verdict-app"]["outcome_verified_count"])) == 0
        assert float(str(hub_cpvo["linked-verdict-app"]["measured_judge_cost_usd"])) > 0.0
        _assert_row_equal(
            hub_rows["linked-verdict-app"],
            live_rows["linked-verdict-app"],
            cols_live,
            context="pv/hub",
        )
        _assert_row_equal(
            hub_cpvo["linked-verdict-app"],
            live_cpvo["linked-verdict-app"],
            _CPVO_METRICS,
            context="pv/cpvo",
        )

        # Multi-window long-running outcome must retain BOTH Trace 1 and Trace 2 costs and verify identically.
        assert int(str(live_rows["long-run-app"]["outcome_verified_count"])) == 1
        assert int(str(hub_cpvo["long-run-app"]["total_traces"])) == 2
        _assert_row_equal(
            hub_rows["long-run-app"], live_rows["long-run-app"], cols_live, context="lr/hub"
        )
        _assert_row_equal(
            hub_cpvo["long-run-app"], live_cpvo["long-run-app"], _CPVO_METRICS, context="lr/cpvo"
        )

        # Cross-BU outcome must fail closed (`business_unit IS NULL`) so a BU-scoped caller sees 0 staged rows.
        raw_xbu = runner.query(
            "SELECT business_unit, tenant_id FROM `agent_eval_internal.gold_staged_outcomes` WHERE outcome_id = 'out-xbu-1'"
        ).rows
        assert raw_xbu and all(
            r["business_unit"] is None and r["tenant_id"] is None for r in raw_xbu
        )
        runner.conn.execute(
            "DELETE FROM silver_internal__unit_entitlements WHERE business_unit = '__unowned__'"
        )
        assert (
            runner.query(
                "SELECT * FROM `agent_eval.v_staged_outcomes` WHERE outcome_id = 'out-lr-1'"
            ).rows
            != ()
        )
        assert (
            runner.query(
                "SELECT * FROM `agent_eval.v_staged_outcomes` WHERE outcome_id = 'out-xbu-1'"
            ).rows
            == ()
        )
        assert (
            runner.query(
                "SELECT * FROM `agent_eval.v_staged_outcome_traces` WHERE outcome_id = 'out-xbu-1'"
            ).rows
            == ()
        )
