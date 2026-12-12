"""Regression tests for out-of-order re-staging (`O1`) and duplicate threshold rows (`O2`)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import make_span
from tests.support import open_isolated_gold_hub_runner, open_regional_runner

_W1 = ("2026-11-25T09:00:00+00:00", "2026-11-25T11:00:00+00:00")
_W2 = ("2026-11-25T11:00:00+00:00", "2026-11-25T12:00:00+00:00")
_W3 = ("2026-11-25T12:00:00+00:00", "2026-11-25T13:00:00+00:00")
_T10 = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
_T1110 = datetime(2026, 11, 25, 11, 10, 0, tzinfo=UTC)
_BU = {"gcp.apphub.business_unit": "retail"}


def _stage(reg: OfflineSqlRunner, window: tuple[str, str], at_ts: str) -> None:
    reg.set_current_timestamp(at_ts)
    reg.call_procedure("agent_eval.refresh_gold_open_staging", *window)
    reg.call_procedure("agent_eval_internal.refresh_gold_restricted_staging", *window)


def _seed_four_outcomes(reg: OfflineSqlRunner, app_id: str) -> None:
    spans = [
        make_span(
            f"tr-{i}",
            f"sp-{i}",
            app_id=app_id,
            outcome_id=f"out-{i}",
            offset_s=i,
            base_time=_T10,
            attributes=_BU,
        )
        for i in range(4)
    ]
    populate_runner_from_spans(reg, spans)
    reg.load_rows(
        "silver_internal.workflow_events_sor",
        [
            {
                "event_id": f"ev-close-{i}",
                "event_time": "2026-11-25T10:05:00+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": f"out-{i}",
                "trace_id": f"tr-{i}",
                "payload_json": json.dumps(
                    {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
                ),
            }
            for i in range(4)
        ],
        append=True,
    )
    reg.load_rows(
        "agent_eval_internal.eval_results",
        [
            {
                "eval_id": f"ev-{i}",
                "eval_run_id": "run-1",
                "trace_id": f"tr-{i}",
                "apphub_application_id": app_id,
                "rubric_id": "groundedness_4pt_v1",
                "rubric_version": "1.0",
                "judge_model": "gemini-3.8-flash",
                "judge_model_snapshot_id": "gemini-3.8-flash-001",
                "judge_prompt_sha256": "test-prompt-sha256-v1",
                "seed": 42,
                "sampling_stratum": "CANARY_5PCT",
                "rule0_pass": True,
                "reasoning_trace": "PRIVATE",
                "ordinal_score": 4,
                "binary_pass": True,
                "judge_status": "SCORED",
                "judge_input_tokens": 300,
                "judge_output_tokens": 50,
                "judge_thinking_tokens": 0,
                "evaluated_at": "2026-11-25T10:06:00+00:00",
            }
            for i in range(4)
        ],
        append=True,
    )


@pytest.mark.slow
def test_restaging_older_window_preserves_later_merges_and_late_links() -> None:
    """Manual backfill of an earlier window never rewinds later outcome merges or late trace links."""
    app_id = "shared-app"
    with (
        open_regional_runner(source_region="us-central1") as us,
        open_regional_runner(source_region="europe-west1") as eu,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_four_outcomes(us, app_id)
        _seed_four_outcomes(eu, app_id)
        for reg, region_name in ((us, "us-central1"), (eu, "europe-west1")):
            _stage(reg, _W1, "2026-11-25T11:05:00+00:00")
            transfer_region_to_hub_offline(
                reg, hub, source_region=region_name, from_time=_W1[0], to_time=_W1[1]
            )

        late_span = make_span(
            "tr-late",
            "sp-late",
            app_id=app_id,
            outcome_id="out-1",
            base_time=_T1110,
            attributes=_BU,
        )
        base_spans = [
            make_span(
                f"tr-{i}",
                f"sp-{i}",
                app_id=app_id,
                outcome_id=f"out-{i}",
                offset_s=i,
                base_time=_T10,
                attributes=_BU,
            )
            for i in range(4)
        ]
        populate_runner_from_spans(us, [*base_spans, late_span])
        us.load_rows(
            "silver_internal.workflow_events_sor",
            [
                {
                    "event_id": "ev-link-merge",
                    "event_time": "2026-11-25T11:20:00+00:00",
                    "event_type": "outcome.linked",
                    "source_system": "core_ledger",
                    "outcome_id": "out-2",
                    "trace_id": "tr-2",
                    "payload_json": json.dumps({"linked_outcome_id": "out-3"}),
                }
            ],
            append=True,
        )
        us.conn.execute("DELETE FROM agent_eval_internal__eval_results WHERE eval_id = 'ev-0'")

        _stage(us, _W2, "2026-11-25T12:05:00+00:00")
        transfer_region_to_hub_offline(
            us, hub, source_region="us-central1", from_time=_W2[0], to_time=_W2[1]
        )
        cpvo_after_a = hub.query(
            "SELECT total_outcomes, verified_outcomes, total_traces, cost_per_verified_outcome_usd "
            "FROM `agent_eval.v_hub_cost_per_verified_outcome` WHERE source_region = 'us-central1'"
        ).rows
        assert len(cpvo_after_a) == 1
        assert int(str(cpvo_after_a[0]["total_outcomes"])) == 3
        assert int(str(cpvo_after_a[0]["total_traces"])) == 5

        _stage(us, _W1, "2026-11-25T12:10:00+00:00")
        transfer_region_to_hub_offline(
            us, hub, source_region="us-central1", from_time=_W3[0], to_time=_W3[1]
        )

        us_hub_outcomes = sorted(
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcomes` "
                "WHERE source_region = 'us-central1'"
            ).rows
        )
        assert us_hub_outcomes == ["out-0", "out-1", "out-3"]
        us_hub_links = sorted(
            (str(r["outcome_id"]), str(r["trace_id"]))
            for r in hub.query(
                "SELECT outcome_id, trace_id FROM `agent_eval_handoff.gold_handoff_outcome_traces` "
                "WHERE source_region = 'us-central1'"
            ).rows
        )
        assert us_hub_links == [
            ("out-0", "tr-0"),
            ("out-1", "tr-1"),
            ("out-1", "tr-late"),
            ("out-3", "tr-2"),
            ("out-3", "tr-3"),
        ]
        cpvo_after_b = hub.query(
            "SELECT total_outcomes, verified_outcomes, total_traces, cost_per_verified_outcome_usd "
            "FROM `agent_eval.v_hub_cost_per_verified_outcome` WHERE source_region = 'us-central1'"
        ).rows
        assert cpvo_after_b == cpvo_after_a
        eu_hub_outcomes = sorted(
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcomes` "
                "WHERE source_region = 'europe-west1'"
            ).rows
        )
        assert eu_hub_outcomes == ["out-0", "out-1", "out-2", "out-3"]


@pytest.mark.sql_runner
def test_duplicate_workload_thresholds_rows_do_not_fan_out_traces_or_cpvo() -> None:
    """Appending a newer `workload_thresholds` row keeps trace counts and CPVO strictly 1:1."""
    app_id = "thr-app"
    with open_regional_runner(source_region="us-central1") as reg:
        _seed_four_outcomes(reg, app_id)
        _stage(reg, _W1, "2026-11-25T11:05:00+00:00")

        base_gate = reg.query(
            "SELECT COUNT(*) AS n, COUNT(DISTINCT trace_id) AS d FROM `agent_eval.v_trace_sql_evaluation`"
        ).rows[0]
        assert int(str(base_gate["n"])) == 4 and int(str(base_gate["d"])) == 4
        # The judge of this seed scored without review labels, so the cost per verified outcome is
        # blank; the total cost would show a fan-out just as well.
        cpvo_query = (
            "SELECT total_cost_with_infra_usd, cost_per_verified_outcome_usd "  # noqa: S608
            "FROM `agent_eval.v_cost_per_verified_outcome` "
            f"WHERE apphub_application_id = '{app_id}'"
        )
        base_cpvo = dict(reg.query(cpvo_query).rows[0])
        assert base_cpvo["cost_per_verified_outcome_usd"] is None
        assert float(str(base_cpvo["total_cost_with_infra_usd"])) > 0.0
        base_thr = dict(
            reg.query(
                f"SELECT * FROM `agent_eval.workload_thresholds` WHERE apphub_application_id = '{app_id}'"  # noqa: S608
            ).rows[0]
        )
        newer_thr = {
            **base_thr,
            "sla_latency_ms": 9000.0,
            "updated_at": "2026-11-25T08:00:00+00:00",
        }
        reg.load_rows("agent_eval.workload_thresholds", [newer_thr], append=True)
        _stage(reg, _W1, "2026-11-25T11:10:00+00:00")

        for query in (
            "SELECT COUNT(*) AS n, COUNT(DISTINCT trace_id) AS d FROM `agent_eval.v_trace_sql_evaluation`",
            "SELECT COUNT(*) AS n, COUNT(DISTINCT trace_id) AS d FROM `agent_eval_handoff.gold_handoff_trace_eval`",
            "SELECT COUNT(*) AS n, COUNT(DISTINCT trace_id) AS d FROM `agent_eval_handoff.gold_handoff_open_waterfall`",
        ):
            row = reg.query(query).rows[0]
            assert int(str(row["n"])) == 4 and int(str(row["d"])) == 4, (query, row)

        summary_row = reg.query(
            f"SELECT total_traces FROM `agent_eval.v_staged_agent_eval_and_finops_summary` "  # noqa: S608
            f"WHERE apphub_application_id = '{app_id}'"
        ).rows[0]
        assert int(str(summary_row["total_traces"])) == 4
        after_cpvo = dict(reg.query(cpvo_query).rows[0])
        assert after_cpvo["cost_per_verified_outcome_usd"] is None
        assert float(str(after_cpvo["total_cost_with_infra_usd"])) == pytest.approx(
            float(str(base_cpvo["total_cost_with_infra_usd"]))
        )
        latest_sla = float(
            str(
                reg.query(
                    f"SELECT sla_latency_ms FROM `agent_eval.v_trace_sql_evaluation` "  # noqa: S608
                    f"WHERE apphub_application_id = '{app_id}' LIMIT 1"
                ).rows[0]["sla_latency_ms"]
            )
        )
        assert latest_sla == pytest.approx(9000.0)
