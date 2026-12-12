"""Counterparty spend classification, traffic priority, multi-rubric parity, and NFR policy gate SQL tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from tests.conftest import (
    SQL_DIR,
    eval_all_rubrics,
    eval_traces,
    make_eval_result_row,
    make_span,
    open_runner_for_spans,
)

pytestmark = pytest.mark.sql_runner


def test_deterministic_traffic_type_unjudged_rubric_and_multi_rubric_filter() -> None:
    """Explicit `finops_traffic_type` priority, `'groundedness_4pt_v1'` unjudged label, and multi-rubric parity."""
    gates_text = "".join(
        (SQL_DIR / "gold" / "regional" / name).read_text(encoding="utf-8")
        for name in ("eval_gates.sql", "trace_cost.sql")
    )
    assert "ANY_VALUE(w.finops_traffic_type)" not in gates_text
    assert "MAX(w.finops_traffic_type) AS primary_traffic_type" not in gates_text
    assert "WHEN 'production_inference' THEN 1" in gates_text

    base_dt = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    py_spans = [
        OTelGenAISpanRecord(
            trace_id="tr-unjudged",
            span_id="sp-u1",
            start_time=base_dt,
            end_time=base_dt + timedelta(seconds=1),
            latency_ms=500.0,
            gcp_apphub_application_id="unjudged-parity-app",
            input_tokens=4_000,
            cached_input_tokens=1_000,
            output_tokens=200,
        ),
        OTelGenAISpanRecord(
            trace_id="tr-multi",
            span_id="sp-m1",
            start_time=base_dt,
            end_time=base_dt + timedelta(seconds=1),
            latency_ms=500.0,
            gcp_apphub_application_id="multi-rubric-app",
            input_tokens=4_000,
            cached_input_tokens=1_000,
            output_tokens=200,
        ),
    ]
    all_rubs = eval_all_rubrics(
        spans=py_spans,
        judge_outcomes={"tr-multi": False},
        rubric_outcomes_by_id={"groundedness_4pt_v1": {"tr-multi": True}},
        rubric_id="escalation_policy_4pt_v1",
    )
    unjudged = eval_traces(spans=py_spans[:1])["unjudged-parity-app"]

    assert unjudged.rubric_id == "groundedness_4pt_v1"
    assert unjudged.calibration_status == "UNJUDGED"
    assert all_rubs[
        ("multi-rubric-app", "escalation_policy_4pt_v1")
    ].raw_judge_pass_rate == pytest.approx(0.0)
    assert all_rubs[
        ("multi-rubric-app", "groundedness_4pt_v1")
    ].raw_judge_pass_rate == pytest.approx(1.0)


def test_counterparty_classification_uses_explicit_flag_not_app_id_substring() -> None:
    """An internal app named `external-facing-chat` stays in CPVO; explicit flags route to `v_counterparty_spend`."""
    for sql_file in sorted((SQL_DIR / "gold").rglob("*.sql")):
        assert "LIKE '%external%'" not in sql_file.read_text(encoding="utf-8")

    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans: list[OTelGenAISpanRecord] = []
    for idx, (app_id, out_id, attrs) in enumerate(
        (
            ("external-facing-chat", "out-chat-1", {}),
            ("partner-carrier-hub", "out-ext-1", {}),
            ("attr-marked-partner", "out-ext-2", {"apphub.external": "true"}),
        )
    ):
        spans.extend(
            (
                make_span(
                    f"tr-{out_id}",
                    f"sp-{out_id}",
                    app_id=app_id,
                    outcome_id=out_id,
                    outcome_owner=app_id,
                    source_mode="A2A",
                    input_tokens=10_000,
                    cached_input_tokens=0,
                    output_tokens=500,
                    thinking_tokens=0,
                    offset_s=idx * 5,
                    attributes=attrs,
                    base_time=base,
                ),
                make_span(
                    f"tr-{out_id}",
                    f"sp-close-{out_id}",
                    parent_span_id=f"sp-{out_id}",
                    span_name="outcome.closed",
                    app_id=app_id,
                    outcome_id=out_id,
                    outcome_owner=app_id,
                    model_name="none",
                    input_tokens=0,
                    cached_input_tokens=0,
                    output_tokens=0,
                    thinking_tokens=0,
                    latency_ms=0.0,
                    offset_s=idx * 5 + 1,
                    attributes={"outcome.status": "succeeded", "outcome.verified": "true"},
                    base_time=base,
                ),
            )
        )

    with open_runner_for_spans(spans) as runner:
        runner.conn.execute(
            "UPDATE agent_eval__workload_thresholds "
            "SET is_external_counterparty = 1 WHERE apphub_application_id = 'partner-carrier-hub'"
        )
        cpvo_apps = {
            str(r["apphub_application_id"])
            for r in runner.query(
                "SELECT apphub_application_id FROM `agent_eval.v_enterprise_cost_per_verified_outcome`"
            ).rows
        }
        counterparty_apps = {
            str(r["apphub_application_id"])
            for r in runner.query(
                "SELECT apphub_application_id FROM `agent_eval.v_counterparty_spend`"
            ).rows
        }

    assert "external-facing-chat" in cpvo_apps
    assert "external-facing-chat" not in counterparty_apps
    assert counterparty_apps == {"partner-carrier-hub", "attr-marked-partner"}


def test_nfr_gate_needs_all_cases() -> None:
    """Missing or `REJECTED` candidate cases fail `passes_nfr_gate`, and pairing stays app-scoped."""
    base = datetime(2026, 11, 21, 11, 0, 0, tzinfo=UTC)
    spans = [make_span("tr-s33-base", "sp-s33-1", app_id="app-nfr", base_time=base)]
    with open_runner_for_spans(spans, current_date_utc="2026-11-21") as runner:

        def _row(
            eid: str, run: str, cid: str, app: str = "app-nfr", *, rejected: bool = False
        ) -> dict[str, object]:
            return {
                **make_eval_result_row(
                    eid, run, f"t-{eid}", app, evaluated_at="2026-11-21T11:10:00+00:00"
                ),
                "case_id": cid,
                "ordinal_score": None if rejected else 4,
                "binary_pass": None if rejected else True,
                "judge_status": "REJECTED" if rejected else "SCORED",
            }

        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                _row("b1", "run-base", "case-1"),
                _row("b2", "run-base", "case-2"),
                _row("b3", "run-base", "case-3"),
                _row("c1", "run-cand", "case-1"),
                _row("c2", "run-cand", "case-2", rejected=True),
                _row("x3", "run-cand", "case-3", app="app-other"),
            ],
            append=False,
        )
        nfr = runner.query(
            "SELECT * FROM `agent_eval.v_step3_policy_nfr_gate` WHERE apphub_application_id = 'app-nfr'"
        ).rows[0]
        assert int(str(nfr["paired_traces"])) == 1
        assert int(str(nfr["missing_or_unscored_candidates"])) == 2
        assert int(str(nfr["passes_nfr_gate"])) == 0
        # Supplying scored passes at a later evaluated_at for case-2 and case-3 flips the gate to PASS.
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                {**_row("c2ok", "run-cand", "case-2"), "evaluated_at": "2026-11-21T11:15:00+00:00"},
                {**_row("c3ok", "run-cand", "case-3"), "evaluated_at": "2026-11-21T11:15:00+00:00"},
            ],
            append=True,
        )
        nfr_ok = runner.query(
            "SELECT * FROM `agent_eval.v_step3_policy_nfr_gate` WHERE apphub_application_id = 'app-nfr'"
        ).rows[0]
        assert int(str(nfr_ok["paired_traces"])) == 3
        assert int(str(nfr_ok["missing_or_unscored_candidates"])) == 0
        assert int(str(nfr_ok["passes_nfr_gate"])) == 1
