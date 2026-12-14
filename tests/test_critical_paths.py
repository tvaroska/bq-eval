"""Gold-on-Silver statistical calibration parity, boundary-safe CIs, ADR-049 agreement gates & outcome guards."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from bq_eval.core.contract.otel import (
    GenAISpanKind,
    OTelGenAISpanRecord,
    _resolve_application_id,
)
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.engine.calibration import (
    _rogan_gladen_wilson_ci,
    _StratifiedCiContext,
    build_calibration_result,
    compute_gwet_ac2,
    evaluate_calibration_agreement_gate,
    rogan_gladen_calibrate,
    stratified_rogan_gladen_calibrate,
    stratum_specific_rogan_gladen_calibrate,
)
from bq_eval.core.engine.sql_eval import (
    build_ai_evaluate_agent_sql,
    build_ai_generate_table_judge_sql,
)
from bq_eval.demo.golden_seeds import build_golden_seed_templates
from bq_eval.demo.loadgen import evaluate_time_shifted_corpus, generate_time_shifted_corpus
from bq_eval.finops.contract.results import ModelOption
from bq_eval.finops.engine.spend import (
    allocate_focus_two_pool_chargeback,
    compute_pareto_frontier,
)
from tests.conftest import (
    eval_traces,
    make_eval_result_row,
    make_raw_bronze_span,
    make_span,
    open_runner_for_spans,
    seed_sme_confusion,
)

_BASE_TS = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)


def _span_batch(
    prefix: str,
    app_id: str,
    count: int,
    *,
    latency_ms: float = 400.0,
    attrs: dict[str, object] | None = None,
) -> list[OTelGenAISpanRecord]:
    offset0 = 200 if latency_ms >= 5000.0 else 0
    return [
        make_span(
            f"tr-{prefix}-{i:03d}",
            f"sp-{prefix}-{i:03d}",
            app_id=app_id,
            latency_ms=latency_ms,
            offset_s=offset0 + i,
            attributes=attrs,
            base_time=_BASE_TS,
        )
        for i in range(count)
    ]


@pytest.mark.sql_runner
def test_silver_gold_rogan_gladen_and_gwet_ac2_exact_parity() -> None:
    """Silver + Gold SQL views match Python Rogan-Gladen + 95% CI + Gwet's AC2 within 1e-12."""
    spans = [make_span(f"trace-cal-{i:03d}", f"span-cal-{i:03d}", offset_s=i) for i in range(25)]
    judge_outcomes = {f"trace-cal-{i:03d}": (i < 22) for i in range(25)}
    sme_pairs: list[tuple[int, int]] = [
        (4, 4),
        (4, 4),
        (4, 3),
        (3, 4),
        (3, 3),
        (3, 3),
        (4, 4),
        (3, 3),
        (4, 4),
        (3, 2),
        (2, 2),
        (2, 1),
        (1, 1),
        (1, 2),
        (2, 3),
        (4, 4),
        (3, 3),
        (4, 4),
        (1, 1),
        (2, 2),
    ]
    human_scores = [h for h, _ in sme_pairs]
    judge_scores = [j for _, j in sme_pairs]

    summary = eval_traces(
        spans=spans,
        judge_outcomes=judge_outcomes,
        sme_ordinal_pairs=sme_pairs,
    )["critical-app"]

    py_cal = build_calibration_result(
        human_ordinal_scores=human_scores,
        judge_ordinal_scores=judge_scores,
        observed_pass_rate=22 / 25,
        sample_size=25,
        risk_tier="RL-3b",
        rater_a_ordinal_scores=human_scores,
        rater_b_ordinal_scores=human_scores,
    )

    assert summary.calibration_status == "CALIBRATED"
    assert py_cal.rogan_gladen is not None
    assert summary.calibrated_pass_rate == pytest.approx(
        py_cal.rogan_gladen.calibrated_pass_rate, abs=1e-12
    )
    assert summary.calibrated_ci_95_lower == pytest.approx(
        py_cal.rogan_gladen.ci_95_lower, abs=1e-12
    )
    assert summary.calibrated_ci_95_upper == pytest.approx(
        py_cal.rogan_gladen.ci_95_upper, abs=1e-12
    )
    assert summary.gwet_ac2 == pytest.approx(py_cal.gwet_ac2, abs=1e-12)
    assert summary.passes_irr_gate is py_cal.passes_irr_gate
    assert summary.gwet_ac2 == pytest.approx(
        compute_gwet_ac2(human_scores, judge_scores), abs=1e-12
    )


@pytest.mark.sql_runner
def test_uncalibrated_youden_j_guard_in_python_and_sql() -> None:
    """When Youden's J <= 1e-6, Python raises ValueError and Gold SQL fails closed to UNCALIBRATED."""
    uncalibrated_cm = ConfusionMatrix(tp=5, fn=5, tn=5, fp=5)
    with pytest.raises(ValueError, match="uncalibrated"):
        rogan_gladen_calibrate(
            observed_pass_rate=0.80,
            sample_size=20,
            confusion=uncalibrated_cm,
            risk_tier="RL-3b",
        )

    spans = [make_span(f"tr-unc-{i}", f"sp-unc-{i}", offset_s=i) for i in range(12)]
    outcomes = {f"tr-unc-{i}": True for i in range(12)}
    summary = eval_traces(
        spans=spans,
        judge_outcomes=outcomes,
        sme_confusion=uncalibrated_cm,
    )["critical-app"]
    assert summary.calibration_status == "UNCALIBRATED"
    assert summary.calibrated_pass_rate is None
    assert summary.calibrated_ci_95_lower is None
    assert summary.calibrated_ci_95_upper is None
    assert summary.cost_per_verified_outcome_usd is None


@pytest.mark.sql_runner
def test_rule0_tool_loop_and_template16_real_9_tool_spans() -> None:
    """Template 16 emits 9 OK execute_tool spans and fails Step 1 strictly via tool_call_count <= 8."""
    templates = build_golden_seed_templates()
    t16 = next(t for t in templates if t.base_trace_id == "seed-audit-004")
    tool_spans = [s for s in t16.spans if s.span_kind == GenAISpanKind.EXECUTE_TOOL]
    assert len(tool_spans) == 9
    assert all(s.rule0_pass and s.status_code == "OK" for s in t16.spans)
    assert all(s.tool_call_status == "SUCCESS" for s in tool_spans)

    now = datetime(2026, 11, 14, 15, 0, 0, tzinfo=UTC)
    spans, _, _ = generate_time_shifted_corpus(
        reference_time=now,
        total_replicas=2,
        last_hour_replicas=1,
    )
    assert len(spans) == 33 * 2
    t16_spans = [s for s in spans if s.trace_id.startswith("seed-audit-004-r001")]
    summary = eval_traces(spans=t16_spans)["unregistered_app"]
    assert summary.rule0_pass_rate == 0.0
    assert summary.tool_success_rate == 1.0

    report = evaluate_time_shifted_corpus(spans=spans, reference_time=now)
    audit_row = next(r for r in report.step1_rows if r.apphub_application_id == "unregistered_app")
    assert audit_row.step1_pass_rate == pytest.approx(0.75)


@pytest.mark.unit
def test_numeric_gates_fail_closed_on_nan_negative_and_out_of_range() -> None:
    """Numeric gates reject NaN/Inf/negative inputs, out-of-category AC2 scores, and propagate StratPPI variance."""
    with pytest.raises(ValidationError):
        ModelOption(
            config_id="nan-opt",
            model_name="gemini-3.8-flash",
            rule0_pass_rate=float("nan"),
            fabrication_rate=float("nan"),
            calibrated_pass_rate=0.90,
            cost_per_verified_outcome_usd=0.01,
            p95_latency_ms=500.0,
        )
    with pytest.raises(ValidationError):
        ModelOption(
            config_id="neg-fab",
            model_name="gemini-3.8-flash",
            rule0_pass_rate=0.99,
            fabrication_rate=-0.01,
            calibrated_pass_rate=0.90,
            cost_per_verified_outcome_usd=0.01,
            p95_latency_ms=500.0,
        )
    with pytest.raises(ValueError, match="min_rule0_pass_rate"):
        compute_pareto_frontier([], min_rule0_pass_rate=float("nan"))

    with pytest.raises(ValueError, match="outside allowed integer categories"):
        compute_gwet_ac2([5, 5, 0, 7], [5, 5, 0, 7])

    with pytest.raises(ValueError, match="finite and non-negative"):
        allocate_focus_two_pool_chargeback(
            app_burndown_tokens={"app-a": 100.0, "app-b": -20.0},
            app_cost_centers={"app-a": "CC-A", "app-b": "CC-B"},
            reserved_pt_capacity_tokens=100.0,
            reserved_pt_fixed_cost_usd=100.0,
        )

    cm = ConfusionMatrix(tp=87, fn=2, tn=7, fp=4)
    strata_unequal = [(950, 50, 48), (50, 50, 10)]
    res_wilson = stratified_rogan_gladen_calibrate(strata_unequal, cm, ci_method="wilson_plugin")
    naive_wilson = _rogan_gladen_wilson_ci(
        observed_pass_rate=res_wilson.raw_pass_rate,
        sample_size=100,
        confusion=cm,
    )
    assert (res_wilson.ci_95_lower, res_wilson.ci_95_upper) != pytest.approx(naive_wilson, abs=1e-6)
    with pytest.raises(ValueError, match="finite and non-negative"):
        _rogan_gladen_wilson_ci(0.8, 100, cm, ctx=_StratifiedCiContext(stratified_var_p_obs=-0.01))


@pytest.mark.sql_runner
def test_unjudged_stratum_fails_closed() -> None:
    """Any unjudged population stratum fails closed to NULL / UNCALIBRATED."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    cm = ConfusionMatrix(tp=87, fn=2, tn=7, fp=4)

    spans = [
        make_span(
            f"tr-healthy-{i:02d}",
            f"sp-healthy-{i:02d}",
            app_id="unjudged-stratum-app",
            latency_ms=800.0,
            offset_s=i,
            base_time=base,
        )
        for i in range(20)
    ] + [
        make_span(
            f"tr-slow-{i:02d}",
            f"sp-slow-{i:02d}",
            app_id="unjudged-stratum-app",
            latency_ms=8000.0,
            offset_s=30 + i,
            base_time=base,
        )
        for i in range(12)
    ]
    res = eval_traces(
        spans=spans,
        judge_outcomes={f"tr-slow-{i:02d}": False for i in range(12)},
        sme_confusion=cm,
        sampling_strata={f"tr-slow-{i:02d}": "ERROR_OR_SLA_TAIL" for i in range(12)},
        sla_latency_ms=5000.0,
    )["unjudged-stratum-app"]

    assert res.judged_samples == 12
    assert res.raw_judge_pass_rate is None
    assert res.calibration_status == "UNCALIBRATED"
    assert res.calibrated_pass_rate is None
    assert res.cost_per_verified_outcome_usd is None

    with pytest.raises(ValueError, match="Unjudged population stratum"):
        stratified_rogan_gladen_calibrate([(20, 0, 0), (12, 12, 0)], cm)
    with pytest.raises(ValueError, match="between 1 and 100"):
        build_ai_generate_table_judge_sql(project_id="demo-proj", canary_sample_pct=0)
    with pytest.raises(ValueError, match="between 1 and 100"):
        build_ai_evaluate_agent_sql(project_id="demo-proj", canary_sample_pct=0)


@pytest.mark.sql_runner
def test_judged_exceeding_population_fails_closed() -> None:
    """Orphan `eval_results` trace IDs or `judged_n > pop_n` fail closed to UNCALIBRATED / NULL."""
    cm = ConfusionMatrix(tp=87, fn=2, tn=7, fp=4)
    with pytest.raises(ValueError, match="cannot exceed population_count"):
        stratified_rogan_gladen_calibrate([(10, 11, 10)], cm)

    spans = _span_batch("pop", "orphan-app", 10)
    with open_runner_for_spans(spans) as runner:
        eval_rows = [
            make_eval_result_row(f"ev-pop-{i:02d}", "run-orphan", s.trace_id, "orphan-app")
            for i, s in enumerate(spans)
        ]
        eval_rows.append(
            make_eval_result_row(
                "ev-orphan-extra", "run-orphan", "tr-nonexistent-999", "orphan-app"
            )
        )
        runner.load_rows("agent_eval_internal.eval_results", eval_rows, append=True)
        seed_sme_confusion(runner, "orphan-app", cm)
        row = runner.query(
            "SELECT calibration_status, raw_judge_pass_rate, calibrated_pass_rate "
            "FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'orphan-app'"
        ).rows[0]
    assert row["calibration_status"] == "UNCALIBRATED"
    assert row["raw_judge_pass_rate"] is None
    assert row["calibrated_pass_rate"] is None


@pytest.mark.sql_runner
def test_agreement_gate_minimum_pairs_and_status() -> None:
    """`passes_irr_gate = FALSE` blocks `CALIBRATED`, enforces `RL-1 >= 100`, and flags `STALE_CALIBRATION`."""
    spans = _span_batch("irr", "irr-app", 15)
    short_pairs_res = eval_traces(
        spans=spans,
        judge_outcomes={s.trace_id: True for s in spans},
        sme_confusion=ConfusionMatrix(tp=10, fn=0, tn=10, fp=0),
        sme_ordinal_pairs=[(4, 4), (4, 4), (4, 4), (1, 1), (1, 1), (1, 1)],
    )["irr-app"]
    assert short_pairs_res.passes_irr_gate is False
    assert short_pairs_res.calibration_status == "UNCALIBRATED"
    assert short_pairs_res.calibrated_pass_rate is None

    gate_dual_fail = evaluate_calibration_agreement_gate(
        [4] * 10 + [1] * 10,
        [4] * 10 + [1] * 10,
        rater_a_ordinal_scores=[4, 1] * 10,
        rater_b_ordinal_scores=[1, 4] * 10,
    )
    assert gate_dual_fail.passes_irr_gate is False
    gate_dual_short = evaluate_calibration_agreement_gate(
        [4] * 10 + [1] * 10,
        [4] * 10 + [1] * 10,
        rater_a_ordinal_scores=[4] * 4 + [1] * 4,
        rater_b_ordinal_scores=[4] * 4 + [1] * 4,
    )
    assert gate_dual_short.passes_irr_gate is False

    with open_runner_for_spans(spans) as runner:
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                make_eval_result_row(
                    f"ev-st-{i:02d}",
                    "run-st",
                    s.trace_id,
                    "irr-app",
                    judge_model_snapshot_id="gemini-3.8-flash@2026-12",
                )
                for i, s in enumerate(spans)
            ],
            append=True,
        )
        runner.load_rows(
            "agent_eval.sme_labels",
            [
                {
                    "label_id": f"sme-st-{i}",
                    "trace_id": f"sme-tr-{i}",
                    "apphub_application_id": "irr-app",
                    "rubric_id": "groundedness_4pt_v1",
                    "rater_id": "abbott_sme",
                    "rule0_pass": True,
                    "human_ordinal_score": 4 if i < 10 else 1,
                    "human_pass": i < 10,
                    "judge_ordinal_score": 4 if i < 10 else 1,
                    "judge_pass": i < 10,
                    "judge_model_snapshot_id": "gemini-3.8-flash@2026-10",
                    "labeled_at": "2026-11-21T12:00:00+00:00",
                }
                for i in range(20)
            ],
            append=True,
        )
        stale_row = runner.query(
            "SELECT calibration_status, calibrated_pass_rate "
            "FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'irr-app'"
        ).rows[0]
    assert stale_row["calibration_status"] == "STALE_CALIBRATION"
    assert stale_row["calibrated_pass_rate"] is None


@pytest.mark.unit
def test_python_calibration_enforces_minimum_samples() -> None:
    """`rogan_gladen_calibrate` enforces `MIN_CALIBRATED_*` and `RL-1 >= 100` fail-closed default."""
    cm_valid = ConfusionMatrix(tp=87, fn=2, tn=7, fp=4)
    with pytest.raises(ValueError, match="sample_size"):
        rogan_gladen_calibrate(0.9, 9, cm_valid, risk_tier="RL-3b")
    with pytest.raises(ValueError, match="positive and 5 negative"):
        rogan_gladen_calibrate(0.9, 15, ConfusionMatrix(tp=4, fn=0, tn=10, fp=0), risk_tier="RL-3b")
    with pytest.raises(ValueError, match="positive and 5 negative"):
        rogan_gladen_calibrate(0.9, 15, ConfusionMatrix(tp=10, fn=0, tn=4, fp=0), risk_tier="RL-3b")
    for tier in ("RL-1", "RL-2"):
        with pytest.raises(ValueError, match=">= 100"):
            rogan_gladen_calibrate(0.9, 50, cm_valid, risk_tier=tier)
        with pytest.raises(ValueError, match=">= 100 paired labels"):
            rogan_gladen_calibrate(
                0.9, 120, ConfusionMatrix(tp=40, fn=0, tn=40, fp=0), risk_tier=tier
            )


@pytest.mark.slow
def test_boundary_interval_not_degenerate() -> None:
    """Lang & Reiczigel (2014) CI never collapses at 100%/0% boundaries and enforces min-n."""
    cm_std = ConfusionMatrix(tp=87, fn=2, tn=7, fp=4)
    spans_15 = _span_batch("b15", "b15-app", 15)
    sq_15 = eval_traces(
        spans=spans_15,
        judge_outcomes={s.trace_id: True for s in spans_15},
        sme_confusion=cm_std,
    )["b15-app"]
    py_15 = rogan_gladen_calibrate(1.0, 15, cm_std, risk_tier="RL-3b")
    assert sq_15.calibration_status == "CALIBRATED"
    assert sq_15.calibrated_ci_95_lower == pytest.approx(py_15.ci_95_lower, abs=1e-12)
    assert sq_15.calibrated_ci_95_lower is not None and sq_15.calibrated_ci_95_lower < 0.70

    cm_perf = ConfusionMatrix(tp=25, fn=0, tn=5, fp=0)
    spans_236 = _span_batch("b236", "b236-app", 236)
    sq_236 = eval_traces(
        spans=spans_236,
        judge_outcomes={s.trace_id: True for s in spans_236},
        sme_confusion=cm_perf,
    )["b236-app"]
    py_236 = rogan_gladen_calibrate(1.0, 236, cm_perf, risk_tier="RL-3b")
    assert sq_236.calibrated_ci_95_lower == pytest.approx(py_236.ci_95_lower, abs=1e-12)
    assert sq_236.calibrated_ci_95_upper == pytest.approx(1.0, abs=1e-12)

    spans_20 = _span_batch("z20", "z20-app", 20)
    sq_0 = eval_traces(
        spans=spans_20,
        judge_outcomes=dict.fromkeys((s.trace_id for s in spans_20), False),
        sme_confusion=cm_perf,
    )["z20-app"]
    py_0 = rogan_gladen_calibrate(0.0, 20, cm_perf, risk_tier="RL-3b")
    assert sq_0.calibrated_ci_95_upper == pytest.approx(py_0.ci_95_upper, abs=1e-12)
    assert sq_0.calibrated_ci_95_upper is not None and 0.05 < sq_0.calibrated_ci_95_upper < 0.50

    spans_10 = _span_batch("s10", "s10-app", 10)
    assert (
        eval_traces(
            spans=spans_10[:9],
            judge_outcomes={s.trace_id: True for s in spans_10[:9]},
            sme_confusion=cm_std,
        )["s10-app"].calibration_status
        == "UNCALIBRATED"
    )
    assert (
        eval_traces(
            spans=spans_10,
            judge_outcomes={s.trace_id: True for s in spans_10},
            sme_confusion=ConfusionMatrix(tp=6, fn=0, tn=4, fp=0),
        )["s10-app"].calibration_status
        == "UNCALIBRATED"
    )


@pytest.mark.sql_runner
def test_negative_youden_j_stays_null() -> None:
    """Negative Youden's J fails closed to NULL in SQL/Python, plus app-id fallback."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    cm_neg = ConfusionMatrix(tp=4, fn=6, tn=4, fp=6)
    spans = [
        make_span(
            f"tr-negj-{i:02d}", f"sp-negj-{i:02d}", app_id="negj-app", offset_s=i, base_time=base
        )
        for i in range(12)
    ]
    outcomes = {f"tr-negj-{i:02d}": (i < 9) for i in range(12)}
    ordinal_pairs = [(4, 4), (4, 3), (3, 3), (2, 2), (1, 1)] * 2

    sq_neg = eval_traces(
        spans=spans,
        judge_outcomes=outcomes,
        sme_confusion=cm_neg,
        sme_ordinal_pairs=ordinal_pairs,
    )["negj-app"]
    assert sq_neg.calibration_status == "UNCALIBRATED"
    assert sq_neg.calibrated_pass_rate is None
    assert sq_neg.cost_per_verified_outcome_usd is None
    assert sq_neg.passes_irr_gate is True

    cm_neg_imb = ConfusionMatrix(tp=0, fn=5, tn=19, fp=1)
    sq_neg_imb = eval_traces(spans=spans, judge_outcomes=outcomes, sme_confusion=cm_neg_imb)[
        "negj-app"
    ]
    assert sq_neg_imb.calibration_status == "UNCALIBRATED"
    assert sq_neg_imb.calibrated_pass_rate is None

    with pytest.raises(ValueError, match="uncalibrated after Wilson adjustment"):
        _rogan_gladen_wilson_ci(0.75, 20, cm_neg, ctx=_StratifiedCiContext(risk_tier="RL-3b"))
    assert (
        _resolve_application_id(None, {"service.name": "self-reported-svc"}) == "unregistered_app"
    )


@pytest.mark.sql_runner
def test_outcome_requires_step1() -> None:
    """Verified outcome requires trace Step-1 pass, explicit `succeeded`, fail-closed flag, and ANDed signals."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans: list[OTelGenAISpanRecord] = []

    def _add_outcome(
        idx: int,
        outcome_id: str,
        *,
        root_status: str = "OK",
        root_r0: bool = True,
        close_attrs: dict[str, object],
    ) -> str:
        tid = f"trace-a4-{idx:02d}"
        spans.append(
            make_span(
                tid,
                f"sp-a4-root-{idx:02d}",
                app_id="a4-app",
                outcome_id=outcome_id,
                outcome_owner="a4-app",
                status_code=root_status,
                rule0_pass=root_r0,
                offset_s=idx * 5,
                base_time=base,
            )
        )
        spans.append(
            make_span(
                tid,
                f"sp-a4-close-{idx:02d}",
                parent_span_id=f"sp-a4-root-{idx:02d}",
                span_name="outcome.closed",
                app_id="a4-app",
                outcome_id=outcome_id,
                outcome_owner="a4-app",
                model_name="none",
                input_tokens=0,
                cached_input_tokens=0,
                output_tokens=0,
                thinking_tokens=0,
                latency_ms=0.0,
                offset_s=idx * 5 + 1,
                attributes=close_attrs,
                base_time=base,
            )
        )
        return tid

    tid_err = _add_outcome(
        1,
        "out-err-step1",
        root_status="ERROR",
        root_r0=False,
        close_attrs={"outcome.status": "succeeded", "outcome.verified": "true"},
    )
    _add_outcome(2, "out-missing-status", close_attrs={"outcome.verified": "true"})
    tid_false_judged = _add_outcome(
        3,
        "out-false-judged",
        close_attrs={"outcome.status": "succeeded", "outcome.verified": "false"},
    )
    _add_outcome(
        4, "out-flag-zero", close_attrs={"outcome.status": "succeeded", "outcome.verified": "0"}
    )
    _add_outcome(
        5, "out-flag-no", close_attrs={"outcome.status": "succeeded", "outcome.verified": "no"}
    )
    tid_clean = _add_outcome(
        6,
        "out-clean-pass",
        close_attrs={"outcome.status": "succeeded", "outcome.verified": "true"},
    )

    with open_runner_for_spans(spans) as runner:
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                {
                    "eval_id": ev_id,
                    "eval_run_id": "run-a4",
                    "trace_id": tid,
                    "outcome_id": oid,
                    "apphub_application_id": "a4-app",
                    "rubric_id": "groundedness_4pt_v1",
                    "judge_model": "gemini-3.8-flash",
                    "sampling_stratum": "CANARY_5PCT",
                    "rule0_pass": True,
                    "ordinal_score": 4,
                    "binary_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 500,
                    "judge_output_tokens": 50,
                    "judge_thinking_tokens": 0,
                    "evaluated_at": (base + timedelta(seconds=60)).isoformat(),
                }
                for ev_id, tid, oid in (
                    ("ev-a4-1", tid_false_judged, "out-false-judged"),
                    ("ev-a4-2", tid_err, "out-err-step1"),
                    ("ev-a4-3", tid_clean, "out-clean-pass"),
                )
            ],
            append=True,
        )
        bq_outcomes = {
            str(r["outcome_id"]): (
                str(r["outcome_status"]),
                None if r["is_verified"] is None else bool(r["is_verified"]),
            )
            for r in runner.query(
                "SELECT outcome_id, outcome_status, is_verified FROM `agent_eval.v_outcomes`"
            ).rows
        }
        bq_cpvo = runner.query(
            "SELECT total_outcomes, verified_outcomes "
            "FROM `agent_eval.v_enterprise_cost_per_verified_outcome` "
            "WHERE apphub_application_id = 'a4-app'"
        ).rows[0]

    twin = eval_traces(
        spans=spans,
        judge_outcomes={tid_false_judged: True, tid_err: True, tid_clean: True},
    )["a4-app"]

    assert bq_outcomes["out-err-step1"] == ("succeeded", False)
    assert bq_outcomes["out-missing-status"] == ("unknown", False)
    assert bq_outcomes["out-false-judged"] == ("succeeded", False)
    assert bq_outcomes["out-flag-zero"] == ("succeeded", False)
    assert bq_outcomes["out-flag-no"] == ("succeeded", False)
    # The judge of `a4-app` scored without review labels, so the one outcome that passes every
    # rule is unknown rather than verified; the five that fail a rule stay known failures.
    assert bq_outcomes["out-clean-pass"] == ("succeeded", None)
    assert int(str(bq_cpvo["total_outcomes"])) == twin.outcome_total_count == 6
    assert bq_cpvo["verified_outcomes"] is None
    assert twin.outcome_verified_count is None


def _assert_sampled_weights_and_eval_run_exclusion() -> None:
    spans = [
        *_span_batch("smp-h", "sampled-app", 10, attrs={"bq_eval.sampling_probability": 0.1}),
        *_span_batch(
            "smp-t",
            "sampled-app",
            10,
            latency_ms=8000.0,
            attrs={"bq_eval.sampling_probability": 1.0},
        ),
        make_span(
            "tr-smp-r0fail",
            "sp-smp-r0fail",
            app_id="sampled-app",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=45,
            attributes={"bq_eval.sampling_probability": 1.0},
            base_time=_BASE_TS,
        ),
    ]
    cm_perf = ConfusionMatrix(tp=10, fn=0, tn=10, fp=0)
    with open_runner_for_spans(spans) as runner:
        runner.conn.execute(
            "UPDATE silver_ref__app_registry SET sampling_mode = 'sampled', risk_tier = 'RL-3b' "
            "WHERE app_id = 'sampled-app'"
        )
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                make_raw_bronze_span(
                    "tr-evalrun-notraffic",
                    "sp-evalrun-notraffic",
                    "sampled-app",
                    "2026-11-21T12:01:00+00:00",
                    extra_attrs={"bq_eval.eval_run_id": "eval-run-99"},
                )
            ],
            append=True,
        )
        eval_rows = [
            make_eval_result_row(
                f"ev-smp-{tid}",
                "run-smp",
                tid,
                "sampled-app",
                passed=passed,
                sampling_stratum=stratum,
                rule0_pass=stored_r0,
            )
            for tid, passed, stratum, stored_r0 in [
                *((f"tr-smp-h-{i:03d}", True, "CANARY_10PCT", False) for i in range(10)),
                *((f"tr-smp-t-{i:03d}", False, "ERROR_OR_SLA_TAIL", True) for i in range(10)),
                ("tr-smp-r0fail", True, "ERROR_OR_SLA_TAIL", True),
                ("tr-evalrun-notraffic", False, "CANARY_10PCT", True),
            ]
        ]
        runner.load_rows("agent_eval_internal.eval_results", eval_rows, append=True)
        seed_sme_confusion(runner, "sampled-app", cm_perf, sampling_stratum="HEALTHY_POPULATION")
        seed_sme_confusion(runner, "sampled-app", cm_perf, sampling_stratum="ERROR_OR_SLA_TAIL")
        row = runner.query(
            "SELECT production_traces, judged_samples, calibration_status, raw_judge_pass_rate, "
            "calibrated_pass_rate, agent_gym_eval_usd FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'sampled-app'"
        ).rows[0]
        assert int(str(row["production_traces"])) == 21
        assert int(str(row["judged_samples"])) == 20
        assert row["calibration_status"] == "CALIBRATED"
        assert float(str(row["raw_judge_pass_rate"])) == pytest.approx(10.0 / 11.0, abs=1e-12)
        assert float(str(row["calibrated_pass_rate"])) == pytest.approx(10.0 / 11.0, abs=1e-12)
        assert float(str(row["agent_gym_eval_usd"])) > 0.0

        runner.load_rows(
            "obs_traces._AllSpans",
            [
                make_raw_bronze_span(
                    "tr-smp-missing-p",
                    "sp-smp-missing-p",
                    "sampled-app",
                    "2026-11-21T12:02:00+00:00",
                )
            ],
            append=True,
        )
        missing_p = runner.query(
            "SELECT calibration_status, raw_judge_pass_rate, calibrated_pass_rate "
            "FROM `agent_eval.v_agent_eval_and_finops_summary` WHERE apphub_application_id = 'sampled-app'"
        ).rows[0]
        assert missing_p["calibration_status"] == "UNCALIBRATED"
        assert missing_p["raw_judge_pass_rate"] is None
        assert missing_p["calibrated_pass_rate"] is None


@pytest.mark.slow
def test_sampling_and_stratum_fail_closed() -> None:
    """Inverse-probability weights, required SME strata, per-stratum floors, and per-stratum Wilson CIs."""
    _assert_sampled_weights_and_eval_run_exclusion()
    spans_200 = [
        *_span_batch("ci-h", "ci-stratum-app", 190),
        *_span_batch("ci-t", "ci-stratum-app", 10, latency_ms=8000.0),
    ]
    outcomes_200 = {
        **{f"tr-ci-h-{i:03d}": (i < 171) for i in range(190)},
        **{f"tr-ci-t-{i:03d}": (i < 4) for i in range(10)},
    }
    cm_h = ConfusionMatrix(tp=200, fn=0, tn=200, fp=0)
    cm_t = ConfusionMatrix(tp=100, fn=100, tn=200, fp=0)
    ord_pairs = [(4, 4)] * 60 + [(1, 1)] * 60

    sq_ci = eval_traces(
        spans=spans_200,
        judge_outcomes=outcomes_200,
        sme_confusion={
            ("ci-stratum-app", "groundedness_4pt_v1", "HEALTHY_POPULATION"): cm_h,
            ("ci-stratum-app", "groundedness_4pt_v1", "ERROR_OR_SLA_TAIL"): cm_t,
        },
        sme_ordinal_pairs=ord_pairs,
    )["ci-stratum-app"]
    py_ci = stratum_specific_rogan_gladen_calibrate([(190, 190, 171, cm_h), (10, 10, 4, cm_t)])
    assert sq_ci.calibration_status == "CALIBRATED"
    assert sq_ci.calibrated_pass_rate == pytest.approx(0.895, abs=1e-12)
    assert sq_ci.calibrated_pass_rate == pytest.approx(py_ci.calibrated_pass_rate, abs=1e-12)
    assert sq_ci.calibrated_ci_95_lower == pytest.approx(py_ci.ci_95_lower, abs=1e-12)
    assert sq_ci.calibrated_ci_95_upper == pytest.approx(py_ci.ci_95_upper, abs=1e-12)
    assert sq_ci.calibrated_ci_95_lower is not None and sq_ci.calibrated_ci_95_upper is not None
    assert sq_ci.calibrated_ci_95_lower < 0.895 < sq_ci.calibrated_ci_95_upper

    small_tail = spans_200[:15] + spans_200[190:194]
    short_tail_res = eval_traces(
        spans=small_tail,
        judge_outcomes={s.trace_id: True for s in small_tail},
        sme_confusion={
            ("ci-stratum-app", "groundedness_4pt_v1", "HEALTHY_POPULATION"): cm_h,
            ("ci-stratum-app", "groundedness_4pt_v1", "ERROR_OR_SLA_TAIL"): cm_h,
        },
        sme_ordinal_pairs=ord_pairs,
    )["ci-stratum-app"]
    assert short_tail_res.calibration_status == "UNCALIBRATED"
    assert short_tail_res.calibrated_pass_rate is None

    with open_runner_for_spans(spans_200[:15]) as runner:
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                make_eval_result_row(f"ev-ns-{i}", "run-ns", f"tr-ci-h-{i:03d}", "ci-stratum-app")
                for i in range(15)
            ],
            append=True,
        )
        seed_sme_confusion(runner, "ci-stratum-app", cm_h, sampling_stratum=None)
        seed_sme_confusion(runner, "ci-stratum-app", cm_h, sampling_stratum="BOGUS_STRATUM")
        bad_sme = runner.query(
            "SELECT calibration_status, calibrated_pass_rate FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'ci-stratum-app'"
        ).rows[0]
    assert bad_sme["calibration_status"] == "UNCALIBRATED"
    assert bad_sme["calibrated_pass_rate"] is None


@pytest.mark.sql_runner
def test_calibration_stratum_floors() -> None:
    """Unknown/None/case-variant tiers default to `RL-1`, per-stratum floors hold, `eff_n <= n`, delta CI non-zero at 100%."""
    cm_ok = ConfusionMatrix(tp=45, fn=5, tn=45, fp=5)
    for raw_tier in (None, "", "unknown-tier", "rl-1", "RL1", "RL-2", "rl-2", "RL2"):
        with pytest.raises(ValueError, match=">= 100"):
            rogan_gladen_calibrate(0.9, 20, cm_ok, risk_tier=raw_tier)
        gate = evaluate_calibration_agreement_gate(
            [4] * 10 + [1] * 10, [4] * 10 + [1] * 10, risk_tier=raw_tier
        )
        assert gate.required_pairs == 100
        assert gate.required_ac2 == pytest.approx(0.85)
        assert gate.passes_irr_gate is False

    # Per-stratum judged floor >= 5 blocks a 1-trace stratum standing for a third of population.
    with pytest.raises(ValueError, match="judged_n >= 5"):
        stratified_rogan_gladen_calibrate([(20, 20, 18), (10, 1, 1)], cm_ok, risk_tier="RL-3b")

    # Per-stratum ConfusionMatrix floor >= 5 per class blocks 1-pos/1-neg stratum calibration even when pooled >= 5.
    cm_tiny = ConfusionMatrix(tp=1, fn=0, tn=1, fp=0)
    with pytest.raises(ValueError, match=">= 5 pos/neg"):
        stratum_specific_rogan_gladen_calibrate(
            [(20, 10, 9, cm_ok), (10, 10, 5, cm_tiny)], risk_tier="RL-3b"
        )

    # Effective n never exceeds sample_size or kish_eff_n; unequal weights strictly widen vs naive SRS.
    res_st = stratified_rogan_gladen_calibrate(
        [(950, 50, 48), (50, 5, 5)], cm_ok, ci_method="wilson_plugin", risk_tier="RL-3b"
    )
    naive_lo, naive_hi = _rogan_gladen_wilson_ci(
        res_st.raw_pass_rate, 55, cm_ok, ctx=_StratifiedCiContext(risk_tier="RL-3b")
    )
    assert (res_st.ci_95_upper - res_st.ci_95_lower) > (naive_hi - naive_lo)

    # Delta CI at 100% observed rate with perfect judge stays non-degenerate (non-zero width).
    cm_perf = ConfusionMatrix(tp=20, fn=0, tn=20, fp=0)
    delta_100 = rogan_gladen_calibrate(1.0, 20, cm_perf, ci_method="delta", risk_tier="RL-3b")
    assert delta_100.ci_95_lower < delta_100.ci_95_upper

    # irr_threshold cannot weaken the tier floor below tier AC2 (e.g., -1.0 or 0.50).
    for bad_thr in (-1.0, 0.50, 1.05):
        with pytest.raises(ValueError, match="irr_threshold"):
            evaluate_calibration_agreement_gate(
                [4] * 10 + [1] * 10,
                [4] * 10 + [1] * 10,
                risk_tier="RL-3b",
                irr_threshold=bad_thr,
            )

    # SQL RL-1/RL-2 floor (100 pairs & 100 judged): 20 pairs stays UNCALIBRATED (kills 100->10 mutants).
    rl1_spans = _span_batch("rl1f", "rl1-floor-app", 20)
    with open_runner_for_spans(rl1_spans) as runner:
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                make_eval_result_row(f"e-rl1-{i}", "r-rl1", s.trace_id, "rl1-floor-app")
                for i, s in enumerate(rl1_spans)
            ],
            append=False,
        )
        seed_sme_confusion(runner, "rl1-floor-app", ConfusionMatrix(tp=10, fn=0, tn=10, fp=0))
        upd = "UPDATE silver_ref__app_registry SET risk_tier = ? WHERE app_id = 'rl1-floor-app'"
        q = "SELECT passes_irr_gate, calibration_status FROM `agent_eval.v_agent_eval_and_finops_summary` WHERE apphub_application_id = 'rl1-floor-app'"
        for tier in ("RL-1", "RL-2"):
            runner.conn.execute(upd, (tier,))
            tier_row = runner.query(q).rows[0]
            assert int(str(tier_row["passes_irr_gate"])) == 0, tier
            assert tier_row["calibration_status"] == "UNCALIBRATED", tier
