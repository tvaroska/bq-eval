"""Targeted regression guards for P0 calibration, synthetic isolation, and query-cost window defects (`SQL-004`-`SQL-007`)."""

from __future__ import annotations

from datetime import timedelta

import pytest

from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.contract.sme import BlindHumanLabelRow
from bq_eval.core.engine.calibration import evaluate_calibration_agreement_gate
from bq_eval.core.engine.sme_kit import (
    SmeMergeSqlInput,
    build_sme_labels_merge_sql,
    validate_blind_dual_human_labels,
)
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from tests.conftest import (
    SQL_DIR,
    make_eval_result_row,
    make_span,
    seed_sme_confusion,
)
from tests.support import (
    BASE_TIME,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)


@pytest.mark.sql_runner
def test_sql004_dual_rater_required_and_self_paired_rejected() -> None:
    """Single-rater and self-paired SME rows fail closed even on RL-5 across summary, outward governance, and Python."""
    spans = [
        make_span(
            f"tr-d-{app}-{i:02d}",
            f"sp-d-{app}-{i:02d}",
            app_id=app,
            offset_s=idx * 20 + i,
            base_time=BASE_TIME,
        )
        for idx, app in enumerate(("single-app", "selfpair-app", "dual-ok-app"))
        for i in range(12)
    ]
    verdicts = [
        make_eval_result_row(
            f"ver-d-{sp.trace_id}",
            "run-d",
            sp.trace_id,
            sp.resolved_application_id,
            evaluated_at="2026-11-25T10:06:00+00:00",
        )
        for sp in spans
    ]
    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans)
        region.conn.execute("UPDATE silver_ref__app_registry SET risk_tier = 'RL-5'")
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        cm = ConfusionMatrix(tp=10, fn=0, tn=10, fp=0)
        seed_sme_confusion(
            region, "single-app", cm, rater_a_id=None, rater_b_id=None, include_dual_scores=False
        )
        seed_sme_confusion(
            region,
            "selfpair-app",
            cm,
            rater_a_id="SME_Alice",
            rater_b_id=" sme_alice ",
            include_dual_scores=True,
        )
        seed_sme_confusion(
            region,
            "dual-ok-app",
            cm,
            rater_a_id="sme_alice",
            rater_b_id="sme_bob",
            include_dual_scores=True,
        )

        summary = {
            str(r["apphub_application_id"]): r
            for r in region.query(
                "SELECT apphub_application_id, calibration_status, passes_irr_gate, calibrated_pass_rate "
                "FROM `agent_eval.v_agent_eval_and_finops_summary`"
            ).rows
        }
        gov = {
            str(r["apphub_application_id"]): r
            for r in region.query(
                "SELECT apphub_application_id, passes_ac2_gate FROM `agent_eval.v_app_risk_governance`"
            ).rows
        }

    for bad_app in ("single-app", "selfpair-app"):
        assert summary[bad_app]["calibration_status"] == "UNCALIBRATED", bad_app
        assert bool(summary[bad_app]["passes_irr_gate"]) is False, bad_app
        assert summary[bad_app]["calibrated_pass_rate"] is None, bad_app
        assert bool(gov[bad_app]["passes_ac2_gate"]) is False, bad_app
    assert summary["dual-ok-app"]["calibration_status"] == "CALIBRATED"
    assert bool(summary["dual-ok-app"]["passes_irr_gate"]) is True
    assert bool(gov["dual-ok-app"]["passes_ac2_gate"]) is True
    assert (
        evaluate_calibration_agreement_gate(
            [4] * 10 + [1] * 10, [4] * 10 + [1] * 10, risk_tier="RL-5"
        ).passes_irr_gate
        is False
    )
    with pytest.raises(ValueError, match="distinct blind human raters"):
        validate_blind_dual_human_labels(
            [
                BlindHumanLabelRow(
                    trace_id="tr-case-1",
                    rater_id="SME_Alice",
                    human_ordinal_score=4,
                    judge_ordinal_score=4,
                    blind_to_judge=True,
                ),
                BlindHumanLabelRow(
                    trace_id="tr-case-1",
                    rater_id="sme_alice",
                    human_ordinal_score=4,
                    judge_ordinal_score=4,
                    blind_to_judge=True,
                ),
            ],
            min_cases=1,
        )


@pytest.mark.sql_runner
def test_sql005_stale_calibration_null_provenance_mixed_snapshots_and_quota_guard() -> None:
    """NULL provenance/expiry and mixed verdict/SME snapshots fail closed to STALE_CALIBRATION; quota_guard and sme-kit emit provenance."""
    apps = ("null-snap-app", "null-exp-app", "mixed-ver-app", "mixed-calsnap-app", "clean-prov-app")
    spans = [
        make_span(
            f"tr-s-{app}-{i:02d}",
            f"sp-s-{app}-{i:02d}",
            app_id=app,
            offset_s=idx * 20 + i,
            base_time=BASE_TIME,
        )
        for idx, app in enumerate(apps)
        for i in range(12)
    ]
    verdicts: list[dict[str, object]] = []
    for sp in spans:
        app = sp.resolved_application_id
        snap: str | None = "gemini-3.8-flash-001"
        if app == "null-snap-app":
            snap = None
        elif app == "mixed-ver-app" and sp.trace_id.endswith("-00"):
            snap = "gemini-3.8-flash-002"
        verdicts.append(
            make_eval_result_row(
                f"ver-s-{sp.trace_id}",
                "run-s",
                sp.trace_id,
                app,
                judge_model_snapshot_id=snap,
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
        )

    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        cm = ConfusionMatrix(tp=10, fn=0, tn=10, fp=0)
        seed_sme_confusion(region, "null-snap-app", cm, judge_model_snapshot_id=None)
        seed_sme_confusion(region, "null-exp-app", cm, validation_expiry_date=None)
        seed_sme_confusion(region, "mixed-ver-app", cm)
        seed_sme_confusion(region, "mixed-calsnap-app", cm, calibration_snapshot_id="snap-a")
        region.conn.execute(
            "UPDATE agent_eval__sme_labels SET calibration_snapshot_id = 'snap-b' "
            "WHERE apphub_application_id = 'mixed-calsnap-app' AND label_id LIKE '%-1'"
        )
        seed_sme_confusion(region, "clean-prov-app", cm)
        statuses = {
            str(r["apphub_application_id"]): (
                str(r["calibration_status"]),
                r["calibrated_pass_rate"],
            )
            for r in region.query(
                "SELECT apphub_application_id, calibration_status, calibrated_pass_rate "
                "FROM `agent_eval.v_agent_eval_and_finops_summary`"
            ).rows
        }

    for stale_app in ("null-snap-app", "null-exp-app", "mixed-ver-app", "mixed-calsnap-app"):
        assert statuses[stale_app] == ("STALE_CALIBRATION", None), stale_app
    assert statuses["clean-prov-app"][0] == "CALIBRATED"
    assert statuses["clean-prov-app"][1] is not None

    quota_sql = (SQL_DIR / "gold" / "regional" / "quota_guard.sql").read_text(encoding="utf-8")
    for col in ("judge_model_snapshot_id", "judge_prompt_sha256", "seed"):
        assert col in quota_sql
    merge_sql = build_sme_labels_merge_sql(
        SmeMergeSqlInput(
            project_id="demo-proj",
            dataset_id="agent_eval",
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="sme_alice",
            rater_b_id="sme_bob",
            cases_map={
                "tr-1": {
                    "apphub_application_id": "app-1",
                    "judge_ordinal_score": 4,
                    "rule0_pass": True,
                }
            },
            scores_a={"tr-1": 4},
            scores_b={"tr-1": 4},
            ordered_traces=["tr-1"],
        )
    )
    for col in (
        "rubric_version",
        "judge_model_snapshot_id",
        "judge_prompt_sha256",
        "calibration_snapshot_id",
        "validation_expiry_date",
    ):
        assert col in merge_sql


@pytest.mark.sql_runner
def test_sql006_step3_eval_runs_isolates_synthetic_verdicts() -> None:
    """Newer synthetic verdicts on the same trace/run never overwrite production verdicts or inflate Step-3 pass rates."""
    spans = [
        make_span(
            f"tr-s3-{i:02d}", f"sp-s3-{i:02d}", app_id="s3-mix-app", offset_s=i, base_time=BASE_TIME
        )
        for i in range(12)
    ]
    verdicts: list[dict[str, object]] = []
    for i, sp in enumerate(spans):
        verdicts.append(
            make_eval_result_row(
                f"ver-real-{i:02d}",
                "run-mixed",
                sp.trace_id,
                "s3-mix-app",
                passed=False,
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
        )
        syn = make_eval_result_row(
            f"ver-syn-{i:02d}",
            "run-mixed",
            sp.trace_id,
            "s3-mix-app",
            passed=True,
            evaluated_at="2026-11-25T10:09:00+00:00",
        )
        syn["is_synthetic"] = True
        verdicts.append(syn)

    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(region, "s3-mix-app", ConfusionMatrix(tp=12, fn=1, tn=8, fp=1))
        row = region.query(
            "SELECT evaluated_traces, synthetic_traces, rubric_pass_rate, verified_outcome_rate "
            "FROM `agent_eval.v_step3_eval_runs` WHERE eval_run_id = 'run-mixed'"
        ).rows[0]

    assert int(str(row["evaluated_traces"])) == 12
    assert int(str(row["synthetic_traces"])) == 12
    assert float(str(row["rubric_pass_rate"])) == pytest.approx(0.0)
    assert float(str(row["verified_outcome_rate"])) == pytest.approx(0.0)


@pytest.mark.sql_runner
def test_sql007_bq_query_jobs_bounded_by_gold_lookback_hours() -> None:
    """`v_regional_bq_query_jobs` and regional/Hub `v_bq_query_cost_attribution` exclude expired jobs."""
    span = make_span(
        "tr-qcost-00",
        "sp-qcost-00",
        app_id="qcost-app",
        outcome_id="out-qcost-00",
        base_time=BASE_TIME,
    )
    old_ts = (BASE_TIME - timedelta(days=60)).isoformat()
    fresh_ts = BASE_TIME.isoformat()
    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, [span])
        region.load_rows(
            "agent_eval.bq_query_jobs",
            [
                {
                    "job_id": "job-fresh",
                    "apphub_application_id": "qcost-app",
                    "outcome_id": "out-qcost-00",
                    "total_bytes_billed": 1024,
                    "total_slot_ms": 100,
                    "pricing_mode": "on_demand",
                    "query_cost_usd": 1.25,
                    "created_at": fresh_ts,
                },
                {
                    "job_id": "job-expired",
                    "apphub_application_id": "qcost-app",
                    "outcome_id": "out-qcost-00",
                    "total_bytes_billed": 1024,
                    "total_slot_ms": 100,
                    "pricing_mode": "on_demand",
                    "query_cost_usd": 999.0,
                    "created_at": old_ts,
                },
            ],
            append=True,
        )
        reg_jobs = region.query("SELECT job_id FROM `agent_eval.v_regional_bq_query_jobs`").rows
        attr = region.query(
            "SELECT query_job_count, bq_query_cost_usd FROM `agent_eval.v_bq_query_cost_attribution` "
            "WHERE apphub_application_id = 'qcost-app'"
        ).rows[0]

    with open_isolated_gold_hub_runner() as hub:
        hub.load_rows(
            "agent_eval_handoff.gold_handoff_bq_query_jobs",
            [
                {
                    "source_region": "us-central1",
                    "job_id": "job-fresh",
                    "apphub_application_id": "qcost-app",
                    "outcome_id": "out-qcost-00",
                    "total_bytes_billed": 1024,
                    "total_slot_ms": 100,
                    "pricing_mode": "on_demand",
                    "query_cost_usd": 1.25,
                    "created_at": fresh_ts,
                    "staged_at": fresh_ts,
                },
                {
                    "source_region": "us-central1",
                    "job_id": "job-expired",
                    "apphub_application_id": "qcost-app",
                    "outcome_id": "out-qcost-00",
                    "total_bytes_billed": 1024,
                    "total_slot_ms": 100,
                    "pricing_mode": "on_demand",
                    "query_cost_usd": 999.0,
                    "created_at": old_ts,
                    "staged_at": fresh_ts,
                },
            ],
            append=True,
        )
        hub_attr = hub.query(
            "SELECT query_job_count, bq_query_cost_usd FROM `agent_eval.v_bq_query_cost_attribution` "
            "WHERE source_region = 'us-central1' AND apphub_application_id = 'qcost-app'"
        ).rows[0]

    assert [str(r["job_id"]) for r in reg_jobs] == ["job-fresh"]
    assert int(str(attr["query_job_count"])) == 1
    assert float(str(attr["bq_query_cost_usd"])) == pytest.approx(1.25)
    assert int(str(hub_attr["query_job_count"])) == 1
    assert float(str(hub_attr["bq_query_cost_usd"])) == pytest.approx(1.25)
