"""Boundary tests closing all surviving guard mutants across Python, Gold, Silver, and staged views."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.engine.calibration import evaluate_calibration_agreement_gate
from bq_eval.deploy.engine.silver_deploy import (
    SilverValidationAccumulator,
    validate_silver_statements_offline,
)
from bq_eval.finops.engine.chargeback_three_pool import allocate_focus_three_pool_hourly_chargeback
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner
from bq_eval.runner.engine.loader import OfflineSqlRunner
from scripts.blind_sme_kit import _parse_strict_ordinal_score
from tests.conftest import (
    REPO_ROOT,
    make_eval_result_row,
    make_span,
    open_runner_for_spans,
    seed_sme_confusion,
)


@pytest.mark.unit
def test_python_guard_mutants_killed() -> None:
    """Kills surviving Python mutants in calibration, cost, 3-pool chargeback, silver_deploy, and blind_sme_kit."""
    # calibration.py: cut-point < 0.85 fails even when AC2 and dual-SME agreement are high; n_pos < 5 fails even when n >= 10.
    cut_scores = [3] * 10 + [2] * 10
    cut_fail = evaluate_calibration_agreement_gate(
        cut_scores,
        [2] * 2 + [3] * 8 + [3] * 2 + [2] * 8,
        risk_tier="RL-5",
        rater_a_ordinal_scores=cut_scores,
        rater_b_ordinal_scores=cut_scores,
    )
    assert cut_fail.binary_cutpoint_agreement == pytest.approx(0.80)
    assert cut_fail.judge_vs_sme_ac2 >= 0.75
    assert cut_fail.passes_irr_gate is False

    pos_scores = [4] * 4 + [1] * 16
    pos_fail = evaluate_calibration_agreement_gate(
        pos_scores,
        pos_scores,
        risk_tier="RL-3b",
        rater_a_ordinal_scores=pos_scores,
        rater_b_ordinal_scores=pos_scores,
    )
    assert pos_fail.passes_irr_gate is False

    # Missing dual-human scores must fail closed even on RL-5 with perfect judge-vs-human scores.
    single_rater_fail = evaluate_calibration_agreement_gate(
        [4] * 10 + [1] * 10,
        [4] * 10 + [1] * 10,
        risk_tier="RL-5",
    )
    assert single_rater_fail.passes_irr_gate is False

    # chargeback_three_pool.py: negative hourly demand fails closed.
    with pytest.raises(ValueError, match="finite and >= 0"):
        allocate_focus_three_pool_hourly_chargeback(
            hourly_demand_by_app_lane={("app-a", "prod"): [-1.0]},
            app_cost_centers={"app-a": "CC-1"},
            funded_gsus_by_app={"app-a": 1.0},
            hourly_reserved_pt_capacity_tokens=100.0,
            reserved_pt_fixed_cost_usd=10.0,
            paygo_spillover_usd_per_1m_by_app=0.15,
        )

    # blind_sme_kit.py: ordinal 0 and 5 rejected cleanly (both int and string).
    for bad_ord in (0, 5, "0", "5"):
        with pytest.raises(ValueError, match=r"1\.\.4|non-integer"):
            _parse_strict_ordinal_score(bad_ord, context="row 1")

    # silver_deploy.py: 32,769 B routine rejected; open view referencing EITHER silver_restricted OR shape3_payloads fails.
    big_body = (
        "CREATE OR REPLACE TABLE FUNCTION `p.silver_open.big_fn`(a TIMESTAMP, b TIMESTAMP) AS (SELECT '"
        + ("x" * 32_760)
        + "')"
    )
    silver_cfg = DeploySettings(
        mode="silver",
        project_id="pp",
        silver_open_dataset="silver_open",
        silver_restricted_dataset="silver_restricted",
        connection_id="us.conn",
        payload_bucket="bkt",
        shape3_prefix="s3/",
    )
    rep_big = validate_silver_statements_offline(
        sql_dir=REPO_ROOT / "sql",
        stmts=[("big.sql#1", big_body)],
        settings=silver_cfg,
        acc=SilverValidationAccumulator(unresolved=set(), errors=[]),
    )
    assert any("32,768 B" in e for e in rep_big.errors)

    for bad_ref in ("`p.silver_restricted.traces`", "`p.other_ds.shape3_payloads`"):
        open_leak = f"CREATE OR REPLACE VIEW `p.silver_open.v_bad` AS SELECT * FROM {bad_ref}"  # noqa: S608
        rep_leak = validate_silver_statements_offline(
            sql_dir=REPO_ROOT / "sql",
            stmts=[("leak.sql#1", open_leak)],
            settings=silver_cfg,
            acc=SilverValidationAccumulator(unresolved=set(), errors=[]),
        )
        assert any("restricted/Shape-3" in e for e in rep_leak.errors)


@pytest.mark.sql_runner
def test_gold_summary_and_staged_mutants_killed() -> None:
    """Kills surviving Gold calibration status, RL-1 floor, cut-point, NULL IRR, staged BU, and synthetic judge mutants."""
    base = datetime(2026, 11, 21, 11, 0, 0, tzinfo=UTC)
    spans_20 = [
        make_span(f"tr-g-{i:02d}", f"sp-g-{i:02d}", app_id="g-mut-app", offset_s=i, base_time=base)
        for i in range(20)
    ]
    cm_ok = ConfusionMatrix(tp=10, fn=0, tn=10, fp=0)

    with open_runner_for_spans(spans_20) as runner:
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                make_eval_result_row(f"e-n-{i}", "r-n", f"tr-g-{i:02d}", "g-mut-app")
                for i in range(20)
            ],
            append=False,
        )
        # RL-1 and RL-2 require 100 pairs & 100 judged: 20 pairs MUST stay UNCALIBRATED (kills 100->10 mutants).
        seed_sme_confusion(runner, "g-mut-app", cm_ok)
        for regulated_tier in ("RL-1", "RL-2"):
            runner.conn.execute(
                "UPDATE silver_ref__app_registry SET risk_tier = ? WHERE app_id = 'g-mut-app'",
                (regulated_tier,),
            )
            reg_row = runner.query(
                "SELECT passes_irr_gate, calibration_status FROM `agent_eval.v_agent_eval_and_finops_summary` WHERE apphub_application_id = 'g-mut-app'"
            ).rows[0]
            assert int(str(reg_row["passes_irr_gate"])) == 0, regulated_tier
            assert reg_row["calibration_status"] == "UNCALIBRATED", regulated_tier

        # Binary cut-point 0.80 (< 0.85) with high AC2 on RL-5 fails IRR gate in SQL (kills cut-point 0.85 mutant).
        runner.conn.execute(
            "UPDATE silver_ref__app_registry SET risk_tier = 'RL-5' WHERE app_id = 'g-mut-app'"
        )
        cut_pairs = [(3, 2)] * 2 + [(3, 3)] * 8 + [(2, 3)] * 2 + [(2, 2)] * 8
        runner.load_rows(
            "agent_eval.sme_labels",
            [
                {
                    "label_id": f"cut-{i}",
                    "trace_id": f"tr-g-{i:02d}",
                    "apphub_application_id": "g-mut-app",
                    "rubric_id": "groundedness_4pt_v1",
                    "rubric_version": "1.0",
                    "rater_id": "sme_alice+sme_bob",
                    "rater_a_id": "sme_alice",
                    "rater_b_id": "sme_bob",
                    "rater_a_score": h,
                    "rater_b_score": h,
                    "sampling_stratum": "HEALTHY_POPULATION",
                    "rule0_pass": True,
                    "human_ordinal_score": h,
                    "human_pass": h >= 3,
                    "judge_ordinal_score": j,
                    "judge_pass": j >= 3,
                    "judge_model_snapshot_id": "gemini-3.8-flash-001",
                    "judge_prompt_sha256": "test-prompt-sha256-v1",
                    "calibration_snapshot_id": "test-cal-snap-v1",
                    "validation_expiry_date": "2099-12-31",
                    "labeled_at": "2026-11-21T12:10:00+00:00",
                }
                for i, (h, j) in enumerate(cut_pairs)
            ],
            append=False,
        )
        cut_row = runner.query(
            "SELECT passes_irr_gate, calibration_status FROM `agent_eval.v_agent_eval_and_finops_summary` WHERE apphub_application_id = 'g-mut-app'"
        ).rows[0]
        assert int(str(cut_row["passes_irr_gate"])) == 0
        assert cut_row["calibration_status"] == "UNCALIBRATED"

        # Missing ordinal pairs -> NULL passes_irr_gate -> UNCALIBRATED; ref class < 5 -> UNCALIBRATED.
        runner.conn.execute(
            "UPDATE silver_ref__app_registry SET risk_tier = 'RL-3b' WHERE app_id = 'g-mut-app'"
        )
        runner.load_rows(
            "agent_eval.sme_labels",
            [
                {
                    "label_id": f"no-ord-{i}",
                    "trace_id": f"tr-g-{i:02d}",
                    "apphub_application_id": "g-mut-app",
                    "rubric_id": "groundedness_4pt_v1",
                    "rubric_version": "1.0",
                    "rater_id": "sme_alice+sme_bob",
                    "rater_a_id": "sme_alice",
                    "rater_b_id": "sme_bob",
                    "sampling_stratum": "HEALTHY_POPULATION",
                    "rule0_pass": True,
                    "human_ordinal_score": None,
                    "human_pass": i < 10,
                    "judge_ordinal_score": None,
                    "judge_pass": i < 10,
                    "judge_model_snapshot_id": "gemini-3.8-flash-001",
                    "judge_prompt_sha256": "test-prompt-sha256-v1",
                    "calibration_snapshot_id": "test-cal-snap-v1",
                    "validation_expiry_date": "2099-12-31",
                    "labeled_at": "2026-11-21T12:10:00+00:00",
                }
                for i in range(20)
            ],
            append=False,
        )
        null_irr = runner.query(
            "SELECT passes_irr_gate, calibration_status FROM `agent_eval.v_agent_eval_and_finops_summary` WHERE apphub_application_id = 'g-mut-app'"
        ).rows[0]
        assert null_irr["passes_irr_gate"] is None
        assert null_irr["calibration_status"] == "UNCALIBRATED"

        # Reference class floor: tp+fn = 4 (< 5), tn+fp = 16 -> UNCALIBRATED.
        runner.load_rows("agent_eval.sme_labels", (), append=False)
        seed_sme_confusion(runner, "g-mut-app", ConfusionMatrix(tp=4, fn=0, tn=16, fp=0))
        low_pos = runner.query(
            "SELECT calibration_status FROM `agent_eval.v_agent_eval_and_finops_summary` WHERE apphub_application_id = 'g-mut-app'"
        ).rows[0]
        assert low_pos["calibration_status"] == "UNCALIBRATED"


@pytest.mark.sql_runner
def test_gold_staged_bu_isolation_and_synthetic_judge_exclusion() -> None:
    """Staged views block cross-BU same-tenant rows and exclude `is_synthetic=True` judge verdicts."""
    with open_silver_gold_runner(
        RunnerConfig(default_dataset="agent_eval", session_user="bu-iso@example.invalid")
    ) as runner:
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {
                    "principal_email": "bu-iso@example.invalid",
                    "business_unit": "wealth",
                    "tenant_id": "tenant-shared",
                }
            ],
            append=True,
        )
        base_staged = {
            "apphub_application_id": "staged-mut-app",
            "tenant_id": "tenant-shared",
            "effective_risk_tier": "RL-3b",
            "risk_tier": "RL-3b",
            "trace_start_time": "2026-11-21T10:00:00+00:00",
            "trace_end_time": "2026-11-21T10:00:01+00:00",
            "trace_latency_ms": 1000.0,
            "span_count": 1,
            "model_call_count": 1,
            "tool_call_count": 0,
            "tool_error_count": 0,
            "http_429_count": 0,
            "content_missing_call_count": 0,
            "platform_guardrail_blocks": 0,
            "rule0_pass": True,
            "is_loop_or_error_tail": False,
            "is_healthy_slow_tail": False,
            "primary_traffic_type": "production_inference",
            "weighted_burndown_tokens": 100.0,
            "production_inference_usd": 0.01,
            "conflict_escalation_usd": 0.0,
            "agent_gym_eval_usd": 0.0,
            "span_autorater_judge_usd": 0.0,
            "optimize_usd": 0.0,
            "unclassified_usd": 0.0,
            "unpriced_spans": 0,
            "trace_span_cost_usd": 0.01,
            "sampling_mode": "full",
            "has_trace_payload": True,
            "empty_prior_history": True,
            "payload_read_incomplete": False,
            "prior_turn_matched": True,
            "staged_at": "2026-11-21T10:05:00+00:00",
        }
        runner.load_rows(
            "agent_eval_internal.gold_staged_trace_eval",
            [
                {**base_staged, "trace_id": "tr-bu-ok", "business_unit": "wealth"},
                {**base_staged, "trace_id": "tr-bu-other", "business_unit": "retail"},
            ],
            append=False,
        )
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                {
                    **make_eval_result_row("ev-syn", "r-syn", "tr-bu-ok", "staged-mut-app"),
                    "is_synthetic": True,
                }
            ],
            append=False,
        )
        vis_tids = [
            str(r["trace_id"])
            for r in runner.query("SELECT trace_id FROM `agent_eval.v_staged_trace_eval`").rows
        ]
        assert vis_tids == ["tr-bu-ok"]
        st_sum = runner.query(
            "SELECT judged_samples FROM `agent_eval.v_staged_agent_eval_and_finops_summary`"
        ).rows[0]
        assert int(str(st_sum["judged_samples"])) == 0


@pytest.mark.sql_runner
def test_silver_spans_dedup_and_unattested_traffic_type_mutants_killed() -> None:
    """Kills `spans.sql:358` registry-match dedup mutant and `model_calls.sql:143` app-declared traffic_type mutant."""
    silver_sql = REPO_ROOT / "sql" / "silver"
    schema_dir = silver_sql / "schema"
    manifest = REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json"
    with OfflineSqlRunner(
        RunnerConfig(current_date_utc="2026-11-26", current_timestamp_utc="2026-11-26T12:00:00Z")
    ) as runner:
        runner.load_silver_manifest(manifest, schema_dir=schema_dir)
        runner.register_silver_file(silver_sql / "spans.sql")
        runner.register_silver_file(silver_sql / "model_calls.sql")
        # Add a second overlapping SCD-2 row for the same app_id so without match_rn=1 spans duplicates rows.
        runner.load_rows(
            "silver_ref.app_registry",
            [
                {
                    "app_id": "dup-reg-app",
                    "service_name": "dup-reg-svc",
                    "environment": "prod",
                    "business_unit": "retail",
                    "risk_tier": "RL-3b",
                    "payload_profile": "full",
                    "sampling_mode": "full",
                    "allowed_landing_places": '["obs_traces._AllSpans"]',
                    "effective_from": "2026-01-01T00:00:00Z",
                    "effective_to": None,
                },
                {
                    "app_id": "dup-reg-app",
                    "service_name": "dup-reg-svc",
                    "environment": "prod",
                    "business_unit": "retail",
                    "risk_tier": "RL-3b",
                    "payload_profile": "full",
                    "sampling_mode": "full",
                    "allowed_landing_places": '["obs_traces._AllSpans"]',
                    "effective_from": "2026-06-01T00:00:00Z",
                    "effective_to": None,
                },
            ],
            append=True,
        )
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                {
                    "trace_id": "dddd0000000000000000000000000001",
                    "span_id": "d000000000000001",
                    "parent_span_id": None,
                    "name": "generate_content",
                    "kind": 1,
                    "start_time": "2026-11-25 10:00:00 UTC",
                    "end_time": "2026-11-25 10:00:01 UTC",
                    "receive_time": "2026-11-25 10:00:02 UTC",
                    "status": {"code": 1, "message": ""},
                    "instrumentation_scope": {"name": "test.sdk"},
                    "resource": {
                        "attributes": json.dumps(
                            {
                                "apphub.application.id": "dup-reg-app",
                                "service.name": "dup-reg-svc",
                                "deployment.environment.name": "prod",
                            }
                        )
                    },
                    "attributes": json.dumps(
                        {
                            "gen_ai.operation.name": "generate_content",
                            "gen_ai.request.model": "gemini-3.8-flash",
                            "gen_ai.usage.input_tokens": 20,
                            "gen_ai.usage.output_tokens": 5,
                            "bq_eval.traffic_type": "production_inference",
                        }
                    ),
                }
            ],
            append=True,
        )
        sp_rows = runner.query(
            "SELECT span_id FROM `showcase-project.silver_internal.spans`(TIMESTAMP '2026-11-25 00:00:00 UTC', TIMESTAMP '2026-11-26 00:00:00 UTC') "
            "WHERE trace_id = 'dddd0000000000000000000000000001'"
        ).rows
        assert len(sp_rows) == 1
        mc = runner.query(
            "SELECT traffic_type, traffic_type_attested FROM `showcase-project.silver_open.model_calls`(TIMESTAMP '2026-11-25 00:00:00 UTC', TIMESTAMP '2026-11-26 00:00:00 UTC') "
            "WHERE trace_id = 'dddd0000000000000000000000000001'"
        ).rows[0]
        assert mc["traffic_type"] == "production_inference"
        assert int(str(mc["traffic_type_attested"])) == 0


@pytest.mark.sql_runner
def test_unjudged_tail_and_bq_client_error_mutants_killed() -> None:
    """Kills unjudged-tail stratum mutant (`sql/gold/hub/calibrated_summary.sql`) and `bq_client.py` non-zero exit mutant."""
    import subprocess

    from bq_eval.deploy.engine.bq_client import CliProcessHooks, bq_cli_query_runner

    # bq_client.py: non-zero bq CLI exit MUST raise OSError (never silently return []).
    def _fail_cmd(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(args=["bq"], returncode=1, stdout="[]", stderr="boom")

    runner_fn = bq_cli_query_runner(
        "demo-proj", hooks=CliProcessHooks(which_fn=lambda _b: "/usr/bin/bq", run_cmd=_fail_cmd)
    )
    with pytest.raises(OSError, match="BigQuery query failed: boom"):
        runner_fn("SELECT 1")

    # calibrated_summary.sql: unjudged tail stratum (tp_c > 0, tj_c = 0) MUST stay UNCALIBRATED.
    base = datetime(2026, 11, 21, 11, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            f"tr-h-{i:02d}", f"sp-h-{i:02d}", app_id="tail-mut-app", offset_s=i, base_time=base
        )
        for i in range(10)
    ] + [
        make_span(
            "tr-t-00",
            "sp-t-00",
            app_id="tail-mut-app",
            offset_s=30,
            latency_ms=60_000.0,
            base_time=base,
        )
    ]
    with open_runner_for_spans(spans) as runner:
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                make_eval_result_row(f"eh-{i}", "rh", f"tr-h-{i:02d}", "tail-mut-app")
                for i in range(10)
            ],
            append=False,
        )
        seed_sme_confusion(runner, "tail-mut-app", ConfusionMatrix(tp=6, fn=0, tn=6, fp=0))
        row = runner.query(
            "SELECT calibration_status FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'tail-mut-app'"
        ).rows[0]
        assert row["calibration_status"] == "UNCALIBRATED"
