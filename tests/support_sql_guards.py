"""Assertion groups of `test_shipped_sql_fail_closed_and_boundary_branches`, and the query extractor
they share with the quota tests. They sit outside the test file because of the 800-line cap.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.core.contract.otel import (
    FinOpsTrafficType,
    GenAISpanKind,
    OTelGenAISpanRecord,
    TracePayloadRecord,
)
from bq_eval.core.contract.results import ConfusionMatrix
from tests.conftest import (
    SQL_DIR,
    make_eval_result_row,
    make_sor_event,
    make_span,
    make_tool_span,
    open_runner_for_spans,
    seed_sme_confusion,
)


def extract_selected_candidates_query(  # noqa: PLR0913
    quota_sql: str,
    *,
    rubric_id: str = "groundedness_4pt_v1",
    quota_date_utc: str = "2026-11-21",
    now_utc: str = "2026-11-21T12:00:00Z",
    headroom_tokens: int = 1000,
    lookback_hours: int = 24,
    canary_pct: int = 100,
    select_cols: str = "trace_id, apphub_application_id, est_call_tokens",
) -> str:
    start_marker = "CREATE OR REPLACE TEMP TABLE _quota_selected_candidates AS\n"
    end_marker = ";\n\n    SET v_selected_count"
    inner = quota_sql.split(start_marker, maxsplit=1)[1].split(end_marker, maxsplit=1)[0]
    return (
        inner.replace("p_rubric_id", f"'{rubric_id}'")
        .replace("v_quota_date_utc", f"DATE '{quota_date_utc}'")
        .replace("v_now_utc", f"TIMESTAMP '{now_utc}'")
        .replace("v_lookback_hours", str(lookback_hours))
        .replace("v_call_headroom_tokens", str(headroom_tokens))
        .replace("v_eval_run_id", "'sched_test_run'")
        .replace("COALESCE(p_canary_sample_pct, 10)", str(canary_pct))
        .replace(
            "SELECT * EXCEPT (app_cumulative_tokens, global_cumulative_tokens, "
            "app_remaining_today, global_remaining_today)",
            f"SELECT {select_cols}",
        )
    )


def assert_unregistered_and_cliff_and_tool_loop_sql_guards() -> None:
    """Guard `'unregistered_app'` fallback, exact `200K` (`input + cache_read`) cliff, `min_cache_tokens`, and `8`-vs-`9` tools."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans: list[OTelGenAISpanRecord] = [
        make_span(
            "tr-unreg-1",
            "sp-unreg-1",
            app_id=None,
            service_name="self-reported-svc",
            otel_span_kind="SPAN_KIND_SERVER",
            input_tokens=200_000,
            cached_input_tokens=0,
            output_tokens=10_000,
            thinking_tokens=0,
            base_time=base,
        ),
        make_span(
            "tr-cliff-200k-cached",
            "sp-cliff-200k-cached",
            app_id="cliff-app",
            input_tokens=200_000,
            cached_input_tokens=50_000,
            output_tokens=10_000,
            thinking_tokens=0,
            offset_s=1,
            base_time=base,
        ),
        make_span(
            "tr-cliff-200001",
            "sp-cliff-200001",
            app_id="cliff-app",
            input_tokens=200_001,
            cached_input_tokens=50_000,
            output_tokens=10_000,
            thinking_tokens=0,
            offset_s=2,
            base_time=base,
        ),
        make_span(
            "tr-sub-cache-floor",
            "sp-sub-cache-floor",
            app_id="cliff-app",
            input_tokens=512,
            cached_input_tokens=0,
            output_tokens=100,
            thinking_tokens=0,
            offset_s=3,
            base_time=base,
        ),
    ]
    for count_tag, n_tools in (("tr-tools-8", 8), ("tr-tools-9", 9)):
        root_id = f"sp-{count_tag}-root"
        spans.append(
            make_span(
                count_tag,
                root_id,
                app_id="tool-app",
                span_kind=GenAISpanKind.INVOKE_AGENT,
                input_tokens=2_000,
                cached_input_tokens=0,
                output_tokens=100,
                thinking_tokens=0,
                offset_s=10,
                base_time=base,
            )
        )
        for i in range(n_tools):
            spans.append(
                make_tool_span(
                    count_tag,
                    f"sp-{count_tag}-{i}",
                    root_id,
                    app_id="tool-app",
                    latency_ms=10.0,
                    offset_s=10,
                    offset_ms=10 + i,
                    attributes={"gen_ai.tool.call.arguments": f'{{"idx": {i}}}'},
                    base_time=base,
                )
            )

    with open_runner_for_spans(spans) as runner:
        wf_200k = runner.query(
            "SELECT apphub_application_id, is_long_context_cliff, meets_min_cache_floor, span_cost_usd "
            "FROM `agent_eval.v_trace_waterfall` WHERE trace_id = 'tr-unreg-1'"
        ).rows[0]
        wf_200k_cached = runner.query(
            "SELECT is_long_context_cliff FROM `agent_eval.v_trace_waterfall` "
            "WHERE trace_id = 'tr-cliff-200k-cached'"
        ).rows[0]
        wf_200001 = runner.query(
            "SELECT is_long_context_cliff FROM `agent_eval.v_trace_waterfall` "
            "WHERE trace_id = 'tr-cliff-200001'"
        ).rows[0]
        wf_sub_floor = runner.query(
            "SELECT meets_min_cache_floor, min_cache_tokens FROM `agent_eval.v_trace_waterfall` "
            "WHERE trace_id = 'tr-sub-cache-floor'"
        ).rows[0]
        eval_unreg = runner.query(
            "SELECT apphub_application_id, effective_risk_tier "
            "FROM `agent_eval.v_trace_sql_evaluation` WHERE trace_id = 'tr-unreg-1'"
        ).rows[0]

        assert wf_200k["apphub_application_id"] == "unregistered_app"
        assert eval_unreg["apphub_application_id"] == "unregistered_app"
        assert eval_unreg["effective_risk_tier"] == "RL-1"
        assert int(str(wf_200k["is_long_context_cliff"])) == 0
        assert int(str(wf_200k["meets_min_cache_floor"])) == 1
        assert float(str(wf_200k["span_cost_usd"])) == pytest.approx(0.036, abs=1e-12)
        assert int(str(wf_200k_cached["is_long_context_cliff"])) == 0
        assert int(str(wf_200001["is_long_context_cliff"])) == 1
        assert int(str(wf_sub_floor["min_cache_tokens"])) == 1024
        assert int(str(wf_sub_floor["meets_min_cache_floor"])) == 0

        s1_t8 = runner.query(
            "SELECT step1_pass FROM `agent_eval.v_step1_trace_eval` WHERE trace_id = 'tr-tools-8'"
        ).rows[0]
        s1_t9 = runner.query(
            "SELECT step1_pass FROM `agent_eval.v_step1_trace_eval` WHERE trace_id = 'tr-tools-9'"
        ).rows[0]
        ent_t8 = runner.query(
            "SELECT rule0_pass FROM `agent_eval.v_trace_sql_evaluation` WHERE trace_id = 'tr-tools-8'"
        ).rows[0]
        ent_t9 = runner.query(
            "SELECT rule0_pass FROM `agent_eval.v_trace_sql_evaluation` WHERE trace_id = 'tr-tools-9'"
        ).rows[0]
        assert int(str(s1_t8["step1_pass"])) == 1 and int(str(ent_t8["rule0_pass"])) == 1
        assert int(str(s1_t9["step1_pass"])) == 0 and int(str(ent_t9["rule0_pass"])) == 0

        worm_row = runner.query(
            "SELECT silver_sql_version, snapshot_sha256, policy_verdicts_json "
            "FROM `agent_eval.v_gold_worm_snapshot_candidates` WHERE trace_id = 'tr-tools-8'"
        ).rows[0]
        assert worm_row["silver_sql_version"] == "v0.7.0"
        assert len(str(worm_row["snapshot_sha256"])) == 64
        worm_verdicts = json.loads(str(worm_row["policy_verdicts_json"]))
        assert worm_verdicts["rule0_pass"] is True
        assert worm_verdicts["identity_gate_pass"] is True
        assert worm_verdicts["skill_gate_pass"] is True
        worm_t9 = runner.query(
            "SELECT policy_verdicts_json FROM `agent_eval.v_gold_worm_snapshot_candidates` "
            "WHERE trace_id = 'tr-tools-9'"
        ).rows[0]
        assert json.loads(str(worm_t9["policy_verdicts_json"]))["rule0_pass"] is False
        opt_row = runner.query(
            "SELECT mounted_skills FROM `agent_eval.v_optimizer_gold_export` "
            "WHERE apphub_application_id = 'tool-app'"
        ).rows[0]
        assert opt_row["mounted_skills"] is None
        assert runner.query("SELECT TO_JSON_STRING(CAST(NULL AS JSON)) AS s").rows[0]["s"] == "null"

        runner.load_rows(
            "silver_internal.workflow_events_sor",
            [
                make_sor_event(
                    "ev-orphan-1",
                    "action.committed",
                    "act-missing-tool-99",
                    trace_id="tr-tools-8",
                    action_args='{"amount":100}',
                    event_time="2026-11-21T12:00:15+00:00",
                )
            ],
            append=False,
        )
        orphans = runner.query("SELECT * FROM `agent_eval.v_orphan_committed_actions`").rows
        assert len(orphans) == 1
        assert orphans[0]["orphan_status"] == "MISSING_TOOL_SPAN"
        ent_t8_after_orphan = runner.query(
            "SELECT orphan_commit_count, rule0_pass FROM `agent_eval.v_trace_sql_evaluation` "
            "WHERE trace_id = 'tr-tools-8'"
        ).rows[0]
        assert int(str(ent_t8_after_orphan["orphan_commit_count"])) == 1
        assert int(str(ent_t8_after_orphan["rule0_pass"])) == 0


def assert_dedup_cpvo_rule0_and_nfr_sql_guards() -> None:
    """Guard eval dedup DESC order, unverified CPVO denominator, Rule-0 filters, NFR gate fail, and lane default."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans: list[OTelGenAISpanRecord] = []
    for i in range(12):
        r0 = i < 10
        oid = f"out-g-{i:02d}" if i < 2 else None
        spans.append(
            make_span(
                f"trace-g-{i:02d}",
                f"span-g-{i:02d}",
                app_id="guard-app",
                outcome_id=oid,
                outcome_owner="guard-app" if oid else None,
                status_code="OK" if r0 else "ERROR",
                rule0_pass=r0,
                input_tokens=100_000,
                cached_input_tokens=0,
                output_tokens=10_000,
                thinking_tokens=0,
                latency_ms=500.0,
                offset_s=i * 2,
                base_time=base,
            )
        )
        if oid is not None:
            spans.append(
                make_span(
                    f"trace-g-{i:02d}",
                    f"span-g-close-{i:02d}",
                    parent_span_id=f"span-g-{i:02d}",
                    span_name="outcome.closed",
                    app_id="guard-app",
                    outcome_id=oid,
                    outcome_owner="guard-app",
                    model_name="none",
                    input_tokens=0,
                    cached_input_tokens=0,
                    output_tokens=0,
                    thinking_tokens=0,
                    latency_ms=0.0,
                    offset_s=i * 2 + 1,
                    attributes={
                        "outcome.status": "succeeded" if i == 0 else "escalated",
                        "outcome.verified": "true" if i == 0 else "false",
                    },
                    base_time=base,
                )
            )

    spans.append(
        make_span(
            "tr-unk-lane",
            "sp-unk-lane",
            app_id="lane-app",
            finops_traffic_type=FinOpsTrafficType.UNCLASSIFIED,
            input_tokens=10_000,
            cached_input_tokens=0,
            output_tokens=500,
            thinking_tokens=0,
            offset_s=30,
            base_time=base,
        )
    )

    with open_runner_for_spans(spans) as runner:
        eval_rows: list[dict[str, object]] = [
            make_eval_result_row(
                "ev-g-00-old",
                "run-1",
                "trace-g-00",
                "guard-app",
                outcome_id="out-g-00",
                passed=False,
                input_tokens=100_000,
                output_tokens=10_000,
                evaluated_at="2026-11-21T12:01:00+00:00",
                policy_sha256="sha-v1",
                target_clause_id="CL-1",
            ),
            make_eval_result_row(
                "ev-g-00-new",
                "run-1",
                "trace-g-00",
                "guard-app",
                outcome_id="out-g-00",
                passed=True,
                input_tokens=1_000,
                output_tokens=100,
                policy_sha256="sha-v1",
                target_clause_id="CL-1",
            ),
            *[
                make_eval_result_row(
                    f"ev-g-{i:02d}",
                    "run-1",
                    f"trace-g-{i:02d}",
                    "guard-app",
                    outcome_id=f"out-g-{i:02d}" if i < 2 else None,
                    passed=True,
                    input_tokens=1_000,
                    output_tokens=100,
                    policy_sha256="sha-v1",
                    target_clause_id="CL-1",
                )
                for i in range(1, 10)
            ],
            *[
                make_eval_result_row(
                    f"ev-g-r0f-{i}",
                    "run-1",
                    f"trace-g-{i:02d}",
                    "guard-app",
                    passed=False,
                    sampling_stratum="ERROR_OR_SLA_TAIL",
                    rule0_pass=False,
                    input_tokens=1_000,
                    output_tokens=100,
                    policy_sha256="sha-v1",
                    target_clause_id="CL-1",
                )
                for i in (10, 11)
            ],
            make_eval_result_row(
                "ev-g-01-flip",
                "run-2",
                "trace-g-01",
                "guard-app",
                outcome_id="out-g-01",
                passed=False,
                input_tokens=1_000,
                output_tokens=100,
                evaluated_at="2026-11-21T13:00:00+00:00",
                policy_sha256="sha-v2",
                amended_clause_ids="CL-9",
                target_clause_id="CL-1",
            ),
        ]
        runner.load_rows("agent_eval.eval_results", eval_rows, append=False)
        seed_sme_confusion(runner, "guard-app", ConfusionMatrix(tp=10, fn=0, tn=10, fp=0))
        corrupt_sme = [
            {
                "label_id": f"corrupt-{idx}",
                "trace_id": f"corrupt-tr-{idx}",
                "apphub_application_id": "guard-app",
                "rubric_id": "groundedness_4pt_v1",
                "rater_id": "sme_corrupt",
                "rule0_pass": False,
                "human_ordinal_score": 4 if idx < 25 else 1,
                "human_pass": idx < 25,
                "judge_ordinal_score": 1 if idx < 25 else 4,
                "judge_pass": idx >= 25,
                "labeled_at": "2026-11-21T12:10:00+00:00",
            }
            for idx in range(50)
        ]
        runner.load_rows("agent_eval.sme_labels", corrupt_sme, append=True)

        cpvo = runner.query(
            "SELECT total_outcomes, verified_outcomes, total_ai_cost_usd, "
            "cost_per_verified_outcome_ai_usd "
            "FROM `agent_eval.v_enterprise_cost_per_verified_outcome` "
            "WHERE apphub_application_id = 'guard-app'"
        ).rows[0]
        summ = runner.query(
            "SELECT judged_samples, raw_judge_pass_rate, calibrated_pass_rate, gwet_ac2 "
            "FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'guard-app'"
        ).rows[0]
        nfr = runner.query(
            "SELECT unamended_negative_flips, passes_nfr_gate "
            "FROM `agent_eval.v_step3_policy_nfr_gate` "
            "WHERE apphub_application_id = 'guard-app'"
        ).rows[0]
        lane_row = runner.query(
            "SELECT traffic_lane FROM `agent_eval.v_focus_three_pool_hourly_chargeback` "
            "WHERE apphub_application_id = 'lane-app'"
        ).rows[0]

    assert int(str(cpvo["total_outcomes"])) == 2
    assert int(str(cpvo["verified_outcomes"])) == 1
    assert float(str(cpvo["cost_per_verified_outcome_ai_usd"])) == pytest.approx(
        float(str(cpvo["total_ai_cost_usd"])), abs=1e-12
    )
    assert int(str(summ["judged_samples"])) == 10
    assert float(str(summ["raw_judge_pass_rate"])) == pytest.approx(0.90, abs=1e-12)
    assert float(str(summ["calibrated_pass_rate"])) == pytest.approx(0.90, abs=1e-12)
    assert float(str(summ["gwet_ac2"])) == pytest.approx(1.0, abs=1e-12)
    assert int(str(nfr["unamended_negative_flips"])) == 1
    assert int(str(nfr["passes_nfr_gate"])) == 0
    assert lane_row["traffic_lane"] == "prod"


def assert_quota_views_and_procedure_sql_guards() -> None:
    """Guard `FAILED_BILLED`, exact cap boundary, and procedure candidate-selection SQL."""
    quota_path = SQL_DIR / "gold" / "regional" / "quota_guard.sql"
    quota_text = quota_path.read_text(encoding="utf-8")
    assert "IF COALESCE(v_quota_exceeded, TRUE) THEN" in quota_text
    assert "UNNEST(v_app_batches)" in quota_text
    assert "MERGE INTO `agent_eval.eval_daily_quota_state`" in quota_text
    assert "UPDATE `agent_eval.eval_daily_quota_state`" in quota_text
    assert "COALESCE(status, '') = ''" in quota_text
    assert "ordinal_score BETWEEN 1 AND 4" in quota_text
    assert "EXCEPTION WHEN ERROR THEN" in quota_text
    assert "SET status = 'FAILED_BILLED'" in quota_text

    base = datetime(2026, 11, 21, 11, 10, 0, tzinfo=UTC)
    cand_specs = [
        ("tr-p-a1", "o1", "app-a", 0),
        ("tr-p-a2", "o2", "app-a", 60),
        ("tr-p-a3", "o3", "app-a", 120),
        ("tr-p-b1", "o4", "app-b", 180),
        ("tr-p-b2", "o5", "app-b", 240),
    ]
    spans = [
        make_span(tid, f"sp-{tid}", app_id=app_id, outcome_id=oid, offset_s=off, base_time=base)
        for tid, oid, app_id, off in cand_specs
    ]
    payloads = [
        TracePayloadRecord(
            trace_id=tid,
            apphub_application_id=app_id,
            ingested_at=base + timedelta(seconds=off),
            user_prompt="x" * 6600,
            retrieved_context="",
            final_response="ok",
        )
        for tid, _, app_id, off in cand_specs
    ]
    with open_runner_for_spans(
        spans,
        payloads=payloads,
        current_date_utc="2026-11-21",
        current_timestamp_utc="2026-11-21T12:00:00+00:00",
    ) as runner:
        runner.load_rows(
            "agent_eval.eval_daily_quota_config",
            [
                {
                    "quota_name": "default_step2_daily_cap",
                    "apphub_application_id": "*",
                    "daily_judge_token_cap": 10_000,
                    "per_app_default_token_cap": 6_000,
                    "max_output_tokens": 1_000,
                    "thinking_budget_tokens": 0,
                    "updated_at": "2026-11-21T00:00:00+00:00",
                }
            ],
            append=False,
        )
        runner.load_rows(
            "agent_eval.eval_daily_quota_reservations",
            [
                {
                    "reservation_id": "r-fb",
                    "quota_date_utc": "2026-11-21",
                    "apphub_application_id": "app-q",
                    "rubric_id": "groundedness_4pt_v1",
                    "reserved_tokens": 4_000,
                    "status": "FAILED_BILLED",
                    "created_at": "2026-11-21T08:00:00+00:00",
                    "updated_at": "2026-11-21T08:01:00+00:00",
                },
                {
                    "reservation_id": "r-rel",
                    "quota_date_utc": "2026-11-21",
                    "apphub_application_id": "app-q",
                    "rubric_id": "groundedness_4pt_v1",
                    "reserved_tokens": 99_999,
                    "status": "RELEASED",
                    "created_at": "2026-11-21T08:00:00+00:00",
                    "updated_at": "2026-11-21T08:01:00+00:00",
                },
                {
                    "reservation_id": "r-com",
                    "quota_date_utc": "2026-11-21",
                    "apphub_application_id": "app-q",
                    "rubric_id": "groundedness_4pt_v1",
                    "reserved_tokens": 99_999,
                    "status": "COMMITTED",
                    "created_at": "2026-11-21T08:00:00+00:00",
                    "updated_at": "2026-11-21T08:01:00+00:00",
                },
            ],
            append=False,
        )
        runner.load_rows(
            "agent_eval.eval_results",
            [
                {
                    "eval_id": "e-q1",
                    "eval_run_id": "r1",
                    "trace_id": "t-q1",
                    "apphub_application_id": "app-q",
                    "rubric_id": "groundedness_4pt_v1",
                    "judge_model": "gemini-3.8-flash",
                    "sampling_stratum": "CANARY_5PCT",
                    "rule0_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 2_000,
                    "judge_output_tokens": 0,
                    "judge_thinking_tokens": 0,
                    "evaluated_at": "2026-11-21T09:00:00+00:00",
                },
                {
                    "eval_id": "e-q2",
                    "eval_run_id": "r1",
                    "trace_id": "t-q2",
                    "apphub_application_id": "app-other",
                    "rubric_id": "groundedness_4pt_v1",
                    "judge_model": "gemini-3.8-flash",
                    "sampling_stratum": "CANARY_5PCT",
                    "rule0_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 3_999,
                    "judge_output_tokens": 0,
                    "judge_thinking_tokens": 0,
                    "evaluated_at": "2026-11-21T09:00:00+00:00",
                },
            ],
            append=False,
        )
        g_below = runner.query("SELECT * FROM `agent_eval.v_step2_daily_quota_status`").rows[0]
        a_rows = {
            str(r["apphub_application_id"]): dict(r)
            for r in runner.query("SELECT * FROM `agent_eval.v_step2_app_daily_quota_status`").rows
        }
        assert int(str(g_below["tokens_reserved_today"])) == 4_000
        assert int(str(g_below["tokens_remaining_today"])) == 1
        assert int(str(g_below["quota_available"])) == 1
        assert int(str(a_rows["app-q"]["app_tokens_reserved_today"])) == 4_000
        assert int(str(a_rows["app-q"]["app_tokens_remaining_today"])) == 0
        assert int(str(a_rows["app-q"]["app_quota_available"])) == 0

        runner.load_rows(
            "agent_eval.eval_results",
            [
                {
                    **make_eval_result_row(
                        "e-q3", "r1", "t-q3", "app-other", evaluated_at="2026-11-21T09:05:00+00:00"
                    ),
                    "sampling_stratum": "CANARY_5PCT",
                    "judge_input_tokens": 1,
                    "judge_output_tokens": 0,
                    "judge_thinking_tokens": 0,
                }
            ],
            append=True,
        )
        g_exact = runner.query(
            "SELECT tokens_remaining_today, quota_available FROM `agent_eval.v_step2_daily_quota_status`"
        ).rows[0]
        assert int(str(g_exact["tokens_remaining_today"])) == 0
        assert int(str(g_exact["quota_available"])) == 0

        runner.load_rows("agent_eval.eval_results", (), append=False)
        runner.load_rows("agent_eval.eval_daily_quota_reservations", (), append=False)
        selected = runner.query(extract_selected_candidates_query(quota_text)).rows
        assert [str(r["trace_id"]) for r in selected] == ["tr-p-a1", "tr-p-a2", "tr-p-b1"]
