"""Gold quota guard, traffic priority, and counterparty SQL tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.core.contract.otel import TracePayloadRecord
from bq_eval.core.engine.sql_eval import build_ai_evaluate_agent_sql
from bq_eval.core.engine.sql_render import render_sql
from bq_eval.runner.contract.spec import OFFLINE_DEPLOY_SETTINGS
from tests.conftest import (
    SQL_DIR,
    make_span,
    open_runner_for_spans,
    parse_bigquery_sql,
)
from tests.support import extract_selected_candidates_query

pytestmark = pytest.mark.sql_runner


def _extract_quota_exceeded_query(
    quota_sql: str,
    *,
    quota_date_utc: str,
    app_batches: list[tuple[str, int]],
    batch_tokens: int,
) -> str:
    rendered_sql = render_sql(quota_sql, OFFLINE_DEPLOY_SETTINGS)
    start_marker = "SET v_quota_exceeded = (\n"
    end_marker = "\n        );\n\n        IF COALESCE(v_quota_exceeded, TRUE) THEN"
    subquery = rendered_sql.split(start_marker, maxsplit=1)[1].split(end_marker, maxsplit=1)[0]
    union_rows = " UNION ALL ".join(
        f"SELECT '{app_id}' AS apphub_application_id, {tokens} AS batch_tokens"
        for app_id, tokens in app_batches
    )
    return (
        subquery.replace(
            "WITH global_cfg AS (",
            f"WITH req_batches AS ({union_rows}), global_cfg AS (",
        )
        .replace("UNNEST(v_app_batches)", "req_batches")
        .replace("v_quota_date_utc", f"DATE '{quota_date_utc}'")
        .replace("v_batch_tokens", str(batch_tokens))
    )


def test_quota_guard_and_engine_b_sql_contract() -> None:
    """Quota guard procedure SQL and Engine B persist SQL enforce cap, transaction, and scoring rules."""
    quota_sql = (SQL_DIR / "gold" / "regional" / "quota_guard.sql").read_text(encoding="utf-8")
    assert "CREATE OR REPLACE PROCEDURE `agent_eval.run_daily_quota_guarded_judge`" in quota_sql
    assert "app_cumulative_tokens <= app_remaining_today" in quota_sql
    assert "global_cumulative_tokens <= global_remaining_today" in quota_sql
    assert "BEGIN TRANSACTION;" in quota_sql
    assert "FAILED_BILLED" in quota_sql

    engine_b_persist_sql = build_ai_evaluate_agent_sql(
        project_id="demo-proj",
        canary_sample_pct=10,
        persist_run_id="run_2026_11_21_eval_agent",
    )
    parse_bigquery_sql(engine_b_persist_sql, "build_ai_evaluate_agent_sql(persist)")
    assert "v_eval_agent_turns" in engine_b_persist_sql
    assert "v_bqaa_" not in engine_b_persist_sql
    assert "DIV(CHAR_LENGTH(TO_JSON_STRING(eval_out.trace)), 4)" in engine_b_persist_sql
    assert "DIV(CHAR_LENGTH(COALESCE(metric_row.explanation, '')), 4)" in engine_b_persist_sql
    assert "AND metric_row.metric_name = existing.rubric_id" in engine_b_persist_sql
    assert "WHERE metric_row.score IS NOT NULL" in engine_b_persist_sql
    assert "(ordinal_score >= 3) AS binary_pass" in engine_b_persist_sql


def test_daily_quota_guard_no_config_fanout_and_engine_b_quota_trip() -> None:
    """`v_step2_daily_quota_status` ignores extra config rows, retains billed retries, and trips on Engine B."""
    with open_runner_for_spans(
        current_date_utc="2026-11-21",
        current_timestamp_utc="2026-11-21T12:00:00+00:00",
    ) as runner:
        runner.load_rows(
            "agent_eval.eval_daily_quota_config",
            [
                {
                    "quota_name": "default_step2_daily_cap",
                    "apphub_application_id": "*",
                    "daily_judge_token_cap": 2_000_000,
                    "per_app_default_token_cap": 500_000,
                    "max_output_tokens": 2048,
                    "thinking_budget_tokens": 1024,
                    "updated_at": "2026-11-21T00:00:00+00:00",
                },
                {
                    "quota_name": "secondary_profile",
                    "apphub_application_id": "app-a",
                    "daily_judge_token_cap": 1_500_000,
                    "per_app_default_token_cap": 500_000,
                    "max_output_tokens": 2048,
                    "thinking_budget_tokens": 1024,
                    "updated_at": "2026-11-21T00:00:00+00:00",
                },
            ],
            append=False,
        )
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                {
                    "eval_id": "e1",
                    "eval_run_id": "run-a",
                    "trace_id": "t1",
                    "apphub_application_id": "app-a",
                    "rubric_id": "groundedness_4pt_v1",
                    "judge_model": "gemini-3.8-flash",
                    "sampling_stratum": "CANARY_5PCT",
                    "rule0_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 700_000,
                    "judge_output_tokens": 100_000,
                    "judge_thinking_tokens": 0,
                    "evaluated_at": "2026-11-21T08:00:00+00:00",
                },
                {
                    "eval_id": "e1-retry",
                    "eval_run_id": "run-a",
                    "trace_id": "t1",
                    "apphub_application_id": "app-a",
                    "rubric_id": "groundedness_4pt_v1",
                    "judge_model": "gemini-3.8-flash",
                    "sampling_stratum": "CANARY_5PCT",
                    "rule0_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 200_000,
                    "judge_output_tokens": 0,
                    "judge_thinking_tokens": 0,
                    "evaluated_at": "2026-11-21T08:05:00+00:00",
                },
                {
                    "eval_id": "e2",
                    "eval_run_id": "run-b",
                    "trace_id": "t2",
                    "apphub_application_id": "app-b",
                    "rubric_id": "hallucination_v1",
                    "judge_model": "ai_evaluate_agent_managed",
                    "sampling_stratum": "SAMPLE_10PCT",
                    "rule0_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 450_000,
                    "judge_output_tokens": 50_000,
                    "judge_thinking_tokens": 0,
                    "evaluated_at": "2026-11-21T09:00:00+00:00",
                },
            ],
            append=False,
        )
        runner.load_rows(
            "agent_eval.eval_daily_quota_reservations",
            [
                {
                    "reservation_id": "res-1",
                    "quota_date_utc": "2026-11-21",
                    "apphub_application_id": "app-b",
                    "rubric_id": "hallucination_v1",
                    "reserved_tokens": 100_000,
                    "status": "RESERVED",
                    "created_at": "2026-11-21T09:05:00+00:00",
                    "updated_at": "2026-11-21T09:05:00+00:00",
                }
            ],
            append=False,
        )
        row = runner.query("SELECT * FROM `agent_eval.v_step2_daily_quota_status`").rows[0]
        assert int(str(row["daily_judge_token_cap"])) == 2_000_000
        assert int(str(row["tokens_used_today"])) == 1_500_000
        assert int(str(row["tokens_reserved_today"])) == 100_000
        assert int(str(row["tokens_remaining_today"])) == 400_000
        assert bool(row["quota_available"]) is True

        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                {
                    "eval_id": "e3",
                    "eval_run_id": "run-b",
                    "trace_id": "t2",
                    "apphub_application_id": "app-b",
                    "rubric_id": "safety_v1",
                    "judge_model": "ai_evaluate_agent_managed",
                    "sampling_stratum": "SAMPLE_10PCT",
                    "rule0_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 450_000,
                    "judge_output_tokens": 50_000,
                    "judge_thinking_tokens": 0,
                    "evaluated_at": "2026-11-21T10:00:00+00:00",
                }
            ],
            append=True,
        )
        tripped = runner.query("SELECT * FROM `agent_eval.v_step2_daily_quota_status`").rows[0]
        assert int(str(tripped["tokens_used_today"])) == 2_000_000
        assert int(str(tripped["tokens_remaining_today"])) == 0
        assert bool(tripped["quota_available"]) is False


def test_quota_reservation_check_executes() -> None:
    """`SET v_quota_exceeded` executes cleanly on under-cap/over-cap batches and excludes `ERROR` spans."""
    quota_sql = (SQL_DIR / "gold" / "regional" / "quota_guard.sql").read_text(encoding="utf-8")
    for sql_file in sorted(SQL_DIR.rglob("*.sql")):
        assert "SELEC " not in sql_file.read_text(encoding="utf-8")

    base = datetime(2026, 11, 21, 11, 30, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-s18-ok",
            "sp-s18-ok",
            app_id="app-a",
            status_code="OK",
            rule0_pass=True,
            base_time=base,
        ),
        make_span(
            "tr-s18-err",
            "sp-s18-err",
            app_id="app-a",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=5,
            base_time=base,
        ),
    ]
    payloads = [
        TracePayloadRecord(
            trace_id="tr-s18-ok",
            apphub_application_id="app-a",
            ingested_at=base,
            user_prompt="Verify healthy prompt",
            retrieved_context="ctx",
            final_response="ok response",
        ),
        TracePayloadRecord(
            trace_id="tr-s18-err",
            apphub_application_id="app-a",
            ingested_at=base + timedelta(seconds=5),
            user_prompt="Verify failing prompt",
            retrieved_context="ctx",
            final_response="err response",
        ),
    ]
    with open_runner_for_spans(
        spans,
        payloads=payloads,
        current_date_utc="2026-11-21",
        current_timestamp_utc="2026-11-21T12:00:00+00:00",
    ) as runner:
        all_prompts = {
            str(r["trace_id"]): bool(r["step1_pass"])
            for r in runner.query(
                "SELECT trace_id, step1_pass FROM `agent_eval.v_step2_all_trace_rubric_prompts` "
                "WHERE rubric_id = 'groundedness_4pt_v1'"
            ).rows
        }
        routine_prompts = {
            str(r["trace_id"])
            for r in runner.query(
                "SELECT trace_id FROM `agent_eval.v_step2_trace_rubric_prompts` "
                "WHERE rubric_id = 'groundedness_4pt_v1'"
            ).rows
        }
        assert all_prompts == {"tr-s18-ok": True, "tr-s18-err": False}
        assert routine_prompts == {"tr-s18-ok"}

        runner.load_rows(
            "agent_eval.eval_daily_quota_config",
            [
                {
                    "quota_name": "default_step2_daily_cap",
                    "apphub_application_id": "*",
                    "daily_judge_token_cap": 2_000_000,
                    "per_app_default_token_cap": 500_000,
                    "max_output_tokens": 2048,
                    "thinking_budget_tokens": 1024,
                    "updated_at": "2026-11-21T00:00:00+00:00",
                }
            ],
            append=False,
        )
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                {
                    "eval_id": "ev-s18-1",
                    "eval_run_id": "run-s18",
                    "trace_id": "tr-prev",
                    "apphub_application_id": "app-a",
                    "rubric_id": "groundedness_4pt_v1",
                    "judge_model": "gemini-3.8-flash",
                    "sampling_stratum": "CANARY_5PCT",
                    "rule0_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 400_000,
                    "judge_output_tokens": 0,
                    "judge_thinking_tokens": 0,
                    "evaluated_at": "2026-11-21T09:00:00+00:00",
                }
            ],
            append=False,
        )
        under_q = _extract_quota_exceeded_query(
            quota_sql,
            quota_date_utc="2026-11-21",
            app_batches=[("app-a", 100_000)],
            batch_tokens=100_000,
        )
        over_app_q = _extract_quota_exceeded_query(
            quota_sql,
            quota_date_utc="2026-11-21",
            app_batches=[("app-a", 100_001)],
            batch_tokens=100_001,
        )
        assert bool(next(iter(runner.query(under_q).rows[0].values()))) is False
        assert bool(next(iter(runner.query(over_app_q).rows[0].values()))) is True

        runner.load_rows(
            "agent_eval.eval_daily_quota_reservations",
            [
                {
                    "reservation_id": "res-s18-global",
                    "quota_date_utc": "2026-11-21",
                    "apphub_application_id": "app-other",
                    "rubric_id": "groundedness_4pt_v1",
                    "reserved_tokens": 1_550_000,
                    "status": "RESERVED",
                    "created_at": "2026-11-21T09:10:00+00:00",
                    "updated_at": "2026-11-21T09:10:00+00:00",
                }
            ],
            append=False,
        )
        over_global_q = _extract_quota_exceeded_query(
            quota_sql,
            quota_date_utc="2026-11-21",
            app_batches=[("app-a", 60_000)],
            batch_tokens=60_000,
        )
        assert bool(next(iter(runner.query(over_global_q).rows[0].values()))) is True


def test_rejected_judge_rows_stay_in_burn_and_dedup() -> None:
    """`judge_status = 'REJECTED'` rows burn quota, block re-selection, and stay out of pass rates."""
    quota_sql = (SQL_DIR / "gold" / "regional" / "quota_guard.sql").read_text(encoding="utf-8")
    base = datetime(2026, 11, 21, 11, 0, 0, tzinfo=UTC)
    spans = [
        make_span("tr-s19-scored", "sp-s19-1", app_id="app-s19", base_time=base),
        make_span("tr-s19-rejected", "sp-s19-2", app_id="app-s19", offset_s=5, base_time=base),
        make_span("tr-s19-fresh", "sp-s19-3", app_id="app-s19", offset_s=10, base_time=base),
    ]
    payloads = [
        TracePayloadRecord(
            trace_id=sp.trace_id,
            apphub_application_id="app-s19",
            ingested_at=sp.start_time,
            user_prompt=f"prompt for {sp.trace_id}",
            retrieved_context="ctx",
            final_response="resp",
        )
        for sp in spans
    ]
    with open_runner_for_spans(
        spans,
        payloads=payloads,
        current_date_utc="2026-11-21",
        current_timestamp_utc="2026-11-21T12:00:00+00:00",
    ) as runner:
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                {
                    "eval_id": "ev-s19-ok",
                    "eval_run_id": "run-s19",
                    "trace_id": "tr-s19-scored",
                    "apphub_application_id": "app-s19",
                    "rubric_id": "groundedness_4pt_v1",
                    "judge_model": "gemini-3.8-flash",
                    "sampling_stratum": "CANARY_100PCT",
                    "rule0_pass": True,
                    "reasoning_trace": "valid verdict",
                    "ordinal_score": 4,
                    "binary_pass": True,
                    "judge_status": "SCORED",
                    "judge_input_tokens": 1_000,
                    "judge_output_tokens": 100,
                    "judge_thinking_tokens": 50,
                    "evaluated_at": "2026-11-21T11:20:00+00:00",
                },
                {
                    "eval_id": "ev-s19-rej",
                    "eval_run_id": "run-s19",
                    "trace_id": "tr-s19-rejected",
                    "apphub_application_id": "app-s19",
                    "rubric_id": "groundedness_4pt_v1",
                    "judge_model": "gemini-3.8-flash",
                    "sampling_stratum": "CANARY_100PCT",
                    "rule0_pass": True,
                    "reasoning_trace": "REJECTED: RESOURCE_EXHAUSTED",
                    "ordinal_score": None,
                    "binary_pass": None,
                    "judge_status": "REJECTED",
                    "judge_input_tokens": 2_000,
                    "judge_output_tokens": 0,
                    "judge_thinking_tokens": 1_024,
                    "evaluated_at": "2026-11-21T11:21:00+00:00",
                },
            ],
            append=False,
        )
        quota_row = runner.query("SELECT * FROM `agent_eval.v_step2_daily_quota_status`").rows[0]
        assert int(str(quota_row["tokens_used_today"])) == 1_150 + 3_024

        run_row = runner.query("SELECT * FROM `agent_eval.v_step3_eval_runs`").rows[0]
        assert int(str(run_row["evaluated_traces"])) == 1
        assert int(str(run_row["rejected_traces"])) == 1
        assert float(str(run_row["rubric_pass_rate"])) == pytest.approx(1.0)

        sum_row = runner.query(
            "SELECT judged_samples, raw_judge_pass_rate "
            "FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'app-s19'"
        ).rows[0]
        assert int(str(sum_row["judged_samples"])) == 1
        assert float(str(sum_row["raw_judge_pass_rate"])) == pytest.approx(1.0)

        cand_q = extract_selected_candidates_query(quota_sql)
        selected_ids = [str(r["trace_id"]) for r in runner.query(cand_q).rows]
        assert selected_ids == ["tr-s19-fresh"]


def test_quota_procedure_exit_reasons_and_date_pin() -> None:
    """Procedure raises on unknown rubric, logs 5 exit reasons, pins one UTC date, and drops `reserved_tokens`."""
    quota_sql = (SQL_DIR / "gold" / "regional" / "quota_guard.sql").read_text(encoding="utf-8")
    proc_body = quota_sql.split("CREATE OR REPLACE PROCEDURE", maxsplit=1)[1]

    assert "RAISE USING MESSAGE = CONCAT('Unknown p_rubric_id in agent_eval.rubrics: '" in proc_body
    for reason in (
        "'NO_CANDIDATES'",
        "'QUOTA_EXCEEDED'",
        "'RESERVATION_CONFLICT'",
        "'COMMITTED'",
        "'FAILED_BILLED'",
    ):
        assert reason in proc_body
    assert "DECLARE v_now_utc TIMESTAMP DEFAULT CURRENT_TIMESTAMP();" in proc_body
    assert "DECLARE v_quota_date_utc DATE DEFAULT DATE(v_now_utc);" in proc_body
    assert "CURRENT_DATE" not in proc_body
    assert "LEAST(168, GREATEST(1, COALESCE(p_lookback_hours, 24)))" in proc_body

    with open_runner_for_spans() as runner:
        state_cols = runner.query("SELECT * FROM `agent_eval.eval_daily_quota_state`").columns
        assert state_cols == ("quota_date_utc", "updated_at")
        assert "reserved_tokens" not in state_cols
        log_cols = runner.query("SELECT * FROM `agent_eval.eval_quota_run_log`").columns
        assert "exit_reason" in log_cols and "quota_date_utc" in log_cols

        clamp_rows = runner.query(
            "SELECT "
            "LEAST(168, GREATEST(1, COALESCE(-5, 24))) AS neg_val, "
            "LEAST(168, GREATEST(1, COALESCE(0, 24))) AS zero_val, "
            "LEAST(168, GREATEST(1, COALESCE(CAST(NULL AS INT64), 24))) AS null_val, "
            "LEAST(168, GREATEST(1, COALESCE(999, 24))) AS huge_val"
        ).rows[0]
        assert int(str(clamp_rows["neg_val"])) == 1
        assert int(str(clamp_rows["zero_val"])) == 1
        assert int(str(clamp_rows["null_val"])) == 24
        assert int(str(clamp_rows["huge_val"])) == 168


def test_quota_stratum_tail_and_example_view() -> None:
    """Per-row `sampling_stratum` labels, 100% tail capture at 0% canary, safe fingerprint modulo, no Rule-0 failures in example view."""
    quota_sql = (SQL_DIR / "gold" / "regional" / "quota_guard.sql").read_text(encoding="utf-8")
    assert "@sample_stratum" not in quota_sql
    assert "MOD(ABS(FARM_FINGERPRINT" not in quota_sql
    step2_sql = (SQL_DIR / "gold" / "regional" / "local_judges.sql").read_text(encoding="utf-8")
    assert "MOD(ABS(FARM_FINGERPRINT" not in step2_sql

    base = datetime(2026, 11, 21, 11, 30, 0, tzinfo=UTC)
    spans = [
        make_span("tr-s36-healthy", "sp-h1", app_id="app-s36", latency_ms=200.0, base_time=base),
        make_span(
            "tr-s36-slow",
            "sp-s1",
            app_id="app-s36",
            latency_ms=10_000.0,
            offset_s=5,
            base_time=base,
        ),
        make_span(
            "tr-s36-r0fail",
            "sp-e1",
            app_id="app-s36",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=10,
            base_time=base,
        ),
    ]
    payloads = [
        TracePayloadRecord(
            trace_id=sp.trace_id,
            apphub_application_id="app-s36",
            ingested_at=sp.start_time,
            user_prompt=f"prompt for {sp.trace_id}",
            retrieved_context="ctx",
            final_response=f"response for {sp.trace_id}",
        )
        for sp in spans
    ]
    with open_runner_for_spans(
        spans,
        payloads=payloads,
        current_date_utc="2026-11-21",
        current_timestamp_utc="2026-11-21T12:00:00+00:00",
    ) as runner:
        prompt_tids = {
            str(r["trace_id"])
            for r in runner.query(
                "SELECT DISTINCT trace_id FROM `agent_eval.v_step2_trace_rubric_prompts`"
            ).rows
        }
        assert "tr-s36-r0fail" not in prompt_tids
        assert "tr-s36-slow" in prompt_tids

        cand0 = {
            str(r["trace_id"]): str(r["sampling_stratum"])
            for r in runner.query(
                extract_selected_candidates_query(
                    quota_sql,
                    canary_pct=0,
                    select_cols="trace_id, tail_class, sampling_stratum, est_call_tokens",
                )
            ).rows
        }
        assert cand0 == {"tr-s36-slow": "ERROR_OR_SLA_TAIL"}

        cand100 = {
            str(r["trace_id"]): str(r["sampling_stratum"])
            for r in runner.query(
                extract_selected_candidates_query(
                    quota_sql,
                    canary_pct=100,
                    select_cols="trace_id, tail_class, sampling_stratum, est_call_tokens",
                )
            ).rows
        }
        assert cand100 == {
            "tr-s36-healthy": "CANARY_100PCT",
            "tr-s36-slow": "ERROR_OR_SLA_TAIL",
        }

        min_mod = runner.query("SELECT ABS(MOD(-9223372036854775808, 100)) AS mod_min").rows[0]
        assert int(str(min_mod["mod_min"])) == 8
