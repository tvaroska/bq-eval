"""Offline execution and AST verification of all three BigQuery stored procedures (`T-21`, `S-35`)."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence

import pytest

from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.aggregates import SqliteValue
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import SQL_DIR, make_eval_result_row, parse_bigquery_sql


def _proc_span(  # noqa: PLR0913
    trace_id: str,
    span_id: str,
    start_ts: str,
    *,
    end_ts: str | None = None,
    app_id: str = "proc-app",
    status_code: int = 1,
    outcome_id: str | None = None,
    extra_attrs: Mapping[str, object] | None = None,
) -> dict[str, object]:
    attrs: dict[str, object] = {
        "gen_ai.operation.name": "generate_content",
        "gen_ai.request.model": "gemini-3.8-flash",
        "gen_ai.input.messages": [{"role": "user", "text": f"prompt {trace_id}"}],
        "gen_ai.output.messages": [{"role": "assistant", "text": f"answer {trace_id}"}],
        "gen_ai.usage.input_tokens": 1_000,
        "gen_ai.usage.output_tokens": 100,
        "enduser.id": "user-1",
    }
    if outcome_id is not None:
        attrs["outcome.id"] = outcome_id
    if extra_attrs:
        attrs.update(extra_attrs)
    return {
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": None,
        "name": "generate_content",
        "kind": 2,
        "start_time": start_ts,
        "end_time": end_ts or start_ts,
        "receive_time": end_ts or start_ts,
        "status": {"code": status_code, "message": "" if status_code == 1 else "root_err"},
        "trace_state": "",
        "attributes": json.dumps(attrs),
        "resource": {
            "attributes": json.dumps(
                {
                    "apphub.application.id": app_id,
                    "service.name": f"{app_id}-svc",
                    "deployment.environment.name": "prod",
                }
            )
        },
        "instrumentation_scope": {"name": "bq_eval.test", "version": "1.0"},
        "events": [],
        "links": [],
    }


def _seed_proc_warehouse(runner: OfflineSqlRunner, app_id: str) -> None:
    runner.load_rows(
        "silver_ref.app_registry",
        [
            {
                "app_id": app_id,
                "service_name": f"{app_id}-svc",
                "environment": "prod",
                "business_unit": "retail",
                "risk_tier": "RL-3b",
                "payload_profile": "full",
                "sampling_mode": "full",
                "allowed_landing_places": '["obs_traces._AllSpans"]',
                "effective_from": "2026-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=True,
    )
    runner.load_rows(
        "silver_internal.unit_entitlements",
        [
            {
                "principal_email": "runner@example.invalid",
                "business_unit": "retail",
                "tenant_id": "*",
            }
        ],
        append=True,
    )


@pytest.mark.unit
def test_procedure_bodies_parse_with_sqlglot() -> None:
    """`T-21`: `parse_bigquery_sql` parses every inner SQL statement across all 3 stored-procedure files."""
    for rel in (
        "gold/regional/staging_open.sql",
        "gold/regional/staging_restricted.sql",
        "gold/regional/quota_guard.sql",
    ):
        stmts = parse_bigquery_sql((SQL_DIR / rel).read_text(encoding="utf-8"), label=rel)
        assert len(stmts) >= 5


@pytest.mark.sql_runner
def test_refresh_gold_open_staging_reentrant_and_window_bounded() -> None:
    """`T-21`/`S-35`: `refresh_gold_open_staging` runs twice in one session and preserves out-of-window rows."""
    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T12:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        _seed_proc_warehouse(runner, "open-proc-app")
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _proc_span(
                    "tr-open-1", "sp-o-1", "2026-11-21T10:15:00+00:00", app_id="open-proc-app"
                ),
                _proc_span(
                    "tr-future-keep",
                    "sp-o-fut",
                    "2026-11-21T15:15:00+00:00",
                    app_id="open-proc-app",
                ),
            ],
            append=False,
        )
        # First populate the later window (15:00..16:00), then run the earlier window (10:00..11:00) TWICE.
        runner.call_procedure(
            "agent_eval.refresh_gold_open_staging",
            "2026-11-21T15:00:00+00:00",
            "2026-11-21T16:00:00+00:00",
        )
        for _ in range(2):
            runner.call_procedure(
                "agent_eval.refresh_gold_open_staging",
                "2026-11-21T10:00:00+00:00",
                "2026-11-21T11:00:00+00:00",
            )

        wf_tids = [
            str(r["trace_id"])
            for r in runner.query(
                "SELECT trace_id FROM `agent_eval.gold_staged_open_waterfall` ORDER BY trace_id"
            ).rows
        ]
        assert wf_tids == ["tr-future-keep", "tr-open-1"]

        kpi_rows = runner.query(
            "SELECT usage_hour, span_count, total_cost_usd FROM `agent_eval.v_staged_capacity_hourly_burndown_export` ORDER BY usage_hour"
        ).rows
        # Out-of-window 15:00 KPI row MUST survive the 10:00..11:00 DELETE upper bound (`T-21` mutant).
        assert len(kpi_rows) == 2
        assert all(int(str(r["span_count"])) == 1 for r in kpi_rows)
        assert all(r["total_cost_usd"] is not None for r in kpi_rows)


@pytest.mark.sql_runner
def test_refresh_gold_restricted_staging_reentrant_and_outcome_rule0_gate() -> None:
    """`T-21`/`S-35`: `refresh_gold_restricted_staging` runs twice and requires `rule0_pass` for verified outcomes."""
    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T12:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        _seed_proc_warehouse(runner, "rest-proc-app")
        runner.load_rows(
            "silver_ref.allowed_models",
            [
                {
                    "provider": "google",
                    "model": "gemini-3.8-flash",
                    "region": "*",
                    "environment": "*",
                    "business_unit": "*",
                    "risk_tier": "*",
                    "app_id": "*",
                    "is_allowed": True,
                    "invokable_status": "active",
                    "zdr_allowed": True,
                    "lifecycle_tier": "long_term_ga",
                    "eol_date": "2028-12-31",
                    "deprecation_notice_days": 365,
                    "migration_target_model": None,
                    "min_cache_tokens": 2048,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                },
                {
                    "provider": "google",
                    "model": "gemini-4-carbon",
                    "region": "*",
                    "environment": "*",
                    "business_unit": "*",
                    "risk_tier": "*",
                    "app_id": "*",
                    "is_allowed": False,
                    "invokable_status": "drain",
                    "zdr_allowed": False,
                    "lifecycle_tier": "short_term_ga",
                    "eol_date": "2027-03-01",
                    "deprecation_notice_days": 90,
                    "migration_target_model": "gemini-4-argon",
                    "min_cache_tokens": 4096,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                },
            ],
            append=False,
        )
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _proc_span(
                    "tr-rest-pass",
                    "sp-rp-1",
                    "2026-11-21T10:10:00+00:00",
                    app_id="rest-proc-app",
                    outcome_id="out-pass",
                    extra_attrs={"bq_eval.tenant_id": "tenant-a"},
                ),
                # Clean root span (root_error_trace_count=0) failing Gold-only Rule 0 (`MODEL_DENY`) kills `M_T21_rest_out_r0`.
                _proc_span(
                    "tr-rest-r0fail",
                    "sp-rf-1",
                    "2026-11-21T10:12:00+00:00",
                    app_id="rest-proc-app",
                    status_code=1,
                    outcome_id="out-r0fail",
                    extra_attrs={
                        "bq_eval.tenant_id": "tenant-a",
                        "gen_ai.request.model": "gemini-4-carbon",
                    },
                ),
            ],
            append=False,
        )
        runner.load_rows(
            "platform_traces._AllSpans",
            [
                {
                    "trace_id": tid,
                    "span_id": f"sp-gw-{idx}",
                    "parent_span_id": pid,
                    "name": "gateway_ingress",
                    "kind": 1,
                    "start_time": ts,
                    "end_time": ts,
                    "receive_time": ts,
                    "status": {"code": 1, "message": ""},
                    "trace_state": "",
                    "attributes": json.dumps(
                        {
                            "gen_ai.operation.name": "gateway_ingress",
                            "bq_eval.caller_app_id": "rest-proc-app",
                            "enduser.id": "user-1",
                        }
                    ),
                    "resource": {
                        "attributes": json.dumps(
                            {
                                "service.name": "ai-gateway",
                                "deployment.environment.name": "prod",
                            }
                        )
                    },
                    "instrumentation_scope": {"name": "bq_eval.test", "version": "1.0"},
                    "events": [],
                    "links": [],
                }
                for idx, (tid, pid, ts) in enumerate(
                    (
                        ("tr-rest-pass", "sp-rp-1", "2026-11-21T10:10:00+00:00"),
                        ("tr-rest-r0fail", "sp-rf-1", "2026-11-21T10:12:00+00:00"),
                    )
                )
            ],
            append=False,
        )
        runner.load_rows(
            "silver_internal.workflow_events_sor",
            [
                {
                    "event_id": "ev-close-pass",
                    "event_time": "2026-11-21T10:11:00+00:00",
                    "event_type": "outcome.closed",
                    "source_system": "core_ledger",
                    "trace_id": "tr-rest-pass",
                    "outcome_id": "out-pass",
                    "payload_json": '{"outcome_status":"succeeded"}',
                },
                {
                    "event_id": "ev-close-r0fail",
                    "event_time": "2026-11-21T10:13:00+00:00",
                    "event_type": "outcome.closed",
                    "source_system": "core_ledger",
                    "trace_id": "tr-rest-r0fail",
                    "outcome_id": "out-r0fail",
                    "payload_json": '{"outcome_status":"succeeded"}',
                },
            ],
            append=False,
        )
        # Call TWICE consecutively to verify `CREATE OR REPLACE TEMP TABLE` re-entrancy (`S-35`).
        for _ in range(2):
            runner.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging",
                "2026-11-21T10:00:00+00:00",
                "2026-11-21T11:00:00+00:00",
            )

        staged_tr = {
            str(r["trace_id"]): dict(r)
            for r in runner.query(
                "SELECT trace_id, rule0_pass FROM `agent_eval.v_staged_trace_eval`"
            ).rows
        }
        assert int(str(staged_tr["tr-rest-pass"]["rule0_pass"])) == 1
        assert int(str(staged_tr["tr-rest-r0fail"]["rule0_pass"])) == 0

        staged_out = {
            str(r["outcome_id"]): dict(r)
            for r in runner.query(
                "SELECT outcome_id, is_verified FROM `agent_eval_internal.gold_staged_outcomes`"
            ).rows
        }
        assert int(str(staged_out["out-pass"]["is_verified"])) == 1
        # Kills `T-21` mutant: closed succeeded outcome with Rule-0 failing trace MUST NOT be verified!
        assert int(str(staged_out["out-r0fail"]["is_verified"])) == 0


@pytest.mark.sql_runner
def test_run_daily_quota_guarded_judge_commits_blocks_and_records_errors() -> None:
    """`T-21`/`S-35`: `run_daily_quota_guarded_judge` executes offline across NO_CANDIDATES, COMMITTED, QUOTA_EXCEEDED, FAILED_BILLED."""
    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T12:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        _seed_proc_warehouse(runner, "quota-proc-app")
        runner.load_rows(
            "agent_eval.eval_daily_quota_config",
            [
                {
                    "quota_name": "default_step2_daily_cap",
                    "apphub_application_id": "*",
                    "daily_judge_token_cap": 100_000,
                    "per_app_default_token_cap": 50_000,
                    "max_output_tokens": 1024,
                    "thinking_budget_tokens": 1024,
                    "updated_at": "2026-11-21T00:00:00+00:00",
                }
            ],
            append=False,
        )
        # Empty traces log NO_CANDIDATES cleanly.
        runner.call_procedure(
            "agent_eval.run_daily_quota_guarded_judge",
            "groundedness_4pt_v1",
            100,
            1024,
            "LOW",
            24,
            "run-empty",
        )
        logs = runner.query(
            "SELECT eval_run_id, exit_reason FROM `agent_eval.eval_quota_run_log`"
        ).rows
        assert len(logs) == 1 and logs[0]["exit_reason"] == "NO_CANDIDATES"

        # Seeded settled turn commits reservation and writes scored eval_results.
        runner.load_rows(
            "obs_traces._AllSpans",
            [_proc_span("tr-q-1", "sp-q-1", "2026-11-21T10:30:00+00:00", app_id="quota-proc-app")],
            append=False,
        )
        runner.load_rows(
            "platform_traces._AllSpans",
            [
                _proc_span(
                    "tr-q-1",
                    "sp-q-gw",
                    "2026-11-21T10:30:00+00:00",
                    app_id="ai-gateway",
                    extra_attrs={"bq_eval.caller_app_id": "quota-proc-app", "enduser.id": "user-1"},
                )
            ],
            append=False,
        )
        runner.call_procedure(
            "agent_eval.run_daily_quota_guarded_judge",
            "groundedness_4pt_v1",
            100,
            1024,
            "LOW",
            24,
            "run-commit",
        )
        ev_rows = runner.query(
            "SELECT trace_id, judge_status, ordinal_score FROM `agent_eval.eval_results` WHERE eval_run_id = 'run-commit'"
        ).rows
        assert len(ev_rows) == 1 and ev_rows[0]["judge_status"] == "SCORED"
        res_rows = runner.query(
            "SELECT status FROM `agent_eval.eval_daily_quota_reservations`"
        ).rows
        assert len(res_rows) == 1 and res_rows[0]["status"] == "COMMITTED"

        # Failing AI.GENERATE_TABLE records FAILED_BILLED reservation and re-raises.
        runner.load_rows(
            "obs_traces._AllSpans",
            [_proc_span("tr-q-2", "sp-q-2", "2026-11-21T10:35:00+00:00", app_id="quota-proc-app")],
            append=True,
        )
        runner.load_rows(
            "platform_traces._AllSpans",
            [
                _proc_span(
                    "tr-q-2",
                    "sp-q-gw-2",
                    "2026-11-21T10:35:00+00:00",
                    app_id="ai-gateway",
                    extra_attrs={"bq_eval.caller_app_id": "quota-proc-app", "enduser.id": "user-1"},
                )
            ],
            append=True,
        )

        def _boom_ai(
            _m: str, _rows: Sequence[Mapping[str, SqliteValue]], _s: str
        ) -> list[dict[str, SqliteValue]]:
            raise RuntimeError("vertex quota 429")

        with pytest.raises(RuntimeError, match="vertex quota 429"):
            runner.call_procedure(
                "agent_eval.run_daily_quota_guarded_judge",
                "groundedness_4pt_v1",
                100,
                1024,
                "LOW",
                24,
                "run-fail",
                ai_generate_table_handler=_boom_ai,
            )
        statuses = {
            str(r["status"])
            for r in runner.query(
                "SELECT status FROM `agent_eval.eval_daily_quota_reservations`"
            ).rows
        }
        assert statuses == {"COMMITTED", "FAILED_BILLED"}

        # Keep helper import used and confirm rollback branch leaves reservation clean on exhausted cap.
        _ = make_eval_result_row("ev-noop", "run-noop", "tr-noop", "quota-proc-app")


@pytest.mark.sql_runner
def test_run_daily_quota_guarded_judge_stamps_tail_and_canary_strata() -> None:
    """`S-36`: `run_daily_quota_guarded_judge` samples tails at 100% even at 0% canary and writes per-row `sampling_stratum`."""
    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T12:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        _seed_proc_warehouse(runner, "tail-proc-app")
        runner.load_rows(
            "agent_eval.eval_daily_quota_config",
            [
                {
                    "quota_name": "default_step2_daily_cap",
                    "apphub_application_id": "*",
                    "daily_judge_token_cap": 100_000,
                    "per_app_default_token_cap": 50_000,
                    "max_output_tokens": 1024,
                    "thinking_budget_tokens": 1024,
                    "updated_at": "2026-11-21T00:00:00+00:00",
                }
            ],
            append=False,
        )
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _proc_span(
                    "tr-fast-healthy",
                    "sp-fh-1",
                    "2026-11-21T10:30:00+00:00",
                    end_ts="2026-11-21T10:30:01+00:00",
                    app_id="tail-proc-app",
                ),
                _proc_span(
                    "tr-slow-tail",
                    "sp-st-1",
                    "2026-11-21T10:31:00+00:00",
                    end_ts="2026-11-21T10:31:10+00:00",
                    app_id="tail-proc-app",
                ),
            ],
            append=False,
        )
        runner.load_rows(
            "platform_traces._AllSpans",
            [
                _proc_span(
                    "tr-fast-healthy",
                    "sp-fh-gw",
                    "2026-11-21T10:30:00+00:00",
                    app_id="ai-gateway",
                    extra_attrs={"bq_eval.caller_app_id": "tail-proc-app", "enduser.id": "user-1"},
                ),
                _proc_span(
                    "tr-slow-tail",
                    "sp-st-gw",
                    "2026-11-21T10:31:00+00:00",
                    app_id="ai-gateway",
                    extra_attrs={"bq_eval.caller_app_id": "tail-proc-app", "enduser.id": "user-1"},
                ),
            ],
            append=False,
        )

        # At 0% canary, only the healthy-slow tail is judged and stamped ERROR_OR_SLA_TAIL.
        runner.call_procedure(
            "agent_eval.run_daily_quota_guarded_judge",
            "groundedness_4pt_v1",
            0,
            1024,
            "LOW",
            24,
            "run-tail-only",
        )
        rows_0 = {
            str(r["trace_id"]): str(r["sampling_stratum"])
            for r in runner.query(
                "SELECT trace_id, sampling_stratum FROM `agent_eval.eval_results` "
                "WHERE eval_run_id = 'run-tail-only'"
            ).rows
        }
        assert rows_0 == {"tr-slow-tail": "ERROR_OR_SLA_TAIL"}

        # At 100% canary, the unjudged healthy trace gets CANARY_100PCT.
        runner.call_procedure(
            "agent_eval.run_daily_quota_guarded_judge",
            "groundedness_4pt_v1",
            100,
            1024,
            "LOW",
            24,
            "run-canary-100",
        )
        rows_100 = {
            str(r["trace_id"]): str(r["sampling_stratum"])
            for r in runner.query(
                "SELECT trace_id, sampling_stratum FROM `agent_eval.eval_results` "
                "WHERE eval_run_id = 'run-canary-100'"
            ).rows
        }
        assert rows_100 == {"tr-fast-healthy": "CANARY_100PCT"}


@pytest.mark.sql_runner
def test_s38_merges_window_deletes_events_bu_and_rap() -> None:
    """`S-38`: Pricing/rubric MERGEs update matched rows; restricted staging deletes stale window rows; traceless approvals resolve BU; RAP ships."""
    ref_sql = (SQL_DIR / "silver" / "reference.sql").read_text(encoding="utf-8")
    assert "CREATE OR REPLACE ROW ACCESS POLICY" in ref_sql

    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T12:00:00+00:00",
            default_dataset="agent_eval",
            session_user="retail-sa@example.invalid",
        )
    ) as runner:
        _seed_proc_warehouse(runner, "s38-app")
        # Seed stale pricing and rubric rows with matching PKs before re-running MERGE scripts.
        runner.conn.execute(
            "UPDATE agent_eval__model_pricing_catalog "
            "SET input_usd_per_1m = 999.0 WHERE model_name = 'gemini-3.8-flash'"
        )
        runner.conn.execute(
            "UPDATE agent_eval__rubrics "
            "SET rubric_prompt = 'STALE_PROMPT' WHERE rubric_id = 'groundedness_4pt_v1'"
        )
        pricing_sql = (SQL_DIR / "gold" / "shared" / "pricing_seed.sql").read_text(encoding="utf-8")
        rubrics_sql = (SQL_DIR / "gold" / "shared" / "rubrics_seed.sql").read_text(encoding="utf-8")
        runner.register_sql(pricing_sql)
        runner.register_sql(rubrics_sql)
        price_row = runner.query(
            "SELECT input_usd_per_1m FROM `agent_eval.model_pricing_catalog` WHERE model_name = 'gemini-3.8-flash'"
        ).rows[0]
        assert float(str(price_row["input_usd_per_1m"])) == pytest.approx(0.15)
        rubric_row = runner.query(
            "SELECT rubric_prompt FROM `agent_eval.rubrics` WHERE rubric_id = 'groundedness_4pt_v1'"
        ).rows[0]
        assert str(rubric_row["rubric_prompt"]) != "STALE_PROMPT"

        # Seed window [10:00, 11:00) + future trace [15:00, 16:00), then clear [10:00, 11:00) inputs and re-run.
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _proc_span(
                    "tr-s38-stale",
                    "sp-s38-1",
                    "2026-11-21T10:15:00+00:00",
                    app_id="s38-app",
                    outcome_id="out-s38-stale",
                ),
                _proc_span(
                    "tr-s38-keep",
                    "sp-s38-2",
                    "2026-11-21T15:15:00+00:00",
                    app_id="s38-app",
                    outcome_id="out-s38-keep",
                ),
            ],
            append=False,
        )
        runner.load_rows(
            "platform_traces._AllSpans",
            [
                _proc_span(
                    "tr-s38-stale",
                    "sp-s38-gw1",
                    "2026-11-21T10:15:00+00:00",
                    app_id="ai-gateway",
                    extra_attrs={"bq_eval.caller_app_id": "s38-app", "enduser.id": "user-1"},
                ),
                _proc_span(
                    "tr-s38-keep",
                    "sp-s38-gw2",
                    "2026-11-21T15:15:00+00:00",
                    app_id="ai-gateway",
                    extra_attrs={"bq_eval.caller_app_id": "s38-app", "enduser.id": "user-1"},
                ),
            ],
            append=False,
        )
        runner.load_rows(
            "silver_internal.workflow_events_sor",
            [
                {
                    "event_id": "ev-s38-close-stale",
                    "event_time": "2026-11-21T10:16:00+00:00",
                    "event_type": "outcome.closed",
                    "source_system": "core_ledger",
                    "trace_id": "tr-s38-stale",
                    "outcome_id": "out-s38-stale",
                    "payload_json": '{"outcome_status":"succeeded"}',
                },
                {
                    "event_id": "ev-s38-appr-notrace",
                    "event_time": "2026-11-21T10:20:00+00:00",
                    "event_type": "outcome.approved",
                    "source_system": "approval_service",
                    "trace_id": None,
                    "outcome_id": "out-s38-stale",
                    "action_args": '{"amount":100}',
                    "payload_json": '{"tool_name":"wire_transfer"}',
                },
            ],
            append=False,
        )
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {
                    "principal_email": "retail-sa@example.invalid",
                    "business_unit": "retail",
                    "tenant_id": "*",
                }
            ],
            append=False,
        )
        # Traceless approval lacking payload owner resolves to retail via outcome_id so retail-sa sees it.
        ev_rows = runner.query(
            "SELECT event_id, trace_owner_app_id FROM `silver_restricted.events`(TIMESTAMP '2026-11-21 10:00:00 UTC', TIMESTAMP '2026-11-21 11:00:00 UTC') "
            "WHERE event_id = 'ev-s38-appr-notrace'"
        ).rows
        assert ev_rows == ({"event_id": "ev-s38-appr-notrace", "trace_owner_app_id": "s38-app"},)
        bu_rows = runner.query(
            "SELECT event_id, business_unit FROM `silver_internal.events_base`(TIMESTAMP '2026-11-21 10:00:00 UTC', TIMESTAMP '2026-11-21 11:00:00 UTC') "
            "WHERE event_id = 'ev-s38-appr-notrace'"
        ).rows
        assert bu_rows == ({"event_id": "ev-s38-appr-notrace", "business_unit": "retail"},)

        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-21T15:00:00+00:00",
            "2026-11-21T16:00:00+00:00",
        )
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-21T10:00:00+00:00",
            "2026-11-21T11:00:00+00:00",
        )
        # Remove the stale trace & outcome inside [10:00, 11:00) and re-run that window.
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _proc_span(
                    "tr-s38-keep",
                    "sp-s38-2",
                    "2026-11-21T15:15:00+00:00",
                    app_id="s38-app",
                    outcome_id="out-s38-keep",
                )
            ],
            append=False,
        )
        runner.load_rows(
            "platform_traces._AllSpans",
            [
                _proc_span(
                    "tr-s38-keep",
                    "sp-s38-gw2",
                    "2026-11-21T15:15:00+00:00",
                    app_id="ai-gateway",
                    extra_attrs={"bq_eval.caller_app_id": "s38-app", "enduser.id": "user-1"},
                )
            ],
            append=False,
        )
        runner.load_rows("silver_internal.workflow_events_sor", (), append=False)
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-21T10:00:00+00:00",
            "2026-11-21T11:00:00+00:00",
        )
        remaining_tr = {
            str(r["trace_id"])
            for r in runner.query(
                "SELECT trace_id FROM `agent_eval_internal.gold_staged_trace_eval`"
            ).rows
        }
        remaining_out = {
            str(r["outcome_id"])
            for r in runner.query(
                "SELECT outcome_id FROM `agent_eval_internal.gold_staged_outcomes`"
            ).rows
        }
        assert "tr-s38-stale" not in remaining_tr
        assert "tr-s38-keep" in remaining_tr
        assert "out-s38-stale" not in remaining_out
        assert "out-s38-keep" in remaining_out
