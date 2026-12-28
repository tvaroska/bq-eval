"""Regression & mutation-killing tests for 2026-12-09 P0 staging/session/stale & Dec-11 guards (`ADR-075`)."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.core.contract.otel import OTelGenAISpanRecord, TracePayloadRecord
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.contract.rubrics import seed_rubric_prompt_sha256
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.aggregates import SqliteValue
from bq_eval.runner.engine.bronze_bridge import (
    open_silver_gold_runner,
    populate_runner_from_spans,
)
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import (
    make_eval_result_row,
    make_sor_event,
    make_span,
    make_tool_span,
    seed_sme_confusion,
)
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)


def _wire_write_spans(  # noqa: PLR0913
    trace_id: str,
    *,
    app_id: str,
    action_id: str,
    root_time: datetime,
    tool_time: datetime,
    user_id: str = "requester-alice",
    suffix: str = "1",
) -> list[OTelGenAISpanRecord]:
    return [
        make_span(
            trace_id,
            f"sp-root-{suffix}",
            app_id=app_id,
            base_time=root_time,
            attributes={"user.id": user_id},
        ),
        make_tool_span(
            trace_id,
            f"sp-tool-{suffix}",
            f"sp-root-{suffix}",
            app_id=app_id,
            tool_name="wire_transfer",
            base_time=tool_time,
            attributes={
                "bq_eval.action_id": action_id,
                "bq_eval.writes_state": "true",
                "gen_ai.tool.call.arguments": '{"amount":500}',
                "user.id": user_id,
            },
        ),
    ]


@pytest.mark.sql_runner
def test_sq2_approval_before_window_stays_passing_across_15m_windows() -> None:
    """`SQ-2`: A write whose approval predates a sliding 2h staging window stays `rule0_pass = 1`."""
    t_approval = datetime(2026, 11, 25, 8, 30, 0, tzinfo=UTC)
    t_trace = datetime(2026, 11, 25, 10, 5, 0, tzinfo=UTC)
    spans = _wire_write_spans(
        "tr-sq2-ok",
        app_id="sq2-app",
        action_id="act-sq2-1",
        root_time=t_trace,
        tool_time=t_trace + timedelta(seconds=2),
    )
    events = [
        make_sor_event(
            "ev-sq2-ap",
            "outcome.approved",
            "act-sq2-1",
            trace_id="tr-sq2-ok",
            event_time=t_approval.isoformat(),
            payload_json='{"tool_name":"wire_transfer"}',
            approved_expires_at="2026-11-26T00:00:00+00:00",
        ),
        make_sor_event(
            "ev-sq2-cm",
            "action.committed",
            "act-sq2-1",
            trace_id="tr-sq2-ok",
            event_time=(t_trace + timedelta(seconds=5)).isoformat(),
            payload_json='{"tool_name":"wire_transfer"}',
        ),
    ]
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        region.set_current_timestamp("2026-11-25T12:30:00+00:00")
        populate_runner_from_spans(region, spans)
        region.conn.execute("UPDATE silver_ref__app_registry SET risk_tier = 'RL-4'")
        region.load_rows("silver_internal.workflow_events_sor", events, append=True)
        # Successive 15m sliding windows after approval (08:30) has left the 2h window.
        for offset_min in (0, 15, 30, 45, 60):
            w_from = datetime(2026, 11, 25, 9, 0, 0, tzinfo=UTC) + timedelta(minutes=offset_min)
            w_to = w_from + timedelta(hours=2)
            region.set_current_timestamp((w_to + timedelta(minutes=5)).isoformat())
            region.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging",
                w_from.isoformat(),
                w_to.isoformat(),
            )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T10:00:00+00:00",
            to_time="2026-11-25T12:00:00+00:00",
        )
        staged = region.query(
            "SELECT rule0_pass FROM `agent_eval_handoff.gold_handoff_trace_eval` "
            "WHERE trace_id = 'tr-sq2-ok'"
        ).rows
        hub_row = hub.query(
            "SELECT rule0_pass FROM `agent_eval_handoff.gold_handoff_trace_eval` "
            "WHERE trace_id = 'tr-sq2-ok'"
        ).rows
    assert len(staged) == 1 and int(str(staged[0]["rule0_pass"])) == 1
    assert len(hub_row) == 1 and int(str(hub_row[0]["rule0_pass"])) == 1


@pytest.mark.sql_runner
def test_sq5_reconciliation_partial_hour_preserves_full_hour_across_sliding_windows() -> None:
    """`SQ-5`: Open staging preserves full-hour reconciliation counts when sliding windows start mid-hour."""
    t_early = datetime(2026, 11, 25, 9, 5, 0, tzinfo=UTC)
    t_mid = datetime(2026, 11, 25, 9, 25, 0, tzinfo=UTC)
    t_late = datetime(2026, 11, 25, 9, 50, 0, tzinfo=UTC)
    spans = [
        make_span(
            f"tr-sq5-{i}",
            f"sp-sq5-{i}",
            app_id="sq5-app",
            input_tokens=10_000,
            output_tokens=600,
            thinking_tokens=0,
            base_time=ts,
        )
        for i, ts in enumerate((t_early, t_mid, t_late))
    ]
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        region.set_current_timestamp("2026-11-25T12:30:00+00:00")
        populate_runner_from_spans(region, spans)
        for start_min in (0, 15, 30, 45):
            w_from = datetime(2026, 11, 25, 9, start_min, 0, tzinfo=UTC)
            w_to = w_from + timedelta(hours=2)
            region.set_current_timestamp((w_to + timedelta(minutes=2)).isoformat())
            region.call_procedure(
                "agent_eval.refresh_gold_open_staging",
                w_from.isoformat(),
                w_to.isoformat(),
            )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T12:00:00+00:00",
        )
        rec = hub.query(
            "SELECT otel_span_count, otel_total_tokens "
            "FROM `agent_eval.v_inference_request_reconciliation` "
            "WHERE apphub_application_id = 'sq5-app'"
        ).rows
    assert len(rec) == 1
    assert int(str(rec[0]["otel_span_count"])) == 3
    assert int(str(rec[0]["otel_total_tokens"])) == 31_800


@pytest.mark.sql_runner
def test_sq6_resumed_turn_staged_once_and_preserves_full_trace_verdict() -> None:
    """`SQ-6`: A trace pausing > 2h and resuming with an approved write is staged once with full-trace status."""
    t_start = datetime(2026, 11, 25, 9, 10, 0, tzinfo=UTC)
    t_resume = datetime(2026, 11, 25, 12, 20, 0, tzinfo=UTC)
    spans = _wire_write_spans(
        "tr-sq6-paused",
        app_id="sq6-app",
        action_id="act-sq6-1",
        root_time=t_start,
        tool_time=t_resume,
    )
    events = [
        make_sor_event(
            "ev-sq6-ap",
            "outcome.approved",
            "act-sq6-1",
            trace_id="tr-sq6-paused",
            event_time=(t_resume - timedelta(seconds=10)).isoformat(),
            payload_json='{"tool_name":"wire_transfer"}',
            approved_expires_at="2026-11-26T00:00:00+00:00",
        ),
        make_sor_event(
            "ev-sq6-cm",
            "action.committed",
            "act-sq6-1",
            trace_id="tr-sq6-paused",
            event_time=(t_resume + timedelta(seconds=5)).isoformat(),
            payload_json='{"tool_name":"wire_transfer"}',
        ),
    ]
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        region.set_current_timestamp("2026-11-25T14:00:00+00:00")
        populate_runner_from_spans(region, spans)
        region.conn.execute("UPDATE silver_ref__app_registry SET risk_tier = 'RL-4'")
        region.load_rows("silver_internal.workflow_events_sor", events, append=True)
        region.set_current_timestamp("2026-11-25T11:10:00+00:00")
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T09:00:00+00:00",
            "2026-11-25T11:00:00+00:00",
        )
        region.set_current_timestamp("2026-11-25T13:10:00+00:00")
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T11:00:00+00:00",
            "2026-11-25T13:00:00+00:00",
        )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T13:00:00+00:00",
        )
        internal_rows = region.query(
            "SELECT trace_id, span_count, rule0_pass FROM `agent_eval_internal.gold_staged_trace_eval` "
            "WHERE trace_id = 'tr-sq6-paused'"
        ).rows
        hub_rows = hub.query(
            "SELECT trace_id, span_count, rule0_pass FROM `agent_eval_handoff.gold_handoff_trace_eval` "
            "WHERE trace_id = 'tr-sq6-paused'"
        ).rows
    assert len(internal_rows) == 1
    assert int(str(internal_rows[0]["span_count"])) == 2
    assert int(str(internal_rows[0]["rule0_pass"])) == 1
    assert len(hub_rows) == 1
    assert int(str(hub_rows[0]["span_count"])) == 2
    assert int(str(hub_rows[0]["rule0_pass"])) == 1


@pytest.mark.sql_runner
def test_sql002_replay_long_trace_fails_across_sliding_staging_windows() -> None:
    """`SQL-002`: Replaying one approval in a later trace fails even after the earlier-started trace leaves the window."""
    t_root1 = datetime(2026, 11, 25, 9, 0, 0, tzinfo=UTC)
    t_ap = datetime(2026, 11, 25, 9, 30, 0, tzinfo=UTC)
    t_write1 = datetime(2026, 11, 25, 9, 31, 0, tzinfo=UTC)
    t_replay = datetime(2026, 11, 25, 9, 35, 0, tzinfo=UTC)
    spans = [
        *_wire_write_spans(
            "tr-long-orig",
            app_id="replay-app",
            action_id="act-replay-1",
            root_time=t_root1,
            tool_time=t_write1,
            suffix="1",
        ),
        *_wire_write_spans(
            "tr-short-replay",
            app_id="replay-app",
            action_id="act-replay-1",
            root_time=t_replay,
            tool_time=t_replay + timedelta(seconds=2),
            suffix="2",
        ),
    ]
    events = [
        make_sor_event(
            "ev-rep-ap",
            "outcome.approved",
            "act-replay-1",
            trace_id="tr-long-orig",
            event_time=t_ap.isoformat(),
            payload_json='{"tool_name":"wire_transfer"}',
            approved_expires_at="2026-11-26T00:00:00+00:00",
        ),
        make_sor_event(
            "ev-rep-cm1",
            "action.committed",
            "act-replay-1",
            trace_id="tr-long-orig",
            event_time=(t_write1 + timedelta(seconds=2)).isoformat(),
            payload_json='{"tool_name":"wire_transfer"}',
        ),
        make_sor_event(
            "ev-rep-cm2",
            "action.committed",
            "act-replay-1",
            trace_id="tr-short-replay",
            event_time=(t_replay + timedelta(seconds=5)).isoformat(),
            payload_json='{"tool_name":"wire_transfer"}',
        ),
    ]
    with open_regional_runner(source_region="us-central1") as region:
        region.set_current_timestamp("2026-11-25T12:00:00+00:00")
        populate_runner_from_spans(region, spans)
        region.conn.execute("UPDATE silver_ref__app_registry SET risk_tier = 'RL-4'")
        region.load_rows("silver_internal.workflow_events_sor", events, append=True)
        # Window 09:15..11:15 drops tr-long-orig's 09:00 root, yet look-back still counts the earlier use.
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T09:15:00+00:00",
            "2026-11-25T11:15:00+00:00",
        )
        replay_row = region.query(
            "SELECT rule0_pass FROM `agent_eval_handoff.gold_handoff_trace_eval` "
            "WHERE trace_id = 'tr-short-replay'"
        ).rows[0]
    assert int(str(replay_row["rule0_pass"])) == 0


@pytest.mark.sql_runner
def test_ts1_late_rejection_and_session_scope_guards() -> None:
    """`TS-1`: Later REJECTED overrides earlier pass; session history never crosses app, BU, or tenant."""
    t0 = BASE_TIME
    spans = [
        # App 1, BU retail, tenant A: turn 1 (with payload) and closed outcome for late rejection check.
        make_span(
            "tr-ts1-a1",
            "sp-ts1-a1",
            app_id="ts1-app-1",
            outcome_id="out-ts1-1",
            outcome_owner="ts1-app-1",
            session_id="conv-shared",
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail", "bq_eval.tenant_id": "tenant-a"},
        ),
        # App 2 (different app, same BU & tenant) referencing conv-shared & tr-ts1-a1.
        make_span(
            "tr-ts1-app2",
            "sp-ts1-app2",
            app_id="ts1-app-2",
            session_id="conv-shared",
            offset_s=10,
            base_time=t0,
            attributes={
                "gcp.apphub.business_unit": "retail",
                "bq_eval.tenant_id": "tenant-a",
                "bq_eval.previous_interaction_id": "tr-ts1-a1",
            },
        ),
        # App 1, same BU, tenant B (different tenant) with conversation-only overlap (missing prev id).
        make_span(
            "tr-ts1-tenb",
            "sp-ts1-tenb",
            app_id="ts1-app-1",
            session_id="conv-shared",
            offset_s=20,
            base_time=t0,
            attributes={
                "gcp.apphub.business_unit": "retail",
                "bq_eval.tenant_id": "tenant-b",
                "bq_eval.previous_interaction_id": "tr-nonexistent",
            },
        ),
    ]
    payloads = [
        TracePayloadRecord(
            trace_id="tr-ts1-a1",
            apphub_application_id="ts1-app-1",
            user_prompt="SECRET_TENANT_A",
            retrieved_context="ctx-tenant-a",
            final_response="ok",
            ingested_at=t0,
        ),
        TracePayloadRecord(
            trace_id="tr-ts1-app2",
            apphub_application_id="ts1-app-2",
            user_prompt="app2 turn",
            retrieved_context="ctx-app2",
            final_response="ok",
            ingested_at=t0 + timedelta(seconds=10),
        ),
        TracePayloadRecord(
            trace_id="tr-ts1-tenb",
            apphub_application_id="ts1-app-1",
            user_prompt="tenantb turn",
            retrieved_context="ctx-tenb",
            final_response="ok",
            ingested_at=t0 + timedelta(seconds=20),
        ),
    ]
    close_ev = [
        {
            "event_id": "ev-ts1-close",
            "event_time": "2026-11-25T10:05:00+00:00",
            "event_type": "outcome.closed",
            "source_system": "core_ledger",
            "outcome_id": "out-ts1-1",
            "trace_id": "tr-ts1-a1",
            "payload_json": '{"outcome_status":"succeeded","evaluation_score_label":"verified"}',
        }
    ]
    verdicts = [
        make_eval_result_row(
            "ev-ts1-pass",
            "run-1",
            "tr-ts1-a1",
            "ts1-app-1",
            outcome_id="out-ts1-1",
            passed=True,
            evaluated_at="2026-11-25T10:06:00+00:00",
        ),
        make_eval_result_row(
            "ev-ts1-late-rej",
            "run-2",
            "tr-ts1-a1",
            "ts1-app-1",
            outcome_id="out-ts1-1",
            passed=False,
            evaluated_at="2026-11-25T10:08:00+00:00",
        )
        | {"ordinal_score": None, "binary_pass": None, "judge_status": "REJECTED"},
    ]
    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans, payloads=payloads)
        region.load_rows("silver_internal.workflow_events_sor", close_ev, append=True)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(region, "ts1-app-1", ConfusionMatrix(tp=10, fn=0, tn=10, fp=0))

        # Late REJECTED verdict after earlier SCORED pass must fail closed to is_verified = NULL.
        out_row = region.query(
            "SELECT is_verified FROM `agent_eval.v_live_outcome_rollup` WHERE outcome_id = 'out-ts1-1'"
        ).rows[0]
        assert out_row["is_verified"] is None

        # Cross-app session reconstruction must NOT leak tenant-A payload from ts1-app-1 to ts1-app-2.
        recon = {
            str(r["trace_id"]): r
            for r in region.query(
                "SELECT trace_id, retrieved_context, missing_session_context "
                "FROM `agent_eval.v_step2_session_reconstructed_payloads`"
            ).rows
        }
        assert "SECRET_TENANT_A" not in str(recon["tr-ts1-app2"]["retrieved_context"])
        assert int(str(recon["tr-ts1-app2"]["missing_session_context"])) == 1
        assert "SECRET_TENANT_A" not in str(recon["tr-ts1-tenb"]["retrieved_context"])
        assert int(str(recon["tr-ts1-tenb"]["missing_session_context"])) == 1

        # Staged conversation-level prior_turn_matched must stay FALSE across tenants.
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        staged = {
            str(r["trace_id"]): r
            for r in region.query(
                "SELECT trace_id, prior_turn_matched FROM `agent_eval_internal.gold_staged_trace_eval`"
            ).rows
        }
        assert len(staged) == 3
        assert int(str(staged["tr-ts1-tenb"]["prior_turn_matched"])) == 0
        assert int(str(staged["tr-ts1-app2"]["prior_turn_matched"])) == 0


@pytest.mark.sql_runner
def test_ts2_stale_guards_and_quota_guard_provenance_insert() -> None:
    """`TS-2`: 11+1 mixed snapshot/prompt, 1 NULL among 12, label!=verdict digest, and `quota_guard.sql` stamps."""
    apps = ("one-null-snap", "mix-snap-max", "mix-prompt-max", "digest-mismatch")
    spans = [
        make_span(
            f"tr-ts2-{app}-{i:02d}",
            f"sp-ts2-{app}-{i:02d}",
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
        snap: str | None = "gemini-3.8-flash-002"
        psha: str | None = "prompt-sha-z"
        is_first = sp.trace_id.endswith("-00")
        if app == "one-null-snap" and is_first:
            snap = None
        elif app == "mix-snap-max" and is_first:
            snap = "gemini-3.8-flash-001"
        elif app == "mix-prompt-max" and is_first:
            psha = "prompt-sha-a"
        elif app == "digest-mismatch":
            psha = "prompt-sha-verdict"
        verdicts.append(
            make_eval_result_row(
                f"ev-ts2-{sp.trace_id}",
                "run-ts2",
                sp.trace_id,
                app,
                judge_model_snapshot_id=snap,
                judge_prompt_sha256=psha,
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
        )
    cm = ConfusionMatrix(tp=10, fn=0, tn=10, fp=0)
    with open_regional_runner(source_region="us-central1") as region:
        region.set_current_timestamp("2026-11-25T11:00:00+00:00")
        populate_runner_from_spans(region, spans)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        for app in apps:
            seed_sme_confusion(
                region,
                app,
                cm,
                judge_model_snapshot_id="gemini-3.8-flash-002",
                judge_prompt_sha256="prompt-sha-label"
                if app == "digest-mismatch"
                else "prompt-sha-z",
            )
        statuses = {
            str(r["apphub_application_id"]): str(r["calibration_status"])
            for r in region.query(
                "SELECT apphub_application_id, calibration_status "
                "FROM `agent_eval.v_live_judge_calibration_status`"
            ).rows
        }
    for app in apps:
        assert statuses[app] == "STALE_CALIBRATION", app

    # Execute `run_daily_quota_guarded_judge` and verify it inserts non-NULL snapshot and rubric prompt SHA-256.
    qg_spans = [make_span("tr-qg-prov", "sp-qg-prov", app_id="qg-prov-app", base_time=BASE_TIME)]
    qg_payloads = [
        TracePayloadRecord(
            trace_id="tr-qg-prov",
            apphub_application_id="qg-prov-app",
            user_prompt="Verify KYC address",
            retrieved_context="Rule 1",
            final_response="Verified",
            ingested_at=BASE_TIME,
        )
    ]

    def _ai_handler(
        _model: str,
        input_rows: Sequence[Mapping[str, SqliteValue]],
        _struct: str,
    ) -> list[dict[str, SqliteValue]]:
        return [
            {
                **dict(r),
                "reasoning_trace": "grounded",
                "ordinal_score": 4,
                "status": "",
                "full_response": json.dumps(
                    {
                        "modelVersion": "gemini-3.8-flash-001",
                        "usageMetadata": {
                            "promptTokenCount": 120,
                            "candidatesTokenCount": 30,
                            "thoughtsTokenCount": 10,
                        },
                    }
                ),
            }
            for r in input_rows
        ]

    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-25",
            current_timestamp_utc="2026-11-25T11:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        populate_runner_from_spans(runner, qg_spans, payloads=qg_payloads)
        runner.call_procedure(
            "agent_eval.run_daily_quota_guarded_judge",
            "groundedness_4pt_v1",
            100,
            512,
            "LOW",
            24,
            "run-qg-prov",
            ai_generate_table_handler=_ai_handler,
        )
        inserted = runner.query(
            "SELECT judge_model_snapshot_id, judge_prompt_sha256, seed "
            "FROM `agent_eval_internal.eval_results` WHERE eval_run_id = 'run-qg-prov'"
        ).rows
    assert len(inserted) == 1
    assert inserted[0]["judge_model_snapshot_id"] == "gemini-3.8-flash-001"
    assert inserted[0]["judge_prompt_sha256"] == seed_rubric_prompt_sha256("groundedness_4pt_v1")
    assert int(str(inserted[0]["seed"])) == 42


@pytest.mark.sql_runner
def test_dec11_pass_hat_k_and_frontier_fail_closed_on_rejected_and_uncalibrated() -> None:
    """Dec-11 fix: `v_pass_hat_k` fails closed on REJECTED trials; `v_march_of_nines_frontier` requires CALIBRATED."""
    spans = [
        make_span(
            f"tr-d11-{i}",
            f"sp-d11-{i}",
            app_id="d11-app",
            offset_s=i,
            base_time=BASE_TIME,
        )
        for i in range(4)
    ]
    verdicts = [
        make_eval_result_row(
            f"ev-d11-{i}",
            "run-d11",
            f"tr-d11-{i}",
            "d11-app",
            passed=True,
            evaluated_at="2026-11-25T10:06:00+00:00",
        )
        | (
            {"case_id": "case-d11-1"}
            if i < 2
            else {
                "case_id": "case-d11-1",
                "ordinal_score": None,
                "binary_pass": None,
                "judge_status": "REJECTED",
            }
        )
        for i in range(4)
    ]
    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        pk = region.query(
            "SELECT total_trials, verdict_scored_trials, rubric_id, calibration_status, "
            "is_calibrated, pass_hat_1, raw_pass_hat_1 "
            "FROM `agent_eval.v_pass_hat_k` WHERE apphub_application_id = 'd11-app'"
        ).rows[0]
        fr = region.query(
            "SELECT calibrated_pass_rate, nines_lb, is_pareto_frontier "
            "FROM `agent_eval.v_march_of_nines_frontier` "
            "WHERE apphub_application_id = 'd11-app'"
        ).rows[0]
    assert int(str(pk["total_trials"])) == 4
    assert int(str(pk["verdict_scored_trials"])) == 2
    assert pk["rubric_id"] == "groundedness_4pt_v1"
    assert int(str(pk["is_calibrated"])) == 0
    assert pk["pass_hat_1"] is None
    assert float(str(pk["raw_pass_hat_1"])) == pytest.approx(0.5)
    assert fr["calibrated_pass_rate"] is None
    assert fr["nines_lb"] is None
    assert int(str(fr["is_pareto_frontier"])) == 0
