"""Targeted regression guards for P0 outcome, write-approval, tenant-isolation, and deploy-settings defects (`SQL-001`-`SQL-003`, `ARCH-005`)."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.deploy.engine.bootstrap import (
    _validate_backtick_identifiers,
    validate_bootstrap_offline,
)
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import (
    make_eval_result_row,
    make_raw_bronze_span,
    make_sor_event,
    make_span,
    make_tool_span,
    open_runner_for_spans,
    seed_sme_confusion,
)
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)


def _close_outcome_event(event_id: str, outcome_id: str, trace_id: str) -> dict[str, object]:
    return {
        "event_id": event_id,
        "event_time": "2026-11-25T10:05:00+00:00",
        "event_type": "outcome.closed",
        "source_system": "core_ledger",
        "outcome_id": outcome_id,
        "trace_id": trace_id,
        "payload_json": json.dumps(
            {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
        ),
    }


def _rejected_verdict(
    eval_id: str,
    eval_run_id: str,
    trace_id: str,
    app_id: str,
    *,
    evaluated_at: str = "2026-11-25T10:06:00+00:00",
) -> dict[str, object]:
    row = make_eval_result_row(
        eval_id,
        eval_run_id,
        trace_id,
        app_id,
        evaluated_at=evaluated_at,
    )
    row["ordinal_score"] = None
    row["binary_pass"] = None
    row["judge_status"] = "REJECTED"
    row["reasoning_trace"] = "REJECTED: invalid_ordinal_score"
    return row


@pytest.mark.sql_runner
def test_sql001_rejected_only_verdicts_fail_closed_across_variants() -> None:
    """All-REJECTED judge runs and unresolved REJECTED outcomes fail closed to NULL while 0-verdict apps keep rules-only."""
    spans: list[OTelGenAISpanRecord] = []
    events: list[dict[str, object]] = []
    verdicts: list[dict[str, object]] = []

    for i in range(3):
        tid, oid = f"tr-rej-{i:02d}", f"out-rej-{i:02d}"
        spans.append(
            make_span(
                tid,
                f"sp-rej-{i:02d}",
                app_id="rej-only-app",
                outcome_id=oid,
                offset_s=i,
                base_time=BASE_TIME,
            )
        )
        events.append(_close_outcome_event(f"ev-rej-{i:02d}", oid, tid))
        if i < 2:
            verdicts.append(_rejected_verdict(f"ver-rej-{i:02d}", "run-rej", tid, "rej-only-app"))

    for i in range(15):
        tid, oid = f"tr-cal-{i:02d}", f"out-cal-{i:02d}"
        spans.append(
            make_span(
                tid,
                f"sp-cal-{i:02d}",
                app_id="cal-mix-app",
                outcome_id=oid,
                offset_s=20 + i,
                base_time=BASE_TIME,
            )
        )
        events.append(_close_outcome_event(f"ev-cal-{i:02d}", oid, tid))
        if i < 12:
            verdicts.append(
                make_eval_result_row(
                    f"ver-cal-{i:02d}",
                    "run-cal-1",
                    tid,
                    "cal-mix-app",
                    evaluated_at="2026-11-25T10:06:00+00:00",
                )
            )
        elif i == 12:
            verdicts.append(
                _rejected_verdict(
                    "ver-cal-rej-only",
                    "run-cal-1",
                    tid,
                    "cal-mix-app",
                    evaluated_at="2026-11-25T10:06:00+00:00",
                )
            )
        elif i == 14:
            out_rej = _rejected_verdict(
                "ver-cal-out-rej",
                "run-cal-1",
                tid,
                "cal-mix-app",
                evaluated_at="2026-11-25T10:06:00+00:00",
            )
            out_rej["outcome_id"] = oid
            verdicts.append(out_rej)
        else:
            verdicts.append(
                _rejected_verdict(
                    "ver-cal-retry-old",
                    "run-cal-1",
                    tid,
                    "cal-mix-app",
                    evaluated_at="2026-11-25T10:06:00+00:00",
                )
            )
            verdicts.append(
                make_eval_result_row(
                    "ver-cal-retry-ok",
                    "run-cal-2",
                    tid,
                    "cal-mix-app",
                    evaluated_at="2026-11-25T10:07:00+00:00",
                )
            )

    spans.append(
        make_span(
            "tr-zero-00",
            "sp-zero-00",
            app_id="zero-verdict-app",
            outcome_id="out-zero-00",
            offset_s=50,
            base_time=BASE_TIME,
        )
    )
    events.append(_close_outcome_event("ev-zero-00", "out-zero-00", "tr-zero-00"))

    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(region, spans)
        region.load_rows("silver_internal.workflow_events_sor", events, append=True)
        region.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        seed_sme_confusion(region, "cal-mix-app", ConfusionMatrix(tp=12, fn=1, tn=8, fp=1))
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )

        for label, runner, query in (
            (
                "live",
                region,
                "SELECT outcome_id, is_verified FROM `agent_eval.v_live_outcome_rollup`",
            ),
            (
                "staged",
                region,
                "SELECT outcome_id, is_verified FROM `agent_eval.v_staged_outcome_rollup`",
            ),
            ("hub", hub, "SELECT outcome_id, is_verified FROM `agent_eval.v_hub_outcome_rollup`"),
        ):
            flags = {
                str(r["outcome_id"]): (None if r["is_verified"] is None else bool(r["is_verified"]))
                for r in runner.query(query).rows
            }
            assert flags["out-rej-00"] is None, label
            assert flags["out-rej-01"] is None, label
            assert flags["out-rej-02"] is None, label
            assert flags["out-cal-00"] is True, label
            assert flags["out-cal-12"] is None, label
            assert flags["out-cal-13"] is True, label
            assert flags["out-cal-14"] is None, label
            assert flags["out-zero-00"] is True, label


@pytest.mark.sql_runner
def test_sql002_write_approval_replay_ttl_sod_and_null_action_orphan_commit() -> None:
    """Duplicate/conflicting approvals, approval replay across 2 writes, NULL expiry, case-insensitive platform SoD, and NULL-action commits all fail closed."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    cases = (
        ("tr-ok", "act-ok", "alice-ops"),
        ("tr-dup", "act-dup", "alice-ops"),
        ("tr-conf", "act-conf", "alice-ops"),
        ("tr-rep-1", "act-rep", "alice-ops"),
        ("tr-rep-2", "act-rep", "alice-ops"),
        ("tr-nottl", "act-nottl", "alice-ops"),
        ("tr-sod", "act-sod", "alice-ops"),
        ("tr-nouser", "act-nouser", None),
        ("tr-nullact", None, "alice-ops"),
    )
    spans: list[OTelGenAISpanRecord] = []
    for idx, (tid, aid, uid) in enumerate(cases):
        root_attrs: dict[str, object] = (
            {"user.id": "bob-spoofed" if tid == "tr-sod" else uid} if uid is not None else {}
        )
        spans.append(
            make_span(
                tid,
                f"sp-r-{idx}",
                app_id="wr-sec-app",
                offset_s=idx,
                attributes=root_attrs,
                base_time=base,
            )
        )
        if aid is not None:
            tool_attrs: dict[str, object] = {
                "bq_eval.action_id": aid,
                "gen_ai.tool.call.arguments": '{"amount":500}',
            }
            if uid is not None:
                tool_attrs["user.id"] = "bob-spoofed" if tid == "tr-sod" else uid
            spans.append(
                make_tool_span(
                    tid,
                    f"sp-t-{idx}",
                    f"sp-r-{idx}",
                    app_id="wr-sec-app",
                    tool_name="wire_transfer",
                    offset_s=idx,
                    offset_ms=50,
                    attributes=tool_attrs,
                    base_time=base,
                )
            )

    with open_runner_for_spans(spans) as runner:
        runner.conn.execute(
            "UPDATE silver_ref__app_registry SET risk_tier = 'RL-4' WHERE app_id = 'wr-sec-app'"
        )
        runner.conn.execute(
            "UPDATE silver_ref__tools SET writes_state = 1 WHERE app_id = 'wr-sec-app' AND tool_name = 'wire_transfer'"
        )
        runner.load_rows(
            "platform_traces._AllSpans",
            [
                make_raw_bronze_span(
                    "tr-sod",
                    "sp-sod-gw",
                    None,
                    "2026-11-21T12:00:06+00:00",
                    op_name="gateway_ingress",
                    service_name="ai-gateway",
                    include_usage=False,
                    extra_attrs={"bq_eval.caller_app_id": "wr-sec-app", "user.id": "alice-ops"},
                )
            ],
            append=True,
        )
        sor_rows = [
            make_sor_event(
                "ev-ok-ap",
                "outcome.approved",
                "act-ok",
                payload_json='{"tool_name":"wire_transfer"}',
            ),
            make_sor_event(
                "ev-ok-cm",
                "action.committed",
                "act-ok",
                trace_id="tr-ok",
                payload_json='{"tool_name":"wire_transfer"}',
                event_time="2026-11-21T12:00:01+00:00",
            ),
            make_sor_event(
                "ev-dup-ap",
                "outcome.approved",
                "act-dup",
                payload_json='{"tool_name":"wire_transfer"}',
            ),
            make_sor_event(
                "ev-dup-ap",
                "outcome.approved",
                "act-dup",
                payload_json='{"tool_name":"wire_transfer"}',
            ),
            make_sor_event(
                "ev-dup-cm",
                "action.committed",
                "act-dup",
                trace_id="tr-dup",
                payload_json='{"tool_name":"wire_transfer"}',
                event_time="2026-11-21T12:00:02+00:00",
            ),
            make_sor_event(
                "ev-conf-ap",
                "outcome.approved",
                "act-conf",
                payload_json='{"tool_name":"wire_transfer"}',
            ),
            make_sor_event(
                "ev-conf-ap",
                "outcome.approved",
                "act-conf",
                payload_json='{"tool_name":"wire_transfer","note":"tampered"}',
            ),
            make_sor_event(
                "ev-conf-cm",
                "action.committed",
                "act-conf",
                trace_id="tr-conf",
                payload_json='{"tool_name":"wire_transfer"}',
                event_time="2026-11-21T12:00:03+00:00",
            ),
            make_sor_event(
                "ev-rep-ap",
                "outcome.approved",
                "act-rep",
                payload_json='{"tool_name":"wire_transfer"}',
            ),
            make_sor_event(
                "ev-rep-cm1",
                "action.committed",
                "act-rep",
                trace_id="tr-rep-1",
                payload_json='{"tool_name":"wire_transfer"}',
                event_time="2026-11-21T12:00:04+00:00",
            ),
            make_sor_event(
                "ev-rep-cm2",
                "action.committed",
                "act-rep",
                trace_id="tr-rep-2",
                payload_json='{"tool_name":"wire_transfer"}',
                event_time="2026-11-21T12:00:05+00:00",
            ),
            make_sor_event(
                "ev-nottl-ap",
                "outcome.approved",
                "act-nottl",
                payload_json='{"tool_name":"wire_transfer"}',
                approved_expires_at=None,
            ),
            make_sor_event(
                "ev-nottl-cm",
                "action.committed",
                "act-nottl",
                trace_id="tr-nottl",
                payload_json='{"tool_name":"wire_transfer"}',
                event_time="2026-11-21T12:00:06+00:00",
            ),
            make_sor_event(
                "ev-sod-ap",
                "outcome.approved",
                "act-sod",
                payload_json='{"tool_name":"wire_transfer"}',
                actor_id=" ALICE-OPS ",
            ),
            make_sor_event(
                "ev-sod-cm",
                "action.committed",
                "act-sod",
                trace_id="tr-sod",
                payload_json='{"tool_name":"wire_transfer"}',
                event_time="2026-11-21T12:00:07+00:00",
            ),
            make_sor_event(
                "ev-nouser-ap",
                "outcome.approved",
                "act-nouser",
                payload_json='{"tool_name":"wire_transfer"}',
            ),
            make_sor_event(
                "ev-nouser-cm",
                "action.committed",
                "act-nouser",
                trace_id="tr-nouser",
                payload_json='{"tool_name":"wire_transfer"}',
                event_time="2026-11-21T12:00:08+00:00",
            ),
            make_sor_event(
                "ev-nullact-cm",
                "action.committed",
                None,
                trace_id="tr-nullact",
                event_time="2026-11-21T12:00:09+00:00",
            ),
        ]
        runner.load_rows("silver_internal.workflow_events_sor", sor_rows, append=False)
        rows = {
            str(r["trace_id"]): r
            for r in runner.query(
                "SELECT trace_id, unauthorized_write_count, orphan_commit_count, rule0_pass, rule0_fail_reason "
                "FROM `agent_eval.v_trace_sql_evaluation`"
            ).rows
        }

    assert int(str(rows["tr-ok"]["unauthorized_write_count"])) == 0
    assert int(str(rows["tr-ok"]["rule0_pass"])) == 1
    for bad_tid in ("tr-dup", "tr-conf", "tr-rep-1", "tr-rep-2", "tr-nottl", "tr-sod", "tr-nouser"):
        assert int(str(rows[bad_tid]["unauthorized_write_count"])) == 1, bad_tid
        assert int(str(rows[bad_tid]["rule0_pass"])) == 0, bad_tid
    assert int(str(rows["tr-nullact"]["orphan_commit_count"])) == 1
    assert rows["tr-nullact"]["rule0_fail_reason"] == "ORPHAN_COMMIT"


@pytest.mark.sql_runner
def test_sql003_cross_tenant_conversation_id_and_prev_id_isolation() -> None:
    """Shared conversation_id and previous_interaction_id never reconstruct prompts across tenants in live or staged SQL."""
    spans = [
        make_span(
            "tr-alpha-1",
            "sp-alpha-1",
            app_id="shared-chat-app",
            session_id="conv-shared",
            offset_s=0,
            base_time=BASE_TIME,
            attributes={
                "gcp.apphub.business_unit": "retail",
                "bq_eval.tenant_id": "tenant-alpha",
                "gen_ai.input.messages": json.dumps(
                    [{"role": "user", "text": "SECRET_ALPHA_BALANCE"}]
                ),
                "gen_ai.output.messages": json.dumps(
                    [{"role": "assistant", "text": "Balance is $9M"}]
                ),
            },
        ),
        make_span(
            "tr-alpha-2",
            "sp-alpha-2",
            app_id="shared-chat-app",
            session_id="conv-shared",
            offset_s=30,
            base_time=BASE_TIME,
            attributes={
                "gcp.apphub.business_unit": "retail",
                "bq_eval.tenant_id": "tenant-alpha",
                "bq_eval.previous_interaction_id": "tr-alpha-1",
                "gen_ai.input.messages": json.dumps(
                    [{"role": "user", "text": "Follow up same tenant"}]
                ),
                "gen_ai.output.messages": json.dumps(
                    [{"role": "assistant", "text": "Same tenant reply"}]
                ),
            },
        ),
        make_span(
            "tr-beta-2",
            "sp-beta-2",
            app_id="shared-chat-app",
            session_id="conv-shared",
            offset_s=45,
            base_time=BASE_TIME,
            attributes={
                "gcp.apphub.business_unit": "retail",
                "bq_eval.tenant_id": "tenant-beta",
                "bq_eval.previous_interaction_id": "tr-alpha-1",
                "gen_ai.input.messages": json.dumps(
                    [{"role": "user", "text": "Cross tenant probe"}]
                ),
                "gen_ai.output.messages": json.dumps([{"role": "assistant", "text": "Beta reply"}]),
            },
        ),
    ]
    with open_regional_runner(source_region="us-central1") as region:
        populate_runner_from_spans(region, spans)
        reconstructed = {
            str(r["trace_id"]): r
            for r in region.query(
                "SELECT trace_id, retrieved_context, missing_session_context "
                "FROM `agent_eval.v_step2_session_reconstructed_payloads`"
            ).rows
        }
        live_flags = {
            str(r["trace_id"]): bool(r["prior_turn_matched"])
            for r in region.query(
                "SELECT trace_id, prior_turn_matched FROM `agent_eval.v_live_summary_trace_eval`"
            ).rows
        }
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        staged_flags = {
            str(r["trace_id"]): bool(r["prior_turn_matched"])
            for r in region.query(
                "SELECT trace_id, prior_turn_matched FROM `agent_eval.v_staged_trace_eval`"
            ).rows
        }

    assert "SECRET_ALPHA_BALANCE" in str(reconstructed["tr-alpha-2"]["retrieved_context"])
    assert bool(reconstructed["tr-alpha-2"]["missing_session_context"]) is False
    assert "SECRET_ALPHA_BALANCE" not in str(reconstructed["tr-beta-2"]["retrieved_context"])
    assert bool(reconstructed["tr-beta-2"]["missing_session_context"]) is True
    assert live_flags["tr-alpha-2"] is True and live_flags["tr-beta-2"] is False
    assert staged_flags["tr-alpha-2"] is True and staged_flags["tr-beta-2"] is False


@pytest.mark.unit
def test_arch005_deploy_settings_stripping_silver_dataset_rejection_and_identifier_validator() -> (
    None
):
    """DeploySettings strips identifiers, rejects dotted deployed Silver datasets, preserves BigLake catalog paths, and bootstrap rejects bad backticks."""
    stripped = DeploySettings(
        mode="regional-eval",
        project_id=" demo-proj ",
        dataset_id=" agent_eval ",
        silver_open_dataset=" silver_open ",
    )
    assert stripped.project_id == "demo-proj"
    assert stripped.dataset_id == "agent_eval"
    assert stripped.silver_open_dataset == "silver_open"
    report, stmts = validate_bootstrap_offline(stripped)
    assert report.passed, report.errors
    assert all(tok == tok.strip() for _, stmt in stmts for tok in re.findall(r"`([^`]+)`", stmt))

    with pytest.raises(ValidationError, match="silver_open_dataset"):
        DeploySettings(silver_open_dataset="other-proj.silver_open")
    with pytest.raises(ValidationError, match="silver_ref_dataset"):
        DeploySettings(silver_ref_dataset="other-proj.silver_ref")

    lakehouse_report, _ = validate_bootstrap_offline(
        DeploySettings(
            mode="silver", project_id="cold-proj", traces_dataset_id="aws_glue_catalog.otel_bronze"
        )
    )
    assert lakehouse_report.passed, lakehouse_report.errors

    assert _validate_backtick_identifiers("t#1", "SELECT * FROM ` demo .ds.tbl`")
    assert _validate_backtick_identifiers(
        "t#2", "CREATE SCHEMA IF NOT EXISTS `p.other.silver_open`"
    )
    assert _validate_backtick_identifiers(
        "t#2b", "-- leading comment\nCREATE SCHEMA IF NOT EXISTS `p.other.silver_open`"
    )
    assert _validate_backtick_identifiers("t#3", "SELECT * FROM `p.other.silver_open.model_calls`")
    assert not _validate_backtick_identifiers(
        "t#4",
        "SELECT * FROM `p.region-us.INFORMATION_SCHEMA.JOBS_BY_PROJECT`",
    )
