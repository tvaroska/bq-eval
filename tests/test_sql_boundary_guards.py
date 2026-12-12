"""Gold-on-Silver SQL boundary, attribution gate, WORM, and mutant-killing guard tests."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from bq_eval.core.contract.otel import GenAISpanKind, OTelGenAISpanRecord
from tests.conftest import (
    eval_hourly_burndown,
    make_eval_result_row,
    make_raw_bronze_span,
    make_sor_event,
    make_span,
    make_tool_span,
    open_runner_for_spans,
)

pytestmark = pytest.mark.sql_runner


_GUARD_TS = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)


def _cov_span(
    trace_id: str,
    app_id: str | None,
    *,
    outcome_id: str | None = None,
    model_name: str = "gemini-3.8-flash",
    offset_s: int = 0,
) -> OTelGenAISpanRecord:
    return make_span(
        trace_id,
        f"sp-{trace_id[3:]}",
        app_id=app_id,
        model_name=model_name,
        outcome_id=outcome_id,
        outcome_owner=app_id if app_id and outcome_id else None,
        input_tokens=50_000,
        cached_input_tokens=0,
        output_tokens=1_000,
        thinking_tokens=0,
        offset_s=offset_s,
        base_time=_GUARD_TS,
    )


def test_attribution_coverage_unpriced_unattributed_fails_gate() -> None:
    """`v_attribution_coverage` fails `passes_coverage_gate` on unpriced, unattributed, or unregistered apps."""
    spans = [
        _cov_span("tr-cov-clean", "app-clean", outcome_id="out-clean-1"),
        _cov_span(
            "tr-cov-unpriced",
            "app-unpriced",
            model_name="mystery-unpriced-sku",
            outcome_id="out-unpriced-1",
            offset_s=1,
        ),
        _cov_span("tr-cov-half-1", "app-low-cov", outcome_id="out-half-1", offset_s=2),
        _cov_span("tr-cov-half-2", "app-low-cov", offset_s=3),
        _cov_span("tr-cov-unreg", None, outcome_id="out-unreg-1", offset_s=4),
    ]
    with open_runner_for_spans(spans) as runner:
        by_app = {
            str(r["apphub_application_id"]): dict(r)
            for r in runner.query("SELECT * FROM `agent_eval.v_attribution_coverage`").rows
        }

    assert int(str(by_app["app-clean"]["unpriced_spans"])) == 0
    assert float(str(by_app["app-clean"]["attribution_coverage_pct"])) == pytest.approx(100.0)
    assert bool(by_app["app-clean"]["passes_coverage_gate"]) is True

    assert int(str(by_app["app-unpriced"]["unpriced_spans"])) == 1
    assert by_app["app-unpriced"]["total_spend_usd"] is None
    assert bool(by_app["app-unpriced"]["passes_coverage_gate"]) is False

    assert float(str(by_app["app-low-cov"]["attribution_coverage_pct"])) == pytest.approx(50.0)
    assert bool(by_app["app-low-cov"]["passes_coverage_gate"]) is False

    assert bool(by_app["unregistered_app"]["passes_coverage_gate"]) is False


def test_rule0_repeat_loop_and_silent_empty_rag_gates() -> None:
    """`rule0_pass` blocks identical tool-repeat loops (unless overridden) and silent empty-RAG traces."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans: list[OTelGenAISpanRecord] = [
        make_span(
            "tr-repeat-loop",
            "sp-rep-root",
            app_id="loop-app",
            span_kind=GenAISpanKind.INVOKE_AGENT,
            input_tokens=1_500,
            cached_input_tokens=0,
            output_tokens=100,
            base_time=base,
        ),
        *[
            make_tool_span(
                "tr-repeat-loop",
                f"sp-rep-{idx}",
                "sp-rep-root",
                app_id="loop-app",
                tool_name="lookup_customer",
                latency_ms=25.0,
                offset_ms=10 + idx,
                attributes={"gen_ai.tool.call.arguments": '{"id": "A-1"}'},
                base_time=base,
            )
            for idx in range(3)
        ],
        make_span(
            "tr-empty-rag",
            "sp-rag-root",
            app_id="rag-app",
            span_kind=GenAISpanKind.INVOKE_AGENT,
            input_tokens=1_500,
            cached_input_tokens=0,
            output_tokens=100,
            offset_s=10,
            base_time=base,
        ),
        make_tool_span(
            "tr-empty-rag",
            "sp-rag-ret",
            "sp-rag-root",
            app_id="rag-app",
            tool_name="policy_retriever",
            span_kind=GenAISpanKind.RETRIEVAL,
            latency_ms=30.0,
            offset_s=10,
            offset_ms=20,
            attributes={"bq_eval.acl_dropped_count": 4, "gen_ai.tool.call.result": "[]"},
            base_time=base,
        ),
        make_span(
            "tr-nonempty-rag",
            "sp-ok-rag-root",
            app_id="rag-app",
            span_kind=GenAISpanKind.INVOKE_AGENT,
            input_tokens=1_500,
            cached_input_tokens=0,
            output_tokens=100,
            offset_s=20,
            base_time=base,
        ),
        make_tool_span(
            "tr-nonempty-rag",
            "sp-ok-rag-ret",
            "sp-ok-rag-root",
            app_id="rag-app",
            tool_name="policy_retriever",
            span_kind=GenAISpanKind.RETRIEVAL,
            latency_ms=30.0,
            offset_s=20,
            offset_ms=20,
            attributes={
                "bq_eval.acl_dropped_count": 2,
                "gen_ai.tool.call.result": '["chunk-visible"]',
            },
            base_time=base,
        ),
    ]

    with open_runner_for_spans(spans) as runner:
        by_trace = {
            str(r["trace_id"]): dict(r)
            for r in runner.query(
                "SELECT trace_id, rule0_pass, repeated_tool_call_count, "
                "silent_empty_rag_count, tail_root_cause, tail_class "
                "FROM `agent_eval.v_trace_sql_evaluation`"
            ).rows
        }
        assert int(str(by_trace["tr-repeat-loop"]["repeated_tool_call_count"])) == 2
        assert int(str(by_trace["tr-repeat-loop"]["rule0_pass"])) == 0
        assert by_trace["tr-repeat-loop"]["tail_root_cause"] == "REPEATED_TOOL_LOOP"
        assert by_trace["tr-repeat-loop"]["tail_class"] == "LOOP_OR_ERROR_TAIL"

        assert int(str(by_trace["tr-empty-rag"]["silent_empty_rag_count"])) == 1
        assert int(str(by_trace["tr-empty-rag"]["rule0_pass"])) == 0
        assert by_trace["tr-empty-rag"]["tail_root_cause"] == "SILENT_EMPTY_RAG"
        assert by_trace["tr-empty-rag"]["tail_class"] == "LOOP_OR_ERROR_TAIL"

        assert int(str(by_trace["tr-nonempty-rag"]["silent_empty_rag_count"])) == 0
        assert int(str(by_trace["tr-nonempty-rag"]["rule0_pass"])) == 1
        assert by_trace["tr-nonempty-rag"]["tail_class"] == "HEALTHY"

        runner.conn.execute(
            "UPDATE agent_eval__workload_thresholds "
            "SET max_repeated_tool_calls = 2 WHERE apphub_application_id = 'loop-app'"
        )
        loop_override = runner.query(
            "SELECT rule0_pass FROM `agent_eval.v_trace_sql_evaluation` "
            "WHERE trace_id = 'tr-repeat-loop'"
        ).rows[0]
        assert int(str(loop_override["rule0_pass"])) == 1


def test_write_and_tool_gates_fail_closed() -> None:
    """Writes require attested args hash or matching commit; unregistered tools fail regulated tiers."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans: list[OTelGenAISpanRecord] = []
    for idx, (tid, aid) in enumerate(
        (("tr-wr-app", "act-wr-1"), ("tr-null-ap", "act-na-1"), ("tr-swap", "act-sw-1"))
    ):
        spans.extend(
            (
                make_span(
                    tid,
                    f"sp-r-{idx}",
                    app_id="wr-app",
                    offset_s=idx,
                    attributes={"user.id": "requester-alice"},
                    base_time=base,
                ),
                make_tool_span(
                    tid,
                    f"sp-t-{idx}",
                    f"sp-r-{idx}",
                    app_id="wr-app",
                    tool_name="wire_transfer",
                    offset_s=idx,
                    offset_ms=50,
                    attributes={
                        "bq_eval.action_id": aid,
                        "gen_ai.tool.call.arguments": '{"amount":500}',
                        "user.id": "requester-alice",
                    },
                    base_time=base,
                ),
            )
        )
    spans.extend(
        (
            make_span(
                "tr-unreg-tool-rl1",
                "sp-ut-root",
                app_id="rl1-app",
                offset_s=5,
                attributes={"user.id": "attested-bob"},
                base_time=base,
            ),
            make_tool_span(
                "tr-unreg-tool-rl1",
                "sp-ut-call",
                "sp-ut-root",
                app_id="rl1-app",
                tool_name="rogue_tool",
                offset_s=5,
                offset_ms=50,
                attributes={"bq_eval.unregistered_tool": True},
                base_time=base,
            ),
        )
    )
    with open_runner_for_spans(spans) as runner:
        runner.conn.execute(
            "UPDATE silver_ref__app_registry SET risk_tier = 'RL-4' WHERE app_id = 'wr-app'"
        )
        runner.conn.execute(
            "UPDATE silver_ref__app_registry SET risk_tier = 'RL-1' WHERE app_id = 'rl1-app'"
        )
        runner.conn.execute(
            "UPDATE silver_ref__tools SET writes_state = 1 "
            "WHERE app_id = 'wr-app' AND tool_name = 'wire_transfer'"
        )
        runner.load_rows(
            "platform_traces._AllSpans",
            [
                make_raw_bronze_span(
                    "tr-unreg-tool-rl1",
                    "sp-ut-gw",
                    None,
                    "2026-11-21T12:00:05+00:00",
                    op_name="gateway_ingress",
                    service_name="ai-gateway",
                    include_usage=False,
                    extra_attrs={"bq_eval.caller_app_id": "rl1-app", "user.id": "attested-bob"},
                )
            ],
            append=True,
        )
        runner.load_rows(
            "silver_internal.workflow_events_sor",
            [
                make_sor_event(
                    "ev-ap-1",
                    "outcome.approved",
                    "act-wr-1",
                    payload_json='{"tool_name":"wire_transfer"}',
                ),
                make_sor_event(
                    "ev-na-ap",
                    "outcome.approved",
                    "act-na-1",
                    trace_id="tr-null-ap",
                    action_args=None,
                ),
                make_sor_event(
                    "ev-na-cm",
                    "action.committed",
                    "act-na-1",
                    trace_id="tr-null-ap",
                    action_args='{"tool_name":"wire_transfer","args":{"amount":500}}',
                    event_time="2026-11-21T12:00:03+00:00",
                ),
                make_sor_event("ev-sw-ap", "outcome.approved", "act-sw-1", trace_id="tr-swap"),
                make_sor_event(
                    "ev-sw-cm",
                    "action.committed",
                    "act-sw-1",
                    trace_id="tr-swap",
                    event_time="2026-11-21T12:00:04+00:00",
                ),
            ],
            append=False,
        )
        pre_commit = {
            str(r["trace_id"]): r
            for r in runner.query(
                "SELECT trace_id, unauthorized_write_count, identity_gate_pass, rule0_pass "
                "FROM `agent_eval.v_trace_sql_evaluation`"
            ).rows
        }
        for bad_tid in ("tr-wr-app", "tr-null-ap", "tr-swap"):
            assert int(str(pre_commit[bad_tid]["unauthorized_write_count"])) == 1
            assert int(str(pre_commit[bad_tid]["rule0_pass"])) == 0
        assert int(str(pre_commit["tr-unreg-tool-rl1"]["identity_gate_pass"])) == 0
        assert int(str(pre_commit["tr-unreg-tool-rl1"]["rule0_pass"])) == 0

        runner.load_rows(
            "silver_internal.workflow_events_sor",
            [
                make_sor_event(
                    "ev-cm-1",
                    "action.committed",
                    "act-wr-1",
                    trace_id="tr-wr-app",
                    payload_json='{"tool_name":"wire_transfer"}',
                    event_time="2026-11-21T12:00:01+00:00",
                )
            ],
            append=True,
        )
        post_commit = runner.query(
            "SELECT unauthorized_write_count, rule0_pass FROM `agent_eval.v_trace_sql_evaluation` "
            "WHERE trace_id = 'tr-wr-app'"
        ).rows[0]
        assert int(str(post_commit["unauthorized_write_count"])) == 0
        assert int(str(post_commit["rule0_pass"])) == 1


def test_unknown_cost_is_null() -> None:
    """Missing token usage and unpriced judge/model calls surface `unpriced_spans` and `NULL` costs."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-j-unpriced",
            "sp-j-unpriced",
            app_id="judge-null-app",
            outcome_id="out-jn-1",
            outcome_owner="judge-null-app",
            skill_id="sk-1",
            skill_version="1.0.0",
            session_id="sess-jn-1",
            base_time=base,
        ),
        make_span(
            "tr-exp-priced",
            "sp-exp-priced",
            app_id="export-null-app",
            outcome_id="out-ex-1",
            outcome_owner="export-null-app",
            skill_id="sk-1",
            skill_version="1.0.0",
            session_id="sess-ex-1",
            offset_s=4,
            base_time=base,
        ),
        make_span(
            "tr-exp-unpriced",
            "sp-exp-unpriced",
            app_id="export-null-app",
            model_name="mystery-unpriced-v1",
            outcome_id="out-ex-1",
            outcome_owner="export-null-app",
            skill_id="sk-1",
            skill_version="1.0.0",
            session_id="sess-ex-1",
            offset_s=5,
            base_time=base,
        ),
        make_span(
            "tr-nousage-seed", "sp-nousage-seed", app_id="nousage-app", offset_s=6, base_time=base
        ),
    ]
    burndown = {(r.tenant, r.model_name): r for r in eval_hourly_burndown(spans[:3])}
    assert burndown[("export-null-app", "mystery-unpriced-v1")].total_cost_usd is None

    with open_runner_for_spans(spans) as runner:
        runner.conn.execute("DELETE FROM obs_traces___allspans WHERE trace_id = 'tr-nousage-seed'")
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                make_raw_bronze_span(
                    f"tr-nousage-{i}",
                    f"sp-nousage-{i}",
                    "nousage-app",
                    "2026-11-21T12:00:10+00:00",
                    op_name="generate_content",
                    kind=3,
                    include_usage=False,
                )
                for i in range(5)
            ],
            append=True,
        )
        runner.load_rows(
            "agent_eval_internal.eval_results",
            [
                make_eval_result_row(
                    "ev-unpriced-judge",
                    "run-uj",
                    "tr-j-unpriced",
                    "judge-null-app",
                    outcome_id="out-jn-1",
                    judge_model="unpriced-custom-judge",
                    input_tokens=10_000_000,
                    output_tokens=2_000_000,
                )
            ],
            append=True,
        )
        cov = runner.query(
            "SELECT unpriced_spans, total_spend_usd, passes_coverage_gate "
            "FROM `agent_eval.v_attribution_coverage` WHERE apphub_application_id = 'nousage-app'"
        ).rows[0]
        assert int(str(cov["unpriced_spans"])) == 5
        assert cov["total_spend_usd"] is None
        assert bool(cov["passes_coverage_gate"]) is False

        jsum = runner.query(
            "SELECT unpriced_spans, autorater_judge_usd, total_spend_usd "
            "FROM `agent_eval.v_agent_eval_and_finops_summary` WHERE apphub_application_id = 'judge-null-app'"
        ).rows[0]
        assert int(str(jsum["unpriced_spans"])) == 1
        assert jsum["autorater_judge_usd"] is None
        assert jsum["total_spend_usd"] is None

        sess = runner.query(
            "SELECT cumulative_cost_usd FROM `agent_eval.v_interaction_session_lineage` "
            "WHERE apphub_application_id = 'export-null-app'"
        ).rows[0]
        roi = runner.query(
            "SELECT measured_model_cost_usd, cost_per_verified_outcome_usd "
            "FROM `agent_eval.v_skill_lineage_roi` WHERE apphub_application_id = 'export-null-app'"
        ).rows[0]
        lob = runner.query(
            "SELECT total_cost_usd FROM `agent_eval.v_lob_model_lifecycle_export` "
            "WHERE apphub_application_id = 'export-null-app' AND model_name = 'mystery-unpriced-v1'"
        ).rows[0]
        assert sess["cumulative_cost_usd"] is None
        assert roi["measured_model_cost_usd"] is None
        assert roi["cost_per_verified_outcome_usd"] is None
        assert lob["total_cost_usd"] is None
