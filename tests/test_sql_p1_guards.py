"""Gold & Silver `S-34` regression tests: settle window, turn filter, orphan alerts, Rule-0 error policy, and spoof detection."""

from __future__ import annotations

import json
from collections.abc import Mapping

import pytest

from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner
from bq_eval.runner.engine.loader import OfflineSqlRunner

pytestmark = pytest.mark.sql_runner


def _bronze_span(  # noqa: PLR0913
    trace_id: str,
    span_id: str,
    parent_span_id: str | None,
    start_ts: str,
    *,
    end_ts: str | None = None,
    receive_ts: str | None = None,
    app_id: str | None = "s34-app",
    service_name: str = "s34-app-svc",
    op_name: str = "generate_content",
    status_code: int = 1,
    include_usage: bool = True,
    extra_attrs: Mapping[str, object] | None = None,
) -> dict[str, object]:
    attrs: dict[str, object] = {
        "gen_ai.operation.name": op_name,
        "gen_ai.request.model": "gemini-3.8-flash",
        "gen_ai.input.messages": [{"role": "user", "text": "q"}],
        "gen_ai.output.messages": [{"role": "assistant", "text": "a"}],
    }
    if include_usage:
        attrs["gen_ai.usage.input_tokens"] = 1_000
        attrs["gen_ai.usage.output_tokens"] = 100
    if extra_attrs:
        attrs.update(extra_attrs)
    res_attrs: dict[str, object] = {
        "service.name": service_name,
        "deployment.environment.name": "prod",
    }
    if app_id is not None:
        res_attrs["apphub.application.id"] = app_id
    return {
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": parent_span_id,
        "name": op_name,
        "kind": 1,
        "start_time": start_ts,
        "end_time": end_ts or start_ts,
        "receive_time": receive_ts or end_ts or start_ts,
        "status": {"code": status_code, "message": "" if status_code == 1 else "err"},
        "trace_state": "",
        "attributes": json.dumps(attrs),
        "resource": {"attributes": json.dumps(res_attrs)},
        "instrumentation_scope": {"name": "bq_eval.test", "version": "1.0"},
        "events": [],
        "links": [],
    }


def _seed_app_and_entitlement(runner: OfflineSqlRunner, app_id: str) -> None:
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


def _trace_eval_rows(
    runner: OfflineSqlRunner, from_ts: str, to_ts: str
) -> dict[str, dict[str, object]]:
    res = runner.query(
        f"SELECT * FROM `agent_eval.gold_trace_sql_evaluation`(TIMESTAMP '{from_ts}', TIMESTAMP '{to_ts}')"  # noqa: S608
    )
    return {str(r["trace_id"]): dict(r) for r in res.rows}


def test_settle_window_turn_filter_and_orphan_activity_guard() -> None:
    """`S-34`: Unsettled traces and non-turns are excluded; settled missing-parent tool traces fail `ORPHAN_ACT`."""
    from_ts, to_ts = "2026-11-21 11:00:00 UTC", "2026-11-21 12:00:00 UTC"
    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T12:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        _seed_app_and_entitlement(runner, "s34-app")
        spans = [
            _bronze_span(
                "tr-settled-ok",
                "sp-ok-root",
                None,
                "2026-11-21T11:49:00+00:00",
                end_ts="2026-11-21T11:49:01+00:00",
                receive_ts="2026-11-21T11:50:00+00:00",
                extra_attrs={"enduser.id": "u-1"},
            ),
            _bronze_span(
                "tr-unsettled-recent",
                "sp-rec-root",
                None,
                "2026-11-21T11:59:57+00:00",
                end_ts="2026-11-21T11:59:58+00:00",
                receive_ts="2026-11-21T11:59:58.400000+00:00",
                extra_attrs={"enduser.id": "u-1"},
            ),
            _bronze_span(
                "tr-non-turn",
                "sp-http-only",
                None,
                "2026-11-21T11:40:00+00:00",
                end_ts="2026-11-21T11:40:01+00:00",
                receive_ts="2026-11-21T11:40:02+00:00",
                op_name="http.request",
                include_usage=False,
                extra_attrs={"enduser.id": "u-1"},
            ),
            _bronze_span(
                "tr-orphan-tool",
                "sp-ot-root",
                None,
                "2026-11-21T11:45:00+00:00",
                end_ts="2026-11-21T11:45:02+00:00",
                receive_ts="2026-11-21T11:45:03+00:00",
                op_name="invoke_agent",
                include_usage=False,
                extra_attrs={"enduser.id": "u-1"},
            ),
            _bronze_span(
                "tr-orphan-tool",
                "sp-ot-child-tool",
                "sp-missing-parent-999",
                "2026-11-21T11:45:01+00:00",
                end_ts="2026-11-21T11:45:01.500000+00:00",
                receive_ts="2026-11-21T11:45:03+00:00",
                op_name="execute_tool",
                include_usage=False,
                extra_attrs={
                    "gen_ai.tool.name": "lookup_order",
                    "gen_ai.tool.call.arguments": '{"id":"1"}',
                    "gen_ai.tool.call.result": '{"ok":true}',
                },
            ),
            _bronze_span(
                "tr-orphan-model-only",
                "sp-om-root",
                None,
                "2026-11-21T11:46:00+00:00",
                end_ts="2026-11-21T11:46:02+00:00",
                receive_ts="2026-11-21T11:46:03+00:00",
                op_name="invoke_agent",
                include_usage=False,
                extra_attrs={"enduser.id": "u-1"},
            ),
            _bronze_span(
                "tr-orphan-model-only",
                "sp-om-child",
                "sp-missing-parent-888",
                "2026-11-21T11:46:01+00:00",
                end_ts="2026-11-21T11:46:01.500000+00:00",
                receive_ts="2026-11-21T11:46:03+00:00",
                op_name="generate_content",
            ),
        ]
        plat_spans = [
            _bronze_span(
                tid,
                f"sp-gw-{idx}",
                None,
                "2026-11-21T11:45:00+00:00",
                receive_ts="2026-11-21T11:45:01+00:00",
                app_id=None,
                service_name="ai-gateway",
                op_name="gateway_ingress",
                include_usage=False,
                extra_attrs={"bq_eval.caller_app_id": "s34-app", "enduser.id": "u-1"},
            )
            for idx, tid in enumerate(("tr-settled-ok", "tr-orphan-tool", "tr-orphan-model-only"))
        ]
        runner.load_rows("obs_traces._AllSpans", spans, append=False)
        runner.load_rows("platform_traces._AllSpans", plat_spans, append=False)

        rows = _trace_eval_rows(runner, from_ts, to_ts)
        assert "tr-settled-ok" in rows
        assert "tr-unsettled-recent" not in rows
        assert "tr-non-turn" not in rows
        assert int(str(rows["tr-settled-ok"]["rule0_pass"])) == 1
        assert rows["tr-settled-ok"]["rule0_fail_reason"] is None

        orphan = rows["tr-orphan-tool"]
        assert int(str(orphan["missing_parent_count"])) >= 1
        assert int(str(orphan["orphaned_activity_alert"])) == 1
        assert int(str(orphan["rule0_pass"])) == 0
        assert orphan["rule0_fail_reason"] == "ORPHAN_ACT"

        orphan_model = rows["tr-orphan-model-only"]
        assert int(str(orphan_model["missing_parent_count"])) >= 1
        assert int(str(orphan_model["orphaned_activity_alert"])) == 0
        assert int(str(orphan_model["rule0_pass"])) == 1


def test_rule0_tolerates_retried_429_fails_non429_and_catches_rootless_user_spoof() -> None:
    """`S-34`/`ADR-051`: Retried 429 reaches `HTTP_429` tail; non-429 model error fails `MODEL_ERR`; child user spoof caught."""
    from_ts, to_ts = "2026-11-21 11:00:00 UTC", "2026-11-21 12:00:00 UTC"
    with open_silver_gold_runner(
        RunnerConfig(
            current_date_utc="2026-11-21",
            current_timestamp_utc="2026-11-21T12:00:00+00:00",
            default_dataset="agent_eval",
        )
    ) as runner:
        _seed_app_and_entitlement(runner, "s34-err-app")
        spans = [
            _bronze_span(
                "tr-retried-429",
                "sp-429-root",
                None,
                "2026-11-21T11:30:00+00:00",
                end_ts="2026-11-21T11:30:03+00:00",
                receive_ts="2026-11-21T11:30:04+00:00",
                app_id="s34-err-app",
                service_name="s34-err-app-svc",
                op_name="invoke_agent",
                include_usage=False,
                extra_attrs={"enduser.id": "u-ok"},
            ),
            _bronze_span(
                "tr-retried-429",
                "sp-429-c1",
                "sp-429-root",
                "2026-11-21T11:30:00.500000+00:00",
                end_ts="2026-11-21T11:30:01+00:00",
                receive_ts="2026-11-21T11:30:04+00:00",
                app_id="s34-err-app",
                service_name="s34-err-app-svc",
                op_name="generate_content",
                status_code=2,
                extra_attrs={"http.response.status_code": 429, "error.type": "RESOURCE_EXHAUSTED"},
            ),
            _bronze_span(
                "tr-retried-429",
                "sp-429-c2",
                "sp-429-root",
                "2026-11-21T11:30:01.500000+00:00",
                end_ts="2026-11-21T11:30:02.500000+00:00",
                receive_ts="2026-11-21T11:30:04+00:00",
                app_id="s34-err-app",
                service_name="s34-err-app-svc",
                op_name="generate_content",
                extra_attrs={"http.response.status_code": 200},
            ),
            _bronze_span(
                "tr-swallowed-500",
                "sp-500-root",
                None,
                "2026-11-21T11:31:00+00:00",
                end_ts="2026-11-21T11:31:02+00:00",
                receive_ts="2026-11-21T11:31:03+00:00",
                app_id="s34-err-app",
                service_name="s34-err-app-svc",
                op_name="invoke_agent",
                include_usage=False,
                extra_attrs={"enduser.id": "u-ok"},
            ),
            _bronze_span(
                "tr-swallowed-500",
                "sp-500-c1",
                "sp-500-root",
                "2026-11-21T11:31:00.500000+00:00",
                end_ts="2026-11-21T11:31:01+00:00",
                receive_ts="2026-11-21T11:31:03+00:00",
                app_id="s34-err-app",
                service_name="s34-err-app-svc",
                op_name="generate_content",
                status_code=2,
                extra_attrs={"http.response.status_code": 500, "error.type": "INTERNAL"},
            ),
            _bronze_span(
                "tr-rootless-spoof",
                "sp-sp-root",
                None,
                "2026-11-21T11:32:00+00:00",
                end_ts="2026-11-21T11:32:02+00:00",
                receive_ts="2026-11-21T11:32:03+00:00",
                app_id="s34-err-app",
                service_name="s34-err-app-svc",
                op_name="invoke_agent",
                include_usage=False,
            ),
            _bronze_span(
                "tr-rootless-spoof",
                "sp-sp-c1",
                "sp-sp-root",
                "2026-11-21T11:32:00.500000+00:00",
                end_ts="2026-11-21T11:32:01+00:00",
                receive_ts="2026-11-21T11:32:03+00:00",
                app_id="s34-err-app",
                service_name="s34-err-app-svc",
                op_name="generate_content",
                extra_attrs={"user.id": "alice"},
            ),
            _bronze_span(
                "tr-rootless-spoof",
                "sp-sp-c2",
                "sp-sp-root",
                "2026-11-21T11:32:01.200000+00:00",
                end_ts="2026-11-21T11:32:01.800000+00:00",
                receive_ts="2026-11-21T11:32:03+00:00",
                app_id="s34-err-app",
                service_name="s34-err-app-svc",
                op_name="generate_content",
                extra_attrs={"user.id": "bob"},
            ),
        ]
        plat_spans = [
            _bronze_span(
                tid,
                f"sp-gw-e-{idx}",
                None,
                "2026-11-21T11:30:00+00:00",
                receive_ts="2026-11-21T11:30:01+00:00",
                app_id=None,
                service_name="ai-gateway",
                op_name="gateway_ingress",
                include_usage=False,
                extra_attrs={"bq_eval.caller_app_id": "s34-err-app", "enduser.id": "u-ok"},
            )
            for idx, tid in enumerate(("tr-retried-429", "tr-swallowed-500"))
        ]
        runner.load_rows("obs_traces._AllSpans", spans, append=False)
        runner.load_rows("platform_traces._AllSpans", plat_spans, append=False)

        rows = _trace_eval_rows(runner, from_ts, to_ts)
        r429 = rows["tr-retried-429"]
        assert int(str(r429["rule0_pass"])) == 1
        assert r429["rule0_fail_reason"] is None
        assert r429["tail_root_cause"] == "HTTP_429"
        assert r429["tail_class"] == "LOOP_OR_ERROR_TAIL"

        wf429 = runner.query(
            f"SELECT span_call_ok FROM `agent_eval.gold_trace_waterfall`(TIMESTAMP '{from_ts}', TIMESTAMP '{to_ts}') WHERE trace_id = 'tr-retried-429'"  # noqa: S608
        ).rows
        assert wf429 and all(int(str(r["span_call_ok"])) == 1 for r in wf429)

        r500 = rows["tr-swallowed-500"]
        assert int(str(r500["rule0_pass"])) == 0
        assert r500["rule0_fail_reason"] == "MODEL_ERR"

        tr_spoof = runner.query(
            f"SELECT user_id, user_id_conflict_count FROM `showcase-project.silver_restricted.traces`(TIMESTAMP '{from_ts}', TIMESTAMP '{to_ts}') WHERE trace_id = 'tr-rootless-spoof'"  # noqa: S608
        ).rows[0]
        assert int(str(tr_spoof["user_id_conflict_count"])) >= 1
        assert int(str(rows["tr-rootless-spoof"]["identity_spoof_detected"])) == 1
        assert int(str(rows["tr-rootless-spoof"]["identity_gate_pass"])) == 0
        assert int(str(rows["tr-rootless-spoof"]["rule0_pass"])) == 0
