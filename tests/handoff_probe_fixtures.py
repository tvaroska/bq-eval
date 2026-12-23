"""Fixture builders for `tests/test_handoff_string_classes.py` (`ADR-066`, `SQL-016`, `TST-05`)."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from bq_eval.core.contract.otel import GenAISpanKind, OTelGenAISpanRecord
from bq_eval.core.contract.results import BqQueryCostRow
from tests.conftest import make_span
from tests.support import BASE_TIME

APP = "shared-global-app"
MODEL = "gemini-3.8-flash"
UNIT_ATTRIBUTES = {"gcp.apphub.business_unit": "retail", "bq_eval.tenant_id": "tenant-us"}
SPAN_FIELDS = (
    "service_name",
    "agent_name",
    "model_name",
    "outcome_owner",
    "source_mode",
    "skill_id",
    "skill_version",
    "session_id",
    "request_type_header",
)
SPAN_ATTRIBUTES = {
    "previous_interaction_id": "gen_ai.request.previous_interaction_id",
    "skill_sha256": "bq_eval.skill_sha256",
    "tool_definitions_sha256": "bq_eval.tool_definitions_sha256",
    "context_layer_sha256": "bq_eval.context_layer_sha256",
}
EVAL_WELL_FORMED = {
    "eval_id": "ev-probe-ok",
    "eval_run_id": "run-probe-ok",
    "trace_id": "tr-probe-ok",
    "outcome_id": "out-probe-ok",
    "apphub_application_id": APP,
    "rubric_id": "groundedness_4pt_v1",
    "rubric_version": "v1.0",
    "judge_model": MODEL,
    "judge_model_snapshot_id": "snap-probe-ok",
    "judge_prompt_sha256": "a" * 64,
    "sampling_stratum": "CANARY_5PCT",
    "judge_status": "SCORED",
    "case_id": "case-probe-ok",
    "shadow_of_trace_id": "tr-probe-shadow",
    "experiment_id": "exp-probe-ok",
    "variant_id": "var-probe-ok",
    "eval_split": "holdout",
    "policy_sha256": "b" * 64,
    "amended_clause_ids": "c_01,c_02",
    "target_clause_id": "c_01",
}
EVAL_DROPPED_OR_BLANKED = frozenset(
    {
        "rubric_version",
        "judge_model",
        "sampling_stratum",
        "judge_status",
        "eval_split",
        "amended_clause_ids",
    }
)


def sentence(tag: str) -> str:
    return f"Customer Jane Roe (jane.roe@example.com) asked about {tag}"


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


JOIN_OUTCOME = sentence("outcome_id")
JOIN_APP = sentence("join_app")
JOIN_POOL = sentence("join_pool")
JOIN_RPOOL = sentence("join_rpool")

# Written as the agent name (a name) and as the conversation id (an identifier) of one span each.
NAME_KEPT = ("a", "Ann Lee", "ann.lee@example.com", "skills/refund-v2", "x" * 128)
NAME_BLANKED = ("x" * 129, "two  spaces", "Ann Lee (VIP)", "tab\tname", "caf\u00e9", "a,b")
IDENTIFIER_KEPT = ("x" * 64, "a.b:c-d_e", "APP_PROD_01", "US01-SHORT")
IDENTIFIER_REPLACED = (
    "x" * 65,
    "two words",
    "ann.lee@example.com",
    "caf\u00e9",
    "123-45-6789",
    "DE89370400440532013000",
)


def _span(
    trace_id: str,
    span_id: str,
    *,
    offset_s: int,
    attributes: dict[str, object] | None = None,
    **fields: str | GenAISpanKind,
) -> OTelGenAISpanRecord:
    span = make_span(
        trace_id,
        span_id,
        app_id=APP,
        base_time=BASE_TIME,
        offset_s=offset_s,
        attributes={**UNIT_ATTRIBUTES, **(attributes or {})},
    )
    return span.model_copy(update=fields)


def probe_spans() -> list[OTelGenAISpanRecord]:
    spans = [
        _span(
            "tr-probe-ok",
            "sp-probe-ok",
            offset_s=0,
            service_name="probe-svc",
            agent_name="probe-agent",
            outcome_id="out-probe-ok",
            outcome_owner="probe-owner",
            source_mode="probe-mode",
            skill_id="probe-skill",
            skill_version="1.2.3",
            session_id="sess-probe-ok",
            attributes={
                "gen_ai.request.previous_interaction_id": "tr-probe-prev",
                "bq_eval.skill_sha256": "cafe" * 16,
                "bq_eval.tool_definitions_sha256": "feed" * 16,
                "bq_eval.context_layer_sha256": "ctx-sha-probe-ok",
            },
        ),
        _span(
            "tr-probe-ok",
            "sp-probe-ok-tool",
            offset_s=1,
            parent_span_id="sp-probe-ok",
            span_kind=GenAISpanKind.EXECUTE_TOOL,
            tool_name="probe_tool",
        ).model_copy(
            update={
                "input_tokens": 0,
                "uncached_input_tokens": 0,
                "cached_input_tokens": 0,
                "output_tokens": 0,
                "thinking_tokens": 0,
            }
        ),
        _span(
            "tr-probe-gw-ok",
            "sp-probe-gw-ok",
            offset_s=45,
            attributes={"bq_eval.client_request_id": "req-probe-gw-ok"},
        ),
        _span(
            "tr-probe-gw-bad",
            "sp-probe-gw-bad",
            offset_s=46,
            attributes={"bq_eval.client_request_id": "req-probe-gw-bad"},
        ),
        _span("tr-probe-tomb-ok", "sp-probe-tomb-ok", offset_s=47),
        _span(sentence("trace_id"), "sp-probe-trace", offset_s=50, outcome_id="out-probe-ok"),
        _span("tr-probe-span", sentence("span_id"), offset_s=51),
        _span("tr-probe-parent", "sp-probe-parent-root", offset_s=52),
        _span(
            "tr-probe-parent",
            "sp-probe-parent",
            offset_s=53,
            parent_span_id=sentence("parent_span_id"),
            span_kind=GenAISpanKind.EXECUTE_TOOL,
            tool_name="probe_tool",
        ),
        _span("tr-probe-join-0", "sp-probe-join-0", offset_s=60, outcome_id=JOIN_OUTCOME),
        _span("tr-probe-join-1", "sp-probe-join-1", offset_s=61, outcome_id=JOIN_OUTCOME),
        make_span(
            "tr-probe-join-app",
            "sp-probe-join-app",
            app_id=JOIN_APP,
            service_name="join-app-svc",
            outcome_id="out-probe-join-app",
            base_time=BASE_TIME,
            offset_s=62,
            attributes=UNIT_ATTRIBUTES,
        ),
    ]
    for idx, field in enumerate(SPAN_FIELDS):
        span = _span(f"tr-probe-f{idx:02d}", f"sp-probe-f{idx:02d}", offset_s=10 + idx)
        spans.append(span.model_copy(update={field: sentence(field)}))
    for idx, (field, key) in enumerate(SPAN_ATTRIBUTES.items()):
        spans.append(
            _span(
                f"tr-probe-a{idx:02d}",
                f"sp-probe-a{idx:02d}",
                offset_s=30 + idx,
                attributes={key: sentence(field)},
            )
        )
    for idx, name in enumerate((*NAME_KEPT, *NAME_BLANKED)):
        spans.append(
            _span(
                f"tr-probe-n{idx:02d}", f"sp-probe-n{idx:02d}", offset_s=70 + idx, agent_name=name
            )
        )
    for idx, identifier in enumerate((*IDENTIFIER_KEPT, *IDENTIFIER_REPLACED)):
        spans.append(
            _span(
                f"tr-probe-i{idx:02d}",
                f"sp-probe-i{idx:02d}",
                offset_s=90 + idx,
                session_id=identifier,
            )
        )
    return spans


def probe_jobs() -> list[BqQueryCostRow]:
    cases = (
        ("job-probe-ok", APP, "out-probe-ok"),
        (sentence("job_id"), APP, "out-probe-ok"),
        ("job-probe-app", JOIN_APP, "out-probe-ok"),
        ("job-probe-outcome", APP, sentence("job_outcome")),
    )
    return [
        BqQueryCostRow(
            job_id=job_id, apphub_application_id=app, outcome_id=outcome, query_cost_usd=0.01
        )
        for job_id, app, outcome in cases
    ]


def _feedback_event(event_id: str, nudge_id: str, **fields: str) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_time": "2026-11-25T10:04:30+00:00",
        "event_type": "feedback.thumbs_down",
        "source_system": "ui",
        "outcome_id": "out-probe-ok",
        "trace_id": "tr-probe-ok",
        "nudge_id": nudge_id,
        "payload_json": "{}",
        **fields,
    }


def probe_events() -> list[dict[str, Any]]:
    def reason(value: str) -> str:
        return json.dumps({"feedback_reason": value})

    return [
        _feedback_event("ev-probe-ok", "nudge-probe-ok", payload_json=reason("probe_reason")),
        _feedback_event(sentence("event_id"), "nudge-probe-event"),
        _feedback_event("ev-probe-nudge", sentence("nudge_id")),
        _feedback_event(
            "ev-probe-reason", "nudge-probe-reason", payload_json=reason(sentence("reason"))
        ),
        _feedback_event("ev-probe-type", "nudge-probe-type", event_type=sentence("event_type")),
        _feedback_event(
            "ev-probe-join-app",
            "nudge-probe-join-app",
            trace_id="tr-probe-join-app",
            outcome_id="out-probe-join-app",
        ),
    ]


def closing_event(event_id: str, outcome_id: str, trace_id: str, status: str) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_time": "2026-11-25T10:05:00+00:00",
        "event_type": "outcome.closed",
        "source_system": "core_ledger",
        "outcome_id": outcome_id,
        "trace_id": trace_id,
        "payload_json": json.dumps(
            {"outcome_status": status, "evaluation_score_label": "verified"}
        ),
    }


def probe_verdicts() -> list[dict[str, Any]]:
    def verdict(**fields: str) -> dict[str, Any]:
        return {
            **EVAL_WELL_FORMED,
            "apphub_application_id": APP,
            "rubric_id": "groundedness_4pt_v1",
            "judge_model": MODEL,
            "sampling_stratum": "CANARY_5PCT",
            "rule0_pass": True,
            "reasoning_trace": "PRIVATE_RATIONALE",
            "ordinal_score": 4,
            "binary_pass": True,
            "judge_status": "SCORED",
            "judge_input_tokens": 300,
            "judge_output_tokens": 50,
            "judge_thinking_tokens": 0,
            "evaluated_at": "2026-11-25T10:06:00+00:00",
            **fields,
        }

    rows = [verdict()]
    for idx, field in enumerate(EVAL_WELL_FORMED):
        bad_val = JOIN_APP if field == "apphub_application_id" else sentence(f"eval_{field}")
        fields = {"eval_id": f"ev-probe-{idx:02d}", field: bad_val}
        rows.append(verdict(**fields))
    return rows


def probe_burst_rows() -> list[dict[str, Any]]:
    def minute(idx: int, **fields: str) -> dict[str, Any]:
        return {
            "minute_utc": f"2026-11-25T10:{10 + idx:02d}:00+00:00",
            "runtime_pool_id": "pool-probe-ok",
            "trace_owner_app_id": "probe-app",
            "risk_tier": "RL-2",
            "window_sec": 60,
            "weighted_burndown_units": 1.0,
            "committed_capacity_units": 100.0,
            "peak_burst_ratio": 1.0,
            "pt_requests": 1,
            "priority_spillover_requests": 0,
            "standard_spillover_requests": 0,
            "involuntary_spillover_requests": 0,
            "http_429_count": 0,
            "gateway_failover_count": 0,
            "caller_retry_count": 0,
            **fields,
        }

    return [
        minute(0),
        minute(1, runtime_pool_id=JOIN_RPOOL),
        minute(2, trace_owner_app_id=JOIN_APP),
        minute(3, risk_tier=sentence("burst_tier")),
    ]


def raw_bronze_probe_spans() -> list[dict[str, Any]]:
    """Raw Bronze spans covering operation/provider/tool/traffic/tier strings (`TST-05`)."""
    base_res = {
        "attributes": {
            "apphub.application.id": APP,
            "service.name": "probe-svc",
            "deployment.environment.name": "prod",
        }
    }

    def _raw(
        trace_id: str,
        span_id: str,
        *,
        parent_span_id: str | None = None,
        status_code: int = 1,
        attrs: dict[str, object],
    ) -> dict[str, Any]:
        return {
            "trace_id": trace_id,
            "span_id": span_id,
            "parent_span_id": parent_span_id,
            "name": "probe-raw",
            "kind": 2 if parent_span_id is None else 3,
            "start_time": "2026-11-25T10:02:00+00:00",
            "end_time": "2026-11-25T10:02:01+00:00",
            "receive_time": "2026-11-25T10:02:02+00:00",
            "status": {"code": status_code},
            "trace_state": None,
            "attributes": {**UNIT_ATTRIBUTES, **attrs},
            "resource": base_res,
            "instrumentation_scope": {"name": "bq_eval.offline"},
            "events": [],
            "links": [],
        }

    return [
        _raw(
            "tr-probe-raw-spanname",
            "sp-probe-raw-spanname",
            attrs={
                "gen_ai.operation.name": f"memory_{sentence('span_name')}",
                "gen_ai.tool.call.arguments": "{}",
            },
        ),
        _raw(
            "tr-probe-raw-provider",
            "sp-probe-raw-provider",
            attrs={
                "gen_ai.operation.name": "chat",
                "gen_ai.request.model": "unpriced-probe-model",
                "gen_ai.response.model": "unpriced-probe-model",
                "gen_ai.provider.name": sentence("provider"),
                "gen_ai.usage.input_tokens": 10,
                "gen_ai.usage.output_tokens": 5,
                "gen_ai.input.messages": [{"role": "user", "text": "hi"}],
                "gen_ai.output.messages": [{"role": "assistant", "text": "ok"}],
            },
        ),
        _raw(
            "tr-probe-raw-traffic",
            "sp-probe-raw-traffic",
            attrs={
                "gen_ai.operation.name": "chat",
                "gen_ai.request.model": MODEL,
                "gen_ai.response.model": MODEL,
                "bq_eval.traffic_type": sentence("finops_traffic_type"),
                "bq_eval.serving_tier": sentence("serving_traffic_type"),
                "gen_ai.usage.input_tokens": 10,
                "gen_ai.usage.output_tokens": 5,
                "gen_ai.input.messages": [{"role": "user", "text": "hi"}],
                "gen_ai.output.messages": [{"role": "assistant", "text": "ok"}],
            },
        ),
        _raw(
            "tr-probe-raw-tool-bad",
            "sp-probe-raw-tool-root",
            attrs={
                "gen_ai.operation.name": "invoke_agent",
                "gen_ai.agent.name": "probe-agent",
            },
        ),
        _raw(
            "tr-probe-raw-tool-bad",
            "sp-probe-raw-tool-leaf",
            parent_span_id="sp-probe-raw-tool-root",
            status_code=2,
            attrs={
                "gen_ai.operation.name": "execute_tool",
                "gen_ai.tool.name": sentence("tool_name"),
                "error.type": sentence("tool_call_status"),
                "gen_ai.tool.call.arguments": "{}",
            },
        ),
        _raw(
            "tr-probe-raw-otelkind",
            "sp-probe-raw-otelkind",
            attrs={
                "gen_ai.operation.name": "chat",
                "gen_ai.request.model": MODEL,
                "gen_ai.response.model": MODEL,
                "otel_span_kind": sentence("otel_span_kind"),
                "gen_ai.usage.input_tokens": 10,
                "gen_ai.usage.output_tokens": 5,
                "gen_ai.input.messages": [{"role": "user", "text": "hi"}],
                "gen_ai.output.messages": [{"role": "assistant", "text": "ok"}],
            },
        ),
    ]


def probe_platform_logs() -> list[dict[str, Any]]:
    """Gateway `inference_request` logs probing `request_type_header`, pools, and `tier_source` (`TST-05`)."""

    def _log(
        suffix: str,
        *,
        req_hdr: str,
        pool_id: str,
        rpool_id: str,
        tier_source: str,
    ) -> dict[str, Any]:
        req_id = f"req-probe-gw-{suffix}"
        trace_id = f"tr-probe-gw-{suffix}"
        span_id = f"sp-probe-gw-{suffix}"
        return {
            "insert_id": f"gw:{req_id}:1",
            "timestamp": "2026-11-25T10:00:45+00:00",
            "receive_timestamp": "2026-11-25T10:00:46+00:00",
            "log_id": "inference_request",
            "log_name": "projects/showcase-project/logs/inference_request",
            "trace": trace_id,
            "span_id": span_id,
            "resource": {"labels": {}},
            "labels": {"request_type_header": req_hdr},
            "json_payload": {
                "client_request_id": req_id,
                "trace_id": trace_id,
                "span_id": span_id,
                "attempt_index": 1,
                "caller_app_id": APP,
                "request_model": MODEL,
                "response_model": MODEL,
                "pool_id": pool_id,
                "runtime_pool_id": rpool_id,
                "serving_tier": "PROVISIONED_THROUGHPUT",
                "tier_source": tier_source,
                "server_traffic_type_present": True,
                "http_status_code": 200,
                "input_tokens": 100,
                "output_tokens": 20,
                "traffic_type": "production_inference",
            },
            "otel": {"resource": {"attributes": {"service.name": "probe-svc"}}},
        }

    return [
        _log(
            "ok",
            req_hdr="dedicated",
            pool_id="pool-probe-ok",
            rpool_id="rpool-probe-ok",
            tier_source="server",
        ),
        _log(
            "bad",
            req_hdr=sentence("req_hdr"),
            pool_id=JOIN_POOL,
            rpool_id=JOIN_RPOOL,
            tier_source=sentence("tier_source"),
        ),
    ]


def probe_labels() -> list[dict[str, Any]]:
    def label(idx: int, **fields: str) -> dict[str, Any]:
        return {
            "label_id": f"sme-probe-{idx}",
            "trace_id": "tr-probe-ok",
            "outcome_id": "out-probe-ok",
            "apphub_application_id": APP,
            "rubric_id": "groundedness_4pt_v1",
            "rater_id": "sme_alice",
            "rater_a_id": "sme_a_ok",
            "rater_b_id": "sme_b_ok",
            "adjudicator_id": "sme_adj_ok",
            "sampling_stratum": "HEALTHY_POPULATION",
            "human_ordinal_score": 4,
            "human_pass": True,
            "judge_ordinal_score": 4,
            "judge_pass": True,
            "labeled_at": "2026-11-25T10:07:00+00:00",
            **fields,
        }

    return [
        label(0),
        label(1, trace_id=sentence("sme_trace")),
        label(2, outcome_id=sentence("sme_outcome")),
        label(3, apphub_application_id=JOIN_APP),
        label(4, rater_id=sentence("sme_rater_id")),
        label(5, rater_a_id=sentence("sme_rater_a_id")),
        label(6, rater_b_id=sentence("sme_rater_b_id")),
        label(7, adjudicator_id=sentence("sme_adjudicator_id")),
    ]
