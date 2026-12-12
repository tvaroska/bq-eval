"""Every string column of the hand-off declares its class and origin, and staging checks each application-written one."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Iterator
from typing import Any

import pytest

from bq_eval.core.contract.handoff import HANDOFF_SCHEMA_TABLES, HandoffStringClass
from bq_eval.core.contract.otel import GenAISpanKind, OTelGenAISpanRecord
from bq_eval.core.contract.results import BqQueryCostRow
from bq_eval.core.engine.handoff_schema import (
    _load_handoff_string_classes,
    load_handoff_schemas,
)
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import SQL_DIR, make_span
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)

REGIONAL_DIR = SQL_DIR / "gold" / "regional"
STAGING_FILES = (
    "staging_open_sources.sql",
    "staging_open.sql",
    "staging_restricted_sources.sql",
    "staging_restricted.sql",
)

CODE_PATTERN = "r'[^A-Za-z0-9_.:-]'"
CODE_LIST_PATTERN = "r'[^A-Za-z0-9_.:,-]'"
NAME_PATTERN = "r'[^A-Za-z0-9_.:/@ -]|  '"
RULE_BY_CLASS: dict[str, tuple[str, int]] = {
    "identifier": (CODE_PATTERN, 64),
    "code": (CODE_PATTERN, 64),
    "code_list": (CODE_LIST_PATTERN, 256),
    "name": (NAME_PATTERN, 128),
}
# A hand-off column that repeats another column of the same source under a second name.
SECOND_NAME_OF = {
    ("gold_handoff_open_kpi", "model"): "model_name",
    ("gold_handoff_open_kpi", "tenant"): "apphub_application_id",
}
UNIFIED_JOIN_IDENTIFIERS: tuple[str, ...] = (
    "apphub_application_id",
    "trace_owner_app_id",
    "pool_id",
    "runtime_pool_id",
    "trace_id",
    "outcome_id",
)


def _declared() -> dict[str, dict[str, HandoffStringClass]]:
    schemas, errs = load_handoff_schemas(SQL_DIR)
    assert errs == []
    declared, class_errs = _load_handoff_string_classes(SQL_DIR, schemas)
    assert class_errs == []
    return declared


def _application_columns() -> list[tuple[str, str, str]]:
    return [
        (table, column, decl.string_class)
        for table, columns in _declared().items()
        for column, decl in columns.items()
        if decl.origin == "application"
    ]


@pytest.mark.unit
def test_every_string_column_is_declared_once_with_a_class_and_an_origin() -> None:
    """The registry holds exactly the `STRING` columns of the 19 schemas, in schema order."""
    schemas, errs = load_handoff_schemas(SQL_DIR)
    assert errs == []
    declared = _declared()
    assert set(declared) == set(HANDOFF_SCHEMA_TABLES)
    for table, specs in schemas.items():
        assert list(declared[table]) == [s.name for s in specs if s.type == "STRING"], table

    origins = Counter(decl.origin for columns in declared.values() for decl in columns.values())
    assert origins == {"application": 91, "operator": 49, "pipeline": 38}
    for table, columns in declared.items():
        for column, decl in columns.items():
            assert (decl.string_class == "region") == (column == "source_region"), (table, column)
            if decl.origin == "application":
                assert decl.string_class in RULE_BY_CLASS, (table, column)


@pytest.mark.unit
def test_one_pattern_and_one_cap_per_class_across_staging_sql() -> None:
    """Staging SQL holds two rules only: the short code (64 characters) and the name (128 characters)."""
    check_re = re.compile(r"REGEXP_CONTAINS\(([\w.]+), (r'[^']*')\) OR LENGTH\(([\w.]+)\) > (\d+)")
    rules: set[tuple[str, int]] = set()
    for name in STAGING_FILES:
        sql = (REGIONAL_DIR / name).read_text(encoding="utf-8")
        checks = check_re.findall(sql)
        assert len(checks) == sql.count("r'[^"), name
        for source, pattern, length_source, cap in checks:
            assert source == length_source, (name, source)
            rules.add((pattern, int(cap)))
        assert sql.count("TO_HEX(SHA256(") == len(re.findall(r" > 64, TO_HEX\(SHA256\(", sql)), name
    assert rules == {(CODE_PATTERN, 64), (NAME_PATTERN, 128), (CODE_LIST_PATTERN, 256)}


@pytest.mark.unit
def test_shared_join_key_identifiers_have_unified_origin_and_class() -> None:
    """Every hand-off table carrying a shared join identifier declares it as application-checked identifier."""
    declared = _declared()
    for table, columns in declared.items():
        for key in UNIFIED_JOIN_IDENTIFIERS:
            if key in columns:
                decl = columns[key]
                assert decl.origin == "application", (table, key, decl)
                assert decl.string_class == "identifier", (table, key, decl)


def _writer_sql(table: str) -> str:
    """The SQL that decides what staging writes into `table`: its open source, or its restricted insert."""
    short = table.removeprefix("gold_handoff_")
    open_sql = (REGIONAL_DIR / "staging_open_sources.sql").read_text(encoding="utf-8")
    for marker in (
        f"`agent_eval.gold_source_handoff_{short}`(",
        f"`agent_eval.v_source_handoff_{short}` AS",
    ):
        if marker in open_sql:
            return open_sql.split(marker, 1)[1].split(";\n", 1)[0]
    restricted = (REGIONAL_DIR / "staging_restricted.sql").read_text(encoding="utf-8")
    return restricted.split(f".{table}` (\n", 1)[1].split(";\n", 1)[0]


@pytest.mark.unit
@pytest.mark.parametrize(("table", "column", "kind"), _application_columns())
def test_staging_checks_each_application_column_by_its_class(
    table: str, column: str, kind: str
) -> None:
    """An identifier is replaced by its digest, a code or name is blanked or its row is not staged."""
    writer = _writer_sql(table)
    source_column = SECOND_NAME_OF.get((table, column), column)
    if source_column != column:
        assert (
            f".{source_column} AS {column}" in writer or f"{source_column}) AS {column}" in writer
        )
    pattern, cap = RULE_BY_CLASS[kind]
    source = rf"(?:\w+\.)?{source_column}"
    bad = rf"REGEXP_CONTAINS\({source}, {re.escape(pattern)}\) OR LENGTH\({source}\) > {cap}"
    if kind == "identifier":
        digest = rf"IF\({bad}, TO_HEX\(SHA256\({source}\)\), {source}\) AS "
        restricted = (REGIONAL_DIR / "staging_restricted.sql").read_text(encoding="utf-8")
        direct = re.search(digest + rf"{column}\b", writer)
        through_snapshot = f"handoff_{column} AS {column}" in writer and re.search(
            digest + rf"handoff_{column}\b", restricted
        )
        assert direct or through_snapshot, (table, column)
    else:
        blanked = re.search(rf"IF\({bad}, NULL, {source}\) AS {column}\b", writer)
        not_staged = re.search(rf"NOT (?:COALESCE)?\({bad}(?:, FALSE)?\)", writer)
        assert blanked or not_staged, (table, column)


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


def _sentence(tag: str) -> str:
    return f"Customer Jane Roe (jane.roe@example.com) asked about {tag}"


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


JOIN_OUTCOME = _sentence("outcome_id")
JOIN_APP = _sentence("join_app")
JOIN_POOL = _sentence("join_pool")
JOIN_RPOOL = _sentence("join_rpool")

# Written as the agent name (a name) and as the conversation id (an identifier) of one span each.
NAME_KEPT = ("a", "Ann Lee", "ann.lee@example.com", "skills/refund-v2", "x" * 128)
NAME_BLANKED = ("x" * 129, "two  spaces", "Ann Lee (VIP)", "tab\tname", "caf\u00e9", "a,b")
IDENTIFIER_KEPT = ("x" * 64, "a.b:c-d_e")
IDENTIFIER_REPLACED = ("x" * 65, "two words", "ann.lee@example.com", "caf\u00e9")

# Hand-off column -> (a well-formed value written through the same path as the sentence, the tag
# of the sentence whose digest must arrive; None where the sentence is blanked or its row dropped).
PROBED: dict[tuple[str, str], tuple[str, str | None]] = {
    ("gold_handoff_app_registry", "app_id"): (APP, "join_app"),
    ("gold_handoff_app_registry", "apphub_application_id"): (APP, "join_app"),
    ("gold_handoff_bq_query_jobs", "job_id"): ("job-probe-ok", "job_id"),
    ("gold_handoff_bq_query_jobs", "apphub_application_id"): (APP, "join_app"),
    ("gold_handoff_bq_query_jobs", "outcome_id"): ("out-probe-ok", "job_outcome"),
    ("gold_handoff_bq_query_jobs", "pricing_mode"): ("on_demand", None),
    ("gold_handoff_burst_metrics_1m", "runtime_pool_id"): ("pool-probe-ok", "join_rpool"),
    ("gold_handoff_burst_metrics_1m", "trace_owner_app_id"): ("probe-app", "join_app"),
    ("gold_handoff_burst_metrics_1m", "risk_tier"): ("RL-2", None),
    ("gold_handoff_capacity_allocations", "pool_id"): ("pool-probe-ok", "join_pool"),
    ("gold_handoff_capacity_allocations", "runtime_pool_id"): ("rpool-probe-ok", "join_rpool"),
    ("gold_handoff_capacity_pools", "pool_id"): ("pool-probe-ok", "join_pool"),
    ("gold_handoff_capacity_pools", "runtime_pool_id"): ("rpool-probe-ok", "join_rpool"),
    **{
        ("gold_handoff_eval_verdicts", field): (
            value,
            None
            if field in EVAL_DROPPED_OR_BLANKED
            else ("join_app" if field == "apphub_application_id" else f"eval_{field}"),
        )
        for field, value in EVAL_WELL_FORMED.items()
    },
    ("gold_handoff_nudge_events", "event_id"): ("ev-probe-ok", "event_id"),
    ("gold_handoff_nudge_events", "trace_owner_app_id"): (APP, "join_app"),
    ("gold_handoff_nudge_events", "nudge_id"): ("nudge-probe-ok", None),
    ("gold_handoff_nudge_events", "event_type"): ("feedback.thumbs_down", None),
    ("gold_handoff_nudge_events", "feedback_reason"): ("probe_reason", None),
    ("gold_handoff_open_kpi", "apphub_application_id"): (APP, "join_app"),
    ("gold_handoff_open_kpi", "tenant"): (APP, "join_app"),
    ("gold_handoff_open_kpi", "model_name"): (MODEL, None),
    ("gold_handoff_open_kpi", "model"): (MODEL, None),
    ("gold_handoff_open_waterfall", "trace_id"): ("tr-probe-ok", "trace_id"),
    ("gold_handoff_open_waterfall", "span_id"): ("sp-probe-ok", "span_id"),
    ("gold_handoff_open_waterfall", "parent_span_id"): ("sp-probe-ok", "parent_span_id"),
    ("gold_handoff_open_waterfall", "apphub_application_id"): (APP, "join_app"),
    ("gold_handoff_open_waterfall", "service_name"): ("probe-svc", None),
    ("gold_handoff_open_waterfall", "agent_name"): ("probe-agent", None),
    ("gold_handoff_open_waterfall", "model_name"): (MODEL, None),
    ("gold_handoff_open_waterfall", "outcome_id"): ("out-probe-ok", "outcome_id"),
    ("gold_handoff_open_waterfall", "outcome_owner"): ("probe-owner", None),
    ("gold_handoff_open_waterfall", "source_mode"): ("probe-mode", None),
    ("gold_handoff_open_waterfall", "skill_id"): ("probe-skill", None),
    ("gold_handoff_open_waterfall", "skill_version"): ("1.2.3", None),
    ("gold_handoff_open_waterfall", "session_id"): ("sess-probe-ok", "session_id"),
    ("gold_handoff_open_waterfall", "tool_definitions_sha256"): (
        "feed" * 16,
        "tool_definitions_sha256",
    ),
    ("gold_handoff_outcome_traces", "outcome_id"): ("out-probe-ok", "outcome_id"),
    ("gold_handoff_outcome_traces", "trace_id"): ("tr-probe-ok", "trace_id"),
    ("gold_handoff_outcomes", "outcome_id"): ("out-probe-ok", "outcome_id"),
    ("gold_handoff_outcomes", "apphub_application_id"): (APP, "join_app"),
    ("gold_handoff_outcomes", "source_mode"): ("probe-mode", None),
    ("gold_handoff_outcomes", "agent_name"): ("probe-agent", None),
    ("gold_handoff_outcomes", "outcome_status"): ("succeeded", None),
    ("gold_handoff_request_reconciliation", "apphub_application_id"): (APP, "join_app"),
    ("gold_handoff_request_reconciliation", "model_name"): (MODEL, None),
    ("gold_handoff_sme_labels", "trace_id"): ("tr-probe-ok", "sme_trace"),
    ("gold_handoff_sme_labels", "outcome_id"): ("out-probe-ok", "sme_outcome"),
    ("gold_handoff_sme_labels", "apphub_application_id"): (APP, "join_app"),
    ("gold_handoff_trace_eval", "trace_id"): ("tr-probe-ok", "trace_id"),
    ("gold_handoff_trace_eval", "apphub_application_id"): (APP, "join_app"),
    ("gold_handoff_trace_eval", "outcome_id"): ("out-probe-ok", "outcome_id"),
    ("gold_handoff_trace_eval", "outcome_owner"): ("probe-owner", None),
    ("gold_handoff_trace_eval", "conversation_id"): ("sess-probe-ok", "session_id"),
    ("gold_handoff_trace_eval", "previous_interaction_id"): (
        "tr-probe-prev",
        "previous_interaction_id",
    ),
    ("gold_handoff_trace_eval", "context_layer_sha256"): (
        "ctx-sha-probe-ok",
        "context_layer_sha256",
    ),
    ("gold_handoff_workload_thresholds", "apphub_application_id"): (APP, "join_app"),
}

_ENUM = "the span factory writes this value from an enumeration"
_GATEWAY = "no fixture path fills this gateway request column"
_TOOL_ROW = (
    "a fixture tool span reaches the waterfall as a model-call row, which carries no tool column"
)
# Application-written columns no fixture path can fill with a sentence; the SQL test covers them.
NOT_PROBED: dict[tuple[str, str], str] = {
    ("gold_handoff_open_waterfall", "span_name"): _ENUM,
    ("gold_handoff_open_waterfall", "otel_span_kind"): "no fixture writes the span-kind label",
    (
        "gold_handoff_open_waterfall",
        "provider",
    ): "priced models take the provider of the price list",
    ("gold_handoff_open_waterfall", "tool_name"): _TOOL_ROW,
    ("gold_handoff_open_waterfall", "tool_call_status"): _TOOL_ROW,
    ("gold_handoff_open_waterfall", "finops_traffic_type"): _ENUM,
    ("gold_handoff_open_waterfall", "serving_traffic_type"): _ENUM,
    ("gold_handoff_open_waterfall", "request_type_header"): _GATEWAY,
    ("gold_handoff_open_waterfall", "pool_id"): _GATEWAY,
    ("gold_handoff_open_waterfall", "runtime_pool_id"): _GATEWAY,
    ("gold_handoff_open_waterfall", "tier_source"): _GATEWAY,
    ("gold_handoff_open_kpi", "finops_traffic_type"): _ENUM,
    ("gold_handoff_open_kpi", "serving_traffic_type"): _ENUM,
    ("gold_handoff_trace_eval", "primary_traffic_type"): _ENUM,
    ("gold_handoff_tombstones", "entity_id"): "needs a staged outcome or trace to disappear",
}


@pytest.mark.unit
def test_every_application_column_is_probed_or_listed_with_a_reason() -> None:
    """A column that gains origin `application` must get a probe, or a reason why none can reach it."""
    application = {(table, column) for table, column, _ in _application_columns()}
    assert set(PROBED) | set(NOT_PROBED) == application
    assert not set(PROBED) & set(NOT_PROBED)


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


def _probe_spans() -> list[OTelGenAISpanRecord]:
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
        ),
        _span(_sentence("trace_id"), "sp-probe-trace", offset_s=50, outcome_id="out-probe-ok"),
        _span("tr-probe-span", _sentence("span_id"), offset_s=51),
        _span("tr-probe-parent", "sp-probe-parent-root", offset_s=52),
        _span(
            "tr-probe-parent",
            "sp-probe-parent",
            offset_s=53,
            parent_span_id=_sentence("parent_span_id"),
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
        spans.append(span.model_copy(update={field: _sentence(field)}))
    for idx, (field, key) in enumerate(SPAN_ATTRIBUTES.items()):
        spans.append(
            _span(
                f"tr-probe-a{idx:02d}",
                f"sp-probe-a{idx:02d}",
                offset_s=30 + idx,
                attributes={key: _sentence(field)},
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


def _probe_jobs() -> list[BqQueryCostRow]:
    cases = (
        ("job-probe-ok", APP, "out-probe-ok"),
        (_sentence("job_id"), APP, "out-probe-ok"),
        ("job-probe-app", JOIN_APP, "out-probe-ok"),
        ("job-probe-outcome", APP, _sentence("job_outcome")),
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


def _probe_events() -> list[dict[str, Any]]:
    def reason(value: str) -> str:
        return json.dumps({"feedback_reason": value})

    return [
        _feedback_event("ev-probe-ok", "nudge-probe-ok", payload_json=reason("probe_reason")),
        _feedback_event(_sentence("event_id"), "nudge-probe-event"),
        _feedback_event("ev-probe-nudge", _sentence("nudge_id")),
        _feedback_event(
            "ev-probe-reason", "nudge-probe-reason", payload_json=reason(_sentence("reason"))
        ),
        _feedback_event("ev-probe-type", "nudge-probe-type", event_type=_sentence("event_type")),
        _feedback_event(
            "ev-probe-join-app",
            "nudge-probe-join-app",
            trace_id="tr-probe-join-app",
            outcome_id="out-probe-join-app",
        ),
    ]


def _closing_event(event_id: str, outcome_id: str, trace_id: str, status: str) -> dict[str, Any]:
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


def _probe_verdicts() -> list[dict[str, Any]]:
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
        bad_val = JOIN_APP if field == "apphub_application_id" else _sentence(f"eval_{field}")
        fields = {"eval_id": f"ev-probe-{idx:02d}", field: bad_val}
        rows.append(verdict(**fields))
    return rows


def _probe_burst_rows() -> list[dict[str, Any]]:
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
        minute(3, risk_tier=_sentence("burst_tier")),
    ]


def _probe_labels() -> list[dict[str, Any]]:
    def label(idx: int, **fields: str) -> dict[str, Any]:
        return {
            "label_id": f"sme-probe-{idx}",
            "trace_id": "tr-probe-ok",
            "outcome_id": "out-probe-ok",
            "apphub_application_id": APP,
            "rubric_id": "groundedness_4pt_v1",
            "rater_id": "sme_alice",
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
        label(1, trace_id=_sentence("sme_trace")),
        label(2, outcome_id=_sentence("sme_outcome")),
        label(3, apphub_application_id=JOIN_APP),
    ]


HubTables = dict[str, list[dict[str, Any]]]


def _hub_rows(hub: OfflineSqlRunner, table: str) -> list[dict[str, Any]]:
    result = hub.query(f"SELECT * FROM `agent_eval_handoff.{table}`")  # noqa: S608
    return [dict(row) for row in result.rows]


@pytest.fixture(scope="module")
def hub_after_probe() -> Iterator[tuple[OfflineSqlRunner, HubTables]]:
    """A hub fed by one region where every writer path carries a well-formed value and a sentence."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(region, _probe_spans(), bq_query_jobs=_probe_jobs())
        region.load_rows(
            "agent_eval.bq_query_jobs",
            [
                {
                    "job_id": "job-probe-bad-pricing",
                    "apphub_application_id": APP,
                    "outcome_id": "out-probe-ok",
                    "total_bytes_billed": 1024,
                    "total_slot_ms": 100,
                    "pricing_mode": _sentence("job_pricing_mode"),
                    "query_cost_usd": 0.01,
                    "created_at": "2026-11-25T10:05:00+00:00",
                }
            ],
            append=True,
        )
        region.load_rows(
            "agent_eval.workload_thresholds",
            [
                {
                    "apphub_application_id": app_id,
                    "display_name": name,
                    "cost_center": "cc-probe",
                    "sla_latency_ms": 5000.0,
                    "updated_at": "2026-11-25T10:00:00+00:00",
                }
                for app_id, name in ((APP, "Probe App"), (JOIN_APP, "Probe Bad App"))
            ],
            append=False,
        )
        region.load_rows(
            "silver_ref.app_registry",
            [
                {
                    "app_id": app_id,
                    "apphub_application_id": app_id,
                    "service_name": svc,
                    "environment": "prod",
                    "business_unit": "retail",
                    "risk_tier": "RL-3b",
                    "payload_profile": "full",
                    "sampling_mode": "full",
                    "allowed_landing_places": '["obs_traces._AllSpans"]',
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
                for app_id, svc in ((APP, "probe-svc"), (JOIN_APP, "join-app-svc"))
            ],
            append=True,
        )
        region.load_rows(
            "silver_ref.capacity_pools",
            [
                {
                    "order_id": oid,
                    "pool_id": pid,
                    "runtime_pool_id": rpid,
                    "cloud_provider": "gcp",
                    "scope_key": "us-central1",
                    "model": MODEL,
                    "region": "us-central1",
                    "committed_units": 10.0,
                    "unit_rate": 1.0,
                    "renewal_type": "annual",
                    "supports_priority_paygo": True,
                    "emits_traffic_type": True,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
                for oid, pid, rpid in (
                    ("ord-probe-ok", "pool-probe-ok", "rpool-probe-ok"),
                    ("ord-probe-bad", JOIN_POOL, JOIN_RPOOL),
                )
            ],
            append=True,
        )
        region.load_rows(
            "silver_ref.capacity_allocations",
            [
                {
                    "allocation_id": aid,
                    "pool_id": pid,
                    "order_id": oid,
                    "runtime_pool_id": rpid,
                    "app_id": APP,
                    "business_unit": "retail",
                    "cost_center": "cc-probe",
                    "funded_units": 5.0,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
                for aid, pid, oid, rpid in (
                    ("alloc-probe-ok", "pool-probe-ok", "ord-probe-ok", "rpool-probe-ok"),
                    ("alloc-probe-bad", JOIN_POOL, "ord-probe-bad", JOIN_RPOOL),
                )
            ],
            append=True,
        )
        region.load_rows("silver_internal.workflow_events_app", _probe_events(), append=True)
        region.load_rows(
            "silver_internal.workflow_events_sor",
            [
                _closing_event("ev-probe-close-ok", "out-probe-ok", "tr-probe-ok", "succeeded"),
                _closing_event("ev-probe-close-join", JOIN_OUTCOME, "tr-probe-join-0", "succeeded"),
                _closing_event(
                    "ev-probe-close-join-app",
                    "out-probe-join-app",
                    "tr-probe-join-app",
                    "succeeded",
                ),
                _closing_event(
                    "ev-probe-close-status", "out-probe-status", "tr-probe-f00", _sentence("status")
                ),
            ],
            append=True,
        )
        region.load_rows("agent_eval_internal.eval_results", _probe_verdicts(), append=True)
        region.load_rows("silver_open.burst_metrics_1m", _probe_burst_rows(), append=True)
        region.load_rows("agent_eval.sme_labels", _probe_labels(), append=True)
        # Twice: the second run must find the rows of the first under their replaced identifiers.
        for _ in range(2):
            region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
            region.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
            )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        tables = {table: _hub_rows(hub, table) for table in HANDOFF_SCHEMA_TABLES}
        yield hub, tables


@pytest.mark.sql_runner
def test_no_hub_cell_holds_the_name_or_the_address(
    hub_after_probe: tuple[OfflineSqlRunner, HubTables],
) -> None:
    """After two staging runs and a transfer, no cell of any hub hand-off table holds the sentence."""
    _, tables = hub_after_probe
    runs = tables["gold_handoff_staging_runs"]
    assert [run["run_status"] for run in runs] == ["SUCCEEDED", "SUCCEEDED"]
    for table, rows in tables.items():
        dumped = json.dumps(rows, default=str)
        assert "Jane Roe" not in dumped and "jane.roe@example.com" not in dumped, table


@pytest.mark.sql_runner
@pytest.mark.parametrize(("table", "column"), sorted(PROBED))
def test_a_well_formed_value_arrives_and_a_sentence_only_as_its_digest(
    hub_after_probe: tuple[OfflineSqlRunner, HubTables], table: str, column: str
) -> None:
    """The path that carried the sentence feeds the column: its well-formed twin arrives unchanged."""
    _, tables = hub_after_probe
    well_formed, tag = PROBED[(table, column)]
    arrived = {row[column] for row in tables[table]}
    assert well_formed in arrived
    if tag is not None:
        assert _digest(_sentence(tag)) in arrived


@pytest.mark.sql_runner
def test_the_rules_are_exact_at_their_edges(
    hub_after_probe: tuple[OfflineSqlRunner, HubTables],
) -> None:
    """A name keeps single spaces, `/` and `@` up to 128 characters; an identifier is a short code or a digest."""
    _, tables = hub_after_probe
    spans = {row["span_id"]: row for row in tables["gold_handoff_open_waterfall"]}
    for idx, name in enumerate((*NAME_KEPT, *NAME_BLANKED)):
        arrived = spans[f"sp-probe-n{idx:02d}"]["agent_name"]
        assert arrived == (name if name in NAME_KEPT else None), repr(name)
    for idx, identifier in enumerate((*IDENTIFIER_KEPT, *IDENTIFIER_REPLACED)):
        arrived = spans[f"sp-probe-i{idx:02d}"]["session_id"]
        expected = identifier if identifier in IDENTIFIER_KEPT else _digest(identifier)
        assert arrived == expected, repr(identifier)


@pytest.mark.sql_runner
def test_an_outcome_whose_id_is_a_sentence_joins_at_the_hub_under_its_digest(
    hub_after_probe: tuple[OfflineSqlRunner, HubTables],
) -> None:
    """Every table carries the same digest, so the hub roll-up shows one outcome with its traces and cost."""
    hub, tables = hub_after_probe
    key = _digest(JOIN_OUTCOME)
    join_traces = ["tr-probe-join-0", "tr-probe-join-1"]

    slices = [row for row in tables["gold_handoff_outcomes"] if row["outcome_id"] == key]
    assert [(row["trace_count"], row["outcome_status"]) for row in slices] == [(2, "succeeded")]
    for table in ("gold_handoff_outcome_traces", "gold_handoff_trace_eval"):
        traces = sorted(row["trace_id"] for row in tables[table] if row["outcome_id"] == key)
        assert traces == join_traces, table
    waterfall = {
        row["trace_id"] for row in tables["gold_handoff_open_waterfall"] if row["outcome_id"] == key
    }
    assert waterfall == set(join_traces)
    assert tables["gold_handoff_tombstones"] == []

    rollup = [
        dict(row)
        for row in hub.query(
            f"SELECT * FROM `agent_eval.v_hub_outcome_rollup` WHERE outcome_id = '{key}'"  # noqa: S608
        ).rows
    ]
    assert len(rollup) == 1
    assert (rollup[0]["trace_count"], rollup[0]["outcome_trace_count"]) == (2, 2)
    assert rollup[0]["outcome_status"] == "succeeded"
    assert float(str(rollup[0]["measured_model_cost_usd"])) > 0


@pytest.mark.sql_runner
def test_nonconforming_app_and_pool_ids_digest_identically_across_all_handoff_tables(
    hub_after_probe: tuple[OfflineSqlRunner, HubTables],
) -> None:
    """A non-conforming app_id, pool_id, or runtime_pool_id digests identically across every hand-off table so Hub joins match."""
    hub, tables = hub_after_probe
    app_digest = _digest(JOIN_APP)
    pool_digest = _digest(JOIN_POOL)
    rpool_digest = _digest(JOIN_RPOOL)

    for table, col in (
        ("gold_handoff_app_registry", "app_id"),
        ("gold_handoff_app_registry", "apphub_application_id"),
        ("gold_handoff_bq_query_jobs", "apphub_application_id"),
        ("gold_handoff_eval_verdicts", "apphub_application_id"),
        ("gold_handoff_open_kpi", "apphub_application_id"),
        ("gold_handoff_open_kpi", "tenant"),
        ("gold_handoff_open_waterfall", "apphub_application_id"),
        ("gold_handoff_outcomes", "apphub_application_id"),
        ("gold_handoff_request_reconciliation", "apphub_application_id"),
        ("gold_handoff_sme_labels", "apphub_application_id"),
        ("gold_handoff_trace_eval", "apphub_application_id"),
        ("gold_handoff_workload_thresholds", "apphub_application_id"),
        ("gold_handoff_burst_metrics_1m", "trace_owner_app_id"),
        ("gold_handoff_nudge_events", "trace_owner_app_id"),
    ):
        vals = {row[col] for row in tables[table]}
        assert app_digest in vals, (table, col)
        assert JOIN_APP not in vals, (table, col)

    for table in ("gold_handoff_capacity_pools", "gold_handoff_capacity_allocations"):
        assert pool_digest in {row["pool_id"] for row in tables[table]}, table
        assert rpool_digest in {row["runtime_pool_id"] for row in tables[table]}, table
    assert rpool_digest in {
        row["runtime_pool_id"] for row in tables["gold_handoff_burst_metrics_1m"]
    }
    runs = tables["gold_handoff_staging_runs"]
    assert all(int(str(run["sanitized_value_count"])) > 0 for run in runs)
    hub_health = dict(hub.query("SELECT * FROM `agent_eval.v_hub_handoff_health`").rows[0])
    assert int(str(hub_health["last_sanitized_value_count"])) > 0
    assert int(str(hub_health["total_sanitized_values"])) >= int(
        str(hub_health["last_sanitized_value_count"])
    )
