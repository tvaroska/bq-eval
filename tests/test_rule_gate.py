"""Rule gate (`gold_trace_rule_gate`): the model allow-list as of the call, one turn per clause, pass flag against fail code."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, timedelta

import pytest

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.demo.bundles import (
    build_golden_4app_bundle,
    build_retail_2app_bundle,
    load_m2_live_bundle,
)
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner, populate_runner_from_spans
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import REPO_ROOT, SQL_DIR, make_sor_event
from tests.support import (
    WINDOW_FROM,
    WINDOW_TO,
    open_regional_runner,
    seed_region_workload,
    seed_shared_app_region,
)

APP = "gate-app"
FLASH = "gemini-3.8-flash"
ARGON = "gemini-4-argon"
GATE = "agent_eval.gold_trace_rule_gate"
GATE_FROM = "2026-11-21 10:00:00 UTC"
GATE_TO = "2026-11-21 12:00:00 UTC"
CLOCK = "2026-11-21T12:10:00+00:00"
CLOCK_A_YEAR_LATER = "2027-11-21T12:10:00+00:00"

FlagAndCode = tuple[bool, str | None]


def _span(  # noqa: PLR0913
    trace_id: str,
    span_id: str,
    start: str,
    *,
    parent: str | None = None,
    op: str = "generate_content",
    model: str = FLASH,
    failed: bool = False,
    attrs: Mapping[str, object] | None = None,
) -> dict[str, object]:
    span_attrs: dict[str, object] = {
        "gen_ai.operation.name": op,
        "gen_ai.request.model": model,
        "gen_ai.input.messages": [{"role": "user", "text": "q"}],
        "gen_ai.output.messages": [{"role": "assistant", "text": "a"}],
    }
    if op == "generate_content":
        span_attrs["gen_ai.usage.input_tokens"] = 1_000
        span_attrs["gen_ai.usage.output_tokens"] = 100
    span_attrs.update(attrs or {})
    resource_attrs = {
        "service.name": f"{APP}-svc",
        "deployment.environment.name": "prod",
        "apphub.application.id": APP,
    }
    return {
        "trace_id": trace_id,
        "span_id": span_id,
        "parent_span_id": parent,
        "name": op,
        "kind": 1,
        "start_time": start,
        "end_time": start,
        "receive_time": start,
        "status": {"code": 2 if failed else 1, "message": "err" if failed else ""},
        "trace_state": "",
        "attributes": json.dumps(span_attrs),
        "resource": {"attributes": json.dumps(resource_attrs)},
        "instrumentation_scope": {"name": "bq_eval.test", "version": "1.0"},
        "events": [],
        "links": [],
    }


def _open_runner_with_registered_app() -> OfflineSqlRunner:
    runner = open_silver_gold_runner(
        RunnerConfig(
            current_date_utc=CLOCK[:10], current_timestamp_utc=CLOCK, default_dataset="agent_eval"
        )
    )
    runner.load_rows(
        "silver_ref.app_registry",
        [
            {
                "app_id": APP,
                "service_name": f"{APP}-svc",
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
            {"principal_email": "runner@example.invalid", "business_unit": unit, "tenant_id": "*"}
            for unit in ("retail", "__unowned__")
        ],
        append=True,
    )
    return runner


def _rule(  # noqa: PLR0913
    model: str,
    *,
    effective_from: str = "2026-01-01T00:00:00+00:00",
    effective_to: str | None = None,
    eol_date: str | None = None,
    is_allowed: bool = True,
    invokable_status: str = "active",
) -> dict[str, object]:
    return {
        "provider": "google",
        "model": model,
        "region": "*",
        "environment": "*",
        "business_unit": "*",
        "risk_tier": "*",
        "app_id": "*",
        "is_allowed": is_allowed,
        "invokable_status": invokable_status,
        "zdr_allowed": True,
        "lifecycle_tier": "long_term_ga",
        "eol_date": eol_date,
        "deprecation_notice_days": 90,
        "migration_target_model": None,
        "min_cache_tokens": 2048,
        "effective_from": effective_from,
        "effective_to": effective_to,
    }


def _flag_and_code(
    runner: OfflineSqlRunner, start: str, end: str, *, gate: str = GATE
) -> dict[str, FlagAndCode]:
    """`core_rule0_pass` and `core_rule0_fail_code` of every turn the gate returns for the window."""
    rows = runner.query(
        "SELECT trace_id, core_rule0_pass, core_rule0_fail_code "  # noqa: S608
        f"FROM `{gate}`(TIMESTAMP '{start}', TIMESTAMP '{end}')"
    ).rows
    return {
        str(row["trace_id"]): (
            bool(row["core_rule0_pass"]),
            None if row["core_rule0_fail_code"] is None else str(row["core_rule0_fail_code"]),
        )
        for row in rows
    }


FLASH_AT_1030 = "tr-flash-1030"
FLASH_AT_1130 = "tr-flash-1130"
ARGON_AT_1130 = "tr-argon-1130"
PASSED: FlagAndCode = (True, None)
DENIED: FlagAndCode = (False, "MODEL_DENY")


@pytest.fixture(scope="module")
def allowlist_runner() -> Iterator[OfflineSqlRunner]:
    """Three one-call turns: flash at 10:30, flash at 11:30, argon at 11:30. Each test loads its own rules."""
    with _open_runner_with_registered_app() as runner:
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                _span(FLASH_AT_1030, "sp-flash-1030", "2026-11-21T10:30:00+00:00"),
                _span(FLASH_AT_1130, "sp-flash-1130", "2026-11-21T11:30:00+00:00"),
                _span(ARGON_AT_1130, "sp-argon-1130", "2026-11-21T11:30:00+00:00", model=ARGON),
            ],
            append=False,
        )
        yield runner


def _gate_rows(
    runner: OfflineSqlRunner,
    rules: list[dict[str, object]],
    *,
    clock: str = CLOCK,
    until: str = GATE_TO,
) -> dict[str, dict[str, object]]:
    runner.load_rows("silver_ref.allowed_models", rules, append=False)
    runner.set_current_timestamp(clock)
    rows = runner.query(
        f"SELECT * FROM `{GATE}`(TIMESTAMP '{GATE_FROM}', TIMESTAMP '{until}')"  # noqa: S608
    ).rows
    return {str(row["trace_id"]): dict(row) for row in rows}


def _results(rows: dict[str, dict[str, object]]) -> dict[str, FlagAndCode]:
    return {
        trace_id: (
            bool(row["rule0_pass"]),
            None if row["rule0_fail_reason"] is None else str(row["rule0_fail_reason"]),
        )
        for trace_id, row in rows.items()
    }


@pytest.mark.sql_runner
def test_same_window_gives_the_same_rows_a_year_later(allowlist_runner: OfflineSqlRunner) -> None:
    """Past the model's end of life, and after the rules moved on, the window still evaluates to the same rows."""
    rules_at_the_time = [_rule(FLASH, eol_date="2027-03-01")]
    first = _gate_rows(allowlist_runner, rules_at_the_time)
    assert _results(first) == {
        FLASH_AT_1030: PASSED,
        FLASH_AT_1130: PASSED,
        ARGON_AT_1130: DENIED,
    }

    assert _gate_rows(allowlist_runner, rules_at_the_time, clock=CLOCK_A_YEAR_LATER) == first

    rules_a_year_later = [
        _rule(FLASH, eol_date="2027-03-01", effective_to="2027-03-01T00:00:00+00:00"),
        _rule(
            FLASH,
            effective_from="2027-03-01T00:00:00+00:00",
            is_allowed=False,
            invokable_status="drain",
        ),
        _rule(ARGON, effective_from="2027-01-01T00:00:00+00:00"),
    ]
    assert _gate_rows(allowlist_runner, rules_a_year_later, clock=CLOCK_A_YEAR_LATER) == first


@pytest.mark.sql_runner
def test_rule_that_ended_before_the_call_does_not_apply(allowlist_runner: OfflineSqlRunner) -> None:
    """Under an open argon rule, a flash rule closed at 11:00 covers the 10:30 call only; a lone ended rule denies nothing."""
    closed_at_eleven = _gate_rows(
        allowlist_runner,
        [_rule(ARGON), _rule(FLASH, effective_to="2026-11-21T11:00:00+00:00")],
    )
    assert _results(closed_at_eleven) == {
        FLASH_AT_1030: PASSED,
        FLASH_AT_1130: DENIED,
        ARGON_AT_1130: PASSED,
    }

    only_rule_ended = _gate_rows(
        allowlist_runner, [_rule(FLASH, effective_to="2026-11-21T10:00:00+00:00")]
    )
    assert _results(only_rule_ended) == dict.fromkeys(
        (FLASH_AT_1030, FLASH_AT_1130, ARGON_AT_1130), PASSED
    )


@pytest.mark.sql_runner
def test_rule_that_starts_after_the_call_does_not_apply(allowlist_runner: OfflineSqlRunner) -> None:
    """Under an open argon rule, a flash rule opened at 11:00 covers the 11:30 call and not the 10:30 call."""
    rows = _gate_rows(
        allowlist_runner,
        [_rule(ARGON), _rule(FLASH, effective_from="2026-11-21T11:00:00+00:00")],
    )
    assert _results(rows) == {
        FLASH_AT_1030: DENIED,
        FLASH_AT_1130: PASSED,
        ARGON_AT_1130: PASSED,
    }


@pytest.mark.sql_runner
def test_call_before_the_first_rule_passes_whatever_the_window(
    allowlist_runner: OfflineSqlRunner,
) -> None:
    """Before the first rule no list exists: the 10:30 call gives the same passing row in a short and a long window."""
    first_rule_at_eleven = [_rule(FLASH, effective_from="2026-11-21T11:00:00+00:00")]
    short_window = _gate_rows(
        allowlist_runner, first_rule_at_eleven, until="2026-11-21 10:45:00 UTC"
    )
    long_window = _gate_rows(allowlist_runner, first_rule_at_eleven)
    assert _results(short_window) == {FLASH_AT_1030: PASSED}
    assert _results(long_window) == {
        FLASH_AT_1030: PASSED,
        FLASH_AT_1130: PASSED,
        ARGON_AT_1130: DENIED,
    }
    assert long_window[FLASH_AT_1030] == short_window[FLASH_AT_1030]


@pytest.mark.sql_runner
def test_call_in_a_gap_between_rule_periods_is_still_under_the_list(
    allowlist_runner: OfflineSqlRunner,
) -> None:
    """A list counts as existing from the first rule's start to the last rule's end, gaps included."""
    rows = _gate_rows(
        allowlist_runner,
        [
            _rule(FLASH, effective_to="2026-11-21T10:15:00+00:00"),
            _rule(FLASH, effective_from="2026-11-21T11:00:00+00:00"),
        ],
    )
    assert _results(rows) == {
        FLASH_AT_1030: DENIED,
        FLASH_AT_1130: PASSED,
        ARGON_AT_1130: DENIED,
    }


@pytest.mark.sql_runner
@pytest.mark.parametrize("clock", [CLOCK, CLOCK_A_YEAR_LATER])
def test_model_past_end_of_life_at_the_call_is_denied(
    allowlist_runner: OfflineSqlRunner, clock: str
) -> None:
    """End of life is counted against the day of the call, the last allowed day included, under any clock."""
    rows = _gate_rows(
        allowlist_runner,
        [_rule(FLASH, eol_date="2026-11-20"), _rule(ARGON, eol_date="2026-11-21")],
        clock=clock,
    )
    assert _results(rows) == {
        FLASH_AT_1030: DENIED,
        FLASH_AT_1130: DENIED,
        ARGON_AT_1130: PASSED,
    }


@pytest.mark.sql_runner
def test_newer_deny_overrides_older_open_allow_and_same_timestamp_tie_fails_closed(
    allowlist_runner: OfflineSqlRunner,
) -> None:
    """Newest rule wins on the same scope, and DENY beats ALLOW on an exact same-timestamp tie."""
    newer_deny = _gate_rows(
        allowlist_runner,
        [
            _rule(FLASH, effective_from="2026-01-01T00:00:00+00:00", is_allowed=True),
            _rule(FLASH, effective_from="2026-11-21T11:00:00+00:00", is_allowed=False),
            _rule(ARGON, effective_from="2026-01-01T00:00:00+00:00", is_allowed=True),
        ],
    )
    assert _results(newer_deny) == {
        FLASH_AT_1030: PASSED,
        FLASH_AT_1130: DENIED,
        ARGON_AT_1130: PASSED,
    }

    same_ts_tie = _gate_rows(
        allowlist_runner,
        [
            _rule(FLASH, effective_from="2026-01-01T00:00:00+00:00", is_allowed=True),
            _rule(FLASH, effective_from="2026-01-01T00:00:00+00:00", is_allowed=False),
            _rule(ARGON, effective_from="2026-01-01T00:00:00+00:00", is_allowed=True),
        ],
    )
    assert _results(same_ts_tie) == {
        FLASH_AT_1030: DENIED,
        FLASH_AT_1130: DENIED,
        ARGON_AT_1130: PASSED,
    }


ROOT_AT = "2026-11-21T11:00:00+00:00"
CALL_AT = "2026-11-21T11:00:01+00:00"
TOOL_AT = "2026-11-21T11:00:02+00:00"
MISSING_PARENT = "sp-never-arrived"
CLEAN = "tr-clean"


def _turn(
    trace_id: str,
    *more: dict[str, object],
    root_failed: bool = False,
    root_attrs: Mapping[str, object] | None = None,
    call_model: str = FLASH,
    call_attrs: Mapping[str, object] | None = None,
) -> list[dict[str, object]]:
    root = f"{trace_id}-root"
    return [
        _span(trace_id, root, ROOT_AT, op="invoke_agent", failed=root_failed, attrs=root_attrs),
        _span(
            trace_id, f"{trace_id}-call", CALL_AT, parent=root, model=call_model, attrs=call_attrs
        ),
        *more,
    ]


def _tool(  # noqa: PLR0913
    trace_id: str,
    number: int = 1,
    *,
    name: str = "lookup_order",
    parent: str | None = None,
    failed: bool = False,
    attrs: Mapping[str, object] | None = None,
) -> dict[str, object]:
    return _span(
        trace_id,
        f"{trace_id}-tool-{number}",
        TOOL_AT,
        parent=parent or f"{trace_id}-root",
        op="execute_tool",
        failed=failed,
        attrs={
            "gen_ai.tool.name": name,
            "gen_ai.tool.call.arguments": '{"id":"1"}',
            "gen_ai.tool.call.result": '{"ok":true}',
            **(attrs or {}),
        },
    )


def _without_source_class(span: dict[str, object]) -> dict[str, object]:
    """The span as a writer without scope name and kind leaves it: Silver gives it no source class, so it is no root."""
    return {**span, "kind": None, "instrumentation_scope": {"name": None, "version": None}}


# One turn per fail code, in the order of the gate's code list; each breaks the clause of its code and no other.
BROKEN_TURNS: dict[str, Callable[[str], list[dict[str, object]]]] = {
    "NO_ROOT": lambda t: [_without_source_class(_span(t, f"{t}-call", CALL_AT))],
    "ROOT_ERR": lambda t: _turn(t, root_failed=True),
    "APP_FAIL": lambda t: _turn(t, root_attrs={"bq_eval.app_failed": True}),
    "MODEL_ERR": lambda t: _turn(
        t, call_attrs={"http.response.status_code": 500, "error.type": "500"}
    ),
    "ORPHAN_ACT": lambda t: _turn(t, _tool(t, parent=MISSING_PARENT)),
    "TOOL_ERR": lambda t: _turn(t, _tool(t, failed=True)),
    "TOOL_CAP": lambda t: _turn(
        t,
        *(
            _tool(t, n, attrs={"gen_ai.tool.call.arguments": json.dumps({"id": n})})
            for n in range(9)
        ),
    ),
    "TOOL_LOOP": lambda t: _turn(t, _tool(t, 1), _tool(t, 2)),
    "EMPTY_RAG": lambda t: _turn(
        t, _tool(t, attrs={"gen_ai.tool.call.result": "[]", "bq_eval.acl_dropped_count": 2})
    ),
    "SANDBOX_ERR": lambda t: _turn(
        t, _tool(t, name="run_code", attrs={"bq_eval.sandbox.status": "timeout"})
    ),
    "UNAUTH_WRITE": lambda t: _turn(
        t, _tool(t, name="post_payment", attrs={"bq_eval.action_id": "act-unapproved"})
    ),
    "ORPHAN_COMMIT": lambda t: _turn(t),
    "MODEL_DENY": lambda t: _turn(t, call_model=ARGON),
    "UNREG_SKILL": lambda t: _turn(t, root_attrs={"gen_ai.skill.name": "unlisted-skill"}),
    "UNREG_TOOL": lambda t: _turn(t, _tool(t, name="unlisted_tool")),
    "BLOCK_DRIFT": lambda t: _turn(
        t,
        root_attrs={
            "gen_ai.skill.name": "pinned-skill",
            "bq_eval.protected_block_sha256": "b" * 64,
        },
    ),
    "SKILL_PIN": lambda t: _turn(
        t,
        root_attrs={
            "gen_ai.skill.name": "pinned-skill",
            "bq_eval.protected_block_sha256": "a" * 64,
            "bq_eval.skill_sha256": "d" * 64,
        },
    ),
}


def _trace_of(code: str) -> str:
    return f"tr-{code.lower().replace('_', '-')}"


@pytest.fixture(scope="module")
def clause_results() -> dict[str, FlagAndCode]:
    """Pass flag and fail code of one clean turn and of one turn per fail code, from one evaluation."""
    registered = "2026-01-01T00:00:00+00:00"
    tool_flags = (
        "writes_state",
        "modifies_workspace",
        "executes_code",
        "sends_external_reply",
        "returns_pii",
        "creates_ticket",
    )
    tools = {"lookup_order": None, "run_code": "executes_code", "post_payment": "writes_state"}
    with _open_runner_with_registered_app() as runner:
        runner.load_rows(
            "silver_ref.tools",
            [
                {
                    "app_id": APP,
                    "tool_name": tool_name,
                    **{flag: flag == set_flag for flag in tool_flags},
                    "effective_from": registered,
                    "effective_to": None,
                }
                for tool_name, set_flag in tools.items()
            ],
            append=True,
        )
        runner.load_rows(
            "silver_ref.skill_registry",
            [
                {
                    "app_id": APP,
                    "skill_name": "pinned-skill",
                    "skill_version": "1",
                    "skill_sha256": "c" * 64,
                    "protected_block_sha256": "a" * 64,
                    "effective_from": registered,
                    "effective_to": None,
                }
            ],
            append=True,
        )
        runner.load_rows("silver_ref.allowed_models", [_rule(FLASH)], append=False)
        runner.load_rows(
            "silver_internal.workflow_events_sor",
            [
                make_sor_event(
                    "ev-commit-without-tool-call",
                    "action.committed",
                    "act-without-tool-call",
                    trace_id=_trace_of("ORPHAN_COMMIT"),
                    event_time=TOOL_AT,
                )
            ],
            append=True,
        )
        runner.load_rows(
            "obs_traces._AllSpans",
            [
                *_turn(CLEAN, _tool(CLEAN)),
                *(span for code, build in BROKEN_TURNS.items() for span in build(_trace_of(code))),
            ],
            append=False,
        )
        return _flag_and_code(runner, GATE_FROM, GATE_TO)


@pytest.mark.sql_runner
def test_clean_turn_passes_without_a_fail_code(clause_results: dict[str, FlagAndCode]) -> None:
    """A registered application's turn with one model call and one registered read-only tool call passes."""
    assert clause_results[CLEAN] == (True, None)


@pytest.mark.sql_runner
@pytest.mark.parametrize("code", list(BROKEN_TURNS))
def test_turn_breaking_one_clause_fails_with_its_code(
    clause_results: dict[str, FlagAndCode], code: str
) -> None:
    """The turn built to break one clause fails the gate and reports that clause's code."""
    assert clause_results[_trace_of(code)] == (False, code)


@pytest.mark.unit
def test_every_fail_code_of_the_gate_has_a_turn_in_this_file() -> None:
    """The gate's fail codes, in the order that decides which one a turn reports, are the codes tested here."""
    gate_sql = (SQL_DIR / "gold" / "regional" / "eval_gates.sql").read_text(encoding="utf-8")
    code_list = gate_sql.split("AS core_rule0_fail_code")[0].rsplit("CASE", 1)[1]
    assert re.findall(r"THEN '([A-Z0-9_]+)'", code_list) == list(BROKEN_TURNS)


def _silver_manifest_results() -> dict[str, FlagAndCode]:
    auditor = "manifest-auditor@example.invalid"
    config = RunnerConfig(
        current_date_utc="2026-11-26",
        current_timestamp_utc="2026-11-26T18:00:00+00:00",
        default_dataset="agent_eval",
        session_user=auditor,
    )
    with open_silver_gold_runner(config) as runner:
        runner.load_silver_manifest(
            REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json",
            schema_dir=SQL_DIR / "silver" / "schema",
        )
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {"principal_email": auditor, "business_unit": unit, "tenant_id": "*"}
                for unit in ("retail", "wealth", "operations", "platform", "__unowned__")
            ],
            append=True,
        )
        return _flag_and_code(runner, "2026-11-01 00:00:00 UTC", "2026-11-30 00:00:00 UTC")


def _corpus_results(spans: Sequence[OTelGenAISpanRecord]) -> dict[str, FlagAndCode]:
    start = min(span.start_time for span in spans).astimezone(UTC) - timedelta(hours=1)
    now = max(span.end_time for span in spans).astimezone(UTC) + timedelta(minutes=10)
    config = RunnerConfig(
        current_date_utc=now.strftime("%Y-%m-%d"),
        current_timestamp_utc=now.isoformat(),
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(config) as runner:
        populate_runner_from_spans(runner, spans)
        return _flag_and_code(
            runner, start.strftime("%Y-%m-%d %H:%M:%S UTC"), now.strftime("%Y-%m-%d %H:%M:%S UTC")
        )


def _two_region_results() -> dict[str, FlagAndCode]:
    gate = f"test-proj.{GATE}"
    with (
        open_regional_runner(source_region="us-central1") as us_region,
        open_regional_runner(source_region="europe-west1") as eu_region,
    ):
        seed_shared_app_region(
            us_region,
            tag="us",
            input_tokens=4_000,
            bq_cost_usd=0.03,
            funded_gsus=20.0,
            pool_id="pool-us",
            model_eol="2027-01-15",
        )
        seed_shared_app_region(
            eu_region,
            tag="eu",
            input_tokens=16_000,
            bq_cost_usd=0.11,
            funded_gsus=55.0,
            pool_id="pool-eu",
            model_eol="2027-06-30",
        )
        seed_region_workload(
            eu_region, prefix="euw", app_id="second-app", business_unit="retail", bq_cost_usd=0.07
        )
        us_results = _flag_and_code(us_region, WINDOW_FROM, WINDOW_TO, gate=gate)
        eu_results = _flag_and_code(eu_region, WINDOW_FROM, WINDOW_TO, gate=gate)
    return {f"us:{trace}": result for trace, result in us_results.items()} | {
        f"eu:{trace}": result for trace, result in eu_results.items()
    }


FIXTURE_SETS: dict[str, Callable[[], dict[str, FlagAndCode]]] = {
    "silver-manifest": _silver_manifest_results,
    "golden-4app": lambda: _corpus_results(build_golden_4app_bundle().spans),
    "retail-2app": lambda: _corpus_results(build_retail_2app_bundle().spans),
    "two-region-seed": _two_region_results,
    "m2-live": lambda: _corpus_results(load_m2_live_bundle().spans),
}


@pytest.mark.parametrize(
    "fixture_set",
    [
        pytest.param(name, marks=pytest.mark.slow if name == "m2-live" else pytest.mark.sql_runner)
        for name in FIXTURE_SETS
    ],
)
def test_pass_flag_is_true_exactly_when_the_fail_code_is_null(fixture_set: str) -> None:
    """On every turn of a fixture set the repository ships, the pass flag and the fail code say the same."""
    results = FIXTURE_SETS[fixture_set]()
    assert results, fixture_set
    disagreeing = {
        trace: result for trace, result in results.items() if result[0] != (result[1] is None)
    }
    assert disagreeing == {}
