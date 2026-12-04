"""Text-free guard: a string a writer sends reaches open Silver data and the hub only as a short code."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.support import (
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
    seed_shared_app_region,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
SILVER_SQL_DIR = REPO_ROOT / "sql" / "silver"
SCHEMA_DIR = SILVER_SQL_DIR / "schema"
HANDOFF_SCHEMA_DIR = REPO_ROOT / "sql" / "gold" / "schema"
MANIFEST_PATH = REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json"
ADMIN_USER = "test-admin@example.invalid"

FREE_TEXT = (
    "Customer Jane Roe (jane.roe@example.com) said the mortgage quote of 412,000 USD was wrong"
)
CODE_PATTERN = "r'[^A-Za-z0-9_.:-]'"
CODE_MAX_CHARS = 64

# Open object -> guarded column -> a value Gold or a reader relies on.
GUARDED: dict[str, dict[str, str]] = {
    "events_open": {
        "linked_outcome_id": "out-guard-target-1",
        "outcome_status": "succeeded",
        "state_transition_to": "Answer",
        "nudge_id": "nudge-guard-1",
        "control_id": "dlp-acct-mask",
        "control_layer": "model_armor",
        "control_action": "redact",
        "feedback_reason": "incomplete_citation",
    },
    "outcomes_open": {
        "outcome_status": "succeeded",
        "outcome_owner": "payments-agent",
        "outcome_parent_id": "out-guard-parent-1",
    },
}
GUARDED_SQL_FILE = {"events_open": "events.sql", "outcomes_open": "outcomes.sql"}
TYPED_EVENT_COLUMNS = {"nudge_id", "control_id", "control_layer", "control_action"}
EVENT_TYPE_FOR = {
    "linked_outcome_id": "outcome.linked",
    "outcome_status": "outcome.closed",
    "state_transition_to": "state.transition",
    "nudge_id": "feedback.thumbs_up",
    "feedback_reason": "feedback.thumbs_down",
}

BOUNDARY_KEPT = (
    "a",
    "RL-1",
    "outcome.closed",
    "span:0af7651916cd43dd8448eb211c80319c:b7ad6b7169203331",
    "x" * CODE_MAX_CHARS,
    "",
)
BOUNDARY_BLANKED = (
    "x" * (CODE_MAX_CHARS + 1),
    "two words",
    "jane.roe@example.com",
    "helpful\n",
    "tab\tseparated",
    "caf\u00e9",
    "https://example.com/a",
    "a,b",
    "(note)",
    "a+b=c",
    "quote'd",
)

_SILVER_FROM = "TIMESTAMP '2026-11-27 00:00:00 UTC'"
_SILVER_TO = "TIMESTAMP '2026-11-28 00:00:00 UTC'"


def _event(event_id: str, event_type: str, **fields: str) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_time": "2026-11-27 10:00:00 UTC",
        "event_type": event_type,
        "source_system": "guard-test",
        **fields,
    }


def _guard_events() -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for column, code in GUARDED["events_open"].items():
        for kind, value in (("code", code), ("text", FREE_TEXT)):
            fields = {"outcome_id": f"out-guard-ev-{column}-{kind}"}
            if column in TYPED_EVENT_COLUMNS:
                fields[column] = value
            else:
                fields["payload_json"] = json.dumps({column: value})
            rows.append(
                _event(
                    f"ev-guard-{column}-{kind}",
                    EVENT_TYPE_FOR.get(column, "guardrail.intervention"),
                    **fields,
                )
            )
    for column, code in GUARDED["outcomes_open"].items():
        for kind, value in (("code", code), ("text", FREE_TEXT)):
            rows.append(
                _event(
                    f"ev-guard-out-{column}-{kind}",
                    "outcome.closed",
                    outcome_id=f"out-guard-{column}-{kind}",
                    payload_json=json.dumps({column: value}),
                )
            )
    for idx, value in enumerate((*BOUNDARY_KEPT, *BOUNDARY_BLANKED)):
        rows.append(
            _event(
                f"ev-guard-bound-{idx:02d}",
                "feedback.thumbs_down",
                nudge_id=f"nudge-guard-{idx:02d}",
                payload_json=json.dumps({"feedback_reason": value}),
            )
        )
    return rows


@pytest.fixture(scope="module")
def silver() -> Iterator[OfflineSqlRunner]:
    """One Silver runner with every guard case loaded before the first read."""
    runner = OfflineSqlRunner(
        RunnerConfig(
            current_date_utc="2026-11-28",
            current_timestamp_utc="2026-11-28 12:00:00 UTC",
            session_user=ADMIN_USER,
        )
    )
    runner.load_silver_manifest(MANIFEST_PATH, schema_dir=SCHEMA_DIR)
    runner.load_rows(
        "silver_internal.unit_entitlements",
        [
            {"principal_email": ADMIN_USER, "business_unit": bu, "tenant_id": "*"}
            for bu in ("operations", "retail", "platform", "wealth", "__unowned__")
        ],
        append=True,
    )
    runner.load_rows("silver_internal.workflow_events_app", _guard_events(), append=True)
    for fname in (
        "jcs.sql",
        "spans.sql",
        "tool_calls.sql",
        "events_landed.sql",
        "events.sql",
        "outcome_links.sql",
        "trace_aux.sql",
        "traces.sql",
        "outcomes.sql",
    ):
        runner.register_silver_file(SILVER_SQL_DIR / fname)
    with runner:
        yield runner


def _rows_by(runner: OfflineSqlRunner, relation: str, key: str) -> dict[str, dict[str, Any]]:
    res = runner.query(
        f"SELECT * FROM `showcase-project.{relation}`({_SILVER_FROM}, {_SILVER_TO})"  # noqa: S608
    )
    return {str(r[key]): dict(r) for r in res.rows}


@pytest.mark.sql_runner
@pytest.mark.parametrize("column", sorted(GUARDED["events_open"]))
def test_events_open_keeps_a_code_and_blanks_free_text(
    silver: OfflineSqlRunner, column: str
) -> None:
    """Each guarded `events_open` string passes a valid code and blanks free text; `events` keeps it."""
    open_rows = _rows_by(silver, "silver_open.events_open", "event_id")
    restricted = _rows_by(silver, "silver_restricted.events", "event_id")

    kept = open_rows[f"ev-guard-{column}-code"]
    assert kept[column] == GUARDED["events_open"][column]
    assert kept["blanked_text_count"] == 0

    blanked = open_rows[f"ev-guard-{column}-text"]
    assert blanked[column] is None
    assert blanked["blanked_text_count"] == 1
    assert FREE_TEXT not in json.dumps(blanked, default=str)
    kept_whole = restricted[f"ev-guard-{column}-text"]
    assert (kept_whole[column], kept_whole["blanked_text_count"]) == (FREE_TEXT, 1)


@pytest.mark.sql_runner
@pytest.mark.parametrize("column", sorted(GUARDED["outcomes_open"]))
def test_outcomes_open_keeps_a_code_and_blanks_free_text(
    silver: OfflineSqlRunner, column: str
) -> None:
    """Each guarded `outcomes_open` string passes a valid code and blanks free text; `outcomes` keeps it."""
    open_rows = _rows_by(silver, "silver_open.outcomes_open", "outcome_id")
    restricted = _rows_by(silver, "silver_restricted.outcomes", "outcome_id")

    kept = open_rows[f"out-guard-{column}-code"]
    assert kept[column] == GUARDED["outcomes_open"][column]
    assert kept["blanked_text_count"] == 0

    blanked = open_rows[f"out-guard-{column}-text"]
    assert blanked[column] is None
    assert blanked["blanked_text_count"] == 1
    assert FREE_TEXT not in json.dumps(blanked, default=str)
    kept_whole = restricted[f"out-guard-{column}-text"]
    assert (kept_whole[column], kept_whole["blanked_text_count"]) == (FREE_TEXT, 1)


@pytest.mark.sql_runner
def test_outcome_links_drops_a_free_text_target(silver: OfflineSqlRunner) -> None:
    """`outcome_links` keeps a link to a valid outcome id and has no row for a free-text target."""
    res = silver.query(
        f"SELECT * FROM `showcase-project.silver_open.outcome_links`({_SILVER_FROM}, {_SILVER_TO})"  # noqa: S608
    )
    links = {(str(r["primary_outcome_id"]), str(r["linked_outcome_id"])) for r in res.rows}
    assert ("out-guard-ev-linked_outcome_id-code", "out-guard-target-1") in links
    assert not [pair for pair in links if pair[0] == "out-guard-ev-linked_outcome_id-text"]
    assert FREE_TEXT not in json.dumps(sorted(links))


@pytest.mark.sql_runner
def test_short_code_rule_boundaries(silver: OfflineSqlRunner) -> None:
    """The rule is exact at its edges: 64 characters pass, 65 do not; whitespace, `@` and non-ASCII do not."""
    open_rows = _rows_by(silver, "silver_open.events_open", "event_id")
    values = (*BOUNDARY_KEPT, *BOUNDARY_BLANKED)
    for idx, value in enumerate(values):
        row = open_rows[f"ev-guard-bound-{idx:02d}"]
        if value in BOUNDARY_KEPT:
            assert (row["feedback_reason"], row["blanked_text_count"]) == (value, 0), repr(value)
        else:
            assert (row["feedback_reason"], row["blanked_text_count"]) == (None, 1), repr(value)

    counted = silver.query(
        f"""
        SELECT SUM(blanked_text_count) AS blanked
        FROM `showcase-project.silver_open.events_open`({_SILVER_FROM}, {_SILVER_TO})
        WHERE STARTS_WITH(event_id, 'ev-guard-bound-')
        """  # noqa: S608
    )
    assert counted.rows[0]["blanked"] == len(BOUNDARY_BLANKED)


@pytest.mark.unit
def test_one_pattern_and_one_cap_guard_every_declared_column() -> None:
    """Every guard in Silver SQL uses the one pattern and cap; each flag is counted once and applied in the open twin."""
    guard_re = re.compile(
        r"REGEXP_CONTAINS\(\w+\.(\w+), (r'[^']*')\) OR LENGTH\(\w+\.(\w+)\) > (\d+) AS bad_(\w+)"
    )
    for obj, columns in GUARDED.items():
        sql = (SILVER_SQL_DIR / GUARDED_SQL_FILE[obj]).read_text(encoding="utf-8")
        open_body = sql.split(f".{obj}`(", 1)[1].split("\n);", 1)[0]
        found = guard_re.findall(sql)
        assert sorted(m[0] for m in found) == sorted(columns), obj
        for col, pattern, len_col, cap, flag in found:
            assert (pattern, int(cap), len_col, flag) == (CODE_PATTERN, CODE_MAX_CHARS, col, col)
            assert f"IF(bad_{col}, NULL, {col}) AS {col}" in open_body
            assert len(re.findall(rf"\b{col}\b", open_body)) == 2, (obj, col)
            assert len(re.findall(rf"IF\((?:\w+\.)?bad_{col}, 1, 0\)", sql)) == 1, (obj, col)

    links_sql = (SILVER_SQL_DIR / "outcome_links.sql").read_text(encoding="utf-8")
    links_body = links_sql.split(".outcome_links`(", 1)[1]
    assert f"AND NOT REGEXP_CONTAINS(linked_outcome_id, {CODE_PATTERN})" in links_body
    assert f"AND LENGTH(linked_outcome_id) <= {CODE_MAX_CHARS}" in links_body

    negated_classes: set[str] = set()
    for path in sorted(SILVER_SQL_DIR.rglob("*.sql")):
        negated_classes |= set(re.findall(r"r'\[\^[^']*'", path.read_text(encoding="utf-8")))
    assert negated_classes == {CODE_PATTERN}


@pytest.mark.unit
def test_schemas_declare_the_guard_on_both_twins() -> None:
    """Both twins carry the count; the open schema says which columns the guard can blank."""
    for obj, columns in GUARDED.items():
        for name in (obj, obj.removesuffix("_open")):
            cols = {
                c["name"]: c
                for c in json.loads((SCHEMA_DIR / f"{name}.json").read_text(encoding="utf-8"))
            }
            count = cols["blanked_text_count"]
            assert (count["type"], count["mode"]) == ("INT64", "REQUIRED")
            for col in columns:
                assert col in count["description"], (name, col)
                if name == obj:
                    assert "NULL when not a short code" in cols[col]["description"], (name, col)


def _rows(runner: OfflineSqlRunner, sql: str) -> list[dict[str, Any]]:
    return [dict(r) for r in runner.query(sql).rows]


def _feedback_event(event_id: str, nudge_id: str, reason: str) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_time": "2026-11-25T10:04:30+00:00",
        "event_type": "feedback.thumbs_down",
        "source_system": "ui",
        "outcome_id": "out-shared-0",
        "trace_id": "tr-us-ok-00",
        "nudge_id": nudge_id,
        "payload_json": json.dumps({"feedback_reason": reason}),
    }


@contextmanager
def _transferred(
    events: list[dict[str, Any]],
) -> Iterator[tuple[OfflineSqlRunner, OfflineSqlRunner]]:
    """Seed one region, add `events` to the application event table, stage, and transfer to an empty hub."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        seed_shared_app_region(
            region,
            tag="us",
            input_tokens=4_000,
            bq_cost_usd=0.03,
            funded_gsus=20.0,
            pool_id="pool-us",
            model_eol="2027-01-15",
        )
        region.load_rows("silver_internal.workflow_events_app", events, append=True)
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        yield region, hub


def _assert_no_handoff_table_holds_the_sentence(hub: OfflineSqlRunner) -> None:
    for schema_path in sorted(HANDOFF_SCHEMA_DIR.glob("gold_handoff_*.json")):
        table_rows = _rows(hub, f"SELECT * FROM `agent_eval_handoff.{schema_path.stem}`")  # noqa: S608
        dumped = json.dumps(table_rows, default=str)
        assert "Jane Roe" not in dumped and "jane.roe@example.com" not in dumped, schema_path.stem


_WINDOW = f"TIMESTAMP '{WINDOW_FROM}', TIMESTAMP '{WINDOW_TO}'"


@pytest.mark.sql_runner
def test_free_text_feedback_stays_in_the_region() -> None:
    """A feedback sentence is blanked in open events and never reaches the hub; valid codes arrive unchanged."""
    sent = {
        "ev-nudge-freetext-1": ("nudge-freetext-1", FREE_TEXT),
        "ev-nudge-code-1": ("nudge-code-1", "incomplete_citation"),
        "ev-nudge-code-2": ("nudge-code-2", "helpful"),
    }
    arrives = {
        "nudge-freetext-1": None,
        "nudge-code-1": "incomplete_citation",
        "nudge-code-2": "helpful",
    }
    events = [_feedback_event(eid, nudge_id, reason) for eid, (nudge_id, reason) in sent.items()]
    with _transferred(events) as (region, hub):
        ids = ", ".join(f"'{event_id}'" for event_id in sent)
        open_rows = _rows(
            region,
            f"SELECT event_id, nudge_id, feedback_reason, blanked_text_count "  # noqa: S608
            f"FROM `silver_open.events_open`({_WINDOW}) WHERE event_id IN ({ids})",
        )
        assert {r["nudge_id"]: r["feedback_reason"] for r in open_rows} == arrives
        assert {r["event_id"]: r["blanked_text_count"] for r in open_rows} == {
            "ev-nudge-freetext-1": 1,
            "ev-nudge-code-1": 0,
            "ev-nudge-code-2": 0,
        }
        region_total = _rows(
            region,
            f"SELECT SUM(blanked_text_count) AS blanked FROM `silver_open.events_open`({_WINDOW})",  # noqa: S608
        )
        assert region_total[0]["blanked"] == 1

        restricted = _rows(
            region,
            f"SELECT event_id, feedback_reason FROM `silver_restricted.events`({_WINDOW}) "  # noqa: S608
            f"WHERE event_id = 'ev-nudge-freetext-1'",
        )
        assert restricted == [{"event_id": "ev-nudge-freetext-1", "feedback_reason": FREE_TEXT}]

        handoff = _rows(
            hub,
            "SELECT nudge_id, feedback_reason FROM `agent_eval_handoff.gold_handoff_nudge_events` "  # noqa: S608
            f"WHERE event_id IN ({ids})",
        )
        assert {r["nudge_id"]: r["feedback_reason"] for r in handoff} == arrives
        view = _rows(
            hub,
            "SELECT nudge_id, latest_feedback_reason FROM `agent_eval.v_nudge_feedback_summary` "
            "WHERE nudge_id IN ('nudge-freetext-1', 'nudge-code-1', 'nudge-code-2')",
        )
        assert {r["nudge_id"]: r["latest_feedback_reason"] for r in view} == arrives
        _assert_no_handoff_table_holds_the_sentence(hub)


@pytest.mark.sql_runner
def test_free_text_nudge_id_stays_in_the_region() -> None:
    """A sentence sent as the nudge id is blanked and counted in the region, and its row is not staged for the hub."""
    events = [_feedback_event("ev-nudge-badid-1", f"NUDGE {FREE_TEXT}", "helpful")]
    with _transferred(events) as (region, hub):
        open_rows = _rows(
            region,
            f"SELECT nudge_id, feedback_reason, blanked_text_count "  # noqa: S608
            f"FROM `silver_open.events_open`({_WINDOW}) WHERE event_id = 'ev-nudge-badid-1'",
        )
        assert open_rows == [
            {"nudge_id": None, "feedback_reason": "helpful", "blanked_text_count": 1}
        ]
        handoff = _rows(
            hub,
            "SELECT event_id FROM `agent_eval_handoff.gold_handoff_nudge_events` "
            "WHERE event_id = 'ev-nudge-badid-1'",
        )
        assert handoff == []
        _assert_no_handoff_table_holds_the_sentence(hub)
