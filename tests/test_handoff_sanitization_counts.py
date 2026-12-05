"""Sanitized-value count accounting across clean and failing staging runs."""

from __future__ import annotations

import json
import shutil
from collections.abc import Callable
from pathlib import Path

import pytest

from bq_eval.core.engine.handoff_schema import STRING_CLASSES_FILE, load_handoff_schemas
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import SQL_DIR, make_span
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)

_SCHEMA_DIR = SQL_DIR / "gold" / "schema"
_REGISTRY = f"sql/gold/schema/{STRING_CLASSES_FILE}"
_UNIT_ATTRS = {"gcp.apphub.business_unit": "retail", "bq_eval.tenant_id": "tenant-us"}


def _schema_copy(root: Path) -> Path:
    shutil.copytree(_SCHEMA_DIR, root / "gold" / "schema")
    return root


@pytest.mark.unit
def test_an_undeclared_or_a_stale_string_column_fails_the_schema_load(tmp_path: Path) -> None:
    """A new `STRING` column without a declaration, and a declaration without a column, each fail."""
    added = _schema_copy(tmp_path / "added")
    schema_path = added / "gold" / "schema" / "gold_handoff_nudge_events.json"
    columns = json.loads(schema_path.read_text(encoding="utf-8"))
    columns.insert(
        -1,
        {
            "name": "free_note",
            "type": "STRING",
            "mode": "NULLABLE",
            "description": "Synthetic string column without a declaration.",
        },
    )
    schema_path.write_text(json.dumps(columns), encoding="utf-8")
    assert load_handoff_schemas(added)[1] == [
        f"gold_handoff_nudge_events.free_note: STRING column has no class and origin in {_REGISTRY}"
    ]

    removed = _schema_copy(tmp_path / "removed")
    schema_path = removed / "gold" / "schema" / "gold_handoff_nudge_events.json"
    columns = json.loads(schema_path.read_text(encoding="utf-8"))
    schema_path.write_text(
        json.dumps([c for c in columns if c["name"] != "feedback_reason"]), encoding="utf-8"
    )
    assert load_handoff_schemas(removed)[1] == [
        f"{_REGISTRY}: gold_handoff_nudge_events.feedback_reason is declared but is not a STRING "
        "column of the schema"
    ]


@pytest.mark.unit
def test_a_broken_registry_fails_the_schema_load(tmp_path: Path) -> None:
    """A column declared twice, an unknown class, an unknown table and a missing file are each reported."""

    def errors_after(name: str, edit: Callable[[str], str]) -> list[str]:
        root = _schema_copy(tmp_path / name)
        registry_path = root / "gold" / "schema" / STRING_CLASSES_FILE
        text = registry_path.read_text(encoding="utf-8")
        edited = edit(text)
        assert edited != text
        registry_path.write_text(edited, encoding="utf-8")
        return load_handoff_schemas(root)[1]

    event_id = '    "event_id": {'
    twice = errors_after(
        "twice",
        lambda text: text.replace(
            event_id,
            '    "nudge_id": {"class": "identifier", "origin": "application"},\n' + event_id,
            1,
        ),
    )
    assert twice == [f"{_REGISTRY}: 'nudge_id' is declared more than once"]

    unknown_class = errors_after(
        "unknown_class",
        lambda text: text.replace(
            '"feedback_reason": {"class": "code"', '"feedback_reason": {"class": "free_text"', 1
        ),
    )
    assert len(unknown_class) == 1
    assert unknown_class[0].startswith(
        f"{_REGISTRY}: gold_handoff_nudge_events.feedback_reason has an invalid declaration"
    )

    unknown_table = errors_after(
        "unknown_table", lambda text: text.replace("{\n", '{\n  "gold_handoff_extra": {},\n', 1)
    )
    assert unknown_table == [
        f"{_REGISTRY}: gold_handoff_extra is declared but has no hand-off schema"
    ]

    missing = _schema_copy(tmp_path / "missing")
    (missing / "gold" / "schema" / STRING_CLASSES_FILE).unlink()
    assert load_handoff_schemas(missing)[1] == [f"Missing hand-off string registry: {_REGISTRY}"]


@pytest.mark.sql_runner
def test_sanitized_value_count_records_zero_on_clean_and_positive_on_failing_strings() -> None:
    """Clean staging records 0 sanitized values; failing strings record > 0 in runs and both health views."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        clean_span = make_span(
            "tr-clean-0",
            "sp-clean-0",
            app_id="shared-global-app",
            outcome_id="out-clean-0",
            base_time=BASE_TIME,
            offset_s=0,
            attributes=_UNIT_ATTRS,
        )
        populate_runner_from_spans(region, [clean_span])
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        clean_run = dict(
            region.query(
                "SELECT sanitized_value_count FROM `agent_eval_handoff.gold_handoff_staging_runs`"
            ).rows[0]
        )
        assert int(str(clean_run["sanitized_value_count"])) == 0
        reg_health = dict(
            region.query("SELECT * FROM `agent_eval.v_regional_handoff_staging_health`").rows[0]
        )
        assert int(str(reg_health["last_sanitized_value_count"])) == 0
        assert int(str(reg_health["total_sanitized_values"])) == 0
        hub_health = dict(hub.query("SELECT * FROM `agent_eval.v_hub_handoff_health`").rows[0])
        assert int(str(hub_health["last_sanitized_value_count"])) == 0
        assert int(str(hub_health["total_sanitized_values"])) == 0

        # Inject a free-text sentence into `agent_name` and `pricing_mode` -> sanitized_value_count > 0.
        bad_span = make_span(
            "tr-bad-0",
            "sp-bad-0",
            app_id="shared-global-app",
            outcome_id="out-bad-0",
            base_time=BASE_TIME,
            offset_s=10,
            attributes=_UNIT_ATTRS,
        ).model_copy(update={"agent_name": "Customer Jane Roe (jane.roe@example.com) asked"})
        populate_runner_from_spans(region, [clean_span, bad_span])
        region.load_rows(
            "agent_eval.bq_query_jobs",
            [
                {
                    "job_id": "job-bad-pricing",
                    "apphub_application_id": "shared-global-app",
                    "outcome_id": "out-bad-0",
                    "total_bytes_billed": 1024,
                    "total_slot_ms": 100,
                    "pricing_mode": "Customer Jane Roe free text pricing",
                    "query_cost_usd": 0.01,
                    "created_at": "2026-11-25T10:05:00+00:00",
                }
            ],
            append=True,
        )
        region.set_current_timestamp("2026-11-25T12:20:00+00:00")
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        reg_health_2 = dict(
            region.query("SELECT * FROM `agent_eval.v_regional_handoff_staging_health`").rows[0]
        )
        assert int(str(reg_health_2["last_sanitized_value_count"])) > 0
        assert int(str(reg_health_2["total_sanitized_values"])) > 0
        hub_health_2 = dict(hub.query("SELECT * FROM `agent_eval.v_hub_handoff_health`").rows[0])
        assert int(str(hub_health_2["last_sanitized_value_count"])) > 0
        assert int(str(hub_health_2["total_sanitized_values"])) > 0
