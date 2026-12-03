"""The one loader and column checker for the pinned Gold schema files under `sql/gold/schema/`."""

from __future__ import annotations

import json
import re
from pathlib import Path

from bq_eval.core.contract.handoff import (
    FORBIDDEN_HANDOFF_COLUMNS,
    HANDOFF_PROVENANCE_COLUMNS,
    HANDOFF_SCHEMA_TABLES,
    HANDOFF_WATERMARK_COLUMN,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
)

_SNAKE_CASE_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_ALLOWED_BQ_TYPES: frozenset[str] = frozenset(
    {"STRING", "INT64", "FLOAT64", "BOOL", "TIMESTAMP", "DATE", "JSON"}
)


def validate_schema_column(
    table_name: str,
    item: object,
    seen: set[str],
) -> tuple[HandoffColumnSpec | None, list[str]]:
    """Check one column entry of a pinned schema file.

    Takes the table or view name, the raw JSON entry and the column names seen so far in that
    file (the name of this entry is added). Returns the column spec, or `None` when the entry is
    malformed or has an invalid mode, plus one message per broken rule: exact keys, snake case,
    no duplicate, no restricted column, an allowed type and mode, a description of 12 characters
    or more. Never raises.
    """
    if not isinstance(item, dict) or set(item.keys()) != {"name", "type", "mode", "description"}:
        return None, [f"{table_name}.json has malformed column entry {item!r}"]
    cname, ctype, cmode = str(item["name"]), str(item["type"]).upper(), str(item["mode"]).upper()
    desc = str(item["description"]).strip()
    errs: list[str] = []
    if not _SNAKE_CASE_RE.match(cname):
        errs.append(f"{table_name}.{cname} must be snake_case")
    if cname in seen:
        errs.append(f"{table_name}: duplicate column {cname!r}")
    seen.add(cname)
    if cname in FORBIDDEN_HANDOFF_COLUMNS:
        errs.append(f"{table_name}: forbidden restricted column {cname!r}")
    if ctype not in _ALLOWED_BQ_TYPES:
        errs.append(f"{table_name}.{cname}: disallowed type {ctype!r}")
    if cmode not in {"REQUIRED", "NULLABLE"}:
        errs.append(f"{table_name}.{cname}: invalid mode {cmode!r}")
    if len(desc) < 12:
        errs.append(f"{table_name}.{cname}: description too short")
    spec = (
        HandoffColumnSpec(
            name=cname,
            type=ctype,
            mode="REQUIRED" if cmode == "REQUIRED" else "NULLABLE",
            description=desc,
        )
        if cmode in {"REQUIRED", "NULLABLE"}
        else None
    )
    return spec, errs


def _validate_schema_rows(
    table_name: str,
    raw_rows: object,
) -> tuple[tuple[HandoffColumnSpec, ...], list[str]]:
    if not isinstance(raw_rows, list) or not raw_rows:
        return (), [f"sql/gold/schema/{table_name}.json must be a non-empty JSON list"]
    errs: list[str] = []
    specs: list[HandoffColumnSpec] = []
    seen: set[str] = set()
    for item in raw_rows:
        spec, col_errs = validate_schema_column(table_name, item, seen)
        errs.extend(col_errs)
        if spec is not None:
            specs.append(spec)
    if table_name in TRANSFERRED_HANDOFF_TABLES:
        leading = tuple(spec.name for spec in specs[: len(HANDOFF_PROVENANCE_COLUMNS)])
        if leading != HANDOFF_PROVENANCE_COLUMNS:
            errs.append(
                f"{table_name}: must lead with provenance columns {HANDOFF_PROVENANCE_COLUMNS}, got {leading}"
            )
        # The transfer watermark is the newest value of this column over every transferred table.
        last = specs[-1] if specs else None
        if last is None or (last.name, last.type, last.mode) != (
            HANDOFF_WATERMARK_COLUMN,
            "TIMESTAMP",
            "REQUIRED",
        ):
            errs.append(
                f"{table_name}: must end with REQUIRED TIMESTAMP column {HANDOFF_WATERMARK_COLUMN!r}"
            )
    return tuple(specs), errs


def load_handoff_schemas(
    sql_dir: Path,
) -> tuple[dict[str, tuple[HandoffColumnSpec, ...]], list[str]]:
    """Load and check every `sql/gold/schema/gold_handoff_*.json` file under `sql_dir`.

    Returns the ordered column specs per hand-off table and the list of rule violations (an
    empty list means the schemas are sound): the set of files, each column, the leading
    provenance columns and the closing watermark column. A missing folder gives no schemas and
    one message. Raises only what reading a file raises (`OSError`, `json.JSONDecodeError`).
    """
    schema_dir = sql_dir / "gold" / "schema"
    if not schema_dir.is_dir():
        return {}, [f"Missing Gold hand-off schema directory: {schema_dir}"]
    actual = {p.stem for p in schema_dir.glob("*.json")}
    expected = set(HANDOFF_SCHEMA_TABLES)
    errs: list[str] = []
    if actual != expected:
        errs.append(
            f"sql/gold/schema/ mismatch: missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
        )
    schemas: dict[str, tuple[HandoffColumnSpec, ...]] = {}
    for table_name in HANDOFF_SCHEMA_TABLES:
        path = schema_dir / f"{table_name}.json"
        if not path.is_file():
            continue
        raw = json.loads(path.read_text(encoding="utf-8"))
        specs, table_errs = _validate_schema_rows(table_name, raw)
        errs.extend(table_errs)
        schemas[table_name] = specs
    return schemas, errs
