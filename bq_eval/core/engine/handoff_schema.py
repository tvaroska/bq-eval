"""The one loader and column checker for the pinned Gold schema files under `sql/gold/schema/`."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import get_args

from bq_eval.core.contract.handoff import (
    FORBIDDEN_HANDOFF_COLUMNS,
    HANDOFF_PROVENANCE_COLUMNS,
    HANDOFF_SCHEMA_TABLES,
    HANDOFF_WATERMARK_COLUMN,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
    HandoffStringClass,
    HandoffStringKind,
    HandoffStringOrigin,
)
from bq_eval.core.contract.sql_manifest import OUTWARD_CONTRACT_VIEWS

STRING_CLASSES_FILE = "string_classes.json"

_SNAKE_CASE_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_ALLOWED_BQ_TYPES: frozenset[str] = frozenset(
    {"STRING", "INT64", "FLOAT64", "BOOL", "TIMESTAMP", "DATE", "JSON"}
)


def _validate_schema_column(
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
        spec, col_errs = _validate_schema_column(table_name, item, seen)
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


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    out: dict[str, object] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"{key!r} is declared more than once")
        out[key] = value
    return out


def _declaration_problem(declaration: object) -> str | None:
    if not isinstance(declaration, dict) or set(declaration) != {"class", "origin"}:
        return "needs exactly the keys class and origin"
    if declaration["class"] not in get_args(HandoffStringKind):
        return f"unknown class {declaration['class']!r}"
    if declaration["origin"] not in get_args(HandoffStringOrigin):
        return f"unknown origin {declaration['origin']!r}"
    return None


def _parse_string_classes(
    raw: Mapping[str, object], where: str
) -> tuple[dict[str, dict[str, HandoffStringClass]], list[str]]:
    errs: list[str] = []
    declared: dict[str, dict[str, HandoffStringClass]] = {}
    for table, columns in raw.items():
        if not isinstance(columns, dict):
            errs.append(f"{where}: {table} must be a JSON object of columns")
            continue
        declared[table] = {}
        for column, declaration in columns.items():
            problem = _declaration_problem(declaration)
            if problem is None:
                declared[table][column] = HandoffStringClass.model_validate(declaration)
            else:
                errs.append(f"{where}: {table}.{column} has an invalid declaration ({problem})")
    return declared, errs


def _string_class_mismatches(
    raw: Mapping[str, object],
    schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
    where: str,
) -> list[str]:
    errs = [
        f"{where}: {table} is declared but has no hand-off schema"
        for table in sorted(set(raw) - set(schemas))
    ]
    for table, specs in schemas.items():
        strings = [spec.name for spec in specs if spec.type == "STRING"]
        columns = raw.get(table)
        known = columns if isinstance(columns, dict) else {}
        errs.extend(
            f"{table}.{name}: STRING column has no class and origin in {where}"
            for name in strings
            if name not in known
        )
        errs.extend(
            f"{where}: {table}.{name} is declared but is not a STRING column of the schema"
            for name in known
            if name not in strings
        )
    return errs


def _load_handoff_string_classes(
    sql_dir: Path,
    schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
) -> tuple[dict[str, dict[str, HandoffStringClass]], list[str]]:
    """Load `sql/gold/schema/string_classes.json` and check it against the hand-off schemas.

    Takes the SQL root and the loaded hand-off schemas. Returns the class and origin per table
    and column, plus one message per broken rule: a missing or unreadable registry, a table or
    column declared twice, an unknown class or origin, a `STRING` column of a schema without a
    declaration, a declared column that is not a `STRING` column of its schema, a declared table
    that has no schema. Raises only what reading the file raises (`OSError`).
    """
    where = f"sql/gold/schema/{STRING_CLASSES_FILE}"
    path = sql_dir / "gold" / "schema" / STRING_CLASSES_FILE
    if not path.is_file():
        return {}, [f"Missing hand-off string registry: {where}"]
    try:
        raw = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_reject_duplicate_keys)
    except ValueError as exc:
        return {}, [f"{where}: {exc}"]
    if not isinstance(raw, dict):
        return {}, [f"{where} must be a JSON object of tables"]
    declared, errs = _parse_string_classes(raw, where)
    errs.extend(_string_class_mismatches(raw, schemas, where))
    return declared, errs


def load_handoff_schemas(
    sql_dir: Path,
) -> tuple[dict[str, tuple[HandoffColumnSpec, ...]], list[str]]:
    """Load and check every `sql/gold/schema/gold_handoff_*.json` file under `sql_dir`.

    Returns the ordered column specs per hand-off table and the list of rule violations (an
    empty list means the schemas are sound): the set of files, each column, the leading
    provenance columns, the closing watermark column, and a class and origin for every `STRING`
    column in the string registry beside the schemas. A missing folder gives no schemas and
    one message. Raises only what reading a file raises (`OSError`, `json.JSONDecodeError`).
    """
    schema_dir = sql_dir / "gold" / "schema"
    if not schema_dir.is_dir():
        return {}, [f"Missing Gold hand-off schema directory: {schema_dir}"]
    actual = {p.stem for p in schema_dir.glob("*.json") if p.name != STRING_CLASSES_FILE}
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
    errs.extend(_load_handoff_string_classes(sql_dir, schemas)[1])
    return schemas, errs


def load_outward_view_schemas(
    sql_dir: Path,
) -> tuple[dict[str, tuple[HandoffColumnSpec, ...]], list[str]]:
    """Load and validate all `sql/gold/schema/outward/*.json` outward contract files.

    Takes the SQL root directory. Returns `{view_name: ordered_column_specs}` plus one error
    message per missing/extra schema file or malformed column entry. Raises `OSError` or
    `json.JSONDecodeError` when a schema file cannot be read or parsed as JSON.
    """
    outward_dir = sql_dir / "gold" / "schema" / "outward"
    if not outward_dir.is_dir():
        return {}, [f"Missing outward view contract directory: {outward_dir}"]
    actual = {p.stem for p in outward_dir.glob("*.json")}
    expected = set(OUTWARD_CONTRACT_VIEWS)
    errs: list[str] = []
    if actual != expected:
        errs.append(
            "sql/gold/schema/outward/ mismatch: "
            f"missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
        )
    schemas: dict[str, tuple[HandoffColumnSpec, ...]] = {}
    for vname in OUTWARD_CONTRACT_VIEWS:
        path = outward_dir / f"{vname}.json"
        if not path.is_file():
            continue
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, list) or not raw:
            errs.append(f"sql/gold/schema/outward/{vname}.json must be a non-empty JSON list")
            continue
        specs: list[HandoffColumnSpec] = []
        seen: set[str] = set()
        for item in raw:
            spec, col_errs = _validate_schema_column(vname, item, seen)
            errs.extend(col_errs)
            if spec is not None:
                specs.append(spec)
        schemas[vname] = tuple(specs)
    return schemas, errs
