"""SQLite fixture loading, cell coercion, and manifest reading for `OfflineSqlRunner`."""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

import sqlglot
from sqlglot import exp

from bq_eval.runner.contract.spec import FixtureTableLoadResult
from bq_eval.runner.engine.aggregates import SqliteValue
from bq_eval.runner.engine.cache import (
    NESTED_INTEGER_PATHS,
    NESTED_TIMESTAMP_PATHS,
    TIMESTAMP_COLUMNS,
    TRACE_INTEGER_COLUMNS,
)
from bq_eval.runner.engine.sqlite_udfs import normalize_bq_timestamp

_INT_STR_RE = re.compile(r"^-?\d+$")
SAFE_COL_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
EXPLICIT_TS_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|z|\s+UTC|[+-]\d{2}:\d{2})$"
)

INDEXED_JOIN_COLS: tuple[str, ...] = (
    "trace_id",
    "span_id",
    "parent_span_id",
    "outcome_id",
    "apphub_application_id",
    "app_id",
)

BRONZE_SPAN_EXTRA_COLS: tuple[str, ...] = (
    "trace_id",
    "span_id",
    "parent_span_id",
    "name",
    "kind",
    "start_time",
    "end_time",
    "receive_time",
    "status",
    "trace_state",
    "attributes",
    "resource",
    "instrumentation_scope",
    "events",
    "links",
)

BRONZE_LOG_EXTRA_COLS: tuple[str, ...] = (
    "insert_id",
    "timestamp",
    "receive_timestamp",
    "log_id",
    "log_name",
    "trace",
    "span_id",
    "resource",
    "labels",
    "json_payload",
    "otel",
)

SHAPE3_EXTRA_COLS: tuple[str, ...] = ("dt", "hr", "ref_uri", "payload")


@dataclass(frozen=True)
class SqliteLoadTarget:
    """Target table specification for `load_rows_into_sqlite`."""

    target_table: str
    sqlite_name: str
    append: bool = False
    extra_columns: Sequence[str] = ()


def coerce_nested(value: object, *, path: tuple[str, ...] = ()) -> object:
    """Recursively coerce nested JSON dict/list values for SQLite storage and comparison.

    Leaves `attributes` subtrees untouched; converts nested integer paths to `int` and nested
    timestamp paths via `normalize_bq_timestamp`. Never raises.
    """
    if value is None or "attributes" in path:
        return value
    if isinstance(value, dict):
        return {str(k): coerce_nested(v, path=(*path, str(k))) for k, v in value.items()}
    if isinstance(value, list):
        return [coerce_nested(item, path=path) for item in value]
    if isinstance(value, str):
        if path in NESTED_INTEGER_PATHS and _INT_STR_RE.fullmatch(value):
            return int(value)
        if path in NESTED_TIMESTAMP_PATHS:
            try:
                return normalize_bq_timestamp(value)
            except ValueError:
                pass
    return value


def _coerce_cell(col: str, value: object) -> SqliteValue:
    """Coerce a single fixture row cell value into a SQLite-compatible scalar."""
    result: SqliteValue
    if value is None:
        result = None
    elif isinstance(value, bool):
        result = 1 if value else 0
    elif isinstance(value, (dict, list)):
        result = json.dumps(coerce_nested(value, path=(col,)), sort_keys=True)
    elif isinstance(value, str):
        if col in TRACE_INTEGER_COLUMNS and _INT_STR_RE.fullmatch(value):
            result = int(value)
        elif col in TIMESTAMP_COLUMNS or EXPLICIT_TS_RE.fullmatch(value):
            result = normalize_bq_timestamp(value)
        else:
            result = value
    elif isinstance(value, (int, float, bytes)):
        result = value
    else:
        result = str(value)
    return result


def _infer_column_type(col: str, values: Sequence[SqliteValue]) -> str:
    """Infer SQLite column affinity (`INTEGER`, `REAL`, `TEXT`, or `BLOB`) from coerced values."""
    if col in TRACE_INTEGER_COLUMNS:
        return "INTEGER"
    if col in TIMESTAMP_COLUMNS:
        return "TEXT"
    non_null = [v for v in values if v is not None]
    if not non_null:
        # SQLite BLOB/NONE affinity preserves exact Python types if later appended rows add ints/floats.
        return "BLOB"
    if all(isinstance(v, int) for v in non_null):
        return "INTEGER"
    if all(isinstance(v, (int, float)) for v in non_null):
        return "REAL"
    return "TEXT"


def _build_create_table_sql(table_name: str, col_types: Sequence[tuple[str, str]]) -> str:
    """Build a SQLite `CREATE TABLE IF NOT EXISTS` DDL statement from `(col, type)` pairs."""
    col_defs = [
        exp.ColumnDef(
            this=exp.to_identifier(col, quoted=False),
            kind=exp.DataType.build(dtype, dialect="sqlite"),
        )
        for col, dtype in col_types
    ]
    stmt = exp.Create(
        this=exp.Schema(
            this=exp.Table(this=exp.to_identifier(table_name, quoted=False)),
            expressions=col_defs,
        ),
        kind="TABLE",
        exists=True,
    )
    return stmt.sql(dialect="sqlite")


def _build_insert_sql(table_name: str, columns: Sequence[str]) -> str:
    """Build a parameterized SQLite `INSERT INTO ... VALUES (?, ...)` statement."""
    stmt = exp.Insert(
        this=exp.Schema(
            this=exp.Table(this=exp.to_identifier(table_name, quoted=False)),
            expressions=[exp.to_identifier(c, quoted=False) for c in columns],
        ),
        expression=exp.Values(
            expressions=[exp.Tuple(expressions=[exp.Placeholder() for _ in columns])]
        ),
    )
    return stmt.sql(dialect="sqlite")


def _build_drop_sql(kind: str, name: str) -> str:
    """Build a validated SQLite `DROP TABLE|VIEW IF EXISTS <name>` statement."""
    if kind not in {"TABLE", "VIEW"} or not SAFE_COL_RE.fullmatch(name):
        raise ValueError(f"Invalid DROP target: {kind!r} {name!r}")
    return sqlglot.parse_one(f"DROP {kind} IF EXISTS {name}", read="sqlite").sql(dialect="sqlite")


def _build_delete_sql(table_name: str) -> str:
    """Build a validated SQLite `DELETE FROM <table_name>` statement."""
    if not SAFE_COL_RE.fullmatch(table_name):
        raise ValueError(f"Invalid DELETE target: {table_name!r}")
    return exp.Delete(this=exp.Table(this=exp.to_identifier(table_name, quoted=False))).sql(
        dialect="sqlite"
    )


def build_create_index_sql(table_name: str, col: str) -> str:
    """Build a validated SQLite `CREATE INDEX IF NOT EXISTS` statement for join columns."""
    if not SAFE_COL_RE.fullmatch(table_name) or not SAFE_COL_RE.fullmatch(col):
        raise ValueError(f"Invalid index target: {table_name!r}.{col!r}")
    return f"CREATE INDEX IF NOT EXISTS idx_{table_name}_{col} ON {table_name}({col})"


def load_jsonl_rows(path: Path) -> list[dict[str, object]]:
    """Read newline-delimited JSON objects from `path`.

    Raises `OSError` if unreadable, `json.JSONDecodeError` on invalid JSON, or `ValueError` if a
    non-empty line does not decode to a JSON object.
    """
    rows: list[dict[str, object]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parsed = json.loads(stripped)
        if not isinstance(parsed, dict):
            raise ValueError(f"Expected JSON object per line in {path}")
        rows.append(parsed)
    return rows


def _collect_load_columns(
    table_columns: Mapping[str, tuple[str, ...]],
    ddl_table_columns: Mapping[str, tuple[str, ...]],
    target: SqliteLoadTarget,
    rows: Sequence[Mapping[str, object]],
) -> list[str]:
    base_cols = (
        table_columns.get(target.sqlite_name, ())
        if target.append
        else ddl_table_columns.get(target.sqlite_name, ())
    )
    ordered_cols: list[str] = list(base_cols)
    seen = set(ordered_cols)
    for col in (*target.extra_columns, *(c for row in rows for c in row)):
        if not SAFE_COL_RE.fullmatch(col):
            raise ValueError(f"Invalid column identifier {col!r} in {target.target_table!r}")
        if col not in seen:
            seen.add(col)
            ordered_cols.append(col)
    return ordered_cols


def _prepare_sqlite_table(
    conn: sqlite3.Connection,
    table_columns: dict[str, tuple[str, ...]],
    target: SqliteLoadTarget,
    ordered_cols: Sequence[str],
    coerced_rows: Sequence[tuple[SqliteValue, ...]],
) -> None:
    sqlite_name = target.sqlite_name
    if not target.append or sqlite_name not in table_columns:
        conn.execute(_build_drop_sql("TABLE", sqlite_name))
        col_types = [
            (col, _infer_column_type(col, [r[idx] for r in coerced_rows]))
            for idx, col in enumerate(ordered_cols)
        ]
        conn.execute(_build_create_table_sql(sqlite_name, col_types))
    else:
        existing = set(table_columns[sqlite_name])
        for idx, col in enumerate(ordered_cols):
            if col not in existing:
                col_type = _infer_column_type(col, [r[idx] for r in coerced_rows])
                alter_sql = exp.Alter(
                    this=exp.Table(this=exp.to_identifier(sqlite_name, quoted=False)),
                    kind="TABLE",
                    actions=[
                        exp.ColumnDef(
                            this=exp.to_identifier(col, quoted=False),
                            kind=exp.DataType.build(col_type, dialect="sqlite"),
                        )
                    ],
                ).sql(dialect="sqlite")
                conn.execute(alter_sql)
    table_columns[sqlite_name] = tuple(ordered_cols)


def load_rows_into_sqlite(
    conn: sqlite3.Connection,
    table_columns: dict[str, tuple[str, ...]],
    ddl_table_columns: Mapping[str, tuple[str, ...]],
    target: SqliteLoadTarget,
    rows: Sequence[Mapping[str, object]],
) -> FixtureTableLoadResult:
    """Load JSON/trace-store rows into a SQLite table, updating `table_columns` in place.

    Handles empty-row resets/creations, column inference, schema evolution on append, and join
    indexing. Raises `ValueError` on unsafe column/table identifiers.
    """
    sqlite_name = target.sqlite_name
    if not rows:
        if not target.append and sqlite_name in table_columns:
            if sqlite_name in ddl_table_columns:
                conn.execute(_build_delete_sql(sqlite_name))
                conn.commit()
            else:
                conn.execute(_build_drop_sql("TABLE", sqlite_name))
                conn.commit()
                table_columns.pop(sqlite_name, None)
        if target.extra_columns and sqlite_name not in table_columns:
            valid_cols = [c for c in target.extra_columns if SAFE_COL_RE.fullmatch(c)]
            col_types = [(col, _infer_column_type(col, ())) for col in valid_cols]
            conn.execute(_build_create_table_sql(sqlite_name, col_types))
            conn.commit()
            table_columns[sqlite_name] = tuple(valid_cols)
        return FixtureTableLoadResult(
            target_table=target.target_table,
            sqlite_table=sqlite_name,
            row_count=0,
            columns=table_columns.get(sqlite_name, ()),
        )

    ordered_cols = _collect_load_columns(table_columns, ddl_table_columns, target, rows)
    coerced_rows: list[tuple[SqliteValue, ...]] = [
        tuple(_coerce_cell(col, row.get(col)) for col in ordered_cols) for row in rows
    ]
    _prepare_sqlite_table(conn, table_columns, target, ordered_cols, coerced_rows)
    insert_sql = _build_insert_sql(sqlite_name, ordered_cols)
    conn.executemany(insert_sql, coerced_rows)
    for idx_col in INDEXED_JOIN_COLS:
        if idx_col in ordered_cols:
            idx_sql = build_create_index_sql(sqlite_name, idx_col)
            conn.execute(idx_sql)
    conn.commit()
    return FixtureTableLoadResult(
        target_table=target.target_table,
        sqlite_table=sqlite_name,
        row_count=len(coerced_rows),
        columns=tuple(ordered_cols),
    )


def read_manifest_entries(
    manifest_path: Path,
    *,
    table_map: Mapping[str, str] | None = None,
    schema_dir: Path | None = None,
) -> list[tuple[str, Path, bool, tuple[str, ...]]]:
    """Parse a Silver fixture `manifest.json` into `(target_table, path, append, extra_cols)` tuples.

    Raises `OSError` or `json.JSONDecodeError` if the manifest or a referenced schema file is
    unreadable or malformed.
    """
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    base_dir = manifest_path.parent
    loaded_targets: set[str] = set()
    entries: list[tuple[str, Path, bool, tuple[str, ...]]] = []
    for entry in manifest.get("fixtures", ()):
        raw_target = str(entry["target_table"])
        target_table = table_map.get(raw_target, raw_target) if table_map else raw_target
        fixture_path = base_dir / str(entry["file"])
        append = target_table in loaded_targets
        extra_cols: tuple[str, ...] = ()
        if schema_dir is not None:
            short_name = raw_target.rsplit(".", 1)[-1]
            schema_name = (
                "workflow_events" if short_name.startswith("workflow_events_") else short_name
            )
            schema_file = schema_dir / f"{schema_name}.json"
            if schema_file.is_file():
                schema_cols = json.loads(schema_file.read_text(encoding="utf-8"))
                extra_cols = tuple(str(c["name"]) for c in schema_cols)
        entries.append((target_table, fixture_path, append, extra_cols))
        loaded_targets.add(target_table)
    return entries
