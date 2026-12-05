"""Exact-column schema contract validator and Gold Hub safety guards (`ADR-055`)."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from pathlib import Path

from bq_eval.core.contract.handoff import (
    HANDOFF_SCHEMA_TABLES,
    HANDOFF_WATERMARK_COLUMN,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
)
from bq_eval.core.contract.sql_manifest import (
    OUTWARD_CONTRACT_VIEWS as OUTWARD_CONTRACT_VIEWS,
)
from bq_eval.core.engine.handoff_schema import load_handoff_schemas
from bq_eval.core.engine.manifest_validator import (
    validate_manifest_invariants as validate_manifest_invariants,
)
from bq_eval.core.engine.sql_text import (
    extract_balanced_parens,
    extract_top_level_select_aliases,
    split_top_level_commas,
    strip_sql_comments_and_literals,
)

_CREATE_TABLE_RE = re.compile(
    r"(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?`?([a-zA-Z0-9_.-]+)`?\s*\("
)
_ALTER_TABLE_RE = re.compile(r"(?is)^ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?`?([a-zA-Z0-9_.-]+)`?\b")
_VIEW_NAME_RE = re.compile(
    r"(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+`?([a-zA-Z0-9_.-]+)`?\s+AS\b"
)
_INSERT_HEAD_RE = re.compile(
    r"(?is)\bINSERT\s+INTO\s+`?([a-zA-Z0-9_.-]+)`?\s*(?:\(([^)]+)\)\s*)?((?:WITH\b[\s\S]*?)?SELECT\b[\s\S]*?);"
)
_CREATE_MODEL_RE = re.compile(r"(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?MODEL\b")


def _parse_create_table_columns(
    stmt: str,
) -> tuple[str, tuple[tuple[str, str, str], ...]] | None:
    """Parse `CREATE TABLE ... (col TYPE [NOT NULL], ...)` into `(table_short, ((name, type, mode), ...))`."""
    match = _CREATE_TABLE_RE.match(stmt.strip())
    if match is None:
        return None
    table_short = match.group(1).rsplit(".", 1)[-1]
    col_block = extract_balanced_parens(stmt.strip(), match.end() - 1)
    if col_block is None:
        return None
    parsed: list[tuple[str, str, str]] = []
    for raw_col in split_top_level_commas(col_block):
        cleaned = re.sub(r"--[^\n]*", "", raw_col).strip()
        if not cleaned:
            continue
        col_m = re.match(r"^`?([a-zA-Z_][a-zA-Z0-9_]*)`?\s+([A-Za-z0-9_<>]+)(.*)$", cleaned, re.S)
        if col_m is None:
            continue
        cname = col_m.group(1)
        ctype = col_m.group(2).upper()
        rest = col_m.group(3).upper()
        mode = "REQUIRED" if re.search(r"\bNOT\s+NULL\b", rest) else "NULLABLE"
        parsed.append((cname, ctype, mode))
    return table_short, tuple(parsed)


def _parse_insert_statements(stmt: str) -> list[tuple[str, list[str], list[str]]]:
    """Return `(table_short, target_cols, select_aliases)` for every `INSERT INTO ... SELECT` in `stmt`."""
    masked = strip_sql_comments_and_literals(stmt)
    found: list[tuple[str, list[str], list[str]]] = []
    for match in _INSERT_HEAD_RE.finditer(masked):
        table_short = match.group(1).rsplit(".", 1)[-1]
        raw_cols = match.group(2)
        target_cols = (
            [c.strip().strip("`") for c in raw_cols.split(",") if c.strip()] if raw_cols else []
        )
        select_aliases = extract_top_level_select_aliases(match.group(3))
        found.append((table_short, target_cols, select_aliases))
    return found


def _check_ddl_against_schemas(
    gold_stmts: Sequence[tuple[str, str]],
    schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
) -> list[str]:
    errs: list[str] = []
    seen_tables: set[str] = set()
    for label, stmt in gold_stmts:
        alter_m = _ALTER_TABLE_RE.match(stmt.strip())
        if alter_m is not None:
            altered = alter_m.group(1).rsplit(".", 1)[-1]
            if altered in schemas:
                errs.append(
                    f"{label}: ALTER TABLE on hand-off table {altered} is disallowed; "
                    f"update sql/gold/schema/{altered}.json and gold/shared/handoff_ddl.sql together"
                )
            continue
        parsed = _parse_create_table_columns(stmt)
        if parsed is None:
            continue
        tname, actual_cols = parsed
        if tname not in schemas:
            continue
        seen_tables.add(tname)
        expected_cols = tuple((c.name, c.type, c.mode) for c in schemas[tname])
        if actual_cols != expected_cols:
            errs.append(
                f"{label}: DDL columns for {tname} do not exactly match sql/gold/schema/{tname}.json "
                f"(ddl={len(actual_cols)} cols, schema={len(expected_cols)} cols)"
            )
    missing = sorted(set(schemas) - seen_tables)
    if missing:
        errs.append(f"Gold bootstrap missing hand-off CREATE TABLE DDL for: {missing}")
    return errs


def _check_insert_columns(
    label: str,
    tname: str,
    target_cols: Sequence[str],
    select_cols: Sequence[str],
    expected_names: Sequence[str],
) -> list[str]:
    errs: list[str] = []
    if list(target_cols) != list(expected_names):
        errs.append(
            f"{label}: target columns for {tname} drifted from schema "
            f"(extra={sorted(set(target_cols) - set(expected_names))}, "
            f"missing={sorted(set(expected_names) - set(target_cols))})"
        )
    if list(select_cols) != list(expected_names):
        errs.append(
            f"{label}: projection columns for {tname} drifted from schema "
            f"(extra={sorted(set(select_cols) - set(expected_names))}, "
            f"missing={sorted(set(expected_names) - set(select_cols))})"
        )
    return errs


def _check_writers_and_views(
    gold_stmts: Sequence[tuple[str, str]],
    schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
    *,
    require_staging_writers: bool,
) -> list[str]:
    errs: list[str] = []
    written: set[str] = set()
    verdicts_view_checked = False
    for label, stmt in gold_stmts:
        for tname, target_cols, select_cols in _parse_insert_statements(stmt):
            if tname not in schemas:
                continue
            written.add(tname)
            errs.extend(
                _check_insert_columns(
                    label, tname, target_cols, select_cols, [c.name for c in schemas[tname]]
                )
            )
        vm = _VIEW_NAME_RE.match(stmt)
        if vm is not None and vm.group(1).rsplit(".", 1)[-1].lower() == "v_eval_verdicts_text_free":
            verdicts_view_checked = True
            # Staging adds the window and the publish time when it copies the view into the hand-off table.
            staging_stamped = {"window_from_time", "window_to_time", HANDOFF_WATERMARK_COLUMN}
            expected_verdict_cols = [
                c.name
                for c in schemas.get("gold_handoff_eval_verdicts", ())
                if c.name not in staging_stamped
            ]
            if extract_top_level_select_aliases(stmt) != expected_verdict_cols:
                errs.append(
                    f"{label}: v_eval_verdicts_text_free columns drifted from gold_handoff_eval_verdicts.json"
                )
    if require_staging_writers:
        missing_writers = sorted(set(TRANSFERRED_HANDOFF_TABLES) - written)
        if missing_writers:
            errs.append(
                f"Regional staging missing INSERT writers for hand-off tables: {missing_writers}"
            )
    if not verdicts_view_checked:
        errs.append("Gold bootstrap missing v_eval_verdicts_text_free view definition")
    return errs


def validate_handoff_contracts(
    sql_dir: Path,
    gold_stmts: Sequence[tuple[str, str]],
    *,
    require_staging_writers: bool,
    transfer_projections: Mapping[str, Sequence[str]] | None = None,
) -> tuple[int, list[str]]:
    """Verify exact column parity across JSON schemas, DDL, staging INSERTs, views, and transfers."""
    schemas, errs = load_handoff_schemas(sql_dir)
    total_cols = sum(len(cols) for cols in schemas.values())
    if schemas:
        errs.extend(_check_ddl_against_schemas(gold_stmts, schemas))
        errs.extend(
            _check_writers_and_views(
                gold_stmts, schemas, require_staging_writers=require_staging_writers
            )
        )
    if transfer_projections is not None:
        for tname in HANDOFF_SCHEMA_TABLES:
            expected_names = [c.name for c in schemas.get(tname, ())]
            actual_names = list(transfer_projections.get(tname, ()))
            if actual_names != expected_names:
                errs.append(
                    f"Transfer projection for {tname} drifted from schema "
                    f"(extra={sorted(set(actual_names) - set(expected_names))}, "
                    f"missing={sorted(set(expected_names) - set(actual_names))})"
                )
    return total_cols, errs


def check_gold_hub_statement_safety(label: str, stmt: str) -> list[str]:
    """Enforce judge-routine, `reasoning_trace`, and `tenant_id` exclusions in `gold-hub` mode.

    Relation read-set boundaries (forbidding `eval_results`, `sme_labels`, `bq_query_jobs`, and
    regional/Silver/Bronze datasets) live in `bq_eval.core.engine.manifest_validator`.
    """
    errs: list[str] = []
    code_upper = strip_sql_comments_and_literals(stmt).upper()
    if (
        _CREATE_MODEL_RE.match(code_upper)
        or "AI.GENERATE_TABLE" in code_upper
        or "AI.EVALUATE_AGENT" in code_upper
    ):
        errs.append(
            f"{label}: gold-hub mode must exclude remote judge models, AI.GENERATE_TABLE, and AI.EVALUATE_AGENT"
        )
    if "REASONING_TRACE" in code_upper:
        errs.append(f"{label}: gold-hub SQL must never define or project reasoning_trace")
    if "TENANT_ID" in code_upper:
        errs.append(f"{label}: gold-hub SQL must never carry restricted tenant_id")
    return errs
