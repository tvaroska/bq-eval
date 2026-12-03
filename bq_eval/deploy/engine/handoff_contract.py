"""Exact-column schema contract validator and Gold Hub safety guards (`ADR-055`)."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import (
    HANDOFF_SCHEMA_TABLES,
    HANDOFF_WATERMARK_COLUMN,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
)
from bq_eval.core.contract.sql_manifest import (
    OUTWARD_CONTRACT_VIEWS as OUTWARD_CONTRACT_VIEWS,
)
from bq_eval.core.engine.handoff_schema import load_handoff_schemas, validate_schema_column
from bq_eval.core.engine.manifest_validator import (
    validate_manifest_invariants as validate_manifest_invariants,
)
from bq_eval.core.engine.sql_text import split_top_level_commas
from bq_eval.deploy.engine.silver_deploy import extract_top_level_select_aliases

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
_FORBIDDEN_HUB_EVAL_RESULTS_RE = re.compile(r"\bEVAL_RESULTS\b")
_FORBIDDEN_HUB_SME_LABELS_RE = re.compile(r"\bSME_LABELS\b")
_FORBIDDEN_HUB_BQ_JOBS_RE = re.compile(r"\bBQ_QUERY_JOBS\b")

_OUTWARD_VIEWS_BY_MODE: dict[str, tuple[str, ...]] = {
    "gold": OUTWARD_CONTRACT_VIEWS,
    "regional-eval": ("v_optimizer_gold_export", "v_gold_worm_snapshot_candidates"),
    "gold-hub": (
        "v_capacity_hourly_burndown_export",
        "v_staged_capacity_hourly_burndown_export",
        "v_app_risk_governance",
        "v_lob_model_lifecycle_export",
    ),
}


def _extract_balanced_parens(text: str, open_idx: int) -> str | None:
    depth = 0
    in_sq = False
    for idx in range(open_idx, len(text)):
        ch = text[idx]
        if ch == "'" and (idx == 0 or text[idx - 1] != "\\"):
            in_sq = not in_sq
        elif not in_sq:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return text[open_idx + 1 : idx]
    return None


def parse_create_table_columns(
    stmt: str,
) -> tuple[str, tuple[tuple[str, str, str], ...]] | None:
    """Parse `CREATE TABLE ... (col TYPE [NOT NULL], ...)` into `(table_short, ((name, type, mode), ...))`."""
    match = _CREATE_TABLE_RE.match(stmt.strip())
    if match is None:
        return None
    table_short = match.group(1).rsplit(".", 1)[-1]
    col_block = _extract_balanced_parens(stmt.strip(), match.end() - 1)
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


_COMMENT_OR_LITERAL_RE = re.compile(r"--[^\n]*|/\*[\s\S]*?\*/|'(?:\\.|[^'])*'")


def _strip_single_quoted_literals(sql: str) -> str:
    return _COMMENT_OR_LITERAL_RE.sub(lambda m: "''" if m.group(0).startswith("'") else " ", sql)


def parse_insert_statements(stmt: str) -> list[tuple[str, list[str], list[str]]]:
    """Return `(table_short, target_cols, select_aliases)` for every `INSERT INTO ... SELECT` in `stmt`."""
    masked = _strip_single_quoted_literals(stmt)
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
        parsed = parse_create_table_columns(stmt)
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
        for tname, target_cols, select_cols in parse_insert_statements(stmt):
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


def load_outward_view_schemas(
    sql_dir: Path,
) -> tuple[dict[str, tuple[HandoffColumnSpec, ...]], list[str]]:
    """Load and validate all `sql/gold/schema/outward/*.json` outward contract files."""
    outward_dir = sql_dir / "gold" / "schema" / "outward"
    if not outward_dir.is_dir():
        return {}, [f"Missing outward view contract directory: {outward_dir}"]
    actual = {p.stem for p in outward_dir.glob("*.json")}
    expected = set(OUTWARD_CONTRACT_VIEWS)
    errs: list[str] = []
    if actual != expected:
        errs.append(
            f"sql/gold/schema/outward/ mismatch: missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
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
            spec, col_errs = validate_schema_column(vname, item, seen)
            errs.extend(col_errs)
            if spec is not None:
                specs.append(spec)
        schemas[vname] = tuple(specs)
    return schemas, errs


def validate_outward_view_contracts(
    sql_dir: Path,
    gold_stmts: Sequence[tuple[str, str]],
    *,
    mode: str,
) -> tuple[int, list[str]]:
    """Verify exact projection-column parity for versioned outward views against JSON contracts."""
    schemas, errs = load_outward_view_schemas(sql_dir)
    total_cols = sum(len(cols) for cols in schemas.values())
    if not schemas:
        return total_cols, errs
    found_views: dict[str, tuple[str, list[str]]] = {}
    for label, stmt in gold_stmts:
        vm = _VIEW_NAME_RE.match(stmt)
        if vm is None:
            continue
        vshort = vm.group(1).rsplit(".", 1)[-1].lower()
        if vshort in schemas:
            found_views[vshort] = (label, extract_top_level_select_aliases(stmt))
    required = _OUTWARD_VIEWS_BY_MODE.get(mode, ())
    for vname in required:
        if vname not in found_views:
            errs.append(f"Mode {mode!r} missing required outward contract view `{vname}`")
    for vname, (label, actual_cols) in sorted(found_views.items()):
        expected_cols = [c.name for c in schemas[vname]]
        if actual_cols != expected_cols:
            errs.append(
                f"{label}: outward contract view {vname} drifted from sql/gold/schema/outward/{vname}.json "
                f"(extra={sorted(set(actual_cols) - set(expected_cols))}, "
                f"missing={sorted(set(expected_cols) - set(actual_cols))})"
            )
    return total_cols, errs


def check_gold_hub_statement_safety(label: str, stmt: str) -> list[str]:
    """Enforce strict text-free, tenant-free, eval_results-free Gold Hub boundary (`ADR-054`, `ADR-055`)."""
    errs: list[str] = []
    code_upper = _strip_single_quoted_literals(stmt).upper()
    view_match = _VIEW_NAME_RE.match(stmt)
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
    if _FORBIDDEN_HUB_EVAL_RESULTS_RE.search(code_upper):
        errs.append(
            f"{label}: gold-hub views and tables must read gold_handoff_eval_verdicts via v_eval_verdicts_text_free, not eval_results"
        )
    if view_match is not None and _FORBIDDEN_HUB_SME_LABELS_RE.search(code_upper):
        errs.append(f"{label}: gold-hub views must read gold_handoff_sme_labels, not sme_labels")
    if view_match is not None and _FORBIDDEN_HUB_BQ_JOBS_RE.search(code_upper):
        errs.append(
            f"{label}: gold-hub views must read gold_handoff_bq_query_jobs, not bq_query_jobs"
        )
    return errs


_CREATE_OBJ_RE = re.compile(
    r"(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?(?:EXTERNAL\s+)?"
    r"(?:TABLE\s+FUNCTION|TABLE|VIEW|PROCEDURE|FUNCTION|MODEL)\s+"
    r"(?:IF\s+NOT\s+EXISTS\s+)?`([a-zA-Z0-9_-]+\.[a-zA-Z0-9_]+\.[a-zA-Z0-9_]+)`"
)
_THREE_PART_REF_RE = re.compile(r"`([a-zA-Z0-9_-]+\.[a-zA-Z0-9_]+\.[a-zA-Z0-9_]+)`")
_WITH_CONN_RE = re.compile(
    r"(?is)\bWITH\s+CONNECTION\s+`([a-zA-Z0-9_-]+\.[a-zA-Z0-9_]+\.[a-zA-Z0-9_]+)`"
)
_LINE_COMMENT_RE = re.compile(r"(?:--[^\n]*|#[^\n]*)")
_BLOCK_COMMENT_RE = re.compile(r"/\*[\s\S]*?\*/")


def _strip_comments_and_literals(sql: str) -> str:
    no_block = _BLOCK_COMMENT_RE.sub(" ", sql)
    no_line = _LINE_COMMENT_RE.sub(" ", no_block)
    return _strip_single_quoted_literals(no_line)


def _qualify_external_table(project_id: str, dataset_or_path: str, table_id: str) -> str:
    cleaned = dataset_or_path.strip()
    if "." in cleaned:
        return f"{cleaned}.{table_id}".lower()
    return f"{project_id}.{cleaned}.{table_id}".lower()


def validate_mode_dependency_closure(
    stmts: Sequence[tuple[str, str]],
    settings: DeploySettings,
) -> list[str]:
    """Verify every referenced 3-part BigQuery object is created earlier in `stmts` or is a declared external input."""
    proj = settings.project_id.lower()
    external_allowed: set[str] = set()
    if settings.mode != "gold-hub":
        external_allowed.update(
            {
                _qualify_external_table(proj, settings.traces_dataset_id, "_AllSpans"),
                _qualify_external_table(proj, settings.logs_dataset_id, "_AllLogs"),
                _qualify_external_table(
                    proj, settings.platform_traces_dataset_id, settings.platform_traces_table_id
                ),
                _qualify_external_table(
                    proj, settings.platform_logs_dataset_id, settings.platform_logs_table_id
                ),
                f"{proj}.{settings.connection_id}".lower(),
            }
        )
    created: set[str] = set()
    errs: list[str] = []
    for label, stmt in stmts:
        cleaned = _strip_comments_and_literals(stmt).strip()
        create_m = _CREATE_OBJ_RE.match(cleaned)
        created_obj = create_m.group(1).lower() if create_m is not None else None
        scan_region = cleaned[create_m.end() :] if create_m is not None else cleaned
        scan_region = _WITH_CONN_RE.sub(" ", scan_region)
        for ref_m in _THREE_PART_REF_RE.finditer(scan_region):
            ref = ref_m.group(1).lower()
            if ref not in created and ref not in external_allowed:
                errs.append(
                    f"{label}: mode={settings.mode!r} references undeclared or out-of-order object `{ref}`"
                )
        if created_obj is not None:
            created.add(created_obj)
    return errs
