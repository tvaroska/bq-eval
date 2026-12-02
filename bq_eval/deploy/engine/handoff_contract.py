"""Exact-column schema contract validator and Gold Hub safety guards (`ADR-055`)."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from pathlib import Path

from bq_eval.core.contract.handoff import (
    FORBIDDEN_HANDOFF_COLUMNS,
    HANDOFF_PROVENANCE_COLUMNS,
    HANDOFF_SCHEMA_TABLES,
    STAGED_HANDOFF_TABLES,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
)
from bq_eval.core.contract.sql_manifest import (
    OUTWARD_CONTRACT_VIEWS as OUTWARD_CONTRACT_VIEWS,
)
from bq_eval.core.engine.manifest_validator import (
    validate_manifest_invariants as validate_manifest_invariants,
)
from bq_eval.deploy.contract.bootstrap import DeploySettings
from bq_eval.deploy.engine.silver_deploy import extract_top_level_select_aliases

_SNAKE_CASE_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_ALLOWED_BQ_TYPES: frozenset[str] = frozenset(
    {"STRING", "INT64", "FLOAT64", "BOOL", "TIMESTAMP", "DATE", "JSON"}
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


def _split_top_level_commas(body: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    in_sq = False
    start = 0
    for idx, ch in enumerate(body):
        if ch == "'" and (idx == 0 or body[idx - 1] != "\\"):
            in_sq = not in_sq
        elif not in_sq:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth = max(0, depth - 1)
            elif ch == "," and depth == 0:
                piece = body[start:idx].strip()
                if piece:
                    parts.append(piece)
                start = idx + 1
    tail = body[start:].strip()
    if tail:
        parts.append(tail)
    return parts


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
    for raw_col in _split_top_level_commas(col_block):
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


def _validate_one_column(
    table_name: str,
    item: object,
    seen: set[str],
) -> tuple[HandoffColumnSpec | None, list[str]]:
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
        spec, col_errs = _validate_one_column(table_name, item, seen)
        errs.extend(col_errs)
        if spec is not None:
            specs.append(spec)
    if table_name in TRANSFERRED_HANDOFF_TABLES:
        leading = tuple(spec.name for spec in specs[: len(HANDOFF_PROVENANCE_COLUMNS)])
        if leading != HANDOFF_PROVENANCE_COLUMNS:
            errs.append(
                f"{table_name}: must lead with provenance columns {HANDOFF_PROVENANCE_COLUMNS}, got {leading}"
            )
    return tuple(specs), errs


def load_handoff_schemas(
    sql_dir: Path,
) -> tuple[dict[str, tuple[HandoffColumnSpec, ...]], list[str]]:
    """Load and validate all `sql/gold/schema/gold_handoff_*.json` contract files."""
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
    written_staged: set[str] = set()
    verdicts_view_checked = False
    for label, stmt in gold_stmts:
        for tname, target_cols, select_cols in parse_insert_statements(stmt):
            if tname not in schemas:
                continue
            written_staged.add(tname)
            errs.extend(
                _check_insert_columns(
                    label, tname, target_cols, select_cols, [c.name for c in schemas[tname]]
                )
            )
        vm = _VIEW_NAME_RE.match(stmt)
        if vm is not None and vm.group(1).rsplit(".", 1)[-1].lower() == "v_eval_verdicts_text_free":
            verdicts_view_checked = True
            expected_verdict_cols = [
                c.name
                for c in schemas.get("gold_handoff_eval_verdicts", ())
                if c.name not in {"window_from_time", "window_to_time"}
            ]
            if extract_top_level_select_aliases(stmt) != expected_verdict_cols:
                errs.append(
                    f"{label}: v_eval_verdicts_text_free columns drifted from gold_handoff_eval_verdicts.json"
                )
    if require_staging_writers:
        missing_writers = sorted(set(STAGED_HANDOFF_TABLES) - written_staged)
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
            spec, col_errs = _validate_one_column(vname, item, seen)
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


def hub_relation_overrides(hub_mode: bool) -> dict[str, str]:
    """Return relation placeholders routing regional open/eval sources vs Hub hand-off tables."""
    ho = "${PROJECT_ID}.${GOLD_HANDOFF_DATASET}"
    if hub_mode:
        return {
            "VERDICTS_SOURCE_RELATION": f"{ho}.gold_handoff_eval_verdicts",
            "VERDICTS_SOURCE_REGION_EXPR": "source_region",
            "SME_LABELS_RELATION": f"{ho}.gold_handoff_sme_labels",
            "SME_LABELS_SOURCE_REGION_EXPR": "source_region",
            "BQ_QUERY_JOBS_RELATION": f"{ho}.gold_handoff_bq_query_jobs",
            "BQ_QUERY_JOBS_EFFECTIVE_RELATION": f"{ho}.gold_handoff_bq_query_jobs",
            "TRACE_WATERFALL_SOURCE": f"`{ho}.gold_handoff_open_waterfall`",
            "STAGED_OPEN_KPI_RELATION": f"{ho}.gold_handoff_open_kpi",
            "REQUEST_RECONCILIATION_RELATION": f"{ho}.gold_handoff_request_reconciliation",
            "NUDGE_EVENTS_SOURCE": f"`{ho}.gold_handoff_nudge_events`",
            "TRACE_EFF_TIER_RELATION": "agent_eval.v_hub_app_effective_risk_tier",
            "BURST_METRICS_RELATION": f"{ho}.gold_handoff_burst_metrics_1m",
            "APP_REGISTRY_RELATION": f"{ho}.gold_handoff_app_registry",
            "APP_REGISTRY_SOURCE_REGION_EXPR": "source_region",
            "HANDOFF_SOURCE_REGION_EXPR": "source_region",
            "CAPACITY_POOLS_RELATION": f"{ho}.gold_handoff_capacity_pools",
            "CAPACITY_ALLOCATIONS_RELATION": f"{ho}.gold_handoff_capacity_allocations",
            "ALLOWED_MODELS_RELATION": f"{ho}.gold_handoff_allowed_models",
            "WORKLOAD_THRESHOLDS_RELATION": f"{ho}.gold_handoff_workload_thresholds",
        }
    return {
        "VERDICTS_SOURCE_RELATION": "agent_eval.eval_results",
        "VERDICTS_SOURCE_REGION_EXPR": "'${SOURCE_REGION}'",
        "SME_LABELS_RELATION": "agent_eval.sme_labels",
        "SME_LABELS_SOURCE_REGION_EXPR": "'${SOURCE_REGION}'",
        "BQ_QUERY_JOBS_RELATION": "agent_eval.bq_query_jobs",
        "BQ_QUERY_JOBS_EFFECTIVE_RELATION": "agent_eval.v_regional_bq_query_jobs",
        "TRACE_WATERFALL_SOURCE": (
            "`agent_eval.gold_trace_waterfall`("
            "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), "
            "CURRENT_TIMESTAMP())"
        ),
        "STAGED_OPEN_KPI_RELATION": "agent_eval.gold_staged_open_kpi",
        "REQUEST_RECONCILIATION_RELATION": "agent_eval.v_regional_inference_request_reconciliation",
        "NUDGE_EVENTS_SOURCE": (
            "`${PROJECT_ID}.${SILVER_OPEN_DATASET}.events_open`("
            "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL ${GOLD_LOOKBACK_HOURS} HOUR), "
            "CURRENT_TIMESTAMP())"
        ),
        "TRACE_EFF_TIER_RELATION": "agent_eval.v_regional_app_effective_risk_tier",
        "BURST_METRICS_RELATION": "${PROJECT_ID}.${SILVER_OPEN_DATASET}.burst_metrics_1m",
        "APP_REGISTRY_RELATION": "${PROJECT_ID}.${SILVER_REF_DATASET}.app_registry",
        "APP_REGISTRY_SOURCE_REGION_EXPR": "'${SOURCE_REGION}'",
        "HANDOFF_SOURCE_REGION_EXPR": "'${SOURCE_REGION}'",
        "CAPACITY_POOLS_RELATION": "${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_pools",
        "CAPACITY_ALLOCATIONS_RELATION": "${PROJECT_ID}.${SILVER_REF_DATASET}.capacity_allocations",
        "ALLOWED_MODELS_RELATION": "${PROJECT_ID}.${SILVER_REF_DATASET}.allowed_models",
        "WORKLOAD_THRESHOLDS_RELATION": "agent_eval.workload_thresholds",
    }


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
