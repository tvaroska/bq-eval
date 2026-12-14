"""Silver + Gold SQL bootstrap entry points and offline validator (`ADR-048`, `ADR-049`, `ADR-056`).

The SQL itself is rendered by `bq_eval.core.engine.sql_render`, shared with the offline runner.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.sql_manifest import manifest_paths_for_mode
from bq_eval.core.engine.resources import resolve_packaged_data
from bq_eval.core.engine.sql_render import bootstrap_statements, render_sql
from bq_eval.core.engine.sql_text import (
    skip_sql_token_or_comment,
    strip_leading_sql_comments,
    tokenize_sql,
)
from bq_eval.deploy.contract.bootstrap import BootstrapValidationReport
from bq_eval.deploy.engine.handoff_contract import (
    check_gold_hub_statement_safety,
    validate_handoff_contracts,
    validate_manifest_invariants,
)
from bq_eval.deploy.engine.silver_deploy import (
    SilverValidationAccumulator,
    validate_silver_statements_offline,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_SQL_DIR = resolve_packaged_data("sql")

GOLD_SQL_ORDER: tuple[str, ...] = manifest_paths_for_mode("gold", layer="gold")
REGIONAL_EVAL_GOLD_SQL_ORDER: tuple[str, ...] = manifest_paths_for_mode(
    "regional-eval", layer="gold"
)
GOLD_HUB_SQL_ORDER: tuple[str, ...] = manifest_paths_for_mode("gold-hub", layer="gold")

_UNRESOLVED_TOKEN_RE = re.compile(r"\$\{[A-Z0-9_]+\}|YOUR_GENAI_PAYLOAD_BUCKET")

SKIP_DRY_RUN_PREFIXES: tuple[str, ...] = (
    "CREATE SCHEMA",
    "CREATE EXTERNAL TABLE",
    "CREATE MODEL",
    "CREATE OR REPLACE FUNCTION",
    "CREATE FUNCTION",
    "CREATE OR REPLACE PROCEDURE",
    "CREATE PROCEDURE",
    "CREATE OR REPLACE ROW ACCESS POLICY",
    "CREATE ROW ACCESS POLICY",
    "ALTER TABLE",
)

ALLOWED_BOOTSTRAP_PREFIXES: tuple[str, ...] = (
    "CREATE SCHEMA",
    "CREATE TABLE",
    "CREATE OR REPLACE TABLE",
    "CREATE EXTERNAL TABLE",
    "CREATE OR REPLACE TABLE FUNCTION",
    "CREATE TABLE FUNCTION",
    "CREATE OR REPLACE FUNCTION",
    "CREATE FUNCTION",
    "CREATE OR REPLACE VIEW",
    "CREATE VIEW",
    "CREATE MODEL",
    "CREATE OR REPLACE PROCEDURE",
    "CREATE PROCEDURE",
    "CREATE OR REPLACE ROW ACCESS POLICY",
    "CREATE ROW ACCESS POLICY",
    "ALTER TABLE",
    "MERGE INTO",
)

_VIEW_NAME_RE = re.compile(
    r"(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+`?([a-zA-Z0-9_.-]+)`?\s+AS\b"
)


def should_skip_dry_run_statement(statement: str) -> bool:
    """Return True for DDL/procedure statements skipped in `bq query --dry_run`."""
    cleaned = strip_leading_sql_comments(statement)
    if not cleaned:
        return True
    upper = cleaned.upper()
    return any(upper.startswith(prefix) for prefix in SKIP_DRY_RUN_PREFIXES)


def substitute_sql_parameters(
    sql: str,
    settings: DeploySettings,
) -> str:
    """Render parameterized Silver + Gold BigQuery SQL using a validated `DeploySettings`."""
    return render_sql(sql, settings)


def render_bootstrap_statements(
    settings: DeploySettings,
    *,
    sql_dir: Path | None = None,
) -> list[tuple[str, str]]:
    """Build ordered `(label, sql_statement)` list for `silver`, `regional-eval`, `gold-hub`, or `gold`."""
    return bootstrap_statements(settings, sql_dir)


def _has_balanced_delimiters(stmt: str) -> bool:
    paren_depth = 0
    i, n = 0, len(stmt)
    while i < n:
        skipped = skip_sql_token_or_comment(stmt, i)
        if skipped is not None:
            if skipped == -1:
                return False
            i = skipped
            continue
        if stmt[i] == "(":
            paren_depth += 1
        elif stmt[i] == ")":
            paren_depth -= 1
            if paren_depth < 0:
                return False
        i += 1
    return paren_depth == 0


def _allowed_four_part_lakehouse_refs(settings: DeploySettings) -> frozenset[str]:
    proj = settings.project_id.lower()
    allowed: set[str] = set()
    for ds_or_path, tbl in (
        (settings.traces_dataset_id, "_AllSpans"),
        (settings.logs_dataset_id, "_AllLogs"),
        (settings.platform_traces_dataset_id, settings.platform_traces_table_id),
        (settings.platform_logs_dataset_id, settings.platform_logs_table_id),
    ):
        if "." in ds_or_path:
            allowed.add(f"{proj}.{ds_or_path}.{tbl}".lower())
    for tbl_ref in settings.lakehouse_catalog_tables:
        allowed.add(tbl_ref.lower())
    return frozenset(allowed)


def _validate_backtick_identifiers(
    label: str,
    stmt: str,
    *,
    allowed_four_part: frozenset[str] = frozenset(),
) -> list[str]:
    errs: list[str] = []
    upper_stmt = strip_leading_sql_comments(stmt).upper()
    is_create_schema = upper_stmt.startswith("CREATE SCHEMA")
    for tok_kind, tok_val in tokenize_sql(stmt, mask_literals=True):
        if tok_kind != "bt":
            continue
        inner = tok_val[1:-1]
        if not inner or any(ch.isspace() for ch in inner):
            errs.append(f"{label}: malformed or whitespace-bearing identifier ({tok_val!r})")
            continue
        parts = inner.split(".")
        if any(not p for p in parts):
            errs.append(f"{label}: empty segment in BigQuery identifier ({tok_val!r})")
            continue
        if is_create_schema and len(parts) > 2:
            errs.append(
                f"{label}: invalid {len(parts)}-part schema identifier ({tok_val!r}); expected <= 2 parts"
            )
            continue
        is_info_schema = len(parts) == 4 and parts[2].upper() == "INFORMATION_SCHEMA"
        is_allowed_lakehouse = len(parts) == 4 and inner.lower() in allowed_four_part
        if len(parts) >= 4 and not is_info_schema and not is_allowed_lakehouse:
            errs.append(
                f"{label}: invalid {len(parts)}-part BigQuery identifier ({tok_val!r}); expected <= 3 parts"
            )
    return errs


def _detect_view_cycles(views: dict[str, str]) -> list[str]:
    view_names = set(views)
    deps: dict[str, set[str]] = {}
    for vname, body in views.items():
        refs = {
            m.group(1)
            for m in re.finditer(r"`([a-zA-Z0-9_.-]+)`", body)
            if m.group(1) in view_names and m.group(1) != vname
        }
        deps[vname] = refs
    in_deg = {k: len(v) for k, v in deps.items()}
    ready = sorted(k for k, d in in_deg.items() if d == 0)
    visited: set[str] = set()
    while ready:
        cur = ready.pop(0)
        visited.add(cur)
        for cand, refs in deps.items():
            if cur in refs:
                in_deg[cand] -= 1
                if in_deg[cand] == 0:
                    ready.append(cand)
                    ready.sort()
    return sorted(view_names - visited)


def _validate_gold_statements_offline(
    gold_stmts: Sequence[tuple[str, str]],
    *,
    views: dict[str, str],
    enforce_all_open_only: bool = False,
) -> list[str]:
    errors: list[str] = []
    for label, stmt in gold_stmts:
        upper = stmt.upper()
        if "CREATE OR REPLACE TABLE FUNCTION" in upper or "CREATE OR REPLACE FUNCTION" in upper:
            body_bytes = len(stmt.encode("utf-8"))
            if body_bytes > 32_768:
                errors.append(
                    f"{label}: BigQuery routine body {body_bytes} B exceeds 32,768 B limit"
                )
        if enforce_all_open_only:
            errors.extend(check_gold_hub_statement_safety(label, stmt))
    cycles = _detect_view_cycles(views)
    if cycles:
        errors.append(f"Cyclic view dependency detected: {cycles}")
    return errors


def validate_bootstrap_offline(
    settings: DeploySettings | None = None,
    *,
    sql_dir: Path | None = None,
) -> tuple[BootstrapValidationReport, list[tuple[str, str]]]:
    """Validate rendered `silver`, `regional-eval`, `gold-hub`, or `gold` SQL offline (zero GCP credentials)."""
    cfg = settings if settings is not None else DeploySettings()
    resolved_sql_dir = sql_dir if sql_dir is not None else resolve_packaged_data("sql")
    stmts = render_bootstrap_statements(cfg, sql_dir=resolved_sql_dir)
    unresolved: set[str] = set()
    errors: list[str] = []
    views: dict[str, str] = {}
    checked = 0
    skipped = 0

    allowed_four_part = _allowed_four_part_lakehouse_refs(cfg)
    for label, stmt in stmts:
        for m in _UNRESOLVED_TOKEN_RE.finditer(stmt):
            unresolved.add(m.group(0))
        if not any(stmt.upper().startswith(p) for p in ALLOWED_BOOTSTRAP_PREFIXES):
            errors.append(f"{label}: unsupported statement prefix ({stmt[:48]!r})")
        if not _has_balanced_delimiters(stmt):
            errors.append(f"{label}: unbalanced SQL quotes, backticks, or parentheses")
        errors.extend(
            _validate_backtick_identifiers(label, stmt, allowed_four_part=allowed_four_part)
        )
        if should_skip_dry_run_statement(stmt):
            skipped += 1
        else:
            checked += 1
        vm = _VIEW_NAME_RE.match(stmt)
        if vm is not None:
            views[vm.group(1)] = stmt

    errors.extend(validate_manifest_invariants(resolved_sql_dir, settings=cfg))

    if cfg.mode == "gold-hub":
        gold_errors = list(errors)
        gold_errors.extend(
            _validate_gold_statements_offline(stmts, views=views, enforce_all_open_only=True)
        )
        handoff_cols, handoff_errs = validate_handoff_contracts(
            resolved_sql_dir, stmts, require_staging_writers=False
        )
        gold_errors.extend(handoff_errs)
        return (
            BootstrapValidationReport(
                mode="gold-hub",
                project_id=cfg.project_id,
                dataset_id=cfg.dataset_id,
                connection_id=cfg.connection_id,
                payload_uri_pattern=cfg.payload_uri_pattern,
                statement_count=len(stmts),
                checked_count=checked,
                skipped_count=skipped,
                schema_column_count=handoff_cols,
                unresolved_placeholders=tuple(sorted(unresolved)),
                errors=tuple(gold_errors),
            ),
            stmts,
        )

    silver_stmts = [pair for pair in stmts if pair[0].startswith("silver/")]
    silver_report = validate_silver_statements_offline(
        sql_dir=resolved_sql_dir,
        stmts=silver_stmts,
        settings=cfg,
        acc=SilverValidationAccumulator(
            unresolved=unresolved,
            errors=errors,
            checked=checked,
            skipped=skipped,
        ),
    )
    if cfg.mode == "silver":
        return silver_report, stmts

    gold_stmts = [pair for pair in stmts if not pair[0].startswith("silver/")]
    gold_errors = list(silver_report.errors)
    gold_errors.extend(_validate_gold_statements_offline(gold_stmts, views=views))
    _, handoff_errs = validate_handoff_contracts(
        resolved_sql_dir, gold_stmts, require_staging_writers=True
    )
    gold_errors.extend(handoff_errs)
    report = BootstrapValidationReport(
        mode=cfg.mode,
        project_id=cfg.project_id,
        dataset_id=cfg.dataset_id,
        connection_id=cfg.connection_id,
        payload_uri_pattern=silver_report.payload_uri_pattern,
        statement_count=len(stmts),
        checked_count=checked,
        skipped_count=skipped,
        schema_column_count=silver_report.schema_column_count,
        unresolved_placeholders=tuple(sorted(unresolved)),
        errors=tuple(gold_errors),
    )
    return report, stmts
