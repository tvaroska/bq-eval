"""Silver + Gold SQL bootstrap entry points and offline validator (`ADR-048`, `ADR-049`, `ADR-056`).

The SQL itself is rendered by `bq_eval.core.engine.sql_render`, shared with the offline runner.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from pathlib import Path
from typing import Unpack

from bq_eval.core.contract.deploy_settings import DeploySettings, DeploySettingsOverrides
from bq_eval.core.contract.sql_manifest import (
    manifest_open_only_gold_paths,
    manifest_paths_for_mode,
)
from bq_eval.core.engine.resources import resolve_packaged_data
from bq_eval.core.engine.sql_render import bootstrap_statements, render_sql
from bq_eval.core.engine.sql_text import skip_sql_token_or_comment, strip_leading_sql_comments
from bq_eval.deploy.contract.bootstrap import BootstrapValidationReport
from bq_eval.deploy.engine.handoff_contract import (
    check_gold_hub_statement_safety,
    validate_handoff_contracts,
    validate_manifest_invariants,
    validate_mode_dependency_closure,
    validate_outward_view_contracts,
)
from bq_eval.deploy.engine.silver_deploy import (
    resolve_deploy_settings,
    validate_silver_statements_offline,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_SQL_DIR = resolve_packaged_data("sql")

GOLD_SQL_ORDER: tuple[str, ...] = manifest_paths_for_mode("gold", layer="gold")
REGIONAL_EVAL_GOLD_SQL_ORDER: tuple[str, ...] = manifest_paths_for_mode(
    "regional-eval", layer="gold"
)
GOLD_HUB_SQL_ORDER: tuple[str, ...] = manifest_paths_for_mode("gold-hub", layer="gold")
_OPEN_ONLY_GOLD_FILES: frozenset[str] = manifest_open_only_gold_paths()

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
    *,
    settings: DeploySettings | None = None,
    **overrides: Unpack[DeploySettingsOverrides],
) -> str:
    """Render parameterized Silver + Gold BigQuery SQL using a validated `DeploySettings`."""
    if settings is None and "project_id" not in overrides:
        raise TypeError("substitute_sql_parameters requires `project_id` or `settings`.")
    return render_sql(sql, resolve_deploy_settings(settings, **overrides))


def render_bootstrap_statements(
    *,
    settings: DeploySettings | None = None,
    sql_dir: Path | None = None,
    **overrides: Unpack[DeploySettingsOverrides],
) -> list[tuple[str, str]]:
    """Build ordered `(label, sql_statement)` list for `silver`, `regional-eval`, `gold-hub`, or `gold`."""
    if settings is None and "project_id" not in overrides:
        raise TypeError("render_bootstrap_statements requires `project_id` or `settings`.")
    return bootstrap_statements(resolve_deploy_settings(settings, **overrides), sql_dir)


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
    settings: DeploySettings,
    views: dict[str, str],
    enforce_all_open_only: bool = False,
) -> list[str]:
    errors: list[str] = []
    p = settings.project_id
    forbidden_open_refs = [
        f"{p}.{settings.silver_restricted_dataset}.",
        f"{p}.{settings.silver_internal_dataset}.",
        f"{p}.{settings.gold_internal_dataset}.",
        f"{p}.{settings.traces_dataset_id}.",
        f"{p}.{settings.logs_dataset_id}.",
        "shape3_payloads",
    ]
    if enforce_all_open_only:
        forbidden_open_refs.extend(
            (
                f"{p}.{settings.silver_open_dataset}.",
                f"{p}.{settings.silver_ref_dataset}.",
            )
        )
    for label, stmt in gold_stmts:
        upper = stmt.upper()
        if "CREATE OR REPLACE TABLE FUNCTION" in upper or "CREATE OR REPLACE FUNCTION" in upper:
            body_bytes = len(stmt.encode("utf-8"))
            if body_bytes > 32_768:
                errors.append(
                    f"{label}: BigQuery routine body {body_bytes} B exceeds 32,768 B limit"
                )
        rel_file = label.split("#", 1)[0]
        if enforce_all_open_only or rel_file in _OPEN_ONLY_GOLD_FILES:
            errors.extend(
                f"{label}: open-only Gold file must never reference {forbidden!r}"
                for forbidden in forbidden_open_refs
                if forbidden in stmt
            )
        if enforce_all_open_only:
            errors.extend(check_gold_hub_statement_safety(label, stmt))
    cycles = _detect_view_cycles(views)
    if cycles:
        errors.append(f"Cyclic view dependency detected: {cycles}")
    return errors


def validate_bootstrap_offline(
    *,
    settings: DeploySettings | None = None,
    sql_dir: Path | None = None,
    **overrides: Unpack[DeploySettingsOverrides],
) -> tuple[BootstrapValidationReport, list[tuple[str, str]]]:
    """Validate rendered `silver`, `regional-eval`, `gold-hub`, or `gold` SQL offline (zero GCP credentials)."""
    cfg = resolve_deploy_settings(settings, **overrides)
    resolved_sql_dir = sql_dir if sql_dir is not None else resolve_packaged_data("sql")
    stmts = render_bootstrap_statements(settings=cfg, sql_dir=resolved_sql_dir)
    unresolved: set[str] = set()
    errors: list[str] = []
    views: dict[str, str] = {}
    checked = 0
    skipped = 0

    for label, stmt in stmts:
        for m in _UNRESOLVED_TOKEN_RE.finditer(stmt):
            unresolved.add(m.group(0))
        if not any(stmt.upper().startswith(p) for p in ALLOWED_BOOTSTRAP_PREFIXES):
            errors.append(f"{label}: unsupported statement prefix ({stmt[:48]!r})")
        if not _has_balanced_delimiters(stmt):
            errors.append(f"{label}: unbalanced SQL quotes, backticks, or parentheses")
        if should_skip_dry_run_statement(stmt):
            skipped += 1
        else:
            checked += 1
        vm = _VIEW_NAME_RE.match(stmt)
        if vm is not None:
            views[vm.group(1)] = stmt

    errors.extend(validate_manifest_invariants(resolved_sql_dir))
    errors.extend(validate_mode_dependency_closure(stmts, cfg))

    if cfg.mode == "gold-hub":
        gold_errors = list(errors)
        gold_errors.extend(
            _validate_gold_statements_offline(
                stmts, settings=cfg, views=views, enforce_all_open_only=True
            )
        )
        handoff_cols, handoff_errs = validate_handoff_contracts(
            resolved_sql_dir, stmts, require_staging_writers=False
        )
        gold_errors.extend(handoff_errs)
        _, outward_errs = validate_outward_view_contracts(resolved_sql_dir, stmts, mode=cfg.mode)
        gold_errors.extend(outward_errs)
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
        project_id=cfg.project_id,
        silver_internal_dataset=cfg.silver_internal_dataset,
        silver_open_dataset=cfg.silver_open_dataset,
        silver_restricted_dataset=cfg.silver_restricted_dataset,
        connection_id=cfg.connection_id,
        payload_bucket=cfg.effective_payload_bucket,
        shape3_prefix=cfg.shape3_prefix,
        unresolved=unresolved,
        errors=errors,
        checked=checked,
        skipped=skipped,
    )
    if cfg.mode == "silver":
        return silver_report, stmts

    gold_stmts = [pair for pair in stmts if not pair[0].startswith("silver/")]
    gold_errors = list(silver_report.errors)
    gold_errors.extend(_validate_gold_statements_offline(gold_stmts, settings=cfg, views=views))
    _, handoff_errs = validate_handoff_contracts(
        resolved_sql_dir, gold_stmts, require_staging_writers=True
    )
    gold_errors.extend(handoff_errs)
    _, outward_errs = validate_outward_view_contracts(resolved_sql_dir, gold_stmts, mode=cfg.mode)
    gold_errors.extend(outward_errs)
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
