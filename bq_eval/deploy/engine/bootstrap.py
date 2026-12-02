"""Zero-manual-edit Silver + Gold SQL bootstrap renderer and offline validator (`ADR-048`, `ADR-049`, `ADR-056`)."""

from __future__ import annotations

import re
from collections.abc import Sequence
from pathlib import Path
from typing import Unpack

from bq_eval.core.contract.sql_manifest import (
    manifest_entries_for_mode,
    manifest_open_only_gold_paths,
    manifest_paths_for_mode,
)
from bq_eval.core.engine.resources import resolve_packaged_data
from bq_eval.core.engine.sql_eval import (
    OUTCOME_BINDING_HUB,
    SUMMARY_BINDING_HUB,
    render_calibrated_summary_sql,
    render_outcome_rollup_sql_variants,
    summary_bindings_for_mode,
)
from bq_eval.deploy.contract.bootstrap import (
    BootstrapValidationReport,
    DeploySettings,
    DeploySettingsOverrides,
)
from bq_eval.deploy.engine.handoff_contract import (
    check_gold_hub_statement_safety,
    hub_relation_overrides,
    validate_handoff_contracts,
    validate_manifest_invariants,
    validate_mode_dependency_closure,
    validate_outward_view_contracts,
)
from bq_eval.deploy.engine.silver_deploy import (
    SILVER_SQL_ORDER,
    render_silver_params,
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

_PREFIX_RE = re.compile(r"^[a-zA-Z0-9_./-]*$")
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


def normalize_payload_prefix(prefix: str) -> str:
    """Normalize a GCS object prefix (`''` or trailing `'/'`, never leading `'/'`)."""
    cleaned = prefix.strip().lstrip("/")
    if not _PREFIX_RE.fullmatch(cleaned) or ".." in cleaned:
        raise ValueError(f"Invalid payload_prefix {prefix!r}")
    if cleaned and not cleaned.endswith("/"):
        cleaned = f"{cleaned}/"
    return cleaned


def strip_leading_sql_comments(sql: str) -> str:
    """Strip leading whitespace, `--`/`#` line comments, and `/* ... */` block comments."""
    i, n = 0, len(sql)
    while i < n:
        if sql[i].isspace():
            i += 1
        elif sql.startswith("--", i) or sql.startswith("#", i):
            nl = sql.find("\n", i)
            i = n if nl == -1 else nl + 1
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            if end == -1:
                return ""
            i = end + 2
        else:
            break
    return sql[i:].strip()


def _advance_word_depth(
    word: str, next_word: str, block_depth: int, case_depth: int
) -> tuple[int, int]:
    if word == "CASE":
        return block_depth, case_depth + 1
    if word == "BEGIN":
        return (block_depth + 1 if next_word != "TRANSACTION" else block_depth), case_depth
    if word == "END":
        if next_word in {"IF", "LOOP", "WHILE", "FOR"}:
            return block_depth, case_depth
        if case_depth > 0:
            return block_depth, case_depth - 1
        return max(0, block_depth - 1), case_depth
    return block_depth, case_depth


def _skip_quoted_literal(sql: str, i: int) -> int:
    """Advance past a triple-quoted or single/double-quoted BigQuery string literal."""
    n = len(sql)
    offset = 1 if sql[i] in {"r", "R", "b", "B"} else 0
    if sql.startswith('"""', i + offset) or sql.startswith("'''", i + offset):
        delim = sql[i + offset : i + offset + 3]
        end_tq = sql.find(delim, i + offset + 3)
        return -1 if end_tq == -1 else end_tq + 3
    quote = sql[i]
    j = i + 1
    while j < n:
        if sql[j] == "\\":
            j += 2
            continue
        if sql[j] == quote:
            return j + 1
        j += 1
    return -1


def _skip_sql_token_or_comment(sql: str, i: int) -> int | None:
    """Advance past a quoted literal, backtick identifier, or SQL comment if present."""
    n = len(sql)
    if sql.startswith("--", i) or sql.startswith("#", i):
        nl = sql.find("\n", i)
        return n if nl == -1 else nl + 1
    if sql.startswith("/*", i):
        end = sql.find("*/", i + 2)
        return -1 if end == -1 else end + 2
    is_prefixed_triple = sql[i] in {"r", "R", "b", "B"} and (
        sql.startswith('"""', i + 1) or sql.startswith("'''", i + 1)
    )
    if is_prefixed_triple or sql[i] in {"'", '"'}:
        return _skip_quoted_literal(sql, i)
    if sql[i] == "`":
        end_bt = sql.find("`", i + 1)
        return -1 if end_bt == -1 else end_bt + 1
    return None


def _read_identifier(sql: str, i: int) -> tuple[str, int]:
    n = len(sql)
    j = i + 1
    while j < n and (sql[j].isalnum() or sql[j] == "_"):
        j += 1
    return sql[i:j].upper(), j


def split_sql_statements_stdlib(sql: str) -> list[str]:
    """Split a multi-statement BigQuery SQL script without external dependencies."""
    stmts: list[str] = []
    n = len(sql)
    i = 0
    chunk_start = 0
    block_depth = 0
    case_depth = 0

    while i < n:
        skipped = _skip_sql_token_or_comment(sql, i)
        if skipped is not None:
            i = n if skipped == -1 else skipped
            continue
        ch = sql[i]
        if ch == ";" and block_depth == 0:
            stmt = strip_leading_sql_comments(sql[chunk_start:i])
            if stmt:
                stmts.append(stmt)
            chunk_start = i + 1
            i += 1
            continue
        if ch.isalpha() or ch == "_":
            word, j = _read_identifier(sql, i)
            if word in {"BEGIN", "END", "CASE"}:
                k = j
                while k < n and sql[k].isspace():
                    k += 1
                next_word = (
                    _read_identifier(sql, k)[0]
                    if k < n and (sql[k].isalpha() or sql[k] == "_")
                    else ""
                )
                block_depth, case_depth = _advance_word_depth(
                    word, next_word, block_depth, case_depth
                )
            i = j
            continue
        i += 1

    tail = strip_leading_sql_comments(sql[chunk_start:])
    if tail:
        stmts.append(tail)
    return stmts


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
    cfg = resolve_deploy_settings(settings, **overrides)
    silver_params = render_silver_params(settings=cfg)
    rendered = sql
    for key, val in hub_relation_overrides(cfg.effective_hub_mode).items():
        rendered = rendered.replace(f"${{{key}}}", val)
    rendered = (
        rendered.replace("${SUMMARY_TRACES_RELATION}", SUMMARY_BINDING_HUB.traces_relation)
        .replace("${SUMMARY_OUTCOMES_RELATION}", SUMMARY_BINDING_HUB.outcomes_relation)
        .replace("${SUMMARY_VERDICTS_RELATION}", SUMMARY_BINDING_HUB.verdicts_relation)
        .replace("${OUTCOME_SLICES_RELATION}", OUTCOME_BINDING_HUB.slices_relation)
        .replace("${OUTCOME_TRACES_RELATION}", OUTCOME_BINDING_HUB.traces_relation)
        .replace("${OUTCOME_VERDICTS_RELATION}", OUTCOME_BINDING_HUB.verdicts_relation)
        .replace("${OUTCOME_ROLLUP_RELATION}", OUTCOME_BINDING_HUB.rollup_view_name)
        .replace("${LIVE_OUTCOME_ROLLUP_RELATION}", OUTCOME_BINDING_HUB.rollup_view_name)
    )
    for key, val in silver_params.items():
        rendered = rendered.replace(f"${{{key}}}", val)
    rendered = (
        rendered.replace("${DATASET_ID}", cfg.dataset_id)
        .replace("${PREFIX}", cfg.normalized_payload_prefix)
        .replace("${GOLD_LOOKBACK_HOURS}", str(cfg.gold_lookback_hours))
        .replace("endpoint = 'gemini-3.8-flash'", f"endpoint = '{cfg.flash_judge_endpoint}'")
        .replace("endpoint = 'gemini-4-argon'", f"endpoint = '{cfg.argon_judge_endpoint}'")
    )
    valid_project = cfg.project_id
    valid_dataset = cfg.dataset_id
    rendered = rendered.replace("`agent_eval`", f"`{valid_project}.{valid_dataset}`")
    rendered = rendered.replace("`agent_eval_seed`", f"`{valid_project}.{cfg.seed_dataset_id}`")
    rendered = rendered.replace("`agent_eval.", f"`{valid_project}.{valid_dataset}.")
    rendered = rendered.replace("`agent_eval_seed.", f"`{valid_project}.{cfg.seed_dataset_id}.")
    rendered = rendered.replace("`obs_traces.", f"`{valid_project}.{cfg.traces_dataset_id}.")
    rendered = rendered.replace("`obs_logs.", f"`{valid_project}.{cfg.logs_dataset_id}.")
    return rendered


def _render_silver_sql_files(
    resolved_sql_dir: Path,
    silver_params: dict[str, str],
) -> list[tuple[str, str]]:
    ordered: list[tuple[str, str]] = []
    for rel_name in SILVER_SQL_ORDER:
        if rel_name == "silver/shape3.sql" and silver_params.get("SHAPE3_FORMAT") == "ICEBERG":
            rendered = (
                "CREATE EXTERNAL TABLE IF NOT EXISTS "
                "`${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.shape3_payloads`\n"
                "WITH CONNECTION `${PROJECT_ID}.${CONNECTION_ID}`\n"
                "OPTIONS (\n"
                "  format = 'ICEBERG',\n"
                "  uris = ['${SHAPE3_ICEBERG_METADATA_URI}']"
                "${SHAPE3_CACHE_OPTIONS}\n"
                ");\n"
            )
        else:
            rendered = (resolved_sql_dir / rel_name).read_text(encoding="utf-8")
        for key, val in silver_params.items():
            rendered = rendered.replace(f"${{{key}}}", val)
        for idx, stmt in enumerate(split_sql_statements_stdlib(rendered), start=1):
            ordered.append((f"{rel_name}#{idx}", stmt))
    return ordered


def render_bootstrap_statements(
    *,
    settings: DeploySettings | None = None,
    sql_dir: Path | None = None,
    **overrides: Unpack[DeploySettingsOverrides],
) -> list[tuple[str, str]]:
    """Build ordered `(label, sql_statement)` list for `silver`, `regional-eval`, `gold-hub`, or `gold`."""
    if settings is None and "project_id" not in overrides:
        raise TypeError("render_bootstrap_statements requires `project_id` or `settings`.")
    cfg = resolve_deploy_settings(settings, **overrides)
    resolved_sql_dir = sql_dir if sql_dir is not None else resolve_packaged_data("sql")
    silver_params = render_silver_params(settings=cfg)
    ordered = (
        [] if cfg.mode == "gold-hub" else _render_silver_sql_files(resolved_sql_dir, silver_params)
    )
    if cfg.mode == "silver":
        return ordered

    gold_cfg = cfg.model_copy(update={"hub_mode": cfg.mode == "gold-hub"})
    for entry in manifest_entries_for_mode(cfg.mode, layer="gold"):
        rel_name = entry.path
        raw = (resolved_sql_dir / rel_name).read_text(encoding="utf-8")
        if entry.variant_kind == "outcome_rollup":
            raw_variants = render_outcome_rollup_sql_variants(raw, cfg.mode)
        elif entry.variant_kind == "calibrated_summary":
            raw_variants = [
                render_calibrated_summary_sql(raw, b) for b in summary_bindings_for_mode(cfg.mode)
            ]
        else:
            raw_variants = [raw]
        stmt_idx = 0
        for variant in raw_variants:
            rendered = substitute_sql_parameters(variant, settings=gold_cfg)
            for stmt in split_sql_statements_stdlib(rendered):
                stmt_idx += 1
                ordered.append((f"{rel_name}#{stmt_idx}", stmt))
    return ordered


def _has_balanced_delimiters(stmt: str) -> bool:
    paren_depth = 0
    i, n = 0, len(stmt)
    while i < n:
        skipped = _skip_sql_token_or_comment(stmt, i)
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
