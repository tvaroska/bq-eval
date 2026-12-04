"""Content-enforced `SQL_MANIFEST` invariants shared by deploy and offline runner boot (`ADR-057`, `ADR-058`)."""

from __future__ import annotations

import re
from collections.abc import Sequence
from pathlib import Path

from bq_eval.core.contract.sql_manifest import (
    OUTWARD_CONTRACT_VIEWS,
    SQL_MANIFEST,
    SQL_TEMPLATE_FILES,
    BootstrapMode,
    SqlManifestEntry,
)

_EXPECTED_MODES_BY_LAYER_SIDE: dict[tuple[str, str], tuple[BootstrapMode, ...]] = {
    ("silver", "regional"): ("silver", "regional-eval", "gold"),
    ("gold", "shared"): ("regional-eval", "gold-hub", "gold"),
    ("gold", "regional"): ("regional-eval", "gold"),
    ("gold", "hub"): ("gold-hub", "gold"),
}
_COMMENT_OR_LITERAL_RE = re.compile(r"--[^\n]*|/\*[\s\S]*?\*/|'(?:\\.|[^'])*'")
_VIEW_NAME_RE = re.compile(
    r"(?im)^\s*CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+`?([a-zA-Z0-9_.-]+)`?\s+AS\b"
)
# Datasets and tables that exist only on regional perimeters (never allowed in hub/shared Gold SQL).
_REGIONAL_ONLY_SOURCE_RE = re.compile(
    r"(?i)(?:\$\{(?:SILVER_RESTRICTED_DATASET|SILVER_OPEN_DATASET|SILVER_INTERNAL_DATASET|"
    r"SILVER_REF_DATASET|GOLD_INTERNAL_DATASET|TRACES_DATASET_ID|LOGS_DATASET_ID|"
    r"PLATFORM_TRACES_DATASET_ID|PLATFORM_LOGS_DATASET_ID)\}|"
    r"\b(?:silver_restricted|silver_open|silver_internal|silver_ref|agent_eval_internal)\.|"
    r"\b_AllSpans\b|\b_AllLogs\b)"
)
_HANDOFF_SOURCE_RE = re.compile(
    r"(?i)(?:\$\{GOLD_HANDOFF_DATASET\}|\bagent_eval_handoff\.|\bgold_handoff_[a-z0-9_]+\b)"
)
_REGIONAL_BODY_SIGNAL_RE = re.compile(
    r"(?i)(?:\$\{(?:SILVER_RESTRICTED_DATASET|SILVER_OPEN_DATASET|SILVER_INTERNAL_DATASET|"
    r"SILVER_REF_DATASET|GOLD_INTERNAL_DATASET|TRACES_DATASET_ID|LOGS_DATASET_ID|"
    r"PLATFORM_TRACES_DATASET_ID|PLATFORM_LOGS_DATASET_ID)\}|"
    r"\b(?:silver_restricted|silver_open|silver_internal|silver_ref|agent_eval_internal)\.|"
    r"\b(?:eval_results|sme_labels|bq_query_jobs|workload_thresholds|eval_daily_quota_|"
    r"gold_trace_|gold_call_costs|gold_effective_outcome_|gold_inference_request_reconciliation|"
    r"v_trace_sql_evaluation|v_live_|v_staged_|v_step1_|v_step2_|v_step3_|"
    r"v_regional_bq_query_jobs|v_regional_inference_request_reconciliation|"
    r"v_regional_app_effective_risk_tier|v_outcomes|v_cost_per_verified_outcome|"
    r"gold_source_handoff_[a-z0-9_]+|v_source_handoff_[a-z0-9_]+)\b)"
)
_CREATE_EXECUTABLE_RE = re.compile(
    r"(?im)^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:VIEW|TABLE\s+FUNCTION|PROCEDURE|FUNCTION)\b"
)


def _strip_comments_and_literals(sql: str) -> str:
    return _COMMENT_OR_LITERAL_RE.sub(lambda m: "''" if m.group(0).startswith("'") else " ", sql)


def _matches_expected_folder(entry: SqlManifestEntry) -> bool:
    if entry.layer == "silver":
        return entry.path.startswith("silver/")
    if entry.side == "shared":
        return entry.path.startswith("gold/shared/")
    if entry.side == "regional":
        return entry.path.startswith(("gold/regional/", "gold/outward/regional_"))
    return entry.path.startswith(("gold/hub/", "gold/outward/hub_"))


def _check_entry_sql_content(entry: SqlManifestEntry, sql_path: Path) -> list[str]:
    if entry.layer != "gold" or not sql_path.is_file():
        return []
    cleaned = _strip_comments_and_literals(sql_path.read_text(encoding="utf-8"))
    errs: list[str] = []
    if entry.side in {"hub", "shared"}:
        forbidden = sorted(set(_REGIONAL_ONLY_SOURCE_RE.findall(cleaned)))
        if forbidden:
            errs.append(
                f"{entry.path}: gold side={entry.side!r} must never read regional/Silver/Bronze "
                f"sources directly (found {forbidden})"
            )
    elif entry.side == "regional" and _CREATE_EXECUTABLE_RE.search(cleaned):
        # A regional file that reads only hand-off tables without any Silver/regional source belongs on side='hub'.
        if _HANDOFF_SOURCE_RE.search(cleaned) and not _REGIONAL_BODY_SIGNAL_RE.search(cleaned):
            errs.append(
                f"{entry.path}: gold side='regional' reads only hand-off tables and belongs on side='hub'"
            )
    return errs


def _validate_manifest_entry(
    entry: SqlManifestEntry,
    sql_dir: Path,
    seen_paths: set[str],
    variant_counts: dict[str, int],
) -> list[str]:
    errs: list[str] = []
    if entry.path in seen_paths:
        errs.append(f"SQL_MANIFEST duplicate path: {entry.path}")
    seen_paths.add(entry.path)
    expected_modes = _EXPECTED_MODES_BY_LAYER_SIDE.get((entry.layer, entry.side))
    if expected_modes is None:
        errs.append(f"{entry.path}: invalid (layer={entry.layer!r}, side={entry.side!r})")
    elif entry.modes != expected_modes:
        errs.append(
            f"{entry.path}: side={entry.side!r} requires modes={expected_modes}, got {entry.modes}"
        )
    if not _matches_expected_folder(entry):
        errs.append(
            f"{entry.path}: path folder does not match (layer={entry.layer!r}, side={entry.side!r})"
        )
    if entry.layer == "gold" and entry.side in {"shared", "hub"} and not entry.open_only:
        errs.append(f"{entry.path}: gold side={entry.side!r} must set open_only=True")
    if entry.variant_kind != "none":
        variant_counts[entry.variant_kind] += 1
        if entry.layer != "gold" or entry.side != "shared" or not entry.open_only:
            errs.append(
                f"{entry.path}: variant_kind={entry.variant_kind!r} must be gold/shared open_only"
            )
    sql_path = sql_dir / entry.path
    if not sql_path.is_file():
        errs.append(f"{entry.path}: manifest SQL file missing under {sql_dir}")
    else:
        errs.extend(_check_entry_sql_content(entry, sql_path))
    return errs


def _check_outward_folder_parity(sql_dir: Path) -> list[str]:
    errs: list[str] = []
    outward_sql_dir = sql_dir / "gold" / "outward"
    outward_schema_dir = sql_dir / "gold" / "schema" / "outward"
    created_outward_views: set[str] = set()
    if outward_sql_dir.is_dir():
        for sql_file in sorted(outward_sql_dir.glob("*.sql")):
            cleaned = _strip_comments_and_literals(sql_file.read_text(encoding="utf-8"))
            for match in _VIEW_NAME_RE.finditer(cleaned):
                created_outward_views.add(match.group(1).rsplit(".", 1)[-1].lower())
    schema_views = (
        {p.stem.lower() for p in outward_schema_dir.glob("*.json")}
        if outward_schema_dir.is_dir()
        else set()
    )
    expected_views = {v.lower() for v in OUTWARD_CONTRACT_VIEWS}
    if created_outward_views != schema_views:
        errs.append(
            "sql/gold/outward/*.sql views do not match sql/gold/schema/outward/*.json: "
            f"unpinned={sorted(created_outward_views - schema_views)}, "
            f"missing_view={sorted(schema_views - created_outward_views)}"
        )
    if created_outward_views != expected_views:
        errs.append(
            "sql/gold/outward/*.sql views do not match OUTWARD_CONTRACT_VIEWS: "
            f"extra={sorted(created_outward_views - expected_views)}, "
            f"missing={sorted(expected_views - created_outward_views)}"
        )
    return errs


def _check_manifest_disk_coverage(sql_dir: Path, seen_paths: set[str]) -> list[str]:
    errs: list[str] = []
    disk_paths: set[str] = set()
    disk_templates: set[str] = set()
    for root_name in ("silver", "gold"):
        root = sql_dir / root_name
        if root.is_dir():
            disk_paths.update(p.relative_to(sql_dir).as_posix() for p in root.rglob("*.sql"))
            disk_templates.update(p.relative_to(sql_dir).as_posix() for p in root.rglob("*.tpl"))
    untracked = sorted(disk_paths - seen_paths)
    if untracked:
        errs.append(f"SQL files under sql/{{silver,gold}}/ missing from SQL_MANIFEST: {untracked}")
    expected_tpls = set(SQL_TEMPLATE_FILES)
    untracked_tpls = sorted(disk_templates - expected_tpls)
    missing_tpls = sorted(expected_tpls - disk_templates)
    if untracked_tpls:
        errs.append(
            f"SQL templates under sql/{{silver,gold}}/ missing from SQL_TEMPLATE_FILES: {untracked_tpls}"
        )
    if missing_tpls:
        errs.append(f"SQL_TEMPLATE_FILES missing on disk under {sql_dir}: {missing_tpls}")
    for legacy_dir in ("core", "finops"):
        legacy_root = sql_dir / legacy_dir
        if legacy_root.is_dir():
            stray = sorted(p.relative_to(sql_dir).as_posix() for p in legacy_root.rglob("*.sql"))
            if stray:
                errs.append(f"Legacy sql/{legacy_dir}/ directory still contains SQL files: {stray}")
    return errs


def validate_manifest_invariants(
    sql_dir: Path,
    entries: Sequence[SqlManifestEntry] = SQL_MANIFEST,
) -> list[str]:
    """Enforce `side` SQL read-sets, mode membership, folder prefix, outward 1:1 pinning, and disk coverage."""
    errs: list[str] = []
    seen_paths: set[str] = set()
    variant_counts: dict[str, int] = {
        "outcome_rollup": 0,
        "calibration_status": 0,
        "calibrated_summary": 0,
    }
    for entry in entries:
        errs.extend(_validate_manifest_entry(entry, sql_dir, seen_paths, variant_counts))
    for kind, count in sorted(variant_counts.items()):
        if count != 1:
            errs.append(f"SQL_MANIFEST must declare exactly 1 {kind!r} entry, found {count}")
    errs.extend(_check_manifest_disk_coverage(sql_dir, seen_paths))
    errs.extend(_check_outward_folder_parity(sql_dir))
    return errs
