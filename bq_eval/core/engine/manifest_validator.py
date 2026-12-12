"""Rendered read/write-set `SQL_MANIFEST` validator shared by deploy and offline runner boot."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import HandoffColumnSpec
from bq_eval.core.contract.sql_manifest import (
    OUTWARD_CONTRACT_VIEWS,
    SQL_DEMO_FILES,
    SQL_MANIFEST,
    SQL_TEMPLATE_FILES,
    BootstrapMode,
    SqlManifestEntry,
)
from bq_eval.core.engine.handoff_schema import load_outward_view_schemas
from bq_eval.core.engine.sql_read_set import (
    StatementReadWrite as StatementReadWrite,
)
from bq_eval.core.engine.sql_read_set import (
    extract_statement_read_write as extract_statement_read_write,
)
from bq_eval.core.engine.sql_render import bootstrap_statements
from bq_eval.core.engine.sql_text import extract_top_level_select_aliases

_ALL_MODES: tuple[BootstrapMode, ...] = ("silver", "regional-eval", "gold-hub", "gold")
_EXPECTED_MODES_BY_LAYER_SIDE: dict[tuple[str, str], tuple[BootstrapMode, ...]] = {
    ("silver", "regional"): ("silver", "regional-eval", "gold"),
    ("gold", "shared"): ("regional-eval", "gold-hub", "gold"),
    ("gold", "regional"): ("regional-eval", "gold"),
    ("gold", "hub"): ("gold-hub", "gold"),
}
_OUTWARD_VIEWS_BY_MODE: dict[BootstrapMode, tuple[str, ...]] = {
    "silver": (),
    "regional-eval": (
        "v_optimizer_gold_export",
        "v_pass_hat_k",
        "v_march_of_nines_frontier",
        "v_gold_worm_snapshot_candidates",
    ),
    "gold-hub": (
        "v_capacity_hourly_burndown_export",
        "v_staged_capacity_hourly_burndown_export",
        "v_app_risk_governance",
        "v_lob_model_lifecycle_export",
    ),
    "gold": OUTWARD_CONTRACT_VIEWS,
}
_EXECUTABLE_KINDS: frozenset[str] = frozenset({"VIEW", "TABLE FUNCTION", "FUNCTION", "PROCEDURE"})
_FORBIDDEN_OPEN_SHORT_TABLES: frozenset[str] = frozenset(
    {
        "shape3_payloads",
        "_allspans",
        "_alllogs",
        "workflow_events_sor",
        "workflow_events_platform",
        "workflow_events_app",
    }
)

# Regional objects intentionally allowed to read only hand-off tables, with one reason per entry.
REGIONAL_HANDOFF_ONLY_EXCEPTIONS: dict[tuple[str, str], str] = {
    (
        "gold/regional/staging_open.sql",
        "v_regional_handoff_staging_health",
    ): (
        "Lets regional-eval operators inspect local staging refusals and staleness from the "
        "region's own hand-off run log without deploying a Hub."
    ),
}

# Open-only objects intentionally allowed to read regional `eval_results`, with one reason per entry.
OPEN_ONLY_EVAL_RESULTS_EXCEPTIONS: dict[tuple[str, str], str] = {
    (
        "gold/shared/verdicts_and_ab.sql",
        "v_eval_verdicts_text_free",
    ): (
        "Single declared text-free projection over regional eval_results, explicitly dropping "
        "reasoning_trace for all downstream open-only views."
    ),
}


@dataclass
class _ModeCheckContext:
    mode: BootstrapMode
    settings: DeploySettings
    entry_by_path: Mapping[str, SqlManifestEntry]
    outward_schemas: Mapping[str, tuple[HandoffColumnSpec, ...]]
    expected_outward: frozenset[str]
    external_allowed: frozenset[str]
    forbidden_open_datasets: frozenset[str]
    outward_seen_global: set[str]
    created_so_far: set[str] = field(default_factory=set)
    outward_seen_in_mode: set[str] = field(default_factory=set)

    @property
    def ho_prefix(self) -> str:
        return f"{self.settings.project_id.lower()}.{self.settings.gold_handoff_dataset.lower()}."

    @property
    def gold_prefix(self) -> str:
        return f"{self.settings.project_id.lower()}.{self.settings.dataset_id.lower()}."


@dataclass(frozen=True)
class _StmtRef:
    rel_path: str
    obj_label: str
    short_obj: str
    entry: SqlManifestEntry
    rw: StatementReadWrite


def _external_table_names(project_id: str, dataset_or_path: str, table_id: str) -> tuple[str, ...]:
    cleaned = dataset_or_path.strip()
    proj_prefixed = f"{project_id}.{cleaned}.{table_id}".lower()
    if "." in cleaned:
        return (proj_prefixed, f"{cleaned}.{table_id}".lower())
    return (proj_prefixed,)


def _matches_expected_folder(entry: SqlManifestEntry) -> bool:
    if entry.layer == "silver":
        return entry.path.startswith("silver/")
    if entry.side == "shared":
        return entry.path.startswith("gold/shared/")
    if entry.side == "regional":
        return entry.path.startswith(("gold/regional/", "gold/outward/regional_"))
    return entry.path.startswith(("gold/hub/", "gold/outward/hub_"))


def _validate_manifest_entry(
    entry: SqlManifestEntry,
    sql_dir: Path,
    seen_paths: set[str],
    variant_counts: dict[str, int],
) -> list[str]:
    errs: list[str] = []
    if entry.path in seen_paths:
        errs.append(f"{entry.path}: rule manifest-metadata: SQL_MANIFEST duplicate path")
    seen_paths.add(entry.path)
    expected_modes = _EXPECTED_MODES_BY_LAYER_SIDE.get((entry.layer, entry.side))
    if expected_modes is None:
        errs.append(
            f"{entry.path}: rule manifest-metadata: invalid (layer={entry.layer!r}, side={entry.side!r})"
        )
    elif entry.modes != expected_modes:
        errs.append(
            f"{entry.path}: rule manifest-metadata: side={entry.side!r} requires "
            f"modes={expected_modes}, got {entry.modes}"
        )
    if not _matches_expected_folder(entry):
        errs.append(
            f"{entry.path}: rule manifest-metadata: path folder does not match "
            f"(layer={entry.layer!r}, side={entry.side!r})"
        )
    if entry.layer == "gold" and entry.side in {"shared", "hub"} and not entry.open_only:
        errs.append(
            f"{entry.path}: rule manifest-metadata: gold side={entry.side!r} must set open_only=True"
        )
    if entry.variant_kind != "none":
        variant_counts[entry.variant_kind] += 1
        if entry.layer != "gold" or entry.side != "shared" or not entry.open_only:
            errs.append(
                f"{entry.path}: rule manifest-metadata: variant_kind={entry.variant_kind!r} "
                "must be gold/shared open_only"
            )
    if not (sql_dir / entry.path).is_file():
        errs.append(
            f"{entry.path}: rule manifest-coverage: manifest SQL file missing under {sql_dir}"
        )
    return errs


def _check_manifest_disk_coverage(sql_dir: Path, seen_paths: set[str]) -> list[str]:
    errs: list[str] = []
    for legacy_dir in ("core", "finops"):
        legacy_root = sql_dir / legacy_dir
        if legacy_root.is_dir():
            stray = sorted(p.relative_to(sql_dir).as_posix() for p in legacy_root.rglob("*.sql"))
            if stray:
                errs.append(
                    f"rule manifest-coverage: Legacy sql/{legacy_dir}/ directory still contains "
                    f"SQL files: {stray}"
                )
    disk_sql = {p.relative_to(sql_dir).as_posix() for p in sql_dir.rglob("*.sql")}
    disk_tpls = {p.relative_to(sql_dir).as_posix() for p in sql_dir.rglob("*.tpl")}
    allowed_sql = seen_paths | set(SQL_DEMO_FILES)
    untracked_sql = sorted(
        path for path in disk_sql - allowed_sql if not path.startswith(("core/", "finops/"))
    )
    if untracked_sql:
        errs.append(
            f"rule manifest-coverage: SQL files under sql/ missing from SQL_MANIFEST: {untracked_sql}"
        )
    expected_tpls = set(SQL_TEMPLATE_FILES)
    untracked_tpls = sorted(disk_tpls - expected_tpls)
    missing_tpls = sorted(expected_tpls - disk_tpls)
    if untracked_tpls:
        errs.append(
            "rule manifest-coverage: SQL templates under sql/ missing from SQL_TEMPLATE_FILES: "
            f"{untracked_tpls}"
        )
    if missing_tpls:
        errs.append(
            f"rule manifest-coverage: SQL_TEMPLATE_FILES missing on disk under {sql_dir}: {missing_tpls}"
        )
    return errs


def _build_external_allowed(mode: BootstrapMode, settings: DeploySettings) -> frozenset[str]:
    if mode == "gold-hub":
        return frozenset()
    proj = settings.project_id.lower()
    allowed: set[str] = set()
    for ds_or_path, tbl in (
        (settings.traces_dataset_id, "_AllSpans"),
        (settings.logs_dataset_id, "_AllLogs"),
        (settings.platform_traces_dataset_id, settings.platform_traces_table_id),
        (settings.platform_logs_dataset_id, settings.platform_logs_table_id),
    ):
        allowed.update(_external_table_names(proj, ds_or_path, tbl))
    return frozenset(allowed)


def _build_forbidden_open_datasets(settings: DeploySettings) -> frozenset[str]:
    raw_datasets = {
        settings.silver_restricted_dataset,
        settings.silver_internal_dataset,
        settings.gold_internal_dataset,
        settings.traces_dataset_id,
        settings.logs_dataset_id,
        settings.platform_traces_dataset_id,
        settings.platform_logs_dataset_id,
        settings.effective_workflow_events_sor_dataset,
        settings.effective_workflow_events_platform_dataset,
        settings.effective_workflow_events_app_dataset,
    }
    return frozenset(ds.strip().lower() for ds in raw_datasets if ds.strip())


def _relation_dataset_and_table(rel: str) -> tuple[str, str]:
    parts = rel.split(".")
    if len(parts) >= 3:
        return ".".join(parts[1:-1]), parts[-1]
    if len(parts) == 2:
        return parts[0], parts[1]
    return "", parts[0]


def _check_read_relation(ref: _StmtRef, rel: str, ctx: _ModeCheckContext) -> list[str]:
    errs: list[str] = []
    if ctx.mode == "gold-hub":
        if not rel.startswith((ctx.ho_prefix, ctx.gold_prefix)):
            errs.append(
                f"{ref.rel_path} ({ref.obj_label}): rule hub-read-boundary: gold-hub mode "
                f"(side={ref.entry.side!r}) must never read regional/Silver/Bronze relation "
                f"{rel!r}; only hand-off ({ctx.settings.gold_handoff_dataset.lower()!r}) and "
                f"Gold ({ctx.settings.dataset_id.lower()!r}) objects exist"
            )
        elif rel not in ctx.created_so_far:
            errs.append(
                f"{ref.rel_path} ({ref.obj_label}): rule hub-read-boundary: gold-hub mode "
                f"(side={ref.entry.side!r}) reads undeclared or out-of-order relation {rel!r}"
            )
    elif rel not in ctx.created_so_far and rel not in ctx.external_allowed:
        errs.append(
            f"{ref.rel_path} ({ref.obj_label}): rule mode-closure: mode={ctx.mode!r} reads "
            f"undeclared or out-of-order relation {rel!r}"
        )
    if ref.entry.open_only:
        errs.extend(_check_open_only_read(ref, rel, ctx))
    return errs


def _check_open_only_read(ref: _StmtRef, rel: str, ctx: _ModeCheckContext) -> list[str]:
    rel_ds, rel_tbl = _relation_dataset_and_table(rel)
    parts = rel.split(".")
    rel_proj_ds = f"{parts[0]}.{parts[1]}" if len(parts) >= 3 else rel_ds
    gold_internal_eval_results = f"{ctx.settings.project_id.lower()}.{ctx.settings.gold_internal_dataset.lower()}.eval_results"
    if (
        rel == gold_internal_eval_results
        and (ref.rel_path, ref.short_obj) in OPEN_ONLY_EVAL_RESULTS_EXCEPTIONS
    ):
        return []
    if (
        rel_ds in ctx.forbidden_open_datasets
        or rel_proj_ds in ctx.forbidden_open_datasets
        or rel_tbl in _FORBIDDEN_OPEN_SHORT_TABLES
    ):
        return [
            f"{ref.rel_path} ({ref.obj_label}): rule open-only-boundary: open-only Gold file in "
            f"mode={ctx.mode!r} must not read forbidden relation {rel!r}"
        ]
    if (
        rel == f"{ctx.gold_prefix}eval_results"
        and (ref.rel_path, ref.short_obj) not in OPEN_ONLY_EVAL_RESULTS_EXCEPTIONS
    ):
        return [
            f"{ref.rel_path} ({ref.obj_label}): rule open-only-boundary: open-only Gold file in "
            f"mode={ctx.mode!r} must not read text-bearing relation {rel!r} directly "
            "(read v_eval_verdicts_text_free instead)"
        ]
    return []


def _check_statement_boundaries(
    label: str,
    stmt: str,
    rw: StatementReadWrite,
    ctx: _ModeCheckContext,
) -> list[str]:
    rel_path = label.split("#", 1)[0]
    ref = _StmtRef(
        rel_path=rel_path,
        obj_label=rw.created_object or label,
        short_obj=rw.created_object.rsplit(".", 1)[-1] if rw.created_object else "",
        entry=ctx.entry_by_path[rel_path],
        rw=rw,
    )
    errs: list[str] = []
    for rel in sorted(rw.reads):
        errs.extend(_check_read_relation(ref, rel, ctx))
    for rel in sorted(rw.writes):
        if rel not in ctx.created_so_far and rel not in ctx.external_allowed:
            errs.append(
                f"{ref.rel_path} ({ref.obj_label}): rule mode-closure: mode={ctx.mode!r} writes "
                f"undeclared or out-of-order relation {rel!r}"
            )
    if (
        ref.entry.layer == "gold"
        and ref.entry.side == "regional"
        and rw.kind in _EXECUTABLE_KINDS
        and rw.reads
        and not rw.writes
        and all(rel.startswith(ctx.ho_prefix) for rel in rw.reads)
        and (ref.rel_path, ref.short_obj) not in REGIONAL_HANDOFF_ONLY_EXCEPTIONS
    ):
        errs.append(
            f"{ref.rel_path} ({ref.obj_label}): rule regional-handoff-only: regional object reads "
            f"only hand-off tables ({sorted(rw.reads)}) and belongs on side='hub'"
        )
    errs.extend(_check_statement_outward(ref, stmt, ctx))
    return errs


def _check_outward_view_columns(ref: _StmtRef, stmt: str, ctx: _ModeCheckContext) -> list[str]:
    schema = ctx.outward_schemas.get(ref.short_obj)
    if schema is None:
        return [
            f"{ref.rel_path} ({ref.obj_label}): rule outward-contract: outward view "
            f"{ref.short_obj!r} missing schema file sql/gold/schema/outward/{ref.short_obj}.json"
        ]
    expected_cols = [c.name for c in schema]
    actual_cols = extract_top_level_select_aliases(stmt)
    if actual_cols == expected_cols:
        return []
    extra = sorted(set(actual_cols) - set(expected_cols))
    missing = sorted(set(expected_cols) - set(actual_cols))
    detail = f"extra={extra}, missing={missing}" if extra or missing else "column order mismatch"
    return [
        f"{ref.rel_path} ({ref.obj_label}): rule outward-contract: outward view "
        f"{ref.short_obj!r} drifted from sql/gold/schema/outward/{ref.short_obj}.json ({detail})"
    ]


def _check_statement_outward(ref: _StmtRef, stmt: str, ctx: _ModeCheckContext) -> list[str]:
    if ref.rw.created_object is None or ref.rw.kind in {"SCHEMA", "ROW ACCESS POLICY"}:
        return []
    if not ref.rel_path.startswith("gold/outward/"):
        if ref.short_obj in ctx.expected_outward:
            return [
                f"{ref.rel_path} ({ref.obj_label}): rule outward-contract: pinned outward view "
                f"{ref.short_obj!r} must live under sql/gold/outward/, not {ref.rel_path}"
            ]
        return []
    if ref.rw.kind != "VIEW":
        return [
            f"{ref.rel_path} ({ref.obj_label}): rule outward-contract: outward file must create "
            f"only pinned outward views, found {ref.rw.kind}"
        ]
    if ref.short_obj not in ctx.expected_outward:
        return [
            f"{ref.rel_path} ({ref.obj_label}): rule outward-contract: outward view "
            f"{ref.short_obj!r} is not pinned in OUTWARD_CONTRACT_VIEWS / sql/gold/schema/outward/"
        ]
    ctx.outward_seen_in_mode.add(ref.short_obj)
    ctx.outward_seen_global.add(ref.short_obj)
    return _check_outward_view_columns(ref, stmt, ctx)


def _validate_mode_read_sets(
    sql_dir: Path,
    entries: Sequence[SqlManifestEntry],
    settings: DeploySettings,
    outward_schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
) -> list[str]:
    errs: list[str] = []
    entry_by_path = {entry.path: entry for entry in entries}
    expected_outward = frozenset(v.lower() for v in OUTWARD_CONTRACT_VIEWS)
    forbidden_open_datasets = _build_forbidden_open_datasets(settings)
    outward_seen_global: set[str] = set()
    rw_cache: dict[str, StatementReadWrite] = {}

    for mode in _ALL_MODES:
        mode_cfg = settings.model_copy(update={"mode": mode, "hub_mode": mode == "gold-hub"})
        try:
            stmts = bootstrap_statements(mode_cfg, sql_dir, entries=entries)
        except ValueError as exc:
            errs.append(f"mode={mode!r}: rule manifest-render: {exc}")
            continue
        ctx = _ModeCheckContext(
            mode=mode,
            settings=mode_cfg,
            entry_by_path=entry_by_path,
            outward_schemas=outward_schemas,
            expected_outward=expected_outward,
            external_allowed=_build_external_allowed(mode, mode_cfg),
            forbidden_open_datasets=forbidden_open_datasets,
            outward_seen_global=outward_seen_global,
        )
        for label, stmt in stmts:
            rw = rw_cache.get(stmt)
            if rw is None:
                rw = extract_statement_read_write(
                    stmt,
                    project_id=mode_cfg.project_id,
                    default_dataset=mode_cfg.dataset_id,
                )
                rw_cache[stmt] = rw
            errs.extend(_check_statement_boundaries(label, stmt, rw, ctx))
            if rw.created_object is not None and rw.kind not in {"SCHEMA", "ROW ACCESS POLICY"}:
                ctx.created_so_far.add(rw.created_object)
        for req_view in _OUTWARD_VIEWS_BY_MODE[mode]:
            if req_view.lower() not in ctx.outward_seen_in_mode:
                errs.append(
                    f"mode={mode!r}: rule outward-contract: missing required outward view {req_view!r}"
                )

    missing_global = sorted(expected_outward - outward_seen_global)
    if missing_global:
        errs.append(
            "sql/gold/outward/: rule outward-contract: pinned outward views missing from outward "
            f"SQL files: {missing_global}"
        )
    return list(dict.fromkeys(errs))


def validate_manifest_invariants(
    sql_dir: Path,
    entries: Sequence[SqlManifestEntry] = SQL_MANIFEST,
    *,
    settings: DeploySettings | None = None,
) -> list[str]:
    """Validate manifest metadata, disk coverage, rendered read/write boundaries, and outward contracts.

    Takes `sql_dir`, the manifest `entries` to validate (default `SQL_MANIFEST`), and optional
    `DeploySettings` (defaults to `DeploySettings()`). Renders every active mode through
    `bootstrap_statements`, computes per-object read/write sets, and returns one diagnostic string
    per violation naming file, object, relation, and rule. Empty list means all checks passed.
    Raises only on unreadable files or malformed outward schema JSON.
    """
    errs: list[str] = []
    seen_paths: set[str] = set()
    variant_counts: dict[str, int] = {
        "outcome_rollup": 0,
        "calibration_status": 0,
        "calibrated_summary": 0,
    }
    valid_existing_entries: list[SqlManifestEntry] = []
    for entry in entries:
        entry_errs = _validate_manifest_entry(entry, sql_dir, seen_paths, variant_counts)
        errs.extend(entry_errs)
        if (sql_dir / entry.path).is_file() and entry.path not in {
            e.path for e in valid_existing_entries
        }:
            valid_existing_entries.append(entry)
    for kind, count in sorted(variant_counts.items()):
        if count != 1:
            errs.append(
                f"rule manifest-metadata: SQL_MANIFEST must declare exactly 1 {kind!r} entry, found {count}"
            )
    errs.extend(_check_manifest_disk_coverage(sql_dir, seen_paths))
    outward_schemas, schema_errs = load_outward_view_schemas(sql_dir)
    errs.extend(schema_errs)
    cfg = settings if settings is not None else DeploySettings()
    errs.extend(_validate_mode_read_sets(sql_dir, valid_existing_entries, cfg, outward_schemas))
    return list(dict.fromkeys(errs))
