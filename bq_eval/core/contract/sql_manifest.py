"""Single authoritative SQL manifest driving deploy modes, batching, and offline runner boot."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

BootstrapMode = Literal["silver", "regional-eval", "gold-hub", "gold"]
SqlLayer = Literal["silver", "gold"]
SqlSide = Literal["shared", "regional", "hub"]
BootstrapStage = Literal[
    "silver_base",
    "silver_shape3",
    "silver_routines",
    "gold_core",
    "gold_summary_and_finops",
]


class SqlManifestEntry(BaseModel):
    """Metadata and mode membership for one BigQuery SQL file under `sql/`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    path: str
    layer: SqlLayer
    side: SqlSide
    stage: BootstrapStage
    modes: tuple[BootstrapMode, ...]
    ci_only: bool = False
    open_only: bool = False


SQL_MANIFEST: tuple[SqlManifestEntry, ...] = (
    SqlManifestEntry(
        path="silver/reference.sql",
        layer="silver",
        side="regional",
        stage="silver_base",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/workflow_events.sql",
        layer="silver",
        side="regional",
        stage="silver_base",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/shape3.sql",
        layer="silver",
        side="regional",
        stage="silver_shape3",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/jcs.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/spans.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/model_calls.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/tool_calls.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/events.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/trace_aux.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/traces.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/trace_payloads.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/outcomes.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/capacity/tables.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/capacity/requests.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="silver/wrapper_views.sql",
        layer="silver",
        side="regional",
        stage="silver_routines",
        modes=("silver", "regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="core/ddl.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_regional_ddl.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_handoff_ddl.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/pricing_seed.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_rubrics.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_cost_views.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_shared_cost_views.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_eval_gates.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="core/step2_stateless_eval.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="core/step3_saved_results.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/step3_daily_quota_guard.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="core/gold_hub_handoff.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/summary_views.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="core/gold_staging_open.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_staging_restricted.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="core/gold_outcome_rollup.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_hub_cpvo.sql",
        layer="gold",
        side="hub",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_regional_cpvo.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="core/gold_calibrated_summary.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="finops/capacity_views.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    ),
)

_STAGE_BY_PATH: dict[str, BootstrapStage] = {entry.path: entry.stage for entry in SQL_MANIFEST}


def manifest_paths_for_mode(
    mode: BootstrapMode,
    *,
    layer: SqlLayer | None = None,
) -> tuple[str, ...]:
    """Return ordered SQL file paths active in `mode`, optionally filtered by `layer`."""
    return tuple(
        entry.path
        for entry in SQL_MANIFEST
        if mode in entry.modes and (layer is None or entry.layer == layer)
    )


def manifest_ci_only_paths(layer: SqlLayer) -> tuple[str, ...]:
    """Return ordered SQL file paths required for the fast CI-only offline runner profile."""
    return tuple(entry.path for entry in SQL_MANIFEST if entry.layer == layer and entry.ci_only)


def manifest_open_only_gold_paths() -> frozenset[str]:
    """Return Gold SQL paths that must never reference restricted, internal, or Bronze datasets."""
    return frozenset(
        entry.path for entry in SQL_MANIFEST if entry.layer == "gold" and entry.open_only
    )


def manifest_stage_for_path(rel_path: str) -> str:
    """Return topological bootstrap batch stage for a manifest SQL path."""
    stage = _STAGE_BY_PATH.get(rel_path)
    if stage is not None:
        return stage
    if rel_path.startswith("silver/"):
        return "silver_routines"
    if rel_path.startswith(("core/", "finops/")):
        return "gold_summary_and_finops"
    return "custom"
