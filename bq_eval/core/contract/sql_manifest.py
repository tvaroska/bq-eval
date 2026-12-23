"""Single authoritative SQL manifest driving deploy modes, batching, and offline runner boot."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

BootstrapMode = Literal["silver", "regional-eval", "gold-hub", "gold"]
SqlLayer = Literal["silver", "gold"]
SqlSide = Literal["shared", "regional", "hub"]
SqlVariantKind = Literal["none", "outcome_rollup", "calibration_status", "calibrated_summary"]
BootstrapStage = Literal[
    "silver_base",
    "silver_shape3",
    "silver_routines",
    "gold_core",
    "gold_summary_and_finops",
]


class SqlManifestEntry(BaseModel):
    """Metadata, execution side, and mode membership for one BigQuery SQL file under `sql/`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    path: str
    layer: SqlLayer
    side: SqlSide
    stage: BootstrapStage
    modes: tuple[BootstrapMode, ...]
    ci_only: bool = False
    open_only: bool = False
    variant_kind: SqlVariantKind = "none"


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
        path="silver/events_landed.sql",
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
        path="silver/outcome_links.sql",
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
        path="gold/shared/ddl.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/ddl.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="gold/shared/handoff_ddl.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/shared/pricing_seed.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/shared/rubrics_seed.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/cost_views.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/trace_waterfall.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/request_reconciliation.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/shared/cost_views.sql",
        layer="gold",
        side="shared",
        stage="gold_core",
        modes=("regional-eval", "gold-hub", "gold"),
        ci_only=True,
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/eval_gates.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/tail_classes.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/trace_cost.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/judge_turn_views.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="gold/outward/regional_audit_and_optimizer.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
        ci_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/local_judges.sql",
        layer="gold",
        side="regional",
        stage="gold_core",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="gold/shared/verdicts_and_ab.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/quota_guard.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="gold/shared/calibration_views.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/hub/handoff_health.sql",
        layer="gold",
        side="hub",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/outcome_adapters.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="gold/regional/staging_open_sources.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/staging_open.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/regional/staging_restricted_sources.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="gold/regional/staging_restricted.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="gold/shared/calibration_status.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
        variant_kind="calibration_status",
    ),
    SqlManifestEntry(
        path="gold/outward/regional_nines_and_frontier.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
    ),
    SqlManifestEntry(
        path="gold/shared/step3_eval_runs.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/shared/outcome_rollup.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
        variant_kind="outcome_rollup",
    ),
    SqlManifestEntry(
        path="gold/regional/cpvo_views.sql",
        layer="gold",
        side="regional",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/shared/calibrated_summary.sql",
        layer="gold",
        side="shared",
        stage="gold_summary_and_finops",
        modes=("regional-eval", "gold-hub", "gold"),
        open_only=True,
        variant_kind="calibrated_summary",
    ),
    SqlManifestEntry(
        path="gold/hub/finops_cost.sql",
        layer="gold",
        side="hub",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/hub/finops_monitoring.sql",
        layer="gold",
        side="hub",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/hub/cpvo_views.sql",
        layer="gold",
        side="hub",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/hub/billing_reconciliation.sql",
        layer="gold",
        side="hub",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    ),
    SqlManifestEntry(
        path="gold/outward/hub_capacity_and_governance.sql",
        layer="gold",
        side="hub",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    ),
)

_STAGE_BY_PATH: dict[str, BootstrapStage] = {entry.path: entry.stage for entry in SQL_MANIFEST}

SQL_TEMPLATE_FILES: tuple[str, ...] = ("gold/templates/gold_hub_transfer.sql.tpl",)
SQL_DEMO_FILES: tuple[str, ...] = ("demo/demo_time_shift_loadgen.sql",)

OUTWARD_CONTRACT_VIEWS: tuple[str, ...] = (
    "v_capacity_hourly_burndown_export",
    "v_staged_capacity_hourly_burndown_export",
    "v_optimizer_gold_export",
    "v_pass_hat_k",
    "v_march_of_nines_frontier",
    "v_gold_worm_snapshot_candidates",
    "v_app_risk_governance",
    "v_lob_model_lifecycle_export",
)


def manifest_entries_for_mode(
    mode: BootstrapMode,
    *,
    layer: SqlLayer | None = None,
) -> tuple[SqlManifestEntry, ...]:
    """Return ordered manifest entries active in `mode`, optionally filtered by `layer` (`'silver'` or `'gold'`)."""
    return tuple(
        entry
        for entry in SQL_MANIFEST
        if mode in entry.modes and (layer is None or entry.layer == layer)
    )


def manifest_paths_for_mode(
    mode: BootstrapMode,
    *,
    layer: SqlLayer | None = None,
) -> tuple[str, ...]:
    """Return ordered repo-relative SQL paths active in `mode`, optionally filtered by `layer`."""
    return tuple(entry.path for entry in manifest_entries_for_mode(mode, layer=layer))


def manifest_ci_only_paths(layer: SqlLayer) -> tuple[str, ...]:
    """Return ordered repo-relative SQL paths in `layer` required by the fast CI-only offline runner profile."""
    return tuple(entry.path for entry in SQL_MANIFEST if entry.layer == layer and entry.ci_only)


def manifest_hub_dry_run_paths() -> frozenset[str]:
    """Return Gold SQL paths targeting the Hub project during split-project live dry-runs (empty inputs; never raises)."""
    return frozenset(
        entry.path
        for entry in SQL_MANIFEST
        if entry.layer == "gold" and (entry.side == "hub" or entry.variant_kind != "none")
    )


def manifest_stage_for_path(rel_path: str) -> str:
    """Return topological bootstrap batch stage name for `rel_path` (falls back by layer prefix or `'custom'`)."""
    stage = _STAGE_BY_PATH.get(rel_path)
    if stage is not None:
        return stage
    if rel_path.startswith("silver/"):
        return "silver_routines"
    if rel_path.startswith("gold/"):
        return "gold_summary_and_finops"
    return "custom"
