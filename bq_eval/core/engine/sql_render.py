"""One placeholder table, one renderer and one ordered statement list for the Silver and Gold SQL.

Deploy sends these statements to BigQuery; the offline runner registers the same list.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.sql_manifest import SqlManifestEntry, manifest_entries_for_mode
from bq_eval.core.engine.resources import package_version, resolve_packaged_data
from bq_eval.core.engine.sql_eval import (
    OUTCOME_BINDING_HUB,
    SUMMARY_BINDING_HUB,
    outcome_rollup_placeholders,
    render_calibrated_summary_sql,
    render_outcome_rollup_sql_variants,
    summary_bindings_for_mode,
    summary_placeholders,
)
from bq_eval.core.engine.sql_text import split_sql_statements

_ICEBERG_SHAPE3_SQL = (
    "CREATE EXTERNAL TABLE IF NOT EXISTS "
    "`${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.shape3_payloads`\n"
    "WITH CONNECTION `${PROJECT_ID}.${CONNECTION_ID}`\n"
    "OPTIONS (\n"
    "  format = 'ICEBERG',\n"
    "  uris = ['${SHAPE3_ICEBERG_METADATA_URI}']"
    "${SHAPE3_CACHE_OPTIONS}\n"
    ");\n"
)


def _relation_placeholders(hub_mode: bool) -> dict[str, str]:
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
            "STEP3_CALIBRATION_STATUS_RELATION": "agent_eval.v_hub_judge_calibration_status",
            "STEP3_TRACES_RELATION": f"{ho}.gold_handoff_trace_eval",
            "STEP3_TRACES_SOURCE_REGION_EXPR": "source_region",
        }
    return {
        "VERDICTS_SOURCE_RELATION": "${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.eval_results",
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
        "STEP3_CALIBRATION_STATUS_RELATION": "agent_eval.v_live_judge_calibration_status",
        "STEP3_TRACES_RELATION": "agent_eval.v_trace_sql_evaluation",
        "STEP3_TRACES_SOURCE_REGION_EXPR": "'${SOURCE_REGION}'",
    }


def placeholder_values(settings: DeploySettings) -> dict[str, str]:
    """Map `settings` to the value of every `${NAME}` placeholder a SQL file may carry.

    The dict order is the substitution order: relation and binding values come first because
    they hold further placeholders (project, datasets, region, look-back) that later entries
    fill. Relations point at the hand-off tables when `settings.effective_hub_mode` is true and
    at the regional sources otherwise. Never raises: `settings` is already validated.
    """
    cache_mode = settings.effective_shape3_cache_mode
    cache_options = (
        f",\n  metadata_cache_mode = '{cache_mode}',\n"
        f"  max_staleness = INTERVAL {settings.shape3_max_staleness_minutes} MINUTE"
        if cache_mode
        else ""
    )
    rap_admin = settings.rap_admin_grantee.strip()
    rap_admin_policy_sql = (
        f"\nCREATE OR REPLACE ROW ACCESS POLICY rap_unit_entitlements_admin\n"
        f"ON `{settings.project_id}.{settings.silver_internal_dataset}.unit_entitlements`\n"
        f"GRANT TO ('{rap_admin}')\n"
        f"FILTER USING (TRUE);"
        if rap_admin
        else ""
    )
    expected_regions_sql = "".join(
        f"\n  UNION DISTINCT\n  SELECT '{region}' AS source_region"
        for region in settings.normalized_hub_expected_regions
    )
    return {
        **_relation_placeholders(settings.effective_hub_mode),
        **summary_placeholders(SUMMARY_BINDING_HUB),
        **outcome_rollup_placeholders(OUTCOME_BINDING_HUB),
        "LIVE_OUTCOME_ROLLUP_RELATION": OUTCOME_BINDING_HUB.rollup_view_name,
        "PROJECT_ID": settings.project_id.strip(),
        "LOCATION": settings.location.strip(),
        "SILVER_INTERNAL_DATASET": settings.silver_internal_dataset.strip(),
        "SILVER_REF_DATASET": settings.silver_ref_dataset.strip(),
        "SILVER_OPEN_DATASET": settings.silver_open_dataset.strip(),
        "SILVER_RESTRICTED_DATASET": settings.silver_restricted_dataset.strip(),
        "WORKFLOW_EVENTS_SOR_DATASET": settings.effective_workflow_events_sor_dataset,
        "WORKFLOW_EVENTS_PLATFORM_DATASET": settings.effective_workflow_events_platform_dataset,
        "WORKFLOW_EVENTS_APP_DATASET": settings.effective_workflow_events_app_dataset,
        "GOLD_INTERNAL_DATASET": settings.gold_internal_dataset.strip(),
        "GOLD_HANDOFF_DATASET": settings.gold_handoff_dataset.strip(),
        "SOURCE_REGION": settings.source_region.strip(),
        "HANDOFF_STALENESS_MINUTES": str(settings.handoff_staleness_minutes),
        "HUB_EXPECTED_REGIONS_SQL": expected_regions_sql,
        "TRACES_DATASET_ID": settings.traces_dataset_id.strip(),
        "PLATFORM_TRACES_DATASET_ID": settings.platform_traces_dataset_id.strip(),
        "PLATFORM_TRACES_TABLE_ID": settings.platform_traces_table_id.strip(),
        "LOGS_DATASET_ID": settings.logs_dataset_id.strip(),
        "PLATFORM_LOGS_DATASET_ID": settings.platform_logs_dataset_id.strip(),
        "PLATFORM_LOGS_TABLE_ID": settings.platform_logs_table_id.strip(),
        "CONNECTION_ID": settings.connection_id.strip(),
        "PAYLOAD_BUCKET": settings.effective_payload_bucket,
        "SHAPE3_PREFIX": settings.normalized_shape3_prefix,
        "SHAPE3_FORMAT": settings.effective_shape3_format,
        "SHAPE3_CACHE_OPTIONS": cache_options,
        "SHAPE3_ICEBERG_METADATA_URI": settings.effective_shape3_iceberg_uri,
        "READ_MARGIN_MINUTES": str(settings.read_margin_minutes),
        "SETTLE_MINUTES": str(settings.settle_minutes),
        "OUTCOME_LOOKBACK_DAYS": str(settings.effective_outcome_lookback_days),
        "RAP_GRANTEES_SQL": f"'{settings.rap_grantee.strip()}'",
        "RAP_ADMIN_POLICY_SQL": rap_admin_policy_sql,
        "DATASET_ID": settings.dataset_id,
        "PREFIX": settings.normalized_payload_prefix,
        "GOLD_LOOKBACK_HOURS": str(settings.gold_lookback_hours),
        "PACKAGE_VERSION": package_version(),
    }


def render_sql(sql: str, settings: DeploySettings) -> str:
    """Fill one SQL text for `settings`.

    Takes the text of a file under `sql/` (or one variant of it). Returns it with every
    placeholder of `placeholder_values` filled, the two judge endpoints replaced, and the bare
    dataset names `agent_eval`, `agent_eval_seed`, `obs_traces` and `obs_logs` qualified with
    the project and the configured dataset. A placeholder outside the table stays as written.
    Never raises.
    """
    rendered = sql
    for name, value in placeholder_values(settings).items():
        rendered = rendered.replace(f"${{{name}}}", value)
    project = settings.project_id.strip()
    return (
        rendered.replace(
            "endpoint = 'gemini-3.8-flash'", f"endpoint = '{settings.flash_judge_endpoint}'"
        )
        .replace("endpoint = 'gemini-4-argon'", f"endpoint = '{settings.argon_judge_endpoint}'")
        .replace("`agent_eval`", f"`{project}.{settings.dataset_id}`")
        .replace("`agent_eval_seed`", f"`{project}.{settings.seed_dataset_id}`")
        .replace("`agent_eval.", f"`{project}.{settings.dataset_id}.")
        .replace("`agent_eval_seed.", f"`{project}.{settings.seed_dataset_id}.")
        .replace("`obs_traces.", f"`{project}.{settings.traces_dataset_id}.")
        .replace("`obs_logs.", f"`{project}.{settings.logs_dataset_id}.")
    )


def bootstrap_statements(
    settings: DeploySettings,
    sql_dir: Path | None = None,
    *,
    entries: Sequence[SqlManifestEntry] | None = None,
) -> list[tuple[str, str]]:
    """Return the ordered `(label, statement)` list of `settings.mode`.

    Reads the manifest files of the mode from `sql_dir` (the packaged `sql/` folder when
    `None`), Silver before Gold, renders each with `render_sql` and splits it into statements.
    Pass `entries` to render a custom manifest sequence instead of `SQL_MANIFEST`.
    The label is `<manifest path>#<statement number in that file>`. Relations follow the mode:
    hand-off tables for `gold-hub`, regional sources otherwise, whatever `settings.hub_mode`
    says. Raises `OSError` for a missing file and `ValueError` when the outcome roll-up file
    lacks its two named template views.
    """
    cfg = settings.model_copy(update={"hub_mode": settings.mode == "gold-hub"})
    resolved_sql_dir = sql_dir if sql_dir is not None else resolve_packaged_data("sql")
    if entries is None:
        selected = (
            *manifest_entries_for_mode(cfg.mode, layer="silver"),
            *manifest_entries_for_mode(cfg.mode, layer="gold"),
        )
    else:
        selected = (
            *(e for e in entries if cfg.mode in e.modes and e.layer == "silver"),
            *(e for e in entries if cfg.mode in e.modes and e.layer == "gold"),
        )
    ordered: list[tuple[str, str]] = []
    for entry in selected:
        if entry.path == "silver/shape3.sql" and cfg.effective_shape3_format == "ICEBERG":
            raw = _ICEBERG_SHAPE3_SQL
        else:
            raw = (resolved_sql_dir / entry.path).read_text(encoding="utf-8")
        if entry.variant_kind == "outcome_rollup":
            variants = render_outcome_rollup_sql_variants(raw, cfg.mode)
        elif entry.variant_kind in ("calibration_status", "calibrated_summary"):
            variants = [
                render_calibrated_summary_sql(raw, b) for b in summary_bindings_for_mode(cfg.mode)
            ]
        else:
            variants = [raw]
        stmt_idx = 0
        for variant in variants:
            for stmt in split_sql_statements(render_sql(variant, cfg)):
                stmt_idx += 1
                ordered.append((f"{entry.path}#{stmt_idx}", stmt))
    return ordered
