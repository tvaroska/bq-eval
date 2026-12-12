"""Hub Transfer Port and BigQuery adapters (same-location SQL and Mode-3 GCS bridge; `ADR-055`, `ADR-056`, `ADR-057`)."""

from __future__ import annotations

import hashlib
from datetime import datetime
from pathlib import Path

from bq_eval.core.contract.handoff import (
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
    HandoffTransferReceipt,
    HandoffTransferSpec,
)
from bq_eval.core.engine.handoff_schema import load_handoff_schemas
from bq_eval.core.engine.handoff_template import (
    build_default_batch_id as build_default_batch_id,
)
from bq_eval.core.engine.handoff_template import (
    compute_transfer_manifest_sha256 as compute_transfer_manifest_sha256,
)
from bq_eval.core.engine.handoff_template import (
    format_bq_ts,
    parse_iso_utc,
    receipt_from_batch_row,
    render_transfer_template,
    resolve_sql_dir,
    split_transfer_template_sections,
)
from bq_eval.core.engine.handoff_template import (
    validate_handoff_transfer_spec as validate_handoff_transfer_spec,
)
from bq_eval.core.engine.ports import QueryRunner
from bq_eval.deploy.engine.bq_client import bq_cli_query_runner

_DEFAULT_WM_DECL = "DECLARE v_wm_from TIMESTAMP DEFAULT TIMESTAMP '1970-01-01 00:00:00.000000 UTC';"
_GCS_BRIDGE_COUNT_COLS: dict[str, str] = {
    tname: f"cnt_{tname.removeprefix('gold_handoff_')}" for tname in TRANSFERRED_HANDOFF_TABLES
}


def _load_validated_schemas(sql_dir: Path | None) -> dict[str, tuple[HandoffColumnSpec, ...]]:
    resolved = resolve_sql_dir(sql_dir)
    schemas, errs = load_handoff_schemas(resolved)
    if errs:
        raise ValueError(f"Invalid Gold hand-off schemas: {'; '.join(errs)}")
    return schemas


def render_same_location_transfer_sql(
    spec: HandoffTransferSpec,
    *,
    sql_dir: Path | None = None,
) -> str:
    """Render atomic same-location watermark transfer SQL from the single shared template."""
    norm, bq_from, bq_to = validate_handoff_transfer_spec(spec)
    schemas = _load_validated_schemas(sql_dir)
    return render_transfer_template(
        norm, schemas, bq_from, bq_to, sql_dir=sql_dir, transport_mode="bq_same_location"
    )


def _format_watermark_param(watermark_from_time: datetime | str | None) -> str:
    if watermark_from_time is None:
        return "1970-01-01 00:00:00.000000 UTC"
    if isinstance(watermark_from_time, datetime):
        return format_bq_ts(watermark_from_time)
    cleaned = watermark_from_time.strip()
    if not cleaned:
        return "1970-01-01 00:00:00.000000 UTC"
    if cleaned.endswith(" UTC"):
        cleaned = f"{cleaned[:-4]}+00:00"
    return format_bq_ts(parse_iso_utc(cleaned, "watermark_from_time"))


def render_gcs_bridge_transfer_sql(
    spec: HandoffTransferSpec,
    *,
    sql_dir: Path | None = None,
    watermark_from_time: datetime | str | None = None,
) -> tuple[str, str]:
    """Render Mode-3 cross-location `(region_export_sql, hub_load_sql)` from the single template."""
    bridge_spec = spec.model_copy(update={"transport": "gcs_bridge"})
    norm, bq_from, bq_to = validate_handoff_transfer_spec(bridge_spec)
    schemas = _load_validated_schemas(sql_dir)
    rendered_tpl = render_transfer_template(
        norm, schemas, bq_from, bq_to, sql_dir=sql_dir, transport_mode="gcs_bridge"
    )
    sections = split_transfer_template_sections(rendered_tpl)
    if _DEFAULT_WM_DECL not in sections.declarations:
        raise ValueError("gold_hub_transfer.sql.tpl declarations missing v_wm_from initializer.")

    bq_wm_from = _format_watermark_param(watermark_from_time)
    region_decl = sections.declarations.replace(
        _DEFAULT_WM_DECL,
        f"DECLARE v_wm_from TIMESTAMP DEFAULT TIMESTAMP '{bq_wm_from}';",
        1,
    )
    batch_prefix = f"{norm.staging_gcs_uri}/region={norm.source_region}/batch={norm.batch_id}"
    stage_slug = hashlib.sha256(f"{norm.source_region}|{norm.batch_id}".encode()).hexdigest()[:12]
    hub_ho = f"`{norm.hub_project}.{norm.hub_handoff_dataset}"

    export_blocks = [
        f"EXPORT DATA OPTIONS (\n"
        f"  uri = '{batch_prefix}/{tname}/*.parquet',\n"
        f"  format = 'PARQUET',\n"
        f"  overwrite = true\n"
        f") AS\nSELECT {', '.join(c.name for c in schemas[tname])} FROM _xfer_{tname};"
        for tname in TRANSFERRED_HANDOFF_TABLES
    ]
    manifest_select_counts = ",\n".join(
        f"  (SELECT COUNT(*) FROM _xfer_{tname}) AS {_GCS_BRIDGE_COUNT_COLS[tname]}"  # noqa: S608
        for tname in TRANSFERRED_HANDOFF_TABLES
    )
    export_manifest = (
        f"EXPORT DATA OPTIONS (\n"
        f"  uri = '{batch_prefix}/_manifest/*.parquet',\n"
        f"  format = 'PARQUET',\n"
        f"  overwrite = true\n"
        f") AS\n"
        f"SELECT\n"
        f"  '{norm.source_region}' AS source_region,\n"
        f"  v_batch AS batch_id,\n"
        f"  v_from AS window_from_time,\n"
        f"  v_to AS window_to_time,\n"
        f"{manifest_select_counts},\n"
        f"  {sections.manifest_sha256_expr} AS manifest_sha256;"
    )
    region_sql = (
        f"-- Mode-3 Hub Transfer Port Export ({norm.source_region}: {bq_from} -> {bq_to})\n"
        + "\n\n".join(
            [
                region_decl,
                sections.extract_temp_tables,
                *export_blocks,
                export_manifest,
            ]
        )
        + "\n"
    )

    stage_manifest = f"{hub_ho}._xfer_stage_{stage_slug}_manifest`"
    manifest_cols_ddl = ", ".join(
        f"{_GCS_BRIDGE_COUNT_COLS[tname]} INT64" for tname in TRANSFERRED_HANDOFF_TABLES
    )
    hub_preamble = [
        sections.declarations,
        "DECLARE v_expected_sha STRING;",
        "DECLARE v_manifest_rows INT64 DEFAULT 0;",
        *(f"DECLARE v_cnt_{tname} INT64 DEFAULT 0;" for tname in TRANSFERRED_HANDOFF_TABLES),
        sections.watermark_lookup,
        f"LOAD DATA OVERWRITE {stage_manifest} (\n"
        f"  source_region STRING, batch_id STRING, window_from_time TIMESTAMP, window_to_time TIMESTAMP,\n"
        f"  {manifest_cols_ddl},\n"
        f"  manifest_sha256 STRING\n"
        f")\n"
        f"OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR))\n"
        f"FROM FILES (\n"
        f"  format = 'PARQUET',\n"
        f"  uris = ['{batch_prefix}/_manifest/*.parquet']\n"
        f");",
        f"SET v_manifest_rows = (SELECT COUNT(*) FROM {stage_manifest});",  # noqa: S608
        f"IF v_manifest_rows != 1 THEN\n"
        f"  DROP TABLE IF EXISTS {stage_manifest};\n"
        f"  RAISE USING MESSAGE = 'Mode-3 GCS bridge transfer refused: expected exactly 1 manifest row';\n"
        f"END IF;",
        f"SET v_expected_sha = (SELECT manifest_sha256 FROM {stage_manifest} LIMIT 1);",  # noqa: S608
        *(
            f"SET v_cnt_{tname} = (SELECT {_GCS_BRIDGE_COUNT_COLS[tname]} FROM {stage_manifest} LIMIT 1);"  # noqa: S608
            for tname in TRANSFERRED_HANDOFF_TABLES
        ),
        f"DROP TABLE IF EXISTS {stage_manifest};",
    ]
    load_blocks: list[str] = []
    for tname in TRANSFERRED_HANDOFF_TABLES:
        col_defs = ", ".join(
            f"{c.name} {c.type}{' NOT NULL' if c.mode == 'REQUIRED' else ''}"
            for c in schemas[tname]
        )
        col_list = ", ".join(c.name for c in schemas[tname])
        stage_tbl = f"{hub_ho}._xfer_stage_{stage_slug}_{tname}`"
        load_blocks.append(
            f"CREATE OR REPLACE TEMP TABLE _xfer_{tname} ({col_defs});\n"  # noqa: S608
            f"IF v_cnt_{tname} > 0 THEN\n"
            f"  LOAD DATA OVERWRITE {stage_tbl} ({col_defs})\n"
            f"  OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR))\n"
            f"  FROM FILES (\n"
            f"    format = 'PARQUET',\n"
            f"    uris = ['{batch_prefix}/{tname}/*.parquet']\n"
            f"  );\n"
            f"  INSERT INTO _xfer_{tname} ({col_list})\n"
            f"  SELECT {col_list} FROM {stage_tbl};\n"
            f"  DROP TABLE IF EXISTS {stage_tbl};\n"
            f"END IF;"
        )
    verify_manifest_guard = (
        f"IF v_expected_sha IS NULL OR {sections.manifest_sha256_expr} IS DISTINCT FROM v_expected_sha THEN\n"
        f"  RAISE USING MESSAGE = 'Mode-3 GCS bridge transfer refused: loaded row manifest mismatch';\n"
        f"END IF;"
    )
    hub_sql = (
        f"-- Mode-3 Hub Transfer Port Load ({norm.source_region}: {bq_from} -> {bq_to})\n"
        + "\n\n".join(
            [*hub_preamble, *load_blocks, verify_manifest_guard, sections.commit_transaction]
        )
        + "\n"
    )
    return region_sql, hub_sql


def execute_bigquery_handoff_transfer(  # noqa: PLR0913
    spec: HandoffTransferSpec,
    *,
    sql_dir: Path | None = None,
    location: str | None = None,
    source_location: str | None = None,
    source_runner: QueryRunner | None = None,
    hub_runner: QueryRunner | None = None,
) -> HandoffTransferReceipt:
    """Execute one per-region hand-off transfer on BigQuery and return the audited receipt."""
    norm, _, _ = validate_handoff_transfer_spec(spec)
    if norm.transport == "offline":
        raise ValueError("Use transfer_region_to_hub_offline for transport='offline'.")
    eff_hub = hub_runner or bq_cli_query_runner(
        norm.hub_project, location=location, labels={"step": "handoff-transfer"}
    )
    if norm.transport == "gcs_bridge":
        eff_src = source_runner or bq_cli_query_runner(
            norm.source_project,
            location=source_location or location,
            labels={"step": "handoff-export"},
        )
        wm_sql = (
            "SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', MAX(watermark_to_time), 'UTC') "  # noqa: S608
            "AS watermark_to_time "
            f"FROM `{norm.hub_project}.{norm.hub_handoff_dataset}.gold_handoff_batches` "
            f"WHERE source_region = '{norm.source_region}'"
        )
        wm_rows = eff_hub(wm_sql)
        hub_wm_raw = wm_rows[0].get("watermark_to_time") if wm_rows else None
        hub_wm = str(hub_wm_raw) if hub_wm_raw is not None and str(hub_wm_raw).strip() else None
        export_sql, load_sql = render_gcs_bridge_transfer_sql(
            norm, sql_dir=sql_dir, watermark_from_time=hub_wm
        )
        eff_src(export_sql)
        eff_hub(load_sql)
    else:
        eff_hub(render_same_location_transfer_sql(norm, sql_dir=sql_dir))

    verify_sql = (
        f"SELECT * FROM `{norm.hub_project}.{norm.hub_handoff_dataset}.gold_handoff_batches` "  # noqa: S608
        f"WHERE source_region = '{norm.source_region}' AND batch_id = '{norm.batch_id}' LIMIT 1"
    )
    rows = eff_hub(verify_sql)
    if not rows:
        raise RuntimeError(
            f"Transfer batch {norm.batch_id!r} missing from gold_handoff_batches after commit."
        )
    return receipt_from_batch_row(rows[0], transport_mode=norm.transport)
