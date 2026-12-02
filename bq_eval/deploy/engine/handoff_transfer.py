"""Hub Transfer Port and BigQuery adapters (same-location SQL and Mode-3 GCS bridge; `ADR-055`, `ADR-056`)."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

from bq_eval.core.contract.handoff import (
    HANDOFF_PROVENANCE_COLUMNS,
    HANDOFF_SCHEMA_TABLES,
    STAGED_HANDOFF_TABLES,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
    HandoffTransferReceipt,
    HandoffTransferSpec,
)
from bq_eval.core.engine.ports import QueryRunner
from bq_eval.core.engine.resources import resolve_packaged_data
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.deploy.engine.bq_client import bq_cli_query_runner
from bq_eval.deploy.engine.handoff_contract import load_handoff_schemas

_REGION_RE = re.compile(r"^[a-zA-Z0-9_-]{2,32}$")
_BATCH_ID_RE = re.compile(r"^[a-zA-Z0-9_.:-]{4,128}$")
_GCS_URI_RE = re.compile(r"^gs://[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]/[a-zA-Z0-9_./-]+$")
_UNRESOLVED_TPL_RE = re.compile(r"\$\{[a-zA-Z0-9_]+\}")
_STAGED_SET: frozenset[str] = frozenset(STAGED_HANDOFF_TABLES)
_COMMIT_MARKER = "SET v_wm_to = COALESCE("
_GCS_BRIDGE_COUNT_COLS: dict[str, str] = {
    tname: f"cnt_{tname.removeprefix('gold_handoff_')}" for tname in TRANSFERRED_HANDOFF_TABLES
}


def _parse_iso_utc(raw: str, name: str) -> datetime:
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError(f"{name} must be a non-empty ISO-8601 UTC timestamp.")
    normalized = f"{cleaned[:-1]}+00:00" if cleaned.endswith(("Z", "z")) else cleaned
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        raise ValueError(f"{name} must include a timezone offset (UTC): {raw!r}")
    return dt.astimezone(UTC)


def _format_bq_ts(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f UTC")


def build_default_batch_id(source_region: str, from_dt: datetime, to_dt: datetime) -> str:
    """Return a deterministic batch identifier for `(source_region, from_time, to_time)`."""
    f_tag = from_dt.strftime("%Y%m%dT%H%M%SZ")
    t_tag = to_dt.strftime("%Y%m%dT%H%M%SZ")
    return f"xfer-{source_region}-{f_tag}-{t_tag}"


def compute_transfer_manifest_sha256(
    *,
    source_region: str,
    batch_id: str,
    window_from_time: str,
    window_to_time: str,
    counts: Mapping[str, int],
) -> str:
    """Compute the canonical SHA-256 digest matching BigQuery SQL, Terraform, and offline adapters."""
    bq_from = _format_bq_ts(_parse_iso_utc(window_from_time, "window_from_time"))
    bq_to = _format_bq_ts(_parse_iso_utc(window_to_time, "window_to_time"))
    parts = [
        source_region,
        batch_id,
        bq_from,
        bq_to,
        *(str(int(counts.get(k, 0))) for k in TRANSFERRED_HANDOFF_TABLES),
    ]
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()


def validate_handoff_transfer_spec(
    spec: HandoffTransferSpec,
) -> tuple[HandoffTransferSpec, str, str]:
    """Validate identifiers, timestamps, and transport constraints; return `(normalized, bq_from, bq_to)`."""
    region = spec.source_region.strip()
    if not _REGION_RE.fullmatch(region):
        raise ValueError(f"Invalid source_region: {spec.source_region!r}")
    from_dt = _parse_iso_utc(spec.from_time, "from_time")
    to_dt = _parse_iso_utc(spec.to_time, "to_time")
    if from_dt >= to_dt:
        raise ValueError(f"from_time ({spec.from_time}) must precede to_time ({spec.to_time}).")
    src_proj = validate_sql_identifier(spec.source_project, "source_project", allow_hyphen=True)
    hub_proj = validate_sql_identifier(spec.hub_project, "hub_project", allow_hyphen=True)
    src_gold = validate_sql_identifier(spec.source_gold_dataset, "source_gold_dataset")
    src_ho = validate_sql_identifier(spec.source_handoff_dataset, "source_handoff_dataset")
    src_ref = validate_sql_identifier(spec.source_silver_ref_dataset, "source_silver_ref_dataset")
    src_open = validate_sql_identifier(
        spec.source_silver_open_dataset, "source_silver_open_dataset"
    )
    hub_ho = validate_sql_identifier(spec.hub_handoff_dataset, "hub_handoff_dataset")
    if spec.active_window_hours < 1:
        raise ValueError(f"active_window_hours must be >= 1, got {spec.active_window_hours}")
    batch_id = spec.batch_id.strip() or build_default_batch_id(region, from_dt, to_dt)
    if not _BATCH_ID_RE.fullmatch(batch_id):
        raise ValueError(f"Invalid batch_id: {batch_id!r}")
    staging_uri = spec.staging_gcs_uri.strip().rstrip("/")
    if spec.transport == "gcs_bridge":
        if not staging_uri or not _GCS_URI_RE.fullmatch(staging_uri) or ".." in staging_uri:
            raise ValueError(
                f"gcs_bridge transport requires a valid staging_gcs_uri (gs://<bucket>/<prefix>), got {spec.staging_gcs_uri!r}"
            )
    normalized = spec.model_copy(
        update={
            "source_region": region,
            "from_time": from_dt.isoformat(),
            "to_time": to_dt.isoformat(),
            "source_project": src_proj,
            "hub_project": hub_proj,
            "source_gold_dataset": src_gold,
            "source_handoff_dataset": src_ho,
            "source_silver_ref_dataset": src_ref,
            "source_silver_open_dataset": src_open,
            "hub_handoff_dataset": hub_ho,
            "staging_gcs_uri": staging_uri,
            "batch_id": batch_id,
        }
    )
    return normalized, _format_bq_ts(from_dt), _format_bq_ts(to_dt)


def _resolve_sql_dir(sql_dir: Path | None) -> Path:
    return sql_dir if sql_dir is not None else resolve_packaged_data("sql")


def _load_validated_schemas(sql_dir: Path | None) -> dict[str, tuple[HandoffColumnSpec, ...]]:
    resolved = _resolve_sql_dir(sql_dir)
    schemas, errs = load_handoff_schemas(resolved)
    if errs:
        raise ValueError(f"Invalid Gold hand-off schemas: {'; '.join(errs)}")
    return schemas


def transfer_projection_columns(sql_dir: Path | None = None) -> dict[str, tuple[str, ...]]:
    """Return exact ordered column lists projected by the Hub Transfer Port for every table."""
    schemas = _load_validated_schemas(sql_dir)
    return {
        table_name: tuple(col.name for col in schemas[table_name])
        for table_name in HANDOFF_SCHEMA_TABLES
    }


def _template_vars(
    norm: HandoffTransferSpec,
    schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
    bq_from: str,
    bq_to: str,
    *,
    transport_mode: str,
) -> dict[str, str]:
    values: dict[str, str] = {
        "source_project": norm.source_project,
        "source_handoff_dataset": norm.source_handoff_dataset,
        "source_gold_dataset": norm.source_gold_dataset,
        "source_silver_ref_dataset": norm.source_silver_ref_dataset,
        "source_silver_open_dataset": norm.source_silver_open_dataset,
        "hub_project": norm.hub_project,
        "hub_handoff_dataset": norm.hub_handoff_dataset,
        "source_region": norm.source_region,
        "transport_mode": transport_mode,
        "from_expr": f"TIMESTAMP '{bq_from}'",
        "to_expr": f"TIMESTAMP '{bq_to}'",
        "batch_expr": f"'{norm.batch_id}'",
        "active_window_hours": str(norm.active_window_hours),
    }
    for tname in HANDOFF_SCHEMA_TABLES:
        short = tname.removeprefix("gold_handoff_")
        values[f"cols_{short}"] = ", ".join(c.name for c in schemas[tname])
        if tname not in _STAGED_SET and tname != "gold_handoff_batches":
            values[f"non_prov_{short}"] = ", ".join(
                c.name for c in schemas[tname] if c.name not in HANDOFF_PROVENANCE_COLUMNS
            )
    return values


def _render_transfer_template(  # noqa: PLR0913
    norm: HandoffTransferSpec,
    schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
    bq_from: str,
    bq_to: str,
    *,
    sql_dir: Path | None,
    transport_mode: str,
) -> str:
    tpl_path = _resolve_sql_dir(sql_dir) / "core" / "templates" / "gold_hub_transfer.sql.tpl"
    rendered = tpl_path.read_text(encoding="utf-8")
    for key, val in _template_vars(
        norm, schemas, bq_from, bq_to, transport_mode=transport_mode
    ).items():
        rendered = rendered.replace(f"${{{key}}}", val)
    unresolved = sorted(set(_UNRESOLVED_TPL_RE.findall(rendered)))
    if unresolved:
        raise ValueError(f"Unresolved placeholders in gold_hub_transfer.sql.tpl: {unresolved}")
    return rendered


def render_same_location_transfer_sql(
    spec: HandoffTransferSpec,
    *,
    sql_dir: Path | None = None,
) -> str:
    """Render atomic same-location watermark transfer SQL from the single shared template."""
    norm, bq_from, bq_to = validate_handoff_transfer_spec(spec)
    schemas = _load_validated_schemas(sql_dir)
    return _render_transfer_template(
        norm, schemas, bq_from, bq_to, sql_dir=sql_dir, transport_mode="bq_same_location"
    )


def _manifest_sha_sql(norm: HandoffTransferSpec, bq_from: str, bq_to: str) -> str:
    count_terms = ", '|',\n      ".join(
        f"CAST((SELECT COUNT(*) FROM _xfer_{tname}) AS STRING)"  # noqa: S608
        for tname in TRANSFERRED_HANDOFF_TABLES
    )
    return (
        f"TO_HEX(SHA256(CONCAT(\n"
        f"      '{norm.source_region}|', '{norm.batch_id}|', '{bq_from}|', '{bq_to}|',\n"
        f"      {count_terms}\n"
        f"    )))"
    )


def _extract_region_temp_blocks(same_location_sql: str) -> list[str]:
    """Derive region-local export temp tables from the single transfer template without Hub reads."""
    start = same_location_sql.index("CREATE OR REPLACE TEMP TABLE _xfer_")
    end = same_location_sql.index(_COMMIT_MARKER)
    return [same_location_sql[start:end].strip()]


def _format_watermark_param(watermark_from_time: datetime | str | None) -> str:
    if watermark_from_time is None:
        return "1970-01-01 00:00:00.000000 UTC"
    if isinstance(watermark_from_time, datetime):
        return _format_bq_ts(watermark_from_time)
    cleaned = watermark_from_time.strip()
    if not cleaned:
        return "1970-01-01 00:00:00.000000 UTC"
    if cleaned.endswith(" UTC"):
        cleaned = f"{cleaned[:-4]}+00:00"
    return _format_bq_ts(_parse_iso_utc(cleaned, "watermark_from_time"))


def render_gcs_bridge_transfer_sql(
    spec: HandoffTransferSpec,
    *,
    sql_dir: Path | None = None,
    watermark_from_time: datetime | str | None = None,
) -> tuple[str, str]:
    """Render Mode-3 cross-location `(region_export_sql, hub_load_sql)` via GCS Parquet bridge."""
    bridge_spec = spec.model_copy(update={"transport": "gcs_bridge"})
    norm, bq_from, bq_to = validate_handoff_transfer_spec(bridge_spec)
    schemas = _load_validated_schemas(sql_dir)
    rendered_tpl = _render_transfer_template(
        norm, schemas, bq_from, bq_to, sql_dir=sql_dir, transport_mode="gcs_bridge"
    )
    bq_wm_from = _format_watermark_param(watermark_from_time)
    batch_prefix = f"{norm.staging_gcs_uri}/region={norm.source_region}/batch={norm.batch_id}"
    stage_slug = hashlib.sha256(f"{norm.source_region}|{norm.batch_id}".encode()).hexdigest()[:12]
    hub_ho = f"`{norm.hub_project}.{norm.hub_handoff_dataset}"
    manifest_sha_expr = _manifest_sha_sql(norm, bq_from, bq_to)

    region_decl = (
        f"DECLARE v_from TIMESTAMP DEFAULT TIMESTAMP '{bq_from}';\n"
        f"DECLARE v_to TIMESTAMP DEFAULT TIMESTAMP '{bq_to}';\n"
        f"DECLARE v_wm_from TIMESTAMP DEFAULT TIMESTAMP '{bq_wm_from}';\n"
        f"DECLARE v_active_from TIMESTAMP DEFAULT LEAST(v_from, TIMESTAMP_SUB(v_to, INTERVAL {norm.active_window_hours} HOUR));"
    )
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
        f"  '{norm.batch_id}' AS batch_id,\n"
        f"  v_from AS window_from_time,\n"
        f"  v_to AS window_to_time,\n"
        f"{manifest_select_counts},\n"
        f"  {manifest_sha_expr} AS manifest_sha256;"
    )
    region_sql = (
        f"-- Mode-3 Hub Transfer Port Export ({norm.source_region}: {bq_from} -> {bq_to})\n"
        + "\n\n".join(
            [
                region_decl,
                *_extract_region_temp_blocks(rendered_tpl),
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
        f"DECLARE v_from TIMESTAMP DEFAULT TIMESTAMP '{bq_from}';",
        f"DECLARE v_to TIMESTAMP DEFAULT TIMESTAMP '{bq_to}';",
        f"DECLARE v_active_from TIMESTAMP DEFAULT LEAST(v_from, TIMESTAMP_SUB(v_to, INTERVAL {norm.active_window_hours} HOUR));",
        f"DECLARE v_batch STRING DEFAULT '{norm.batch_id}';",
        "DECLARE v_wm_from TIMESTAMP DEFAULT TIMESTAMP '1970-01-01 00:00:00.000000 UTC';",
        "DECLARE v_wm_to TIMESTAMP DEFAULT TIMESTAMP '1970-01-01 00:00:00.000000 UTC';",
        "DECLARE v_expected_sha STRING;",
        *(f"DECLARE v_cnt_{tname} INT64 DEFAULT 0;" for tname in TRANSFERRED_HANDOFF_TABLES),
        f"SET v_wm_from = COALESCE(\n"  # noqa: S608
        f"  (SELECT MAX(watermark_to_time) FROM {hub_ho}.gold_handoff_batches` WHERE source_region = '{norm.source_region}'),\n"
        f"  TIMESTAMP '1970-01-01 00:00:00.000000 UTC'\n);",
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
        f"IF {manifest_sha_expr} != v_expected_sha THEN\n"
        f"  RAISE USING MESSAGE = 'Mode-3 GCS bridge transfer refused: loaded row manifest mismatch';\n"
        f"END IF;"
    )
    hub_commit_block = rendered_tpl[rendered_tpl.index(_COMMIT_MARKER) :].strip()
    hub_sql = (
        f"-- Mode-3 Hub Transfer Port Load ({norm.source_region}: {bq_from} -> {bq_to})\n"
        + "\n\n".join([*hub_preamble, *load_blocks, verify_manifest_guard, hub_commit_block])
        + "\n"
    )
    return region_sql, hub_sql


def execute_bigquery_handoff_transfer(
    spec: HandoffTransferSpec,
    *,
    sql_dir: Path | None = None,
    source_runner: QueryRunner | None = None,
    hub_runner: QueryRunner | None = None,
) -> HandoffTransferReceipt:
    """Execute one per-region hand-off transfer on BigQuery and return the audited receipt."""
    norm, _, _ = validate_handoff_transfer_spec(spec)
    if norm.transport == "offline":
        raise ValueError("Use transfer_region_to_hub_offline for transport='offline'.")
    eff_hub = hub_runner or bq_cli_query_runner(
        norm.hub_project, labels={"step": "handoff-transfer"}
    )
    if norm.transport == "gcs_bridge":
        eff_src = source_runner or bq_cli_query_runner(
            norm.source_project, labels={"step": "handoff-export"}
        )
        wm_sql = (
            f"SELECT MAX(watermark_to_time) AS watermark_to_time "  # noqa: S608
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
    row = rows[0]
    return HandoffTransferReceipt(
        source_region=str(row["source_region"]),
        batch_id=str(row["batch_id"]),
        window_from_time=str(row["window_from_time"]),
        window_to_time=str(row["window_to_time"]),
        watermark_from_time=str(row.get("watermark_from_time", "")),
        watermark_to_time=str(row.get("watermark_to_time", "")),
        transport_mode=norm.transport,
        trace_eval_count=int(str(row["trace_eval_count"])),
        outcome_count=int(str(row["outcome_count"])),
        outcome_trace_count=int(str(row["outcome_trace_count"])),
        eval_verdict_count=int(str(row["eval_verdict_count"])),
        sme_label_count=int(str(row["sme_label_count"])),
        bq_query_job_count=int(str(row["bq_query_job_count"])),
        tombstone_count=int(str(row.get("tombstone_count", 0))),
        staging_run_count=int(str(row.get("staging_run_count", 0))),
        open_waterfall_count=int(str(row.get("open_waterfall_count", 0))),
        open_kpi_count=int(str(row.get("open_kpi_count", 0))),
        manifest_sha256=str(row["manifest_sha256"]),
        transferred_at=str(row["transferred_at"]),
    )
