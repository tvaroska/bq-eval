"""Hub Transfer Port and BigQuery adapters (same-location SQL and Mode-3 GCS bridge; `ADR-055`)."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

from bq_eval.core.contract.handoff import (
    HANDOFF_PROVENANCE_COLUMNS,
    HANDOFF_SCHEMA_TABLES,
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
_STAGED_TABLES: frozenset[str] = frozenset(
    {"gold_handoff_trace_eval", "gold_handoff_outcomes", "gold_handoff_outcome_traces"}
)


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
    hub_ho = validate_sql_identifier(spec.hub_handoff_dataset, "hub_handoff_dataset")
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
            "hub_handoff_dataset": hub_ho,
            "staging_gcs_uri": staging_uri,
            "batch_id": batch_id,
        }
    )
    return normalized, _format_bq_ts(from_dt), _format_bq_ts(to_dt)


def _load_validated_schemas(sql_dir: Path | None) -> dict[str, tuple[HandoffColumnSpec, ...]]:
    resolved = sql_dir if sql_dir is not None else resolve_packaged_data("sql")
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


def _select_projection_sql(
    table_name: str,
    cols: Sequence[HandoffColumnSpec],
    *,
    region: str,
    bq_from: str,
    bq_to: str,
) -> str:
    if table_name in _STAGED_TABLES:
        return ", ".join(c.name for c in cols)
    non_prov = [c.name for c in cols if c.name not in HANDOFF_PROVENANCE_COLUMNS]
    prov = (
        f"'{region}' AS source_region, "
        f"TIMESTAMP '{bq_from}' AS window_from_time, "
        f"TIMESTAMP '{bq_to}' AS window_to_time"
    )
    return f"{prov}, {', '.join(non_prov)}"


def _source_select_sql(
    table_name: str,
    cols: Sequence[HandoffColumnSpec],
    spec: HandoffTransferSpec,
    bq_from: str,
    bq_to: str,
) -> str:
    proj_sql = _select_projection_sql(
        table_name, cols, region=spec.source_region, bq_from=bq_from, bq_to=bq_to
    )
    src_ho = f"`{spec.source_project}.{spec.source_handoff_dataset}"
    src_gold = f"`{spec.source_project}.{spec.source_gold_dataset}"
    r = spec.source_region
    if table_name == "gold_handoff_trace_eval":
        return (
            f"SELECT {proj_sql}\n"
            f"FROM {src_ho}.gold_handoff_trace_eval`\n"
            f"WHERE source_region = '{r}'\n"
            f"  AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}')\n"
            f"    OR (trace_start_time >= TIMESTAMP '{bq_from}' AND trace_start_time < TIMESTAMP '{bq_to}'))"
        )
    if table_name == "gold_handoff_outcomes":
        return (
            f"SELECT {proj_sql}\n"
            f"FROM {src_ho}.gold_handoff_outcomes`\n"
            f"WHERE source_region = '{r}'\n"
            f"  AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}')\n"
            f"    OR (activity_time >= TIMESTAMP '{bq_from}' AND activity_time < TIMESTAMP '{bq_to}'))"
        )
    if table_name == "gold_handoff_outcome_traces":
        return (
            f"SELECT {proj_sql}\n"  # noqa: S608
            f"FROM {src_ho}.gold_handoff_outcome_traces`\n"
            f"WHERE source_region = '{r}'\n"
            f"  AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}')\n"
            f"    OR (activity_time >= TIMESTAMP '{bq_from}' AND activity_time < TIMESTAMP '{bq_to}')\n"
            f"    OR outcome_id IN (SELECT DISTINCT outcome_id FROM {src_ho}.gold_handoff_outcomes` "
            f"WHERE source_region = '{r}' AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}') "
            f"OR (activity_time >= TIMESTAMP '{bq_from}' AND activity_time < TIMESTAMP '{bq_to}'))))"
        )
    if table_name == "gold_handoff_eval_verdicts":
        return (
            f"SELECT {proj_sql}\n"  # noqa: S608
            f"FROM {src_gold}.v_eval_verdicts_text_free`\n"
            f"WHERE (evaluated_at >= TIMESTAMP '{bq_from}' AND evaluated_at < TIMESTAMP '{bq_to}')\n"
            f"   OR trace_id IN (SELECT DISTINCT trace_id FROM {src_ho}.gold_handoff_trace_eval` "
            f"WHERE source_region = '{r}' AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}') "
            f"OR (trace_start_time >= TIMESTAMP '{bq_from}' AND trace_start_time < TIMESTAMP '{bq_to}')))\n"
            f"   OR outcome_id IN (SELECT DISTINCT outcome_id FROM {src_ho}.gold_handoff_outcomes` "
            f"WHERE source_region = '{r}' AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}') "
            f"OR (activity_time >= TIMESTAMP '{bq_from}' AND activity_time < TIMESTAMP '{bq_to}')))"
        )
    if table_name == "gold_handoff_sme_labels":
        return f"SELECT {proj_sql}\nFROM {src_gold}.sme_labels`"
    return (
        f"SELECT {proj_sql}\n"  # noqa: S608
        f"FROM {src_gold}.bq_query_jobs`\n"
        f"WHERE (created_at >= TIMESTAMP '{bq_from}' AND created_at < TIMESTAMP '{bq_to}')\n"
        f"   OR apphub_application_id IN (SELECT DISTINCT apphub_application_id FROM {src_ho}.gold_handoff_trace_eval` "
        f"WHERE source_region = '{r}' AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}') "
        f"OR (trace_start_time >= TIMESTAMP '{bq_from}' AND trace_start_time < TIMESTAMP '{bq_to}')))\n"
        f"   OR outcome_id IN (SELECT DISTINCT outcome_id FROM {src_ho}.gold_handoff_outcomes` "
        f"WHERE source_region = '{r}' AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}') "
        f"OR (activity_time >= TIMESTAMP '{bq_from}' AND activity_time < TIMESTAMP '{bq_to}')))"
    )


def _hub_delete_predicate(
    table_name: str, spec: HandoffTransferSpec, bq_from: str, bq_to: str
) -> str:
    r = spec.source_region
    tmp = f"_xfer_{table_name}"
    if table_name == "gold_handoff_trace_eval":
        return (
            f"source_region = '{r}' AND (\n"  # noqa: S608
            f"      (window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}')\n"
            f"      OR (trace_start_time >= TIMESTAMP '{bq_from}' AND trace_start_time < TIMESTAMP '{bq_to}')\n"
            f"      OR trace_id IN (SELECT DISTINCT trace_id FROM {tmp})\n"
            f"    )"
        )
    if table_name in ("gold_handoff_outcomes", "gold_handoff_outcome_traces"):
        return (
            f"source_region = '{r}' AND (\n"  # noqa: S608
            f"      (window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}')\n"
            f"      OR (activity_time >= TIMESTAMP '{bq_from}' AND activity_time < TIMESTAMP '{bq_to}')\n"
            f"      OR outcome_id IN (SELECT DISTINCT outcome_id FROM {tmp})\n"
            f"    )"
        )
    if table_name == "gold_handoff_eval_verdicts":
        return (
            f"source_region = '{r}' AND (\n"  # noqa: S608
            f"      (window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}')\n"
            f"      OR (evaluated_at >= TIMESTAMP '{bq_from}' AND evaluated_at < TIMESTAMP '{bq_to}')\n"
            f"      OR eval_id IN (SELECT DISTINCT eval_id FROM {tmp})\n"
            f"    )"
        )
    if table_name == "gold_handoff_sme_labels":
        return f"source_region = '{r}'"
    return (
        f"source_region = '{r}' AND (\n"  # noqa: S608
        f"      (window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}')\n"
        f"      OR (created_at >= TIMESTAMP '{bq_from}' AND created_at < TIMESTAMP '{bq_to}')\n"
        f"      OR job_id IN (SELECT DISTINCT job_id FROM {tmp})\n"
        f"    )"
    )


def _render_hub_commit_block(
    spec: HandoffTransferSpec,
    schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
    bq_from: str,
    bq_to: str,
) -> str:
    hub_ho = f"`{spec.hub_project}.{spec.hub_handoff_dataset}"
    lines = ["BEGIN TRANSACTION;"]
    for tname in TRANSFERRED_HANDOFF_TABLES:
        col_list = ", ".join(c.name for c in schemas[tname])
        pred = _hub_delete_predicate(tname, spec, bq_from, bq_to)
        lines.append(f"  DELETE FROM {hub_ho}.{tname}`\n  WHERE {pred};")  # noqa: S608
        lines.append(
            f"  INSERT INTO {hub_ho}.{tname}` ({col_list})\n  SELECT {col_list} FROM _xfer_{tname};"  # noqa: S608
        )
    lines.append(
        f"  DELETE FROM {hub_ho}.gold_handoff_batches`\n"  # noqa: S608
        f"  WHERE source_region = '{spec.source_region}' AND batch_id = '{spec.batch_id}';"
    )
    batch_cols = ", ".join(c.name for c in schemas["gold_handoff_batches"])
    lines.append(
        f"  INSERT INTO {hub_ho}.gold_handoff_batches` ({batch_cols})\n"  # noqa: S608
        f"  SELECT\n"
        f"    '{spec.source_region}' AS source_region,\n"
        f"    '{spec.batch_id}' AS batch_id,\n"
        f"    TIMESTAMP '{bq_from}' AS window_from_time,\n"
        f"    TIMESTAMP '{bq_to}' AS window_to_time,\n"
        f"    '{spec.transport}' AS transport_mode,\n"
        f"    (SELECT COUNT(*) FROM _xfer_gold_handoff_trace_eval) AS trace_eval_count,\n"
        f"    (SELECT COUNT(*) FROM _xfer_gold_handoff_outcomes) AS outcome_count,\n"
        f"    (SELECT COUNT(*) FROM _xfer_gold_handoff_outcome_traces) AS outcome_trace_count,\n"
        f"    (SELECT COUNT(*) FROM _xfer_gold_handoff_eval_verdicts) AS eval_verdict_count,\n"
        f"    (SELECT COUNT(*) FROM _xfer_gold_handoff_sme_labels) AS sme_label_count,\n"
        f"    (SELECT COUNT(*) FROM _xfer_gold_handoff_bq_query_jobs) AS bq_query_job_count,\n"
        f"    {_manifest_sha_sql(spec, bq_from, bq_to)} AS manifest_sha256,\n"
        f"    CURRENT_TIMESTAMP() AS transferred_at;"
    )
    lines.append("COMMIT TRANSACTION;")
    return "\n\n".join(lines) + "\n"


def render_same_location_transfer_sql(
    spec: HandoffTransferSpec,
    *,
    sql_dir: Path | None = None,
) -> str:
    """Render atomic same-location cross-project region-to-hub BigQuery transfer SQL."""
    norm, bq_from, bq_to = validate_handoff_transfer_spec(spec)
    schemas = _load_validated_schemas(sql_dir)
    header = (
        f"-- Same-Location Hub Transfer Port ({norm.source_region}: {bq_from} -> {bq_to})\n"
        f"-- Source: {norm.source_project}.{norm.source_handoff_dataset} -> Hub: {norm.hub_project}.{norm.hub_handoff_dataset}\n"
    )
    temp_blocks = [
        f"CREATE OR REPLACE TEMP TABLE _xfer_{tname} AS\n"
        f"{_source_select_sql(tname, schemas[tname], norm, bq_from, bq_to)};"
        for tname in TRANSFERRED_HANDOFF_TABLES
    ]
    return (
        header
        + "\n\n".join(temp_blocks)
        + "\n\n"
        + _render_hub_commit_block(norm, schemas, bq_from, bq_to)
    )


def _manifest_sha_sql(spec: HandoffTransferSpec, bq_from: str, bq_to: str) -> str:
    return (
        f"TO_HEX(SHA256(CONCAT(\n"  # noqa: S608
        f"      '{spec.source_region}|', '{spec.batch_id}|', '{bq_from}|', '{bq_to}|',\n"
        f"      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_trace_eval) AS STRING), '|',\n"
        f"      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_outcomes) AS STRING), '|',\n"
        f"      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_outcome_traces) AS STRING), '|',\n"
        f"      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_eval_verdicts) AS STRING), '|',\n"
        f"      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_sme_labels) AS STRING), '|',\n"
        f"      CAST((SELECT COUNT(*) FROM _xfer_gold_handoff_bq_query_jobs) AS STRING)\n"
        f"    )))"
    )


def render_gcs_bridge_transfer_sql(
    spec: HandoffTransferSpec,
    *,
    sql_dir: Path | None = None,
) -> tuple[str, str]:
    """Render Mode-3 cross-location `(region_export_sql, hub_load_sql)` via GCS Parquet bridge."""
    bridge_spec = spec.model_copy(update={"transport": "gcs_bridge"})
    norm, bq_from, bq_to = validate_handoff_transfer_spec(bridge_spec)
    schemas = _load_validated_schemas(sql_dir)
    batch_prefix = f"{norm.staging_gcs_uri}/region={norm.source_region}/batch={norm.batch_id}"
    stage_slug = hashlib.sha256(f"{norm.source_region}|{norm.batch_id}".encode()).hexdigest()[:12]
    hub_ho = f"`{norm.hub_project}.{norm.hub_handoff_dataset}"
    manifest_sha_expr = _manifest_sha_sql(norm, bq_from, bq_to)

    temp_export_blocks = [
        f"CREATE OR REPLACE TEMP TABLE _xfer_{tname} AS\n"
        f"{_source_select_sql(tname, schemas[tname], norm, bq_from, bq_to)};"
        for tname in TRANSFERRED_HANDOFF_TABLES
    ]
    export_blocks = [
        f"EXPORT DATA OPTIONS (\n"
        f"  uri = '{batch_prefix}/{tname}/*.parquet',\n"
        f"  format = 'PARQUET',\n"
        f"  overwrite = true\n"
        f") AS\nSELECT {', '.join(c.name for c in schemas[tname])} FROM _xfer_{tname};"
        for tname in TRANSFERRED_HANDOFF_TABLES
    ]
    export_manifest = (
        f"EXPORT DATA OPTIONS (\n"  # noqa: S608
        f"  uri = '{batch_prefix}/_manifest/*.parquet',\n"
        f"  format = 'PARQUET',\n"
        f"  overwrite = true\n"
        f") AS\n"
        f"SELECT\n"
        f"  '{norm.source_region}' AS source_region,\n"
        f"  '{norm.batch_id}' AS batch_id,\n"
        f"  TIMESTAMP '{bq_from}' AS window_from_time,\n"
        f"  TIMESTAMP '{bq_to}' AS window_to_time,\n"
        f"  (SELECT COUNT(*) FROM _xfer_gold_handoff_trace_eval) AS trace_eval_count,\n"
        f"  (SELECT COUNT(*) FROM _xfer_gold_handoff_outcomes) AS outcome_count,\n"
        f"  (SELECT COUNT(*) FROM _xfer_gold_handoff_outcome_traces) AS outcome_trace_count,\n"
        f"  (SELECT COUNT(*) FROM _xfer_gold_handoff_eval_verdicts) AS eval_verdict_count,\n"
        f"  (SELECT COUNT(*) FROM _xfer_gold_handoff_sme_labels) AS sme_label_count,\n"
        f"  (SELECT COUNT(*) FROM _xfer_gold_handoff_bq_query_jobs) AS bq_query_job_count,\n"
        f"  {manifest_sha_expr} AS manifest_sha256;"
    )
    region_sql = (
        f"-- Mode-3 Hub Transfer Port Export ({norm.source_region}: {bq_from} -> {bq_to})\n"
        + "\n\n".join([*temp_export_blocks, *export_blocks, export_manifest])
        + "\n"
    )

    count_field = {
        "gold_handoff_trace_eval": "trace_eval_count",
        "gold_handoff_outcomes": "outcome_count",
        "gold_handoff_outcome_traces": "outcome_trace_count",
        "gold_handoff_eval_verdicts": "eval_verdict_count",
        "gold_handoff_sme_labels": "sme_label_count",
        "gold_handoff_bq_query_jobs": "bq_query_job_count",
    }
    stage_manifest = f"{hub_ho}._xfer_stage_{stage_slug}_manifest`"
    load_preamble = [
        "DECLARE v_expected_sha STRING;",
        *(f"DECLARE v_cnt_{tname} INT64 DEFAULT 0;" for tname in TRANSFERRED_HANDOFF_TABLES),
        f"LOAD DATA OVERWRITE {stage_manifest} (\n"
        f"  source_region STRING, batch_id STRING, window_from_time TIMESTAMP, window_to_time TIMESTAMP,\n"
        f"  trace_eval_count INT64, outcome_count INT64, outcome_trace_count INT64,\n"
        f"  eval_verdict_count INT64, sme_label_count INT64, bq_query_job_count INT64,\n"
        f"  manifest_sha256 STRING\n"
        f")\n"
        f"OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR))\n"
        f"FROM FILES (\n"
        f"  format = 'PARQUET',\n"
        f"  uris = ['{batch_prefix}/_manifest/*.parquet']\n"
        f");",
        f"SET v_expected_sha = (SELECT manifest_sha256 FROM {stage_manifest} LIMIT 1);",  # noqa: S608
        *(
            f"SET v_cnt_{tname} = (SELECT {count_field[tname]} FROM {stage_manifest} LIMIT 1);"  # noqa: S608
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
    hub_sql = (
        f"-- Mode-3 Hub Transfer Port Load ({norm.source_region}: {bq_from} -> {bq_to})\n"
        + "\n\n".join([*load_preamble, *load_blocks, verify_manifest_guard])
        + "\n\n"
        + _render_hub_commit_block(norm, schemas, bq_from, bq_to)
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
        export_sql, load_sql = render_gcs_bridge_transfer_sql(norm, sql_dir=sql_dir)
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
        transport_mode=norm.transport,
        trace_eval_count=int(str(row["trace_eval_count"])),
        outcome_count=int(str(row["outcome_count"])),
        outcome_trace_count=int(str(row["outcome_trace_count"])),
        eval_verdict_count=int(str(row["eval_verdict_count"])),
        sme_label_count=int(str(row["sme_label_count"])),
        bq_query_job_count=int(str(row["bq_query_job_count"])),
        manifest_sha256=str(row["manifest_sha256"]),
        transferred_at=str(row["transferred_at"]),
    )
