"""BigQuery SQL builders for `ADR-046` Multi-Cloud Adapter Modes 1-3."""

from __future__ import annotations

import re

from bq_eval.core.contract.multicloud import SpokeCatalogSpec

_GCS_PREFIX_RE = re.compile(r"^gs://[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]/[a-zA-Z0-9_./*-]+$")


def render_mode1_direct_external_sql(
    spec: SpokeCatalogSpec,
    *,
    target_table: str = "remote_bronze_spans",
    entitlement_table: str = "unit_entitlements",
) -> str:
    """Render Mode 1 Direct Cross-Cloud Bronze SQL (`P.C.N.T` or Iceberg V2 external + entitlement guard)."""
    if spec.mode != "mode_1_direct":
        raise ValueError(f"Expected mode_1_direct, got {spec.mode!r}")
    if spec.iceberg_metadata_uri:
        ddl = (
            f"CREATE OR REPLACE EXTERNAL TABLE `{spec.hub_project_id}.{spec.hub_dataset_id}.{target_table}`\n"
            f"WITH CONNECTION `{spec.hub_project_id}.{spec.hub_location}.{spec.connection_id}`\n"
            "OPTIONS (\n"
            "  format = 'ICEBERG',\n"
            f"  uris = ['{spec.iceberg_metadata_uri}']\n"
            ");\n"
        )
        source_ref = f"`{spec.hub_project_id}.{spec.hub_dataset_id}.{target_table}`"
    else:
        ddl = ""
        source_ref = f"`{spec.four_part_table}`"

    tvf = (
        f"-- max_bytes_billed={spec.max_bytes_billed} hmac_key_version={spec.hmac_key_version}\n"  # noqa: S608
        f"CREATE OR REPLACE TABLE FUNCTION `{spec.hub_project_id}.{spec.hub_dataset_id}.tf_{target_table}`(\n"
        "  from_ts TIMESTAMP,\n"
        "  to_ts TIMESTAMP,\n"
        "  caller_unit STRING\n"
        ")\n"
        "AS (\n"
        "  SELECT s.*\n"
        f"  FROM {source_ref} AS s\n"
        f"  INNER JOIN `{spec.hub_project_id}.{spec.hub_dataset_id}.{entitlement_table}` AS e\n"
        "    ON e.business_unit = s.business_unit\n"
        "   AND e.principal = caller_unit\n"
        "  WHERE s.start_time >= from_ts\n"
        "    AND s.start_time < to_ts\n"
        ");"
    )
    return f"{ddl}{tvf}"


def render_mode2_federated_open_sql(
    spec: SpokeCatalogSpec,
    *,
    open_table: str = "traces_open",
    proxy_requests_table: str = "s3_iceberg_proxy_requests",
) -> str:
    """Render Mode 2 Zero-Copy Federated `*_open` Iceberg V2 + S3 Iceberg proxy `requests` SQL."""
    if spec.mode != "mode_2_federated_open":
        raise ValueError(f"Expected mode_2_federated_open, got {spec.mode!r}")
    source_ref = (
        f"`{spec.four_part_table}`"
        if spec.four_part_table
        else f"`{spec.hub_project_id}.{spec.hub_dataset_id}.{open_table}_ext`"
    )
    ext_ddl = (
        ""
        if spec.four_part_table
        else (
            f"CREATE OR REPLACE EXTERNAL TABLE {source_ref}\n"
            f"WITH CONNECTION `{spec.hub_project_id}.{spec.hub_location}.{spec.connection_id}`\n"
            "OPTIONS (\n"
            "  format = 'ICEBERG',\n"
            f"  uris = ['{spec.iceberg_metadata_uri}']\n"
            ");\n"
        )
    )
    return (
        f"{ext_ddl}"  # noqa: S608
        f"-- refresh_interval_seconds={spec.refresh_interval_seconds} max_bytes_billed={spec.max_bytes_billed}\n"
        f"MERGE INTO `{spec.hub_project_id}.{spec.hub_dataset_id}.{open_table}` AS target\n"
        "USING (\n"
        f"  SELECT *, '{spec.spoke_id}' AS spoke_id, {spec.hmac_key_version} AS hmac_key_version\n"
        f"  FROM {source_ref}\n"
        "  WHERE start_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR)\n"
        ") AS src\n"
        "ON target.trace_id = src.trace_id AND target.spoke_id = src.spoke_id\n"
        "WHEN MATCHED THEN UPDATE SET target.hmac_key_version = src.hmac_key_version\n"
        "WHEN NOT MATCHED THEN INSERT (trace_id, spoke_id, hmac_key_version, start_time)\n"
        "VALUES (src.trace_id, src.spoke_id, src.hmac_key_version, src.start_time);\n"
        f"CREATE OR REPLACE VIEW `{spec.hub_project_id}.{spec.hub_dataset_id}.v_{proxy_requests_table}` AS\n"
        "SELECT\n"
        f"  '{spec.spoke_id}' AS spoke_id,\n"
        "  request_id,\n"
        "  model_name,\n"
        "  http_status,\n"
        "  serving_tier,\n"
        "  request_start_time\n"
        f"FROM {source_ref};"
    )


def render_mode3_staged_hub_load_sql(
    spec: SpokeCatalogSpec,
    *,
    target_table: str = "traces_open",
    batch_id: str,
) -> str:
    """Render Mode 3 Staged Hub Transfer Port (`STS -> Hub GCS -> LOAD DATA` + idempotent `MERGE`)."""
    if spec.mode != "mode_3_staged_hub":
        raise ValueError(f"Expected mode_3_staged_hub, got {spec.mode!r}")
    if not _GCS_PREFIX_RE.fullmatch(spec.staging_gcs_uri):
        raise ValueError(f"Invalid staging_gcs_uri: {spec.staging_gcs_uri!r}")
    if not re.fullmatch(r"^[a-zA-Z0-9_.:-]{4,128}$", batch_id):
        raise ValueError(f"Invalid batch_id: {batch_id!r}")
    stage_tbl = (
        f"`{spec.hub_project_id}.{spec.hub_dataset_id}._stage_{target_table}_{spec.spoke_id}`"
    )
    dest_tbl = f"`{spec.hub_project_id}.{spec.hub_dataset_id}.{target_table}`"
    return (
        f"LOAD DATA OVERWRITE {stage_tbl}\n"  # noqa: S608
        "FROM FILES (\n"
        "  format = 'PARQUET',\n"
        f"  uris = ['{spec.staging_gcs_uri}']\n"
        ");\n"
        f"MERGE INTO {dest_tbl} AS target\n"
        "USING (\n"
        "  SELECT\n"
        "    trace_id,\n"
        f"    '{spec.spoke_id}' AS spoke_id,\n"
        "    transfer_watermark_utc,\n"
        f"    '{batch_id}' AS batch_id,\n"
        f"    {spec.hmac_key_version} AS hmac_key_version,\n"
        "    start_time,\n"
        "    (TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), transfer_watermark_utc, SECOND) >= 300) AS remote_fragment_pending\n"
        f"  FROM {stage_tbl}\n"
        ") AS src\n"
        "ON target.spoke_id = src.spoke_id\n"
        "  AND target.transfer_watermark_utc = src.transfer_watermark_utc\n"
        "  AND target.batch_id = src.batch_id\n"
        "  AND target.trace_id = src.trace_id\n"
        "WHEN MATCHED THEN UPDATE SET\n"
        "  target.remote_fragment_pending = src.remote_fragment_pending,\n"
        "  target.hmac_key_version = src.hmac_key_version\n"
        "WHEN NOT MATCHED THEN INSERT (\n"
        "  trace_id, spoke_id, transfer_watermark_utc, batch_id, hmac_key_version, start_time, remote_fragment_pending\n"
        ") VALUES (\n"
        "  src.trace_id, src.spoke_id, src.transfer_watermark_utc, src.batch_id, src.hmac_key_version, src.start_time, src.remote_fragment_pending\n"
        ");"
    )
