"""Shared Hub Transfer Port template renderer and validation (`ADR-055`, `ADR-056`, `ADR-057`).

Lives in `bq_eval.core.engine` so both `bq_eval.deploy` (BigQuery CLI/GCS adapters) and
`bq_eval.runner` (offline SQLite adapter) execute the single production template
`sql/gold/templates/gold_hub_transfer.sql.tpl` without violating package layering.
"""

from __future__ import annotations

import hashlib
import itertools
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from bq_eval.core.contract.handoff import (
    FORBIDDEN_HANDOFF_COLUMNS,
    HANDOFF_PROVENANCE_COLUMNS,
    HANDOFF_SCHEMA_TABLES,
    STAGED_HANDOFF_TABLES,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
    HandoffTransferReceipt,
    HandoffTransferSpec,
    HandoffTransportMode,
)
from bq_eval.core.engine.resources import resolve_packaged_data
from bq_eval.core.engine.sql_eval import validate_sql_identifier

_REGION_RE = re.compile(r"^[a-zA-Z0-9_-]{2,32}$")
_BATCH_ID_RE = re.compile(r"^[a-zA-Z0-9_.:-]{4,128}$")
_GCS_URI_RE = re.compile(r"^gs://[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]/[a-zA-Z0-9_./-]+$")
_UNRESOLVED_TPL_RE = re.compile(r"\$\{[a-zA-Z0-9_]+\}")
_STAGED_SET: frozenset[str] = frozenset(STAGED_HANDOFF_TABLES)

HANDOFF_TRANSFER_SOURCE_RELATIONS: tuple[tuple[str, str], ...] = (
    ("handoff", "gold_handoff_trace_eval"),
    ("handoff", "gold_handoff_outcomes"),
    ("handoff", "gold_handoff_outcome_traces"),
    ("handoff", "gold_handoff_tombstones"),
    ("handoff", "gold_handoff_staging_runs"),
    ("handoff", "gold_handoff_open_waterfall"),
    ("handoff", "gold_handoff_open_kpi"),
    ("handoff", "gold_handoff_request_reconciliation"),
    ("handoff", "gold_handoff_nudge_events"),
    ("gold", "v_eval_verdicts_text_free"),
    ("gold", "sme_labels"),
    ("gold", "v_regional_bq_query_jobs"),
    ("gold", "workload_thresholds"),
    ("silver_open", "burst_metrics_1m"),
    ("silver_ref", "app_registry"),
    ("silver_ref", "capacity_pools"),
    ("silver_ref", "capacity_allocations"),
    ("silver_ref", "allowed_models"),
)


def parse_iso_utc(raw: str, name: str) -> datetime:
    """Parse an ISO-8601 timestamp string with explicit timezone offset into UTC."""
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError(f"{name} must be a non-empty ISO-8601 UTC timestamp.")
    normalized = f"{cleaned[:-1]}+00:00" if cleaned.endswith(("Z", "z")) else cleaned
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        raise ValueError(f"{name} must include a timezone offset (UTC): {raw!r}")
    return dt.astimezone(UTC)


def format_bq_ts(dt: datetime) -> str:
    """Format a UTC datetime matching BigQuery `FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S UTC', ...)`."""
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f UTC")


def resolve_sql_dir(sql_dir: Path | None) -> Path:
    """Resolve explicit or packaged `sql/` root directory."""
    return sql_dir if sql_dir is not None else resolve_packaged_data("sql")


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
    bq_from = format_bq_ts(parse_iso_utc(window_from_time, "window_from_time"))
    bq_to = format_bq_ts(parse_iso_utc(window_to_time, "window_to_time"))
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
    from_dt = parse_iso_utc(spec.from_time, "from_time")
    to_dt = parse_iso_utc(spec.to_time, "to_time")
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
    return normalized, format_bq_ts(from_dt), format_bq_ts(to_dt)


def load_handoff_schema_columns(
    sql_dir: Path | None = None,
) -> dict[str, tuple[HandoffColumnSpec, ...]]:
    """Load ordered column specs from `sql/gold/schema/gold_handoff_*.json` and guard forbidden columns."""
    schema_dir = resolve_sql_dir(sql_dir) / "gold" / "schema"
    if not schema_dir.is_dir():
        raise ValueError(f"Missing Gold hand-off schema directory: {schema_dir}")
    out: dict[str, tuple[HandoffColumnSpec, ...]] = {}
    for table_name in HANDOFF_SCHEMA_TABLES:
        path = schema_dir / f"{table_name}.json"
        raw = json.loads(path.read_text(encoding="utf-8"))
        specs = tuple(HandoffColumnSpec.model_validate(item) for item in raw)
        leaked = sorted({c.name for c in specs} & FORBIDDEN_HANDOFF_COLUMNS)
        if leaked:
            raise ValueError(f"Forbidden restricted columns in {table_name}.json: {leaked}")
        out[table_name] = specs
    return out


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


_SECTION_NAMES: tuple[str, ...] = (
    "declarations",
    "watermark_lookup",
    "extract_temp_tables",
    "commit_transaction",
)
_MANIFEST_START_MARKER = "-- @expr:manifest_sha256_start"
_MANIFEST_END_MARKER = "-- @expr:manifest_sha256_end"


@dataclass(frozen=True)
class TransferTemplateSections:
    """Explicit named sections extracted from rendered `gold_hub_transfer.sql.tpl`."""

    declarations: str
    watermark_lookup: str
    extract_temp_tables: str
    commit_transaction: str
    manifest_sha256_expr: str


def split_transfer_template_sections(rendered_sql: str) -> TransferTemplateSections:
    """Parse explicit `-- @section:*` and `-- @expr:manifest_sha256_*` regions from rendered template SQL."""
    positions: list[tuple[str, int, int]] = []
    for name in _SECTION_NAMES:
        marker = f"-- @section:{name}"
        idx = rendered_sql.find(marker)
        if idx == -1:
            raise ValueError(f"gold_hub_transfer.sql.tpl missing required marker {marker!r}")
        positions.append((name, idx, idx + len(marker)))
    for prev, curr in itertools.pairwise(positions):
        if prev[1] >= curr[1]:
            raise ValueError(
                f"gold_hub_transfer.sql.tpl sections out of order: {prev[0]!r} vs {curr[0]!r}"
            )
    sections: dict[str, str] = {}
    for idx, (name, _, body_start) in enumerate(positions):
        body_end = positions[idx + 1][1] if idx + 1 < len(positions) else len(rendered_sql)
        sections[name] = rendered_sql[body_start:body_end].strip()

    expr_start = rendered_sql.find(_MANIFEST_START_MARKER)
    expr_end = rendered_sql.find(_MANIFEST_END_MARKER)
    if expr_start == -1 or expr_end == -1 or expr_end <= expr_start:
        raise ValueError(
            "gold_hub_transfer.sql.tpl missing required manifest_sha256 expression markers."
        )
    manifest_expr = rendered_sql[expr_start + len(_MANIFEST_START_MARKER) : expr_end].strip()
    if not manifest_expr:
        raise ValueError("gold_hub_transfer.sql.tpl manifest_sha256 expression is empty.")
    return TransferTemplateSections(
        declarations=sections["declarations"],
        watermark_lookup=sections["watermark_lookup"],
        extract_temp_tables=sections["extract_temp_tables"],
        commit_transaction=sections["commit_transaction"],
        manifest_sha256_expr=manifest_expr,
    )


def render_transfer_template(  # noqa: PLR0913
    norm: HandoffTransferSpec,
    schemas: Mapping[str, tuple[HandoffColumnSpec, ...]],
    bq_from: str,
    bq_to: str,
    *,
    sql_dir: Path | None,
    transport_mode: str,
) -> str:
    """Render `sql/gold/templates/gold_hub_transfer.sql.tpl` and fail closed on unresolved tokens."""
    tpl_path = resolve_sql_dir(sql_dir) / "gold" / "templates" / "gold_hub_transfer.sql.tpl"
    rendered = tpl_path.read_text(encoding="utf-8")
    for key, val in _template_vars(
        norm, schemas, bq_from, bq_to, transport_mode=transport_mode
    ).items():
        rendered = rendered.replace(f"${{{key}}}", val)
    unresolved = sorted(set(_UNRESOLVED_TPL_RE.findall(rendered)))
    if unresolved:
        raise ValueError(f"Unresolved placeholders in gold_hub_transfer.sql.tpl: {unresolved}")
    return rendered


def receipt_from_batch_row(
    row: Mapping[str, object],
    *,
    transport_mode: HandoffTransportMode,
) -> HandoffTransferReceipt:
    """Build a validated `HandoffTransferReceipt` from one `gold_handoff_batches` row."""
    return HandoffTransferReceipt(
        source_region=str(row["source_region"]),
        batch_id=str(row["batch_id"]),
        window_from_time=str(row["window_from_time"]),
        window_to_time=str(row["window_to_time"]),
        watermark_from_time=str(row.get("watermark_from_time", "")),
        watermark_to_time=str(row.get("watermark_to_time", "")),
        transport_mode=transport_mode,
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
