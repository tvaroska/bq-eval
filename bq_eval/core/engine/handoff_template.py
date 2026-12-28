"""Shared Hub Transfer Port template renderer and validation (`ADR-055`, `ADR-056`, `ADR-057`).

Lives in `bq_eval.core.engine` so both `bq_eval.deploy` (BigQuery CLI/GCS adapters) and
`bq_eval.runner` (offline SQLite adapter) execute the single production template
`sql/gold/templates/gold_hub_transfer.sql.tpl` without violating package layering.
"""

from __future__ import annotations

import hashlib
import itertools
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from bq_eval.core.contract.handoff import (
    HANDOFF_SCHEMA_TABLES,
    OPEN_HANDOFF_TABLES,
    RESTRICTED_HANDOFF_TABLES,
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


MANIFEST_CONTENT_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "gold_handoff_trace_eval": (
        ("trace_id", "s"),
        ("apphub_application_id", "s"),
        ("business_unit", "s"),
        ("effective_risk_tier", "s"),
        ("outcome_id", "s"),
        ("rule0_pass", "b"),
        ("trace_span_cost_usd", "f"),
        ("weighted_burndown_tokens", "f"),
        ("span_count", "i"),
        ("model_call_count", "i"),
        ("has_trace_payload", "b"),
        ("prior_turn_matched", "b"),
    ),
    "gold_handoff_outcomes": (
        ("outcome_id", "s"),
        ("apphub_application_id", "s"),
        ("business_unit", "s"),
        ("outcome_status", "s"),
        ("is_verified", "b"),
        ("trace_count", "i"),
        ("model_cost_usd", "f"),
        ("span_judge_cost_usd", "f"),
        ("ai_cost_usd", "f"),
        ("infra_cost_usd", "f"),
    ),
    "gold_handoff_outcome_traces": (
        ("outcome_id", "s"),
        ("trace_id", "s"),
        ("business_unit", "s"),
        ("verdict_cost_share", "f"),
    ),
    "gold_handoff_eval_verdicts": (
        ("eval_id", "s"),
        ("trace_id", "s"),
        ("apphub_application_id", "s"),
        ("rubric_id", "s"),
        ("rubric_version", "s"),
        ("judge_model_snapshot_id", "s"),
        ("judge_prompt_sha256", "s"),
        ("sampling_stratum", "s"),
        ("rule0_pass", "b"),
        ("ordinal_score", "i"),
        ("binary_pass", "b"),
        ("judge_status", "s"),
        ("is_synthetic", "b"),
    ),
    "gold_handoff_sme_labels": (
        ("label_id", "s"),
        ("trace_id", "s"),
        ("apphub_application_id", "s"),
        ("rubric_id", "s"),
        ("rubric_version", "s"),
        ("rater_a_id", "s"),
        ("rater_b_id", "s"),
        ("human_ordinal_score", "i"),
        ("human_pass", "b"),
        ("judge_ordinal_score", "i"),
        ("judge_pass", "b"),
        ("judge_model_snapshot_id", "s"),
        ("judge_prompt_sha256", "s"),
        ("validation_expiry_date", "d"),
    ),
    "gold_handoff_bq_query_jobs": (
        ("job_id", "s"),
        ("apphub_application_id", "s"),
        ("outcome_id", "s"),
        ("total_bytes_billed", "i"),
        ("total_slot_ms", "i"),
        ("pricing_mode", "s"),
        ("query_cost_usd", "f"),
    ),
    "gold_handoff_tombstones": (
        ("entity_type", "s"),
        ("entity_id", "s"),
        ("reason", "s"),
    ),
    "gold_handoff_staging_runs": (
        ("run_id", "s"),
        ("run_status", "s"),
        ("refusal_reason", "s"),
        ("trace_eval_count", "i"),
        ("outcome_count", "i"),
        ("sanitized_value_count", "i"),
    ),
    "gold_handoff_open_waterfall": (
        ("trace_id", "s"),
        ("span_id", "s"),
        ("apphub_application_id", "s"),
        ("model_name", "s"),
        ("status_code", "s"),
        ("span_call_ok", "b"),
        ("serving_traffic_type", "s"),
        ("input_tokens", "i"),
        ("output_tokens", "i"),
        ("weighted_burndown_tokens", "f"),
        ("span_cost_usd", "f"),
        ("pt_weighted_burndown_tokens", "f"),
        ("paygo_weighted_burndown_tokens", "f"),
        ("paygo_span_cost_usd", "f"),
    ),
    "gold_handoff_open_kpi": (
        ("usage_hour", "t"),
        ("apphub_application_id", "s"),
        ("model_name", "s"),
        ("finops_traffic_type", "s"),
        ("serving_traffic_type", "s"),
        ("span_count", "i"),
        ("input_tokens", "i"),
        ("output_tokens", "i"),
        ("weighted_burndown_tokens", "f"),
        ("total_cost_usd", "f"),
    ),
    "gold_handoff_request_reconciliation": (
        ("usage_hour", "t"),
        ("apphub_application_id", "s"),
        ("model_name", "s"),
        ("otel_span_count", "i"),
        ("server_request_count", "i"),
        ("server_rate_limit_429_count", "i"),
        ("server_capacity_contention_429_count", "i"),
        ("tier_downgrade_count", "i"),
        ("tier_backup_escalation_count", "i"),
        ("otel_total_tokens", "i"),
        ("server_total_tokens", "i"),
        ("reconciliation_status", "s"),
    ),
    "gold_handoff_nudge_events": (
        ("event_id", "s"),
        ("trace_owner_app_id", "s"),
        ("nudge_id", "s"),
        ("event_type", "s"),
        ("feedback_reason", "s"),
    ),
    "gold_handoff_burst_metrics_1m": (
        ("minute_utc", "t"),
        ("runtime_pool_id", "s"),
        ("trace_owner_app_id", "s"),
        ("risk_tier", "s"),
        ("weighted_burndown_units", "f"),
        ("committed_capacity_units", "f"),
        ("peak_burst_ratio", "f"),
        ("http_429_count", "i"),
        ("rate_limit_429_count", "i"),
        ("capacity_contention_429_count", "i"),
    ),
    "gold_handoff_app_registry": (
        ("app_id", "s"),
        ("apphub_application_id", "s"),
        ("environment", "s"),
        ("owner", "s"),
        ("business_unit", "s"),
        ("risk_tier", "s"),
        ("sampling_mode", "s"),
        ("validation_expiry_date", "d"),
    ),
    "gold_handoff_capacity_pools": (
        ("order_id", "s"),
        ("pool_id", "s"),
        ("runtime_pool_id", "s"),
        ("model", "s"),
        ("region", "s"),
        ("committed_units", "f"),
        ("unit_rate", "f"),
        ("reserved_capacity_tpm", "f"),
        ("renewal_type", "s"),
        ("expiry_date", "d"),
    ),
    "gold_handoff_capacity_allocations": (
        ("allocation_id", "s"),
        ("pool_id", "s"),
        ("runtime_pool_id", "s"),
        ("app_id", "s"),
        ("cost_center", "s"),
        ("funded_units", "f"),
    ),
    "gold_handoff_allowed_models": (
        ("provider", "s"),
        ("model", "s"),
        ("region", "s"),
        ("environment", "s"),
        ("business_unit", "s"),
        ("risk_tier", "s"),
        ("app_id", "s"),
        ("is_allowed", "b"),
        ("invokable_status", "s"),
        ("zdr_allowed", "b"),
        ("lifecycle_tier", "s"),
        ("eol_date", "d"),
        ("migration_target_model", "s"),
    ),
    "gold_handoff_workload_thresholds": (
        ("apphub_application_id", "s"),
        ("cost_center", "s"),
        ("sla_latency_ms", "f"),
        ("max_tool_calls", "i"),
        ("monthly_budget_usd", "f"),
        ("is_external_counterparty", "b"),
        ("funded_gsus", "f"),
        ("lifecycle_track_policy", "s"),
        ("effective_from", "t"),
        ("effective_to", "t"),
    ),
}


def _fmt_manifest_bool(val: object) -> str:
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, (int, float)):
        return "1" if val != 0 else "0"
    return "1" if str(val).strip().lower() in {"1", "true", "t"} else "0"


def _fmt_manifest_float(val: object) -> str:
    scaled = float(str(val)) * 1_000_000.0
    rounded = math.floor(scaled + 0.5) if scaled >= 0 else -math.floor(-scaled + 0.5)
    return str(rounded)


def _fmt_manifest_ts(val: object, col_name: str) -> str:
    raw = str(val).strip()
    if raw.endswith(" UTC"):
        raw = f"{raw[:-4]}+00:00"
    return format_bq_ts(parse_iso_utc(raw, col_name))


def _fmt_manifest_cell(val: object, kind: str, col_name: str) -> str:
    if val is None:
        return ""
    if kind == "t":
        return _fmt_manifest_ts(val, col_name)
    dispatch: dict[str, Callable[[object], str]] = {
        "s": str,
        "i": lambda v: str(int(str(v))),
        "b": _fmt_manifest_bool,
        "f": _fmt_manifest_float,
        "d": lambda v: str(v)[:10],
    }
    formatter = dispatch.get(kind)
    if formatter is None:
        raise ValueError(f"Unsupported manifest column kind: {kind!r}")
    return formatter(val)


def compute_table_content_digest(
    table_name: str,
    rows: Sequence[Mapping[str, object]],
) -> str:
    """Compute the order-independent SHA-256 content digest for one transferred hand-off table."""
    if not rows:
        return "empty"
    col_specs = MANIFEST_CONTENT_COLUMNS[table_name]
    row_hashes = sorted(
        hashlib.sha256(
            "|".join(
                _fmt_manifest_cell(row.get(col_name), kind, col_name)
                for col_name, kind in col_specs
            ).encode("utf-8")
        ).hexdigest()
        for row in rows
    )
    return hashlib.sha256(",".join(row_hashes).encode("utf-8")).hexdigest()


def compute_transfer_manifest_sha256(  # noqa: PLR0913
    *,
    source_region: str,
    batch_id: str,
    window_from_time: str,
    window_to_time: str,
    counts: Mapping[str, int],
    table_rows: Mapping[str, Sequence[Mapping[str, object]]] | None = None,
    table_digests: Mapping[str, str] | None = None,
) -> str:
    """Compute the canonical SHA-256 digest matching BigQuery SQL, Terraform, and offline adapters."""
    bq_from = format_bq_ts(parse_iso_utc(window_from_time, "window_from_time"))
    bq_to = format_bq_ts(parse_iso_utc(window_to_time, "window_to_time"))
    digests: list[str] = []
    for tname in TRANSFERRED_HANDOFF_TABLES:
        if table_digests is not None and tname in table_digests:
            digests.append(table_digests[tname])
        elif table_rows is not None and tname in table_rows:
            digests.append(compute_table_content_digest(tname, table_rows[tname]))
        else:
            digests.append("empty")
    parts = [
        source_region,
        batch_id,
        bq_from,
        bq_to,
        *(str(int(counts.get(k, 0))) for k in TRANSFERRED_HANDOFF_TABLES),
        *digests,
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
    src_ho = validate_sql_identifier(spec.source_handoff_dataset, "source_handoff_dataset")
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
            "source_handoff_dataset": src_ho,
            "hub_handoff_dataset": hub_ho,
            "staging_gcs_uri": staging_uri,
            "batch_id": batch_id,
        }
    )
    return normalized, format_bq_ts(from_dt), format_bq_ts(to_dt)


def _writer_watermark_union(tables: Sequence[str]) -> str:
    return "\n            UNION ALL ".join(
        f"SELECT MAX(staged_at) AS ts FROM _xfer_{tname}"  # noqa: S608
        for tname in tables
    )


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
        "hub_project": norm.hub_project,
        "hub_handoff_dataset": norm.hub_handoff_dataset,
        "source_region": norm.source_region,
        "transport_mode": transport_mode,
        "from_expr": f"TIMESTAMP '{bq_from}'",
        "to_expr": f"TIMESTAMP '{bq_to}'",
        "batch_expr": f"'{norm.batch_id}'",
        "active_window_hours": str(norm.active_window_hours),
        "open_writer_watermark_sql": _writer_watermark_union(OPEN_HANDOFF_TABLES),
        "restricted_writer_watermark_sql": _writer_watermark_union(RESTRICTED_HANDOFF_TABLES),
    }
    for tname in HANDOFF_SCHEMA_TABLES:
        short = tname.removeprefix("gold_handoff_")
        values[f"cols_{short}"] = ", ".join(c.name for c in schemas[tname])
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
