"""Offline Runner Adapter for the region-to-hub Hub Transfer Port (`ADR-055`, `ADR-056`)."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

from bq_eval.core.contract.handoff import (
    FORBIDDEN_HANDOFF_COLUMNS,
    HANDOFF_PROVENANCE_COLUMNS,
    STAGED_HANDOFF_TABLES,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
    HandoffTransferReceipt,
)
from bq_eval.core.engine.resources import resolve_packaged_data
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.runner.engine.loader import OfflineSqlRunner

_REGION_RE = re.compile(r"^[a-zA-Z0-9_-]{2,32}$")
_EPOCH_DT = datetime(1970, 1, 1, tzinfo=UTC)
_STAGED_SET: frozenset[str] = frozenset(STAGED_HANDOFF_TABLES)
_FULL_SYNC_TABLES: frozenset[str] = frozenset(
    {
        "gold_handoff_sme_labels",
        "gold_handoff_app_registry",
        "gold_handoff_capacity_pools",
        "gold_handoff_capacity_allocations",
        "gold_handoff_allowed_models",
        "gold_handoff_workload_thresholds",
    }
)
_ACTIVE_WINDOW_TABLES: dict[str, tuple[str, str | None]] = {
    "gold_handoff_eval_verdicts": ("evaluated_at", "eval_id"),
    "gold_handoff_bq_query_jobs": ("created_at", "job_id"),
    "gold_handoff_burst_metrics_1m": ("minute_utc", None),
}
_STAGED_KEY_COL: dict[str, tuple[str, str | None]] = {
    "gold_handoff_trace_eval": ("trace_start_time", "trace_id"),
    "gold_handoff_outcomes": ("activity_time", "outcome_id"),
    "gold_handoff_outcome_traces": ("activity_time", "outcome_id"),
    "gold_handoff_tombstones": ("staged_at", "staged_at"),
    "gold_handoff_staging_runs": ("staged_at", "run_id"),
    "gold_handoff_open_waterfall": ("start_time", "trace_id"),
    "gold_handoff_open_kpi": ("usage_hour", "usage_hour"),
    "gold_handoff_request_reconciliation": ("usage_hour", "usage_hour"),
    "gold_handoff_nudge_events": ("event_time", "event_id"),
}


def _load_schema_columns(sql_dir: Path | None) -> dict[str, tuple[HandoffColumnSpec, ...]]:
    base = (sql_dir if sql_dir is not None else resolve_packaged_data("sql")) / "core" / "schema"
    out: dict[str, tuple[HandoffColumnSpec, ...]] = {}
    for tname in (*TRANSFERRED_HANDOFF_TABLES, "gold_handoff_batches"):
        raw = json.loads((base / f"{tname}.json").read_text(encoding="utf-8"))
        out[tname] = tuple(HandoffColumnSpec(**item) for item in raw)
    return out


def _normalize_iso_utc(raw: str, name: str) -> datetime:
    cleaned = raw.strip()
    norm = f"{cleaned[:-1]}+00:00" if cleaned.endswith(("Z", "z")) else cleaned
    dt = datetime.fromisoformat(norm)
    if dt.tzinfo is None:
        raise ValueError(f"{name} must include timezone offset (UTC): {raw!r}")
    return dt.astimezone(UTC)


def _format_bq_ts(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f UTC")


def _parse_row_ts(raw: object) -> datetime | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if text.endswith(" UTC"):
        text = f"{text[:-4]}+00:00"
    elif text.endswith(("Z", "z")):
        text = f"{text[:-1]}+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _in_clause(column: str, values: Sequence[str]) -> str:
    if not values:
        return ""
    escaped = ", ".join("'" + v.replace("'", "''") + "'" for v in sorted(set(values)))
    return f" OR {column} IN ({escaped})"


def _hour_floor(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


def _build_extract_sql(  # noqa: PLR0913
    table_name: str,
    col_names: tuple[str, ...],
    non_prov: str,
    prov: str,
    *,
    source_region: str,
    bq_from: str,
    bq_to: str,
    bq_active_from: str,
    bq_wm_from: str,
    bq_hour_from: str,
    bq_hour_to: str,
    src_gold: str,
    src_ho: str,
    src_ref: str,
    src_open: str,
    transferred_outcome_ids: Sequence[str],
) -> str:
    cols_csv = ", ".join(col_names)
    wm_or_win = (
        f"(staged_at > TIMESTAMP '{bq_wm_from}' "
        f"OR (window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}')"
    )
    staged_ts_cols: dict[str, tuple[str, str, str]] = {
        "gold_handoff_trace_eval": ("trace_start_time", bq_from, bq_to),
        "gold_handoff_outcomes": ("activity_time", bq_from, bq_to),
        "gold_handoff_outcome_traces": ("activity_time", bq_from, bq_to),
        "gold_handoff_open_waterfall": ("start_time", bq_from, bq_to),
        "gold_handoff_open_kpi": ("usage_hour", bq_hour_from, bq_hour_to),
        "gold_handoff_request_reconciliation": ("usage_hour", bq_hour_from, bq_hour_to),
        "gold_handoff_nudge_events": ("event_time", bq_from, bq_to),
    }
    if table_name in staged_ts_cols:
        ts_col, lo, hi = staged_ts_cols[table_name]
        extra = (
            _in_clause("outcome_id", transferred_outcome_ids)
            if table_name == "gold_handoff_outcome_traces"
            else ""
        )
        return (
            f"SELECT {cols_csv} FROM `{src_ho}.{table_name}` "  # noqa: S608
            f"WHERE source_region = '{source_region}' AND {wm_or_win} "
            f"OR ({ts_col} >= TIMESTAMP '{lo}' AND {ts_col} < TIMESTAMP '{hi}'){extra})"
        )
    if table_name in ("gold_handoff_tombstones", "gold_handoff_staging_runs"):
        return (
            f"SELECT {cols_csv} FROM `{src_ho}.{table_name}` "  # noqa: S608
            f"WHERE source_region = '{source_region}' AND {wm_or_win})"
        )
    active_sources: dict[str, tuple[str, str]] = {
        "gold_handoff_eval_verdicts": (f"`{src_gold}.v_eval_verdicts_text_free`", "evaluated_at"),
        "gold_handoff_bq_query_jobs": (f"`{src_gold}.v_regional_bq_query_jobs`", "created_at"),
        "gold_handoff_burst_metrics_1m": (f"`{src_open}.burst_metrics_1m`", "minute_utc"),
    }
    if table_name in active_sources:
        rel, ts_col = active_sources[table_name]
        return (
            f"SELECT {prov}, {non_prov} FROM {rel} "  # noqa: S608
            f"WHERE {ts_col} >= TIMESTAMP '{bq_active_from}' AND {ts_col} < TIMESTAMP '{bq_to}'"
        )
    ref_map = {
        "gold_handoff_sme_labels": f"`{src_gold}.sme_labels`",
        "gold_handoff_app_registry": f"`{src_ref}.app_registry`",
        "gold_handoff_capacity_pools": f"`{src_ref}.capacity_pools`",
        "gold_handoff_capacity_allocations": f"`{src_ref}.capacity_allocations`",
        "gold_handoff_allowed_models": f"`{src_ref}.allowed_models`",
        "gold_handoff_workload_thresholds": f"`{src_gold}.workload_thresholds`",
    }
    return f"SELECT {prov}, {non_prov} FROM {ref_map[table_name]}"  # noqa: S608


def _extract_region_table_rows(  # noqa: PLR0913
    region_runner: OfflineSqlRunner,
    table_name: str,
    cols: Sequence[HandoffColumnSpec],
    *,
    source_region: str,
    bq_from: str,
    bq_to: str,
    bq_active_from: str,
    bq_wm_from: str,
    bq_hour_from: str,
    bq_hour_to: str,
    src_gold: str,
    src_ho: str,
    src_ref: str,
    src_open: str,
    transferred_outcome_ids: Sequence[str],
) -> tuple[tuple[str, ...], list[dict[str, object]]]:
    col_names = tuple(c.name for c in cols)
    non_prov = ", ".join(c.name for c in cols if c.name not in HANDOFF_PROVENANCE_COLUMNS)
    prov = (
        f"'{source_region}' AS source_region, "
        f"TIMESTAMP '{bq_from}' AS window_from_time, "
        f"TIMESTAMP '{bq_to}' AS window_to_time"
    )
    sql = _build_extract_sql(
        table_name,
        col_names,
        non_prov,
        prov,
        source_region=source_region,
        bq_from=bq_from,
        bq_to=bq_to,
        bq_active_from=bq_active_from,
        bq_wm_from=bq_wm_from,
        bq_hour_from=bq_hour_from,
        bq_hour_to=bq_hour_to,
        src_gold=src_gold,
        src_ho=src_ho,
        src_ref=src_ref,
        src_open=src_open,
        transferred_outcome_ids=transferred_outcome_ids,
    )
    res = region_runner.query(sql)
    if tuple(res.columns) != col_names:
        raise ValueError(
            f"Offline transfer column drift for {table_name}: expected {col_names}, got {res.columns}"
        )
    leaked = sorted(set(res.columns) & FORBIDDEN_HANDOFF_COLUMNS)
    if leaked:
        raise ValueError(f"Forbidden restricted columns in transfer for {table_name}: {leaked}")
    return col_names, [dict(row) for row in res.rows]


def _batch_key_for_table(table_name: str, rows: Sequence[Mapping[str, object]]) -> frozenset[str]:
    if table_name in _STAGED_KEY_COL:
        key_col = _STAGED_KEY_COL[table_name][1]
    elif table_name in _ACTIVE_WINDOW_TABLES:
        key_col = _ACTIVE_WINDOW_TABLES[table_name][1]
    else:
        return frozenset()
    if key_col is None:
        return frozenset()
    return frozenset(str(r[key_col]) for r in rows if r.get(key_col) is not None)


def _is_tombstoned(
    table_name: str,
    row: Mapping[str, object],
    tomb_outcomes: frozenset[str],
    tomb_traces: frozenset[str],
) -> bool:
    if table_name in ("gold_handoff_outcomes", "gold_handoff_outcome_traces"):
        return str(row.get("outcome_id") or "") in tomb_outcomes
    if table_name == "gold_handoff_trace_eval":
        return str(row.get("trace_id") or "") in tomb_traces
    return False


def _keep_existing_hub_row(  # noqa: PLR0911, PLR0913
    table_name: str,
    row: Mapping[str, object],
    *,
    source_region: str,
    from_dt: datetime,
    to_dt: datetime,
    active_from_dt: datetime,
    batch_keys: frozenset[str],
    tomb_outcomes: frozenset[str],
    tomb_traces: frozenset[str],
) -> bool:
    if str(row.get("source_region", "")) != source_region:
        return True
    if table_name in _FULL_SYNC_TABLES or _is_tombstoned(
        table_name, row, tomb_outcomes, tomb_traces
    ):
        return False
    if table_name in _ACTIVE_WINDOW_TABLES:
        ts_col, key_col = _ACTIVE_WINDOW_TABLES[table_name]
        ts = _parse_row_ts(row.get(ts_col))
        in_win = ts is not None and active_from_dt <= ts < to_dt
        key_hit = key_col is not None and str(row.get(key_col) or "") in batch_keys
        return not (in_win or key_hit)
    if table_name == "gold_handoff_staging_runs":
        return str(row.get("run_id") or "") not in batch_keys
    w_from = _parse_row_ts(row.get("window_from_time"))
    w_to = _parse_row_ts(row.get("window_to_time"))
    if w_from is not None and w_to is not None and w_from >= from_dt and w_to <= to_dt:
        return False
    ts_col, key_col = _STAGED_KEY_COL[table_name]
    key_hit = key_col is not None and str(row.get(key_col) or "") in batch_keys
    if table_name in (
        "gold_handoff_open_kpi",
        "gold_handoff_request_reconciliation",
        "gold_handoff_tombstones",
    ):
        return not key_hit
    ts = _parse_row_ts(row.get(ts_col))
    in_win = ts is not None and from_dt <= ts < to_dt
    return not (in_win or key_hit)


def _lookup_hub_watermark(hub_runner: OfflineSqlRunner, hub_ho: str, region: str) -> datetime:
    rows = hub_runner.query(
        f"SELECT MAX(watermark_to_time) AS wm FROM `{hub_ho}.gold_handoff_batches` "  # noqa: S608
        f"WHERE source_region = '{region}'"
    ).rows
    if rows and rows[0].get("wm") is not None:
        parsed = _parse_row_ts(rows[0]["wm"])
        if parsed is not None:
            return parsed
    return _EPOCH_DT


def transfer_region_to_hub_offline(  # noqa: PLR0913
    region_runner: OfflineSqlRunner,
    hub_runner: OfflineSqlRunner,
    *,
    source_region: str,
    from_time: str,
    to_time: str,
    source_gold_dataset: str = "agent_eval",
    source_handoff_dataset: str = "agent_eval_handoff",
    source_silver_ref_dataset: str = "silver_ref",
    source_silver_open_dataset: str = "silver_open",
    hub_handoff_dataset: str = "agent_eval_handoff",
    active_window_hours: int = 720,
    batch_id: str = "",
    sql_dir: Path | None = None,
) -> HandoffTransferReceipt:
    """Transfer one regional settled window + watermark catch-up into an isolated Hub runner."""
    region = source_region.strip()
    if not _REGION_RE.fullmatch(region):
        raise ValueError(f"Invalid source_region: {source_region!r}")
    from_dt = _normalize_iso_utc(from_time, "from_time")
    to_dt = _normalize_iso_utc(to_time, "to_time")
    if from_dt >= to_dt:
        raise ValueError(f"from_time ({from_time}) must precede to_time ({to_time}).")
    if active_window_hours < 1:
        raise ValueError(f"active_window_hours must be >= 1, got {active_window_hours}")
    src_gold = validate_sql_identifier(source_gold_dataset, "source_gold_dataset")
    src_ho = validate_sql_identifier(source_handoff_dataset, "source_handoff_dataset")
    src_ref = validate_sql_identifier(source_silver_ref_dataset, "source_silver_ref_dataset")
    src_open = validate_sql_identifier(source_silver_open_dataset, "source_silver_open_dataset")
    hub_ho = validate_sql_identifier(hub_handoff_dataset, "hub_handoff_dataset")

    active_from_dt = min(from_dt, to_dt - timedelta(hours=active_window_hours))
    wm_from_dt = _lookup_hub_watermark(hub_runner, hub_ho, region)
    bq_from, bq_to = _format_bq_ts(from_dt), _format_bq_ts(to_dt)
    bq_active_from = _format_bq_ts(active_from_dt)
    bq_wm_from = _format_bq_ts(wm_from_dt)
    bq_hour_from = _format_bq_ts(_hour_floor(from_dt))
    bq_hour_to = _format_bq_ts(_hour_floor(to_dt) + timedelta(hours=1))
    eff_batch = batch_id.strip() or (
        f"xfer-{region}-{from_dt.strftime('%Y%m%dT%H%M%SZ')}-{to_dt.strftime('%Y%m%dT%H%M%SZ')}"
    )

    schemas = _load_schema_columns(sql_dir)
    extracted: dict[str, list[dict[str, object]]] = {}
    outcome_ids: list[str] = []
    for tname in TRANSFERRED_HANDOFF_TABLES:
        _, rows = _extract_region_table_rows(
            region_runner,
            tname,
            schemas[tname],
            source_region=region,
            bq_from=bq_from,
            bq_to=bq_to,
            bq_active_from=bq_active_from,
            bq_wm_from=bq_wm_from,
            bq_hour_from=bq_hour_from,
            bq_hour_to=bq_hour_to,
            src_gold=src_gold,
            src_ho=src_ho,
            src_ref=src_ref,
            src_open=src_open,
            transferred_outcome_ids=outcome_ids,
        )
        extracted[tname] = rows
        if tname == "gold_handoff_outcomes":
            outcome_ids = [str(r["outcome_id"]) for r in rows if r.get("outcome_id")]

    wm_to_dt = wm_from_dt
    for tname in _STAGED_SET:
        for row in extracted.get(tname, ()):
            ts = _parse_row_ts(row.get("staged_at"))
            if ts is not None and ts > wm_to_dt:
                wm_to_dt = ts

    tomb_outcomes = frozenset(
        str(r["entity_id"])
        for r in extracted.get("gold_handoff_tombstones", ())
        if str(r.get("entity_type")) == "outcome" and r.get("entity_id")
    )
    tomb_traces = frozenset(
        str(r["entity_id"])
        for r in extracted.get("gold_handoff_tombstones", ())
        if str(r.get("entity_type")) == "trace" and r.get("entity_id")
    )

    for tname in TRANSFERRED_HANDOFF_TABLES:
        col_names = tuple(c.name for c in schemas[tname])
        hub_fqn = f"{hub_ho}.{tname}"
        existing = [
            dict(r)
            for r in hub_runner.query(f"SELECT * FROM `{hub_fqn}`").rows  # noqa: S608
        ]
        batch_keys = _batch_key_for_table(tname, extracted[tname])
        kept = [
            r
            for r in existing
            if _keep_existing_hub_row(
                tname,
                r,
                source_region=region,
                from_dt=from_dt,
                to_dt=to_dt,
                active_from_dt=active_from_dt,
                batch_keys=batch_keys,
                tomb_outcomes=tomb_outcomes,
                tomb_traces=tomb_traces,
            )
        ]
        hub_runner.load_rows(
            hub_fqn, [*kept, *extracted[tname]], extra_columns=col_names, append=False
        )

    counts = {tname: len(extracted[tname]) for tname in TRANSFERRED_HANDOFF_TABLES}
    manifest_parts = [
        region,
        eff_batch,
        bq_from,
        bq_to,
        *(str(counts[tname]) for tname in TRANSFERRED_HANDOFF_TABLES),
    ]
    manifest = hashlib.sha256("|".join(manifest_parts).encode("utf-8")).hexdigest()
    transferred_at = datetime.now(UTC).isoformat()
    batch_row: dict[str, object] = {
        "source_region": region,
        "batch_id": eff_batch,
        "window_from_time": from_dt.isoformat(),
        "window_to_time": to_dt.isoformat(),
        "watermark_from_time": wm_from_dt.isoformat(),
        "watermark_to_time": wm_to_dt.isoformat(),
        "transport_mode": "offline",
        "trace_eval_count": counts["gold_handoff_trace_eval"],
        "outcome_count": counts["gold_handoff_outcomes"],
        "outcome_trace_count": counts["gold_handoff_outcome_traces"],
        "eval_verdict_count": counts["gold_handoff_eval_verdicts"],
        "sme_label_count": counts["gold_handoff_sme_labels"],
        "bq_query_job_count": counts["gold_handoff_bq_query_jobs"],
        "tombstone_count": counts["gold_handoff_tombstones"],
        "staging_run_count": counts["gold_handoff_staging_runs"],
        "open_waterfall_count": counts["gold_handoff_open_waterfall"],
        "open_kpi_count": counts["gold_handoff_open_kpi"],
        "manifest_sha256": manifest,
        "transferred_at": transferred_at,
    }
    batches_fqn = f"{hub_ho}.gold_handoff_batches"
    existing_batches = [
        dict(r)
        for r in hub_runner.query(f"SELECT * FROM `{batches_fqn}`").rows  # noqa: S608
        if not (str(r.get("source_region")) == region and str(r.get("batch_id")) == eff_batch)
    ]
    hub_runner.load_rows(
        batches_fqn,
        [*existing_batches, batch_row],
        extra_columns=tuple(c.name for c in schemas["gold_handoff_batches"]),
        append=False,
    )
    return HandoffTransferReceipt(
        source_region=region,
        batch_id=eff_batch,
        window_from_time=from_dt.isoformat(),
        window_to_time=to_dt.isoformat(),
        watermark_from_time=wm_from_dt.isoformat(),
        watermark_to_time=wm_to_dt.isoformat(),
        transport_mode="offline",
        trace_eval_count=counts["gold_handoff_trace_eval"],
        outcome_count=counts["gold_handoff_outcomes"],
        outcome_trace_count=counts["gold_handoff_outcome_traces"],
        eval_verdict_count=counts["gold_handoff_eval_verdicts"],
        sme_label_count=counts["gold_handoff_sme_labels"],
        bq_query_job_count=counts["gold_handoff_bq_query_jobs"],
        tombstone_count=counts["gold_handoff_tombstones"],
        staging_run_count=counts["gold_handoff_staging_runs"],
        open_waterfall_count=counts["gold_handoff_open_waterfall"],
        open_kpi_count=counts["gold_handoff_open_kpi"],
        manifest_sha256=manifest,
        transferred_at=transferred_at,
    )
