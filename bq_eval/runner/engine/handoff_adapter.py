"""Offline Runner Adapter for the region-to-hub Hub Transfer Port (`ADR-055`)."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

from bq_eval.core.contract.handoff import (
    FORBIDDEN_HANDOFF_COLUMNS,
    HANDOFF_PROVENANCE_COLUMNS,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffColumnSpec,
    HandoffTransferReceipt,
)
from bq_eval.core.engine.resources import resolve_packaged_data
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.runner.engine.loader import OfflineSqlRunner

_REGION_RE = re.compile(r"^[a-zA-Z0-9_-]{2,32}$")
_STAGED_TABLES: frozenset[str] = frozenset(
    {"gold_handoff_trace_eval", "gold_handoff_outcomes", "gold_handoff_outcome_traces"}
)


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


def _extract_region_table_rows(  # noqa: PLR0913
    region_runner: OfflineSqlRunner,
    table_name: str,
    cols: Sequence[HandoffColumnSpec],
    *,
    source_region: str,
    bq_from: str,
    bq_to: str,
    src_gold: str,
    src_ho: str,
    transferred_trace_ids: Sequence[str],
    transferred_outcome_ids: Sequence[str],
    transferred_app_ids: Sequence[str],
) -> tuple[tuple[str, ...], list[dict[str, object]]]:
    col_names = tuple(c.name for c in cols)
    non_prov = ", ".join(c.name for c in cols if c.name not in HANDOFF_PROVENANCE_COLUMNS)
    prov = (
        f"'{source_region}' AS source_region, "
        f"TIMESTAMP '{bq_from}' AS window_from_time, "
        f"TIMESTAMP '{bq_to}' AS window_to_time"
    )
    if table_name == "gold_handoff_trace_eval":
        sql = (
            f"SELECT {', '.join(col_names)} FROM `{src_ho}.gold_handoff_trace_eval` "  # noqa: S608
            f"WHERE source_region = '{source_region}' "
            f"AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}') "
            f"OR (trace_start_time >= TIMESTAMP '{bq_from}' AND trace_start_time < TIMESTAMP '{bq_to}'))"
        )
    elif table_name == "gold_handoff_outcomes":
        sql = (
            f"SELECT {', '.join(col_names)} FROM `{src_ho}.gold_handoff_outcomes` "  # noqa: S608
            f"WHERE source_region = '{source_region}' "
            f"AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}') "
            f"OR (activity_time >= TIMESTAMP '{bq_from}' AND activity_time < TIMESTAMP '{bq_to}'))"
        )
    elif table_name == "gold_handoff_outcome_traces":
        oid_clause = _in_clause("outcome_id", transferred_outcome_ids)
        sql = (
            f"SELECT {', '.join(col_names)} FROM `{src_ho}.gold_handoff_outcome_traces` "  # noqa: S608
            f"WHERE source_region = '{source_region}' "
            f"AND ((window_from_time >= TIMESTAMP '{bq_from}' AND window_to_time <= TIMESTAMP '{bq_to}') "
            f"OR (activity_time >= TIMESTAMP '{bq_from}' AND activity_time < TIMESTAMP '{bq_to}')"
            f"{oid_clause})"
        )
    elif table_name == "gold_handoff_eval_verdicts":
        tid_clause = _in_clause("trace_id", transferred_trace_ids)
        oid_clause = _in_clause("outcome_id", transferred_outcome_ids)
        sql = (
            f"SELECT {prov}, {non_prov} FROM `{src_gold}.v_eval_verdicts_text_free` "  # noqa: S608
            f"WHERE (evaluated_at >= TIMESTAMP '{bq_from}' AND evaluated_at < TIMESTAMP '{bq_to}')"
            f"{tid_clause}{oid_clause}"
        )
    elif table_name == "gold_handoff_sme_labels":
        sql = f"SELECT {prov}, {non_prov} FROM `{src_gold}.sme_labels`"  # noqa: S608
    else:
        app_clause = _in_clause("apphub_application_id", transferred_app_ids)
        oid_clause = _in_clause("outcome_id", transferred_outcome_ids)
        sql = (
            f"SELECT {prov}, {non_prov} FROM `{src_gold}.bq_query_jobs` "  # noqa: S608
            f"WHERE (created_at >= TIMESTAMP '{bq_from}' AND created_at < TIMESTAMP '{bq_to}')"
            f"{app_clause}{oid_clause}"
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


def _in_clause(column: str, values: Sequence[str]) -> str:
    if not values:
        return ""
    escaped = ", ".join("'" + v.replace("'", "''") + "'" for v in sorted(set(values)))
    return f" OR {column} IN ({escaped})"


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


def _keep_existing_hub_row(  # noqa: PLR0911, PLR0913
    table_name: str,
    row: Mapping[str, object],
    *,
    source_region: str,
    from_dt: datetime,
    to_dt: datetime,
    batch_keys: frozenset[str],
) -> bool:
    if str(row.get("source_region", "")) != source_region:
        return True
    if table_name == "gold_handoff_sme_labels":
        return False
    w_from = _parse_row_ts(row.get("window_from_time"))
    w_to = _parse_row_ts(row.get("window_to_time"))
    if w_from is not None and w_to is not None and w_from >= from_dt and w_to <= to_dt:
        return False
    if table_name == "gold_handoff_trace_eval":
        ts = _parse_row_ts(row.get("trace_start_time"))
        in_win = ts is not None and from_dt <= ts < to_dt
        return not (in_win or str(row.get("trace_id") or "") in batch_keys)
    if table_name in ("gold_handoff_outcomes", "gold_handoff_outcome_traces"):
        ts = _parse_row_ts(row.get("activity_time"))
        in_win = ts is not None and from_dt <= ts < to_dt
        return not (in_win or str(row.get("outcome_id") or "") in batch_keys)
    if table_name == "gold_handoff_eval_verdicts":
        ts = _parse_row_ts(row.get("evaluated_at"))
        in_win = ts is not None and from_dt <= ts < to_dt
        return not (in_win or str(row.get("eval_id") or "") in batch_keys)
    ts = _parse_row_ts(row.get("created_at"))
    in_win = ts is not None and from_dt <= ts < to_dt
    return not (in_win or str(row.get("job_id") or "") in batch_keys)


def _batch_key_for_table(table_name: str, rows: Sequence[Mapping[str, object]]) -> frozenset[str]:
    key_col = {
        "gold_handoff_trace_eval": "trace_id",
        "gold_handoff_outcomes": "outcome_id",
        "gold_handoff_outcome_traces": "outcome_id",
        "gold_handoff_eval_verdicts": "eval_id",
        "gold_handoff_sme_labels": "label_id",
        "gold_handoff_bq_query_jobs": "job_id",
    }[table_name]
    return frozenset(str(r[key_col]) for r in rows if r.get(key_col) is not None)


def transfer_region_to_hub_offline(  # noqa: PLR0913
    region_runner: OfflineSqlRunner,
    hub_runner: OfflineSqlRunner,
    *,
    source_region: str,
    from_time: str,
    to_time: str,
    source_gold_dataset: str = "agent_eval",
    source_handoff_dataset: str = "agent_eval_handoff",
    hub_handoff_dataset: str = "agent_eval_handoff",
    batch_id: str = "",
    sql_dir: Path | None = None,
) -> HandoffTransferReceipt:
    """Transfer one regional settled window into an isolated Hub runner via schema-checked contracts."""
    region = source_region.strip()
    if not _REGION_RE.fullmatch(region):
        raise ValueError(f"Invalid source_region: {source_region!r}")
    from_dt = _normalize_iso_utc(from_time, "from_time")
    to_dt = _normalize_iso_utc(to_time, "to_time")
    if from_dt >= to_dt:
        raise ValueError(f"from_time ({from_time}) must precede to_time ({to_time}).")
    src_gold = validate_sql_identifier(source_gold_dataset, "source_gold_dataset")
    src_ho = validate_sql_identifier(source_handoff_dataset, "source_handoff_dataset")
    hub_ho = validate_sql_identifier(hub_handoff_dataset, "hub_handoff_dataset")
    bq_from, bq_to = _format_bq_ts(from_dt), _format_bq_ts(to_dt)
    eff_batch = batch_id.strip() or (
        f"xfer-{region}-{from_dt.strftime('%Y%m%dT%H%M%SZ')}-{to_dt.strftime('%Y%m%dT%H%M%SZ')}"
    )

    schemas = _load_schema_columns(sql_dir)
    extracted: dict[str, list[dict[str, object]]] = {}
    trace_ids: list[str] = []
    outcome_ids: list[str] = []
    app_ids: list[str] = []
    for tname in TRANSFERRED_HANDOFF_TABLES:
        _, rows = _extract_region_table_rows(
            region_runner,
            tname,
            schemas[tname],
            source_region=region,
            bq_from=bq_from,
            bq_to=bq_to,
            src_gold=src_gold,
            src_ho=src_ho,
            transferred_trace_ids=trace_ids,
            transferred_outcome_ids=outcome_ids,
            transferred_app_ids=app_ids,
        )
        extracted[tname] = rows
        if tname == "gold_handoff_trace_eval":
            trace_ids = [str(r["trace_id"]) for r in rows if r.get("trace_id")]
            app_ids = [
                str(r["apphub_application_id"]) for r in rows if r.get("apphub_application_id")
            ]
        elif tname == "gold_handoff_outcomes":
            outcome_ids = [str(r["outcome_id"]) for r in rows if r.get("outcome_id")]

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
                batch_keys=batch_keys,
            )
        ]
        merged = [*kept, *extracted[tname]]
        hub_runner.load_rows(hub_fqn, merged, extra_columns=col_names, append=False)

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
        "transport_mode": "offline",
        "trace_eval_count": counts["gold_handoff_trace_eval"],
        "outcome_count": counts["gold_handoff_outcomes"],
        "outcome_trace_count": counts["gold_handoff_outcome_traces"],
        "eval_verdict_count": counts["gold_handoff_eval_verdicts"],
        "sme_label_count": counts["gold_handoff_sme_labels"],
        "bq_query_job_count": counts["gold_handoff_bq_query_jobs"],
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
        transport_mode="offline",
        trace_eval_count=counts["gold_handoff_trace_eval"],
        outcome_count=counts["gold_handoff_outcomes"],
        outcome_trace_count=counts["gold_handoff_outcome_traces"],
        eval_verdict_count=counts["gold_handoff_eval_verdicts"],
        sme_label_count=counts["gold_handoff_sme_labels"],
        bq_query_job_count=counts["gold_handoff_bq_query_jobs"],
        manifest_sha256=manifest,
        transferred_at=transferred_at,
    )
