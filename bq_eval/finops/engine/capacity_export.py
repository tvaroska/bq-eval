"""Hourly capacity burndown rows from either offline or warehouse evaluation ports."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.engine.ports import HourlyBurndownBackend
from bq_eval.core.engine.summary_rows import (
    parse_required_float,
    parse_required_int,
)
from bq_eval.finops.contract.results import HourlyBurndownExportRow
from bq_eval.finops.engine.chargeback_three_pool import contiguous_utc_hours


def mapping_to_hourly_row(row: Mapping[str, object]) -> HourlyBurndownExportRow:
    return HourlyBurndownExportRow(
        source_region=str(row.get("source_region") or "local"),
        usage_hour=str(row["usage_hour"]),
        timestamp=str(row["timestamp"]),
        apphub_application_id=str(row["apphub_application_id"]),
        tenant=str(row["tenant"]),
        model_name=str(row["model_name"]),
        model=str(row["model"]),
        finops_traffic_type=str(row["finops_traffic_type"]),
        serving_traffic_type=str(row.get("serving_traffic_type") or "STANDARD"),
        distinct_traces=parse_required_int(row["distinct_traces"]),
        span_count=parse_required_int(row["span_count"]),
        ok_span_count=parse_required_int(row.get("ok_span_count"), 0),
        error_span_count=parse_required_int(row.get("error_span_count"), 0),
        http_429_count=parse_required_int(row.get("http_429_count"), 0),
        spillover_span_count=parse_required_int(row.get("spillover_span_count"), 0),
        input_tokens=parse_required_int(row["input_tokens"]),
        cached_input_tokens=parse_required_int(row["cached_input_tokens"]),
        cached_tokens=parse_required_int(row["cached_tokens"]),
        cache_write_5m_tokens=parse_required_int(row.get("cache_write_5m_tokens"), 0),
        cache_write_1h_tokens=parse_required_int(row.get("cache_write_1h_tokens"), 0),
        uncached_input_tokens=parse_required_int(row["uncached_input_tokens"]),
        output_tokens=parse_required_int(row["output_tokens"]),
        thinking_tokens=parse_required_int(row["thinking_tokens"]),
        thoughts_tokens=parse_required_int(row["thoughts_tokens"]),
        long_context_cliff_spans=parse_required_int(row["long_context_cliff_spans"]),
        weighted_burndown_tokens=parse_required_float(row["weighted_burndown_tokens"]),
        precomputed_weighted_burndown_tokens=parse_required_float(
            row["precomputed_weighted_burndown_tokens"]
        ),
        total_cost_usd=(
            None
            if row.get("total_cost_usd") is None
            else parse_required_float(row["total_cost_usd"])
        ),
    )


def _parse_pool_ts(raw: object) -> datetime | None:
    if raw is None or not str(raw).strip():
        return None
    cleaned = str(raw).strip()
    if cleaned.upper().endswith(" UTC"):
        cleaned = f"{cleaned[:-4].strip()}+00:00"
    elif cleaned.endswith(("Z", "z")):
        cleaned = f"{cleaned[:-1]}+00:00"
    dt = datetime.fromisoformat(cleaned)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _float_or_none(raw: object) -> float | None:
    if raw is None or str(raw).strip() == "":
        return None
    return float(str(raw))


def _pool_row_active_for_hour(
    row: Mapping[str, object],
    hour_dt: datetime,
    active_pairs: set[tuple[str, str]],
    active_models: set[str],
    allow_single_region_local: bool,
) -> bool:
    row_region = str(row.get("source_region") or row.get("region") or "").strip()
    row_model = str(row.get("model") or "").strip()
    if row_region and row_model:
        if (row_region, row_model) not in active_pairs and not (
            allow_single_region_local and row_model in active_models
        ):
            return False
    elif row_model and active_models and row_model not in active_models:
        return False
    elif row_region and not allow_single_region_local:
        if row_region not in {reg for reg, _ in active_pairs}:
            return False
    eff_from = _parse_pool_ts(row.get("effective_from"))
    eff_to = _parse_pool_ts(row.get("effective_to"))
    if eff_from is not None and hour_dt < eff_from:
        return False
    return eff_to is None or hour_dt < eff_to


def reservation_from_capacity_pools(  # noqa: PLR0913
    hourly_rows: Sequence[HourlyBurndownExportRow],
    pool_rows: Sequence[Mapping[str, object]],
    *,
    model: str | None = None,
    max_hours: int = 720,
    fixed_cost_override_usd: float | None = None,
    capacity_tokens_override: float | None = None,
) -> tuple[float | None, float | None]:
    """Derive window fixed cost and reserved token capacity from `capacity_pools.reserved_capacity_tpm`."""
    if not hourly_rows or not pool_rows:
        return fixed_cost_override_usd, capacity_tokens_override
    grid = contiguous_utc_hours(
        [r.timestamp or r.usage_hour for r in hourly_rows], max_hours=max_hours
    )
    active_pairs = {
        (r.source_region, r.model_name)
        for r in hourly_rows
        if r.model_name and r.model_name != "none" and (model is None or r.model_name == model)
    }
    active_models = {m for _, m in active_pairs}
    active_regions = {reg for reg, _ in active_pairs}
    distinct_pool_regions = {
        str(r.get("source_region") or r.get("region") or "").strip()
        for r in pool_rows
        if str(r.get("source_region") or r.get("region") or "").strip()
    }
    allow_single_region_local = active_regions == {"local"} and len(distinct_pool_regions) == 1

    pool_capacity_tokens = 0.0
    pool_fixed_cost_usd = 0.0
    has_missing_tpm = False
    for hour_dt in grid:
        for row in pool_rows:
            if not _pool_row_active_for_hour(
                row, hour_dt, active_pairs, active_models, allow_single_region_local
            ):
                continue
            units = _float_or_none(row.get("committed_units")) or 0.0
            rate = _float_or_none(row.get("unit_rate")) or 0.0
            if units > 0.0 and rate > 0.0:
                pool_fixed_cost_usd += units * rate
            tpm = _float_or_none(row.get("reserved_capacity_tpm"))
            if tpm is None or tpm <= 0.0:
                has_missing_tpm = True
            else:
                pool_capacity_tokens += tpm * 60.0
    resolved_capacity = (
        capacity_tokens_override
        if capacity_tokens_override is not None
        else (
            pool_capacity_tokens if (not has_missing_tpm and pool_capacity_tokens > 0.0) else None
        )
    )
    resolved_fixed_cost = (
        fixed_cost_override_usd
        if fixed_cost_override_usd is not None
        else (pool_fixed_cost_usd if pool_fixed_cost_usd > 0.0 else None)
    )
    return resolved_fixed_cost, resolved_capacity


def hourly_burndown_rows(
    backend: HourlyBurndownBackend,
    spans: Sequence[OTelGenAISpanRecord] = (),
    *,
    prefer_staged: bool = False,
    from_time: str | None = None,
    to_time: str | None = None,
) -> list[HourlyBurndownExportRow]:
    """Return hourly burndown export rows via any `HourlyBurndownBackend` port."""
    return [
        mapping_to_hourly_row(r)
        for r in backend.read_hourly_burndown(
            spans,
            prefer_staged=prefer_staged,
            from_time=from_time,
            to_time=to_time,
        )
    ]
