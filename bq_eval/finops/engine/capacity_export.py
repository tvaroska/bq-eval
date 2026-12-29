"""Hourly capacity burndown rows from either offline or warehouse evaluation ports."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, cast

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.engine.ports import HourlyBurndownBackend
from bq_eval.core.engine.summary_rows import (
    parse_required_float,
    parse_required_int,
)
from bq_eval.finops.contract.chargeback import ThreePoolChargebackSummary, ThreePoolFocusRow
from bq_eval.finops.contract.results import HourlyBurndownExportRow
from bq_eval.finops.engine.chargeback_three_pool import (
    contiguous_utc_hours,
    parse_utc_hour,
    window_utc_hours,
)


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


def _pool_matches_scope(
    row: Mapping[str, object],
    active_pairs: set[tuple[str, str]],
    active_models: set[str],
    allow_single_region_local: bool,
) -> bool:
    row_region = str(row.get("source_region") or row.get("region") or "").strip()
    row_model = str(row.get("model") or "").strip()
    if row_region and row_model:
        return (row_region, row_model) in active_pairs or (
            allow_single_region_local and row_model in active_models
        )
    if row_model and active_models and row_model not in active_models:
        return False
    if row_region and not allow_single_region_local:
        return row_region in {reg for reg, _ in active_pairs}
    return True


def _pool_row_active_for_hour(
    row: Mapping[str, object],
    hour_dt: datetime,
    active_pairs: set[tuple[str, str]],
    active_models: set[str],
    allow_single_region_local: bool,
) -> bool:
    if not _pool_matches_scope(row, active_pairs, active_models, allow_single_region_local):
        return False
    eff_from = _parse_pool_ts(row.get("effective_from"))
    eff_to = _parse_pool_ts(row.get("effective_to"))
    if eff_from is not None and hour_dt < eff_from:
        return False
    return eff_to is None or hour_dt < eff_to


def _ceil_utc_hour(dt: datetime) -> datetime:
    floored = dt.replace(minute=0, second=0, microsecond=0)
    return floored if dt == floored else floored + timedelta(hours=1)


def _last_inclusive_hour(end_excl: datetime) -> datetime:
    return (end_excl - timedelta(microseconds=1)).replace(minute=0, second=0, microsecond=0)


def _observed_scope(
    hourly_rows: Sequence[HourlyBurndownExportRow],
    pool_rows: Sequence[Mapping[str, object]],
    *,
    model: str | None,
) -> tuple[set[tuple[str, str]], set[str], bool]:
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
    return active_pairs, active_models, allow_single_region_local


def _expand_with_overlapping_bounded_orders(
    obs_min: datetime,
    obs_max: datetime,
    pool_rows: Sequence[Mapping[str, object]],
    scope: tuple[set[tuple[str, str]], set[str], bool],
) -> tuple[datetime, datetime]:
    active_pairs, active_models, allow_single_region_local = scope
    min_h, max_h = obs_min, obs_max
    obs_end_excl = obs_max + timedelta(hours=1)
    for row in pool_rows:
        if active_pairs and not _pool_matches_scope(
            row, active_pairs, active_models, allow_single_region_local
        ):
            continue
        eff_from = _parse_pool_ts(row.get("effective_from"))
        eff_to = _parse_pool_ts(row.get("effective_to"))
        if eff_from is None or eff_to is None or eff_to <= eff_from:
            continue
        if eff_from < obs_end_excl and eff_to > obs_min:
            order_start = _ceil_utc_hour(eff_from)
            order_last = _last_inclusive_hour(eff_to)
            if order_start <= order_last:
                min_h = min(min_h, order_start)
                max_h = max(max_h, order_last)
    return min_h, max_h


def _resolve_pool_grid(  # noqa: PLR0913
    hourly_rows: Sequence[HourlyBurndownExportRow],
    pool_rows: Sequence[Mapping[str, object]],
    *,
    model: str | None,
    from_time: str | None,
    to_time: str | None,
    max_hours: int,
    include_idle_model_regions: bool = False,
) -> tuple[datetime, ...]:
    if from_time is not None and to_time is not None:
        return window_utc_hours(from_time, to_time, max_hours=max_hours)
    if not hourly_rows:
        return ()
    obs_hours = sorted({parse_utc_hour(r.timestamp or r.usage_hour) for r in hourly_rows})
    active_pairs, active_models, allow_single_region_local = _observed_scope(
        hourly_rows, pool_rows, model=model
    )
    if include_idle_model_regions and model is not None and not allow_single_region_local:
        active_pairs = set(active_pairs)
        for row in pool_rows:
            if str(row.get("model") or "").strip() == model:
                reg = str(row.get("source_region") or row.get("region") or "").strip() or "local"
                active_pairs.add((reg, model))
    min_h, max_h = _expand_with_overlapping_bounded_orders(
        obs_hours[0],
        obs_hours[-1],
        pool_rows,
        (active_pairs, active_models, allow_single_region_local),
    )
    if from_time is not None:
        min_h = parse_utc_hour(from_time)
    if to_time is not None:
        parsed_to = _parse_pool_ts(to_time)
        if parsed_to is not None:
            max_h = _last_inclusive_hour(parsed_to)
    if max_h < min_h:
        return ()
    return contiguous_utc_hours([min_h.isoformat(), max_h.isoformat()], max_hours=max_hours)


def _uniform_positive_int_units(units_by_hour: Sequence[float]) -> int | None:
    positive = [u for u in units_by_hour if u > 0.0]
    if not positive:
        return None
    rounded = round(positive[0])
    if rounded < 1 or any(abs(u - rounded) > 1e-9 for u in positive):
        return None
    return int(rounded)


def highest_burndown_model(hourly_rows: Sequence[HourlyBurndownExportRow]) -> str | None:
    """Return the highest-burndown priced model (lexicographic tie-break matching `build_capacity_export`)."""
    totals: dict[str, float] = {}
    for row in hourly_rows:
        model_name = row.model_name or row.model or "none"
        if model_name and model_name != "none":
            totals[model_name] = totals.get(model_name, 0.0) + row.weighted_burndown_tokens
    if not totals:
        return None
    return max(sorted(totals), key=lambda m: totals[m])


@dataclass(frozen=True)
class CapacityPoolReservation:
    """Resolved warehouse window grid, hourly reservation series, and purchased whole units."""

    grid: tuple[datetime, ...]
    selected_model: str | None
    hourly_fixed_usd: tuple[float, ...] | None
    hourly_capacity_tokens: tuple[float, ...] | None
    committed_units: int | None
    active_regions: tuple[str, ...]


def _zero_traffic_pool_scope(
    pool_rows: Sequence[Mapping[str, object]],
    grid: Sequence[datetime],
    *,
    requested_model: str | None,
) -> tuple[str | None, set[tuple[str, str]], set[str]]:
    if not grid:
        return requested_model, set(), set()
    active_rows: list[tuple[str, str]] = []
    for row in pool_rows:
        row_model = str(row.get("model") or "").strip()
        if not row_model or (requested_model is not None and row_model != requested_model):
            continue
        eff_from = _parse_pool_ts(row.get("effective_from"))
        eff_to = _parse_pool_ts(row.get("effective_to"))
        if any(
            (eff_from is None or hour_dt >= eff_from) and (eff_to is None or hour_dt < eff_to)
            for hour_dt in grid
        ):
            row_region = str(row.get("source_region") or row.get("region") or "").strip() or "local"
            active_rows.append((row_region, row_model))
    distinct_models = sorted({m for _, m in active_rows})
    resolved_model = requested_model
    if resolved_model is None and len(distinct_models) == 1:
        resolved_model = distinct_models[0]
    if resolved_model is None:
        return None, set(), set()
    pairs = {(reg, m) for reg, m in active_rows if m == resolved_model}
    return resolved_model, pairs, {resolved_model} if pairs else set()


def _accumulate_pool_hours(
    grid: Sequence[datetime],
    pool_rows: Sequence[Mapping[str, object]],
    scope: tuple[set[tuple[str, str]], set[str], bool],
) -> tuple[list[float], list[float], list[float], bool]:
    active_pairs, active_models, allow_single_region_local = scope
    fixed_by_hour: list[float] = []
    cap_by_hour: list[float] = []
    units_by_hour: list[float] = []
    has_missing_tpm = False
    for hour_dt in grid:
        h_fixed = 0.0
        h_cap = 0.0
        h_units = 0.0
        for row in pool_rows:
            if not _pool_row_active_for_hour(
                row, hour_dt, active_pairs, active_models, allow_single_region_local
            ):
                continue
            units = _float_or_none(row.get("committed_units")) or 0.0
            rate = _float_or_none(row.get("unit_rate")) or 0.0
            if units > 0.0:
                h_units += units
            if units > 0.0 and rate > 0.0:
                h_fixed += units * rate
            tpm = _float_or_none(row.get("reserved_capacity_tpm"))
            if tpm is None or tpm <= 0.0:
                has_missing_tpm = True
            else:
                h_cap += tpm * 60.0
        fixed_by_hour.append(h_fixed)
        cap_by_hour.append(h_cap)
        units_by_hour.append(h_units)
    return fixed_by_hour, cap_by_hour, units_by_hour, has_missing_tpm


def resolve_capacity_pool_reservation(  # noqa: PLR0913
    hourly_rows: Sequence[HourlyBurndownExportRow],
    pool_rows: Sequence[Mapping[str, object]],
    *,
    model: str | None = None,
    from_time: str | None = None,
    to_time: str | None = None,
    max_hours: int = 720,
    fixed_cost_override_usd: float | None = None,
    capacity_tokens_override: float | None = None,
    bind_highest_model: bool = True,
) -> CapacityPoolReservation:
    """Intersect the requested window (or overlapping bounded orders) with `capacity_pools` (`PUB-2`, `S-6`)."""
    selected_model = (
        model
        if (model is not None or not bind_highest_model)
        else highest_burndown_model(hourly_rows)
    )
    include_idle_regions = bind_highest_model and selected_model is not None
    grid = _resolve_pool_grid(
        hourly_rows,
        pool_rows,
        model=selected_model,
        from_time=from_time,
        to_time=to_time,
        max_hours=max_hours,
        include_idle_model_regions=include_idle_regions,
    )
    if not grid or not pool_rows:
        return CapacityPoolReservation(grid, selected_model, None, None, None, ())
    if hourly_rows:
        active_pairs, active_models, allow_single_region_local = _observed_scope(
            hourly_rows, pool_rows, model=selected_model
        )
        if include_idle_regions and not allow_single_region_local:
            _, pool_pairs, _ = _zero_traffic_pool_scope(
                pool_rows, grid, requested_model=selected_model
            )
            active_pairs |= pool_pairs
    else:
        selected_model, active_pairs, active_models = _zero_traffic_pool_scope(
            pool_rows, grid, requested_model=selected_model
        )
        allow_single_region_local = False
    if not active_pairs:
        return CapacityPoolReservation(grid, selected_model, None, None, None, ())
    fixed_by_hour, cap_by_hour, units_by_hour, has_missing_tpm = _accumulate_pool_hours(
        grid, pool_rows, (active_pairs, active_models, allow_single_region_local)
    )
    resolved_fixed = (
        None
        if fixed_cost_override_usd is not None or sum(fixed_by_hour) <= 0.0
        else tuple(fixed_by_hour)
    )
    resolved_cap = (
        None
        if capacity_tokens_override is not None or has_missing_tpm or sum(cap_by_hour) <= 0.0
        else tuple(cap_by_hour)
    )
    active_regions = tuple(sorted({reg for reg, _ in active_pairs}))
    return CapacityPoolReservation(
        grid=grid,
        selected_model=selected_model,
        hourly_fixed_usd=resolved_fixed,
        hourly_capacity_tokens=resolved_cap,
        committed_units=_uniform_positive_int_units(units_by_hour),
        active_regions=active_regions,
    )


def hourly_reservation_from_capacity_pools(  # noqa: PLR0913
    hourly_rows: Sequence[HourlyBurndownExportRow],
    pool_rows: Sequence[Mapping[str, object]],
    *,
    model: str | None = None,
    from_time: str | None = None,
    to_time: str | None = None,
    max_hours: int = 720,
    fixed_cost_override_usd: float | None = None,
    capacity_tokens_override: float | None = None,
) -> tuple[tuple[float, ...] | None, tuple[float, ...] | None]:
    """Derive per-hour fixed cost and reserved token capacity aligned to the contiguous UTC grid (`C-2`, `PUB-2`)."""
    res = resolve_capacity_pool_reservation(
        hourly_rows,
        pool_rows,
        model=model,
        from_time=from_time,
        to_time=to_time,
        max_hours=max_hours,
        fixed_cost_override_usd=fixed_cost_override_usd,
        capacity_tokens_override=capacity_tokens_override,
        bind_highest_model=False,
    )
    return res.hourly_fixed_usd, res.hourly_capacity_tokens


def reservation_from_capacity_pools(  # noqa: PLR0913
    hourly_rows: Sequence[HourlyBurndownExportRow],
    pool_rows: Sequence[Mapping[str, object]],
    *,
    model: str | None = None,
    from_time: str | None = None,
    to_time: str | None = None,
    max_hours: int = 720,
    fixed_cost_override_usd: float | None = None,
    capacity_tokens_override: float | None = None,
) -> tuple[float | None, float | None]:
    """Derive window fixed cost and reserved token capacity from `capacity_pools.reserved_capacity_tpm`."""
    hourly_fixed, hourly_cap = hourly_reservation_from_capacity_pools(
        hourly_rows,
        pool_rows,
        model=model,
        from_time=from_time,
        to_time=to_time,
        max_hours=max_hours,
        fixed_cost_override_usd=fixed_cost_override_usd,
        capacity_tokens_override=capacity_tokens_override,
    )
    resolved_fixed = (
        fixed_cost_override_usd
        if fixed_cost_override_usd is not None
        else (sum(hourly_fixed) if hourly_fixed is not None else None)
    )
    resolved_cap = (
        capacity_tokens_override
        if capacity_tokens_override is not None
        else (sum(hourly_cap) if hourly_cap is not None else None)
    )
    return resolved_fixed, resolved_cap


_ObservedLane = Literal["prod", "eval", "optimize", "platform_idle"]
_OBSERVED_LANES: frozenset[str] = frozenset({"prod", "eval", "optimize", "platform_idle"})


def summarize_observed_hub_chargeback(
    rows: Sequence[Mapping[str, object]],
) -> tuple[ThreePoolChargebackSummary | None, Literal["OBSERVED_HUB", "UNPRICED"] | None]:
    """Aggregate observed `v_focus_three_pool_hourly_chargeback` rows without re-simulating tiers (`S-2`)."""
    if not rows:
        return None, None
    grouped: dict[tuple[str, str, str, _ObservedLane], list[float]] = {}
    for row in rows:
        raw_lane = str(row.get("traffic_lane") or "prod").strip().lower()
        if raw_lane not in _OBSERVED_LANES:
            raise ValueError(f"Unsupported observed traffic_lane {raw_lane!r}.")
        lane = cast(_ObservedLane, raw_lane)
        raw_inv = row.get("pool3_involuntary_spillover_usd")
        raw_burst = row.get("pool3_tenant_burst_spillover_usd")
        if lane != "platform_idle" and (raw_inv is None or raw_burst is None):
            return None, "UNPRICED"
        key = (
            str(row.get("source_region") or "local"),
            str(row["apphub_application_id"]),
            str(row.get("cost_center") or "UNASSIGNED"),
            lane,
        )
        acc = grouped.setdefault(key, [0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
        acc[0] += parse_required_float(row.get("total_weighted_burndown_tokens"), 0.0)
        acc[1] += parse_required_float(row.get("pool1_active_pt_usd"), 0.0)
        acc[2] += parse_required_float(row.get("pool2_waterfill_pt_usd"), 0.0)
        acc[3] += parse_required_float(row.get("pool2_unutilized_idle_usd"), 0.0)
        acc[4] += parse_required_float(raw_inv, 0.0)
        acc[5] += parse_required_float(raw_burst, 0.0)
    out_rows = tuple(
        ThreePoolFocusRow(
            source_region=region,
            apphub_application_id=app_id,
            cost_center=cc,
            traffic_lane=lane,
            weighted_burndown_tokens=vals[0],
            pool1_active_pt_usd=vals[1],
            pool2_waterfill_pt_usd=vals[2],
            pool2_unutilized_idle_usd=vals[3],
            pool3_involuntary_spillover_usd=vals[4],
            pool3_tenant_burst_spillover_usd=vals[5],
            total_allocated_usd=vals[1] + vals[2] + vals[3] + vals[4] + vals[5],
        )
        for (region, app_id, cc, lane), vals in sorted(
            grouped.items(),
            key=lambda kv: (kv[0][0], kv[0][3] == "platform_idle", kv[0][1], kv[0][3], kv[0][2]),
        )
    )
    fixed_total = sum(
        r.pool1_active_pt_usd + r.pool2_waterfill_pt_usd + r.pool2_unutilized_idle_usd
        for r in out_rows
    )
    paygo_total = sum(
        r.pool3_involuntary_spillover_usd + r.pool3_tenant_burst_spillover_usd for r in out_rows
    )
    alloc_total = sum(r.total_allocated_usd for r in out_rows)
    return (
        ThreePoolChargebackSummary(
            rows=out_rows,
            reserved_pt_fixed_cost_usd=fixed_total,
            total_paygo_spillover_usd=paygo_total,
            total_allocated_usd=alloc_total,
            reconciliation_drift_usd=abs(alloc_total - (fixed_total + paygo_total)),
            prod_total_usd=sum(r.total_allocated_usd for r in out_rows if r.traffic_lane == "prod"),
            eval_total_usd=sum(r.total_allocated_usd for r in out_rows if r.traffic_lane == "eval"),
            optimize_total_usd=sum(
                r.total_allocated_usd for r in out_rows if r.traffic_lane == "optimize"
            ),
            platform_idle_usd=sum(
                r.pool2_unutilized_idle_usd for r in out_rows if r.traffic_lane == "platform_idle"
            ),
        ),
        "OBSERVED_HUB",
    )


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
