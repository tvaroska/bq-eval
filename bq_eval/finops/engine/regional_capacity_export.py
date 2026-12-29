"""Capacity export: one reservation split between regions, charged back and sized per region."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from fractions import Fraction

from bq_eval.finops.contract.capacity_export import (
    CAPACITY_EXPORT_SCHEMA_VERSION,
    AppRiskGovernanceRow,
    BurstMetric1mRow,
    CapacityExportEnvelope,
    CapacityExportInputs,
    RegionalReservationSlice,
    RegionWithoutScheduleRequest,
    ReservationInput,
)
from bq_eval.finops.contract.chargeback import (
    CapacityResidualSchedulePayload,
    ThreePoolChargebackSummary,
    ThreePoolFocusRow,
)
from bq_eval.finops.contract.results import HourlyBurndownExportRow
from bq_eval.finops.engine.chargeback_three_pool import (
    TrafficLane,
    allocate_focus_three_pool_hourly_chargeback,
    build_capacity_residual_schedule_request,
    contiguous_utc_hours,
    parse_utc_hour,
    traffic_lane_for_finops_type,
    window_utc_hours,
)

_UNREGISTERED_APP = "unregistered_app"
_LIST_HOURLY_BURNDOWN_TOKENS_PER_GSU = 1_800_000.0
_LIST_FIXED_COST_PER_GSU_HOUR_USD = 2.50
_COST_CENTER_PRECEDENCE = ("declared", "business_unit")


@dataclass
class _RegionDemand:
    """Hourly demand of one region, per application and traffic lane, over the export window."""

    by_app_lane: dict[tuple[str, TrafficLane], list[float]] = field(default_factory=dict)
    by_model_app_lane: dict[str, dict[tuple[str, TrafficLane], list[float]]] = field(
        default_factory=dict
    )
    registered_apps: set[str] = field(default_factory=set)
    tokens_by_model: dict[str, float] = field(default_factory=dict)

    def total_tokens(self) -> float:
        return sum(sum(series) for series in self.by_app_lane.values())


def _collect_demand(
    hourly_rows: Sequence[HourlyBurndownExportRow], grid: Sequence[datetime]
) -> tuple[dict[str, _RegionDemand], dict[str, float]]:
    hour_index = {h: idx for idx, h in enumerate(grid)}
    by_region: dict[str, _RegionDemand] = {}
    tokens_by_model: dict[str, float] = {}
    for row in hourly_rows:
        idx = hour_index.get(parse_utc_hour(row.timestamp or row.usage_hour))
        if idx is None:
            continue
        lane = traffic_lane_for_finops_type(row.finops_traffic_type)
        region = by_region.setdefault(row.source_region, _RegionDemand())
        app_lane = (row.apphub_application_id, lane)
        series = region.by_app_lane.setdefault(app_lane, [0.0] * len(grid))
        series[idx] += row.weighted_burndown_tokens
        row_model = row.model_name or row.model or "none"
        model_bucket = region.by_model_app_lane.setdefault(row_model, {})
        model_series = model_bucket.setdefault(app_lane, [0.0] * len(grid))
        model_series[idx] += row.weighted_burndown_tokens
        if row_model and row_model != "none":
            for totals in (tokens_by_model, region.tokens_by_model):
                totals[row_model] = totals.get(row_model, 0.0) + row.weighted_burndown_tokens
        if row.apphub_application_id != _UNREGISTERED_APP:
            region.registered_apps.add(row.apphub_application_id)
    return by_region, tokens_by_model


def _highest_burndown_model(tokens_by_model: Mapping[str, float]) -> str | None:
    if not tokens_by_model:
        return None
    return max(sorted(tokens_by_model), key=lambda m: tokens_by_model[m])


def reservation_shares(
    funded_weight_by_region: Mapping[str, float],
    demand_tokens_by_region: Mapping[str, float],
) -> dict[str, Fraction]:
    """Return each region's share of one reservation as exact fractions that add up to one.

    In: funded weight (governance-funded units) and window demand per region; the keys of
    `funded_weight_by_region` are the regions to share between.
    Out: weight over total weight. A region with no funded weight gets nothing while another
    region is funded. When no region is funded the reservation follows demand; when there
    is no demand either, the regions share equally.
    Fails with `ValueError` when no region is given.
    """
    regions = sorted(funded_weight_by_region)
    if not regions:
        raise ValueError("A reservation needs at least one region to be shared between.")
    for basis in (funded_weight_by_region, demand_tokens_by_region):
        weights = {region: Fraction(basis.get(region, 0.0)) for region in regions}
        total = sum(weights.values(), Fraction(0))
        if total > 0:
            return {region: weight / total for region, weight in weights.items()}
    return {region: Fraction(1, len(regions)) for region in regions}


def _whole_units_by_region(provisioned_gsus: int, shares: Mapping[str, Fraction]) -> dict[str, int]:
    exact = {region: provisioned_gsus * share for region, share in shares.items()}
    units = {region: int(amount) for region, amount in exact.items()}
    spare = provisioned_gsus - sum(units.values())
    # Largest remainder first; a tie goes to the region that sorts first, so reruns agree.
    for region in sorted(exact, key=lambda r: (units[r] - exact[r], r))[:spare]:
        units[region] += 1
    return units


def split_reservation_by_region(
    funded_weight_by_region: Mapping[str, float],
    demand_tokens_by_region: Mapping[str, float],
    *,
    provisioned_gsus: int,
    reserved_pt_fixed_cost_usd: float,
    reserved_pt_capacity_tokens: float,
) -> tuple[RegionalReservationSlice, ...]:
    """Split one reservation's bill, token capacity and units between regions by one set of shares.

    In: the per-region weights of `reservation_shares` and the reservation's three totals.
    Out: one slice per region, sorted by region. Bill and capacity are the exact share of the
    total; units are whole and add up to `provisioned_gsus` (largest remainder).
    Fails with `ValueError` when no region is given.
    """
    shares = reservation_shares(funded_weight_by_region, demand_tokens_by_region)
    units = _whole_units_by_region(provisioned_gsus, shares)
    return tuple(
        RegionalReservationSlice(
            source_region=region,
            funded_weight_gsus=funded_weight_by_region[region],
            share=float(share),
            reserved_pt_fixed_cost_usd=float(Fraction(reserved_pt_fixed_cost_usd) * share),
            reserved_pt_capacity_tokens=float(Fraction(reserved_pt_capacity_tokens) * share),
            provisioned_gsus=units[region],
        )
        for region, share in sorted(shares.items())
    )


def combine_regional_chargebacks(
    regional: Sequence[ThreePoolChargebackSummary], *, reserved_pt_fixed_cost_usd: float
) -> ThreePoolChargebackSummary:
    """Join per-region chargebacks into the export's summary against the reservation's own bill.

    In: one summary per region and the fixed cost that was actually reserved.
    Out: all rows, with `reserved_pt_fixed_cost_usd` equal to the input and the drift measured
    against it, so regions charged more (or less) than the reservation show up as drift.
    """
    paygo_total = sum(s.total_paygo_spillover_usd for s in regional)
    allocated_total = sum(s.total_allocated_usd for s in regional)
    rows: list[ThreePoolFocusRow] = []
    for summary in regional:
        rows.extend(summary.rows)
    return ThreePoolChargebackSummary(
        rows=tuple(rows),
        reserved_pt_fixed_cost_usd=reserved_pt_fixed_cost_usd,
        total_paygo_spillover_usd=paygo_total,
        total_allocated_usd=allocated_total,
        reconciliation_drift_usd=abs(allocated_total - (reserved_pt_fixed_cost_usd + paygo_total)),
        prod_total_usd=sum(s.prod_total_usd for s in regional),
        eval_total_usd=sum(s.eval_total_usd for s in regional),
        optimize_total_usd=sum(s.optimize_total_usd for s in regional),
        platform_idle_usd=sum(s.platform_idle_usd for s in regional),
    )


def _reservation_totals(reservation: ReservationInput, hours_count: int) -> tuple[float, float]:
    fixed_cost = reservation.reserved_pt_fixed_cost_usd
    if fixed_cost is None and reservation.hourly_reserved_pt_fixed_cost_usd is not None:
        fixed_cost = sum(reservation.hourly_reserved_pt_fixed_cost_usd)
    if fixed_cost is None:
        fixed_cost = (
            float(reservation.provisioned_gsus) * _LIST_FIXED_COST_PER_GSU_HOUR_USD * hours_count
        )
    capacity_tokens = reservation.reserved_pt_capacity_tokens
    if capacity_tokens is None and reservation.hourly_reserved_pt_capacity_tokens is not None:
        capacity_tokens = sum(reservation.hourly_reserved_pt_capacity_tokens)
    if capacity_tokens is None:
        capacity_tokens = (
            float(reservation.provisioned_gsus) * _LIST_HOURLY_BURNDOWN_TOKENS_PER_GSU * hours_count
        )
    return fixed_cost, capacity_tokens


def _governed_gsus(rows: Sequence[AppRiskGovernanceRow]) -> dict[tuple[str, str], float]:
    return {
        (row.source_region, row.apphub_application_id): row.funded_gsus
        for row in rows
        if row.funded_gsus > 0.0
    }


def _cost_center(
    candidates: Mapping[tuple[str, str | None, str], str], region: str, app_id: str
) -> str:
    for origin in _COST_CENTER_PRECEDENCE:
        for scope in (region, None):
            found = candidates.get((origin, scope, app_id))
            if found is not None:
                return found
    return "UNASSIGNED"


def _schedule_paygo_rate_usd_per_1m(
    rates: Mapping[str, float] | float,
    model_demand: Mapping[tuple[str, TrafficLane], Sequence[float]],
) -> float:
    """Resolve one scalar PayGo spillover rate from the same rate source used for chargeback (`ARCH-013`)."""
    if not isinstance(rates, Mapping):
        return float(rates)
    default_rate = float(rates.get("*", 0.15))
    weighted_sum = 0.0
    total_tokens = 0.0
    for (app_id, _), series in model_demand.items():
        tok = sum(series)
        if tok <= 0.0:
            continue
        app_rate = float(rates.get(app_id, default_rate))
        weighted_sum += tok * app_rate
        total_tokens += tok
    if total_tokens > 0.0:
        return weighted_sum / total_tokens
    return default_rate


def _merge_region_summaries(
    summaries: Sequence[ThreePoolChargebackSummary],
    *,
    reserved_pt_fixed_cost_usd: float,
) -> ThreePoolChargebackSummary:
    merged: dict[tuple[str, str, str, str], ThreePoolFocusRow] = {}
    for summary in summaries:
        for row in summary.rows:
            key = (row.source_region, row.apphub_application_id, row.cost_center, row.traffic_lane)
            prev = merged.get(key)
            if prev is None:
                merged[key] = row
                continue
            merged[key] = ThreePoolFocusRow(
                source_region=row.source_region,
                apphub_application_id=row.apphub_application_id,
                cost_center=row.cost_center,
                traffic_lane=row.traffic_lane,
                weighted_burndown_tokens=prev.weighted_burndown_tokens
                + row.weighted_burndown_tokens,
                pool1_active_pt_usd=prev.pool1_active_pt_usd + row.pool1_active_pt_usd,
                pool2_waterfill_pt_usd=prev.pool2_waterfill_pt_usd + row.pool2_waterfill_pt_usd,
                pool2_unutilized_idle_usd=prev.pool2_unutilized_idle_usd
                + row.pool2_unutilized_idle_usd,
                pool3_involuntary_spillover_usd=prev.pool3_involuntary_spillover_usd
                + row.pool3_involuntary_spillover_usd,
                pool3_tenant_burst_spillover_usd=prev.pool3_tenant_burst_spillover_usd
                + row.pool3_tenant_burst_spillover_usd,
                total_allocated_usd=prev.total_allocated_usd + row.total_allocated_usd,
            )
    ordered_rows = tuple(
        sorted(
            merged.values(),
            key=lambda r: (
                r.traffic_lane == "platform_idle",
                r.apphub_application_id,
                r.traffic_lane,
            ),
        )
    )
    total_paygo = sum(
        r.pool3_involuntary_spillover_usd + r.pool3_tenant_burst_spillover_usd for r in ordered_rows
    )
    total_allocated = sum(r.total_allocated_usd for r in ordered_rows)
    return ThreePoolChargebackSummary(
        rows=ordered_rows,
        reserved_pt_fixed_cost_usd=reserved_pt_fixed_cost_usd,
        total_paygo_spillover_usd=total_paygo,
        total_allocated_usd=total_allocated,
        reconciliation_drift_usd=abs(total_allocated - (reserved_pt_fixed_cost_usd + total_paygo)),
        prod_total_usd=sum(r.total_allocated_usd for r in ordered_rows if r.traffic_lane == "prod"),
        eval_total_usd=sum(r.total_allocated_usd for r in ordered_rows if r.traffic_lane == "eval"),
        optimize_total_usd=sum(
            r.total_allocated_usd for r in ordered_rows if r.traffic_lane == "optimize"
        ),
        platform_idle_usd=sum(
            r.pool2_unutilized_idle_usd for r in ordered_rows if r.traffic_lane == "platform_idle"
        ),
    )


@dataclass(frozen=True)
class _RegionChargeScope:
    """Per-export context passed into `_charge_region`."""

    inputs: CapacityExportInputs
    governed: Mapping[tuple[str, str], float]
    hours_count: int
    model: str
    shares: Mapping[str, Fraction]
    hourly_fixed_usd: tuple[float, ...] | None = None
    hourly_capacity_tokens: tuple[float, ...] | None = None


def _charge_region(
    scope: _RegionChargeScope,
    part: RegionalReservationSlice,
    demand: _RegionDemand,
) -> ThreePoolChargebackSummary:
    inputs = scope.inputs
    governed = scope.governed
    hours_count = scope.hours_count
    model = scope.model
    region = part.source_region
    candidates: dict[tuple[str, str | None, str], str] = {
        (a.origin, a.source_region, a.apphub_application_id): a.cost_center
        for a in inputs.cost_centers
    }
    # Between regions an application without a governance figure weighs nothing; inside its
    # region it keeps an equal part of the region's own units for the overflow rule.
    regional_units = inputs.reservation.provisioned_gsus * part.share
    ungoverned_gsus = (
        regional_units / len(demand.registered_apps) if demand.registered_apps else 0.0
    )
    app_cost_centers = {
        app_id: _cost_center(candidates, region, app_id) for app_id, _ in demand.by_app_lane
    }
    funded_gsus_by_app = {
        app_id: governed.get((region, app_id), ungoverned_gsus)
        for app_id in sorted(demand.registered_apps)
    }

    # Split demand by model so non-matching models never absorb the reserved model's PT pool (`ARCH-013`).
    model_demand = demand.by_model_app_lane.get(model, {})
    other_demand: dict[tuple[str, TrafficLane], list[float]] = {}
    for other_model, bucket in demand.by_model_app_lane.items():
        if other_model == model:
            continue
        for key, series in bucket.items():
            agg = other_demand.setdefault(key, [0.0] * hours_count)
            for idx, val in enumerate(series):
                agg[idx] += val

    summaries: list[ThreePoolChargebackSummary] = []
    exact_share = scope.shares[region]
    region_cap_by_hour = (
        tuple(float(Fraction(v) * exact_share) for v in scope.hourly_capacity_tokens)
        if scope.hourly_capacity_tokens is not None
        else None
    )
    region_fixed_by_hour = (
        tuple(float(Fraction(v) * exact_share) for v in scope.hourly_fixed_usd)
        if scope.hourly_fixed_usd is not None
        else None
    )
    if model_demand:
        summaries.append(
            allocate_focus_three_pool_hourly_chargeback(
                hourly_demand_by_app_lane=model_demand,
                app_cost_centers=app_cost_centers,
                funded_gsus_by_app=funded_gsus_by_app,
                hourly_reserved_pt_capacity_tokens=part.reserved_pt_capacity_tokens / hours_count,
                reserved_pt_fixed_cost_usd=part.reserved_pt_fixed_cost_usd,
                paygo_spillover_usd_per_1m_by_app=inputs.paygo_spillover_usd_per_1m_by_app,
                source_region=region,
                hourly_reserved_pt_capacity_tokens_by_hour=region_cap_by_hour,
                hourly_reserved_pt_fixed_cost_usd_by_hour=region_fixed_by_hour,
            )
        )
    elif part.reserved_pt_fixed_cost_usd > 0.0:
        idle_row = ThreePoolFocusRow(
            source_region=region,
            apphub_application_id="platform-shared-reservation",
            cost_center="CC-PLATFORM-IDLE",
            traffic_lane="platform_idle",
            weighted_burndown_tokens=part.reserved_pt_capacity_tokens,
            pool1_active_pt_usd=0.0,
            pool2_waterfill_pt_usd=0.0,
            pool2_unutilized_idle_usd=part.reserved_pt_fixed_cost_usd,
            pool3_involuntary_spillover_usd=0.0,
            pool3_tenant_burst_spillover_usd=0.0,
            total_allocated_usd=part.reserved_pt_fixed_cost_usd,
        )
        summaries.append(
            ThreePoolChargebackSummary(
                rows=(idle_row,),
                reserved_pt_fixed_cost_usd=part.reserved_pt_fixed_cost_usd,
                total_paygo_spillover_usd=0.0,
                total_allocated_usd=part.reserved_pt_fixed_cost_usd,
                reconciliation_drift_usd=0.0,
                prod_total_usd=0.0,
                eval_total_usd=0.0,
                optimize_total_usd=0.0,
                platform_idle_usd=part.reserved_pt_fixed_cost_usd,
            )
        )

    if other_demand:
        summaries.append(
            allocate_focus_three_pool_hourly_chargeback(
                hourly_demand_by_app_lane=other_demand,
                app_cost_centers=app_cost_centers,
                funded_gsus_by_app={},
                hourly_reserved_pt_capacity_tokens=0.0,
                reserved_pt_fixed_cost_usd=0.0,
                paygo_spillover_usd_per_1m_by_app=inputs.paygo_spillover_usd_per_1m_by_app,
                source_region=region,
            )
        )
    if len(summaries) == 1:
        return summaries[0]
    return _merge_region_summaries(
        summaries, reserved_pt_fixed_cost_usd=part.reserved_pt_fixed_cost_usd
    )


def _schedule_requests(
    inputs: CapacityExportInputs,
    model: str,
    grid: Sequence[datetime],
    parts: Sequence[RegionalReservationSlice],
    demand: Mapping[str, _RegionDemand],
) -> tuple[dict[str, CapacityResidualSchedulePayload], tuple[RegionWithoutScheduleRequest, ...]]:
    on_model = {
        row.source_region
        for row in inputs.hourly_rows
        if row.model_name == model or row.model == model
    }
    if not on_model and inputs.hourly_rows:
        raise ValueError(f"No hourly burndown rows matched model {model!r}.")
    requests: dict[str, CapacityResidualSchedulePayload] = {}
    without: list[RegionWithoutScheduleRequest] = []
    for part in parts:
        region = part.source_region
        region_has_demand = bool(demand[region].tokens_by_model)
        if (region in on_model or not region_has_demand) and part.provisioned_gsus > 0:
            paygo_rate = _schedule_paygo_rate_usd_per_1m(
                inputs.paygo_spillover_usd_per_1m_by_app,
                demand[region].by_model_app_lane.get(model, {}),
            )
            if not region_has_demand:
                requests[region] = CapacityResidualSchedulePayload(
                    source_region=region,
                    model=model,
                    provisioned_gsus=part.provisioned_gsus,
                    safety_headroom_ratio=inputs.safety_headroom_ratio,
                    revenue_tpm_by_hour=(0.0,) * len(grid),
                    evergreen_backfill_tokens=0.0,
                    paygo_per_1m_burndown_tokens_usd=paygo_rate,
                )
            else:
                requests[region] = build_capacity_residual_schedule_request(
                    inputs.hourly_rows,
                    model=model,
                    provisioned_gsus=part.provisioned_gsus,
                    source_region=region,
                    grid=grid,
                    safety_headroom_ratio=inputs.safety_headroom_ratio,
                    paygo_per_1m_burndown_tokens_usd=paygo_rate,
                    max_hours=inputs.max_hours,
                )
            continue
        without.append(
            RegionWithoutScheduleRequest(
                source_region=region,
                reason=(
                    "NO_PROVISIONED_UNITS"
                    if (region in on_model or not region_has_demand)
                    else "OTHER_MODEL"
                ),
                provisioned_gsus=part.provisioned_gsus,
                highest_burndown_model=_highest_burndown_model(demand[region].tokens_by_model),
            )
        )
    return requests, tuple(without)


def _burst_rows_with_region(
    rows: Sequence[BurstMetric1mRow], regions: Sequence[str]
) -> tuple[BurstMetric1mRow, ...]:
    if all(row.source_region is not None for row in rows):
        return tuple(rows)
    if len(regions) != 1:
        raise ValueError(
            f"Burst rows without a region cannot be placed in an export of {len(regions)} regions."
        )
    return tuple(
        row
        if row.source_region is not None
        else row.model_copy(update={"source_region": regions[0]})
        for row in rows
    )


def build_capacity_export(inputs: CapacityExportInputs) -> CapacityExportEnvelope:
    """Build the capacity export: per-region chargeback and sizing of one shared reservation.

    In: typed hourly demand, burst, governance and lifecycle rows, cost-centre candidates and
    the reservation (see `CapacityExportInputs`).
    Out: the `v1.3` envelope. The reservation is split between the regions that have demand by
    `split_reservation_by_region`; each region is charged against its own slice only, and the
    summary reports the reservation's own bill. Each region gets a schedule request for its
    slice of the units, or a marker saying why not.
    Fails with `ValueError` when there are no hourly rows, the window is longer than
    `max_hours`, no model can be chosen or the chosen model has no demand, or burst rows
    without a region meet an export of several regions.
    """
    if inputs.from_time is not None and inputs.to_time is not None:
        grid = window_utc_hours(inputs.from_time, inputs.to_time, max_hours=inputs.max_hours)
    elif inputs.hourly_rows:
        grid = contiguous_utc_hours(
            [r.timestamp or r.usage_hour for r in inputs.hourly_rows], max_hours=inputs.max_hours
        )
    else:
        raise ValueError("Selected source produced no hourly burndown rows.")
    if not inputs.hourly_rows and not inputs.reservation_regions:
        raise ValueError("Selected source produced no hourly burndown rows.")
    demand, tokens_by_model = _collect_demand(inputs.hourly_rows, grid)
    for reg in inputs.reservation_regions:
        demand.setdefault(reg, _RegionDemand())
    model = inputs.model or _highest_burndown_model(tokens_by_model)
    if model is None:
        raise ValueError("No priced model spans found for capacity export.")

    regions = sorted(demand)
    governed = _governed_gsus(inputs.governance_rows)
    hourly_fixed = inputs.reservation.hourly_reserved_pt_fixed_cost_usd
    hourly_cap = inputs.reservation.hourly_reserved_pt_capacity_tokens
    if hourly_fixed is not None and len(hourly_fixed) != len(grid):
        raise ValueError(
            f"hourly_reserved_pt_fixed_cost_usd length {len(hourly_fixed)} != window hours {len(grid)}."
        )
    if hourly_cap is not None and len(hourly_cap) != len(grid):
        raise ValueError(
            f"hourly_reserved_pt_capacity_tokens length {len(hourly_cap)} != window hours {len(grid)}."
        )
    funded_weight_by_region = {
        region: sum(
            governed.get((region, app_id), 0.0) for app_id in sorted(demand[region].registered_apps)
        )
        for region in regions
    }
    demand_tokens_by_region = {region: demand[region].total_tokens() for region in regions}
    exact_shares = reservation_shares(funded_weight_by_region, demand_tokens_by_region)
    fixed_cost, capacity_tokens = _reservation_totals(inputs.reservation, len(grid))
    parts = split_reservation_by_region(
        funded_weight_by_region,
        demand_tokens_by_region,
        provisioned_gsus=inputs.reservation.provisioned_gsus,
        reserved_pt_fixed_cost_usd=fixed_cost,
        reserved_pt_capacity_tokens=capacity_tokens,
    )
    charge_scope = _RegionChargeScope(
        inputs=inputs,
        governed=governed,
        hours_count=len(grid),
        model=model,
        shares=exact_shares,
        hourly_fixed_usd=hourly_fixed,
        hourly_capacity_tokens=hourly_cap,
    )
    chargeback = combine_regional_chargebacks(
        [_charge_region(charge_scope, part, demand[part.source_region]) for part in parts],
        reserved_pt_fixed_cost_usd=fixed_cost,
    )
    requests, without = _schedule_requests(inputs, model, grid, parts, demand)
    has_observed_context = (
        inputs.observed_chargeback is not None or inputs.observed_chargeback_status is not None
    )
    observed_status = inputs.observed_chargeback_status or (
        "OBSERVED_HUB" if inputs.observed_chargeback is not None else None
    )
    sim_vs_obs_delta = (
        chargeback.total_allocated_usd - inputs.observed_chargeback.total_allocated_usd
        if inputs.observed_chargeback is not None
        else None
    )
    return CapacityExportEnvelope(
        schema_version=CAPACITY_EXPORT_SCHEMA_VERSION,
        corpus_id=inputs.corpus_id,
        model=model,
        hours=tuple(h.strftime("%Y-%m-%dT%H:%M:%SZ") for h in grid),
        three_pool_chargeback=chargeback,
        residual_schedule_requests=requests,
        regions_without_schedule_request=without,
        burst_metrics_1m=_burst_rows_with_region(inputs.burst_rows, regions),
        app_risk_governance=inputs.governance_rows,
        lob_model_lifecycle=inputs.lifecycle_rows,
        reservation_assumed=inputs.reservation.reservation_assumed,
        chargeback_basis="schedule_simulation" if has_observed_context else None,
        observed_three_pool_chargeback=inputs.observed_chargeback,
        observed_chargeback_status=observed_status,
        simulation_vs_observed_delta_usd=sim_vs_obs_delta,
    )
