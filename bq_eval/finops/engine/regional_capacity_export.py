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
)

_UNREGISTERED_APP = "unregistered_app"
_LIST_HOURLY_BURNDOWN_TOKENS_PER_GSU = 1_800_000.0
_LIST_FIXED_COST_PER_GSU_HOUR_USD = 2.50
_COST_CENTER_PRECEDENCE = ("declared", "business_unit")


@dataclass
class _RegionDemand:
    """Hourly demand of one region, per application and traffic lane, over the export window."""

    by_app_lane: dict[tuple[str, TrafficLane], list[float]] = field(default_factory=dict)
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
        series = region.by_app_lane.setdefault((row.apphub_application_id, lane), [0.0] * len(grid))
        series[idx] += row.weighted_burndown_tokens
        if row.model_name and row.model_name != "none":
            for totals in (tokens_by_model, region.tokens_by_model):
                totals[row.model_name] = (
                    totals.get(row.model_name, 0.0) + row.weighted_burndown_tokens
                )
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
    if fixed_cost is None:
        fixed_cost = (
            float(reservation.provisioned_gsus) * _LIST_FIXED_COST_PER_GSU_HOUR_USD * hours_count
        )
    capacity_tokens = reservation.reserved_pt_capacity_tokens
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


def _charge_region(
    inputs: CapacityExportInputs,
    part: RegionalReservationSlice,
    demand: _RegionDemand,
    governed: Mapping[tuple[str, str], float],
    hours_count: int,
) -> ThreePoolChargebackSummary:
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
    return allocate_focus_three_pool_hourly_chargeback(
        hourly_demand_by_app_lane=demand.by_app_lane,
        app_cost_centers={
            app_id: _cost_center(candidates, region, app_id) for app_id, _ in demand.by_app_lane
        },
        funded_gsus_by_app={
            app_id: governed.get((region, app_id), ungoverned_gsus)
            for app_id in sorted(demand.registered_apps)
        },
        hourly_reserved_pt_capacity_tokens=part.reserved_pt_capacity_tokens / hours_count,
        reserved_pt_fixed_cost_usd=part.reserved_pt_fixed_cost_usd,
        source_region=region,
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
    if not on_model:
        raise ValueError(f"No hourly burndown rows matched model {model!r}.")
    requests: dict[str, CapacityResidualSchedulePayload] = {}
    without: list[RegionWithoutScheduleRequest] = []
    for part in parts:
        region = part.source_region
        if region in on_model and part.provisioned_gsus > 0:
            requests[region] = build_capacity_residual_schedule_request(
                inputs.hourly_rows,
                model=model,
                provisioned_gsus=part.provisioned_gsus,
                source_region=region,
                grid=grid,
                safety_headroom_ratio=inputs.safety_headroom_ratio,
                max_hours=inputs.max_hours,
            )
            continue
        without.append(
            RegionWithoutScheduleRequest(
                source_region=region,
                reason="NO_PROVISIONED_UNITS" if region in on_model else "OTHER_MODEL",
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
    if not inputs.hourly_rows:
        raise ValueError("Selected source produced no hourly burndown rows.")
    grid = contiguous_utc_hours(
        [r.timestamp or r.usage_hour for r in inputs.hourly_rows], max_hours=inputs.max_hours
    )
    demand, tokens_by_model = _collect_demand(inputs.hourly_rows, grid)
    model = inputs.model or _highest_burndown_model(tokens_by_model)
    if model is None:
        raise ValueError("No priced model spans found for capacity export.")

    regions = sorted(demand)
    governed = _governed_gsus(inputs.governance_rows)
    fixed_cost, capacity_tokens = _reservation_totals(inputs.reservation, len(grid))
    parts = split_reservation_by_region(
        {
            region: sum(
                governed.get((region, app_id), 0.0)
                for app_id in sorted(demand[region].registered_apps)
            )
            for region in regions
        },
        {region: demand[region].total_tokens() for region in regions},
        provisioned_gsus=inputs.reservation.provisioned_gsus,
        reserved_pt_fixed_cost_usd=fixed_cost,
        reserved_pt_capacity_tokens=capacity_tokens,
    )
    chargeback = combine_regional_chargebacks(
        [
            _charge_region(inputs, part, demand[part.source_region], governed, len(grid))
            for part in parts
        ],
        reserved_pt_fixed_cost_usd=fixed_cost,
    )
    requests, without = _schedule_requests(inputs, model, grid, parts, demand)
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
    )
