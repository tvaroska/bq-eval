"""Typed inputs and the versioned `v1.3` outward envelope of `bq-eval capacity-export`."""

from __future__ import annotations

from typing import Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    model_serializer,
    model_validator,
)

from bq_eval.core.contract.types import FiniteFloat, NonNegFloat, PosFloat, UnitFloat
from bq_eval.finops.contract.chargeback import (
    MAX_EXPORT_WINDOW_HOURS,
    CapacityResidualSchedulePayload,
    ThreePoolChargebackSummary,
)
from bq_eval.finops.contract.results import HourlyBurndownExportRow

CAPACITY_EXPORT_SCHEMA_VERSION: Literal["1.3"] = "1.3"


class BurstMetric1mRow(BaseModel):
    """Canonical 1-minute burst telemetry row from `burst_metrics_1m` or `gold_handoff_burst_metrics_1m`.

    The regional Silver table has no region column, so a row read there arrives with
    `source_region = None`; the export engine gives it the export's region.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str | None = Field(default=None, min_length=1)
    minute_utc: str = Field(..., min_length=1)
    runtime_pool_id: str = Field(..., min_length=1)
    trace_owner_app_id: str | None = None
    risk_tier: str | None = None
    window_sec: int = Field(..., ge=1)
    weighted_burndown_units: NonNegFloat
    committed_capacity_units: NonNegFloat
    peak_burst_ratio: NonNegFloat
    pt_requests: int = Field(..., ge=0)
    priority_spillover_requests: int = Field(..., ge=0)
    standard_spillover_requests: int = Field(..., ge=0)
    involuntary_spillover_requests: int = Field(..., ge=0)
    http_429_count: int = Field(..., ge=0)
    rate_limit_429_count: int | None = Field(default=None, ge=0)
    capacity_contention_429_count: int | None = Field(default=None, ge=0)
    gateway_failover_count: int = Field(..., ge=0)
    caller_retry_count: int = Field(..., ge=0)


class AppRiskGovernanceRow(BaseModel):
    """Outward row contract for `agent_eval.v_app_risk_governance`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str = Field(default="local", min_length=1)
    apphub_application_id: str = Field(..., min_length=1)
    risk_tier: str = Field(..., min_length=1)
    autonomy_tier: str = Field(..., min_length=1)
    lifecycle_track_policy: str = Field(..., min_length=1)
    funded_gsus: NonNegFloat
    pt_commitment_months: int = Field(..., ge=0)
    spillover_tier: str = Field(..., min_length=1)
    model_name: str | None = None
    model_lifecycle_track: str = Field(..., min_length=1)
    required_ac2_gate: UnitFloat
    gwet_ac2: float | None = None
    passes_ac2_gate: bool | None = None
    pt_commitment_allowed: bool


class LobModelLifecycleRow(BaseModel):
    """Outward row contract for `agent_eval.v_lob_model_lifecycle_export`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str = Field(default="local", min_length=1)
    business_unit: str = Field(..., min_length=1)
    apphub_application_id: str = Field(..., min_length=1)
    risk_tier: str = Field(..., min_length=1)
    model_name: str = Field(..., min_length=1)
    provider: str | None = None
    lifecycle_track: str = Field(..., min_length=1)
    eol_date: str | None = None
    migration_target_model: str | None = None
    zdr_allowed: bool
    call_count: int = Field(..., ge=0)
    weighted_burndown_tokens: NonNegFloat | None = None
    total_cost_usd: NonNegFloat | None = None


class ReservationInput(BaseModel):
    """The reservation being charged back: units bought, its bill and its token capacity.

    A missing bill or capacity is filled by the engine from list figures per unit and hour.
    `reservation_assumed` records when a warehouse export fell back to default reservation units
    because neither explicit `--provisioned-gsus` nor uniform integer `capacity_pools.committed_units`
    supplied purchased units, even when fixed cost or capacity tokens were known (`AC-11`, `S-6`).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    provisioned_gsus: int = Field(..., ge=1, le=100_000)
    reserved_pt_fixed_cost_usd: NonNegFloat | None = None
    reserved_pt_capacity_tokens: PosFloat | None = None
    hourly_reserved_pt_fixed_cost_usd: tuple[NonNegFloat, ...] | None = None
    hourly_reserved_pt_capacity_tokens: tuple[NonNegFloat, ...] | None = None
    reservation_assumed: bool = False

    @model_validator(mode="after")
    def _validate_hourly_series(self) -> ReservationInput:
        hf = self.hourly_reserved_pt_fixed_cost_usd
        hc = self.hourly_reserved_pt_capacity_tokens
        if hf is not None and hc is not None and len(hf) != len(hc):
            raise ValueError(
                "hourly_reserved_pt_fixed_cost_usd and hourly_reserved_pt_capacity_tokens "
                "must have equal length."
            )
        return self


class CostCenterAssignment(BaseModel):
    """One cost-centre candidate for an application.

    `source_region = None` means the source carried no region and the assignment holds in
    every region of the export. `declared` comes from workload thresholds or a corpus;
    `business_unit` is the lifecycle view's business unit, used only when nothing is declared.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str | None = Field(default=None, min_length=1)
    apphub_application_id: str = Field(..., min_length=1)
    cost_center: str = Field(..., min_length=1)
    origin: Literal["declared", "business_unit"] = "declared"


class CapacityExportInputs(BaseModel):
    """Everything the export engine needs, as loaded from a corpus or from BigQuery."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    corpus_id: str = Field(..., min_length=1)
    hourly_rows: tuple[HourlyBurndownExportRow, ...]
    burst_rows: tuple[BurstMetric1mRow, ...] = ()
    governance_rows: tuple[AppRiskGovernanceRow, ...] = ()
    lifecycle_rows: tuple[LobModelLifecycleRow, ...] = ()
    cost_centers: tuple[CostCenterAssignment, ...] = ()
    reservation: ReservationInput
    model: str | None = None
    paygo_spillover_usd_per_1m_by_app: dict[str, NonNegFloat] | NonNegFloat = 0.15
    safety_headroom_ratio: float = 0.85
    max_hours: int = Field(default=720, ge=1, le=MAX_EXPORT_WINDOW_HOURS)
    from_time: str | None = None
    to_time: str | None = None
    reservation_regions: tuple[str, ...] = ()
    observed_chargeback: ThreePoolChargebackSummary | None = None
    observed_chargeback_status: Literal["OBSERVED_HUB", "UNPRICED"] | None = None


class RegionalReservationSlice(BaseModel):
    """One region's part of the reservation; the parts of all regions add up to the whole."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str = Field(..., min_length=1)
    funded_weight_gsus: NonNegFloat
    share: UnitFloat
    reserved_pt_fixed_cost_usd: NonNegFloat
    reserved_pt_capacity_tokens: NonNegFloat
    provisioned_gsus: int = Field(..., ge=0, le=100_000)


class RegionWithoutScheduleRequest(BaseModel):
    """Explicit marker for a region that has demand and no residual schedule request.

    `OTHER_MODEL`: none of the region's demand is on the export's model.
    `NO_PROVISIONED_UNITS`: the region's share of the reservation is less than one whole unit.
    `provisioned_gsus` is the region's part of the units bought, so that requests and markers
    together add up to the reservation.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str = Field(..., min_length=1)
    reason: Literal["OTHER_MODEL", "NO_PROVISIONED_UNITS"]
    provisioned_gsus: int = Field(..., ge=0, le=100_000)
    highest_burndown_model: str | None = None


class CapacityExportEnvelope(BaseModel):
    """Versioned `v1.3` wire payload emitted by `bq-eval capacity-export`, keyed by region.

    Every region with chargeback rows has either a residual schedule request or a marker in
    `regions_without_schedule_request`; that key is left out of the JSON when it is empty.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.3"] = CAPACITY_EXPORT_SCHEMA_VERSION
    corpus_id: str = Field(..., min_length=1)
    model: str = Field(..., min_length=1)
    hours: tuple[str, ...] = Field(..., min_length=1)
    three_pool_chargeback: ThreePoolChargebackSummary
    residual_schedule_requests: dict[str, CapacityResidualSchedulePayload]
    regions_without_schedule_request: tuple[RegionWithoutScheduleRequest, ...] = ()
    burst_metrics_1m: tuple[BurstMetric1mRow, ...] = ()
    app_risk_governance: tuple[AppRiskGovernanceRow, ...] = ()
    lob_model_lifecycle: tuple[LobModelLifecycleRow, ...] = ()
    reservation_assumed: bool = False
    chargeback_basis: Literal["schedule_simulation", "observed_warehouse"] | None = None
    observed_three_pool_chargeback: ThreePoolChargebackSummary | None = None
    observed_chargeback_status: Literal["OBSERVED_HUB", "UNPRICED"] | None = None
    simulation_vs_observed_delta_usd: FiniteFloat | None = None

    @model_validator(mode="after")
    def _validate_region_coverage(self) -> CapacityExportEnvelope:
        for region_key, req in self.residual_schedule_requests.items():
            if not region_key.strip():
                raise ValueError("residual_schedule_requests keys must be non-empty region names.")
            if req.source_region != region_key:
                raise ValueError(
                    f"residual_schedule_requests[{region_key!r}].source_region "
                    f"({req.source_region!r}) must match its map key."
                )
        marked = [m.source_region for m in self.regions_without_schedule_request]
        twice = sorted(
            r for r in set(marked) if marked.count(r) > 1 or r in self.residual_schedule_requests
        )
        if twice:
            raise ValueError(f"Regions {twice} have more than one schedule request or marker.")
        charged = {r.source_region for r in self.three_pool_chargeback.rows}
        uncovered = sorted(charged - set(marked) - set(self.residual_schedule_requests))
        if uncovered:
            raise ValueError(
                f"Regions {uncovered} have chargeback rows but neither a schedule request "
                "nor a marker in regions_without_schedule_request."
            )
        if any(row.source_region is None for row in self.burst_metrics_1m):
            raise ValueError("Every burst_metrics_1m row in an export must carry a region.")
        return self

    @model_serializer(mode="wrap")
    def _omit_empty_marker_list(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        # A single-region export with explicit reservation stays byte-identical to v1.2 apart from version.
        data: dict[str, object] = handler(self)
        if not data.get("regions_without_schedule_request"):
            data.pop("regions_without_schedule_request", None)
        if not data.get("reservation_assumed"):
            data.pop("reservation_assumed", None)
        for opt_key in (
            "chargeback_basis",
            "observed_three_pool_chargeback",
            "observed_chargeback_status",
            "simulation_vs_observed_delta_usd",
        ):
            if data.get(opt_key) is None:
                data.pop(opt_key, None)
        return data
