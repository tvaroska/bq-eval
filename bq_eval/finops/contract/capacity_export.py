"""Typed versioned `v1.2` outward envelope for `bq-eval capacity-export` (`ADR-056`, `ADR-058`)."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from bq_eval.core.contract.types import NonNegFloat, UnitFloat
from bq_eval.finops.contract.chargeback import (
    CapacityResidualSchedulePayload,
    ThreePoolChargebackSummary,
)

CAPACITY_EXPORT_SCHEMA_VERSION: Literal["1.2"] = "1.2"


class BurstMetric1mRow(BaseModel):
    """Canonical 1-minute burst telemetry row from `burst_metrics_1m` or `gold_handoff_burst_metrics_1m`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str = Field(default="local", min_length=1)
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


class CapacityExportEnvelopeV1_2(BaseModel):
    """Versioned `v1.2` wire payload emitted by `bq-eval capacity-export` with explicit per-region keys."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: Literal["1.2"] = CAPACITY_EXPORT_SCHEMA_VERSION
    corpus_id: str = Field(..., min_length=1)
    model: str = Field(..., min_length=1)
    hours: tuple[str, ...] = Field(..., min_length=1)
    three_pool_chargeback: ThreePoolChargebackSummary
    residual_schedule_requests: dict[str, CapacityResidualSchedulePayload] = Field(
        ..., min_length=1
    )
    burst_metrics_1m: tuple[BurstMetric1mRow, ...] = ()
    app_risk_governance: tuple[AppRiskGovernanceRow, ...] = ()
    lob_model_lifecycle: tuple[LobModelLifecycleRow, ...] = ()

    @model_validator(mode="after")
    def _validate_regional_schedule_keys(self) -> CapacityExportEnvelopeV1_2:
        for region_key, req in self.residual_schedule_requests.items():
            if not region_key.strip():
                raise ValueError("residual_schedule_requests keys must be non-empty region names.")
            if req.source_region != region_key:
                raise ValueError(
                    f"residual_schedule_requests[{region_key!r}].source_region "
                    f"({req.source_region!r}) must match its map key."
                )
        return self
