"""Typed contracts for the `enterprise` high-volume Silver scale profile (`M20-3`, amending `ADR-035`)."""

from __future__ import annotations

import re

from pydantic import BaseModel, ConfigDict, Field, model_validator

_PROJECT_RE = re.compile(r"^[a-zA-Z0-9_-]{2,64}$")
_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_DATASET_PATH_RE = re.compile(r"^[a-zA-Z0-9_-]{1,128}(?:\.[a-zA-Z_][a-zA-Z0-9_]{0,127})?$")


class EnterpriseSilverConfig(BaseModel):
    """Validated configuration for the `enterprise` append-only `spans_settled` Silver profile."""

    model_config = ConfigDict(frozen=True, extra="forbid", str_strip_whitespace=True)

    project_id: str
    traces_dataset_id: str = "obs_traces"
    silver_internal_dataset: str = "silver_internal"
    silver_open_dataset: str = "silver_open"
    settle_minutes: int = Field(default=5, ge=1, le=1440)
    search_index_min_gb: float = Field(default=10.0, ge=1.0)
    mv_refresh_interval_minutes: int = Field(default=5, ge=1, le=1440)
    max_bytes_billed: int = Field(default=100_000_000_000, gt=0)
    max_slot_ms_per_cycle: int = Field(default=5_000_000, gt=0)

    @model_validator(mode="after")
    def _validate_identifiers(self) -> EnterpriseSilverConfig:
        if not _PROJECT_RE.fullmatch(self.project_id):
            raise ValueError(f"Invalid project_id: {self.project_id!r}")
        if not _DATASET_PATH_RE.fullmatch(self.traces_dataset_id):
            raise ValueError(f"Invalid traces_dataset_id: {self.traces_dataset_id!r}")
        for field_name in ("silver_internal_dataset", "silver_open_dataset"):
            val = getattr(self, field_name)
            if not _IDENT_RE.fullmatch(val):
                raise ValueError(f"Invalid {field_name}: {val!r}")
        return self


class EnterpriseCircuitStatus(BaseModel):
    """Circuit-breaker evaluation against `INFORMATION_SCHEMA.JOBS_BY_PROJECT` telemetry."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tripped: bool
    reason: str
    bytes_billed: int
    total_slot_ms: int
