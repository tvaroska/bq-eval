"""Blind dual-human SME calibration contracts (`M19-3`, `ADR-056`)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, SerializerFunctionWrapHandler, model_serializer

from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.contract.types import UnitFloat


@dataclass(frozen=True)
class BlindHumanLabelRow:
    """Single blind human SME annotation row for dual-rater calibration."""

    trace_id: str
    rater_id: str
    human_ordinal_score: int
    judge_ordinal_score: int
    blind_to_judge: bool = True
    passing_score: int = 3


@dataclass(frozen=True)
class DualHumanCalibrationReport:
    """Validated dual-human blind SME calibration summary (`N >= 100`, `>= 2` raters/case)."""

    trace_count: int
    distinct_raters: int
    human_vs_human_ac2: float
    human_vs_llm_ac2: float
    confusion_matrix: ConfusionMatrix
    human_pass_rate: float
    judge_pass_rate: float
    binary_cutpoint_agreement: float = 1.0


class SmeExportManifest(BaseModel):
    """Typed receipt written by `bq-eval sme-kit export`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    rubric_id: str = Field(..., min_length=1)
    case_count: int = Field(..., ge=1)
    out_dir: str = Field(..., min_length=1)
    sealed_key_sha256: str = Field(..., pattern=r"^[0-9a-f]{64}$")


class SmeRawReportSummary(BaseModel):
    """Summary of raw dual-human agreement across all sealed traces before Rule-0 filtering."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trace_count: int = Field(..., ge=1)
    distinct_raters: int = Field(..., ge=2)
    human_vs_human_ac2: float
    human_vs_llm_ac2: float
    binary_cutpoint_agreement: UnitFloat
    human_pass_rate: UnitFloat
    judge_pass_rate: UnitFloat


class SmeImportReceipt(BaseModel):
    """Typed agreement & calibration receipt emitted by `bq-eval sme-kit import`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    rubric_id: str = Field(..., min_length=1)
    risk_tier: str = Field(..., min_length=1)
    passing_score: int = Field(..., ge=1, le=4)
    trace_count: int = Field(..., ge=1)
    rule0_passing_trace_count: int = Field(..., ge=1)
    population_sample_size: int = Field(..., ge=1)
    population_pass_rate: UnitFloat
    distinct_raters: int = Field(..., ge=2)
    human_vs_human_ac2: float
    human_vs_llm_ac2: float
    binary_cutpoint_agreement: UnitFloat
    passes_irr_gate: bool
    calibration_status: Literal["CALIBRATED", "UNCALIBRATED"]
    failure_reasons: tuple[str, ...] = ()
    human_pass_rate: UnitFloat
    judge_pass_rate: UnitFloat
    calibrated_pass_rate: UnitFloat | None = None
    calibrated_ci_95_lower: UnitFloat | None = None
    calibrated_ci_95_upper: UnitFloat | None = None
    confusion_matrix: ConfusionMatrix
    raw_report: SmeRawReportSummary
    judge_dev_trace_count: int | None = Field(default=None, ge=0)
    judge_test_trace_count: int | None = Field(default=None, ge=0)

    @model_serializer(mode="wrap")
    def _omit_absent_splits(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        data: dict[str, object] = handler(self)
        if data.get("judge_dev_trace_count") is None:
            data.pop("judge_dev_trace_count", None)
        if data.get("judge_test_trace_count") is None:
            data.pop("judge_test_trace_count", None)
        return data
