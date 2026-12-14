"""Evaluation result shapes: confusion matrix, calibration, per-app summary, query cost."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from bq_eval.core.contract.types import FiniteFloat, NonNegFloat, UnitFloat

CalibrationStatus = Literal[
    "CALIBRATED",
    "UNCALIBRATED",
    "UNJUDGED",
    "STALE_CALIBRATION",
    "MISSING_SESSION_CONTEXT",
]
ArmCpvoStatus = Literal["VALID", "ZERO_VERIFIED_OUTCOMES", "UNCALIBRATED", "UNPRICED"]
PairedCpvoStatus = Literal[
    "VALID",
    "ZERO_VERIFIED_OUTCOMES",
    "REGRESSION_TO_ZERO_VERIFIED_OUTCOMES",
    "RECOVERED_FROM_ZERO_VERIFIED_OUTCOMES",
    "UNCALIBRATED",
    "UNPRICED",
]
RiskTier = Literal["RL-1", "RL-2", "RL-3", "RL-3a", "RL-3b", "RL-4", "RL-5"]

_CANONICAL_RISK_TIERS: dict[str, RiskTier] = {
    "RL-1": "RL-1",
    "RL1": "RL-1",
    "RL-2": "RL-2",
    "RL2": "RL-2",
    "RL-3": "RL-3",
    "RL3": "RL-3",
    "RL-3A": "RL-3a",
    "RL3A": "RL-3a",
    "RL-3B": "RL-3b",
    "RL3B": "RL-3b",
    "RL-4": "RL-4",
    "RL4": "RL-4",
    "RL-5": "RL-5",
    "RL5": "RL-5",
}
_RISK_TIER_AC2_MIN: dict[RiskTier, float] = {
    "RL-1": 0.85,
    "RL-2": 0.85,
    "RL-3": 0.80,
    "RL-3a": 0.80,
    "RL-3b": 0.80,
    "RL-4": 0.75,
    "RL-5": 0.75,
}


class ConfusionMatrix(BaseModel):
    """Binary autorater vs. human SME confusion matrix on Rule-0-passing traces."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tp: int = Field(..., ge=0)
    fn: int = Field(..., ge=0)
    tn: int = Field(..., ge=0)
    fp: int = Field(..., ge=0)

    @property
    def total(self) -> int:
        """Return total labeled sample count (`tp + fn + tn + fp`)."""
        return self.tp + self.fn + self.tn + self.fp

    @property
    def sensitivity_tpr(self) -> float:
        """Return true positive rate `tp / (tp + fn)`. Raises `ValueError` when `tp + fn == 0`."""
        denom = self.tp + self.fn
        if denom == 0:
            raise ValueError("Cannot compute sensitivity (TPR) with zero positive human labels.")
        return self.tp / denom

    @property
    def specificity_tnr(self) -> float:
        """Return true negative rate `tn / (tn + fp)`. Raises `ValueError` when `tn + fp == 0`."""
        denom = self.tn + self.fp
        if denom == 0:
            raise ValueError("Cannot compute specificity (TNR) with zero negative human labels.")
        return self.tn / denom

    @property
    def youden_j(self) -> float:
        """Return Youden's J (`sensitivity_tpr + specificity_tnr - 1.0`). Raises `ValueError` if either class count is 0."""
        return self.sensitivity_tpr + self.specificity_tnr - 1.0


class RoganGladenResult(BaseModel):
    """Bias-corrected true pass rate and 95% confidence interval."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    raw_pass_rate: UnitFloat
    calibrated_pass_rate: UnitFloat
    ci_95_lower: UnitFloat
    ci_95_upper: UnitFloat
    sensitivity_tpr: UnitFloat
    specificity_tnr: UnitFloat
    youden_j: FiniteFloat
    sample_size: int = Field(..., gt=0)


class CalibrationResult(BaseModel):
    """Combined IRR (Gwet's AC2 + binary cut-point) + Rogan-Gladen calibration summary."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    gwet_ac2: FiniteFloat
    sme_vs_sme_ac2: FiniteFloat | None = None
    binary_cutpoint_agreement: UnitFloat | None = None
    passes_irr_gate: bool
    confusion_matrix: ConfusionMatrix
    rogan_gladen: RoganGladenResult | None = None


class CorridorCheckResult(BaseModel):
    """Evaluation result for stochastic metric corridors across N trials."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    n_trials: int = Field(..., gt=0)
    sample_mean: FiniteFloat
    sample_std: NonNegFloat
    p05: FiniteFloat
    p95: FiniteFloat
    passes: bool
    failures: list[str] = Field(default_factory=list)


class PairedPolicyGateSummary(BaseModel):
    """Paired A/B policy NFR and calibrated CPVO gate separating `UNCALIBRATED` (`NULL`) from `ZERO_VERIFIED_OUTCOMES` (`0`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str = "local"
    apphub_application_id: str
    rubric_id: str
    baseline_run_id: str
    candidate_run_id: str
    paired_traces: int = Field(..., ge=0)
    baseline_total_traces: int = Field(..., ge=0)
    missing_or_unscored_candidates: int = Field(..., ge=0)
    baseline_passing_traces: int = Field(..., ge=0)
    unamended_negative_flips: int = Field(..., ge=0)
    unamended_nfr: UnitFloat | None = None
    passes_nfr_gate: bool
    calibration_status: CalibrationStatus
    baseline_verified_outcomes: int | None = Field(default=None, ge=0)
    candidate_verified_outcomes: int | None = Field(default=None, ge=0)
    baseline_cpvo_usd: NonNegFloat | None = None
    candidate_cpvo_usd: NonNegFloat | None = None
    cpvo_delta_usd: FiniteFloat | None = None
    baseline_cpvo_status: ArmCpvoStatus
    candidate_cpvo_status: ArmCpvoStatus
    paired_cpvo_status: PairedCpvoStatus

    @model_validator(mode="after")
    def _validate_paired_cpvo_invariants(self) -> PairedPolicyGateSummary:
        if self.calibration_status != "CALIBRATED":
            if (
                self.baseline_verified_outcomes is not None
                or self.candidate_verified_outcomes is not None
                or self.baseline_cpvo_usd is not None
                or self.candidate_cpvo_usd is not None
                or self.cpvo_delta_usd is not None
                or self.baseline_cpvo_status != "UNCALIBRATED"
                or self.candidate_cpvo_status != "UNCALIBRATED"
                or self.paired_cpvo_status != "UNCALIBRATED"
            ):
                raise ValueError(
                    "Non-CALIBRATED paired gate requires NULL verified counts/CPVO and UNCALIBRATED statuses."
                )
            return self
        if self.paired_cpvo_status == "REGRESSION_TO_ZERO_VERIFIED_OUTCOMES" and (
            self.baseline_verified_outcomes is None
            or self.baseline_verified_outcomes <= 0
            or self.candidate_verified_outcomes != 0
            or self.candidate_cpvo_status != "ZERO_VERIFIED_OUTCOMES"
            or self.candidate_cpvo_usd is not None
            or self.cpvo_delta_usd is not None
        ):
            raise ValueError(
                "REGRESSION_TO_ZERO_VERIFIED_OUTCOMES requires baseline_verified_outcomes > 0, "
                "candidate_verified_outcomes == 0, and NULL candidate_cpvo_usd / cpvo_delta_usd."
            )
        if self.paired_cpvo_status == "ZERO_VERIFIED_OUTCOMES" and (
            self.baseline_verified_outcomes != 0
            or self.candidate_verified_outcomes != 0
            or self.cpvo_delta_usd is not None
        ):
            raise ValueError(
                "ZERO_VERIFIED_OUTCOMES requires both verified counts == 0 and NULL cpvo_delta_usd."
            )
        if self.paired_cpvo_status == "VALID" and (
            self.baseline_cpvo_usd is None
            or self.candidate_cpvo_usd is None
            or self.cpvo_delta_usd is None
        ):
            raise ValueError(
                "VALID paired_cpvo_status requires non-null baseline/candidate CPVO and delta."
            )
        return self


class SQLTraceEvalSummary(BaseModel):
    """Per-application Gold evaluation and 6-bucket FinOps summary."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str = "local"
    apphub_application_id: str
    rubric_id: str
    risk_tier: RiskTier | None = None
    total_traces: int = Field(..., ge=0)
    production_traces: int = Field(..., ge=0)
    rule0_pass_rate: UnitFloat
    tool_success_rate: UnitFloat
    p95_latency_ms: NonNegFloat
    avg_cache_hit_ratio: UnitFloat
    total_weighted_burndown_tokens: NonNegFloat
    judged_samples: int = Field(..., ge=0)
    calibration_status: CalibrationStatus
    raw_judge_pass_rate: UnitFloat | None
    calibrated_pass_rate: UnitFloat | None
    calibrated_ci_95_lower: UnitFloat | None
    calibrated_ci_95_upper: UnitFloat | None
    gwet_ac2: FiniteFloat | None = None
    passes_irr_gate: bool | None = None
    production_inference_usd: NonNegFloat
    conflict_escalation_usd: NonNegFloat
    agent_gym_eval_usd: NonNegFloat
    autorater_judge_usd: NonNegFloat
    optimize_usd: NonNegFloat = 0.0
    bq_query_cost_usd: NonNegFloat = 0.0
    unclassified_usd: NonNegFloat = 0.0
    total_spend_usd: NonNegFloat
    cost_per_verified_outcome_usd: NonNegFloat | None
    ai_cost_per_verified_outcome_usd: NonNegFloat | None = None
    cpvo_status: Literal["VALID", "ZERO_VERIFIED_OUTCOMES", "UNCALIBRATED"] | None = None
    outcome_total_count: int = Field(default=0, ge=0)
    # None: the application's judge has scored without being calibrated, so the count is unknown.
    outcome_verified_count: int | None = Field(default=0, ge=0)
    outcome_cost_per_verified_ai_usd: NonNegFloat | None = None
    outcome_cost_per_verified_usd: NonNegFloat | None = None

    @field_validator("risk_tier", mode="before")
    @classmethod
    def _normalize_risk_tier_field(cls, value: object) -> RiskTier | None:
        if value is None:
            return None
        text = str(value).strip()
        if not text:
            return None
        compact = text.upper().replace("_", "-")
        return _CANONICAL_RISK_TIERS.get(compact, "RL-1")

    def _validate_calibrated(self) -> None:
        if (
            self.raw_judge_pass_rate is None
            or self.calibrated_pass_rate is None
            or self.calibrated_ci_95_lower is None
            or self.calibrated_ci_95_upper is None
        ):
            raise ValueError(
                "CALIBRATED summary requires non-null raw_judge_pass_rate, calibrated_pass_rate, and 95% CI bounds."
            )
        if self.calibrated_ci_95_lower > self.calibrated_ci_95_upper:
            raise ValueError(
                "CALIBRATED summary requires calibrated_ci_95_lower <= calibrated_ci_95_upper."
            )
        if self.passes_irr_gate is not True:
            raise ValueError(
                "CALIBRATED summary requires passes_irr_gate=True (ADR-049 fail-closed agreement gate)."
            )
        min_samples = 100 if self.risk_tier in ("RL-1", "RL-2") else 10
        if self.judged_samples < min_samples:
            raise ValueError(f"CALIBRATED summary requires judged_samples >= {min_samples}.")
        if self.gwet_ac2 is None:
            raise ValueError(
                "CALIBRATED summary requires non-null gwet_ac2 (non-empty ADR-049 agreement gate)."
            )
        if self.risk_tier is not None and self.gwet_ac2 < _RISK_TIER_AC2_MIN[self.risk_tier]:
            raise ValueError(
                f"CALIBRATED summary for {self.risk_tier} requires gwet_ac2 >= {_RISK_TIER_AC2_MIN[self.risk_tier]:.2f}."
            )

    @model_validator(mode="after")
    def _validate_status_and_rates(self) -> SQLTraceEvalSummary:
        if self.outcome_verified_count is None and (
            self.outcome_cost_per_verified_ai_usd is not None
            or self.outcome_cost_per_verified_usd is not None
        ):
            raise ValueError(
                "outcome_verified_count=None (judge not calibrated) requires both outcome cost-per-verified fields to be None."
            )
        if self.calibration_status == "CALIBRATED":
            self._validate_calibrated()
        else:
            if (
                self.calibrated_pass_rate is not None
                or self.calibrated_ci_95_lower is not None
                or self.calibrated_ci_95_upper is not None
                or self.cost_per_verified_outcome_usd is not None
            ):
                raise ValueError(
                    f"calibration_status={self.calibration_status!r} requires calibrated_pass_rate, CI bounds, and cost_per_verified_outcome_usd to be None."
                )
            if self.calibration_status == "UNJUDGED" and (
                self.judged_samples != 0 or self.raw_judge_pass_rate is not None
            ):
                raise ValueError(
                    "UNJUDGED summary requires judged_samples == 0 and raw_judge_pass_rate is None."
                )
        return self


class BqQueryCostRow(BaseModel):
    """Attributed BigQuery `INFORMATION_SCHEMA.JOBS` bytes-scanned / slot query cost."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    job_id: str
    apphub_application_id: str
    outcome_id: str | None = None
    total_bytes_billed: int = Field(default=0, ge=0)
    total_slot_ms: int = Field(default=0, ge=0)
    pricing_mode: Literal["on_demand", "capacity_slot"] = "on_demand"
    query_cost_usd: NonNegFloat
