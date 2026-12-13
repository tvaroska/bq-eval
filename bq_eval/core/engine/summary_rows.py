"""Typed row parsers converting BigQuery or SQLite summary mappings into `SQLTraceEvalSummary`."""

from __future__ import annotations

import math
from collections.abc import Mapping

from bq_eval.core.contract.results import PairedPolicyGateSummary, SQLTraceEvalSummary

_ALLOWED_CALIBRATION_STATUSES: frozenset[str] = frozenset(
    {
        "CALIBRATED",
        "UNCALIBRATED",
        "UNJUDGED",
        "STALE_CALIBRATION",
        "MISSING_SESSION_CONTEXT",
    }
)


def _optional_float(val: object) -> float | None:
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        raise ValueError(f"Expected numeric float value, got bool {val!r}.")
    parsed = float(val) if isinstance(val, (int, float)) else float(str(val))
    if not math.isfinite(parsed):
        raise ValueError(f"Expected finite float value, got {val!r}.")
    return parsed


def _optional_bool(val: object) -> bool | None:
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, int) and val in (0, 1):
        return bool(val)
    lowered = str(val).strip().lower()
    if lowered in {"true", "1"}:
        return True
    if lowered in {"false", "0"}:
        return False
    raise ValueError(f"Expected boolean value, got {val!r}.")


def _optional_int(val: object) -> int | None:
    if val is None or val == "":
        return None
    return parse_required_int(val)


def parse_required_int(val: object, default: int = 0) -> int:
    """Parse an integer column with exact 64-bit string handling and explicit fallback."""
    if val is None or val == "":
        return default
    if isinstance(val, bool):
        raise ValueError(f"Expected integer value, got bool {val!r}.")
    if isinstance(val, int):
        return val
    raw = str(val).strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        as_float = float(raw)
        if not math.isfinite(as_float) or not as_float.is_integer():
            raise ValueError(f"Expected integer value, got {val!r}.") from None
        return int(as_float)


def parse_required_float(val: object, default: float = 0.0) -> float:
    """Parse a finite float column with an explicit fallback for optional columns."""
    parsed = _optional_float(val)
    return default if parsed is None else parsed


def _strict_float(row: Mapping[str, object], key: str) -> float:
    parsed = _optional_float(row.get(key))
    if parsed is None:
        raise ValueError(f"Required numeric column {key!r} is NULL or missing.")
    return parsed


def _strict_int(row: Mapping[str, object], key: str) -> int:
    val = row.get(key)
    if val is None or (isinstance(val, str) and not val.strip()):
        raise ValueError(f"Required integer column {key!r} is NULL or missing.")
    return parse_required_int(val)


def mapping_to_summary(row: Mapping[str, object]) -> SQLTraceEvalSummary:
    """Validate and convert a BigQuery or SQLite summary row mapping into `SQLTraceEvalSummary`."""
    status_raw = str(row["calibration_status"])
    if status_raw not in _ALLOWED_CALIBRATION_STATUSES:
        raise ValueError(f"Invalid calibration_status {status_raw!r}")
    return SQLTraceEvalSummary.model_validate(
        {
            "source_region": str(row.get("source_region") or "local"),
            "apphub_application_id": str(row["apphub_application_id"]),
            "rubric_id": str(row["rubric_id"]),
            "risk_tier": row.get("risk_tier"),
            "total_traces": _strict_int(row, "total_traces"),
            "production_traces": _strict_int(row, "production_traces"),
            "rule0_pass_rate": _strict_float(row, "rule0_pass_rate"),
            "tool_success_rate": _strict_float(row, "tool_success_rate"),
            "p95_latency_ms": _strict_float(row, "p95_latency_ms"),
            "avg_cache_hit_ratio": parse_required_float(row.get("avg_cache_hit_ratio"), 0.0),
            "total_weighted_burndown_tokens": _strict_float(row, "total_weighted_burndown_tokens"),
            "judged_samples": _strict_int(row, "judged_samples"),
            "calibration_status": status_raw,
            "raw_judge_pass_rate": _optional_float(row.get("raw_judge_pass_rate")),
            "calibrated_pass_rate": _optional_float(row.get("calibrated_pass_rate")),
            "calibrated_ci_95_lower": _optional_float(row.get("calibrated_ci_95_lower")),
            "calibrated_ci_95_upper": _optional_float(row.get("calibrated_ci_95_upper")),
            "gwet_ac2": _optional_float(row.get("gwet_ac2")),
            "passes_irr_gate": _optional_bool(row.get("passes_irr_gate")),
            "production_inference_usd": _strict_float(row, "production_inference_usd"),
            "conflict_escalation_usd": _strict_float(row, "conflict_escalation_usd"),
            "agent_gym_eval_usd": _strict_float(row, "agent_gym_eval_usd"),
            "autorater_judge_usd": _strict_float(row, "autorater_judge_usd"),
            "optimize_usd": parse_required_float(row.get("optimize_usd"), 0.0),
            "bq_query_cost_usd": parse_required_float(row.get("bq_query_cost_usd"), 0.0),
            "unclassified_usd": parse_required_float(row.get("unclassified_usd"), 0.0),
            "total_spend_usd": _strict_float(row, "total_spend_usd"),
            "cost_per_verified_outcome_usd": _optional_float(
                row.get("cost_per_verified_outcome_usd")
            ),
            "ai_cost_per_verified_outcome_usd": _optional_float(
                row.get("ai_cost_per_verified_outcome_usd")
            ),
            "cpvo_status": str(row["cpvo_status"]) if row.get("cpvo_status") else None,
            "outcome_total_count": parse_required_int(row.get("outcome_total_count"), 0),
            # A NULL count means "judge not calibrated" and must not turn into 0; a row that
            # lacks the column altogether has no outcome figures.
            "outcome_verified_count": (
                _optional_int(row["outcome_verified_count"])
                if "outcome_verified_count" in row
                else 0
            ),
            "outcome_cost_per_verified_ai_usd": _optional_float(
                row.get("outcome_cost_per_verified_ai_usd")
            ),
            "outcome_cost_per_verified_usd": _optional_float(
                row.get("outcome_cost_per_verified_usd")
            ),
        }
    )


def mapping_to_paired_gate_summary(row: Mapping[str, object]) -> PairedPolicyGateSummary:
    """Validate and convert a `v_step3_policy_nfr_gate` row into `PairedPolicyGateSummary`."""
    status_raw = str(row.get("calibration_status") or "UNCALIBRATED")
    if status_raw not in _ALLOWED_CALIBRATION_STATUSES:
        raise ValueError(f"Invalid calibration_status {status_raw!r}")
    passes_gate = _optional_bool(row.get("passes_nfr_gate"))
    if passes_gate is None:
        raise ValueError("Required boolean column 'passes_nfr_gate' is NULL or missing.")
    return PairedPolicyGateSummary.model_validate(
        {
            "source_region": str(row.get("source_region") or "local"),
            "apphub_application_id": str(row["apphub_application_id"]),
            "rubric_id": str(row["rubric_id"]),
            "baseline_run_id": str(row["baseline_run_id"]),
            "candidate_run_id": str(row["candidate_run_id"]),
            "paired_traces": _strict_int(row, "paired_traces"),
            "baseline_total_traces": _strict_int(row, "baseline_total_traces"),
            "missing_or_unscored_candidates": _strict_int(row, "missing_or_unscored_candidates"),
            "baseline_passing_traces": _strict_int(row, "baseline_passing_traces"),
            "unamended_negative_flips": _strict_int(row, "unamended_negative_flips"),
            "unamended_nfr": _optional_float(row.get("unamended_nfr")),
            "passes_nfr_gate": passes_gate,
            "calibration_status": status_raw,
            "baseline_verified_outcomes": _optional_int(row.get("baseline_verified_outcomes")),
            "candidate_verified_outcomes": _optional_int(row.get("candidate_verified_outcomes")),
            "baseline_cpvo_usd": _optional_float(row.get("baseline_cpvo_usd")),
            "candidate_cpvo_usd": _optional_float(row.get("candidate_cpvo_usd")),
            "cpvo_delta_usd": _optional_float(row.get("cpvo_delta_usd")),
            "baseline_cpvo_status": str(row.get("baseline_cpvo_status") or "UNCALIBRATED"),
            "candidate_cpvo_status": str(row.get("candidate_cpvo_status") or "UNCALIBRATED"),
            "paired_cpvo_status": str(row.get("paired_cpvo_status") or "UNCALIBRATED"),
        }
    )
