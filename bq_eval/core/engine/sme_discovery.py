"""Pure helpers for M19-D discovery-pack stratification, pre-SME hygiene, and dev/test splits.

Kept free of file/CSV I/O so `bq_eval.core.engine` stays pure and `sme_kit.py` stays concise.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.engine.calibration import MIN_CALIBRATED_REF_PER_CLASS, compute_confusion_matrix

_IDENT_RE = re.compile(r"^[a-zA-Z0-9_-]{2,64}$")
_STRICT_SCORE_STR_RE = re.compile(r"^[1-4]$")


def validate_bq_target_identifiers(project_id: str, dataset_id: str) -> tuple[str, str]:
    """Validate and return stripped BigQuery `(project_id, dataset_id)` identifiers.

    Raises `ValueError` if either identifier does not match `^[a-zA-Z0-9_-]{2,64}$`.
    """
    clean_project = project_id.strip()
    clean_dataset = dataset_id.strip()
    if not _IDENT_RE.fullmatch(clean_project) or not _IDENT_RE.fullmatch(clean_dataset):
        raise ValueError("Invalid project_id or dataset_id.")
    return clean_project, clean_dataset


def parse_strict_ordinal_score(raw: object, *, context: str) -> int:
    """Parse an integer or digit string in `1..4`, rejecting booleans and other values."""
    if isinstance(raw, bool):
        raise ValueError(f"Boolean score rejected for {context}: {raw!r}")
    if isinstance(raw, int):
        if 1 <= raw <= 4:
            return raw
        raise ValueError(f"Ordinal score out of 1..4 range for {context}: {raw!r}")
    if isinstance(raw, str):
        cleaned = raw.strip()
        if _STRICT_SCORE_STR_RE.fullmatch(cleaned):
            return int(cleaned)
    raise ValueError(f"Invalid non-integer ordinal score for {context}: {raw!r}")


def parse_strict_bool(raw: object, *, default: bool = True) -> bool:
    """Parse a boolean or `'true'`/`'false'` string, returning `default` for `None`."""
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, str):
        low = raw.strip().lower()
        if low == "true":
            return True
        if low == "false":
            return False
    raise ValueError(f"Invalid boolean flag {raw!r}; expected bool or 'true'/'false'.")


def validate_iso_date(raw: str, *, field_name: str) -> str:
    """Validate and normalize an ISO `YYYY-MM-DD` date string."""
    cleaned = raw.strip()
    try:
        return date.fromisoformat(cleaned).isoformat()
    except ValueError as exc:
        raise ValueError(f"{field_name} must be an ISO YYYY-MM-DD date (got {raw!r}).") from exc


def optional_clean_str(raw: object) -> str | None:
    """Return stripped non-empty text only when `raw` is a `str` (rejecting JSON `null`/non-strings)."""
    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    return cleaned or None


HYGIENE_DISPOSITIONS: frozenset[str] = frozenset(
    {"CLEAN", "AUTO_FIX", "HITL_REWRITE", "QUARANTINE_HOPELESS"}
)
VALID_CALIBRATION_SPLITS: frozenset[str] = frozenset({"JUDGE_DEV", "JUDGE_TEST"})
PROVENANCE_CHECK_KEYS: tuple[str, ...] = (
    "rubric_version",
    "judge_model_snapshot_id",
    "judge_prompt_sha256",
    "calibration_snapshot_id",
    "context_layer_sha256",
)


def parse_hygiene_disposition(raw: object, *, trace_id: str) -> str | None:
    """Validate optional Guestrin pre-SME hygiene disposition tag."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ValueError(f"trace {trace_id!r} hygiene_disposition must be a string (got {raw!r}).")
    cleaned = raw.strip().upper()
    if not cleaned:
        return None
    if cleaned not in HYGIENE_DISPOSITIONS:
        raise ValueError(
            f"trace {trace_id!r} invalid hygiene_disposition {raw!r}; "
            f"expected one of {sorted(HYGIENE_DISPOSITIONS)}."
        )
    return cleaned


def parse_calibration_split(raw: object, *, context: str) -> str | None:
    """Validate optional offline `JUDGE_DEV | JUDGE_TEST` split label."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ValueError(f"{context} calibration_split must be a string (got {raw!r}).")
    cleaned = raw.strip().upper()
    if not cleaned:
        return None
    if cleaned not in VALID_CALIBRATION_SPLITS:
        raise ValueError(
            f"{context} invalid calibration_split {raw!r}; "
            f"expected one of {sorted(VALID_CALIBRATION_SPLITS)}."
        )
    return cleaned


def _count_bucket(raw: object, *, bounds: tuple[int, ...]) -> str:
    if isinstance(raw, bool) or raw is None:
        return "0"
    if isinstance(raw, int):
        val = raw
    elif isinstance(raw, str) and raw.strip().isdigit():
        val = int(raw.strip())
    else:
        return "0"
    for hi in bounds:
        if val <= hi:
            return f"<={hi}"
    return f">{bounds[-1]}"


def structural_discovery_key(row: Mapping[str, Any]) -> str:
    """Return structural discovery stratum over `(turn_count, tool_step_count, tail_root_cause, write_flag)`."""
    turns = _count_bucket(row.get("turn_count"), bounds=(1, 3, 6))
    tools = _count_bucket(row.get("tool_step_count", row.get("tool_call_count")), bounds=(0, 2, 5))
    raw_cause = row.get("tail_root_cause")
    cause = (
        raw_cause.strip().upper() if isinstance(raw_cause, str) and raw_cause.strip() else "NONE"
    )
    raw_write = row.get("write_flag", row.get("writes_state", False))
    write_flag = (
        raw_write
        if isinstance(raw_write, bool)
        else (isinstance(raw_write, str) and raw_write.strip().lower() == "true")
    )
    return f"turns:{turns}|tools:{tools}|cause:{cause}|write:{int(write_flag)}"


def assign_calibration_splits(
    cases: Sequence[dict[str, Any]],
    *,
    rubric_id: str,
    dev_split_pct: int,
) -> None:
    """Assign deterministic `JUDGE_DEV` / `JUDGE_TEST` split labels in place when `dev_split_pct > 0`."""
    if (
        isinstance(dev_split_pct, bool)
        or not isinstance(dev_split_pct, int)
        or not (0 <= dev_split_pct <= 80)
    ):
        raise ValueError("dev_split_pct must be an integer between 0 and 80 (not bool).")
    if dev_split_pct == 0:
        return
    by_stratum: dict[str, list[dict[str, Any]]] = {}
    for case in cases:
        if optional_clean_str(case.get("calibration_split")) is not None:
            continue
        by_stratum.setdefault(str(case["sampling_stratum"]), []).append(case)
    for stratum, items in sorted(by_stratum.items()):
        ordered = sorted(
            items,
            key=lambda c: hashlib.sha256(
                f"split:{rubric_id}:{stratum}:{c['trace_id']}".encode()
            ).hexdigest(),
        )
        n_dev = (len(ordered) * dev_split_pct) // 100
        if n_dev >= len(ordered) and ordered:
            n_dev = len(ordered) - 1
        for idx, item in enumerate(ordered):
            item["calibration_split"] = "JUDGE_DEV" if idx < n_dev else "JUDGE_TEST"


def compute_population_strata(
    eligible: Sequence[Mapping[str, Any]],
    *,
    passing_score: int,
) -> dict[str, dict[str, dict[str, int]]]:
    """Summarize pre-sampling `rule0_pass=True` population counts and judge passes per `(app, stratum)`."""
    summary: dict[str, dict[str, dict[str, int]]] = {}
    for item in eligible:
        if not parse_strict_bool(item.get("rule0_pass", True)):
            continue
        app_id = str(item["apphub_application_id"])
        stratum = str(item["sampling_stratum"])
        bucket = summary.setdefault(app_id, {}).setdefault(
            stratum, {"count": 0, "judge_pass_count": 0}
        )
        bucket["count"] += 1
        if int(item["judge_ordinal_score"]) >= passing_score:
            bucket["judge_pass_count"] += 1
    return summary


def resolve_eval_split_traces(
    r0_traces: Sequence[str],
    cases_map: Mapping[str, Mapping[str, Any]],
) -> tuple[list[str], int, int, list[str]]:
    """Isolate `JUDGE_TEST` traces when `calibration_split` tags are present."""
    dev_traces: list[str] = []
    test_traces: list[str] = []
    untagged: list[str] = []
    for tid in r0_traces:
        split = parse_calibration_split(
            cases_map[tid].get("calibration_split"), context=f"sealed {tid!r}"
        )
        if split == "JUDGE_DEV":
            dev_traces.append(tid)
        elif split == "JUDGE_TEST":
            test_traces.append(tid)
        else:
            untagged.append(tid)
    if not dev_traces and not test_traces:
        return list(r0_traces), 0, 0, []
    reasons: list[str] = []
    if untagged:
        reasons.append(f"mixed calibration_split tagging ({len(untagged)} trace(s) missing split)")
    if not test_traces:
        reasons.append("zero JUDGE_TEST traces available after excluding JUDGE_DEV")
    return test_traces, len(dev_traces), len(test_traces), reasons


@dataclass(frozen=True)
class SelectedCalibrationTraces:
    """Single-source trace selection shared by SME report scoring and `MERGE` SQL generation."""

    r0_traces: tuple[str, ...]
    eligible_traces: tuple[str, ...]
    sql_traces: tuple[str, ...]
    dev_count: int
    test_count: int
    reasons: tuple[str, ...]


def select_calibration_traces(
    ordered_traces: Sequence[str],
    cases_map: Mapping[str, Mapping[str, Any]],
    *,
    pack_mode: str = "calibration",
) -> SelectedCalibrationTraces:
    """Select calibration trace IDs once for report and SQL paths.

    Populates `eligible_traces` with `rule0_pass=True` non-tuning IDs. Populates `sql_traces` with
    those same IDs plus non-tuning `rule0_pass=False` audit rows (filtered out by calibration
    views), or `()` whenever `pack_mode != 'calibration'` or split tagging is mixed/empty.
    """
    r0_traces = tuple(
        tid
        for tid in ordered_traces
        if parse_strict_bool(cases_map[tid].get("rule0_pass", True), default=True)
    )
    eval_traces, dev_count, test_count, split_reasons = resolve_eval_split_traces(
        r0_traces, cases_map
    )
    reasons = list(split_reasons)
    if pack_mode != "calibration":
        reasons.append(
            f"pack_mode={pack_mode!r} is for open-coding/rubric freeze only; cannot calibrate"
        )
    if reasons:
        sql_traces: tuple[str, ...] = ()
    else:
        r0_set = set(r0_traces)
        eval_set = set(eval_traces)
        has_split = (dev_count + test_count) > 0
        kept_sql: list[str] = []
        for tid in ordered_traces:
            if tid in eval_set:
                kept_sql.append(tid)
                continue
            if tid in r0_set:
                continue
            # Preserve rule0_pass=False audit rows (excluded by calibration views) unless tuning.
            split = parse_calibration_split(
                cases_map[tid].get("calibration_split"), context=f"sealed {tid!r}"
            )
            if split == "JUDGE_DEV":
                continue
            if not has_split or split == "JUDGE_TEST":
                kept_sql.append(tid)
        sql_traces = tuple(kept_sql)
    return SelectedCalibrationTraces(
        r0_traces=r0_traces,
        eligible_traces=tuple(eval_traces),
        sql_traces=sql_traces,
        dev_count=dev_count,
        test_count=test_count,
        reasons=tuple(reasons),
    )


@dataclass(frozen=True)
class PanelRaterScores:
    """Paired blind human and judge ordinal scores for stratified confusion evaluation."""

    scores_a: Mapping[str, int]
    scores_b: Mapping[str, int]
    judge_by_tid: Mapping[str, int]
    passing_score: int


def _check_provenance_key(
    key: str,
    eval_traces: Sequence[str],
    cases_map: Mapping[str, Mapping[str, Any]],
    default_val: str | None,
) -> str | None:
    vals: set[str] = set()
    null_count = 0
    for tid in eval_traces:
        cleaned = optional_clean_str(cases_map[tid].get(key))
        if cleaned is not None:
            vals.add(cleaned)
        else:
            null_count += 1
    if len(vals) > 1:
        return f"mixed {key} values in panel ({', '.join(sorted(vals)[:3])})"
    if len(vals) == 1 and null_count > 0:
        return f"mixed {key} presence ({null_count} trace(s) missing)"
    if len(vals) == 1:
        only_val = next(iter(vals))
        clean_def = optional_clean_str(default_val)
        if clean_def is not None and clean_def != only_val:
            return f"mixed {key}: override {clean_def!r} differs from sealed {only_val!r}"
    return None


def check_panel_provenance(
    eval_traces: Sequence[str],
    cases_map: Mapping[str, Mapping[str, Any]],
    *,
    default_provenance: Mapping[str, str | None] | None = None,
) -> list[str]:
    """Enforce uniform provenance keys across an evaluation panel before emitting `CALIBRATED`."""
    defaults = default_provenance or {}
    reasons: list[str] = []
    for key in PROVENANCE_CHECK_KEYS:
        err = _check_provenance_key(key, eval_traces, cases_map, defaults.get(key))
        if err is not None:
            reasons.append(err)
    return reasons


def check_panel_expiry(
    eval_traces: Sequence[str],
    cases_map: Mapping[str, Mapping[str, Any]],
    *,
    evaluation_date: date,
    expiries: tuple[str | None, str | None] = (None, None),
) -> list[str]:
    """Fail closed when the earliest sealed, override, or per-case expiry precedes `evaluation_date`."""
    candidates: list[date] = [
        date.fromisoformat(raw.strip()) for raw in expiries if raw is not None and raw.strip()
    ]
    for tid in eval_traces:
        raw_case_exp = optional_clean_str(cases_map[tid].get("validation_expiry_date"))
        if raw_case_exp is not None:
            candidates.append(date.fromisoformat(raw_case_exp))
    earliest = min(candidates) if candidates else None
    if earliest is not None and earliest < evaluation_date:
        return [
            f"validation_expiry_date expired (earliest {earliest.isoformat()} < {evaluation_date.isoformat()})"
        ]
    return []


def _summarize_app_population(
    sampled: Mapping[str, Sequence[str]],
    app_population: Mapping[str, Mapping[str, int]] | None,
) -> tuple[int | None, float | None, list[str]]:
    if not app_population:
        return None, None, []
    non_empty = {
        st: (int(meta["count"]), int(meta["judge_pass_count"]))
        for st, meta in app_population.items()
        if int(meta.get("count", 0)) > 0
    }
    if not non_empty:
        return None, None, []
    pop_total = sum(cnt for cnt, _ in non_empty.values())
    pop_rate = sum(ok for _, ok in non_empty.values()) / pop_total
    reasons = [
        f"unrepresented population stratum {st!r}" for st in sorted(non_empty) if st not in sampled
    ]
    return pop_total, pop_rate, reasons


def _stratum_confusion_entry(
    stratum: str,
    tids: Sequence[str],
    scores: PanelRaterScores,
    app_population: Mapping[str, Mapping[str, int]] | None,
) -> tuple[tuple[int, int, int, ConfusionMatrix] | None, list[str]]:
    cm_h = compute_confusion_matrix(
        [min(scores.scores_a[t], scores.scores_b[t]) >= scores.passing_score for t in tids],
        [scores.judge_by_tid[t] >= scores.passing_score for t in tids],
    )
    reasons: list[str] = []
    n_pos_h, n_neg_h = cm_h.tp + cm_h.fn, cm_h.tn + cm_h.fp
    if n_pos_h < MIN_CALIBRATED_REF_PER_CLASS or n_neg_h < MIN_CALIBRATED_REF_PER_CLASS:
        reasons.append(
            f"stratum {stratum!r} class floor unmet (n_pos={n_pos_h}, n_neg={n_neg_h}, "
            f"required >= {MIN_CALIBRATED_REF_PER_CLASS})"
        )
    if app_population is None:
        return None, reasons
    meta = app_population.get(stratum)
    if meta is None or int(meta.get("count", 0)) < len(tids):
        reasons.append(f"missing or invalid population weight for stratum {stratum!r}")
        return None, reasons
    cnt_h, ok_h = int(meta["count"]), int(meta["judge_pass_count"])
    if not (0 <= ok_h <= cnt_h):
        reasons.append(f"invalid judge_pass_count for stratum {stratum!r}")
        return None, reasons
    return (cnt_h, cnt_h, ok_h, cm_h), reasons


def build_stratum_confusion_inputs(
    eval_traces: Sequence[str],
    cases_map: Mapping[str, Mapping[str, Any]],
    scores: PanelRaterScores,
    *,
    app_population: Mapping[str, Mapping[str, int]] | None,
) -> tuple[list[tuple[int, int, int, ConfusionMatrix]], int | None, float | None, list[str]]:
    """Build per-stratum Rogan-Gladen inputs and population totals; collect class/weight errors."""
    sampled: dict[str, list[str]] = {}
    for tid in eval_traces:
        st = optional_clean_str(cases_map[tid].get("sampling_stratum")) or "HEALTHY_POPULATION"
        sampled.setdefault(st, []).append(tid)
    pop_total, pop_rate, reasons = _summarize_app_population(sampled, app_population)
    strata_inputs: list[tuple[int, int, int, ConfusionMatrix]] = []
    if len(sampled) <= 1:
        return strata_inputs, pop_total, pop_rate, reasons
    if not app_population:
        reasons.append("missing per-stratum population weights for multi-stratum panel")
    for st in sorted(sampled):
        entry, st_reasons = _stratum_confusion_entry(st, sampled[st], scores, app_population)
        reasons.extend(st_reasons)
        if entry is not None:
            strata_inputs.append(entry)
    return strata_inputs, pop_total, pop_rate, reasons
