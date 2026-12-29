"""Pure blind dual-human SME calibration logic (`M19-3`).

Holds sampling, text scrubbing, deterministic per-rater blinding, sealed-key construction and
integrity verification, dual-human agreement and Rogan-Gladen calibration decisions, and
idempotent BigQuery `MERGE` SQL text generation. All file, CSV, and HTML I/O lives in
`bq_eval.cli.sme_io`.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import zip_longest
from typing import Any

from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.contract.rubrics import (
    CANONICAL_RUBRICS,
    build_autorater_system_prompt,
)
from bq_eval.core.contract.sme import (
    BlindHumanLabelRow,
    DualHumanCalibrationReport,
    SmeImportReceipt,
    SmeRawReportSummary,
)
from bq_eval.core.engine.calibration import (
    AgreementGateVerdict,
    compute_binary_cutpoint_agreement,
    compute_confusion_matrix,
    compute_gwet_ac2,
    evaluate_calibration_agreement_gate,
    rogan_gladen_calibrate,
    stratum_specific_rogan_gladen_calibrate,
)
from bq_eval.core.engine.sme_discovery import (
    PanelRaterScores,
    assign_calibration_splits,
    build_stratum_confusion_inputs,
    check_panel_expiry,
    check_panel_provenance,
    compute_population_strata,
    optional_clean_str,
    parse_calibration_split,
    parse_hygiene_disposition,
    parse_strict_bool,
    parse_strict_ordinal_score,
    structural_discovery_key,
    validate_iso_date,
)
from bq_eval.core.engine.sme_discovery import (
    SelectedCalibrationTraces as SelectedCalibrationTraces,
)
from bq_eval.core.engine.sme_discovery import (
    select_calibration_traces as select_calibration_traces,
)
from bq_eval.core.engine.sme_discovery import (
    validate_bq_target_identifiers as validate_bq_target_identifiers,
)
from bq_eval.core.engine.sme_merge import (
    SmeMergeSqlInput as SmeMergeSqlInput,
)
from bq_eval.core.engine.sme_merge import (
    _sql_str as _sql_str,
)
from bq_eval.core.engine.sme_merge import (
    build_sme_labels_merge_sql as build_sme_labels_merge_sql,
)

_parse_strict_ordinal_score = parse_strict_ordinal_score
_parse_strict_bool = parse_strict_bool
_validate_iso_date = validate_iso_date
_optional_clean_str = optional_clean_str

HUMAN_RATER_ALLOW_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_.-]{2,63}$")
_SYNTHETIC_RATER_TOKEN_RE = re.compile(
    r"(?:^|[_.-])(?:llm|gemini|argon|flash|claude|gpt|synthetic|autorater|judge|bot|model|ai)(?:$|[_.-]|\d)",
    re.IGNORECASE,
)

BLIND_CSV_COLUMNS: tuple[str, ...] = (
    "case_index",
    "trace_id",
    "apphub_application_id",
    "rubric_id",
    "passing_score",
    "user_prompt",
    "retrieved_context",
    "final_response",
    "human_ordinal_score",
    "rater_notes",
)
_TRAP_CASE_SLUG_RE = re.compile(
    r"\bkyc-(?:case-redacted(?:-[a-z0-9-]+)?|(?:s2trap|clean|pobox|ocr|struct)[a-z0-9-]*)\b",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class SmeExportSpec:
    """Typed options for preparing a deterministic blind SME calibration pack."""

    rubric_id: str = "kyc_policy_compliance_4pt_v1"
    min_cases: int = 100
    max_cases: int | None = None
    handbook_text: str | None = None
    source_label: str = "traces"
    exported_date: str | None = None
    validation_expiry_date: str | None = None
    discovery_pack: bool = False
    dev_split_pct: int = 0


@dataclass(frozen=True)
class PreparedSmeExport:
    """In-memory blind SME export pack ready for CSV, HTML, and sealed-key serialization."""

    rubric_id: str
    rubric_title: str
    rubric_prompt: str
    passing_score: int
    eligible_cases: tuple[dict[str, Any], ...]
    rater_a_cases: tuple[dict[str, Any], ...]
    rater_b_cases: tuple[dict[str, Any], ...]
    sealed_payload: dict[str, Any]
    sealed_bytes: bytes
    sealed_key_sha256: str
    readme_markdown: str


@dataclass(frozen=True)
class SmeImportDecisionInput:
    """Typed inputs for the pure dual-human SME calibration decision."""

    rubric_id: str
    passing_score: int
    rater_a_id: str
    rater_b_id: str
    cases_map: Mapping[str, Mapping[str, Any]]
    scores_a: Mapping[str, int]
    scores_b: Mapping[str, int]
    min_cases: int = 100
    population_pass_rate: float | None = None
    population_sample_size: int | None = None
    risk_tier: str = "RL-1"
    population_strata: Mapping[str, Mapping[str, Mapping[str, int]]] | None = None
    validation_expiry_date: str | None = None
    sealed_validation_expiry_date: str | None = None
    evaluation_date: str | None = None
    pack_mode: str = "calibration"
    default_provenance: Mapping[str, str | None] | None = None
    selected_traces: SelectedCalibrationTraces | None = None


def validate_human_rater_id(rater_id: str) -> str:
    """Validate `rater_id` format and reject synthetic/LLM rater identifiers."""
    cleaned = rater_id.strip()
    if not HUMAN_RATER_ALLOW_RE.fullmatch(cleaned) or _SYNTHETIC_RATER_TOKEN_RE.search(cleaned):
        raise ValueError(
            f"Rater ID {rater_id!r} looks non-human/synthetic or invalid; blind human SME IDs required."
        )
    return cleaned


def _validate_strict_int_ordinal(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not (1 <= value <= 4):
        raise ValueError(f"{field_name} must be an integer in 1..4 (got {value!r}).")
    return value


def _group_and_validate_blind_rows(
    rows: Sequence[BlindHumanLabelRow],
) -> tuple[dict[str, list[BlindHumanLabelRow]], set[str]]:
    by_trace: dict[str, list[BlindHumanLabelRow]] = {}
    all_raters: set[str] = set()
    for row in rows:
        if not row.blind_to_judge:
            raise ValueError(
                f"Trace {row.trace_id!r} rater {row.rater_id!r} was not blind to judge."
            )
        clean_rater = validate_human_rater_id(row.rater_id)
        _validate_strict_int_ordinal(row.human_ordinal_score, "human_ordinal_score")
        _validate_strict_int_ordinal(row.judge_ordinal_score, "judge_ordinal_score")
        by_trace.setdefault(row.trace_id, []).append(row)
        all_raters.add(clean_rater.lower())
    return by_trace, all_raters


def validate_blind_dual_human_labels(
    rows: Sequence[BlindHumanLabelRow],
    *,
    min_cases: int = 100,
    min_raters_per_case: int = 2,
    passing_score: int = 3,
) -> DualHumanCalibrationReport:
    """Validate blind dual-human SME calibration panels (`N >= 100`, `>= 2` human raters/case)."""
    if min_cases < 1 or min_raters_per_case < 2:
        raise ValueError("min_cases must be >= 1 and min_raters_per_case must be >= 2.")

    by_trace, all_raters = _group_and_validate_blind_rows(rows)
    if len(by_trace) < min_cases:
        raise ValueError(
            f"Dual-human SME panel has {len(by_trace)} traces; required >= {min_cases}."
        )

    h_h_pairs: list[tuple[int, int]] = []
    h_llm_pairs: list[tuple[int, int]] = []
    counts = {"tp": 0, "fn": 0, "tn": 0, "fp": 0}

    for trace_id, trace_rows in sorted(by_trace.items()):
        raters = {r.rater_id.strip().lower() for r in trace_rows}
        if len(raters) != len(trace_rows):
            raise ValueError(
                f"Trace {trace_id!r} contains duplicate normalized rater IDs; "
                "distinct blind human raters are required (each rater may score a trace at most once)."
            )
        if len(raters) < min_raters_per_case:
            raise ValueError(
                f"Trace {trace_id!r} has only {len(raters)} distinct blind human raters "
                f"(required >= {min_raters_per_case})."
            )
        ordered = sorted(trace_rows, key=lambda r: r.rater_id.strip().lower())
        rater_a_row, rater_b_row = ordered[0], ordered[1]
        h_h_pairs.append((rater_a_row.human_ordinal_score, rater_b_row.human_ordinal_score))

        # Conservative lower-half consensus on ties keeps regulated MRM fail-closed.
        consensus_score = sorted(r.human_ordinal_score for r in ordered)[(len(ordered) - 1) // 2]
        judge_score = ordered[0].judge_ordinal_score
        h_llm_pairs.append((consensus_score, judge_score))

        cell = (
            ("tp" if judge_score >= passing_score else "fn")
            if consensus_score >= passing_score
            else ("fp" if judge_score >= passing_score else "tn")
        )
        counts[cell] += 1

    total = len(by_trace)
    consensus_scores = [a for a, _ in h_llm_pairs]
    judge_scores = [b for _, b in h_llm_pairs]
    return DualHumanCalibrationReport(
        trace_count=total,
        distinct_raters=len(all_raters),
        human_vs_human_ac2=compute_gwet_ac2([a for a, _ in h_h_pairs], [b for _, b in h_h_pairs]),
        human_vs_llm_ac2=compute_gwet_ac2(consensus_scores, judge_scores),
        confusion_matrix=ConfusionMatrix(**counts),
        human_pass_rate=(counts["tp"] + counts["fn"]) / total,
        judge_pass_rate=(counts["tp"] + counts["fp"]) / total,
        binary_cutpoint_agreement=compute_binary_cutpoint_agreement(
            consensus_scores,
            judge_scores,
            passing_score=passing_score,
        ),
    )


def _scrub_blind_text(text: str) -> str:
    return _TRAP_CASE_SLUG_RE.sub("kyc-case-redacted", text)


def _deterministic_order(items: Sequence[dict[str, Any]], seed_tag: str) -> list[dict[str, Any]]:
    return sorted(
        items,
        key=lambda c: hashlib.sha256(f"{seed_tag}:{c['trace_id']}".encode()).hexdigest(),
    )


_SEALED_PROVENANCE_KEYS: tuple[str, ...] = (
    "rubric_version",
    "judge_model_snapshot_id",
    "judge_prompt_sha256",
    "calibration_snapshot_id",
    "context_layer_sha256",
    "validation_expiry_date",
)


def _extract_sealed_provenance(row: Mapping[str, Any], tid: str) -> dict[str, str]:
    sealed: dict[str, str] = {}
    for key in _SEALED_PROVENANCE_KEYS:
        val = _optional_clean_str(row.get(key))
        if val is not None:
            if key == "validation_expiry_date":
                val = _validate_iso_date(val, field_name=f"trace {tid!r} {key}")
            sealed[key] = val
    return sealed


def _normalize_sme_candidate_row(
    row: Mapping[str, Any],
    required_text: tuple[str, str, str],
    spec: SmeExportSpec,
    *,
    passing_score: int,
    hygiene: str | None,
) -> dict[str, Any]:
    tid, prompt, resp = required_text
    raw_ctx = row.get("retrieved_context")
    ctx_text = raw_ctx.strip() if isinstance(raw_ctx, str) else ""
    case_row: dict[str, Any] = {
        "trace_id": tid,
        "apphub_application_id": _optional_clean_str(row.get("apphub_application_id"))
        or "unregistered_app",
        "rubric_id": spec.rubric_id,
        "passing_score": passing_score,
        "rule0_pass": _parse_strict_bool(row.get("rule0_pass", row.get("step1_pass", True))),
        "sampling_stratum": _optional_clean_str(row.get("sampling_stratum"))
        or "HEALTHY_POPULATION",
        "user_prompt": _scrub_blind_text(prompt),
        "retrieved_context": _scrub_blind_text(ctx_text),
        "final_response": _scrub_blind_text(resp),
        "judge_ordinal_score": _parse_strict_ordinal_score(
            row.get("judge_ordinal_score"), context=f"trace {tid!r} judge_ordinal_score"
        ),
        **_extract_sealed_provenance(row, tid),
    }
    if hygiene is not None:
        case_row["hygiene_disposition"] = hygiene
    split_val = parse_calibration_split(row.get("calibration_split"), context=f"trace {tid!r}")
    if split_val is not None:
        case_row["calibration_split"] = split_val
    if spec.discovery_pack:
        case_row["_discovery_bucket"] = structural_discovery_key(row)
    return case_row


def _stratified_round_robin(
    eligible: Sequence[dict[str, Any]], spec: SmeExportSpec
) -> list[dict[str, Any]]:
    by_bucket: dict[str, list[dict[str, Any]]] = {}
    bucket_field = "_discovery_bucket" if spec.discovery_pack else "sampling_stratum"
    for item in eligible:
        by_bucket.setdefault(str(item[bucket_field]), []).append(item)
    buckets = [
        _deterministic_order(by_bucket[k], f"sample:{spec.rubric_id}:{k}")
        for k in sorted(by_bucket)
    ]
    default_limit = 30 if spec.discovery_pack and spec.min_cases <= 30 else spec.min_cases
    limit = spec.max_cases if spec.max_cases is not None else default_limit
    if limit < spec.min_cases:
        raise ValueError("max_cases must be >= min_cases.")
    selected = [row for grp in zip_longest(*buckets) for row in grp if row is not None][:limit]
    for item in selected:
        item.pop("_discovery_bucket", None)
    return selected


def _select_eligible_sme_cases(
    raw_rows: Sequence[Mapping[str, Any]],
    spec: SmeExportSpec,
    *,
    passing_score: int,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, dict[str, int]]], dict[str, int]]:
    """Filter, scrub, and deterministically stratify eligible judged trace rows."""
    if spec.min_cases < 1:
        raise ValueError("min_cases must be >= 1.")
    seen_traces: set[str] = set()
    eligible: list[dict[str, Any]] = []
    hygiene_counts: dict[str, int] = {}
    for row in raw_rows:
        tid = _optional_clean_str(row.get("trace_id"))
        prompt = _optional_clean_str(row.get("user_prompt"))
        resp = _optional_clean_str(row.get("final_response"))
        if tid is None or row.get("judge_ordinal_score") is None or prompt is None or resp is None:
            continue
        if tid in seen_traces:
            raise ValueError(f"Duplicate trace_id {tid!r} inside {spec.source_label}")
        seen_traces.add(tid)
        hygiene = parse_hygiene_disposition(row.get("hygiene_disposition"), trace_id=tid)
        if hygiene is not None:
            hygiene_counts[hygiene] = hygiene_counts.get(hygiene, 0) + 1
            if hygiene == "QUARANTINE_HOPELESS":
                continue
        eligible.append(
            _normalize_sme_candidate_row(
                row, (tid, prompt, resp), spec, passing_score=passing_score, hygiene=hygiene
            )
        )
    if len(eligible) < spec.min_cases:
        raise ValueError(
            f"Need >= {spec.min_cases} judged traces with non-empty payloads; found {len(eligible)}."
        )
    population_strata = compute_population_strata(eligible, passing_score=passing_score)
    selected = _stratified_round_robin(eligible, spec)
    assign_calibration_splits(selected, rubric_id=spec.rubric_id, dev_split_pct=spec.dev_split_pct)
    return selected, population_strata, hygiene_counts


def prepare_blind_sme_export(
    raw_rows: Sequence[Mapping[str, Any]],
    spec: SmeExportSpec | None = None,
) -> PreparedSmeExport:
    """Build deterministic Rater A/B blind packs, sealed key bytes, and README text in memory.

    Takes decoded trace rows and an optional `SmeExportSpec`. Returns `PreparedSmeExport` with
    independently shuffled rater lists and SHA-256 sealed key payload. Raises `ValueError` on
    unknown rubric ID or invalid/insufficient traces.
    """
    cfg = spec or SmeExportSpec()
    rubric_id = cfg.rubric_id
    if rubric_id not in CANONICAL_RUBRICS:
        raise ValueError(f"Unknown canonical rubric_id {rubric_id!r}")
    rubric = CANONICAL_RUBRICS[rubric_id]
    rubric_prompt = build_autorater_system_prompt(rubric)
    if cfg.handbook_text is not None:
        cleaned_handbook = cfg.handbook_text.strip()
        if cleaned_handbook:
            rubric_prompt = f"{rubric_prompt}\n\n{cleaned_handbook}"

    eligible, population_strata, hygiene_counts = _select_eligible_sme_cases(
        raw_rows, cfg, passing_score=rubric.passing_score
    )
    rater_a_cases = tuple(_deterministic_order(eligible, f"{rubric_id}:rater_a"))
    rater_b_cases = tuple(_deterministic_order(eligible, f"{rubric_id}:rater_b"))

    exp_date_iso = (
        _validate_iso_date(cfg.exported_date, field_name="exported_date")
        if cfg.exported_date is not None
        else datetime.now(UTC).date().isoformat()
    )
    expiry_date_iso = (
        _validate_iso_date(cfg.validation_expiry_date, field_name="validation_expiry_date")
        if cfg.validation_expiry_date is not None
        else (date.fromisoformat(exp_date_iso) + timedelta(days=90)).isoformat()
    )
    sealed_cases: dict[str, dict[str, Any]] = {}
    for c in eligible:
        entry: dict[str, Any] = {
            "apphub_application_id": c["apphub_application_id"],
            "judge_ordinal_score": c["judge_ordinal_score"],
            "rule0_pass": bool(c["rule0_pass"]),
            "sampling_stratum": c["sampling_stratum"],
        }
        for key in (*_SEALED_PROVENANCE_KEYS, "hygiene_disposition", "calibration_split"):
            if key in c:
                entry[key] = c[key]
        sealed_cases[c["trace_id"]] = entry

    sealed_payload: dict[str, Any] = {
        "rubric_id": rubric_id,
        "passing_score": rubric.passing_score,
        "case_count": len(eligible),
        "exported_date": exp_date_iso,
        "validation_expiry_date": expiry_date_iso,
        "pack_mode": "discovery" if cfg.discovery_pack else "calibration",
        "population_strata": population_strata,
        "cases": sealed_cases,
    }
    if hygiene_counts:
        sealed_payload["hygiene_counts"] = dict(sorted(hygiene_counts.items()))
    sealed_bytes = (json.dumps(sealed_payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    sealed_sha = hashlib.sha256(sealed_bytes).hexdigest()
    mode_note = (
        "- **Mode:** `discovery` pack for open-coding (`rater_notes`) and rubric freeze only; cannot emit a `CALIBRATED` receipt.\n"
        if cfg.discovery_pack
        else ""
    )
    readme_markdown = (
        f"# Blind Dual-Human SME Calibration Pack (`{rubric_id}`)\n\n"
        f"{mode_note}"
        f"- **Cases:** `{len(eligible)}` traces (independently shuffled per rater; zero LLM judge verdicts included).\n"
        f"- **Rater A:** Open `rater_a_blind_workbench.html` in any browser (or edit `rater_a_blind_sheet.csv`), assign `1..4` to every trace, and click **Download Completed CSV**.\n"
        f"- **Rater B:** Open `rater_b_blind_workbench.html` independently without viewing Rater A's scores, assign `1..4` to every trace, and click **Download Completed CSV**.\n"
    )
    return PreparedSmeExport(
        rubric_id=rubric_id,
        rubric_title=rubric.title,
        rubric_prompt=rubric_prompt,
        passing_score=rubric.passing_score,
        eligible_cases=tuple(eligible),
        rater_a_cases=rater_a_cases,
        rater_b_cases=rater_b_cases,
        sealed_payload=sealed_payload,
        sealed_bytes=sealed_bytes,
        sealed_key_sha256=sealed_sha,
        readme_markdown=readme_markdown,
    )


def verify_sealed_key_bytes(
    raw_bytes: bytes,
    *,
    expected_sealed_key_sha256: str | None = None,
    manifest_sealed_key_sha256: str | None = None,
    source_label: str = "sealed_key",
) -> dict[str, Any]:
    """Verify SHA-256 integrity of raw sealed-key JSON bytes and return the decoded mapping.

    Raises `ValueError` if expected and manifest hashes disagree or if the payload hash does not
    match, or `json.JSONDecodeError` on malformed JSON.
    """
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    expected_sha = (
        expected_sealed_key_sha256.strip().lower() if expected_sealed_key_sha256 else None
    )
    if manifest_sealed_key_sha256 is not None:
        manifest_sha = manifest_sealed_key_sha256.strip().lower()
        if not manifest_sha:
            raise ValueError("export_manifest missing sealed_key_sha256.")
        if expected_sha is not None and expected_sha != manifest_sha:
            raise ValueError("expected_sealed_key_sha256 disagrees with export_manifest_path.")
        expected_sha = manifest_sha
    if expected_sha is not None and actual_sha != expected_sha:
        raise ValueError(
            f"Tampered sealed key {source_label}: expected SHA-256 {expected_sha}, got {actual_sha}."
        )
    parsed: dict[str, Any] = json.loads(raw_bytes.decode("utf-8"))
    return parsed


def _collect_gate_failure_reasons(gate: AgreementGateVerdict) -> list[str]:
    reasons: list[str] = []
    if gate.paired_count < gate.required_pairs:
        reasons.append(f"paired_count {gate.paired_count} < {gate.required_pairs}")
    if gate.n_pos < gate.required_ref_per_class:
        reasons.append(f"n_pos {gate.n_pos} < {gate.required_ref_per_class}")
    if gate.n_neg < gate.required_ref_per_class:
        reasons.append(f"n_neg {gate.n_neg} < {gate.required_ref_per_class}")
    if gate.judge_vs_sme_ac2 < gate.required_ac2:
        reasons.append(f"judge_vs_sme_ac2 {gate.judge_vs_sme_ac2:.4f} < {gate.required_ac2:.2f}")
    if gate.sme_vs_sme_ac2 is None:
        reasons.append("missing dual-human SME-vs-SME agreement scores")
    else:
        if gate.dual_pairs < gate.required_pairs:
            reasons.append(f"dual_pairs {gate.dual_pairs} < {gate.required_pairs}")
        if gate.sme_vs_sme_ac2 < gate.required_ac2:
            reasons.append(f"sme_vs_sme_ac2 {gate.sme_vs_sme_ac2:.4f} < {gate.required_ac2:.2f}")
    if gate.binary_cutpoint_agreement < 0.85:
        reasons.append(f"binary_cutpoint_agreement {gate.binary_cutpoint_agreement:.4f} < 0.85")
    return reasons


def _empty_eval_split_receipt(
    spec: SmeImportDecisionInput,
    selection: SelectedCalibrationTraces,
    raw_report: SmeRawReportSummary,
    r0_count: int,
) -> SmeImportReceipt:
    return SmeImportReceipt(
        rubric_id=spec.rubric_id,
        risk_tier=spec.risk_tier,
        passing_score=spec.passing_score,
        trace_count=raw_report.trace_count,
        rule0_passing_trace_count=r0_count,
        population_sample_size=spec.population_sample_size or r0_count,
        population_pass_rate=spec.population_pass_rate or 0.0,
        distinct_raters=raw_report.distinct_raters,
        human_vs_human_ac2=0.0,
        human_vs_llm_ac2=0.0,
        binary_cutpoint_agreement=0.0,
        passes_irr_gate=False,
        calibration_status="UNCALIBRATED",
        failure_reasons=selection.reasons,
        human_pass_rate=0.0,
        judge_pass_rate=0.0,
        confusion_matrix=ConfusionMatrix(tp=0, fn=0, tn=0, fp=0),
        raw_report=raw_report,
        judge_dev_trace_count=selection.dev_count,
        judge_test_trace_count=selection.test_count,
    )


def evaluate_blind_sme_import(spec: SmeImportDecisionInput) -> SmeImportReceipt:
    """Run dual-human IRR and Rogan-Gladen calibration over validated blind annotations.

    Takes `SmeImportDecisionInput` with verified sealed cases and both raters' completed ordinal
    scores; returns a typed `SmeImportReceipt` (emitting `UNCALIBRATED` with `failure_reasons`
    whenever the IRR gate or Rogan-Gladen preconditions fail). Raises `ValueError` on invalid
    rater IDs, score coverage mismatches, malformed sealed values, or zero `rule0_pass` traces.
    """
    clean_a = validate_human_rater_id(spec.rater_a_id)
    clean_b = validate_human_rater_id(spec.rater_b_id)
    if clean_a.lower() == clean_b.lower():
        raise ValueError("rater_a_id and rater_b_id must be two distinct human raters.")
    ordered_traces = sorted(spec.cases_map)
    sealed_ids = set(ordered_traces)
    for label, scores in (("Rater A", spec.scores_a), ("Rater B", spec.scores_b)):
        if set(scores) != sealed_ids:
            missing = sorted(sealed_ids - set(scores))[:5]
            extra = sorted(set(scores) - sealed_ids)[:5]
            raise ValueError(
                f"{label} CSV case mismatch vs sealed key (missing={missing}, extra={extra})."
            )
    judge_by_tid = {
        tid: _parse_strict_ordinal_score(
            spec.cases_map[tid]["judge_ordinal_score"],
            context=f"sealed {tid!r} judge_ordinal_score",
        )
        for tid in ordered_traces
    }
    label_rows = [
        BlindHumanLabelRow(
            trace_id=tid,
            rater_id=rater_id,
            human_ordinal_score=scores[tid],
            judge_ordinal_score=judge_by_tid[tid],
            blind_to_judge=True,
            passing_score=spec.passing_score,
        )
        for tid in ordered_traces
        for rater_id, scores in ((clean_a, spec.scores_a), (clean_b, spec.scores_b))
    ]
    report = validate_blind_dual_human_labels(
        label_rows,
        min_cases=spec.min_cases,
        min_raters_per_case=2,
        passing_score=spec.passing_score,
    )
    selection = spec.selected_traces or select_calibration_traces(
        ordered_traces, spec.cases_map, pack_mode=spec.pack_mode
    )
    r0_traces = list(selection.r0_traces)
    if not r0_traces:
        raise ValueError("Zero rule0_pass=True traces in sealed key; cannot calibrate.")
    eval_traces = list(selection.eligible_traces)
    dev_count, test_count = selection.dev_count, selection.test_count
    if not eval_traces and (dev_count or test_count):
        raw = SmeRawReportSummary(
            trace_count=report.trace_count,
            distinct_raters=report.distinct_raters,
            human_vs_human_ac2=report.human_vs_human_ac2,
            human_vs_llm_ac2=report.human_vs_llm_ac2,
            binary_cutpoint_agreement=report.binary_cutpoint_agreement,
            human_pass_rate=report.human_pass_rate,
            judge_pass_rate=report.judge_pass_rate,
        )
        return _empty_eval_split_receipt(spec, selection, raw, len(r0_traces))
    metric_traces = eval_traces or r0_traces
    consensus_scores = [min(spec.scores_a[tid], spec.scores_b[tid]) for tid in metric_traces]
    judge_scores = [judge_by_tid[tid] for tid in metric_traces]
    r0_cm = compute_confusion_matrix(
        [s >= spec.passing_score for s in consensus_scores],
        [s >= spec.passing_score for s in judge_scores],
    )
    gate = evaluate_calibration_agreement_gate(
        consensus_scores,
        judge_scores,
        passing_score=spec.passing_score,
        risk_tier=spec.risk_tier,
        rater_a_ordinal_scores=[spec.scores_a[tid] for tid in metric_traces],
        rater_b_ordinal_scores=[spec.scores_b[tid] for tid in metric_traces],
    )
    failure_reasons = [*selection.reasons, *_collect_gate_failure_reasons(gate)]
    apps = sorted(
        {
            _optional_clean_str(spec.cases_map[tid].get("apphub_application_id"))
            or "unregistered_app"
            for tid in metric_traces
        }
    )
    if len(apps) > 1:
        failure_reasons.append(
            f"multiple applications in panel ({', '.join(apps)}); calibrate one application per receipt"
        )
    eval_date = (
        date.fromisoformat(_validate_iso_date(spec.evaluation_date, field_name="evaluation_date"))
        if spec.evaluation_date is not None
        else datetime.now(UTC).date()
    )
    failure_reasons.extend(
        [
            *check_panel_provenance(
                metric_traces, spec.cases_map, default_provenance=spec.default_provenance
            ),
            *check_panel_expiry(
                metric_traces,
                spec.cases_map,
                evaluation_date=eval_date,
                expiries=(spec.sealed_validation_expiry_date, spec.validation_expiry_date),
            ),
        ]
    )
    app_pop = (
        spec.population_strata.get(apps[0])
        if len(apps) == 1 and spec.population_strata is not None
        else None
    )
    strata_inputs, pop_total, pop_rate, strata_reasons = build_stratum_confusion_inputs(
        metric_traces,
        spec.cases_map,
        PanelRaterScores(
            scores_a=spec.scores_a,
            scores_b=spec.scores_b,
            judge_by_tid=judge_by_tid,
            passing_score=spec.passing_score,
        ),
        app_population=app_pop,
    )
    failure_reasons.extend(strata_reasons)
    is_multi_stratum = (
        len(
            {
                _optional_clean_str(spec.cases_map[tid].get("sampling_stratum"))
                or "HEALTHY_POPULATION"
                for tid in metric_traces
            }
        )
        > 1
    )
    if is_multi_stratum and pop_rate is not None and pop_total is not None:
        obs_rate, obs_n = pop_rate, pop_total
    else:
        obs_rate = (
            spec.population_pass_rate
            if spec.population_pass_rate is not None
            else (pop_rate if pop_rate is not None else (r0_cm.tp + r0_cm.fp) / len(metric_traces))
        )
        obs_n = (
            spec.population_sample_size
            if spec.population_sample_size is not None
            else (pop_total if pop_total is not None else len(metric_traces))
        )
    cal_rate = ci_lo = ci_hi = None
    if gate.passes_irr_gate and not failure_reasons and eval_traces:
        try:
            cal = (
                stratum_specific_rogan_gladen_calibrate(strata_inputs, risk_tier=spec.risk_tier)
                if is_multi_stratum
                else rogan_gladen_calibrate(
                    observed_pass_rate=obs_rate,
                    sample_size=obs_n,
                    confusion=r0_cm,
                    risk_tier=spec.risk_tier,
                )
            )
            cal_rate, ci_lo, ci_hi = (
                round(cal.calibrated_pass_rate, 6),
                round(cal.ci_95_lower, 6),
                round(cal.ci_95_upper, 6),
            )
        except ValueError as exc:
            failure_reasons.append(str(exc))

    is_calibrated = gate.passes_irr_gate and not failure_reasons and cal_rate is not None
    return SmeImportReceipt(
        rubric_id=spec.rubric_id,
        risk_tier=spec.risk_tier,
        passing_score=spec.passing_score,
        trace_count=report.trace_count,
        rule0_passing_trace_count=len(r0_traces),
        population_sample_size=obs_n,
        population_pass_rate=round(obs_rate, 6),
        distinct_raters=report.distinct_raters,
        human_vs_human_ac2=round(
            gate.sme_vs_sme_ac2 if gate.sme_vs_sme_ac2 is not None else report.human_vs_human_ac2,
            6,
        ),
        human_vs_llm_ac2=round(gate.judge_vs_sme_ac2, 6),
        binary_cutpoint_agreement=round(gate.binary_cutpoint_agreement, 6),
        passes_irr_gate=is_calibrated,
        calibration_status="CALIBRATED" if is_calibrated else "UNCALIBRATED",
        failure_reasons=tuple(failure_reasons),
        human_pass_rate=round((r0_cm.tp + r0_cm.fn) / len(metric_traces), 6),
        judge_pass_rate=round((r0_cm.tp + r0_cm.fp) / len(metric_traces), 6),
        calibrated_pass_rate=cal_rate if is_calibrated else None,
        calibrated_ci_95_lower=ci_lo if is_calibrated else None,
        calibrated_ci_95_upper=ci_hi if is_calibrated else None,
        confusion_matrix=r0_cm,
        raw_report=SmeRawReportSummary(
            trace_count=report.trace_count,
            distinct_raters=report.distinct_raters,
            human_vs_human_ac2=report.human_vs_human_ac2,
            human_vs_llm_ac2=report.human_vs_llm_ac2,
            binary_cutpoint_agreement=report.binary_cutpoint_agreement,
            human_pass_rate=report.human_pass_rate,
            judge_pass_rate=report.judge_pass_rate,
        ),
        judge_dev_trace_count=dev_count if (dev_count or test_count) else None,
        judge_test_trace_count=test_count if (dev_count or test_count) else None,
    )
