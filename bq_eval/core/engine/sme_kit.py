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
    seed_rubric_prompt_sha256,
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
)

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
_IDENT_RE = re.compile(r"^[a-zA-Z0-9_-]{2,64}$")
_STRICT_SCORE_STR_RE = re.compile(r"^[1-4]$")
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


@dataclass(frozen=True)
class SmeMergeSqlInput:
    """Typed inputs for building an idempotent BigQuery `MERGE` into `sme_labels`."""

    project_id: str
    dataset_id: str
    rubric_id: str
    passing_score: int
    rater_a_id: str
    rater_b_id: str
    cases_map: Mapping[str, Mapping[str, Any]]
    scores_a: Mapping[str, int]
    scores_b: Mapping[str, int]
    ordered_traces: Sequence[str]
    rubric_version: str = "1.0"
    judge_model_snapshot_id: str | None = None
    judge_prompt_sha256: str | None = None
    calibration_snapshot_id: str | None = None
    context_layer_sha256: str | None = None
    validation_expiry_date: str | None = None
    sealed_validation_expiry_date: str | None = None


def validate_human_rater_id(rater_id: str) -> str:
    """Validate `rater_id` format and reject synthetic/LLM rater identifiers."""
    cleaned = rater_id.strip()
    if not HUMAN_RATER_ALLOW_RE.fullmatch(cleaned) or _SYNTHETIC_RATER_TOKEN_RE.search(cleaned):
        raise ValueError(
            f"Rater ID {rater_id!r} looks non-human/synthetic or invalid; blind human SME IDs required."
        )
    return cleaned


def validate_bq_target_identifiers(project_id: str, dataset_id: str) -> tuple[str, str]:
    """Validate and return stripped BigQuery `(project_id, dataset_id)` identifiers.

    Raises `ValueError` if either identifier does not match `^[a-zA-Z0-9_-]{2,64}$`.
    """
    clean_project = project_id.strip()
    clean_dataset = dataset_id.strip()
    if not _IDENT_RE.fullmatch(clean_project) or not _IDENT_RE.fullmatch(clean_dataset):
        raise ValueError("Invalid project_id or dataset_id.")
    return clean_project, clean_dataset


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


def _parse_strict_ordinal_score(raw: object, *, context: str) -> int:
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


def _parse_strict_bool(raw: object, *, default: bool = True) -> bool:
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


def _validate_iso_date(raw: str, *, field_name: str) -> str:
    cleaned = raw.strip()
    try:
        return date.fromisoformat(cleaned).isoformat()
    except ValueError as exc:
        raise ValueError(f"{field_name} must be an ISO YYYY-MM-DD date (got {raw!r}).") from exc


def _optional_clean_str(raw: object) -> str | None:
    if raw is None:
        return None
    cleaned = str(raw).strip()
    return cleaned or None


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


def _select_eligible_sme_cases(
    raw_rows: Sequence[Mapping[str, Any]],
    spec: SmeExportSpec,
    *,
    passing_score: int,
) -> list[dict[str, Any]]:
    """Filter, scrub, and deterministically stratify eligible judged trace rows.

    Takes decoded JSONL trace mappings, `SmeExportSpec`, and `passing_score`; returns the selected
    scrubbed case dictionaries in stratified round-robin order. Raises `ValueError` on invalid
    bounds, duplicate `trace_id`, malformed score/boolean fields, or insufficient eligible traces.
    """
    if spec.min_cases < 1:
        raise ValueError("min_cases must be >= 1.")
    seen_traces: set[str] = set()
    eligible: list[dict[str, Any]] = []
    for row in raw_rows:
        tid = str(row.get("trace_id", "")).strip()
        j_score = row.get("judge_ordinal_score")
        prompt = str(row.get("user_prompt", "")).strip()
        resp = str(row.get("final_response", "")).strip()
        if not tid or j_score is None or not prompt or not resp:
            continue
        if tid in seen_traces:
            raise ValueError(f"Duplicate trace_id {tid!r} inside {spec.source_label}")
        score_int = _parse_strict_ordinal_score(
            j_score, context=f"trace {tid!r} judge_ordinal_score"
        )
        raw_r0 = row.get("rule0_pass", row.get("step1_pass", True))
        r0_bool = _parse_strict_bool(raw_r0, default=True)
        seen_traces.add(tid)
        case_row: dict[str, Any] = {
            "trace_id": tid,
            "apphub_application_id": str(row.get("apphub_application_id") or "unregistered_app"),
            "rubric_id": spec.rubric_id,
            "passing_score": passing_score,
            "rule0_pass": r0_bool,
            "sampling_stratum": str(row.get("sampling_stratum") or "HEALTHY_POPULATION"),
            "user_prompt": _scrub_blind_text(prompt),
            "retrieved_context": _scrub_blind_text(str(row.get("retrieved_context", "")).strip()),
            "final_response": _scrub_blind_text(resp),
            "judge_ordinal_score": score_int,
            **_extract_sealed_provenance(row, tid),
        }
        eligible.append(case_row)
    if len(eligible) < spec.min_cases:
        raise ValueError(
            f"Need >= {spec.min_cases} judged traces with non-empty payloads; found {len(eligible)}."
        )
    by_stratum: dict[str, list[dict[str, Any]]] = {}
    for item in eligible:
        by_stratum.setdefault(str(item["sampling_stratum"]), []).append(item)
    buckets = [
        _deterministic_order(by_stratum[k], f"sample:{spec.rubric_id}:{k}")
        for k in sorted(by_stratum)
    ]
    limit = spec.max_cases if spec.max_cases is not None else spec.min_cases
    if limit < spec.min_cases:
        raise ValueError("max_cases must be >= min_cases.")
    return [row for grp in zip_longest(*buckets) for row in grp if row is not None][:limit]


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

    eligible = _select_eligible_sme_cases(raw_rows, cfg, passing_score=rubric.passing_score)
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
        for key in _SEALED_PROVENANCE_KEYS:
            if key in c:
                entry[key] = c[key]
        sealed_cases[c["trace_id"]] = entry

    sealed_payload: dict[str, Any] = {
        "rubric_id": rubric_id,
        "passing_score": rubric.passing_score,
        "case_count": len(eligible),
        "exported_date": exp_date_iso,
        "validation_expiry_date": expiry_date_iso,
        "cases": sealed_cases,
    }
    sealed_bytes = (json.dumps(sealed_payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    sealed_sha = hashlib.sha256(sealed_bytes).hexdigest()
    readme_markdown = (
        f"# Blind Dual-Human SME Calibration Pack (`{rubric_id}`)\n\n"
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


def _sql_str(value: str) -> str:
    escaped = (
        value.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\r\n", "\\n")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )
    return f"'{escaped}'"


def build_sme_labels_merge_sql(spec: SmeMergeSqlInput) -> str:
    """Build an idempotent BigQuery `MERGE INTO <project>.<dataset>.sme_labels` statement.

    Takes `SmeMergeSqlInput` with validated target identifiers, sealed case metadata, and completed
    rater scores; returns the complete SQL statement string. Raises `ValueError` on invalid
    identifiers or malformed judge ordinal/boolean fields.
    """
    project_id, dataset_id = validate_bq_target_identifiers(spec.project_id, spec.dataset_id)
    rubric = CANONICAL_RUBRICS.get(spec.rubric_id)
    default_model_snap = _optional_clean_str(spec.judge_model_snapshot_id) or (
        rubric.judge_model if rubric is not None else "gemini-3.8-flash"
    )
    seeded_prompt_sha = seed_rubric_prompt_sha256(spec.rubric_id)
    default_prompt_sha = (
        _optional_clean_str(spec.judge_prompt_sha256)
        or seeded_prompt_sha
        or (
            hashlib.sha256(build_autorater_system_prompt(rubric).encode("utf-8")).hexdigest()
            if rubric is not None
            else hashlib.sha256(f"{spec.rubric_id}:{spec.rubric_version}".encode()).hexdigest()
        )
    )
    default_cal_snap = (
        _optional_clean_str(spec.calibration_snapshot_id)
        or hashlib.sha256(
            f"{spec.rubric_id}:{spec.rubric_version}:{default_model_snap}:{default_prompt_sha}".encode()
        ).hexdigest()[:32]
    )
    default_ctx_sha = _optional_clean_str(spec.context_layer_sha256)
    raw_default_expiry = _optional_clean_str(spec.validation_expiry_date) or _optional_clean_str(
        spec.sealed_validation_expiry_date
    )
    default_expiry_iso = (
        _validate_iso_date(raw_default_expiry, field_name="validation_expiry_date")
        if raw_default_expiry is not None
        else (datetime.now(UTC).date() + timedelta(days=90)).isoformat()
    )
    selects: list[str] = []
    combined_rater = f"{spec.rater_a_id}:{spec.rater_b_id}"
    for tid in spec.ordered_traces:
        meta = spec.cases_map[tid]
        app_id = str(meta["apphub_application_id"])
        j_sc = _parse_strict_ordinal_score(
            meta["judge_ordinal_score"], context=f"sealed {tid!r} judge_ordinal_score"
        )
        r0_sql = (
            "TRUE" if _parse_strict_bool(meta.get("rule0_pass", True), default=True) else "FALSE"
        )
        stratum = str(meta.get("sampling_stratum") or "HEALTHY_POPULATION")
        rub_ver = _optional_clean_str(meta.get("rubric_version")) or spec.rubric_version
        model_snap = _optional_clean_str(meta.get("judge_model_snapshot_id")) or default_model_snap
        prompt_sha = _optional_clean_str(meta.get("judge_prompt_sha256")) or default_prompt_sha
        cal_snap = _optional_clean_str(meta.get("calibration_snapshot_id")) or default_cal_snap
        ctx_sha = _optional_clean_str(meta.get("context_layer_sha256")) or default_ctx_sha
        ctx_sql = _sql_str(ctx_sha) if ctx_sha is not None else "CAST(NULL AS STRING)"
        raw_case_exp = _optional_clean_str(meta.get("validation_expiry_date"))
        case_expiry_iso = (
            _validate_iso_date(raw_case_exp, field_name=f"sealed {tid!r} validation_expiry_date")
            if raw_case_exp is not None
            else default_expiry_iso
        )
        expiry_sql = f"DATE {_sql_str(case_expiry_iso)}"
        j_pass = "TRUE" if j_sc >= spec.passing_score else "FALSE"
        sc_a = spec.scores_a[tid]
        sc_b = spec.scores_b[tid]
        consensus = min(sc_a, sc_b)
        h_pass = "TRUE" if consensus >= spec.passing_score else "FALSE"
        label_id = f"sme_{spec.rubric_id}_{tid}"
        selects.append(
            f"SELECT {_sql_str(label_id)} AS label_id, {_sql_str(tid)} AS trace_id, "
            f"{_sql_str(app_id)} AS apphub_application_id, {_sql_str(spec.rubric_id)} AS rubric_id, "
            f"{_sql_str(rub_ver)} AS rubric_version, {_sql_str(stratum)} AS sampling_stratum, "
            f"{r0_sql} AS rule0_pass, {consensus} AS human_ordinal_score, {h_pass} AS human_pass, "
            f"{j_sc} AS judge_ordinal_score, {j_pass} AS judge_pass, "
            f"{_sql_str(combined_rater)} AS rater_id, {_sql_str(spec.rater_a_id)} AS rater_a_id, "
            f"{_sql_str(spec.rater_b_id)} AS rater_b_id, {sc_a} AS rater_a_score, {sc_b} AS rater_b_score, "
            f"{_sql_str(model_snap)} AS judge_model_snapshot_id, {_sql_str(prompt_sha)} AS judge_prompt_sha256, "
            f"{_sql_str(cal_snap)} AS calibration_snapshot_id, {ctx_sql} AS context_layer_sha256, "
            f"{expiry_sql} AS validation_expiry_date"
        )
    union_sql = "\n  UNION ALL\n  ".join(selects)
    return (
        f"MERGE INTO `{project_id}.{dataset_id}.sme_labels` AS target\n"  # noqa: S608
        f"USING (\n  {union_sql}\n) AS src\n"
        f"ON target.label_id = src.label_id\n"
        f"WHEN MATCHED THEN\n"
        f"  UPDATE SET\n"
        f"    apphub_application_id = src.apphub_application_id,\n"
        f"    rubric_version = src.rubric_version,\n"
        f"    sampling_stratum = src.sampling_stratum,\n"
        f"    rule0_pass = src.rule0_pass,\n"
        f"    human_ordinal_score = src.human_ordinal_score,\n"
        f"    human_pass = src.human_pass,\n"
        f"    judge_ordinal_score = src.judge_ordinal_score,\n"
        f"    judge_pass = src.judge_pass,\n"
        f"    rater_id = src.rater_id,\n"
        f"    rater_a_id = src.rater_a_id,\n"
        f"    rater_b_id = src.rater_b_id,\n"
        f"    rater_a_score = src.rater_a_score,\n"
        f"    rater_b_score = src.rater_b_score,\n"
        f"    judge_model_snapshot_id = src.judge_model_snapshot_id,\n"
        f"    judge_prompt_sha256 = src.judge_prompt_sha256,\n"
        f"    calibration_snapshot_id = src.calibration_snapshot_id,\n"
        f"    context_layer_sha256 = src.context_layer_sha256,\n"
        f"    validation_expiry_date = LEAST(\n"
        f"      COALESCE(target.validation_expiry_date, src.validation_expiry_date),\n"
        f"      src.validation_expiry_date\n"
        f"    )\n"
        f"WHEN NOT MATCHED THEN\n"
        f"  INSERT (label_id, trace_id, apphub_application_id, rubric_id, rubric_version, sampling_stratum, "
        f"rule0_pass, human_ordinal_score, human_pass, judge_ordinal_score, judge_pass, rater_id, "
        f"rater_a_id, rater_b_id, rater_a_score, rater_b_score, judge_model_snapshot_id, "
        f"judge_prompt_sha256, calibration_snapshot_id, context_layer_sha256, validation_expiry_date, labeled_at)\n"
        f"  VALUES (src.label_id, src.trace_id, src.apphub_application_id, src.rubric_id, src.rubric_version, "
        f"src.sampling_stratum, src.rule0_pass, src.human_ordinal_score, src.human_pass, "
        f"src.judge_ordinal_score, src.judge_pass, src.rater_id, src.rater_a_id, src.rater_b_id, "
        f"src.rater_a_score, src.rater_b_score, src.judge_model_snapshot_id, src.judge_prompt_sha256, "
        f"src.calibration_snapshot_id, src.context_layer_sha256, src.validation_expiry_date, CURRENT_TIMESTAMP());\n"
    )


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
    r0_traces = [
        tid
        for tid in ordered_traces
        if _parse_strict_bool(spec.cases_map[tid].get("rule0_pass", True), default=True)
    ]
    if not r0_traces:
        raise ValueError("Zero rule0_pass=True traces in sealed key; cannot calibrate.")
    consensus_scores = [min(spec.scores_a[tid], spec.scores_b[tid]) for tid in r0_traces]
    judge_scores = [judge_by_tid[tid] for tid in r0_traces]
    r0_cm = compute_confusion_matrix(
        [s >= spec.passing_score for s in consensus_scores],
        [s >= spec.passing_score for s in judge_scores],
    )
    gate = evaluate_calibration_agreement_gate(
        consensus_scores,
        judge_scores,
        passing_score=spec.passing_score,
        risk_tier=spec.risk_tier,
        rater_a_ordinal_scores=[spec.scores_a[tid] for tid in r0_traces],
        rater_b_ordinal_scores=[spec.scores_b[tid] for tid in r0_traces],
    )
    failure_reasons = _collect_gate_failure_reasons(gate)
    obs_rate = (
        spec.population_pass_rate
        if spec.population_pass_rate is not None
        else (r0_cm.tp + r0_cm.fp) / len(r0_traces)
    )
    obs_n = (
        spec.population_sample_size if spec.population_sample_size is not None else len(r0_traces)
    )
    cal_rate: float | None = None
    ci_lo: float | None = None
    ci_hi: float | None = None
    if gate.passes_irr_gate:
        try:
            cal = rogan_gladen_calibrate(
                observed_pass_rate=obs_rate,
                sample_size=obs_n,
                confusion=r0_cm,
                risk_tier=spec.risk_tier,
            )
            cal_rate, ci_lo, ci_hi = (
                round(cal.calibrated_pass_rate, 6),
                round(cal.ci_95_lower, 6),
                round(cal.ci_95_upper, 6),
            )
        except ValueError as exc:
            failure_reasons.append(str(exc))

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
        passes_irr_gate=gate.passes_irr_gate and cal_rate is not None,
        calibration_status="CALIBRATED" if cal_rate is not None else "UNCALIBRATED",
        failure_reasons=tuple(failure_reasons),
        human_pass_rate=round((r0_cm.tp + r0_cm.fn) / len(r0_traces), 6),
        judge_pass_rate=round((r0_cm.tp + r0_cm.fp) / len(r0_traces), 6),
        calibrated_pass_rate=cal_rate,
        calibrated_ci_95_lower=ci_lo,
        calibrated_ci_95_upper=ci_hi,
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
    )
