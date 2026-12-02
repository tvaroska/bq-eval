"""Packaged blind dual-human SME calibration kit (`M19-3`, `T-11`, `T-12`, `T-16`).

Guarantees zero leakage of LLM judge scores or reasoning into human rater sheets, produces
independently shuffled deterministic CSV + offline HTML annotation workbenches for two human
raters, enforces sealed-key SHA-256 + complete sheet coverage, persists agreement receipts even
on failing judges, and emits idempotent BigQuery `MERGE` upserts.
"""

from __future__ import annotations

import csv
import hashlib
import html
import json
import re
from collections.abc import Sequence
from itertools import zip_longest
from pathlib import Path
from typing import Any

from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.contract.rubrics import CANONICAL_RUBRICS, build_autorater_system_prompt
from bq_eval.core.contract.sme import BlindHumanLabelRow, DualHumanCalibrationReport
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
_BLIND_HTML_TEMPLATE_PATH = (
    Path(__file__).resolve().parents[1] / "assets" / "blind_sme_workbench.html"
)
_BLIND_PLACEHOLDER_RE = re.compile(
    r"__(?:RATER_SLOT|RUBRIC_ID|RUBRIC_TITLE|RUBRIC_PROMPT|CASE_COUNT|"
    r"CASES_JSON|STORAGE_KEY_JSON|CSV_COLS_JSON|DOWNLOAD_NAME_JSON)__"
)


def validate_human_rater_id(rater_id: str) -> str:
    """Validate `rater_id` format and reject synthetic/LLM rater identifiers (`T-16`)."""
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
        all_raters.add(clean_rater)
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
        raters = {r.rater_id for r in trace_rows}
        if len(raters) < min_raters_per_case:
            raise ValueError(
                f"Trace {trace_id!r} has only {len(raters)} distinct blind human raters "
                f"(required >= {min_raters_per_case})."
            )
        ordered = sorted(trace_rows, key=lambda r: r.rater_id)
        h_h_pairs.append((ordered[0].human_ordinal_score, ordered[1].human_ordinal_score))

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


def _render_blind_html_workbench(
    *,
    rater_slot: str,
    rubric_id: str,
    rubric_title: str,
    rubric_prompt: str,
    cases: Sequence[dict[str, Any]],
) -> str:
    safe_cases = [
        {
            "case_index": idx,
            "trace_id": str(c["trace_id"]),
            "apphub_application_id": str(c["apphub_application_id"]),
            "rubric_id": rubric_id,
            "passing_score": int(c["passing_score"]),
            "user_prompt": str(c["user_prompt"]),
            "retrieved_context": str(c["retrieved_context"]),
            "final_response": str(c["final_response"]),
        }
        for idx, c in enumerate(cases, start=1)
    ]
    template = _BLIND_HTML_TEMPLATE_PATH.read_text(encoding="utf-8")
    replacements = {
        "__RATER_SLOT__": html.escape(rater_slot),
        "__RUBRIC_ID__": html.escape(rubric_id),
        "__RUBRIC_TITLE__": html.escape(rubric_title),
        "__RUBRIC_PROMPT__": html.escape(rubric_prompt),
        "__CASE_COUNT__": str(len(safe_cases)),
        "__CASES_JSON__": json.dumps(safe_cases, ensure_ascii=False).replace("</", "<\\/"),
        "__STORAGE_KEY_JSON__": json.dumps(f"bq_eval_blind_sme_{rater_slot}_{rubric_id}"),
        "__CSV_COLS_JSON__": json.dumps(list(BLIND_CSV_COLUMNS)),
        "__DOWNLOAD_NAME_JSON__": json.dumps(f"{rater_slot}_completed.csv"),
    }
    return _BLIND_PLACEHOLDER_RE.sub(lambda m: replacements[m.group(0)], template)


def _load_eligible_sme_cases(
    traces_jsonl: Path,
    *,
    rubric_id: str,
    passing_score: int,
    min_cases: int,
    max_cases: int | None = None,
) -> list[dict[str, Any]]:
    if min_cases < 1:
        raise ValueError("min_cases must be >= 1.")
    raw_rows = [
        json.loads(line)
        for line in traces_jsonl.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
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
            raise ValueError(f"Duplicate trace_id {tid!r} inside {traces_jsonl}")
        score_int = _parse_strict_ordinal_score(
            j_score, context=f"trace {tid!r} judge_ordinal_score"
        )
        raw_r0 = row.get("rule0_pass", row.get("step1_pass", True))
        r0_bool = _parse_strict_bool(raw_r0, default=True)
        seen_traces.add(tid)
        eligible.append(
            {
                "trace_id": tid,
                "apphub_application_id": str(
                    row.get("apphub_application_id") or "unregistered_app"
                ),
                "rubric_id": rubric_id,
                "passing_score": passing_score,
                "rule0_pass": r0_bool,
                "sampling_stratum": str(row.get("sampling_stratum") or "HEALTHY_POPULATION"),
                "user_prompt": _scrub_blind_text(prompt),
                "retrieved_context": _scrub_blind_text(
                    str(row.get("retrieved_context", "")).strip()
                ),
                "final_response": _scrub_blind_text(resp),
                "judge_ordinal_score": score_int,
            }
        )
    if len(eligible) < min_cases:
        raise ValueError(
            f"Need >= {min_cases} judged traces with non-empty payloads; found {len(eligible)}."
        )
    by_stratum: dict[str, list[dict[str, Any]]] = {}
    for item in eligible:
        by_stratum.setdefault(str(item["sampling_stratum"]), []).append(item)
    buckets = [
        _deterministic_order(by_stratum[k], f"sample:{rubric_id}:{k}") for k in sorted(by_stratum)
    ]
    limit = max_cases if max_cases is not None else min_cases
    if limit < min_cases:
        raise ValueError("max_cases must be >= min_cases.")
    return [row for grp in zip_longest(*buckets) for row in grp if row is not None][:limit]


def _write_blind_rater_csv(
    csv_path: Path,
    *,
    rubric_id: str,
    passing_score: int,
    ordered: Sequence[dict[str, Any]],
) -> None:
    with csv_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=BLIND_CSV_COLUMNS)
        writer.writeheader()
        for idx, item in enumerate(ordered, start=1):
            writer.writerow(
                {
                    "case_index": idx,
                    "trace_id": item["trace_id"],
                    "apphub_application_id": item["apphub_application_id"],
                    "rubric_id": rubric_id,
                    "passing_score": passing_score,
                    "user_prompt": item["user_prompt"],
                    "retrieved_context": item["retrieved_context"],
                    "final_response": item["final_response"],
                    "human_ordinal_score": "",
                    "rater_notes": "",
                }
            )


def export_blind_sme_kit(  # noqa: PLR0913
    *,
    traces_jsonl: Path,
    out_dir: Path,
    sealed_key_out: Path,
    rubric_id: str = "kyc_policy_compliance_4pt_v1",
    min_cases: int = 100,
    max_cases: int | None = None,
    policy_handbook: Path | None = None,
) -> dict[str, Any]:
    """Export blind Rater A & Rater B CSV + HTML sheets with zero judge-score leakage."""
    if rubric_id not in CANONICAL_RUBRICS:
        raise ValueError(f"Unknown canonical rubric_id {rubric_id!r}")
    rubric = CANONICAL_RUBRICS[rubric_id]
    rubric_prompt = build_autorater_system_prompt(rubric)
    if policy_handbook is not None:
        handbook_text = policy_handbook.read_text(encoding="utf-8").strip()
        if handbook_text:
            rubric_prompt = f"{rubric_prompt}\n\n{handbook_text}"

    out_dir.mkdir(parents=True, exist_ok=True)
    sealed_key_out.parent.mkdir(parents=True, exist_ok=True)
    if sealed_key_out.resolve().is_relative_to(out_dir.resolve()):
        raise ValueError("sealed_key_out must sit outside out_dir so raters remain blind.")

    eligible = _load_eligible_sme_cases(
        traces_jsonl,
        rubric_id=rubric_id,
        passing_score=rubric.passing_score,
        min_cases=min_cases,
        max_cases=max_cases,
    )

    for slot in ("rater_a", "rater_b"):
        ordered = _deterministic_order(eligible, f"{rubric_id}:{slot}")
        _write_blind_rater_csv(
            out_dir / f"{slot}_blind_sheet.csv",
            rubric_id=rubric_id,
            passing_score=rubric.passing_score,
            ordered=ordered,
        )
        html_path = out_dir / f"{slot}_blind_workbench.html"
        html_path.write_text(
            _render_blind_html_workbench(
                rater_slot=slot,
                rubric_id=rubric_id,
                rubric_title=rubric.title,
                rubric_prompt=rubric_prompt,
                cases=ordered,
            ),
            encoding="utf-8",
        )

    sealed_payload = {
        "rubric_id": rubric_id,
        "passing_score": rubric.passing_score,
        "case_count": len(eligible),
        "cases": {
            c["trace_id"]: {
                "apphub_application_id": c["apphub_application_id"],
                "judge_ordinal_score": c["judge_ordinal_score"],
                "rule0_pass": bool(c["rule0_pass"]),
                "sampling_stratum": c["sampling_stratum"],
            }
            for c in eligible
        },
    }
    sealed_bytes = (json.dumps(sealed_payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    sealed_key_out.write_bytes(sealed_bytes)
    sealed_sha = hashlib.sha256(sealed_bytes).hexdigest()
    manifest = {
        "rubric_id": rubric_id,
        "case_count": len(eligible),
        "out_dir": str(out_dir),
        "sealed_key_sha256": sealed_sha,
    }
    (out_dir / "export_manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    (out_dir / "README_RATERS.md").write_text(
        f"# Blind Dual-Human SME Calibration Pack (`{rubric_id}`)\n\n"
        f"- **Cases:** `{len(eligible)}` traces (independently shuffled per rater; zero LLM judge verdicts included).\n"
        f"- **Rater A:** Open `rater_a_blind_workbench.html` in any browser (or edit `rater_a_blind_sheet.csv`), assign `1..4` to every trace, and click **Download Completed CSV**.\n"
        f"- **Rater B:** Open `rater_b_blind_workbench.html` independently without viewing Rater A's scores, assign `1..4` to every trace, and click **Download Completed CSV**.\n",
        encoding="utf-8",
    )
    return manifest


def _read_completed_rater_csv(csv_path: Path, rater_id: str) -> dict[str, int]:
    scores: dict[str, int] = {}
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            tid = str(row.get("trace_id", "")).strip()
            raw_sc = row.get("human_ordinal_score", "")
            if not tid:
                raise ValueError(f"Empty trace_id row inside {csv_path}")
            if tid in scores:
                raise ValueError(f"Duplicate trace_id {tid!r} inside {csv_path}")
            if raw_sc is None or str(raw_sc).strip() == "":
                raise ValueError(f"Missing human_ordinal_score for trace {tid!r} in {csv_path}")
            scores[tid] = _parse_strict_ordinal_score(
                raw_sc,
                context=f"trace {tid!r} in {csv_path.name}",
            )
    if not scores:
        raise ValueError(f"No completed annotations found inside {csv_path} for {rater_id!r}")
    return scores


def _sql_str(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _verify_sealed_key_integrity(
    sealed_key_path: Path,
    *,
    expected_sealed_key_sha256: str | None,
    export_manifest_path: Path | None,
) -> dict[str, Any]:
    raw_bytes = sealed_key_path.read_bytes()
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    expected_sha = (
        expected_sealed_key_sha256.strip().lower() if expected_sealed_key_sha256 else None
    )
    if export_manifest_path is not None:
        manifest_obj = json.loads(export_manifest_path.read_text(encoding="utf-8"))
        manifest_sha = str(manifest_obj.get("sealed_key_sha256", "")).strip().lower()
        if not manifest_sha:
            raise ValueError(
                f"export_manifest_path {export_manifest_path} missing sealed_key_sha256."
            )
        if expected_sha is not None and expected_sha != manifest_sha:
            raise ValueError("expected_sealed_key_sha256 disagrees with export_manifest_path.")
        expected_sha = manifest_sha
    if expected_sha is not None and actual_sha != expected_sha:
        raise ValueError(
            f"Tampered sealed key {sealed_key_path}: expected SHA-256 {expected_sha}, got {actual_sha}."
        )
    parsed: dict[str, Any] = json.loads(raw_bytes.decode("utf-8"))
    return parsed


def _write_sme_labels_merge_sql(  # noqa: PLR0913
    bq_sql_out: Path,
    *,
    project_id: str,
    dataset_id: str,
    rubric_id: str,
    passing_score: int,
    rater_a_id: str,
    rater_b_id: str,
    cases_map: dict[str, dict[str, Any]],
    scores_a: dict[str, int],
    scores_b: dict[str, int],
    ordered_traces: Sequence[str],
) -> None:
    selects: list[str] = []
    combined_rater = f"{rater_a_id}+{rater_b_id}"
    for tid in ordered_traces:
        meta = cases_map[tid]
        app_id = str(meta["apphub_application_id"])
        j_sc = _parse_strict_ordinal_score(
            meta["judge_ordinal_score"], context=f"sealed {tid!r} judge_ordinal_score"
        )
        r0_sql = (
            "TRUE" if _parse_strict_bool(meta.get("rule0_pass", True), default=True) else "FALSE"
        )
        stratum = str(meta.get("sampling_stratum") or "HEALTHY_POPULATION")
        j_pass = "TRUE" if j_sc >= passing_score else "FALSE"
        sc_a = scores_a[tid]
        sc_b = scores_b[tid]
        consensus = min(sc_a, sc_b)
        h_pass = "TRUE" if consensus >= passing_score else "FALSE"
        label_id = f"sme_{rubric_id}_{tid}"
        selects.append(
            f"SELECT {_sql_str(label_id)} AS label_id, {_sql_str(tid)} AS trace_id, "
            f"{_sql_str(app_id)} AS apphub_application_id, {_sql_str(rubric_id)} AS rubric_id, "
            f"{_sql_str(stratum)} AS sampling_stratum, "
            f"{r0_sql} AS rule0_pass, {consensus} AS human_ordinal_score, {h_pass} AS human_pass, "
            f"{j_sc} AS judge_ordinal_score, {j_pass} AS judge_pass, "
            f"{_sql_str(combined_rater)} AS rater_id, {_sql_str(rater_a_id)} AS rater_a_id, "
            f"{_sql_str(rater_b_id)} AS rater_b_id, {sc_a} AS rater_a_score, {sc_b} AS rater_b_score"
        )
    union_sql = "\n  UNION ALL\n  ".join(selects)
    merge_sql = (
        f"MERGE INTO `{project_id}.{dataset_id}.sme_labels` AS target\n"  # noqa: S608
        f"USING (\n  {union_sql}\n) AS src\n"
        f"ON target.label_id = src.label_id\n"
        f"WHEN MATCHED THEN\n"
        f"  UPDATE SET\n"
        f"    apphub_application_id = src.apphub_application_id,\n"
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
        f"    labeled_at = CURRENT_TIMESTAMP()\n"
        f"WHEN NOT MATCHED THEN\n"
        f"  INSERT (label_id, trace_id, apphub_application_id, rubric_id, sampling_stratum, rule0_pass, "
        f"human_ordinal_score, human_pass, judge_ordinal_score, judge_pass, rater_id, "
        f"rater_a_id, rater_b_id, rater_a_score, rater_b_score, labeled_at)\n"
        f"  VALUES (src.label_id, src.trace_id, src.apphub_application_id, src.rubric_id, src.sampling_stratum, "
        f"src.rule0_pass, src.human_ordinal_score, src.human_pass, src.judge_ordinal_score, "
        f"src.judge_pass, src.rater_id, src.rater_a_id, src.rater_b_id, src.rater_a_score, "
        f"src.rater_b_score, CURRENT_TIMESTAMP());\n"
    )
    bq_sql_out.parent.mkdir(parents=True, exist_ok=True)
    bq_sql_out.write_text(merge_sql, encoding="utf-8")


def _load_validated_blind_pair(
    rater_a_csv: Path,
    rater_b_csv: Path,
    clean_a: str,
    clean_b: str,
    sealed_ids: set[str],
) -> tuple[dict[str, int], dict[str, int]]:
    if clean_a == clean_b:
        raise ValueError("rater_a_id and rater_b_id must be two distinct human raters.")
    if rater_a_csv.resolve() == rater_b_csv.resolve():
        raise ValueError("rater_a_csv and rater_b_csv must not point to the same file.")
    if rater_a_csv.read_bytes() == rater_b_csv.read_bytes():
        raise ValueError(
            "rater_a_csv and rater_b_csv have identical file contents (same-sheet reuse)."
        )
    scores_a = _read_completed_rater_csv(rater_a_csv, clean_a)
    scores_b = _read_completed_rater_csv(rater_b_csv, clean_b)
    for label, scores in (("Rater A", scores_a), ("Rater B", scores_b)):
        if set(scores) != sealed_ids:
            missing = sorted(sealed_ids - set(scores))[:5]
            extra = sorted(set(scores) - sealed_ids)[:5]
            raise ValueError(
                f"{label} CSV case mismatch vs sealed key (missing={missing}, extra={extra})."
            )
    return scores_a, scores_b


def _collect_gate_failure_reasons(gate: AgreementGateVerdict) -> list[str]:
    reasons: list[str] = []
    if gate.paired_count < gate.required_pairs:
        reasons.append(f"paired_count {gate.paired_count} < {gate.required_pairs}")
    if gate.judge_vs_sme_ac2 < gate.required_ac2:
        reasons.append(f"judge_vs_sme_ac2 {gate.judge_vs_sme_ac2:.4f} < {gate.required_ac2:.2f}")
    if gate.sme_vs_sme_ac2 is not None and gate.sme_vs_sme_ac2 < gate.required_ac2:
        reasons.append(f"sme_vs_sme_ac2 {gate.sme_vs_sme_ac2:.4f} < {gate.required_ac2:.2f}")
    if gate.binary_cutpoint_agreement < 0.85:
        reasons.append(f"binary_cutpoint_agreement {gate.binary_cutpoint_agreement:.4f} < 0.85")
    return reasons


def import_blind_sme_annotations(  # noqa: PLR0913
    *,
    rater_a_csv: Path,
    rater_b_csv: Path,
    rater_a_id: str,
    rater_b_id: str,
    sealed_key_path: Path,
    receipt_out: Path,
    bq_sql_out: Path | None = None,
    project_id: str = "showcase-project",
    dataset_id: str = "agent_eval",
    min_cases: int = 100,
    expected_sealed_key_sha256: str | None = None,
    export_manifest_path: Path | None = None,
    population_pass_rate: float | None = None,
    population_sample_size: int | None = None,
    risk_tier: str = "RL-1",
) -> dict[str, Any]:
    """Validate dual-human blind CSVs against the sealed judge key and emit receipts + SQL."""
    clean_a = validate_human_rater_id(rater_a_id)
    clean_b = validate_human_rater_id(rater_b_id)
    if not _IDENT_RE.fullmatch(project_id.strip()) or not _IDENT_RE.fullmatch(dataset_id.strip()):
        raise ValueError("Invalid project_id or dataset_id.")
    sealed = _verify_sealed_key_integrity(
        sealed_key_path,
        expected_sealed_key_sha256=expected_sealed_key_sha256,
        export_manifest_path=export_manifest_path,
    )
    rubric_id = str(sealed["rubric_id"])
    passing_score = int(sealed["passing_score"])
    cases_map: dict[str, dict[str, Any]] = sealed["cases"]
    ordered_traces = sorted(cases_map)
    scores_a, scores_b = _load_validated_blind_pair(
        rater_a_csv, rater_b_csv, clean_a, clean_b, set(ordered_traces)
    )
    judge_by_tid = {
        tid: _parse_strict_ordinal_score(
            cases_map[tid]["judge_ordinal_score"], context=f"sealed {tid!r} judge_ordinal_score"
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
            passing_score=passing_score,
        )
        for tid in ordered_traces
        for rater_id, scores in ((clean_a, scores_a), (clean_b, scores_b))
    ]
    report = validate_blind_dual_human_labels(
        label_rows, min_cases=min_cases, min_raters_per_case=2, passing_score=passing_score
    )
    r0_traces = [
        tid
        for tid in ordered_traces
        if _parse_strict_bool(cases_map[tid].get("rule0_pass", True), default=True)
    ]
    if not r0_traces:
        raise ValueError("Zero rule0_pass=True traces in sealed key; cannot calibrate.")
    consensus_scores = [min(scores_a[tid], scores_b[tid]) for tid in r0_traces]
    judge_scores = [judge_by_tid[tid] for tid in r0_traces]
    r0_cm = compute_confusion_matrix(
        [s >= passing_score for s in consensus_scores],
        [s >= passing_score for s in judge_scores],
    )
    gate = evaluate_calibration_agreement_gate(
        consensus_scores,
        judge_scores,
        passing_score=passing_score,
        risk_tier=risk_tier,
        rater_a_ordinal_scores=[scores_a[tid] for tid in r0_traces],
        rater_b_ordinal_scores=[scores_b[tid] for tid in r0_traces],
    )
    failure_reasons = _collect_gate_failure_reasons(gate)
    obs_rate = (
        population_pass_rate
        if population_pass_rate is not None
        else (r0_cm.tp + r0_cm.fp) / len(r0_traces)
    )
    obs_n = population_sample_size if population_sample_size is not None else len(r0_traces)
    cal_rate: float | None = None
    ci_lo: float | None = None
    ci_hi: float | None = None
    if gate.passes_irr_gate:
        try:
            cal = rogan_gladen_calibrate(
                observed_pass_rate=obs_rate,
                sample_size=obs_n,
                confusion=r0_cm,
                risk_tier=risk_tier,
            )
            cal_rate, ci_lo, ci_hi = (
                round(cal.calibrated_pass_rate, 6),
                round(cal.ci_95_lower, 6),
                round(cal.ci_95_upper, 6),
            )
        except ValueError as exc:
            failure_reasons.append(str(exc))

    receipt = {
        "rubric_id": rubric_id,
        "risk_tier": risk_tier,
        "passing_score": passing_score,
        "trace_count": report.trace_count,
        "rule0_passing_trace_count": len(r0_traces),
        "population_sample_size": obs_n,
        "population_pass_rate": round(obs_rate, 6),
        "distinct_raters": report.distinct_raters,
        "human_vs_human_ac2": round(
            gate.sme_vs_sme_ac2 if gate.sme_vs_sme_ac2 is not None else report.human_vs_human_ac2,
            6,
        ),
        "human_vs_llm_ac2": round(gate.judge_vs_sme_ac2, 6),
        "binary_cutpoint_agreement": round(gate.binary_cutpoint_agreement, 6),
        "passes_irr_gate": gate.passes_irr_gate and cal_rate is not None,
        "calibration_status": "CALIBRATED" if cal_rate is not None else "UNCALIBRATED",
        "failure_reasons": failure_reasons,
        "human_pass_rate": round((r0_cm.tp + r0_cm.fn) / len(r0_traces), 6),
        "judge_pass_rate": round((r0_cm.tp + r0_cm.fp) / len(r0_traces), 6),
        "calibrated_pass_rate": cal_rate,
        "calibrated_ci_95_lower": ci_lo,
        "calibrated_ci_95_upper": ci_hi,
        "confusion_matrix": r0_cm.model_dump(mode="json"),
        "raw_report": {
            "trace_count": report.trace_count,
            "distinct_raters": report.distinct_raters,
            "human_vs_human_ac2": report.human_vs_human_ac2,
            "human_vs_llm_ac2": report.human_vs_llm_ac2,
            "binary_cutpoint_agreement": report.binary_cutpoint_agreement,
            "human_pass_rate": report.human_pass_rate,
            "judge_pass_rate": report.judge_pass_rate,
        },
    }
    receipt_out.parent.mkdir(parents=True, exist_ok=True)
    receipt_out.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    if bq_sql_out is not None:
        _write_sme_labels_merge_sql(
            bq_sql_out,
            project_id=project_id.strip(),
            dataset_id=dataset_id.strip(),
            rubric_id=rubric_id,
            passing_score=passing_score,
            rater_a_id=clean_a,
            rater_b_id=clean_b,
            cases_map=cases_map,
            scores_a=scores_a,
            scores_b=scores_b,
            ordered_traces=ordered_traces,
        )

    return receipt
