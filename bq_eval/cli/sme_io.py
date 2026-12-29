"""File, CSV, and offline HTML workbench I/O for `bq-eval sme-kit`.

Keeps all filesystem reads/writes and browser-page rendering in the product CLI layer while
delegating sampling, blinding, sealed-key verification, calibration decisions, and BigQuery
`MERGE` SQL generation to pure `bq_eval.core.engine.sme_kit`.
"""

from __future__ import annotations

import csv
import html
import json
import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from bq_eval.core.engine.sme_kit import (
    BLIND_CSV_COLUMNS,
    SmeExportSpec,
    SmeImportDecisionInput,
    SmeMergeSqlInput,
    _parse_strict_ordinal_score,
    build_sme_labels_merge_sql,
    evaluate_blind_sme_import,
    prepare_blind_sme_export,
    select_calibration_traces,
    validate_bq_target_identifiers,
    validate_human_rater_id,
    verify_sealed_key_bytes,
)

_BLIND_HTML_TEMPLATE_PATH = (
    Path(__file__).resolve().parents[1] / "core" / "assets" / "blind_sme_workbench.html"
)
_BLIND_PLACEHOLDER_RE = re.compile(
    r"__(?:RATER_SLOT|RUBRIC_ID|RUBRIC_TITLE|RUBRIC_PROMPT|CASE_COUNT|"
    r"CASES_JSON|STORAGE_KEY_JSON|CSV_COLS_JSON|DOWNLOAD_NAME_JSON)__"
)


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


def _load_validated_blind_pair(
    rater_a_csv: Path,
    rater_b_csv: Path,
    clean_a: str,
    clean_b: str,
    sealed_ids: set[str],
) -> tuple[dict[str, int], dict[str, int]]:
    if clean_a.lower() == clean_b.lower():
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


def export_blind_sme_kit(  # noqa: PLR0913
    *,
    traces_jsonl: Path,
    out_dir: Path,
    sealed_key_out: Path,
    rubric_id: str = "kyc_policy_compliance_4pt_v1",
    min_cases: int = 100,
    max_cases: int | None = None,
    policy_handbook: Path | None = None,
    exported_date: str | None = None,
    validation_expiry_date: str | None = None,
    discovery_pack: bool = False,
    dev_split_pct: int = 0,
) -> dict[str, Any]:
    """Export blind Rater A & Rater B CSV + HTML sheets with zero judge-score leakage."""
    handbook_text = (
        policy_handbook.read_text(encoding="utf-8") if policy_handbook is not None else None
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    sealed_key_out.parent.mkdir(parents=True, exist_ok=True)
    if sealed_key_out.resolve().is_relative_to(out_dir.resolve()):
        raise ValueError("sealed_key_out must sit outside out_dir so raters remain blind.")

    raw_rows = [
        json.loads(line)
        for line in traces_jsonl.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    prepared = prepare_blind_sme_export(
        raw_rows,
        SmeExportSpec(
            rubric_id=rubric_id,
            min_cases=min_cases,
            max_cases=max_cases,
            handbook_text=handbook_text,
            source_label=str(traces_jsonl),
            exported_date=exported_date,
            validation_expiry_date=validation_expiry_date,
            discovery_pack=discovery_pack,
            dev_split_pct=dev_split_pct,
        ),
    )

    for slot, ordered in (("rater_a", prepared.rater_a_cases), ("rater_b", prepared.rater_b_cases)):
        _write_blind_rater_csv(
            out_dir / f"{slot}_blind_sheet.csv",
            rubric_id=prepared.rubric_id,
            passing_score=prepared.passing_score,
            ordered=ordered,
        )
        html_path = out_dir / f"{slot}_blind_workbench.html"
        html_path.write_text(
            _render_blind_html_workbench(
                rater_slot=slot,
                rubric_id=prepared.rubric_id,
                rubric_title=prepared.rubric_title,
                rubric_prompt=prepared.rubric_prompt,
                cases=ordered,
            ),
            encoding="utf-8",
        )

    sealed_key_out.write_bytes(prepared.sealed_bytes)
    manifest = {
        "rubric_id": prepared.rubric_id,
        "case_count": len(prepared.eligible_cases),
        "out_dir": str(out_dir),
        "sealed_key_sha256": prepared.sealed_key_sha256,
    }
    (out_dir / "export_manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    (out_dir / "README_RATERS.md").write_text(prepared.readme_markdown, encoding="utf-8")
    return manifest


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
    rubric_version: str = "1.0",
    judge_model_snapshot_id: str | None = None,
    judge_prompt_sha256: str | None = None,
    calibration_snapshot_id: str | None = None,
    context_layer_sha256: str | None = None,
    validation_expiry_date: str | None = None,
    evaluation_date: str | None = None,
) -> dict[str, Any]:
    """Validate dual-human blind CSVs against the sealed judge key and emit receipts + SQL."""
    clean_a = validate_human_rater_id(rater_a_id)
    clean_b = validate_human_rater_id(rater_b_id)
    clean_project, clean_dataset = validate_bq_target_identifiers(project_id, dataset_id)

    manifest_sha: str | None = None
    if export_manifest_path is not None:
        manifest_obj = json.loads(export_manifest_path.read_text(encoding="utf-8"))
        manifest_sha = str(manifest_obj.get("sealed_key_sha256", "")).strip().lower()
        if not manifest_sha:
            raise ValueError(
                f"export_manifest_path {export_manifest_path} missing sealed_key_sha256."
            )

    sealed = verify_sealed_key_bytes(
        sealed_key_path.read_bytes(),
        expected_sealed_key_sha256=expected_sealed_key_sha256,
        manifest_sealed_key_sha256=manifest_sha,
        source_label=str(sealed_key_path),
    )
    rubric_id = str(sealed["rubric_id"])
    passing_score = int(sealed["passing_score"])
    cases_map: dict[str, dict[str, Any]] = sealed["cases"]
    ordered_traces = sorted(cases_map)
    scores_a, scores_b = _load_validated_blind_pair(
        rater_a_csv, rater_b_csv, clean_a, clean_b, set(ordered_traces)
    )

    raw_sealed_expiry = sealed.get("validation_expiry_date")
    sealed_expiry = str(raw_sealed_expiry).strip() if raw_sealed_expiry else None
    raw_pop_strata = sealed.get("population_strata")
    pop_strata = raw_pop_strata if isinstance(raw_pop_strata, dict) else None
    pack_mode = str(sealed.get("pack_mode") or "calibration").strip() or "calibration"
    selection = select_calibration_traces(ordered_traces, cases_map, pack_mode=pack_mode)
    decision = evaluate_blind_sme_import(
        SmeImportDecisionInput(
            rubric_id=rubric_id,
            passing_score=passing_score,
            rater_a_id=clean_a,
            rater_b_id=clean_b,
            cases_map=cases_map,
            scores_a=scores_a,
            scores_b=scores_b,
            min_cases=min_cases,
            population_pass_rate=population_pass_rate,
            population_sample_size=population_sample_size,
            risk_tier=risk_tier,
            population_strata=pop_strata,
            validation_expiry_date=validation_expiry_date,
            sealed_validation_expiry_date=sealed_expiry,
            evaluation_date=evaluation_date,
            pack_mode=pack_mode,
            default_provenance={
                "judge_model_snapshot_id": judge_model_snapshot_id,
                "judge_prompt_sha256": judge_prompt_sha256,
                "calibration_snapshot_id": calibration_snapshot_id,
                "context_layer_sha256": context_layer_sha256,
            },
            selected_traces=selection,
        )
    )
    receipt = decision.model_dump(mode="json")
    receipt_out.parent.mkdir(parents=True, exist_ok=True)
    receipt_out.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    if bq_sql_out is not None:
        merge_sql = build_sme_labels_merge_sql(
            SmeMergeSqlInput(
                project_id=clean_project,
                dataset_id=clean_dataset,
                rubric_id=rubric_id,
                passing_score=passing_score,
                rater_a_id=clean_a,
                rater_b_id=clean_b,
                cases_map=cases_map,
                scores_a=scores_a,
                scores_b=scores_b,
                ordered_traces=ordered_traces,
                rubric_version=rubric_version,
                judge_model_snapshot_id=judge_model_snapshot_id,
                judge_prompt_sha256=judge_prompt_sha256,
                calibration_snapshot_id=calibration_snapshot_id,
                context_layer_sha256=context_layer_sha256,
                validation_expiry_date=validation_expiry_date,
                sealed_validation_expiry_date=sealed_expiry,
                pack_mode=pack_mode,
                selected_traces=selection,
            )
        )
        bq_sql_out.parent.mkdir(parents=True, exist_ok=True)
        bq_sql_out.write_text(merge_sql, encoding="utf-8")

    return receipt
