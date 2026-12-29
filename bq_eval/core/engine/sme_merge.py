"""Pure BigQuery `MERGE` SQL builder for blind dual-human SME calibration labels."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from bq_eval.core.contract.rubrics import (
    CANONICAL_RUBRICS,
    build_autorater_system_prompt,
    seed_rubric_prompt_sha256,
)
from bq_eval.core.engine.sme_discovery import (
    SelectedCalibrationTraces,
    optional_clean_str,
    parse_strict_bool,
    parse_strict_ordinal_score,
    select_calibration_traces,
    validate_bq_target_identifiers,
    validate_iso_date,
)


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
    pack_mode: str = "calibration"
    selected_traces: SelectedCalibrationTraces | None = None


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
    if spec.selected_traces is None and not spec.ordered_traces:
        raise ValueError("ordered_traces must be non-empty.")
    project_id, dataset_id = validate_bq_target_identifiers(spec.project_id, spec.dataset_id)
    selection = spec.selected_traces or select_calibration_traces(
        spec.ordered_traces, spec.cases_map, pack_mode=spec.pack_mode
    )
    if not selection.sql_traces:
        reason = "; ".join(selection.reasons) if selection.reasons else "zero eligible traces"
        safe_reason = reason.replace("\r", " ").replace("\n", " ")
        return (
            f"-- No eligible calibration rows ({safe_reason}); "
            f"0 rows merged into `{project_id}.{dataset_id}.sme_labels`.\n"
            "SELECT 0 AS merged_rows WHERE FALSE;\n"
        )
    rubric = CANONICAL_RUBRICS.get(spec.rubric_id)
    default_model_snap = optional_clean_str(spec.judge_model_snapshot_id) or (
        rubric.judge_model if rubric is not None else "gemini-3.8-flash"
    )
    seeded_prompt_sha = seed_rubric_prompt_sha256(spec.rubric_id)
    default_prompt_sha = (
        optional_clean_str(spec.judge_prompt_sha256)
        or seeded_prompt_sha
        or (
            hashlib.sha256(build_autorater_system_prompt(rubric).encode("utf-8")).hexdigest()
            if rubric is not None
            else hashlib.sha256(f"{spec.rubric_id}:{spec.rubric_version}".encode()).hexdigest()
        )
    )
    default_cal_snap = (
        optional_clean_str(spec.calibration_snapshot_id)
        or hashlib.sha256(
            f"{spec.rubric_id}:{spec.rubric_version}:{default_model_snap}:{default_prompt_sha}".encode()
        ).hexdigest()[:32]
    )
    default_ctx_sha = optional_clean_str(spec.context_layer_sha256)
    base_expiries = [
        validate_iso_date(raw, field_name="validation_expiry_date")
        for raw in (
            optional_clean_str(spec.validation_expiry_date),
            optional_clean_str(spec.sealed_validation_expiry_date),
        )
        if raw is not None
    ]
    default_expiry_iso = (
        min(base_expiries)
        if base_expiries
        else (datetime.now(UTC).date() + timedelta(days=90)).isoformat()
    )
    selects: list[str] = []
    combined_rater = f"{spec.rater_a_id}:{spec.rater_b_id}"
    for tid in selection.sql_traces:
        meta = spec.cases_map[tid]
        app_id = str(meta["apphub_application_id"])
        j_sc = parse_strict_ordinal_score(
            meta["judge_ordinal_score"], context=f"sealed {tid!r} judge_ordinal_score"
        )
        r0_sql = (
            "TRUE" if parse_strict_bool(meta.get("rule0_pass", True), default=True) else "FALSE"
        )
        stratum = str(meta.get("sampling_stratum") or "HEALTHY_POPULATION")
        rub_ver = optional_clean_str(meta.get("rubric_version")) or spec.rubric_version
        model_snap = optional_clean_str(meta.get("judge_model_snapshot_id")) or default_model_snap
        prompt_sha = optional_clean_str(meta.get("judge_prompt_sha256")) or default_prompt_sha
        cal_snap = optional_clean_str(meta.get("calibration_snapshot_id")) or default_cal_snap
        ctx_sha = optional_clean_str(meta.get("context_layer_sha256")) or default_ctx_sha
        ctx_sql = _sql_str(ctx_sha) if ctx_sha is not None else "CAST(NULL AS STRING)"
        raw_case_exp = optional_clean_str(meta.get("validation_expiry_date"))
        if raw_case_exp is not None:
            parsed_case_exp = validate_iso_date(
                raw_case_exp, field_name=f"sealed {tid!r} validation_expiry_date"
            )
            case_expiry_iso = (
                min(parsed_case_exp, default_expiry_iso) if base_expiries else parsed_case_exp
            )
        else:
            case_expiry_iso = default_expiry_iso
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
