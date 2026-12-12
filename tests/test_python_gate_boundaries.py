"""Boundary tests pinning every Python calibration, rater-identity, and expiry-date guard (`TA-1`, `AC-3`)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from bq_eval.cli.sme_io import export_blind_sme_kit, import_blind_sme_annotations
from bq_eval.core.contract.sme import BlindHumanLabelRow
from bq_eval.core.engine.calibration import evaluate_calibration_agreement_gate
from bq_eval.core.engine.sme_kit import (
    SmeImportDecisionInput,
    SmeMergeSqlInput,
    build_sme_labels_merge_sql,
    evaluate_blind_sme_import,
    validate_blind_dual_human_labels,
)

pytestmark = pytest.mark.unit


def test_rl5_agreement_gate_passes_when_every_guard_is_satisfied() -> None:
    """Baseline positive control at `RL-5` (`min_pairs=10`, `ac2>=0.75`, `cutpoint>=0.85`)."""
    human = [4, 4, 3, 3, 4, 3, 1, 1, 2, 2, 1, 2]
    judge = list(human)
    verdict = evaluate_calibration_agreement_gate(
        human,
        judge,
        risk_tier="RL-5",
        rater_a_ordinal_scores=human,
        rater_b_ordinal_scores=human,
    )
    assert verdict.required_pairs == 10
    assert verdict.required_ac2 == pytest.approx(0.75)
    assert verdict.passes_irr_gate is True


def test_rl5_agreement_gate_fails_on_insufficient_dual_human_pairs_alone() -> None:
    """Mutant guard: `dual_pairs < min_pairs` must fail even when all other guards pass."""
    human = [4, 4, 3, 3, 4, 3, 1, 1, 2, 2, 1, 2]
    verdict = evaluate_calibration_agreement_gate(
        human,
        human,
        risk_tier="RL-5",
        rater_a_ordinal_scores=human[:8],
        rater_b_ordinal_scores=human[:8],
    )
    assert verdict.paired_count == 12 >= verdict.required_pairs
    assert verdict.judge_vs_sme_ac2 == pytest.approx(1.0)
    assert verdict.binary_cutpoint_agreement == pytest.approx(1.0)
    assert verdict.sme_vs_sme_ac2 == pytest.approx(1.0)
    assert verdict.passes_irr_gate is False


def test_rl5_agreement_gate_fails_on_low_human_vs_human_ac2_alone() -> None:
    """Mutant guard: `sme_vs_sme_ac2 < required_ac2` must fail even with perfect judge agreement."""
    human = [4, 4, 4, 4, 4, 4, 1, 1, 1, 1, 1, 1]
    rater_a = [4, 4, 4, 4, 4, 4, 1, 1, 1, 1, 1, 1]
    rater_b = [1, 1, 1, 1, 1, 1, 4, 4, 4, 4, 4, 4]
    verdict = evaluate_calibration_agreement_gate(
        human,
        human,
        risk_tier="RL-5",
        rater_a_ordinal_scores=rater_a,
        rater_b_ordinal_scores=rater_b,
    )
    assert verdict.paired_count == 12 >= verdict.required_pairs
    assert verdict.judge_vs_sme_ac2 == pytest.approx(1.0)
    assert verdict.binary_cutpoint_agreement == pytest.approx(1.0)
    assert verdict.sme_vs_sme_ac2 is not None and verdict.sme_vs_sme_ac2 < verdict.required_ac2
    assert verdict.passes_irr_gate is False


def test_rl5_agreement_gate_fails_on_low_judge_vs_sme_ac2_with_passing_cutpoint() -> None:
    """Mutant guard: `judge_vs_sme_ac2 < required_ac2` must fail even when cut-point >= 0.85."""
    human = [3] * 10 + [2] * 10
    judge = [4] * 8 + [1] * 2 + [1] * 9 + [4]
    verdict = evaluate_calibration_agreement_gate(
        human,
        judge,
        risk_tier="RL-5",
        rater_a_ordinal_scores=human,
        rater_b_ordinal_scores=human,
    )
    assert verdict.paired_count == 20 >= verdict.required_pairs
    assert verdict.binary_cutpoint_agreement >= 0.85
    assert verdict.sme_vs_sme_ac2 == pytest.approx(1.0)
    assert verdict.judge_vs_sme_ac2 < verdict.required_ac2
    assert verdict.passes_irr_gate is False


def test_dual_human_rater_deduplication_is_case_insensitive(tmp_path: Path) -> None:
    """Mutant guard: `Ann.Lee` and `ann.lee` count as one rater across validator, import, and CLI I/O."""
    rows = [
        BlindHumanLabelRow(
            trace_id="tr-1",
            rater_id="Ann.Lee",
            human_ordinal_score=4,
            judge_ordinal_score=4,
            blind_to_judge=True,
        ),
        BlindHumanLabelRow(
            trace_id="tr-1",
            rater_id="ann.lee",
            human_ordinal_score=4,
            judge_ordinal_score=4,
            blind_to_judge=True,
        ),
    ]
    with pytest.raises(ValueError, match="distinct blind human raters"):
        validate_blind_dual_human_labels(rows, min_cases=1, min_raters_per_case=2)

    cases = {
        "tr-1": {
            "apphub_application_id": "app-1",
            "judge_ordinal_score": 4,
            "rule0_pass": True,
            "sampling_stratum": "HEALTHY_POPULATION",
        }
    }
    with pytest.raises(ValueError, match="two distinct human raters"):
        evaluate_blind_sme_import(
            SmeImportDecisionInput(
                rubric_id="groundedness_4pt_v1",
                passing_score=3,
                rater_a_id="Ann.Lee",
                rater_b_id="ann.lee",
                cases_map=cases,
                scores_a={"tr-1": 4},
                scores_b={"tr-1": 4},
                min_cases=1,
            )
        )

    traces_path = tmp_path / "traces.jsonl"
    traces_path.write_text(
        json.dumps(
            {
                "trace_id": "tr-1",
                "apphub_application_id": "app-1",
                "user_prompt": "Check statement",
                "retrieved_context": "Street 123",
                "final_response": "Approved",
                "judge_ordinal_score": 4,
                "rule0_pass": True,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    out_dir = tmp_path / "pack"
    sealed_path = tmp_path / "sealed.json"
    export_blind_sme_kit(
        traces_jsonl=traces_path,
        out_dir=out_dir,
        sealed_key_out=sealed_path,
        rubric_id="groundedness_4pt_v1",
        min_cases=1,
        exported_date="2026-11-01",
    )
    ra_csv = out_dir / "rater_a_blind_sheet.csv"
    rb_csv = out_dir / "rater_b_blind_sheet.csv"
    ra_csv.write_text(ra_csv.read_text(encoding="utf-8").replace(",,", ",4,ok"), encoding="utf-8")
    rb_csv.write_text(rb_csv.read_text(encoding="utf-8").replace(",,", ",4,ok2"), encoding="utf-8")
    with pytest.raises(ValueError, match="two distinct human raters"):
        import_blind_sme_annotations(
            rater_a_csv=ra_csv,
            rater_b_csv=rb_csv,
            rater_a_id="Ann.Lee",
            rater_b_id="ann.lee",
            sealed_key_path=sealed_path,
            receipt_out=tmp_path / "receipt.json",
            min_cases=1,
        )


def test_sme_merge_sql_fixes_non_null_expiry_and_never_extends_on_replay() -> None:
    """Mutant guard: MERGE stamps a fixed ISO `DATE` (never NULL or INTERVAL 90 DAY) and clamps on update."""
    sql = build_sme_labels_merge_sql(
        SmeMergeSqlInput(
            project_id="demo-proj",
            dataset_id="agent_eval",
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            cases_map={
                "tr-1": {
                    "apphub_application_id": "app-1",
                    "judge_ordinal_score": 4,
                    "rule0_pass": True,
                    "sampling_stratum": "HEALTHY_POPULATION",
                }
            },
            scores_a={"tr-1": 4},
            scores_b={"tr-1": 4},
            ordered_traces=("tr-1",),
            sealed_validation_expiry_date="2027-01-30",
        )
    )
    assert "INTERVAL 90 DAY" not in sql
    assert "DATE '2027-01-30' AS validation_expiry_date" in sql
    matched_block = sql.split("WHEN MATCHED THEN", 1)[1].split("WHEN NOT MATCHED THEN", 1)[0]
    assert "LEAST(" in matched_block
    assert "COALESCE(target.validation_expiry_date, src.validation_expiry_date)" in matched_block
    assert "labeled_at" not in matched_block

    default_sql = build_sme_labels_merge_sql(
        SmeMergeSqlInput(
            project_id="demo-proj",
            dataset_id="agent_eval",
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            cases_map={
                "tr-1": {
                    "apphub_application_id": "app-1",
                    "judge_ordinal_score": 4,
                    "rule0_pass": True,
                    "sampling_stratum": "HEALTHY_POPULATION",
                }
            },
            scores_a={"tr-1": 4},
            scores_b={"tr-1": 4},
            ordered_traces=("tr-1",),
        )
    )
    assert re.search(r"DATE '\d{4}-\d{2}-\d{2}' AS validation_expiry_date", default_sql) is not None
    assert "CAST(NULL AS DATE) AS validation_expiry_date" not in default_sql
