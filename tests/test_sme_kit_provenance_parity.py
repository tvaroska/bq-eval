"""End-to-end provenance parity between `bq-eval sme-kit` MERGE output and `quota_guard.sql` (`AC-2/SQ-3`, `AC-3`, `TA-2`)."""

from __future__ import annotations

import csv
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from bq_eval.cli.app import main as cli_main
from bq_eval.cli.sme_io import export_blind_sme_kit, import_blind_sme_annotations
from bq_eval.core.contract.rubrics import CANONICAL_RUBRICS, seed_rubric_prompt_sha256
from bq_eval.core.contract.sme import SmeExportManifest, SmeImportReceipt
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner, populate_runner_from_spans
from tests.conftest import REPO_ROOT, make_span

_EVAL_RESULTS_TABLE = "agent_eval_internal.eval_results"


@pytest.mark.unit
def test_sql_seed_rubric_prompt_hashes_match_rubrics_csv_for_all_8_rubrics() -> None:
    """`AC-2/SQ-3`: `seed_rubric_prompt_sha256` matches `sql/gold/shared/rubrics.csv` byte-for-byte on 8/8 rubrics."""
    csv_path = REPO_ROOT / "sql" / "gold" / "shared" / "rubrics.csv"
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == len(CANONICAL_RUBRICS) == 8
    for row in rows:
        rid = row["rubric_id"]
        expected = hashlib.sha256(row["rubric_prompt"].encode("utf-8")).hexdigest()
        assert seed_rubric_prompt_sha256(rid) == expected, rid


def _complete_blind_csv(src_csv: Path, score_by_tid: dict[str, int], note_prefix: str) -> None:
    with src_csv.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
        fieldnames = list(rows[0].keys())
    for row in rows:
        tid = row["trace_id"]
        row["human_ordinal_score"] = str(score_by_tid[tid])
        row["rater_notes"] = f"{note_prefix}:{tid}"
    with src_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


@pytest.mark.sql_runner
def test_sme_kit_merge_rows_calibrate_against_quota_guard_stamps_and_clamp_expiry(
    tmp_path: Path,
) -> None:
    """`TA-2`, `AC-2/SQ-3`, `AC-3`: MERGE rows calibrate with `quota_guard.sql` prompt hashes and never extend expiry."""
    rubric_id = "groundedness_4pt_v1"
    app_id = "parity-kit-app"
    model_snapshot = "gemini-3.8-flash-001"
    base = datetime(2026, 11, 22, 10, 0, 0, tzinfo=UTC)

    # Build 20 judged calibration cases (10 pass, 10 fail) sealing snapshot & rubric_version at export.
    score_by_tid: dict[str, int] = {}
    export_rows: list[dict[str, object]] = []
    for i in range(20):
        tid = f"tr-sme-cal-{i:02d}"
        score = 4 if i < 10 else 1
        score_by_tid[tid] = score
        export_rows.append(
            {
                "trace_id": tid,
                "apphub_application_id": app_id,
                "user_prompt": f"Verify policy item {i}",
                "retrieved_context": f"Policy rule {i}",
                "final_response": f"Verified response {i}",
                "judge_ordinal_score": score,
                "rule0_pass": True,
                "sampling_stratum": "HEALTHY_POPULATION",
                "rubric_version": "1.0",
                "judge_model_snapshot_id": model_snapshot,
            }
        )

    traces_jsonl = tmp_path / "judged.jsonl"
    traces_jsonl.write_text(
        "\n".join(json.dumps(r) for r in export_rows) + "\n",
        encoding="utf-8",
    )
    pack_dir = tmp_path / "pack"
    sealed_path = tmp_path / "sealed_key.json"
    export_blind_sme_kit(
        traces_jsonl=traces_jsonl,
        out_dir=pack_dir,
        sealed_key_out=sealed_path,
        rubric_id=rubric_id,
        min_cases=20,
        exported_date="2026-11-01",
    )
    sealed_obj = json.loads(sealed_path.read_text(encoding="utf-8"))
    assert sealed_obj["exported_date"] == "2026-11-01"
    assert sealed_obj["validation_expiry_date"] == "2027-01-30"
    assert sealed_obj["cases"]["tr-sme-cal-00"]["judge_model_snapshot_id"] == model_snapshot

    ra_csv = pack_dir / "rater_a_blind_sheet.csv"
    rb_csv = pack_dir / "rater_b_blind_sheet.csv"
    _complete_blind_csv(ra_csv, score_by_tid, "rater_a")
    _complete_blind_csv(rb_csv, score_by_tid, "rater_b")

    merge_sql_path = tmp_path / "sme_merge.sql"
    import_blind_sme_annotations(
        rater_a_csv=ra_csv,
        rater_b_csv=rb_csv,
        rater_a_id="alice_sme",
        rater_b_id="bob_sme",
        sealed_key_path=sealed_path,
        receipt_out=tmp_path / "receipt.json",
        bq_sql_out=merge_sql_path,
        project_id="test-proj",
        dataset_id="agent_eval",
        min_cases=20,
        risk_tier="RL-3b",
    )
    merge_sql = merge_sql_path.read_text(encoding="utf-8").replace(
        "`test-proj.agent_eval.", "`agent_eval."
    )

    prod_spans = [
        make_span(
            f"tr-prod-{i:02d}",
            f"sp-prod-{i:02d}",
            app_id=app_id,
            offset_s=i * 10,
            base_time=base,
        )
        for i in range(12)
    ]
    cfg = RunnerConfig(
        current_date_utc="2026-11-22",
        current_timestamp_utc="2026-11-22T12:00:00+00:00",
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        populate_runner_from_spans(runner, prod_spans)
        # Execute the exact MERGE SQL generated by `bq-eval sme-kit import`.
        runner.execute_script(merge_sql)

        # Compute prompt digest identically to `sql/gold/regional/quota_guard.sql:255-260`.
        sql_prompt_sha = str(
            runner.query(
                f"SELECT TO_HEX(SHA256(COALESCE(rubric_prompt, ''))) AS sha "  # noqa: S608
                f"FROM `agent_eval.rubrics` WHERE rubric_id = '{rubric_id}' LIMIT 1"
            ).rows[0]["sha"]
        )
        verdict_rows = [
            {
                "eval_id": f"ev-qg-{i:02d}",
                "trace_id": f"tr-prod-{i:02d}",
                "apphub_application_id": app_id,
                "rubric_id": rubric_id,
                "rubric_version": "1.0",
                "judge_model": "gemini-3.8-flash",
                "judge_model_snapshot_id": model_snapshot,
                "judge_prompt_sha256": sql_prompt_sha,
                "sampling_stratum": "HEALTHY_POPULATION",
                "rule0_pass": True,
                "reasoning_trace": "ok",
                "ordinal_score": 4 if i < 10 else 1,
                "binary_pass": i < 10,
                "judge_status": "SCORED",
                "judge_input_tokens": 500,
                "judge_output_tokens": 50,
                "judge_thinking_tokens": 0,
                "is_synthetic": False,
                "evaluated_at": "2026-11-22T10:30:00+00:00",
            }
            for i in range(12)
        ]
        runner.load_rows(_EVAL_RESULTS_TABLE, verdict_rows, append=False)

        status_sql = (
            "SELECT calibration_status, calibrated_pass_rate, passes_irr_gate "
            "FROM `agent_eval.v_live_judge_calibration_status` "
            "WHERE apphub_application_id = '" + app_id + "' AND rubric_id = '" + rubric_id + "'"
        )
        status_row = runner.query(status_sql).rows[0]
        assert status_row["calibration_status"] == "CALIBRATED"
        assert bool(status_row["passes_irr_gate"]) is True
        assert status_row["calibrated_pass_rate"] is not None

        # Replay MERGE later with a longer expiry date: expiry must never extend and labeled_at must stay fixed.
        orig_meta = runner.query(
            "SELECT validation_expiry_date, labeled_at FROM `agent_eval.sme_labels` "
            "WHERE trace_id = 'tr-sme-cal-00' LIMIT 1"
        ).rows[0]
        assert str(orig_meta["validation_expiry_date"]) == "2027-01-30"

        later_merge_path = tmp_path / "sme_merge_later.sql"
        import_blind_sme_annotations(
            rater_a_csv=ra_csv,
            rater_b_csv=rb_csv,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            sealed_key_path=sealed_path,
            receipt_out=tmp_path / "receipt_later.json",
            bq_sql_out=later_merge_path,
            project_id="test-proj",
            dataset_id="agent_eval",
            min_cases=20,
            risk_tier="RL-3b",
            validation_expiry_date="2028-06-01",
        )
        later_sql = later_merge_path.read_text(encoding="utf-8").replace(
            "`test-proj.agent_eval.", "`agent_eval."
        )
        runner.set_current_timestamp("2027-03-01T12:00:00+00:00")
        runner.execute_script(later_sql)

        after_meta = runner.query(
            "SELECT validation_expiry_date, labeled_at FROM `agent_eval.sme_labels` "
            "WHERE trace_id = 'tr-sme-cal-00' LIMIT 1"
        ).rows[0]
        assert str(after_meta["validation_expiry_date"]) == "2027-01-30"
        assert after_meta["labeled_at"] == orig_meta["labeled_at"]


@pytest.mark.unit
def test_packaged_sme_kit_cli_export_and_import_roundtrip(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`bq-eval sme-kit export` & `import` run directly from the packaged CLI with typed contracts."""
    traces_path = tmp_path / "traces.jsonl"
    rows = [
        {
            "trace_id": f"tr-sme-{i:03d}",
            "apphub_application_id": "kyc-app",
            "user_prompt": f"Review document #{i}",
            "retrieved_context": f"Policy rule #{i}",
            "final_response": f"Verdict #{i}",
            "judge_ordinal_score": 4 if i < 12 else 1,
            "rule0_pass": True,
            "sampling_stratum": "HEALTHY_POPULATION" if i % 2 == 0 else "ERROR_OR_SLA_TAIL",
        }
        for i in range(20)
    ]
    traces_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    out_dir = tmp_path / "pack"
    sealed_key = tmp_path / "sealed" / "key.json"
    rc_exp = cli_main(
        [
            "sme-kit",
            "export",
            "--traces-jsonl",
            str(traces_path),
            "--out-dir",
            str(out_dir),
            "--sealed-key-out",
            str(sealed_key),
            "--rubric-id",
            "groundedness_4pt_v1",
            "--min-cases",
            "20",
        ]
    )
    assert rc_exp == 0
    manifest = SmeExportManifest.model_validate_json(capsys.readouterr().out)
    assert manifest.case_count == 20
    assert (out_dir / "rater_a_blind_workbench.html").is_file()

    score_by_tid = {r["trace_id"]: str(r["judge_ordinal_score"]) for r in rows}
    for slot in ("rater_a", "rater_b"):
        in_csv = out_dir / f"{slot}_blind_sheet.csv"
        done_csv = tmp_path / f"{slot}_done.csv"
        with in_csv.open("r", encoding="utf-8", newline="") as fin:
            reader = list(csv.DictReader(fin))
        with done_csv.open("w", encoding="utf-8", newline="") as fout:
            writer = csv.DictWriter(fout, fieldnames=list(reader[0].keys()))
            writer.writeheader()
            for r in reader:
                r["human_ordinal_score"] = score_by_tid[r["trace_id"]]
                writer.writerow(r)

    receipt_out = tmp_path / "receipt.json"
    sql_out = tmp_path / "merge.sql"
    rc_imp = cli_main(
        [
            "sme-kit",
            "import",
            "--rater-a-csv",
            str(tmp_path / "rater_a_done.csv"),
            "--rater-b-csv",
            str(tmp_path / "rater_b_done.csv"),
            "--rater-a-id",
            "alice_sme",
            "--rater-b-id",
            "bob_sme",
            "--sealed-key",
            str(sealed_key),
            "--export-manifest",
            str(out_dir / "export_manifest.json"),
            "--receipt-out",
            str(receipt_out),
            "--bq-sql-out",
            str(sql_out),
            "--min-cases",
            "20",
            "--risk-tier",
            "RL-3b",
        ]
    )
    assert rc_imp == 0
    receipt = SmeImportReceipt.model_validate_json(capsys.readouterr().out)
    assert receipt.calibration_status == "CALIBRATED"
    assert receipt.passes_irr_gate is True
    assert "MERGE INTO" in sql_out.read_text(encoding="utf-8")
