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
from bq_eval.core.engine.sme_kit import select_calibration_traces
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
        evaluation_date="2026-11-22",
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
            evaluation_date="2026-11-22",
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
            "judge_ordinal_score": 4 if i < 10 else 1,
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


def _sme_sample_row(
    i: int, *, app: str = "app-1", stratum: str = "HEALTHY_POPULATION", score: int = 4
) -> dict[str, object]:
    return {
        "trace_id": f"tr-{app}-{stratum}-{i:04d}",
        "apphub_application_id": app,
        "user_prompt": f"Prompt {i}",
        "retrieved_context": f"Ctx {i}",
        "final_response": f"Resp {i}",
        "judge_ordinal_score": score,
        "rule0_pass": True,
        "sampling_stratum": stratum,
        "rubric_version": "1.0",
        "judge_model_snapshot_id": "gemini-3.8-flash-001",
        "judge_prompt_sha256": "p" * 64,
    }


@pytest.mark.unit
def test_a2_sme_kit_stratified_weights_and_panel_guards() -> None:
    """`A-2`: stratified weights, single-app, class floor, provenance, expiry, and missing weights."""
    from bq_eval.core.engine.sme_kit import (
        SmeExportSpec,
        SmeImportDecisionInput,
        evaluate_blind_sme_import,
        prepare_blind_sme_export,
    )

    _row = _sme_sample_row

    # A-2a: 900/100 population (720/20 pass -> 0.74 true prevalence), sampled 50+50.
    pop_rows = [
        _row(i, stratum="HEALTHY_POPULATION", score=4 if i < 720 else 1) for i in range(900)
    ] + [_row(i, stratum="ERROR_OR_SLA_TAIL", score=4 if i < 20 else 1) for i in range(100)]
    prep = prepare_blind_sme_export(
        pop_rows,
        SmeExportSpec(
            rubric_id="groundedness_4pt_v1",
            min_cases=100,
            max_cases=100,
            exported_date="2026-11-01",
        ),
    )
    cases = prep.sealed_payload["cases"]
    perfect = {tid: int(meta["judge_ordinal_score"]) for tid, meta in cases.items()}
    rec = evaluate_blind_sme_import(
        SmeImportDecisionInput(
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            cases_map=cases,
            scores_a=perfect,
            scores_b=perfect,
            min_cases=100,
            risk_tier="RL-1",
            population_strata=prep.sealed_payload["population_strata"],
            sealed_validation_expiry_date=prep.sealed_payload["validation_expiry_date"],
            evaluation_date="2026-11-15",
        )
    )
    assert rec.calibration_status == "CALIBRATED"
    assert rec.calibrated_pass_rate == pytest.approx(0.74, abs=1e-4)

    # A-2f: legacy multi-stratum key missing population_strata fails closed.
    no_weights = evaluate_blind_sme_import(
        SmeImportDecisionInput(
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            cases_map=cases,
            scores_a=perfect,
            scores_b=perfect,
            min_cases=100,
            risk_tier="RL-1",
            population_strata=None,
            evaluation_date="2026-11-15",
        )
    )
    assert no_weights.calibration_status == "UNCALIBRATED"
    assert no_weights.calibrated_pass_rate is None

    # A-2b: 2 apps x 50 pooled fails closed.
    two_apps = {
        tid: ({**meta, "apphub_application_id": "app-1" if idx < 50 else "app-2"})
        for idx, (tid, meta) in enumerate(sorted(cases.items()))
    }
    assert (
        evaluate_blind_sme_import(
            SmeImportDecisionInput(
                rubric_id="groundedness_4pt_v1",
                passing_score=3,
                rater_a_id="alice_sme",
                rater_b_id="bob_sme",
                cases_map=two_apps,
                scores_a=perfect,
                scores_b=perfect,
                min_cases=100,
                risk_tier="RL-1",
                evaluation_date="2026-11-15",
            )
        ).calibration_status
        == "UNCALIBRATED"
    )

    # A-2c: 4 negatives per stratum (< 5 floor) fails closed on multi-stratum panel.
    low_neg_rows = [
        _row(
            i,
            stratum="HEALTHY_POPULATION" if i % 2 == 0 else "ERROR_OR_SLA_TAIL",
            score=4 if i < 12 else 1,
        )
        for i in range(20)
    ]
    prep_ln = prepare_blind_sme_export(
        low_neg_rows,
        SmeExportSpec(rubric_id="groundedness_4pt_v1", min_cases=20, exported_date="2026-11-01"),
    )
    ln_scores = {
        tid: int(m["judge_ordinal_score"]) for tid, m in prep_ln.sealed_payload["cases"].items()
    }
    assert (
        evaluate_blind_sme_import(
            SmeImportDecisionInput(
                rubric_id="groundedness_4pt_v1",
                passing_score=3,
                rater_a_id="alice_sme",
                rater_b_id="bob_sme",
                cases_map=prep_ln.sealed_payload["cases"],
                scores_a=ln_scores,
                scores_b=ln_scores,
                min_cases=20,
                risk_tier="RL-3b",
                population_strata=prep_ln.sealed_payload["population_strata"],
                evaluation_date="2026-11-15",
            )
        ).calibration_status
        == "UNCALIBRATED"
    )

    # A-2d (mixed snapshot) & A-2e (expired date cannot be extended by CLI override).
    first_tid = sorted(cases)[0]
    mixed_cases = {
        **cases,
        first_tid: {**cases[first_tid], "judge_model_snapshot_id": "other-snap"},
    }
    assert (
        evaluate_blind_sme_import(
            SmeImportDecisionInput(
                rubric_id="groundedness_4pt_v1",
                passing_score=3,
                rater_a_id="alice_sme",
                rater_b_id="bob_sme",
                cases_map=mixed_cases,
                scores_a=perfect,
                scores_b=perfect,
                min_cases=100,
                risk_tier="RL-1",
                population_strata=prep.sealed_payload["population_strata"],
                evaluation_date="2026-11-15",
            )
        ).calibration_status
        == "UNCALIBRATED"
    )
    expired = evaluate_blind_sme_import(
        SmeImportDecisionInput(
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            cases_map=cases,
            scores_a=perfect,
            scores_b=perfect,
            min_cases=100,
            risk_tier="RL-1",
            population_strata=prep.sealed_payload["population_strata"],
            sealed_validation_expiry_date="2025-04-01",
            validation_expiry_date="2099-01-01",
            evaluation_date="2026-12-28",
        )
    )
    assert expired.calibration_status == "UNCALIBRATED"
    assert any("expired" in r for r in expired.failure_reasons)


@pytest.mark.unit
def test_a3_m19d_sme_kit_null_text_discovery_and_splits(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`A-3`/`M19-D`: JSON null text rejection, discovery pack stratification, hygiene, & dev/test splits."""
    from bq_eval.core.engine.sme_kit import (
        SmeExportSpec,
        SmeImportDecisionInput,
        evaluate_blind_sme_import,
        prepare_blind_sme_export,
    )

    _row = _sme_sample_row
    # A-3: JSON null and omitted required text keys are both rejected identically.
    base_100 = [_row(i, score=4 if i < 50 else 1) for i in range(100)]
    for field in ("final_response", "user_prompt", "trace_id"):
        with_null = [*base_100[:99], {**base_100[99], field: None}]
        omitted = [*base_100[:99], {k: v for k, v in base_100[99].items() if k != field}]
        for variant in (with_null, omitted):
            with pytest.raises(ValueError, match="found 99"):
                prepare_blind_sme_export(
                    variant, SmeExportSpec(rubric_id="groundedness_4pt_v1", min_cases=100)
                )

    # M19-D: discovery pack stratifies structurally, drops QUARANTINE_HOPELESS, and refuses CALIBRATED.
    disc_rows = [
        {
            **_row(i, score=4 if i % 2 == 0 else 1),
            "turn_count": (i % 7) + 1,
            "tool_step_count": i % 6,
            "tail_root_cause": "HTTP_429" if i % 5 == 0 else "",
            "write_flag": i % 2 == 0,
            "hygiene_disposition": "QUARANTINE_HOPELESS" if i < 2 else "CLEAN",
        }
        for i in range(40)
    ]
    disc_path = tmp_path / "disc.jsonl"
    disc_path.write_text("\n".join(json.dumps(r) for r in disc_rows) + "\n", encoding="utf-8")
    disc_key = tmp_path / "disc_key.json"
    assert (
        cli_main(
            [
                "sme-kit",
                "export",
                "--traces-jsonl",
                str(disc_path),
                "--out-dir",
                str(tmp_path / "disc_pack"),
                "--sealed-key-out",
                str(disc_key),
                "--rubric-id",
                "groundedness_4pt_v1",
                "--discovery-pack",
            ]
        )
        == 0
    )
    disc_manifest = SmeExportManifest.model_validate_json(capsys.readouterr().out)
    assert 20 <= disc_manifest.case_count <= 30
    disc_sealed = json.loads(disc_key.read_text(encoding="utf-8"))
    assert disc_sealed["pack_mode"] == "discovery"
    assert disc_sealed["hygiene_counts"] == {"CLEAN": 38, "QUARANTINE_HOPELESS": 2}
    assert "tr-app-1-HEALTHY_POPULATION-0000" not in disc_sealed["cases"]
    disc_scores = {tid: int(m["judge_ordinal_score"]) for tid, m in disc_sealed["cases"].items()}
    assert (
        evaluate_blind_sme_import(
            SmeImportDecisionInput(
                rubric_id="groundedness_4pt_v1",
                passing_score=3,
                rater_a_id="alice_sme",
                rater_b_id="bob_sme",
                cases_map=disc_sealed["cases"],
                scores_a=disc_scores,
                scores_b=disc_scores,
                min_cases=20,
                risk_tier="RL-3b",
                pack_mode="discovery",
                evaluation_date="2026-12-28",
            )
        ).calibration_status
        == "UNCALIBRATED"
    )

    # M19-D: JUDGE_DEV / JUDGE_TEST split isolates JUDGE_TEST confusion matrix & AC2.
    split_rows = [_row(i, score=4 if i % 2 == 0 else 1) for i in range(40)]
    prep_sp = prepare_blind_sme_export(
        split_rows,
        SmeExportSpec(
            rubric_id="groundedness_4pt_v1",
            min_cases=40,
            max_cases=40,
            dev_split_pct=25,
            exported_date="2026-11-01",
        ),
    )
    sp_cases = prep_sp.sealed_payload["cases"]
    sp_scores = {tid: int(m["judge_ordinal_score"]) for tid, m in sp_cases.items()}
    # Flip JUDGE_DEV human labels to opposite; JUDGE_TEST calibration must remain unaffected.
    flipped_dev = {
        tid: (5 - sc if sp_cases[tid]["calibration_split"] == "JUDGE_DEV" else sc)
        for tid, sc in sp_scores.items()
    }
    rec_sp = evaluate_blind_sme_import(
        SmeImportDecisionInput(
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            cases_map=sp_cases,
            scores_a=flipped_dev,
            scores_b=flipped_dev,
            min_cases=40,
            risk_tier="RL-3b",
            population_strata=prep_sp.sealed_payload["population_strata"],
            evaluation_date="2026-11-15",
        )
    )
    assert rec_sp.judge_dev_trace_count == 10
    assert rec_sp.judge_test_trace_count == 30
    assert rec_sp.confusion_matrix.total == 30
    assert rec_sp.calibration_status == "CALIBRATED"


def _run_pub1_import_and_execute(
    tmp_path: Path,
    tag: str,
    rows: list[dict[str, object]],
    scores_by_tid: dict[str, int],
    *,
    discovery_pack: bool = False,
) -> tuple[dict[str, object], str, int, int, float | None]:
    rubric_id = "groundedness_4pt_v1"
    traces_jsonl = tmp_path / f"{tag}.jsonl"
    traces_jsonl.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    pack_dir = tmp_path / f"{tag}_pack"
    sealed_path = tmp_path / f"{tag}_sealed.json"
    export_blind_sme_kit(
        traces_jsonl=traces_jsonl,
        out_dir=pack_dir,
        sealed_key_out=sealed_path,
        rubric_id=rubric_id,
        min_cases=len(rows),
        max_cases=len(rows),
        exported_date="2026-11-01",
        discovery_pack=discovery_pack,
    )
    ra_csv = pack_dir / "rater_a_blind_sheet.csv"
    rb_csv = pack_dir / "rater_b_blind_sheet.csv"
    _complete_blind_csv(ra_csv, scores_by_tid, "rater_a")
    _complete_blind_csv(rb_csv, scores_by_tid, "rater_b")
    sql_path = tmp_path / f"{tag}_merge.sql"
    receipt = import_blind_sme_annotations(
        rater_a_csv=ra_csv,
        rater_b_csv=rb_csv,
        rater_a_id="alice_sme",
        rater_b_id="bob_sme",
        sealed_key_path=sealed_path,
        receipt_out=tmp_path / f"{tag}_receipt.json",
        bq_sql_out=sql_path,
        project_id="test-proj",
        dataset_id="agent_eval",
        min_cases=len(rows),
        risk_tier="RL-1",
        evaluation_date="2026-11-22",
    )
    sql_text = sql_path.read_text(encoding="utf-8")
    cfg = RunnerConfig(
        current_date_utc="2026-11-22",
        current_timestamp_utc="2026-11-22T12:00:00+00:00",
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        runner.execute_script(sql_text.replace("`test-proj.agent_eval.", "`agent_eval."))
        row_count = int(
            str(runner.query("SELECT COUNT(*) AS c FROM `agent_eval.sme_labels`").rows[0]["c"])
        )
        metrics = runner.query(
            "SELECT opairs, bca FROM `agent_eval.v_eval_calibration_metrics` "
            "WHERE rubric_id = 'groundedness_4pt_v1'"
        ).rows
        if not metrics:
            return receipt, sql_text, row_count, 0, None
        return (
            receipt,
            sql_text,
            row_count,
            int(str(metrics[0]["opairs"])),
            float(str(metrics[0]["bca"])),
        )


@pytest.mark.sql_runner
def test_pub1_import_excludes_tuning_and_discovery_from_report_and_sql(tmp_path: Path) -> None:
    """`PUB-1`: 120 test + 40 disagreeing tuning -> 120/100%; 160 unsplit control -> 160/100%; discovery -> 0 rows."""
    split_rows = [
        {
            **_sme_sample_row(i, app="pub1-app", score=4 if i % 2 == 0 else 1),
            "calibration_split": "JUDGE_TEST" if i < 120 else "JUDGE_DEV",
        }
        for i in range(160)
    ]
    split_scores = {
        str(r["trace_id"]): (
            int(str(r["judge_ordinal_score"]))
            if r["calibration_split"] == "JUDGE_TEST"
            else 5 - int(str(r["judge_ordinal_score"]))
        )
        for r in split_rows
    }
    rec_split, sql_split, n_rows, opairs, bca = _run_pub1_import_and_execute(
        tmp_path, "split", split_rows, split_scores
    )
    assert rec_split["calibration_status"] == "CALIBRATED"
    assert rec_split["judge_test_trace_count"] == 120
    assert rec_split["judge_dev_trace_count"] == 40
    assert rec_split["binary_cutpoint_agreement"] == pytest.approx(1.0)
    cm = rec_split["confusion_matrix"]
    assert isinstance(cm, dict) and sum(int(cm[k]) for k in ("tp", "fn", "tn", "fp")) == 120
    assert (n_rows, opairs) == (120, 120)
    assert bca == pytest.approx(1.0)
    assert "tr-pub1-app-HEALTHY_POPULATION-0120" not in sql_split

    ctrl_rows = [
        _sme_sample_row(i, app="pub1-app", score=4 if i % 2 == 0 else 1) for i in range(160)
    ]
    ctrl_scores = {str(r["trace_id"]): int(str(r["judge_ordinal_score"])) for r in ctrl_rows}
    rec_ctrl, _, c_rows, c_opairs, c_bca = _run_pub1_import_and_execute(
        tmp_path, "ctrl", ctrl_rows, ctrl_scores
    )
    assert rec_ctrl["calibration_status"] == "CALIBRATED"
    assert rec_ctrl["binary_cutpoint_agreement"] == pytest.approx(1.0)
    assert (c_rows, c_opairs) == (160, 160)
    assert c_bca == pytest.approx(1.0)

    disc_rows = [
        _sme_sample_row(i, app="pub1-app", score=4 if i % 2 == 0 else 1) for i in range(24)
    ]
    disc_scores = {str(r["trace_id"]): int(str(r["judge_ordinal_score"])) for r in disc_rows}
    rec_disc, sql_disc, d_rows, d_opairs, _ = _run_pub1_import_and_execute(
        tmp_path, "disc", disc_rows, disc_scores, discovery_pack=True
    )
    assert rec_disc["calibration_status"] == "UNCALIBRATED"
    assert "MERGE INTO" not in sql_disc
    assert (d_rows, d_opairs) == (0, 0)
    with open_silver_gold_runner(RunnerConfig(default_dataset="agent_eval")) as seeded:
        seeded.execute_script(sql_split.replace("`test-proj.agent_eval.", "`agent_eval."))
        seeded.execute_script(sql_disc.replace("`test-proj.agent_eval.", "`agent_eval."))
        assert (
            int(str(seeded.query("SELECT COUNT(*) AS c FROM `agent_eval.sme_labels`").rows[0]["c"]))
            == 120
        )

    # All-JUDGE_DEV panel must not leak tuning rows into report confusion matrix or SQL.
    dev_rows = [
        {**_sme_sample_row(i, app="pub1-app", score=4), "calibration_split": "JUDGE_DEV"}
        for i in range(40)
    ]
    dev_scores = {str(r["trace_id"]): 1 for r in dev_rows}
    rec_dev, sql_dev, dev_sql_rows, _, _ = _run_pub1_import_and_execute(
        tmp_path, "alldev", dev_rows, dev_scores
    )
    assert rec_dev["calibration_status"] == "UNCALIBRATED"
    assert rec_dev["confusion_matrix"] == {"tp": 0, "fn": 0, "tn": 0, "fp": 0}
    assert rec_dev["binary_cutpoint_agreement"] == 0.0
    assert (rec_dev["judge_dev_trace_count"], rec_dev["judge_test_trace_count"]) == (40, 0)
    assert "MERGE INTO" not in sql_dev and dev_sql_rows == 0

    r0_cases = {
        "t-pass": {"rule0_pass": True, "calibration_split": "JUDGE_TEST"},
        "t-fail": {"rule0_pass": False, "calibration_split": "JUDGE_TEST"},
        "d-fail": {"rule0_pass": False, "calibration_split": "JUDGE_DEV"},
    }
    sel = select_calibration_traces(sorted(r0_cases), r0_cases)
    assert sel.eligible_traces == ("t-pass",)
    assert sel.sql_traces == ("t-fail", "t-pass")
