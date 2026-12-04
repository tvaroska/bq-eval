"""Blind dual-human SME calibration kit (`M19-3`: `T-11`, `T-12`, `T-16`) & deploy branch guards (`T-13`, `T-17`)."""

from __future__ import annotations

import csv
import hashlib
import json
import re
import subprocess
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from bq_eval.cli.bootstrap_cmd import _run_gcp_dry_run
from bq_eval.core.contract.otel import OTelGenAISpanRecord, ServingTrafficType
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.engine.calibration import (
    evaluate_calibration_agreement_gate,
    rogan_gladen_calibrate,
)
from bq_eval.core.engine.cost import compute_span_burndown_tokens, compute_span_cost_usd
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from bq_eval.deploy.engine.bq_client import (
    apply_bootstrap_statements,
    apply_dataset_routine_authorizations,
    bq_cli_query_runner,
    ensure_observability_traces_link,
    format_bq_job_labels,
)
from scripts.blind_sme_kit import (
    export_blind_sme_kit,
    import_blind_sme_annotations,
)
from scripts.blind_sme_kit import (
    main as blind_kit_main,
)
from scripts.empirical_proof import validate_human_rater_id
from scripts.run_m16_live_proof import redact_and_shuffle_traces
from tests.conftest import REPO_ROOT, open_runner_for_spans

pytestmark = pytest.mark.sql_runner


def _write_judged_traces_jsonl(path: Path, count: int = 12) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for i in range(count):
        is_trap = i >= (count // 2)
        rows.append(
            {
                "trace_id": f"tr-sme-{i:03d}",
                "apphub_application_id": "kyc-address-verification",
                "rule0_pass": i < (count - 1),
                "user_prompt": f"Verify kyc-s2trap-0{i} residential address."
                if is_trap
                else f"Verify kyc-clean-0{i} utility bill.",
                "retrieved_context": f"Applicant doc #{i}",
                "final_response": "Rejected trap." if is_trap else "Approved street address.",
                "judge_ordinal_score": 1 if is_trap else 4,
                "reasoning_trace": "SECRET_JUDGE_REASONING_MUST_NOT_LEAK",
            }
        )
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    return rows


def _fill_blind_csv(
    src_csv: Path,
    dst_csv: Path,
    score_by_trace: Mapping[str, object],
) -> None:
    with src_csv.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
        fieldnames = list(rows[0].keys())
    out_rows: list[dict[str, object]] = []
    for row in rows:
        tid = str(row["trace_id"])
        if tid not in score_by_trace:
            continue
        updated = dict(row)
        updated["human_ordinal_score"] = score_by_trace[tid]
        out_rows.append(updated)
    with dst_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(out_rows)


def test_blind_import_rejects_duplicate_same_sheet_dropped_and_tampered_key(
    tmp_path: Path,
) -> None:
    """`T-11`: Blind kit prevents judge leakage and rejects same-sheet, duplicate, dropped, and tampered inputs."""
    traces_jsonl = tmp_path / "judged_traces.jsonl"
    _write_judged_traces_jsonl(traces_jsonl, count=12)
    pack_dir = tmp_path / "blind_pack"
    sealed_key = tmp_path / "sealed" / "sealed_key.json"

    with pytest.raises(ValueError, match="outside out_dir"):
        export_blind_sme_kit(
            traces_jsonl=traces_jsonl,
            out_dir=pack_dir,
            sealed_key_out=pack_dir / "leaked_key.json",
            min_cases=10,
        )

    manifest = export_blind_sme_kit(
        traces_jsonl=traces_jsonl,
        out_dir=pack_dir,
        sealed_key_out=sealed_key,
        min_cases=12,
    )
    assert manifest["case_count"] == 12
    sheet_a = pack_dir / "rater_a_blind_sheet.csv"
    sheet_b = pack_dir / "rater_b_blind_sheet.csv"
    html_a = (pack_dir / "rater_a_blind_workbench.html").read_text(encoding="utf-8")
    for text in (sheet_a.read_text(encoding="utf-8"), sheet_b.read_text(encoding="utf-8"), html_a):
        assert "SECRET_JUDGE_REASONING_MUST_NOT_LEAK" not in text
        assert "judge_ordinal_score" not in text
        assert "kyc-s2trap" not in text
        assert "kyc-clean" not in text

    with sheet_a.open("r", encoding="utf-8", newline="") as fa:
        order_a = [r["trace_id"] for r in csv.DictReader(fa)]
    with sheet_b.open("r", encoding="utf-8", newline="") as fb:
        order_b = [r["trace_id"] for r in csv.DictReader(fb)]
    assert order_a != order_b

    scores_ok = {f"tr-sme-{i:03d}": (1 if i >= 6 else 4) for i in range(12)}
    done_a = tmp_path / "done_a.csv"
    done_b = tmp_path / "done_b.csv"
    _fill_blind_csv(sheet_a, done_a, scores_ok)
    _fill_blind_csv(sheet_b, done_b, scores_ok)

    with pytest.raises(ValueError, match="same file"):
        import_blind_sme_annotations(
            rater_a_csv=done_a,
            rater_b_csv=done_a,
            rater_a_id="alice_sme",
            rater_b_id="carol_sme",
            sealed_key_path=sealed_key,
            receipt_out=tmp_path / "r.json",
            min_cases=12,
        )

    same_bytes = tmp_path / "copy_a.csv"
    same_bytes.write_bytes(done_a.read_bytes())
    with pytest.raises(ValueError, match="identical file contents"):
        import_blind_sme_annotations(
            rater_a_csv=done_a,
            rater_b_csv=same_bytes,
            rater_a_id="alice_sme",
            rater_b_id="carol_sme",
            sealed_key_path=sealed_key,
            receipt_out=tmp_path / "r.json",
            min_cases=12,
        )

    dup_csv = tmp_path / "dup_a.csv"
    lines = done_a.read_text(encoding="utf-8").splitlines()
    dup_csv.write_text("\n".join([*lines, lines[1]]) + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate trace_id"):
        import_blind_sme_annotations(
            rater_a_csv=dup_csv,
            rater_b_csv=done_b,
            rater_a_id="alice_sme",
            rater_b_id="carol_sme",
            sealed_key_path=sealed_key,
            receipt_out=tmp_path / "r.json",
            min_cases=12,
        )

    dropped_csv = tmp_path / "dropped_b.csv"
    _fill_blind_csv(sheet_b, dropped_csv, {k: v for k, v in scores_ok.items() if k != "tr-sme-000"})
    with pytest.raises(ValueError, match="case mismatch vs sealed key"):
        import_blind_sme_annotations(
            rater_a_csv=done_a,
            rater_b_csv=dropped_csv,
            rater_a_id="alice_sme",
            rater_b_id="carol_sme",
            sealed_key_path=sealed_key,
            receipt_out=tmp_path / "r.json",
            min_cases=12,
        )

    with pytest.raises(ValueError, match="Tampered sealed key"):
        import_blind_sme_annotations(
            rater_a_csv=done_a,
            rater_b_csv=done_b,
            rater_a_id="alice_sme",
            rater_b_id="carol_sme",
            sealed_key_path=sealed_key,
            receipt_out=tmp_path / "r.json",
            min_cases=12,
            expected_sealed_key_sha256="0" * 64,
        )

    tampered_key = tmp_path / "tampered_key.json"
    tampered_obj = json.loads(sealed_key.read_text(encoding="utf-8"))
    tampered_obj["cases"]["tr-sme-000"]["judge_ordinal_score"] = 2
    tampered_key.write_text(json.dumps(tampered_obj), encoding="utf-8")
    with pytest.raises(ValueError, match="Tampered sealed key"):
        import_blind_sme_annotations(
            rater_a_csv=done_a,
            rater_b_csv=done_b,
            rater_a_id="alice_sme",
            rater_b_id="carol_sme",
            sealed_key_path=tampered_key,
            receipt_out=tmp_path / "r.json",
            min_cases=12,
            export_manifest_path=pack_dir / "export_manifest.json",
        )


def test_blind_import_receipt_values_and_negative_result(tmp_path: Path) -> None:
    """`T-12`: Calibrates full judged population and persists auditable `UNCALIBRATED` receipts when judges fail."""
    traces_jsonl = tmp_path / "traces_20.jsonl"
    _write_judged_traces_jsonl(traces_jsonl, count=20)
    pack_dir = tmp_path / "pack_20"
    sealed_key = tmp_path / "sealed_20.json"
    export_blind_sme_kit(
        traces_jsonl=traces_jsonl,
        out_dir=pack_dir,
        sealed_key_out=sealed_key,
        min_cases=20,
    )

    agree_scores = {f"tr-sme-{i:03d}": (1 if i >= 10 else 4) for i in range(20)}
    done_a = tmp_path / "agree_a.csv"
    done_b = tmp_path / "agree_b.csv"
    _fill_blind_csv(pack_dir / "rater_a_blind_sheet.csv", done_a, agree_scores)
    _fill_blind_csv(pack_dir / "rater_b_blind_sheet.csv", done_b, agree_scores)

    pos_receipt_path = tmp_path / "pos_receipt.json"
    pos_receipt = import_blind_sme_annotations(
        rater_a_csv=done_a,
        rater_b_csv=done_b,
        rater_a_id="abbott_sme",
        rater_b_id="talbot_risk",
        sealed_key_path=sealed_key,
        receipt_out=pos_receipt_path,
        min_cases=20,
        export_manifest_path=pack_dir / "export_manifest.json",
        population_pass_rate=0.82,
        population_sample_size=250,
        risk_tier="RL-3b",
    )
    # Defaulting risk_tier to RL-1 fails closed when only 20 pairs are present (`A-25`).
    rl1_default_receipt = import_blind_sme_annotations(
        rater_a_csv=done_a,
        rater_b_csv=done_b,
        rater_a_id="abbott_sme",
        rater_b_id="talbot_risk",
        sealed_key_path=sealed_key,
        receipt_out=tmp_path / "rl1_default_receipt.json",
        min_cases=20,
        export_manifest_path=pack_dir / "export_manifest.json",
        population_pass_rate=0.82,
        population_sample_size=250,
    )
    assert rl1_default_receipt["risk_tier"] == "RL-1"
    assert rl1_default_receipt["calibration_status"] == "UNCALIBRATED"
    assert rl1_default_receipt["passes_irr_gate"] is False
    assert pos_receipt_path.is_file()
    assert pos_receipt["calibration_status"] == "CALIBRATED"
    assert pos_receipt["passes_irr_gate"] is True
    assert pos_receipt["population_sample_size"] == 250
    assert pos_receipt["population_pass_rate"] == pytest.approx(0.82)
    assert pos_receipt["calibrated_pass_rate"] == pytest.approx(0.82, abs=1e-6)
    assert pos_receipt["rule0_passing_trace_count"] == 19

    # Invert human labels against judge -> humans agree 100%, judge fails AC2 & cut-point, receipt STILL written!
    disagree_scores = {f"tr-sme-{i:03d}": (4 if i >= 10 else 1) for i in range(20)}
    neg_a = tmp_path / "neg_a.csv"
    neg_b = tmp_path / "neg_b.csv"
    _fill_blind_csv(pack_dir / "rater_a_blind_sheet.csv", neg_a, disagree_scores)
    _fill_blind_csv(pack_dir / "rater_b_blind_sheet.csv", neg_b, disagree_scores)

    neg_receipt_path = tmp_path / "neg_receipt.json"
    rc = blind_kit_main(
        [
            "import",
            "--rater-a-csv",
            str(neg_a),
            "--rater-b-csv",
            str(neg_b),
            "--rater-a-id",
            "abbott_sme",
            "--rater-b-id",
            "talbot_risk",
            "--sealed-key",
            str(sealed_key),
            "--receipt-out",
            str(neg_receipt_path),
            "--min-cases",
            "20",
        ]
    )
    assert rc == 0
    neg_receipt = json.loads(neg_receipt_path.read_text(encoding="utf-8"))
    assert neg_receipt["calibration_status"] == "UNCALIBRATED"
    assert neg_receipt["passes_irr_gate"] is False
    assert neg_receipt["calibrated_pass_rate"] is None
    assert neg_receipt["human_vs_human_ac2"] == pytest.approx(1.0)
    assert neg_receipt["binary_cutpoint_agreement"] == pytest.approx(0.0)
    assert len(neg_receipt["failure_reasons"]) >= 2


def test_blind_kit_merge_updates_and_strict_inputs(tmp_path: Path) -> None:
    """`T-16`: Explicit human allow-list, strict 1..4 integer parsing, full-file deterministic sampling, and `MERGE` upsert."""
    assert validate_human_rater_id("abbott_sme") == "abbott_sme"
    assert validate_human_rater_id("talbot_risk") == "talbot_risk"
    for synthetic_id in ("gemini_bot_1", "llm_rater", "judge-01", "autorater.v2", "a"):
        with pytest.raises(ValueError, match="non-human/synthetic"):
            validate_human_rater_id(synthetic_id)

    traces_a = tmp_path / "order_a.jsonl"
    traces_b = tmp_path / "order_b.jsonl"
    raw_rows = _write_judged_traces_jsonl(traces_a, count=25)
    traces_b.write_text("".join(json.dumps(r) + "\n" for r in reversed(raw_rows)), encoding="utf-8")

    key_1 = tmp_path / "k1.json"
    key_2 = tmp_path / "k2.json"
    export_blind_sme_kit(
        traces_jsonl=traces_a,
        out_dir=tmp_path / "p1",
        sealed_key_out=key_1,
        min_cases=12,
        max_cases=12,
    )
    export_blind_sme_kit(
        traces_jsonl=traces_b,
        out_dir=tmp_path / "p2",
        sealed_key_out=key_2,
        min_cases=12,
        max_cases=12,
    )
    sealed_cases = json.loads(key_1.read_text(encoding="utf-8"))["cases"]
    assert set(sealed_cases) == set(json.loads(key_2.read_text(encoding="utf-8"))["cases"])

    bad_float_csv = tmp_path / "bad_float.csv"
    good_b_csv = tmp_path / "good_b.csv"
    base_scores: dict[str, int] = dict.fromkeys(sealed_cases, 4)
    first_tid = sorted(sealed_cases)[0]
    _fill_blind_csv(
        tmp_path / "p1" / "rater_a_blind_sheet.csv",
        bad_float_csv,
        {**base_scores, first_tid: "3.5"},
    )
    _fill_blind_csv(tmp_path / "p1" / "rater_b_blind_sheet.csv", good_b_csv, base_scores)
    with pytest.raises(ValueError, match="Invalid non-integer ordinal score"):
        import_blind_sme_annotations(
            rater_a_csv=bad_float_csv,
            rater_b_csv=good_b_csv,
            rater_a_id="abbott_sme",
            rater_b_id="talbot_risk",
            sealed_key_path=key_1,
            receipt_out=tmp_path / "bad.json",
            min_cases=12,
        )

    # Ensure rule0_pass=False case is in the merged SQL and execute MERGE twice on OfflineSqlRunner!
    traces_12 = tmp_path / "traces_12.jsonl"
    _write_judged_traces_jsonl(traces_12, count=12)
    key_12 = tmp_path / "k12.json"
    pack_12 = tmp_path / "p12"
    export_blind_sme_kit(
        traces_jsonl=traces_12,
        out_dir=pack_12,
        sealed_key_out=key_12,
        min_cases=12,
    )
    scores_v1 = {f"tr-sme-{i:03d}": (1 if i >= 6 else 4) for i in range(12)}
    done_a1 = tmp_path / "a1.csv"
    done_b1 = tmp_path / "b1.csv"
    _fill_blind_csv(pack_12 / "rater_a_blind_sheet.csv", done_a1, scores_v1)
    _fill_blind_csv(pack_12 / "rater_b_blind_sheet.csv", done_b1, scores_v1)
    sql_v1 = tmp_path / "merge_v1.sql"
    import_blind_sme_annotations(
        rater_a_csv=done_a1,
        rater_b_csv=done_b1,
        rater_a_id="abbott_sme",
        rater_b_id="talbot_risk",
        sealed_key_path=key_12,
        receipt_out=tmp_path / "r1.json",
        bq_sql_out=sql_v1,
        project_id="test-proj",
        dataset_id="agent_eval",
        min_cases=12,
    )

    scores_v2 = {**scores_v1, "tr-sme-000": 2}
    done_a2 = tmp_path / "a2.csv"
    _fill_blind_csv(pack_12 / "rater_a_blind_sheet.csv", done_a2, scores_v2)
    sql_v2 = tmp_path / "merge_v2.sql"
    import_blind_sme_annotations(
        rater_a_csv=done_a2,
        rater_b_csv=done_b1,
        rater_a_id="abbott_sme",
        rater_b_id="talbot_risk",
        sealed_key_path=key_12,
        receipt_out=tmp_path / "r2.json",
        bq_sql_out=sql_v2,
        project_id="test-proj",
        dataset_id="agent_eval",
        min_cases=12,
    )

    with open_runner_for_spans() as runner:
        runner.register_sql(sql_v1.read_text(encoding="utf-8"))
        runner.register_sql(sql_v2.read_text(encoding="utf-8"))
        rows = {
            str(r["trace_id"]): r
            for r in runner.query(
                "SELECT trace_id, rule0_pass, human_ordinal_score, rater_a_score, rater_b_score "
                "FROM `agent_eval.sme_labels`"
            ).rows
        }
    assert len(rows) == 12
    assert int(str(rows["tr-sme-000"]["human_ordinal_score"])) == 2
    assert int(str(rows["tr-sme-000"]["rater_a_score"])) == 2
    assert int(str(rows["tr-sme-000"]["rater_b_score"])) == 4
    assert bool(rows["tr-sme-011"]["rule0_pass"]) is False
    assert bool(rows["tr-sme-000"]["rule0_pass"]) is True


def _assert_shape3_standin_and_endpoint_overrides() -> None:
    shape3_sqls: list[str] = []

    def _shape3_empty_fallback(
        cmd: list[str], **kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        sql_in = str(kwargs.get("input", ""))
        shape3_sqls.append(sql_in)
        if sql_in.startswith("CREATE EXTERNAL TABLE"):
            return subprocess.CompletedProcess(
                args=cmd,
                returncode=1,
                stdout="",
                stderr="Cannot query hive partitioned data for table shape3_payloads without any associated files.",
            )
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

    assert (
        apply_bootstrap_statements(
            "demo-proj",
            [
                (
                    "silver/shape3.sql#1",
                    "CREATE EXTERNAL TABLE `demo-proj.silver_restricted.shape3_payloads`",
                )
            ],
            apply_silver_routine_auth=False,
            which_fn=lambda _: "/usr/bin/bq",
            run_cmd=_shape3_empty_fallback,
        )
        == []
    )
    assert len(shape3_sqls) == 2
    assert (
        "CREATE TABLE IF NOT EXISTS `demo-proj.silver_restricted.shape3_payloads`" in shape3_sqls[1]
    )

    ep_report, ep_stmts = validate_bootstrap_offline(
        mode="gold",
        project_id="demo-proj",
        flash_judge_endpoint="gemini-2.5-flash",
        argon_judge_endpoint="gemini-2.5-pro",
    )
    assert ep_report.passed
    step2_models = [s for lbl, s in ep_stmts if lbl.startswith("gold/regional/local_judges.sql#")][
        :2
    ]
    assert "endpoint = 'gemini-2.5-flash'" in step2_models[0]
    assert "endpoint = 'gemini-2.5-pro'" in step2_models[1]
    with pytest.raises(ValueError, match="flash_judge_endpoint"):
        validate_bootstrap_offline(mode="gold", flash_judge_endpoint="bad endpoint!")


def test_blind_kit_and_apply_failure_branches() -> None:
    """`T-13` / `T-17`: Exercise CLI/deploy failure branches via injected callables (zero `patch(`) and mutant boundaries."""
    assert format_bq_job_labels({"env": "test"}) == ("--label=env:test", "--label=workload:bq-eval")
    with pytest.raises(ValueError, match="Invalid BigQuery job label"):
        format_bq_job_labels({"BAD KEY!": "val"})

    missing_runner = bq_cli_query_runner("demo-proj", which_fn=lambda _: None)
    with pytest.raises(OSError, match="not found on PATH"):
        missing_runner("SELECT 1")

    benign_runner = bq_cli_query_runner(
        "demo-proj",
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda *_, **__: subprocess.CompletedProcess(
            args=["bq"],
            returncode=0,
            stdout="Waiting on bqjob_r123 ... Current status: DONE\n",
            stderr="",
        ),
    )
    assert benign_runner("SELECT 1") == []

    bad_json_runner = bq_cli_query_runner(
        "demo-proj",
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda *_, **__: subprocess.CompletedProcess(
            args=["bq"], returncode=0, stdout="UNEXPECTED_BANNER", stderr=""
        ),
    )
    with pytest.raises(ValueError, match="Unexpected non-JSON"):
        bad_json_runner("SELECT 1")

    assert ensure_observability_traces_link("demo-proj", which_fn=lambda _: None) != []
    link_fail = ensure_observability_traces_link(
        "demo-proj",
        which_fn=lambda _: "/usr/bin/gcloud",
        run_cmd=lambda *_, **__: subprocess.CompletedProcess(
            args=["gcloud"], returncode=1, stdout="", stderr="permission denied"
        ),
    )
    assert any("settings update failed" in e for e in link_fail)

    captured_updates: list[dict[str, object]] = []

    def _fake_auth_cmd(cmd: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        if "show" in cmd:
            meta = {
                "access": [
                    {"role": "OWNER", "userByEmail": "owner@example.invalid"},
                    {
                        "routine": {
                            "projectId": "demo-proj",
                            "datasetId": "silver_open",
                            "routineId": "spans",
                        }
                    },
                ]
            }
            return subprocess.CompletedProcess(
                args=cmd, returncode=0, stdout=json.dumps(meta), stderr=""
            )
        src_arg = next(a for a in cmd if a.startswith("--source="))
        src_path = Path(src_arg.split("=", 1)[1])
        captured_updates.append(json.loads(src_path.read_text(encoding="utf-8")))
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

    auth_errs = apply_dataset_routine_authorizations(
        "demo-proj",
        {"obs_traces": [("demo-proj", "silver_open", "spans")]},
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=_fake_auth_cmd,
    )
    assert auth_errs == []
    assert len(captured_updates[0]["access"]) == 2  # type: ignore[arg-type]

    stop_calls: list[str] = []

    def _fail_first_apply(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        stop_calls.append(str(kwargs.get("input", "")))
        return subprocess.CompletedProcess(args=cmd, returncode=1, stdout="", stderr="syntax error")

    apply_errs = apply_bootstrap_statements(
        "demo-proj",
        [("stmt#1", "SELECT 1"), ("stmt#2", "SELECT 2")],
        apply_silver_routine_auth=False,
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=_fail_first_apply,
    )
    assert len(stop_calls) == 1
    assert any("stmt#1" in e for e in apply_errs)
    _assert_shape3_standin_and_endpoint_overrides()

    dry_errs = _run_gcp_dry_run(
        "demo-proj",
        [("ddl#1", "CREATE SCHEMA IF NOT EXISTS `s`"), ("view#1", "SELECT 1")],
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda cmd, **_: subprocess.CompletedProcess(
            args=cmd, returncode=1, stdout="", stderr="dry-run rejected"
        ),
    )
    assert len(dry_errs) == 1 and "view#1" in dry_errs[0]

    redacted = redact_and_shuffle_traces(
        [
            {
                "trace_id": "raw-tr-1001",
                "outcome_id": "raw-out-1001",
                "context_id": "raw-ctx-1001",
                "user_prompt": "Check kyc-s2trap-99 for raw-tr-1001 context=raw-ctx-1001",
                "retrieved_context": '{"context_id": "raw-ctx-1001"}',
                "final_response": "Outcome raw-out-1001 rejected",
                "judge_ordinal_score": 1,
                "reasoning_trace": "secret",
            }
        ]
    )
    assert "judge_ordinal_score" not in redacted[0]
    assert "reasoning_trace" not in redacted[0]
    assert redacted[0]["trace_id"].startswith("tr-opaque-")
    assert "raw-tr-1001" not in redacted[0]["user_prompt"]
    assert "kyc-s2trap-99" not in redacted[0]["user_prompt"]

    # Mutant boundaries on `otel` token semantics (`input + cache_read > 200K`) and risk-tier gates
    t0 = datetime(2026, 11, 22, 12, 0, 0, tzinfo=UTC)
    otel_span = OTelGenAISpanRecord(
        trace_id="tr-otel-sem",
        span_id="sp-otel-sem",
        start_time=t0,
        end_time=t0 + timedelta(seconds=1),
        latency_ms=1000.0,
        model_name="gemini-3.8-flash",
        token_semantics="otel",  # noqa: S106
        input_tokens=50_000,
        cached_input_tokens=160_000,
        output_tokens=1_000,
        serving_traffic_type=ServingTrafficType.PRIORITY,
    )
    assert otel_span.prompt_context_tokens == 210_000
    assert compute_span_burndown_tokens(otel_span) == pytest.approx(
        50_000 * 2.0 + 160_000 * 0.2 + 1_000 * 7.5
    )
    assert compute_span_cost_usd(otel_span) == pytest.approx(
        1.8 * ((50_000 * 0.30 + 160_000 * 0.030 + 1_000 * 2.25) / 1e6)
    )

    rl1_gate = evaluate_calibration_agreement_gate(
        [4] * 10 + [1] * 10, [4] * 10 + [1] * 10, risk_tier="RL-1"
    )
    assert rl1_gate.passes_irr_gate is False
    assert rl1_gate.required_pairs == 100
    with pytest.raises(ValueError, match=">= 100"):
        rogan_gladen_calibrate(
            0.8,
            50,
            ConfusionMatrix(tp=10, fn=0, tn=10, fp=0),
            risk_tier="RL-1",
        )


def test_committed_blind_traces_resist_dictionary(tmp_path: Path) -> None:
    """`T-19`: Committed anonymized traces use random tokens (0 dictionary reversals) and rater sheets scrub `redacted-*`."""
    anon_path = REPO_ROOT / "benchmarks" / "results" / "m16_anonymized_traces_100.jsonl"
    text = anon_path.read_text(encoding="utf-8")
    tokens = set(re.findall(r"(?:redacted|opaque)-([0-9a-f]{8,16})", text))
    assert len(tokens) >= 200

    salts = ("m16-slug", "m16-trace", "m16-outcome", "m16-ctx")
    slug_prefixes = (
        "kyc-s2trap",
        "kyc-clean",
        "kyc-pobox",
        "kyc-struct",
        "kyc-ocr",
        "kyc-case",
        "kyc-trap",
        "rfp-case",
        "skill-case",
        "shadow-case",
        "tr",
        "trace",
        "out",
        "ctx",
    )
    reversed_hits = 0
    for salt in salts:
        for pfx in slug_prefixes:
            for num in range(3000):
                for width in (1, 2, 3, 4, 5):
                    cand = f"{salt}:{pfx}-{num:0{width}d}".encode()
                    digest = hashlib.sha256(cand).hexdigest()
                    if digest[:8] in tokens or digest[:12] in tokens:
                        reversed_hits += 1
    assert reversed_hits == 0

    sealed_a = tmp_path / "map_a.json"
    sealed_b = tmp_path / "map_b.json"
    sample_in = [{"trace_id": "raw-1", "user_prompt": "Verify kyc-s2trap-007"}]
    out_a = redact_and_shuffle_traces(sample_in, sealed_map_out=sealed_a)
    out_b = redact_and_shuffle_traces(sample_in, sealed_map_out=sealed_b)
    assert out_a[0]["trace_id"] != out_b[0]["trace_id"]
    assert out_a[0]["user_prompt"] != out_b[0]["user_prompt"]
    sealed_doc = json.loads(sealed_a.read_text(encoding="utf-8"))
    assert sum(len(v) for v in sealed_doc.values()) >= 2

    scored_copy = tmp_path / "scored_anon.jsonl"
    raw_lines = [json.loads(ln) for ln in text.splitlines() if ln.strip()][:12]
    for idx, rec in enumerate(raw_lines):
        rec["rule0_pass"] = True
        rec["judge_ordinal_score"] = 4 if idx < 6 else 1
    scored_copy.write_text("".join(json.dumps(r) + "\n" for r in raw_lines), encoding="utf-8")

    pack_dir = tmp_path / "pack_anon"
    export_blind_sme_kit(
        traces_jsonl=scored_copy,
        out_dir=pack_dir,
        sealed_key_out=tmp_path / "sealed_anon.json",
        min_cases=12,
    )
    for fname in (
        "rater_a_blind_sheet.csv",
        "rater_b_blind_sheet.csv",
        "rater_a_blind_workbench.html",
    ):
        sheet_text = (pack_dir / fname).read_text(encoding="utf-8")
        assert re.search(r"kyc-case-redacted-[0-9a-f]{6,}", sheet_text) is None


def test_query_runner_sets_max_rows() -> None:
    """`A-24`: `bq_cli_query_runner` passes `--max_rows`, fails on truncation/error, and `parse_required_int` preserves >2^53."""
    from bq_eval.core.engine.ports import parse_required_int

    seen_cmds: list[list[str]] = []

    def _ok(cmd: list[str], **_kw: object) -> subprocess.CompletedProcess[str]:
        seen_cmds.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, json.dumps([{"x": "1"}, {"x": "2"}]), "")

    runner = bq_cli_query_runner(
        "demo-proj", max_rows=5, which_fn=lambda _: "/usr/bin/bq", run_cmd=_ok
    )
    rows = runner("SELECT 1")
    assert len(rows) == 2 and "--max_rows=5" in seen_cmds[0]
    trunc_runner = bq_cli_query_runner(
        "demo-proj",
        max_rows=5,
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda c, **_k: subprocess.CompletedProcess(
            c, 0, json.dumps([{"x": i} for i in range(5)]), ""
        ),
    )
    with pytest.raises(RuntimeError, match="max_rows=5"):
        trunc_runner("SELECT 1")
    fail_runner = bq_cli_query_runner(
        "demo-proj",
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda c, **_k: subprocess.CompletedProcess(c, 1, "", "bad sql"),
    )
    with pytest.raises(OSError, match="BigQuery query failed"):
        fail_runner("SELECT 1")
    assert parse_required_int("9007199254740993") == 9007199254740993


def test_reauthorises_after_failed_batch() -> None:
    """`A-26`: Failed Gold batch still re-authorizes Silver routines, rejects non-external errors, guards malformed JSON."""
    stmts = [
        (
            "silver/spans.sql#1",
            "CREATE OR REPLACE TABLE FUNCTION `demo-proj.silver_internal.spans`(a TIMESTAMP, b TIMESTAMP) AS (SELECT 1)",
        ),
        (
            "silver/shape3.sql#1",
            "CREATE EXTERNAL TABLE IF NOT EXISTS `demo-proj.silver_restricted.shape3_payloads` OPTIONS (uris=['gs://b/p/*'])",
        ),
        (
            "gold/regional/eval_gates.sql#1",
            "CREATE OR REPLACE VIEW `demo-proj.agent_eval.v_broken` AS SELECT 1",
        ),
    ]
    auth_calls: list[list[str]] = []

    def _run_fail_gold(cmd: list[str], **kw: object) -> subprocess.CompletedProcess[str]:
        sql_in = str(kw.get("input", ""))
        if cmd[:3] == ["/usr/bin/bq", "show", "--format=prettyjson"]:
            auth_calls.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, '{"etag":"e-tag-1","access":[]}', "")
        if cmd[:2] == ["/usr/bin/bq", "update"]:
            auth_calls.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, "", "")
        return subprocess.CompletedProcess(
            cmd, 1 if "v_broken" in sql_in else 0, "", "gold boom" if "v_broken" in sql_in else ""
        )

    errs = apply_bootstrap_statements(
        "demo-proj",
        stmts,
        mode="gold",
        apply_silver_routine_auth=True,
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=_run_fail_gold,
    )
    assert any("gold boom" in e for e in errs) and any(
        c[:2] == ["/usr/bin/bq", "update"] for c in auth_calls
    )
    ext_errs = apply_bootstrap_statements(
        "demo-proj",
        stmts[:2],
        mode="silver",
        apply_silver_routine_auth=False,
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda c, **kw: subprocess.CompletedProcess(
            c,
            1 if "CREATE EXTERNAL TABLE" in str(kw.get("input", "")) else 0,
            "",
            "not an external table",
        ),
    )
    assert any("not an external table" in e for e in ext_errs)
    bad_err = apply_dataset_routine_authorizations(
        "demo-proj",
        {"obs_traces": (("demo-proj", "silver_internal", "spans"),)},
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda c, **_k: subprocess.CompletedProcess(c, 0, "not-json", ""),
    )
    assert any("invalid JSON" in e for e in bad_err)


def test_export_sample_ignores_judge_score(tmp_path: Path) -> None:
    """`A-30`: Candidate export hash-samples within strata and stays invariant to judge scores."""
    from scripts.run_m16_live_proof import (
        M16LiveProofConfig,
        build_sme_candidate_export_sql,
        export_apphub_traces_and_sme_candidates,
    )

    export_sql = build_sme_candidate_export_sql("src-proj", "agent_eval", limit=120)
    outer_order = export_sql.split("WHERE t.step1_pass = TRUE", 1)[1].split("ORDER BY", 1)[1]
    assert "ordinal_score" not in outer_order and "binary_pass" not in export_sql
    assert "PARTITION BY e.sampling_stratum" in outer_order and "FARM_FINGERPRINT(" in outer_order

    def _fake_runner(sql: str) -> list[dict[str, object]]:
        if "v_attribution_coverage" in sql:
            return []
        return [
            {
                "trace_id": f"tr-live-{i:03d}",
                "apphub_application_id": "evergreen-agency",
                "outcome_id": f"out-{i:03d}",
                "source_mode": "OTEL_NATIVE",
                "step1_pass": True,
                "sampling_stratum": "ERROR_OR_SLA_TAIL" if i % 2 == 0 else "HEALTHY_POPULATION",
                "user_prompt": f"Prompt {i}",
                "retrieved_context": f"Ctx {i}",
                "final_response": f"Resp {i}",
                "rubric_id": "groundedness_4pt_v1",
                "judge_ordinal_score": 1 if i < 50 else 4,
            }
            for i in range(100)
        ]

    cfg = M16LiveProofConfig(
        target_project_id="dst-proj",
        source_project_id="src-proj",
        traces_out=tmp_path / "raw.jsonl",
        anonymized_traces_out=tmp_path / "anon.jsonl",
        sealed_map_out=tmp_path / "sealed.json",
    )
    res = export_apphub_traces_and_sme_candidates(cfg, limit=120, runner=_fake_runner)
    assert res["exported_trace_count"] == 100

    rows_a = [
        {
            "trace_id": f"tr-bias-{i:03d}",
            "apphub_application_id": "app-1",
            "sampling_stratum": "ERROR_OR_SLA_TAIL" if i < 15 else "HEALTHY_POPULATION",
            "user_prompt": f"P{i}",
            "retrieved_context": f"C{i}",
            "final_response": f"R{i}",
            "judge_ordinal_score": 1 if i < 15 else 4,
        }
        for i in range(30)
    ]
    rows_b = [{**r, "judge_ordinal_score": 5 - int(str(r["judge_ordinal_score"]))} for r in rows_a]
    p_a, p_b = tmp_path / "a.jsonl", tmp_path / "b.jsonl"
    k_a, k_b = tmp_path / "ka.json", tmp_path / "kb.json"
    p_a.write_text("".join(json.dumps(r) + "\n" for r in rows_a), encoding="utf-8")
    p_b.write_text("".join(json.dumps(r) + "\n" for r in rows_b), encoding="utf-8")
    export_blind_sme_kit(
        traces_jsonl=p_a, out_dir=tmp_path / "da", sealed_key_out=k_a, min_cases=12, max_cases=12
    )
    export_blind_sme_kit(
        traces_jsonl=p_b, out_dir=tmp_path / "db", sealed_key_out=k_b, min_cases=12, max_cases=12
    )
    ca = json.loads(k_a.read_text(encoding="utf-8"))["cases"]
    assert set(ca) == set(json.loads(k_b.read_text(encoding="utf-8"))["cases"])
    strata = [str(v["sampling_stratum"]) for v in ca.values()]
    assert strata.count("ERROR_OR_SLA_TAIL") == 6 and strata.count("HEALTHY_POPULATION") == 6
