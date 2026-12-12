"""Regression tests for demo scenario-file provenance (`AC-1`) and fail-closed scorecards (`AC-5`)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from bq_eval.cli.app import main as cli_main
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.demo.bundles import DEFAULT_M2_RECEIPT_PATH
from bq_eval.demo.contract.results import ScenarioCorpusBundle
from bq_eval.demo.pipeline import render_markdown_report, run_showcase_pipeline
from bq_eval.demo.render.renderer import render_html_scorecard
from tests.conftest import make_span

pytestmark = pytest.mark.sql_runner


def test_scenario_file_without_provenance_fails_closed_matching_m2_live(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """`AC-1`: `--scenario-file benchmarks/results/m2_live_receipt.json` never invents synthetic dual-human pairs."""
    rc = cli_main(
        [
            "demo",
            "--scenario-file",
            str(DEFAULT_M2_RECEIPT_PATH),
            "--format",
            "json",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    kyc = out["artifacts"]["summaries"]["kyc-address-verification"]
    assert kyc["calibration_status"] == "STALE_CALIBRATION"
    assert kyc["passes_irr_gate"] is False
    assert kyc["calibrated_pass_rate"] is None
    assert kyc["cost_per_verified_outcome_usd"] is None
    assert out["artifacts"]["pareto"]["recommended_default"] is None


def test_uncalibrated_and_declared_human_verified_bundles_require_explicit_dual_rater_scores(
    tmp_path: Path,
) -> None:
    """`AC-1`: Only `synthetic_seed` synthesizes dummy raters; `uncalibrated` and `human_sme_verified` need explicit pairs."""
    base = datetime(2026, 11, 22, 10, 0, 0, tzinfo=UTC)
    spans = tuple(
        make_span(
            f"tr-prov-{i:02d}",
            f"sp-prov-{i:02d}",
            app_id="prov-app",
            offset_s=i * 5,
            base_time=base,
        )
        for i in range(12)
    )
    judge_outcomes = {f"tr-prov-{i:02d}": True for i in range(12)}
    pairs = tuple([(4, 4)] * 10 + [(1, 1)] * 10)
    dual_scores = tuple(
        [("alice_sme", 4, "bob_sme", 4)] * 10 + [("alice_sme", 1, "bob_sme", 1)] * 10
    )

    for prov in ("uncalibrated", "human_sme_verified"):
        bundle_no_dual = ScenarioCorpusBundle(
            corpus_id=f"no-dual-{prov}",
            title="Missing Dual Raters",
            spans=spans,
            judge_outcomes=judge_outcomes,
            sme_confusion_by_app={"prov-app": ConfusionMatrix(tp=10, fn=0, tn=10, fp=0)},
            sme_ordinal_pairs_by_app={"prov-app": pairs},
            calibration_provenance=prov,
        )
        path_no_dual = tmp_path / f"{prov}_no_dual.json"
        path_no_dual.write_text(
            json.dumps(bundle_no_dual.model_dump(mode="json")), encoding="utf-8"
        )
        art_no_dual = run_showcase_pipeline(scenario_file=path_no_dual)
        summary = art_no_dual.summaries["prov-app"]
        assert summary.calibration_status != "CALIBRATED", prov
        assert summary.calibrated_pass_rate is None, prov
        assert art_no_dual.pareto.recommended_default is None, prov

    bundle_real_dual = ScenarioCorpusBundle(
        corpus_id="real-dual-human",
        title="Explicit Dual Rater Pairs",
        spans=spans,
        judge_outcomes=judge_outcomes,
        sme_ordinal_pairs_by_app={"prov-app": pairs},
        sme_dual_rater_scores_by_app={"prov-app": dual_scores},
        calibration_provenance="human_sme_verified",
    )
    path_real_dual = tmp_path / "real_dual.json"
    path_real_dual.write_text(
        json.dumps(bundle_real_dual.model_dump(mode="json")), encoding="utf-8"
    )
    art_real_dual = run_showcase_pipeline(scenario_file=path_real_dual)
    real_sum = art_real_dual.summaries["prov-app"]
    assert real_sum.calibration_status == "CALIBRATED"
    assert real_sum.passes_irr_gate is True
    assert real_sum.calibrated_pass_rate is not None


def test_uncalibrated_scorecard_omits_canned_pareto_and_cpvo_reduction() -> None:
    """`AC-5`: Uncalibrated `m2-live` and `retail-2app` scorecards never print canned `$0.0019` or `99.3%` CPVO."""
    for corpus in ("m2-live", "retail-2app"):
        artifacts = run_showcase_pipeline(corpus=corpus)
        assert artifacts.pareto.recommended_default is None
        md = render_markdown_report(artifacts)
        html_doc = render_html_scorecard(artifacts, live_api=False)
        assert "$0.0019" not in md
        assert "$0.0019" not in html_doc
        assert "flash-3.8-cached-prefix" not in md
        assert "flash-3.8-cached-prefix" not in html_doc
        if corpus == "m2-live":
            assert "CPVO reduction" not in md
            assert "CPVO reduction" not in html_doc
            assert "calibrated CPVO `NULL`" in md
            assert "NULL (Fail-Closed)" in html_doc
