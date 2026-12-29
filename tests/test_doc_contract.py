"""Documentation, `specs/` & `design/` tree, and receipt-provenance contract tests."""

from __future__ import annotations

import ast
import csv
import hashlib
import json
import re
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

from bq_eval.cli.app import build_parser
from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.pricing import DEFAULT_MODEL_SKUS
from bq_eval.core.contract.rubrics import CANONICAL_RUBRICS
from bq_eval.core.engine.cost import compute_span_cost_usd
from bq_eval.demo.contract.results import (
    LiveFleetReceipt,
    ScenarioCorpusBundle,
    ShowcaseRunArtifacts,
)
from bq_eval.demo.pipeline import (
    format_demo_json,
    load_m2_live_bundle,
    render_markdown_report,
    run_showcase_pipeline,
)
from bq_eval.demo.render.renderer import render_html_scorecard
from scripts import bq_dry_run, write_live_receipt

REPO_ROOT = Path(__file__).resolve().parent.parent
_CHECKBOX_RE = re.compile(r"(?m)^\s*-\s*\[[ xX!]\]")


def _parse_front_matter(md_path: Path) -> tuple[dict[str, str | list[str]], str]:
    text = md_path.read_text(encoding="utf-8")
    assert text.startswith("---\n"), f"{md_path.relative_to(REPO_ROOT)} missing YAML front-matter"
    _, fm_raw, body = text.split("---\n", 2)
    meta: dict[str, str | list[str]] = {}
    active_list_key: str | None = None
    for line in fm_raw.splitlines():
        if not line.strip():
            continue
        if line.startswith("  - ") and active_list_key is not None:
            val = line[4:].strip().strip('"').strip("'")
            existing = meta[active_list_key]
            assert isinstance(existing, list)
            existing.append(val)
            continue
        active_list_key = None
        key, _, rest = line.partition(":")
        key = key.strip()
        cleaned = rest.strip()
        if not cleaned:
            meta[key] = []
            active_list_key = key
        elif cleaned.startswith("[") and cleaned.endswith("]"):
            meta[key] = [
                item.strip().strip('"').strip("'")
                for item in cleaned[1:-1].split(",")
                if item.strip()
            ]
        else:
            meta[key] = cleaned.strip('"').strip("'")
    return meta, body


def _assert_kyc_receipt_from_spans(
    bundle: ScenarioCorpusBundle,
    lr: LiveFleetReceipt,
    artifacts: ShowcaseRunArtifacts,
) -> None:
    """Recompute KYC Step-1/Step-2 counts and judged row count directly from spans."""
    kyc_roots = [
        s
        for s in bundle.spans
        if s.resolved_application_id == "kyc-address-verification"
        and s.span_name != "outcome.closed"
    ]
    assert lr.kyc_cohort.total_cases == len(kyc_roots) == 280
    assert lr.kyc_cohort.structural_step1_rejects == sum(
        1 for s in kyc_roots if s.attributes.get("step1.reject_reason") == "structural"
    )
    assert lr.kyc_cohort.po_box_step1_traps_caught == sum(
        1 for s in kyc_roots if s.attributes.get("step1.reject_reason") == "po_box"
    )
    assert lr.kyc_cohort.ocr_step1_rejects == sum(
        1 for s in kyc_roots if s.attributes.get("step1.reject_reason") == "ocr_reject"
    )
    trap_spans = [s for s in kyc_roots if s.attributes.get("kyc.case_type") == "step2_trap"]
    clean_spans = [s for s in kyc_roots if s.attributes.get("kyc.case_type") == "clean"]
    assert lr.kyc_cohort.step2_semantic_traps_total == len(trap_spans)
    assert lr.kyc_cohort.step2_semantic_traps_caught == sum(
        1 for s in trap_spans if bundle.judge_outcomes.get(s.trace_id) is False
    )
    assert lr.kyc_cohort.clean_cases_evaluated == len(clean_spans)
    assert lr.kyc_cohort.false_positives == sum(
        1 for s in clean_spans if bundle.judge_outcomes.get(s.trace_id) is False
    )
    rule0_judged = sum(1 for s in kyc_roots if s.rule0_pass and s.trace_id in bundle.judge_outcomes)
    assert rule0_judged == artifacts.summaries["kyc-address-verification"].judged_samples == 236


def _assert_live_receipt_recomputes_from_spans(
    bundle: ScenarioCorpusBundle,
    lr: LiveFleetReceipt,
    artifacts: ShowcaseRunArtifacts,
) -> None:
    """Recompute KYC, RFP, Skill, and attribution metrics directly from bundle spans."""
    assert lr.summary_provenance == "reconstructed_from_bundle_spans"
    assert lr.labeled_fleet_cases == len({s.trace_id for s in bundle.spans}) == 343
    assert lr.cumulative_allspans_count == len(bundle.spans) == 676

    closed_spans = [
        s for s in bundle.spans if s.span_name == "outcome.closed" and s.outcome_id is not None
    ]
    assert lr.cumulative_closed_outcomes == len(closed_spans) == 333
    verified_outcome_ids = {
        s.outcome_id
        for s in closed_spans
        if s.outcome_id is not None
        and s.attributes.get("outcome.status") == "succeeded"
        and s.attributes.get("outcome.verified") == "true"
    }

    _assert_kyc_receipt_from_spans(bundle, lr, artifacts)

    rfp_roots = [
        s
        for s in bundle.spans
        if s.resolved_application_id == "benefits-rfp-procurement"
        and s.span_name != "outcome.closed"
    ]
    for modality in lr.rfp_modalities:
        mode_spans = [s for s in rfp_roots if s.source_mode == modality.source_mode]
        verified = sum(1 for s in mode_spans if s.outcome_id in verified_outcome_ids)
        assert verified == modality.verified_outcomes
        assert sum(s.input_tokens for s in mode_spans) == modality.input_tokens
        assert sum(s.output_tokens for s in mode_spans) == modality.output_tokens
        ai_cpvo = round(sum(compute_span_cost_usd(s) for s in mode_spans) / verified, 6)
        assert ai_cpvo == modality.ai_cost_per_verified_outcome_usd

    mer_roots = [
        s
        for s in bundle.spans
        if s.resolved_application_id == "meridian-loan-consolidation"
        and s.span_name != "outcome.closed"
    ]
    day1_spans = [s for s in mer_roots if s.skill_version == lr.skill_lineage.day1_version]
    day2_spans = [s for s in mer_roots if s.skill_version == lr.skill_lineage.day2_version]
    day1_ver = sum(1 for s in day1_spans if s.outcome_id in verified_outcome_ids)
    day2_ver = sum(1 for s in day2_spans if s.outcome_id in verified_outcome_ids)
    day1_cpvo = sum(compute_span_cost_usd(s) for s in day1_spans) / day1_ver
    day2_cpvo = sum(compute_span_cost_usd(s) for s in day2_spans) / day2_ver
    assert round(day1_cpvo, 6) == lr.skill_lineage.day1_cpvo_usd
    assert round(day2_cpvo, 6) == lr.skill_lineage.day2_cpvo_usd
    assert round((1.0 - day2_cpvo / day1_cpvo) * 100.0, 1) == lr.skill_lineage.cpvo_reduction_pct
    assert lr.skill_lineage.day2_in_policy_auto_approved == sum(
        1
        for s in day2_spans
        if s.attributes.get("policy.in_policy") == "true"
        and s.attributes.get("hitl.review") != "true"
    )
    assert lr.skill_lineage.day2_out_of_policy_escalated == sum(
        1
        for s in day2_spans
        if s.attributes.get("policy.in_policy") != "true"
        and s.attributes.get("hitl.review") == "true"
    )

    by_app: dict[str, list[OTelGenAISpanRecord]] = {}
    for s in bundle.spans:
        if s.span_name != "outcome.closed":
            by_app.setdefault(s.resolved_application_id, []).append(s)
    cohort_by_app = {c.apphub_application_id: c for c in lr.attribution_cohorts}
    assert set(cohort_by_app) == set(by_app)
    for app_id, cohort in cohort_by_app.items():
        app_spans = by_app[app_id]
        total_traces = len({s.trace_id for s in app_spans})
        total_spend = round(sum(compute_span_cost_usd(s) for s in app_spans), 6)
        assert cohort.total_traces == total_traces
        if app_id == "unregistered_app":
            assert cohort.attributed_traces == 0
            assert cohort.unattributed_spend_usd == total_spend
            assert cohort.attribution_coverage_pct == 0.0
        else:
            assert cohort.attributed_traces == total_traces
            assert cohort.attributed_spend_usd == total_spend
            assert cohort.attribution_coverage_pct == 100.0


def _assert_design_tree(design_files: list[Path]) -> None:
    design_meta: dict[Path, dict[str, str | list[str]]] = {}
    for md_path in design_files:
        meta, body = _parse_front_matter(md_path)
        assert meta.get("type") in {"root", "reference", "atom"}
        assert isinstance(meta.get("tags"), list) and meta["tags"]
        assert not _CHECKBOX_RE.search(body), (
            f"{md_path.relative_to(REPO_ROOT)} must stay status-free"
        )
        design_meta[md_path.resolve()] = meta

    roots = [p for p, m in design_meta.items() if m["type"] == "root"]
    assert roots == [(REPO_ROOT / "design" / "bq-eval.md").resolve()]

    for md_path, meta in design_meta.items():
        if meta["type"] != "root":
            up_rel = str(meta.get("up", ""))
            assert up_rel
            parent = (md_path.parent / up_rel).resolve()
            assert parent in design_meta, f"{md_path.name} `up: {up_rel}` missing from design/ tree"
            parent_down = design_meta[parent].get("down", [])
            assert isinstance(parent_down, list)
            resolved_children = {(parent.parent / child).resolve() for child in parent_down}
            assert md_path in resolved_children, f"{parent.name} `down` omits child {md_path.name}"
        down_list = meta.get("down", [])
        assert isinstance(down_list, list)
        for child_rel in down_list:
            child = (md_path.parent / child_rel).resolve()
            assert child in design_meta, (
                f"{md_path.name} `down: {child_rel}` missing from design/ tree"
            )
            assert (child.parent / str(design_meta[child].get("up", ""))).resolve() == md_path


def _assert_markdown_size_caps(spec_files: list[Path], design_files: list[Path]) -> None:
    assert (REPO_ROOT / "README.md").stat().st_size <= 12_000
    assert (REPO_ROOT / "AGENTS.md").stat().st_size < 18_000
    assert (REPO_ROOT / "CRITICAL.md").stat().st_size <= 5_000
    assert (REPO_ROOT / "DECISIONS.md").stat().st_size <= 25_000
    roadmap_md = REPO_ROOT / "docs" / "roadmap.md"
    assert roadmap_md.is_file()
    assert roadmap_md.stat().st_size <= 35_000, "docs/roadmap.md exceeds 35 KB"
    for md_path in (*spec_files, *design_files):
        assert md_path.stat().st_size <= 35_000, f"{md_path.relative_to(REPO_ROOT)} exceeds 35 KB"
    hero_svg = REPO_ROOT / "docs" / "assets" / "architecture_overview.svg"
    assert hero_svg.is_file()
    assert 'viewBox="0 0 1600 900"' in hero_svg.read_text(encoding="utf-8")


@pytest.mark.unit
def test_spec_and_design_front_matter_and_tree_contract() -> None:
    """`specs/` and `design/` carry valid bidirectional front-matter, stay status-free, and omit retired docs."""
    for retired in (
        "specs/open-defects.md",
        "specs/open-defects-review-2026-12-09.md",
        "specs/open-defects-review-2026-12-09-p2-p4.md",
        "docs/architecture-and-sql.md",
        "docs/bqaa-and-dual-path-architecture.md",
        "docs/finops-and-cost-management.md",
        "docs/getting-started.md",
        "docs/results.md",
        "docs/assets/architecture_card.svg",
        ".stitch/DESIGN.md",
        "skills/bq-eval/SKILL.md",
        "examples/otel-collector-wif.yaml",
    ):
        assert not (REPO_ROOT / retired).exists(), f"Retired doc file still present: {retired}"

    design_files = sorted((REPO_ROOT / "design").rglob("*.md"))
    spec_files = sorted((REPO_ROOT / "specs").rglob("*.md"))
    assert design_files and spec_files
    _assert_design_tree(design_files)
    _assert_markdown_size_caps(spec_files, design_files)

    for md_path in spec_files:
        meta, body = _parse_front_matter(md_path)
        assert meta.get("type") in {"reference", "atom"}
        assert isinstance(meta.get("tags"), list) and meta["tags"]
        assert not _CHECKBOX_RE.search(body), (
            f"{md_path.relative_to(REPO_ROOT)} must stay status-free"
        )
        rel_links = meta.get("related", [])
        assert isinstance(rel_links, list) and rel_links
        for rel_target in rel_links:
            assert (md_path.parent / rel_target).resolve().is_file(), (
                f"{md_path.relative_to(REPO_ROOT)} related target missing: {rel_target}"
            )

    for doc_path in (
        *spec_files,
        *design_files,
        REPO_ROOT / "README.md",
        REPO_ROOT / "CRITICAL.md",
        REPO_ROOT / "AGENTS.md",
    ):
        text = doc_path.read_text(encoding="utf-8")
        for stale_term in ("BigQueryAgentAnalyticsPlugin", "EVENT_ONLY", "sqlite_views"):
            assert stale_term not in text, (
                f"{doc_path.relative_to(REPO_ROOT)} still contains old-generation term {stale_term!r}"
            )


@pytest.mark.sql_runner
def test_receipts_recompute_from_spans_and_dry_run_manifest() -> None:
    """`bq-eval demo --format json` & bundle spans reproduce committed fleet and dry-run receipts."""
    bundle = load_m2_live_bundle()
    assert bundle.live_receipt is not None
    artifacts = run_showcase_pipeline(corpus="m2-live")
    _assert_live_receipt_recomputes_from_spans(bundle, bundle.live_receipt, artifacts)

    parsed = json.loads(format_demo_json(artifacts))
    summaries = parsed["artifacts"]["summaries"]
    for rules_only_app in (
        "benefits-rfp-procurement",
        "meridian-loan-consolidation",
    ):
        assert summaries[rules_only_app]["outcome_verified_count"] > 0
        assert summaries[rules_only_app]["outcome_cost_per_verified_usd"] is not None
    # m2-live carries Flash-vs-Argon proxy pairs (0 dual-human SME sheets, NULL provenance/TTL) -> fails closed (`ADR-074`).
    assert summaries["kyc-address-verification"]["calibration_status"] == "STALE_CALIBRATION"
    assert summaries["kyc-address-verification"]["passes_irr_gate"] is False
    assert summaries["kyc-address-verification"]["calibrated_pass_rate"] is None
    assert summaries["kyc-address-verification"]["outcome_verified_count"] is None
    assert summaries["kyc-address-verification"]["outcome_cost_per_verified_usd"] is None
    assert summaries["unregistered_app"]["outcome_verified_count"] == 0
    assert summaries["unregistered_app"]["outcome_cost_per_verified_usd"] is None

    dry_run_receipt = json.loads(
        (REPO_ROOT / "benchmarks" / "results" / "bq_dry_run_receipt.json").read_text(
            encoding="utf-8"
        )
    )
    manifest = bq_dry_run.collect_dry_run_manifest(project_id="showcase-project")
    for shared_key in (
        "schema_version",
        "project_id",
        "skip_prefixes",
        "checked",
        "skipped",
        "generated_statements",
        "per_file",
        "sql_file_sha256",
    ):
        assert dry_run_receipt[shared_key] == manifest[shared_key], f"drift on {shared_key}"
    if dry_run_receipt.get("live_bq_dry_run_executed") is True:
        assert dry_run_receipt["mode"] == "live_bq_dry_run"
        assert dry_run_receipt["failures"] == []
    else:
        assert dry_run_receipt == manifest
    assert manifest["checked"] > 0
    assert manifest["skipped"] > 0
    assert "silver/spans.sql" in manifest["per_file"]
    assert "gold/regional/cost_views.sql" in manifest["per_file"]
    assert "gold/templates/gold_hub_transfer.sql.tpl" in manifest["sql_file_sha256"]
    assert "core/views.sql" not in manifest["per_file"]


@pytest.mark.unit
def test_rubric_count_and_names_match_docs_csv_and_code() -> None:
    """Canonical rubric count matches Python, CSV, and `AGENTS.md`."""
    expected_count = len(CANONICAL_RUBRICS)
    assert expected_count == 8

    with (REPO_ROOT / "sql" / "gold" / "shared" / "rubrics.csv").open(
        "r", encoding="utf-8", newline=""
    ) as f:
        csv_rows = list(csv.DictReader(f))
    assert len(csv_rows) == expected_count

    agents_md = (REPO_ROOT / "AGENTS.md").read_text(encoding="utf-8")
    # Pin EVERY mention of canonical rubric count in AGENTS.md so editing the first cannot be masked by the second.
    rubric_mentions = re.findall(r"`(\d+)` canonical 4-point ordinal rubrics", agents_md)
    assert len(rubric_mentions) >= 2 and all(int(n) == expected_count for n in rubric_mentions)
    assert f"`{expected_count}` `CANONICAL_RUBRICS`" in agents_md
    assert "rfp_quote_accuracy_4pt_v1" not in agents_md


@pytest.mark.unit
def test_license_present_and_apache_2() -> None:
    """Repo ships Apache-2.0 `LICENSE`."""
    license_path = REPO_ROOT / "LICENSE"
    assert license_path.is_file()
    assert "Apache License" in license_path.read_text(encoding="utf-8")


def _collect_pytest_count(target: str | None = None) -> int:
    cmd = [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider"]
    if target is not None:
        cmd.append(target)
    res = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True, check=False)  # noqa: S603
    assert res.returncode == 0, res.stdout + res.stderr
    m = re.search(r"(\d+)\s+tests?\s+collected", res.stdout)
    assert m is not None, f"Could not parse pytest collection output:\n{res.stdout}"
    return int(m.group(1))


def _derive_repo_counts() -> dict[str, int]:
    schema_files = [
        p
        for p in (REPO_ROOT / "sql" / "silver" / "schema").glob("*.json")
        if p.name != "labels_registry.json"
    ]
    silver_sql_count = len(list((REPO_ROOT / "sql" / "silver").rglob("*.sql")))
    gold_sql_count = len(list((REPO_ROOT / "sql" / "gold").rglob("*.sql")))
    adr_nums = [
        int(n)
        for n in re.findall(
            r"(?m)^## ADR-(\d+):", (REPO_ROOT / "DECISIONS.md").read_text(encoding="utf-8")
        )
    ]
    manifest = json.loads(
        (REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json").read_text(encoding="utf-8")
    )
    gate_text = (REPO_ROOT / "scripts" / "gate.sh").read_text(encoding="utf-8")
    smoke_block = gate_text.split("if [[ $# -eq 0 ]]; then", 1)[1]
    tf_runs = sum(
        len(re.findall(r'(?m)^\s*run\s+"', p.read_text(encoding="utf-8")))
        for p in (REPO_ROOT / "terraform" / "tests").glob("*.tftest.hcl")
    )
    jcs_vec_data = json.loads(
        (REPO_ROOT / "tests" / "fixtures" / "silver" / "adr041_jcs_vectors.json").read_text(
            encoding="utf-8"
        )
    )
    sc_data = json.loads(
        (REPO_ROOT / "sql" / "gold" / "schema" / "string_classes.json").read_text(encoding="utf-8")
    )
    sc_entries = [
        meta
        for cols in sc_data.values()
        if isinstance(cols, dict)
        for meta in cols.values()
        if isinstance(meta, dict)
    ]
    return {
        "schemas": len(schema_files),
        "silver_sql": silver_sql_count,
        "gold_sql": gold_sql_count,
        "max_adr": max(adr_nums),
        "total_fixtures": len(manifest["fixtures"]),
        "synth_fixtures": sum(
            1 for f in manifest["fixtures"] if f["provenance"] == "SYNTHETIC_UNTIL_RECORDED"
        ),
        "sme_sheets": len(list((REPO_ROOT / "benchmarks" / "results").glob("*rater*sheet*.csv"))),
        "smokes": len(re.findall(r"(?m)^\s*uv run --no-sync\b", smoke_block)),
        "tf_runs": tf_runs,
        "jcs_vectors": len(jcs_vec_data["vectors"]),
        "sc_total": len(sc_entries),
        "sc_app": sum(1 for m in sc_entries if m.get("origin") == "application"),
        "sc_op": sum(1 for m in sc_entries if m.get("origin") == "operator"),
        "sc_pipe": sum(1 for m in sc_entries if m.get("origin") == "pipeline"),
        "sc_name": sum(1 for m in sc_entries if m.get("class") == "name"),
    }


def _assert_live_receipt_and_proof(res_dir: Path, tmp_path: Path) -> None:
    live_receipt = json.loads(
        (res_dir / "m20_silver_gold_live_receipt.json").read_text(encoding="utf-8")
    )
    assert (
        write_live_receipt.validate_live_receipt_payload(live_receipt, require_current_counts=True)
        == []
    )
    if live_receipt.get("sql_changed_since_live_capture") is True:
        forged_current = dict(live_receipt)
        forged_current["sql_changed_since_live_capture"] = False
        forged_errs = write_live_receipt.validate_live_receipt_payload(
            forged_current, require_current_counts=True
        )
        assert any("sql_file_sha256 drifted" in err for err in forged_errs), forged_errs
    two_proj = live_receipt["two_project_region_to_hub_live"]
    assert two_proj["regional_eval_bootstrap"]["passed"] is True
    assert two_proj["gold_hub_bootstrap"]["passed"] is True
    assert two_proj["gold_hub_bootstrap"]["standin_tables"] == 0
    assert two_proj["bq_same_location_transfer"]["committed"] is True
    assert two_proj["gcs_bridge_transfer"]["committed"] is True
    assert two_proj["summary_37col_parity"] is True
    assert two_proj["cpvo_parity"] is True
    assert two_proj["standalone_hub_finops_views_populated"] is True
    merged = write_live_receipt.build_receipt_payload(
        live_capture=live_receipt, commit_sha="deadbeef"
    )
    assert merged["git_commit_sha"] == "deadbeef"
    assert merged["sql_changed_since_live_capture"] is False
    merged_hashes = merged["sql_file_sha256"]
    assert isinstance(merged_hashes, dict)
    assert "gold/templates/gold_hub_transfer.sql.tpl" in merged_hashes
    tmp_receipt = tmp_path / "live_receipt.json"
    tmp_sums = tmp_path / "SHA256SUMS"
    tmp_sums.write_text("", encoding="utf-8")
    digest = write_live_receipt.write_receipt_and_checksums(
        merged, receipt_path=tmp_receipt, sha256sums_path=tmp_sums
    )
    assert f"{digest}  live_receipt.json" in tmp_sums.read_text(encoding="utf-8")

    proof = json.loads((res_dir / "m16_live_cloud_proof.json").read_text(encoding="utf-8"))
    anon_sha = hashlib.sha256(
        (res_dir / "m16_anonymized_traces_100.jsonl").read_bytes()
    ).hexdigest()
    assert proof["apphub_fleet_export"]["traces_sha256"] == anon_sha
    assert proof["unconfounded_context_cliff"]["short_arm_count"] == 30
    assert proof["unconfounded_context_cliff"]["long_arm_count"] == 30
    assert proof["unconfounded_context_cliff"]["cost_multiplier"] > 200.0
    assert proof["s5_concurrent_quota_lock"]["zero_overspend"] is True
    assert proof["s15_views_and_job_costs"]["deployed_view_count"] >= 37


@pytest.mark.slow
def test_published_figures_and_live_receipt_derived_from_repo(tmp_path: Path) -> None:
    """Derive and pin published figures in `README.md`, `AGENTS.md`, and live receipts."""
    collected = _collect_pytest_count()
    counts = _derive_repo_counts()
    readme_md = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    agents_md = (REPO_ROOT / "AGENTS.md").read_text(encoding="utf-8")

    # Pin README.md figures (editing `22 -> 23` in README.md or any other figure MUST fail).
    assert f"`{counts['schemas']}` JSON schemas" in readme_md
    assert "outcome_rollup.sql" in readme_md
    assert "calibration_status.sql" in readme_md
    assert "`< 5s` CPU warm/disk-cached offline BigQuery-SQL runner" in readme_md
    assert f"`ADR-001`\u2013`ADR-{counts['max_adr']:03d}`" in readme_md
    assert f"`{counts['jcs_vectors']}` spec vectors + `15` edge guards" in readme_md
    assert (
        f"`{counts['synth_fixtures']}` of `{counts['total_fixtures']}` Silver manifest fixtures"
        in readme_md
    )
    assert f"**`{counts['sme_sheets']}` blind dual-human SME sheets collected yet**" in readme_md

    # Pin AGENTS.md figures (every occurrence).
    assert f"`{collected}` tests" in agents_md, (
        f"AGENTS.md test count out of sync with collected={collected}"
    )
    assert f"`{counts['schemas']}` schemas" in agents_md
    assert f"`{counts['schemas']}` JSON schemas" in agents_md
    assert f"`{counts['silver_sql']}` Silver BigQuery SQL files" in agents_md
    assert f"`{counts['gold_sql']}` Gold `.sql` files" in agents_md
    assert f"`{len(DEFAULT_MODEL_SKUS)}` `DEFAULT_MODEL_SKUS`" in agents_md
    assert f"all {counts['smokes']} CLI / runner / blind-kit / example smoke runs" in agents_md
    assert f"`ADR-001` through `ADR-{counts['max_adr']:03d}`" in agents_md
    assert counts["tf_runs"] >= 12

    # Pin string_classes.json counts across README.md, specs/gold.md, design/gold.md, and specs/open-questions.md.
    specs_gold_md = (REPO_ROOT / "specs" / "gold.md").read_text(encoding="utf-8")
    design_gold_md = (REPO_ROOT / "design" / "gold.md").read_text(encoding="utf-8")
    open_q_md = (REPO_ROOT / "specs" / "open-questions.md").read_text(encoding="utf-8")
    non_app = counts["sc_op"] + counts["sc_pipe"]
    assert (
        f"`{counts['sc_app']}` hand-off string checks (`{counts['sc_total']}` total)" in readme_md
    )
    assert f"`{counts['sc_app']}` columns" in specs_gold_md
    assert f"`{counts['sc_name']}` name columns" in specs_gold_md
    assert (
        f"`{non_app}` operator- and pipeline-written strings (`{counts['sc_op']}` operator + `{counts['sc_pipe']}` pipeline)"
        in specs_gold_md
    )
    assert f"`{counts['sc_app']}` application-checked columns" in design_gold_md
    assert f"`{counts['sc_name']}` name columns" in open_q_md
    assert (
        f"`{non_app}` columns (`{counts['sc_op']}` operator + `{counts['sc_pipe']}` pipeline)"
        in open_q_md
    )
    assert f"`{counts['sc_app']}` application-checked columns" in open_q_md

    _assert_live_receipt_and_proof(REPO_ROOT / "benchmarks" / "results", tmp_path)


def _extract_path_div_parts(node: ast.AST) -> list[str] | None:
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        left = _extract_path_div_parts(node.left)
        if isinstance(node.right, ast.Constant) and isinstance(node.right.value, str):
            return [*(left or []), node.right.value]
        return None
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    return []


def _extract_cli_invocations(md_text: str) -> list[list[str]]:
    cmds: list[list[str]] = []
    for block in re.findall(r"```(?:bash|sh)\n([\s\S]*?)```", md_text):
        joined = re.sub(r"\\\n\s*", " ", block)
        for raw_line in joined.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            for prefix in ("uv run bq-eval ", "bq-eval "):
                if line.startswith(prefix):
                    rest = re.sub(r"<[^>]+>", "placeholder-value", line[len(prefix) :])
                    # Drop shell redirection/pipes if any appear at the end of a docs command.
                    rest = rest.split(" | ", 1)[0].split(" > ", 1)[0]
                    cmds.append(shlex.split(rest))
                    break
    return cmds


def _find_missing_script_sql_paths() -> list[str]:
    sql_lit_re = re.compile(r"sql/[A-Za-z0-9_./-]+\.(?:sql|tpl|json|csv)")
    missing: list[str] = []
    for py_path in sorted((REPO_ROOT / "scripts").glob("*.py")):
        src = py_path.read_text(encoding="utf-8")
        missing.extend(
            f"{py_path.name}: {match}"
            for match in sql_lit_re.findall(src)
            if "*" not in match and not (REPO_ROOT / match).is_file()
        )
        for node in ast.walk(ast.parse(src, filename=str(py_path))):
            if not (isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div)):
                continue
            parts = _extract_path_div_parts(node)
            if parts and "sql" in parts and parts[-1].endswith((".sql", ".tpl", ".json", ".csv")):
                rel = Path(*parts[parts.index("sql") :])
                if not (REPO_ROOT / rel).is_file():
                    missing.append(f"{py_path.name}: {rel.as_posix()}")
    return missing


@pytest.mark.unit
def test_scripts_sql_paths_and_runbook_cli_commands_are_valid() -> None:
    """Every `sql/...` path in `scripts/*.py` exists on disk and every runbook `bq-eval` CLI command parses cleanly."""
    missing_paths = _find_missing_script_sql_paths()
    assert not missing_paths, f"Broken SQL paths in scripts/: {missing_paths}"

    parser = build_parser()
    for doc_rel in ("design/operations.md", "README.md"):
        invocations = _extract_cli_invocations((REPO_ROOT / doc_rel).read_text(encoding="utf-8"))
        assert invocations, f"Expected at least one bq-eval CLI command in {doc_rel}"
        for argv in invocations:
            try:
                parser.parse_args(argv)
            except SystemExit as exc:
                pytest.fail(f"{doc_rel}: bq-eval CLI command failed to parse: {argv!r} ({exc})")


@pytest.mark.sql_runner
def test_pub3_readme_and_rendered_demo_clarity_contracts() -> None:
    """`PUB-3`: README leads with `golden-4app`; rendered demo separates rules-only, blank reasons, synthetic/illustrative labels, and drops 1/N ceiling."""
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert readme.index("golden-4app") < readme.index("## What Runs Where")
    for token in (
        "62.94%",
        "12.46",
        "87.12%",
        "75.0%",
        "100.0%",
        "docubridge-underwriting",
        "quoting-concierge-adk",
        "slow tail",
        "Rogan-Gladen",
        "four blank",
    ):
        assert token in readme, f"README missing PUB-3 token {token!r}"

    golden = run_showcase_pipeline(corpus="golden-4app")
    golden_md = render_markdown_report(golden)
    golden_html = render_html_scorecard(golden, live_api=False)
    for rendered in (golden_md, golden_html):
        low = rendered.lower()
        assert "62.94%" in rendered and "12.46%" in rendered and "87.12%" in rendered
        assert "rules-only" in low
        assert "synthetic ratings" in low
        assert "illustrative" in low
        assert "1/n ceiling" not in low
        assert "58.5%" in rendered
        assert "ceiling" not in low
    md_cache = golden_md[
        golden_md.index("Observed Prefix-Cache Hit Ratio") : golden_md.index(
            "Recommended Default Routing"
        )
    ]
    assert "25.0%" not in md_cache
    html_cache_start = golden_html.index("Prefix-Cache Hit Ratio Diagnostics")
    assert (
        "25.0%"
        not in golden_html[html_cache_start : golden_html.index("</table>", html_cache_start)]
    )
    assert "3 of 4 calibrated scores are blank" in golden_md
    assert "3 of 4 calibrated scores are blank" in golden_html

    m2 = run_showcase_pipeline(corpus="m2-live")
    m2_md = render_markdown_report(m2)
    m2_html = render_html_scorecard(m2, live_api=False)
    for rendered in (m2_md, m2_html):
        low = rendered.lower()
        assert "all 4 calibrated scores are blank" in low
        assert "3 unjudged" in low
        assert "1 stale_calibration" in low
        assert "proxy ratings" in low
        assert "illustrative" in low
        assert "rules-only" in low
        assert "1/n ceiling" not in low
