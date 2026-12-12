"""Unit tests for rendered read/write-set manifest validation, unified comment stripping, and cache keys."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.sql_manifest import (
    OUTWARD_CONTRACT_VIEWS,
    SQL_TEMPLATE_FILES,
    SqlManifestEntry,
)
from bq_eval.core.engine.manifest_validator import (
    REGIONAL_HANDOFF_ONLY_EXCEPTIONS,
    extract_statement_read_write,
    validate_manifest_invariants,
)
from bq_eval.core.engine.sql_text import strip_sql_comments_and_literals
from tests.conftest import SQL_DIR

pytestmark = pytest.mark.unit

_REGIONAL_OUTWARD = (
    "v_optimizer_gold_export",
    "v_pass_hat_k",
    "v_march_of_nines_frontier",
    "v_gold_worm_snapshot_candidates",
)
_HUB_OUTWARD = tuple(v for v in OUTWARD_CONTRACT_VIEWS if v not in _REGIONAL_OUTWARD)


def _mini_manifest() -> tuple[SqlManifestEntry, ...]:
    return (
        SqlManifestEntry(
            path="silver/spans.sql",
            layer="silver",
            side="regional",
            stage="silver_routines",
            modes=("silver", "regional-eval", "gold"),
        ),
        SqlManifestEntry(
            path="gold/shared/handoff_ddl.sql",
            layer="gold",
            side="shared",
            stage="gold_core",
            modes=("regional-eval", "gold-hub", "gold"),
            open_only=True,
        ),
        SqlManifestEntry(
            path="gold/regional/ddl.sql",
            layer="gold",
            side="regional",
            stage="gold_core",
            modes=("regional-eval", "gold"),
        ),
        SqlManifestEntry(
            path="gold/regional/cost_views.sql",
            layer="gold",
            side="regional",
            stage="gold_core",
            modes=("regional-eval", "gold"),
            open_only=True,
        ),
        SqlManifestEntry(
            path="gold/shared/verdicts_and_ab.sql",
            layer="gold",
            side="shared",
            stage="gold_summary_and_finops",
            modes=("regional-eval", "gold-hub", "gold"),
            open_only=True,
        ),
        SqlManifestEntry(
            path="gold/shared/calibration_status.sql",
            layer="gold",
            side="shared",
            stage="gold_summary_and_finops",
            modes=("regional-eval", "gold-hub", "gold"),
            open_only=True,
            variant_kind="calibration_status",
        ),
        SqlManifestEntry(
            path="gold/shared/outcome_rollup.sql",
            layer="gold",
            side="shared",
            stage="gold_summary_and_finops",
            modes=("regional-eval", "gold-hub", "gold"),
            open_only=True,
            variant_kind="outcome_rollup",
        ),
        SqlManifestEntry(
            path="gold/shared/calibrated_summary.sql",
            layer="gold",
            side="shared",
            stage="gold_summary_and_finops",
            modes=("regional-eval", "gold-hub", "gold"),
            open_only=True,
            variant_kind="calibrated_summary",
        ),
        SqlManifestEntry(
            path="gold/hub/handoff_health.sql",
            layer="gold",
            side="hub",
            stage="gold_summary_and_finops",
            modes=("gold-hub", "gold"),
            open_only=True,
        ),
        SqlManifestEntry(
            path="gold/outward/regional_audit_and_optimizer.sql",
            layer="gold",
            side="regional",
            stage="gold_core",
            modes=("regional-eval", "gold"),
        ),
        SqlManifestEntry(
            path="gold/outward/hub_capacity_and_governance.sql",
            layer="gold",
            side="hub",
            stage="gold_summary_and_finops",
            modes=("gold-hub", "gold"),
            open_only=True,
        ),
    )


def _write(base: Path, rel: str, text: str) -> None:
    p = base / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text, encoding="utf-8")


def _append(path: Path, extra_lines: str) -> None:
    path.write_text("\n".join((path.read_text(encoding="utf-8"), extra_lines)), encoding="utf-8")


def _build_mini_sql_tree(root: Path) -> tuple[Path, tuple[SqlManifestEntry, ...]]:
    """Build a minimal valid SQL tree + manifest that passes all validator rules in ~5 ms."""
    sql_dir = root / "sql"
    _write(
        sql_dir,
        "silver/spans.sql",
        "CREATE OR REPLACE VIEW `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open` AS "
        "SELECT 1 AS trace_id FROM `${PROJECT_ID}.${TRACES_DATASET_ID}._AllSpans`;\n"
        "CREATE OR REPLACE VIEW `${PROJECT_ID}.${SILVER_RESTRICTED_DATASET}.traces` AS "
        "SELECT 1 AS trace_id FROM `${PROJECT_ID}.${TRACES_DATASET_ID}._AllSpans`;\n",
    )
    _write(
        sql_dir,
        "gold/shared/handoff_ddl.sql",
        "CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_open_kpi` (x INT64);\n"
        "CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_eval_verdicts` (x INT64);\n"
        "CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs` (x INT64);\n",
    )
    _write(
        sql_dir,
        "gold/regional/ddl.sql",
        "CREATE TABLE IF NOT EXISTS `${PROJECT_ID}.${GOLD_INTERNAL_DATASET}.eval_results` (x INT64);\n"
        "CREATE TABLE IF NOT EXISTS `agent_eval.sme_labels` (x INT64);\n",
    )
    _write(
        sql_dir,
        "gold/regional/cost_views.sql",
        "CREATE OR REPLACE VIEW `agent_eval.v_open_cost` AS "
        "SELECT trace_id FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.traces_open`;\n",
    )
    _write(
        sql_dir,
        "gold/shared/verdicts_and_ab.sql",
        "CREATE OR REPLACE VIEW `agent_eval.v_eval_verdicts_text_free` AS "
        "SELECT x FROM `${VERDICTS_SOURCE_RELATION}`;\n",
    )
    _write(
        sql_dir,
        "gold/shared/calibration_status.sql",
        "CREATE OR REPLACE VIEW `agent_eval.v_hub_judge_calibration_status` AS SELECT 1 AS ok;\n",
    )
    _write(
        sql_dir,
        "gold/shared/outcome_rollup.sql",
        "CREATE OR REPLACE VIEW `agent_eval.v_hub_outcome_rollup` AS SELECT 1 AS ok;\n"
        "CREATE OR REPLACE VIEW `agent_eval.v_hub_app_outcomes` AS SELECT 1 AS ok;\n",
    )
    _write(
        sql_dir,
        "gold/shared/calibrated_summary.sql",
        "CREATE OR REPLACE VIEW `agent_eval.v_agent_eval_and_finops_summary` AS SELECT 1 AS ok;\n",
    )
    _write(
        sql_dir,
        "gold/hub/handoff_health.sql",
        "CREATE OR REPLACE VIEW `agent_eval.v_hub_handoff_health` AS "
        "SELECT x FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs`;\n",
    )
    reg_out = "\n".join(
        f"CREATE OR REPLACE VIEW `agent_eval.{v}` AS SELECT 1 AS id;" for v in _REGIONAL_OUTWARD
    )
    hub_out = "\n".join(
        f"CREATE OR REPLACE VIEW `agent_eval.{v}` AS SELECT 1 AS id;" for v in _HUB_OUTWARD
    )
    _write(sql_dir, "gold/outward/regional_audit_and_optimizer.sql", reg_out + "\n")
    _write(sql_dir, "gold/outward/hub_capacity_and_governance.sql", hub_out + "\n")
    schema_payload = json.dumps(
        [
            {
                "name": "id",
                "type": "INT64",
                "mode": "REQUIRED",
                "description": "Primary identifier column.",
            }
        ]
    )
    for vname in OUTWARD_CONTRACT_VIEWS:
        _write(sql_dir, f"gold/schema/outward/{vname}.json", schema_payload)
    for tpl in SQL_TEMPLATE_FILES:
        _write(sql_dir, tpl, "SELECT 1;\n")
    entries = _mini_manifest()
    assert validate_manifest_invariants(sql_dir, entries) == []
    return sql_dir, entries


def test_rule_hub_read_boundary_rejects_non_hub_and_split_quoted_reads(tmp_path: Path) -> None:
    sql_dir, entries = _build_mini_sql_tree(tmp_path)
    p = sql_dir / "gold/hub/handoff_health.sql"
    base = p.read_text(encoding="utf-8")

    # Part-quoted Silver read in hub file.
    _append(
        p,
        "CREATE OR REPLACE VIEW `agent_eval.v_bad_split` AS SELECT * FROM `silver_open`.traces_open;\n",
    )
    errs = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "gold/hub/handoff_health.sql" in e
        and "v_bad_split" in e
        and "silver_open.traces_open" in e
        and "rule hub-read-boundary" in e
        for e in errs
    ), errs

    # Regional Gold table read in hub file.
    p.write_text(base, encoding="utf-8")
    _append(
        p,
        "CREATE OR REPLACE VIEW `agent_eval.v_bad_sme` AS SELECT * FROM `agent_eval.sme_labels`;\n",
    )
    errs_sme = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "gold/hub/handoff_health.sql" in e
        and "v_bad_sme" in e
        and "agent_eval.sme_labels" in e
        and "rule hub-read-boundary" in e
        for e in errs_sme
    ), errs_sme


def test_rule_mode_closure_rejects_shared_reading_hub_only_object(tmp_path: Path) -> None:
    sql_dir, entries = _build_mini_sql_tree(tmp_path)
    p = sql_dir / "gold/shared/verdicts_and_ab.sql"
    _append(
        p,
        "CREATE OR REPLACE VIEW `agent_eval.v_bad_shared` AS SELECT * FROM `agent_eval.v_hub_handoff_health`;\n",
    )
    errs = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "gold/shared/verdicts_and_ab.sql" in e
        and "v_bad_shared" in e
        and "v_hub_handoff_health" in e
        and "rule mode-closure" in e
        for e in errs
    ), errs


def test_rule_open_only_boundary_rejects_restricted_and_direct_eval_results(tmp_path: Path) -> None:
    sql_dir, entries = _build_mini_sql_tree(tmp_path)
    p = sql_dir / "gold/regional/cost_views.sql"
    base = p.read_text(encoding="utf-8")

    _append(
        p,
        "CREATE OR REPLACE VIEW `agent_eval.v_bad_rest` AS "
        "SELECT * FROM `${PROJECT_ID}`.`${SILVER_RESTRICTED_DATASET}`.traces;\n",
    )
    errs = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "gold/regional/cost_views.sql" in e
        and "v_bad_rest" in e
        and "silver_restricted.traces" in e
        and "rule open-only-boundary" in e
        for e in errs
    ), errs

    # Direct eval_results read via relation placeholder inside a hub open-only file fails in gold mode.
    p.write_text(base, encoding="utf-8")
    hp = sql_dir / "gold/hub/handoff_health.sql"
    _append(
        hp,
        "CREATE OR REPLACE VIEW `agent_eval.v_bad_verdict_leak` AS SELECT * FROM `${VERDICTS_SOURCE_RELATION}`;\n",
    )
    errs_ev = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "gold/hub/handoff_health.sql" in e
        and "v_bad_verdict_leak" in e
        and "agent_eval_internal.eval_results" in e
        and "rule open-only-boundary" in e
        for e in errs_ev
    ), errs_ev


def test_rule_regional_handoff_only_catches_appended_view_and_decoy_alias(tmp_path: Path) -> None:
    sql_dir, entries = _build_mini_sql_tree(tmp_path)
    p = sql_dir / "gold/regional/cost_views.sql"
    _append(
        p,
        "CREATE OR REPLACE VIEW `agent_eval.v_misplaced_hub` AS "
        "SELECT 1 AS eval_results, x FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_open_kpi`;\n",
    )
    errs = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "gold/regional/cost_views.sql" in e
        and "v_misplaced_hub" in e
        and "gold_handoff_open_kpi" in e
        and "rule regional-handoff-only" in e
        for e in errs
    ), errs


def test_rule_outward_contract_rejects_extra_object_moved_view_and_schema_drift(
    tmp_path: Path,
) -> None:
    sql_dir, entries = _build_mini_sql_tree(tmp_path)
    out_p = sql_dir / "gold/outward/hub_capacity_and_governance.sql"
    orig_out = out_p.read_text(encoding="utf-8")

    # Extra table function in outward file.
    out_p.write_text(
        orig_out
        + "\nCREATE OR REPLACE TABLE FUNCTION `agent_eval.tf_bad`() AS (SELECT 1 AS id);\n",
        encoding="utf-8",
    )
    errs_tf = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "hub_capacity_and_governance.sql" in e and "tf_bad" in e and "rule outward-contract" in e
        for e in errs_tf
    ), errs_tf

    # CREATE VIEW IF NOT EXISTS with unpinned name.
    out_p.write_text(
        orig_out + "\nCREATE VIEW IF NOT EXISTS `agent_eval.v_extra_out` AS SELECT 1 AS id;\n",
        encoding="utf-8",
    )
    errs_extra = validate_manifest_invariants(sql_dir, entries)
    assert any("v_extra_out" in e and "rule outward-contract" in e for e in errs_extra), errs_extra

    # Schema file names a column the view lacks.
    out_p.write_text(orig_out, encoding="utf-8")
    sch_p = sql_dir / "gold/schema/outward/v_app_risk_governance.json"
    sch_p.write_text(
        json.dumps(
            [
                {
                    "name": "missing_col",
                    "type": "STRING",
                    "mode": "NULLABLE",
                    "description": "Column absent from the outward view projection.",
                }
            ]
        ),
        encoding="utf-8",
    )
    errs_col = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "v_app_risk_governance" in e and "missing_col" in e and "rule outward-contract" in e
        for e in errs_col
    ), errs_col

    # Pinned outward view moved into a regional file fails outward-contract.
    sch_p.write_text(
        json.dumps(
            [
                {
                    "name": "id",
                    "type": "INT64",
                    "mode": "REQUIRED",
                    "description": "Primary identifier column.",
                }
            ]
        ),
        encoding="utf-8",
    )
    reg_p = sql_dir / "gold/regional/cost_views.sql"
    reg_p.write_text(
        reg_p.read_text(encoding="utf-8")
        + "\nCREATE OR REPLACE VIEW `agent_eval.v_optimizer_gold_export` AS SELECT 1 AS id;\n",
        encoding="utf-8",
    )
    errs_moved = validate_manifest_invariants(sql_dir, entries)
    assert any(
        "gold/regional/cost_views.sql" in e
        and "v_optimizer_gold_export" in e
        and "rule outward-contract" in e
        for e in errs_moved
    ), errs_moved


def test_rule_manifest_coverage_rejects_files_outside_silver_and_gold(tmp_path: Path) -> None:
    sql_dir, entries = _build_mini_sql_tree(tmp_path)
    _write(sql_dir, "extra.sql", "SELECT 1;\n")
    _write(sql_dir, "templates/extra.sql.tpl", "SELECT 1;\n")
    errs = validate_manifest_invariants(sql_dir, entries)
    assert any("extra.sql" in e and "rule manifest-coverage" in e for e in errs), errs
    assert any("templates/extra.sql.tpl" in e and "rule manifest-coverage" in e for e in errs), errs


def test_comments_and_string_literals_naming_forbidden_datasets_are_not_findings(
    tmp_path: Path,
) -> None:
    sql_dir, entries = _build_mini_sql_tree(tmp_path)
    hp = sql_dir / "gold/hub/handoff_health.sql"
    hp.write_text(
        hp.read_text(encoding="utf-8")
        + """
-- FROM silver_restricted.traces
# FROM silver_open.traces_open
/* FROM agent_eval_internal.gold_staged_trace_eval */
CREATE OR REPLACE VIEW `agent_eval.v_doc_literals` AS
SELECT
  'FROM silver_restricted.traces' AS s1,
  "FROM obs_traces._AllSpans" AS s2,
  '''FROM agent_eval.eval_results''' AS s3,
  \"\"\"FROM silver_internal.spans\"\"\" AS s4,
  r'silver_restricted\\.trace_payloads' AS s5,
  x
FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_staging_runs`;
""",
        encoding="utf-8",
    )
    assert validate_manifest_invariants(sql_dir, entries) == []


def test_strip_sql_comments_and_literals_handles_both_legacy_failure_modes() -> None:
    # Legacy handoff_contract multi-pass stripper corrupted comment tokens inside string literals.
    in_lit = "SELECT 'http://x#frag' AS u, 'a -- b' AS d, 'x /* y' AS c FROM `p.d.t`"
    stripped = strip_sql_comments_and_literals(in_lit)
    assert stripped == "SELECT '' AS u, '' AS d, '' AS c FROM `p.d.t`"

    # Legacy manifest_validator regex missed `#` comments and double/triple/raw string literals.
    missed = (
        "SELECT \"silver_restricted.traces\" AS a, r'silver_internal.spans' AS b, "
        "'''obs_traces._AllSpans''' AS c # silver_restricted.trace_payloads\n"
        "FROM `p.agent_eval_handoff.gold_handoff_open_kpi`"
    )
    cleaned = strip_sql_comments_and_literals(missed)
    for forbidden in ("silver_restricted", "silver_internal", "obs_traces"):
        assert forbidden not in cleaned
    assert "`p.agent_eval_handoff.gold_handoff_open_kpi`" in cleaned


def test_extract_statement_read_write_ignores_distinct_from_and_execute_immediate_using() -> None:
    stmt = """
    CREATE OR REPLACE PROCEDURE `p.agent_eval.p_demo`()
    BEGIN
      DECLARE v_x STRING DEFAULT 'a';
      CREATE OR REPLACE TEMP TABLE _tmp AS
      SELECT a.id FROM `p.agent_eval.t_src` AS a WHERE a.k IS DISTINCT FROM a.j;
      INSERT INTO `p.agent_eval_handoff.gold_handoff_open_kpi` (id) SELECT id FROM _tmp;
      EXECUTE IMMEDIATE 'SELECT @x' USING v_x AS x;
    END
    """
    rw = extract_statement_read_write(stmt, project_id="p", default_dataset="agent_eval")
    assert rw.kind == "PROCEDURE"
    assert rw.created_object == "p.agent_eval.p_demo"
    assert rw.reads == frozenset({"p.agent_eval.t_src"})
    assert rw.writes == frozenset({"p.agent_eval_handoff.gold_handoff_open_kpi"})


def test_frozen_repo_sql_passes_all_four_modes_and_declares_health_exception() -> None:
    assert validate_manifest_invariants(SQL_DIR, settings=DeploySettings()) == []
    assert (
        validate_manifest_invariants(
            SQL_DIR,
            settings=DeploySettings(traces_dataset_id="aws_glue_catalog.otel_bronze"),
        )
        == []
    )
    assert ("gold/regional/staging_open.sql", "v_regional_handoff_staging_health") in (
        REGIONAL_HANDOFF_ONLY_EXCEPTIONS
    )
    assert len(REGIONAL_HANDOFF_ONLY_EXCEPTIONS) == 1
