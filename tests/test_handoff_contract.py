"""Exact-column schema contract tests and drift negative controls for Gold hand-off (`ADR-055`)."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import (
    FORBIDDEN_HANDOFF_COLUMNS,
    HANDOFF_PROVENANCE_COLUMNS,
    HANDOFF_SCHEMA_TABLES,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffTransferSpec,
)
from bq_eval.core.engine.handoff_schema import load_handoff_schemas
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from bq_eval.deploy.engine.handoff_contract import (
    _parse_insert_statements,
    validate_handoff_contracts,
)
from bq_eval.deploy.engine.handoff_transfer import (
    render_gcs_bridge_transfer_sql,
    render_same_location_transfer_sql,
)
from tests.conftest import SQL_DIR


@pytest.mark.unit
def test_handoff_schema_files_valid_and_free_of_restricted_columns() -> None:
    """All 7 Gold hand-off schemas parse cleanly, carry provenance keys, and omit PII/text."""
    schemas, errs = load_handoff_schemas(SQL_DIR)
    assert errs == [], errs
    assert tuple(schemas.keys()) == HANDOFF_SCHEMA_TABLES
    for table_name in TRANSFERRED_HANDOFF_TABLES:
        names = tuple(col.name for col in schemas[table_name])
        assert names[: len(HANDOFF_PROVENANCE_COLUMNS)] == HANDOFF_PROVENANCE_COLUMNS
        assert not (set(names) & FORBIDDEN_HANDOFF_COLUMNS)


@pytest.mark.sql_runner
def test_handoff_contracts_match_ddl_staging_views_and_transfer_sql() -> None:
    """Exact column parity holds across JSON schemas, DDL, staging INSERTs, views, and transfer SQL."""
    spec = HandoffTransferSpec(
        source_region="us-central1",
        from_time="2026-11-25T09:00:00Z",
        to_time="2026-11-25T11:00:00Z",
        source_project="region-proj",
        hub_project="hub-proj",
    )
    same_sql = render_same_location_transfer_sql(spec, sql_dir=SQL_DIR)
    export_sql, load_sql = render_gcs_bridge_transfer_sql(
        spec.model_copy(update={"staging_gcs_uri": "gs://hub-bridge/handoff"}),
        sql_dir=SQL_DIR,
    )
    schemas, _ = load_handoff_schemas(SQL_DIR)
    projections = {tname: tuple(c.name for c in schemas[tname]) for tname in HANDOFF_SCHEMA_TABLES}

    for mode in ("regional-eval", "gold-hub", "gold"):
        report, stmts = validate_bootstrap_offline(
            DeploySettings(mode=mode, project_id="proj-check")
        )
        assert report.passed, f"{mode}: {report.errors}"
        gold_stmts = [pair for pair in stmts if not pair[0].startswith("silver/")]
        total_cols, errs = validate_handoff_contracts(
            SQL_DIR,
            gold_stmts,
            require_staging_writers=(mode in ("regional-eval", "gold")),
            transfer_projections=projections,
        )
        assert errs == [], f"{mode}: {errs}"
        assert total_cols == sum(len(v) for v in schemas.values())

    # Verify rendered live transfer SQL INSERT statements match exact schemas too.
    for script in (same_sql, load_sql):
        parsed_inserts = {
            tname: (tcols, scols) for tname, tcols, scols in _parse_insert_statements(script)
        }
        for tname in (*TRANSFERRED_HANDOFF_TABLES, "gold_handoff_batches"):
            expected = [c.name for c in schemas[tname]]
            assert parsed_inserts[tname][0] == expected
            assert parsed_inserts[tname][1] == expected
    assert "EXPORT DATA OPTIONS" in export_sql
    assert "LOAD DATA OVERWRITE" in load_sql
    assert "LOAD DATA OVERWRITE TEMP TABLE" not in load_sql


def _assert_ddl_insert_and_hub_guard_negatives(tmp_path: Path) -> None:
    def _copy(name: str) -> Path:
        dst = tmp_path / name
        shutil.copytree(SQL_DIR, dst)
        return dst

    mut_alter = _copy("mut_alter")
    alter_p = mut_alter / "gold" / "shared" / "handoff_ddl.sql"
    alter_p.write_text(
        alter_p.read_text(encoding="utf-8")
        + "\nALTER TABLE `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes` ADD COLUMN extra_col STRING;\n",
        encoding="utf-8",
    )
    r_alter, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold-hub", project_id="hub-proj"), sql_dir=mut_alter
    )
    assert not r_alter.passed
    assert any("ALTER TABLE" in err for err in r_alter.errors), r_alter.errors

    mut_colless = _copy("mut_colless")
    colless_p = mut_colless / "gold" / "regional" / "staging_restricted.sql"
    colless_p.write_text(
        colless_p.read_text(encoding="utf-8").replace(
            "    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcome_traces` (\n"
            "      source_region, window_from_time, window_to_time,\n"
            "      outcome_id, trace_id, business_unit, verdict_cost_share, activity_time, staged_at\n"
            "    )\n",
            "    INSERT INTO `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcome_traces`\n",
            1,
        ),
        encoding="utf-8",
    )
    r_colless, _ = validate_bootstrap_offline(
        DeploySettings(mode="regional-eval", project_id="reg-proj"), sql_dir=mut_colless
    )
    assert not r_colless.passed
    assert any("gold_handoff_outcome_traces" in err for err in r_colless.errors), r_colless.errors

    mut_unquoted = _copy("mut_unquoted")
    hub_p = mut_unquoted / "gold" / "shared" / "calibration_views.sql"
    hub_p.write_text(
        hub_p.read_text(encoding="utf-8")  # noqa: S608
        + "\nCREATE OR REPLACE VIEW `agent_eval.v_bad_unquoted` AS SELECT eval_id FROM agent_eval.eval_results;\n",
        encoding="utf-8",
    )
    r_unq, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold-hub", project_id="hub-proj"), sql_dir=mut_unquoted
    )
    assert not r_unq.passed
    assert any("eval_results" in err for err in r_unq.errors), r_unq.errors


@pytest.mark.slow
def test_column_drift_on_any_side_fails_contract_validation(tmp_path: Path) -> None:
    """Adding or altering one column on schema, DDL, staging INSERT, view, or transfer fails loudly."""

    def _copy_sql(name: str) -> Path:
        dst = tmp_path / name
        shutil.copytree(SQL_DIR, dst)
        return dst

    mut_schema = _copy_sql("mut_schema")
    schema_p = mut_schema / "gold" / "schema" / "gold_handoff_trace_eval.json"
    cols = json.loads(schema_p.read_text(encoding="utf-8"))
    cols.append(
        {
            "name": "unexpected_extra_col",
            "type": "STRING",
            "mode": "NULLABLE",
            "description": "Synthetic extra column injected to test drift detection.",
        }
    )
    schema_p.write_text(json.dumps(cols), encoding="utf-8")
    r_schema, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold-hub", project_id="hub-proj"), sql_dir=mut_schema
    )
    assert not r_schema.passed
    assert any("gold_handoff_trace_eval" in err for err in r_schema.errors), r_schema.errors

    mut_ddl = _copy_sql("mut_ddl")
    ddl_p = mut_ddl / "gold" / "shared" / "handoff_ddl.sql"
    ddl_p.write_text(
        ddl_p.read_text(encoding="utf-8").replace(
            "  infra_cost_usd FLOAT64,\n  staged_at TIMESTAMP NOT NULL",
            "  infra_cost_usd FLOAT64,\n  extra_ddl_col STRING,\n  staged_at TIMESTAMP NOT NULL",
            1,
        ),
        encoding="utf-8",
    )
    r_ddl, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold-hub", project_id="hub-proj"), sql_dir=mut_ddl
    )
    assert not r_ddl.passed
    assert any("gold_handoff_outcomes" in err for err in r_ddl.errors), r_ddl.errors

    mut_ins = _copy_sql("mut_ins")
    stg_p = mut_ins / "gold" / "regional" / "staging_restricted.sql"
    stg_p.write_text(
        stg_p.read_text(encoding="utf-8")
        .replace(
            "      outcome_id, trace_id, business_unit, verdict_cost_share, activity_time, staged_at\n    )\n    SELECT\n",
            "      outcome_id, trace_id, business_unit, verdict_cost_share, activity_time, staged_at, extra_ins_col\n    )\n    SELECT\n",
            1,
        )
        .replace(
            "      business_unit, verdict_cost_share, activity_time, staged_at\n    FROM _tmp_outcome_traces;",
            "      business_unit, verdict_cost_share, activity_time, staged_at, 'x' AS extra_ins_col\n    FROM _tmp_outcome_traces;",
            1,
        ),
        encoding="utf-8",
    )
    r_ins, _ = validate_bootstrap_offline(
        DeploySettings(mode="regional-eval", project_id="reg-proj"), sql_dir=mut_ins
    )
    assert not r_ins.passed
    assert any("gold_handoff_outcome_traces" in err for err in r_ins.errors), r_ins.errors

    mut_view = _copy_sql("mut_view")
    v_p = mut_view / "gold" / "shared" / "verdicts_and_ab.sql"
    v_p.write_text(
        v_p.read_text(encoding="utf-8").replace(
            "  is_synthetic,\n  evaluated_at",
            "  is_synthetic,\n  'x' AS extra_verdict_col,\n  evaluated_at",
            1,
        ),
        encoding="utf-8",
    )
    r_view, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold-hub", project_id="hub-proj"), sql_dir=mut_view
    )
    assert not r_view.passed
    assert any("v_eval_verdicts_text_free" in err for err in r_view.errors), r_view.errors

    schemas_for_proj, _ = load_handoff_schemas(SQL_DIR)
    bad_proj = {
        tname: tuple(c.name for c in schemas_for_proj[tname]) for tname in HANDOFF_SCHEMA_TABLES
    }
    bad_proj["gold_handoff_bq_query_jobs"] = (*bad_proj["gold_handoff_bq_query_jobs"], "extra_col")
    bad_proj["gold_handoff_batches"] = (*bad_proj["gold_handoff_batches"][:-1],)
    _, stmts = validate_bootstrap_offline(DeploySettings(mode="gold-hub", project_id="hub-proj"))
    _, proj_errs = validate_handoff_contracts(
        SQL_DIR, stmts, require_staging_writers=False, transfer_projections=bad_proj
    )
    assert any("gold_handoff_bq_query_jobs" in err for err in proj_errs), proj_errs
    assert any("gold_handoff_batches" in err for err in proj_errs), proj_errs

    _assert_ddl_insert_and_hub_guard_negatives(tmp_path)

    mut_forb = _copy_sql("mut_forb")
    forb_p = mut_forb / "gold" / "schema" / "gold_handoff_eval_verdicts.json"
    forb_cols = json.loads(forb_p.read_text(encoding="utf-8"))
    forb_cols.append(
        {
            "name": "reasoning_trace",
            "type": "STRING",
            "mode": "NULLABLE",
            "description": "Forbidden raw rationale text injected for negative test.",
        }
    )
    forb_p.write_text(json.dumps(forb_cols), encoding="utf-8")
    _, forb_errs = load_handoff_schemas(mut_forb)
    assert any("reasoning_trace" in err for err in forb_errs), forb_errs
