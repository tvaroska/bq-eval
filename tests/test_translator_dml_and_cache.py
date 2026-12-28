"""Direct fast unit tests for `dml`, `tvf`, and `cache` translator modules."""

from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.engine.sql_text import split_sql_statements
from bq_eval.runner.engine.cache import (
    _compute_runner_engine_fingerprint,
    _resolve_cache_dir,
    _runner_engine_fingerprint,
    compute_manifest_validation_fingerprint,
    compute_sql_tree_fingerprint,
    is_manifest_validation_cached,
    load_staged_query,
    load_warehouse_template_disk,
    save_manifest_validation_cached,
    save_staged_query,
    save_warehouse_template_disk,
)
from bq_eval.runner.engine.dml import (
    MergeContext,
    execute_alter_table_ddl,
    execute_create_table_ddl,
    execute_merge_statement,
)
from bq_eval.runner.engine.procedures import canonical_procedure_key, parse_procedure_def
from bq_eval.runner.engine.rewriter import sqlite_table_name
from bq_eval.runner.engine.tvf import (
    TableFunctionRegistry,
    _transpile_bigquery_sql,
    transpile_bigquery_staged,
)

pytestmark = pytest.mark.unit


def test_split_sql_statements_preserves_procedures_transactions_and_case() -> None:
    script = """
    -- Leading comment; with semicolon inside
    CREATE TABLE IF NOT EXISTS `agent_eval.t1` (id STRING, note STRING);
    CREATE OR REPLACE PROCEDURE `agent_eval.p_run`()
    BEGIN
      DECLARE x INT64 DEFAULT 1;
      BEGIN TRANSACTION;
        SELECT CASE WHEN x = 1 THEN 'a;b' ELSE 'c' END;
      COMMIT TRANSACTION;
    END;
    SELECT 1;
    """
    stmts = split_sql_statements(script)
    assert len(stmts) == 3
    assert stmts[0].startswith("CREATE TABLE IF NOT EXISTS")
    assert stmts[1].startswith("CREATE OR REPLACE PROCEDURE")
    assert "BEGIN TRANSACTION;" in stmts[1] and stmts[1].endswith("END")
    assert stmts[2] == "SELECT 1"


def test_dml_create_alter_and_merge_update_insert(clean_sqlite_conn: sqlite3.Connection) -> None:
    table_cols: dict[str, tuple[str, ...]] = {}
    create_ast = sqlglot.parse_one(
        "CREATE TABLE IF NOT EXISTS `agent_eval.items` (id STRING, score INT64, cost FLOAT64)",
        read="bigquery",
    )
    assert isinstance(create_ast, exp.Create)
    tname = execute_create_table_ddl(clean_sqlite_conn, table_cols, create_ast, sqlite_table_name)
    assert tname == "agent_eval__items"
    assert table_cols[tname] == ("id", "score", "cost")

    alter_ast = sqlglot.parse_one(
        "ALTER TABLE `agent_eval.items` ADD COLUMN IF NOT EXISTS note STRING, ADD COLUMN IF NOT EXISTS score INT64",
        read="bigquery",
    )
    assert isinstance(alter_ast, exp.Alter)
    execute_alter_table_ddl(clean_sqlite_conn, table_cols, alter_ast, sqlite_table_name)
    assert table_cols[tname] == ("id", "score", "cost", "note")

    clean_sqlite_conn.execute(
        "INSERT INTO agent_eval__items (id, score, cost, note) VALUES ('k1', 2, 0.10, 'old')"
    )
    reg = TableFunctionRegistry(default_dataset="agent_eval")
    merge_ast = sqlglot.parse_one(
        """
        MERGE INTO `agent_eval.items` AS target
        USING (
          SELECT 'k1' AS id, 4 AS score, 0.25 AS cost, 'updated' AS note
          UNION ALL
          SELECT 'k2' AS id, 3 AS score, 0.50 AS cost, 'inserted' AS note
        ) AS src
        ON target.id = src.id
        WHEN MATCHED THEN
          UPDATE SET score = src.score, cost = src.cost, note = src.note
        WHEN NOT MATCHED THEN
          INSERT (id, score, cost, note) VALUES (src.id, src.score, src.cost, src.note)
        """,
        read="bigquery",
    )
    assert isinstance(merge_ast, exp.Merge)
    ctx = MergeContext(
        conn=clean_sqlite_conn,
        registry=reg,
        default_dataset="agent_eval",
        resolve_name=sqlite_table_name,
    )
    merged_tbl = execute_merge_statement(merge_ast, ctx)
    assert merged_tbl == "agent_eval__items"
    rows = [
        dict(r) for r in clean_sqlite_conn.execute("SELECT * FROM agent_eval__items ORDER BY id")
    ]
    assert rows == [
        {"id": "k1", "score": 4, "cost": 0.25, "note": "updated"},
        {"id": "k2", "score": 3, "cost": 0.50, "note": "inserted"},
    ]


def test_tvf_param_shadowing_nested_hoisting_and_cycle_rejection(
    clean_sqlite_conn: sqlite3.Connection,
) -> None:
    clean_sqlite_conn.execute("CREATE TABLE silver_open__events (id TEXT, cutoff INT, val INT)")
    clean_sqlite_conn.executemany(
        "INSERT INTO silver_open__events VALUES (?, ?, ?)",
        [("e1", 5, 10), ("e2", 15, 20), ("e3", 25, 30)],
    )
    reg = TableFunctionRegistry(default_dataset="agent_eval")

    # Outer TVF parameter `cutoff` passes into inner TVF while qualified `fe.cutoff` & CTE output `cutoff` shadow it.
    tvf_inner = sqlglot.parse_one(
        """
        CREATE OR REPLACE TABLE FUNCTION `silver_open.filtered_events`(min_val INT64) AS (
          SELECT id, cutoff, val FROM `silver_open.events` WHERE val >= min_val
        )
        """,
        read="bigquery",
    )
    tvf_outer = sqlglot.parse_one(
        """
        CREATE OR REPLACE TABLE FUNCTION `agent_eval.high_events`(cutoff INT64) AS (
          WITH src AS (
            SELECT fe.id, fe.cutoff AS cutoff, fe.val FROM `silver_open.filtered_events`(cutoff) AS fe
          )
          SELECT id, cutoff AS col_cutoff, val FROM src WHERE cutoff >= 10
        )
        """,
        read="bigquery",
    )
    assert isinstance(tvf_inner, exp.Create) and isinstance(tvf_outer, exp.Create)
    reg.register_ast(tvf_inner)
    reg.register_ast(tvf_outer)
    assert len(reg.specs()) == 2

    stages, root_sql = transpile_bigquery_staged(
        sqlglot.parse_one(
            "SELECT id, col_cutoff, val FROM `agent_eval.high_events`(15) ORDER BY id",
            read="bigquery",
        ),
        registry=reg,
        default_dataset="agent_eval",
    )
    assert len(stages) >= 1
    for stg_name, stg_sql in stages:
        clean_sqlite_conn.execute(f"DROP TABLE IF EXISTS {stg_name}")
        clean_sqlite_conn.execute(f"CREATE TEMP TABLE {stg_name} AS {stg_sql}")
    rows = [dict(r) for r in clean_sqlite_conn.execute(root_sql).fetchall()]
    assert rows == [
        {"id": "e2", "col_cutoff": 15, "val": 20},
        {"id": "e3", "col_cutoff": 25, "val": 30},
    ]

    # Mutual cycle must fail deterministically instead of infinite recursion.
    cyc_a = sqlglot.parse_one(
        "CREATE OR REPLACE TABLE FUNCTION `agent_eval.cyc_a`() AS (SELECT * FROM `agent_eval.cyc_b`())",
        read="bigquery",
    )
    cyc_b = sqlglot.parse_one(
        "CREATE OR REPLACE TABLE FUNCTION `agent_eval.cyc_b`() AS (SELECT * FROM `agent_eval.cyc_a`())",
        read="bigquery",
    )
    assert isinstance(cyc_a, exp.Create) and isinstance(cyc_b, exp.Create)
    reg.register_ast(cyc_a)
    reg.register_ast(cyc_b)
    with pytest.raises(ValueError, match="cycle"):
        _transpile_bigquery_sql("SELECT * FROM `agent_eval.cyc_a`()", registry=reg)


def test_cache_fingerprints_stage_roundtrip_warehouse_template_and_corrupt_json_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    clean_sqlite_conn: sqlite3.Connection,
) -> None:
    monkeypatch.setenv("BQ_EVAL_RUNNER_CACHE_DIR", "off")
    assert _resolve_cache_dir() is None
    assert load_staged_query("fp1", "agent_eval", "SELECT 1") is None

    cache_dir = tmp_path / "runner_cache"
    monkeypatch.setenv("BQ_EVAL_RUNNER_CACHE_DIR", str(cache_dir))
    assert _resolve_cache_dir() == cache_dir

    fp = _runner_engine_fingerprint()
    assert len(fp) == 24
    sql_a = tmp_path / "a.sql"
    sql_a.write_text("SELECT 1;", encoding="utf-8")
    tree_fp_1 = compute_sql_tree_fingerprint(tmp_path, ("a.sql",), {"P": "1"})
    tree_fp_2 = compute_sql_tree_fingerprint(tmp_path, ("a.sql",), {"P": "2"})
    assert tree_fp_1 != tree_fp_2

    stages = (("_bq_tvf_1", "DROP TABLE IF EXISTS _bq_tvf_1", "SELECT 1", frozenset({"t1"})),)
    save_staged_query("regfp", "agent_eval", "SELECT * FROM t1", stages, "SELECT * FROM _bq_tvf_1")
    loaded = load_staged_query("regfp", "agent_eval", "SELECT * FROM t1")
    assert loaded == (stages, "SELECT * FROM _bq_tvf_1")

    # Corrupt JSON cache entry degrades gracefully to cache miss (`None`).
    stage_files = list((cache_dir / "stages").glob("*.json"))
    assert len(stage_files) == 1
    stage_files[0].write_text("{corrupt-json", encoding="utf-8")
    assert load_staged_query("regfp", "agent_eval", "SELECT * FROM t1") is None

    # Warehouse SQLite + metadata roundtrip and corrupt metadata recovery.
    clean_sqlite_conn.execute("CREATE TABLE agent_eval__demo (id TEXT)")
    clean_sqlite_conn.execute("INSERT INTO agent_eval__demo VALUES ('ok')")
    clean_sqlite_conn.commit()
    save_warehouse_template_disk(
        "tpl_fp_01",
        clean_sqlite_conn,
        {"agent_eval__demo": ("id",)},
        {"agent_eval__demo": ("id",)},
        "reg_fp_01",
    )
    meta = load_warehouse_template_disk("tpl_fp_01")
    assert meta is not None
    assert meta.registry_fingerprint == "reg_fp_01"
    assert meta.table_columns == {"agent_eval__demo": ("id",)}
    assert meta.db_path.is_file()

    meta.db_path.with_suffix(".json").write_text('{"bad": 1}', encoding="utf-8")
    assert load_warehouse_template_disk("tpl_fp_01") is None


def test_procedures_parser_and_deploy_settings_shape3_prefix_sqli_rejection() -> None:
    assert canonical_procedure_key("`proj.agent_eval.Run_Job`") == "agent_eval.run_job"
    assert canonical_procedure_key("Run_Job", default_dataset="agent_eval") == "agent_eval.run_job"
    assert parse_procedure_def("SELECT 1") is None

    proc = parse_procedure_def(
        """
        CREATE OR REPLACE PROCEDURE `p1.agent_eval.refresh_demo`(
          IN p_from TIMESTAMP,
          p_tags ARRAY<STRING>,
          OUT p_cnt INT64
        )
        BEGIN
          DECLARE v_ok BOOL DEFAULT TRUE;
          SET p_cnt = 1;
        END;
        """
    )
    assert proc is not None
    assert proc.canonical_key == "agent_eval.refresh_demo"
    assert proc.params == (("p_from", "TIMESTAMP"), ("p_tags", "ARRAY<STRING>"), ("p_cnt", "INT64"))
    assert "DECLARE v_ok BOOL DEFAULT TRUE;" in proc.body_sql

    with pytest.raises(ValueError, match="Invalid shape3_prefix"):
        DeploySettings(shape3_prefix="evil']); DROP TABLE x; --")
    with pytest.raises(ValueError, match="Invalid shape3_prefix"):
        DeploySettings(shape3_prefix="bq-eval/../escape/")


def test_engine_fingerprint_invalidates_on_settings_manifest_version_and_validation_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mutating deploy_settings, sql_manifest, package version, or SQL/schemas invalidates cache keys."""
    pkg_src = Path(__file__).resolve().parents[1] / "bq_eval"
    pkg_copy = tmp_path / "bq_eval"
    shutil.copytree(pkg_src, pkg_copy, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    base_fp = _compute_runner_engine_fingerprint(pkg_copy)

    for rel in (
        "core/contract/deploy_settings.py",
        "core/contract/sql_manifest.py",
        "__init__.py",
        "core/engine/resources.py",
        "core/engine/manifest_validator.py",
        "core/engine/sql_read_set.py",
        "runner/contract/spec.py",
    ):
        target = pkg_copy / rel
        original = target.read_bytes()
        target.write_bytes(original + b"\n# cache key mutation\n")
        assert _compute_runner_engine_fingerprint(pkg_copy) != base_fp, rel
        target.write_bytes(original)

    cache_dir = tmp_path / "manifest_cache"
    monkeypatch.setenv("BQ_EVAL_RUNNER_CACHE_DIR", str(cache_dir))
    sql_dir = tmp_path / "sql"
    (sql_dir / "gold" / "schema" / "outward").mkdir(parents=True)
    (sql_dir / "gold" / "a.sql").write_text("SELECT 1;\n", encoding="utf-8")
    (sql_dir / "gold" / "schema" / "outward" / "v.json").write_text("[]", encoding="utf-8")

    mfp1 = compute_manifest_validation_fingerprint(sql_dir)
    assert not is_manifest_validation_cached(mfp1)
    save_manifest_validation_cached(mfp1)
    assert is_manifest_validation_cached(mfp1)

    (sql_dir / "gold" / "schema" / "outward" / "v.json").write_text(
        '[{"name":"x"}]', encoding="utf-8"
    )
    mfp2 = compute_manifest_validation_fingerprint(sql_dir)
    assert mfp2 != mfp1
    assert not is_manifest_validation_cached(mfp2)

    (sql_dir / "stray.sql").write_text("SELECT 2;\n", encoding="utf-8")
    assert compute_manifest_validation_fingerprint(sql_dir) != mfp2


def test_t1_register_sql_delete_then_unrelated_load_rows_flushes_stale_stages() -> None:
    """`T-1`: `register_sql` DELETE followed by unrelated `load_rows` never leaves stale TVF stages."""
    from bq_eval.runner.engine.loader import OfflineSqlRunner

    schema = """
    CREATE TABLE `agent_eval.t_a` (id STRING);
    CREATE TABLE `agent_eval.t_b` (id STRING);
    CREATE OR REPLACE TABLE FUNCTION `agent_eval.tvf_a`() AS (
      SELECT id FROM `agent_eval.t_a` ORDER BY id
    );
    """
    warm = OfflineSqlRunner()
    warm.register_sql(schema)
    warm.load_rows("agent_eval.t_a", [{"id": "1"}, {"id": "2"}], append=False)
    warm.load_rows("agent_eval.t_b", [{"id": "x"}], append=False)
    assert [r["id"] for r in warm.query("SELECT * FROM `agent_eval.tvf_a`()").rows] == ["1", "2"]
    # Fast path without prior DML preserves cached temp stage across unrelated load_rows.
    assert warm._live_stage_sigs
    warm.load_rows("agent_eval.t_b", [{"id": "y"}], append=True)
    assert warm._live_stage_sigs

    warm.register_sql("DELETE FROM `agent_eval.t_a` WHERE id = '1'")
    warm.load_rows("agent_eval.t_b", [{"id": "z"}], append=True)
    after_warm = [r["id"] for r in warm.query("SELECT * FROM `agent_eval.tvf_a`()").rows]
    warm.clear_temp_stages()
    after_clear = [r["id"] for r in warm.query("SELECT * FROM `agent_eval.tvf_a`()").rows]

    cold = OfflineSqlRunner()
    cold.register_sql(schema)
    cold.load_rows("agent_eval.t_a", [{"id": "2"}], append=False)
    after_cold = [r["id"] for r in cold.query("SELECT * FROM `agent_eval.tvf_a`()").rows]
    assert after_warm == after_clear == after_cold == ["2"]
