"""Direct fast unit tests for `transpiler`, `rewriter`, `silver_rewrites`, and `sqlite_udfs`."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Collection, Sequence

import pytest
import sqlglot
from sqlglot import exp

from bq_eval.core.engine.sql_render import render_sql
from bq_eval.runner.contract.spec import OFFLINE_DEPLOY_SETTINGS
from bq_eval.runner.engine.aggregates import (
    SQLiteArrayAtAgg,
    SQLiteJsonArrayAgg,
    SQLiteQuantileAgg,
    SQLiteStringAgg,
    _typed_order_key,
)
from bq_eval.runner.engine.rewriter import (
    parse_qualified_parts,
    rewrite_qualified_tables,
    rewrite_struct_paths,
    sqlite_table_name,
)
from bq_eval.runner.engine.silver_rewrites import (
    _KNOWN_JSON_IDENTIFIERS,
    is_bool_ast_expr,
    rewrite_silver_bq_expr,
)
from bq_eval.runner.engine.silver_udfs import (
    BQ_JSON_BOOL_FALSE,
    BQ_JSON_BOOL_TRUE,
    register_silver_sqlite_udfs,
)
from bq_eval.runner.engine.sqlite_udfs import (
    EXACT_SQLITE_FUNCTIONS,
    _parse_json_path_tokens,
    new_sqlite_bq_conn,
    normalize_bq_timestamp,
)
from bq_eval.runner.engine.transpiler import OFFLINE_APPROXIMATIONS
from bq_eval.runner.engine.tvf import _transpile_bigquery_sql

pytestmark = pytest.mark.unit


def _exec_bq(conn: sqlite3.Connection, bq_sql: str) -> list[dict[str, object]]:
    sqlite_sql = _transpile_bigquery_sql(bq_sql, default_dataset="agent_eval")
    rows = conn.execute(sqlite_sql).fetchall()
    return [dict(r) for r in rows]


def _functions_registered_on(runner_conn: sqlite3.Connection) -> set[str]:
    """Names `runner_conn` adds to, or replaces on, a plain SQLite connection."""

    def application_defined(conn: sqlite3.Connection) -> set[tuple[str, int]]:
        rows = conn.execute("SELECT name, narg FROM pragma_function_list WHERE builtin = 0")
        return {(str(name).upper(), int(narg)) for name, narg in rows}

    plain = sqlite3.connect(":memory:")
    try:
        return {name for name, _ in application_defined(runner_conn) - application_defined(plain)}
    finally:
        plain.close()


def _classification_problems(
    registered: Collection[str],
    exact: Collection[str],
    approximations: Sequence[tuple[str, str, tuple[str, ...]]],
) -> list[str]:
    listed = [fn for _, _, functions in approximations for fn in functions]
    unclassified = set(registered) - set(exact) - set(listed)
    return [
        *(f"registered but neither exact nor listed: {fn}" for fn in sorted(unclassified)),
        *(f"listed but not registered: {fn}" for fn in sorted(set(listed) - set(registered))),
        *(
            f"declared exact but not registered: {fn}"
            for fn in sorted(set(exact) - set(registered))
        ),
        *(f"both exact and listed: {fn}" for fn in sorted(set(exact) & set(listed))),
        *(f"listed twice: {fn}" for fn in sorted({fn for fn in listed if listed.count(fn) > 1})),
    ]


def test_every_registered_function_is_exact_or_a_listed_approximation(
    clean_sqlite_conn: sqlite3.Connection,
) -> None:
    registered = _functions_registered_on(clean_sqlite_conn)
    assert (
        _classification_problems(registered, EXACT_SQLITE_FUNCTIONS, OFFLINE_APPROXIMATIONS) == []
    )

    names = [name for name, _, _ in OFFLINE_APPROXIMATIONS]
    assert len(names) == len(set(names))
    assert all(
        len(differs) >= 20 and "\n" not in differs for _, differs, _ in OFFLINE_APPROXIMATIONS
    )
    assert {name for name, _, functions in OFFLINE_APPROXIMATIONS if not functions} == {
        "ANY_VALUE",
        "KNOWN_JSON_IDENTIFIERS",
        "AI_GENERATE_TABLE",
        "VALUE_STORAGE",
        "STORAGE_BRIDGE_EXPORT_AND_LOAD",
    }
    assert len(_KNOWN_JSON_IDENTIFIERS) == 36

    clean_sqlite_conn.create_function("BQ_UNCLASSIFIED_PROBE", 1, str)
    assert _classification_problems(
        _functions_registered_on(clean_sqlite_conn), EXACT_SQLITE_FUNCTIONS, OFFLINE_APPROXIMATIONS
    ) == ["registered but neither exact nor listed: BQ_UNCLASSIFIED_PROBE"]
    never_registered = ("GHOST", "Names a function that nothing registers.", ("BQ_GHOST",))
    assert _classification_problems(
        registered, EXACT_SQLITE_FUNCTIONS, (*OFFLINE_APPROXIMATIONS, never_registered)
    ) == ["listed but not registered: BQ_GHOST"]


def test_rewriter_parse_qualified_parts_supports_1_to_4_part_lakehouse_names() -> None:
    assert parse_qualified_parts("my_table") == (None, "my_table")
    assert parse_qualified_parts("agent_eval.eval_results") == ("agent_eval", "eval_results")
    assert parse_qualified_parts("`my-proj.silver_open.traces`") == ("silver_open", "traces")
    assert parse_qualified_parts("my-proj.lake-cat.ns_a.tbl_x") == ("lake_cat__ns_a", "tbl_x")
    assert sqlite_table_name("my-proj.lake-cat.ns_a.tbl_x") == "lake_cat__ns_a__tbl_x"
    assert sqlite_table_name("bare_tbl") == "bare_tbl"
    with pytest.raises(ValueError, match="Unsupported SQL object name"):
        parse_qualified_parts("a.b.c.d.e")
    with pytest.raises(ValueError, match="Invalid object identifier"):
        parse_qualified_parts("agent_eval.bad-table")


def test_rewriter_preserves_ctes_flattens_datasets_and_rewrites_struct_dot_paths(
    clean_sqlite_conn: sqlite3.Connection,
) -> None:
    clean_sqlite_conn.execute(
        "CREATE TABLE silver_open__spans (trace_id TEXT, status TEXT, attributes TEXT)"
    )
    clean_sqlite_conn.execute(
        "INSERT INTO silver_open__spans VALUES (?, ?, ?)",
        ("t1", json.dumps({"code": 2, "msg": "err"}), json.dumps({"a": {"b": "ok"}})),
    )
    ast = sqlglot.parse_one(
        "WITH cte AS (SELECT trace_id, status, attributes FROM `p1.silver_open.spans`) "
        "SELECT c.trace_id, c.status.code AS st_code, c.status.msg AS st_msg "
        "FROM cte AS c",
        read="bigquery",
    )
    flat_ast, flat_map = rewrite_qualified_tables(
        ast, qualify_datasets=True, default_dataset="agent_eval"
    )
    assert "silver_open__spans" in flat_map
    struct_ast = rewrite_struct_paths(flat_ast, flat_to_original=flat_map)
    sqlite_sql = struct_ast.sql("sqlite")
    assert "BQ_STRUCT_FIELD" in sqlite_sql
    rows = [dict(r) for r in clean_sqlite_conn.execute(sqlite_sql).fetchall()]
    assert rows == [{"trace_id": "t1", "st_code": 2, "st_msg": "err"}]


def test_transpiler_qualify_approx_quantiles_safe_cast_and_array_agg(
    clean_sqlite_conn: sqlite3.Connection,
) -> None:
    clean_sqlite_conn.execute(
        "CREATE TABLE agent_eval__metrics (grp TEXT, seq INT, latency REAL, raw_num TEXT, tag TEXT)"
    )
    clean_sqlite_conn.executemany(
        "INSERT INTO agent_eval__metrics VALUES (?, ?, ?, ?, ?)",
        [
            ("a", 1, 100.0, "42", None),
            ("a", 2, 200.0, "not-an-int", "first"),
            ("a", 3, 900.0, "99", "second"),
            ("b", 1, 50.0, "7", "only"),
        ],
    )
    qualify_rows = _exec_bq(
        clean_sqlite_conn,
        "SELECT grp, seq, SAFE_CAST(raw_num AS INT64) AS parsed "
        "FROM `agent_eval.metrics` "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY seq DESC) = 1 "
        "ORDER BY grp",
    )
    assert qualify_rows == [
        {"grp": "a", "seq": 3, "parsed": 99},
        {"grp": "b", "seq": 1, "parsed": 7},
    ]

    agg_rows = _exec_bq(
        clean_sqlite_conn,
        "SELECT grp, "
        "APPROX_QUANTILES(latency, 100)[OFFSET(50)] AS p50, "
        "ARRAY_AGG(tag IGNORE NULLS ORDER BY seq ASC LIMIT 1)[SAFE_OFFSET(0)] AS first_tag, "
        "SAFE_CAST('bad' AS INT64) AS bad_int, "
        "SAFE_CAST('bad' AS FLOAT64) AS bad_flt, "
        "SAFE_CAST('true' AS BOOL) AS good_bool, "
        "ANY_VALUE(seq) AS any_seq "
        "FROM `agent_eval.metrics` GROUP BY grp ORDER BY grp",
    )
    assert agg_rows[0]["grp"] == "a"
    assert float(str(agg_rows[0]["p50"])) == pytest.approx(200.0)
    assert agg_rows[0]["first_tag"] == "first"
    assert agg_rows[0]["bad_int"] is None
    assert agg_rows[0]["bad_flt"] is None
    assert agg_rows[0]["good_bool"] == 1
    assert agg_rows[0]["any_seq"] == 3


def test_transpiler_rejects_negative_and_dynamic_array_offsets() -> None:
    with pytest.raises(NotImplementedError, match="negative array offset"):
        _transpile_bigquery_sql("SELECT ARRAY_AGG(x)[ORDINAL(0)] FROM t")
    with pytest.raises(NotImplementedError, match="dynamic array bracket offset"):
        _transpile_bigquery_sql("SELECT ARRAY_AGG(x)[OFFSET(idx)] FROM t")


def test_silver_rewrites_unnest_with_offset_json_strip_nulls_and_jcs(
    clean_sqlite_conn: sqlite3.Connection,
) -> None:
    clean_sqlite_conn.execute("CREATE TABLE agent_eval__docs (doc_id TEXT, items TEXT)")
    clean_sqlite_conn.execute(
        "INSERT INTO agent_eval__docs VALUES (?, ?)",
        ("d1", json.dumps(["alpha", "beta", "gamma"])),
    )
    rows = _exec_bq(
        clean_sqlite_conn,
        "SELECT d.doc_id, elem, pos "
        "FROM `agent_eval.docs` AS d, UNNEST(JSON_QUERY_ARRAY(d.items, '$')) AS elem WITH OFFSET AS pos "
        "ORDER BY pos",
    )
    assert [r["pos"] for r in rows] == [0, 1, 2]
    assert [r["elem"] for r in rows] == ["alpha", "beta", "gamma"]

    jcs_rows = _exec_bq(
        clean_sqlite_conn,
        "SELECT "
        "TO_JSON_STRING(JSON_STRIP_NULLS(JSON_OBJECT('b', 1, 'a', NULL, 'c', TRUE))) AS stripped, "
        '`silver_internal.jcs_canonicalize`(\'{"b":2,"a":1}\') AS canon, '
        '`silver_internal.jcs_sha256`(\'{"b":2,"a":1}\') AS sha, '
        '`silver_internal.jcs_sha256`(\'{"a":1,"b":2}\') AS sha_same',
    )
    assert jcs_rows[0]["stripped"] == '{"b":1,"c":true}'
    assert jcs_rows[0]["canon"] == '{"a":1,"b":2}'
    assert jcs_rows[0]["sha"] == jcs_rows[0]["sha_same"]
    assert len(str(jcs_rows[0]["sha"])) == 64

    assert is_bool_ast_expr(sqlglot.parse_one("a = 1", read="bigquery")) is True
    assert is_bool_ast_expr(sqlglot.parse_one("CAST(x AS BOOL)", read="bigquery")) is True
    assert is_bool_ast_expr(sqlglot.parse_one("IF(a = 1, TRUE, FALSE)", read="bigquery")) is True
    assert is_bool_ast_expr(sqlglot.parse_one("1 + 2", read="bigquery")) is False
    parsed_fn = sqlglot.parse_one("BYTE_LENGTH('héllo')", read="bigquery")
    rewritten = rewrite_silver_bq_expr(parsed_fn, json_path_fn=lambda e: e)
    assert isinstance(rewritten, exp.Anonymous) and rewritten.name == "BQ_BYTE_LENGTH"


def test_sqlite_udfs_timestamps_json_paths_regex_fingerprint_and_session_user() -> None:
    assert normalize_bq_timestamp("2026-11-25 10:00:00 UTC") == "2026-11-25T10:00:00+00:00"
    assert normalize_bq_timestamp("2026-11-25T10:00:00Z") == "2026-11-25T10:00:00+00:00"
    assert normalize_bq_timestamp(None) is None
    assert _parse_json_path_tokens("$.a['b.c'][0].d") == ["a", "b.c", 0, "d"]

    conn = new_sqlite_bq_conn(
        current_date_utc="2026-11-25",
        current_timestamp_utc="2026-11-25T12:34:56+00:00",
        session_user="alice@example.invalid",
    )
    try:
        rows = _exec_bq(
            conn,
            "SELECT "
            "SESSION_USER() AS u, "
            "CURRENT_DATE('UTC') AS d, "
            "TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), HOUR) AS hr, "
            "TIMESTAMP_DIFF(TIMESTAMP '2026-11-25 11:00:00 UTC', TIMESTAMP '2026-11-25 10:30:00 UTC', MINUTE) AS mins, "
            "DATE_SUB(DATE '2026-11-25', INTERVAL 5 DAY) AS d_sub, "
            "FARM_FINGERPRINT('trace-001') AS fp1, "
            "FARM_FINGERPRINT('trace-001') AS fp2, "
            "REGEXP_CONTAINS('gemini-3.8-flash-001', r'^gemini-\\d') AS rx_ok, "
            "REGEXP_REPLACE('gemini-3.8-flash-001', r'-\\d{3}$', '') AS rx_rep, "
            'JSON_VALUE(\'{"x":{"y.z":42}}\', \'$.x."y.z"\') AS jv, '
            "SAFE_CAST('not-a-ts' AS TIMESTAMP) AS bad_ts, "
            "DIV(17, 5) AS idiv",
        )
    finally:
        conn.close()
    r = rows[0]
    assert r["u"] == "alice@example.invalid"
    assert r["d"] == "2026-11-25"
    assert r["hr"] == "2026-11-25T12:00:00+00:00"
    assert r["mins"] == 30
    assert r["d_sub"] == "2026-11-20"
    assert isinstance(r["fp1"], int) and r["fp1"] == r["fp2"]
    assert r["rx_ok"] == 1
    assert r["rx_rep"] == "gemini-3.8-flash"
    assert r["jv"] == "42"
    assert r["bad_ts"] is None
    assert r["idiv"] == 3


def test_aggregates_typed_ordering_quantiles_array_at_string_and_json_array() -> None:
    keys = [
        _typed_order_key([None], [False]),
        _typed_order_key([1], [False]),
        _typed_order_key([2], [False]),
    ]
    assert keys[0] < keys[1] < keys[2]
    desc_keys = [
        _typed_order_key([2], [True]),
        _typed_order_key([1], [True]),
        _typed_order_key([None], [True]),
    ]
    assert desc_keys[0] < desc_keys[1] < desc_keys[2]

    q = SQLiteQuantileAgg()
    for val in (10.0, 20.0, 30.0, 40.0, 50.0):
        q.step(val, 100, 80)
    assert q.finalize() == pytest.approx(40.0)
    assert SQLiteQuantileAgg().finalize() is None

    arr = SQLiteArrayAtAgg()
    arr.step(None, 1, 0, 1, 1, 0)
    arr.step("second", 1, 0, 1, 20, 0)
    arr.step("first", 1, 0, 1, 10, 0)
    assert arr.finalize() == "first"

    strict_arr = SQLiteArrayAtAgg()
    strict_arr.step("only", 0, 2, 0, 1, 0)
    with pytest.raises(IndexError, match="out of bounds"):
        strict_arr.finalize()

    sagg = SQLiteStringAgg()
    sagg.step("b", "|", 2, 0)
    sagg.step(None, "|", 0, 0)
    sagg.step("a", "|", 1, 0)
    assert sagg.finalize() == "a|b"

    jagg = SQLiteJsonArrayAgg()
    jagg.step('{"x":2}', 1, 2, 0)
    jagg.step('{"x":1}', 1, 1, 0)
    jagg.step('{"x":1}', 1, 3, 0)
    assert jagg.finalize() == '[{"x":1},{"x":2}]'


def test_silver_udfs_non_jcs_json_padding_greatest_least_and_render() -> None:
    rendered = render_sql(
        "${PROJECT_ID}.${SILVER_OPEN_DATASET}.${HANDOFF_SOURCE_REGION_EXPR}",
        OFFLINE_DEPLOY_SETTINGS,
    )
    assert rendered == "showcase-project.silver_open.'local'"

    conn = sqlite3.connect(":memory:")
    try:
        register_silver_sqlite_udfs(
            conn,
            parse_tokens=_parse_json_path_tokens,
            walk_tokens=lambda data, toks: (
                (True, data[toks[0]])
                if isinstance(data, dict) and toks[0] in data
                else (False, None)
            ),
        )
        row = conn.execute(
            "SELECT "
            "BQ_JSON_OBJECT('a', ?, 'b', ?, 'c', '{\"k\":1}'), "
            "BQ_STRUCT_OBJECT('flag', ?, 'raw', '{\"k\":1}'), "
            'BQ_JSON_STRIP_NULLS(\'{"x":null,"y":[1,{"z":null}]}\'), '
            "BQ_JSON_ARRAY_CONTAINS('[\"alpha\",\"beta\"]', 'beta'), "
            "BQ_JSON_ARRAY_CONTAINS('not-json', 'beta'), "
            "BQ_JSON_ENSURE_ARRAY('not-an-array'), "
            "BQ_GREATEST(1, 5, 3), BQ_GREATEST(1, NULL), "
            "BQ_LEAST(9, 2, 4), BQ_LEAST(9, NULL), "
            "LPAD('7', 4, '0'), RPAD('ok', 5, '.'), "
            "BQ_BYTE_LENGTH('hé'), LENGTH(BQ_SHA256_HEX('abc'))",
            (BQ_JSON_BOOL_TRUE, BQ_JSON_BOOL_FALSE, BQ_JSON_BOOL_TRUE),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    assert row[0] == '{"a":true,"b":false,"c":{"k":1}}'
    assert row[1] == '{"flag":true,"raw":"{\\"k\\":1}"}'
    assert row[2] == '{"y":[1,{}]}'
    assert row[3] == 1 and row[4] == 0
    assert row[5] == "[]"
    assert row[6] == 5 and row[7] is None
    assert row[8] == 2 and row[9] is None
    assert row[10] == "0007" and row[11] == "ok..."
    assert row[12] == 3 and row[13] == 64


def test_wide_struct_and_json_object_chunk_within_sqlite_127_arg_limit() -> None:
    """Wide STRUCT / JSON_OBJECT (>63 fields) chunk into BQ_JSON_OBJECT_MERGE under SQLite's 127-arg cap."""
    struct_fields = ", ".join(
        [
            "TRUE AS f_bool",
            "'{\"k\":1}' AS f_raw_json",
            *[f"{i} AS f_{i}" for i in range(68)],
        ]
    )
    struct_sql = _transpile_bigquery_sql(
        f"SELECT STRUCT({struct_fields}) AS obj", default_dataset="agent_eval"
    )
    assert "BQ_JSON_OBJECT_MERGE(" in struct_sql
    struct_ast = sqlglot.parse_one(struct_sql, read="sqlite")
    for fn in struct_ast.find_all(exp.Anonymous):
        assert len(fn.expressions) <= 127, f"{fn.name} exceeded 127 args ({len(fn.expressions)})"

    json_pairs = ", ".join(
        [
            "'f_bool', TRUE",
            "'f_nested', '{\"k\":1}'",
            *[f"'f_{i}', {i}" for i in range(68)],
        ]
    )
    json_sql = _transpile_bigquery_sql(
        f"SELECT JSON_OBJECT({json_pairs}) AS obj", default_dataset="agent_eval"
    )
    assert "BQ_JSON_OBJECT_MERGE(" in json_sql
    json_ast = sqlglot.parse_one(json_sql, read="sqlite")
    for fn in json_ast.find_all(exp.Anonymous):
        assert len(fn.expressions) <= 127, f"{fn.name} exceeded 127 args ({len(fn.expressions)})"

    conn = new_sqlite_bq_conn()
    try:
        s_row = conn.execute(struct_sql).fetchone()
        j_row = conn.execute(json_sql).fetchone()
    finally:
        conn.close()
    assert s_row is not None and j_row is not None
    s_obj = json.loads(str(s_row["obj"]))
    j_obj = json.loads(str(j_row["obj"]))
    assert len(s_obj) == 70 and s_obj["f_bool"] is True and s_obj["f_raw_json"] == '{"k":1}'
    assert s_obj["f_0"] == 0 and s_obj["f_67"] == 67
    assert len(j_obj) == 70 and j_obj["f_bool"] is True and j_obj["f_nested"] == {"k": 1}
    assert j_obj["f_0"] == 0 and j_obj["f_67"] == 67
