"""Trace-store JSONL loader and in-memory offline SQL runner (`ADR-010`, `ADR-032`)."""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import TracebackType

import sqlglot
from sqlglot import exp

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.engine.sql_render import render_sql
from bq_eval.core.engine.sql_text import split_sql_statements
from bq_eval.runner.contract.spec import (
    OFFLINE_DEPLOY_SETTINGS,
    FixtureTableLoadResult,
    RunnerConfig,
    RunnerQueryResult,
)
from bq_eval.runner.engine.cache import (
    PreparedStage,
    load_staged_query,
    save_staged_query,
)
from bq_eval.runner.engine.dml import (
    MergeContext,
    execute_alter_table_ddl,
    execute_create_table_ddl,
    execute_merge_statement,
)
from bq_eval.runner.engine.fixtures import (
    INDEXED_JOIN_COLS,
    SAFE_COL_RE,
    SqliteLoadTarget,
    build_create_index_sql,
    load_jsonl_rows,
    load_rows_into_sqlite,
    read_manifest_entries,
)
from bq_eval.runner.engine.procedures import (
    AiGenerateTableHandler,
    StoredProcedureDef,
    canonical_procedure_key,
    execute_stored_procedure,
    parse_procedure_def,
)
from bq_eval.runner.engine.silver_udfs import silver_manifest_table_map
from bq_eval.runner.engine.sqlite_udfs import (
    new_sqlite_bq_conn,
    normalize_bq_timestamp,
)
from bq_eval.runner.engine.tvf import (
    TableFunctionRegistry,
    parse_qualified_parts,
    sqlite_table_name,
    transpile_bigquery_ast,
    transpile_bigquery_staged,
)


class EmptyQueryResultError(AssertionError):
    """Raised when a query returns zero rows against a non-empty expected dataset."""


_STAGE_DEP_RE = re.compile(
    r"\b([A-Za-z_][A-Za-z0-9_]*__[A-Za-z_][A-Za-z0-9_]*|_bq_tvf_[0-9a-f]{12})\b"
)
_STAGED_QUERY_CACHE: dict[
    tuple[str, str | None, str],
    tuple[tuple[PreparedStage, ...], str],
] = {}
_PARSED_STMT_CACHE: dict[str, tuple[exp.Expr, ...]] = {}


def _build_temp_table_as_sql(table_name: str, select_sql: str) -> tuple[str, str]:
    if not SAFE_COL_RE.fullmatch(table_name):
        raise ValueError(f"Invalid temp stage table name: {table_name!r}")
    drop_stmt = f"DROP TABLE IF EXISTS {table_name}"
    create_stmt = f"CREATE TEMPORARY TABLE {table_name} AS {select_sql}"
    return drop_stmt, create_stmt


class OfflineSqlRunner:
    """In-memory BigQuery-to-SQLite runner supporting TVFs, dataset names, and record/list rows."""

    def __init__(self, config: RunnerConfig | None = None) -> None:
        self.config = config or RunnerConfig()
        self.conn = new_sqlite_bq_conn(
            current_date_utc=self.config.current_date_utc,
            current_timestamp_utc=self.config.current_timestamp_utc,
            session_user=self.config.session_user,
        )
        self.registry = TableFunctionRegistry(default_dataset=self.config.default_dataset)
        self._table_columns: dict[str, tuple[str, ...]] = {}
        self._ddl_table_columns: dict[str, tuple[str, ...]] = {}
        self._table_versions: dict[str, int] = {}
        self._live_stage_sigs: dict[str, tuple[object, ...]] = {}
        self._live_temp_drops: list[str] = []
        self._stage_snapshot: tuple[object, ...] = ()
        self._hydrate_registry: Callable[[], None] | None = None
        self._procedures: dict[str, StoredProcedureDef] = {}

    def _ensure_registry_hydrated(self) -> None:
        if self._hydrate_registry is not None:
            fn = self._hydrate_registry
            self._hydrate_registry = None
            fn()

    def _current_stage_snapshot(self) -> tuple[object, ...]:
        ver_row = self.conn.execute("PRAGMA main.schema_version").fetchone()
        return (
            self.conn.total_changes,
            int(ver_row[0]) if ver_row is not None else 0,
            self.registry.version_token,
            self.config.current_date_utc,
            self.config.current_timestamp_utc,
            self.config.session_user,
            self.config.default_dataset,
        )

    def _bump_table_version(self, sqlite_name: str) -> None:
        key = sqlite_name.lower()
        self._table_versions[key] = self._table_versions.get(key, 0) + 1
        if self._live_stage_sigs:
            self._stage_snapshot = self._current_stage_snapshot()

    def set_session_user(self, session_user: str) -> None:
        """Switch active `SESSION_USER()` identity on this warehouse and invalidate cached stages."""
        self.config = self.config.model_copy(update={"session_user": session_user})
        self.conn.create_function("BQ_SESSION_USER", 0, lambda u=session_user: u)
        self.conn.create_function("SESSION_USER", 0, lambda u=session_user: u)
        self.clear_temp_stages()

    def set_current_timestamp(self, ts_utc: str) -> None:
        """Switch active `CURRENT_TIMESTAMP()` / `CURRENT_DATE()` on this warehouse."""
        norm = normalize_bq_timestamp(ts_utc) or ts_utc
        self.config = self.config.model_copy(
            update={"current_timestamp_utc": norm, "current_date_utc": norm[:10]}
        )
        self.conn.create_function("BQ_CURRENT_TIMESTAMP", 0, lambda v=norm: v)
        self.conn.create_function("BQ_CURRENT_DATE", 0, lambda d=norm[:10]: d)
        self.clear_temp_stages()

    def clear_temp_stages(self) -> None:
        """Drop any cached temporary TVF/view stage tables from this SQLite connection."""
        for drop_sql in reversed(self._live_temp_drops):
            self.conn.execute(drop_sql)
        self._live_stage_sigs.clear()
        self._live_temp_drops.clear()
        self._stage_snapshot = self._current_stage_snapshot()

    def _resolve_sqlite_table_name(self, raw_name: str) -> str:
        dataset, obj = parse_qualified_parts(raw_name)
        effective_dataset = dataset or self.config.default_dataset
        return f"{effective_dataset}__{obj}" if effective_dataset else sqlite_table_name(raw_name)

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> OfflineSqlRunner:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def load_rows(
        self,
        target_table: str,
        rows: Sequence[Mapping[str, object]],
        *,
        append: bool = False,
        extra_columns: Sequence[str] = (),
    ) -> FixtureTableLoadResult:
        """Load JSON/trace-store rows with nested record and list fields into SQLite."""
        # Flush cached stages if prior DML/DDL moved the snapshot before `_bump_table_version` updates it (`T-1`).
        if self._live_stage_sigs and self._current_stage_snapshot() != self._stage_snapshot:
            self.clear_temp_stages()
        sqlite_name = self._resolve_sqlite_table_name(target_table)
        result = load_rows_into_sqlite(
            self.conn,
            self._table_columns,
            self._ddl_table_columns,
            SqliteLoadTarget(
                target_table=target_table,
                sqlite_name=sqlite_name,
                append=append,
                extra_columns=extra_columns,
            ),
            rows,
        )
        self._bump_table_version(sqlite_name)
        return result

    def load_jsonl(
        self,
        target_table: str,
        path: Path,
        *,
        append: bool = False,
        extra_columns: Sequence[str] = (),
    ) -> FixtureTableLoadResult:
        """Load a JSONL fixture file into `target_table`."""
        return self.load_rows(
            target_table,
            load_jsonl_rows(path),
            append=append,
            extra_columns=extra_columns,
        )

    def load_manifest(
        self,
        manifest_path: Path,
        *,
        table_map: Mapping[str, str] | None = None,
        schema_dir: Path | None = None,
    ) -> list[FixtureTableLoadResult]:
        """Load every fixture table listed in a Silver fixture `manifest.json`."""
        return [
            self.load_jsonl(
                target_table,
                fixture_path,
                append=append,
                extra_columns=extra_cols,
            )
            for target_table, fixture_path, append, extra_cols in read_manifest_entries(
                manifest_path, table_map=table_map, schema_dir=schema_dir
            )
        ]

    def load_silver_manifest(
        self,
        manifest_path: Path,
        *,
        schema_dir: Path | None = None,
        settings: DeploySettings | None = None,
    ) -> list[FixtureTableLoadResult]:
        """Load manifest fixtures into canonical ADR-048 dataset-qualified Silver tables."""
        return self.load_manifest(
            manifest_path, table_map=silver_manifest_table_map(settings), schema_dir=schema_dir
        )

    def register_silver_file(
        self, sql_path: Path, *, settings: DeploySettings | None = None
    ) -> list[str]:
        """Render one file under `sql/` with `settings` (or offline defaults) and register its SQL objects."""
        rendered = render_sql(
            sql_path.read_text(encoding="utf-8"), settings or OFFLINE_DEPLOY_SETTINGS
        )
        return self.register_sql(rendered)

    def _register_table_stmt(self, stmt: exp.Create) -> str | None:
        props = stmt.args["properties"].expressions if stmt.args.get("properties") else ()
        if any(isinstance(p, exp.ExternalProperty) for p in props):
            return "external_table"
        created = execute_create_table_ddl(
            self.conn,
            self._table_columns,
            stmt,
            self._resolve_sqlite_table_name,
        )
        if created is not None and created in self._table_columns:
            self._ddl_table_columns[created] = self._table_columns[created]
        return created

    def _register_create_stmt(self, stmt: exp.Create) -> str | None:
        kind_upper = str(stmt.args.get("kind", "")).upper()
        static_kinds = {"SCHEMA": "", "MODEL": "model", "PROCEDURE": "procedure"}
        handled: str | None = static_kinds.get(kind_upper)
        if handled is not None:
            return handled
        if kind_upper == "TABLE":
            handled = self._register_table_stmt(stmt)
        elif isinstance(stmt.this, exp.UserDefinedFunction):
            if kind_upper == "FUNCTION" and stmt.args.get("returns") is not None:
                udf_name = stmt.this.this.sql("bigquery") if stmt.this.this else "udf"
                handled = udf_name.replace("`", "")
            else:
                handled = self.registry.register_ast(stmt).to_spec().canonical_key
        elif (
            kind_upper == "VIEW"
            and isinstance(stmt.this, exp.Table)
            and stmt.expression is not None
        ):
            handled = self.registry.register_view_ast(stmt)
        return handled

    def _execute_parsed_stmt(self, stmt: exp.Expr) -> str | None:
        if isinstance(stmt, exp.Command):
            raw_cmd = stmt.sql("bigquery").upper()
            skip_tokens = ("CREATE EXTERNAL TABLE", "CREATE SCHEMA", "CREATE MODEL", "PROCEDURE")
            if any(tok in raw_cmd for tok in skip_tokens):
                return "external_or_procedural"
        if isinstance(stmt, exp.Create):
            handled = self._register_create_stmt(stmt)
            if handled is not None:
                return handled or None
        if isinstance(stmt, exp.Alter):
            altered = execute_alter_table_ddl(
                self.conn,
                self._table_columns,
                stmt,
                self._resolve_sqlite_table_name,
            )
            if altered in self._table_columns:
                self._ddl_table_columns[altered] = self._table_columns[altered]
            return f"alter:{altered}"
        if isinstance(stmt, exp.Merge):
            ctx = MergeContext(
                conn=self.conn,
                registry=self.registry,
                default_dataset=self.config.default_dataset,
                resolve_name=self._resolve_sqlite_table_name,
            )
            return f"merge:{execute_merge_statement(stmt, ctx)}"
        transpiled = transpile_bigquery_ast(
            stmt,
            registry=self.registry,
            default_dataset=self.config.default_dataset,
        )
        self.conn.execute(transpiled)
        return stmt.key

    def _register_special_head(self, raw_stmt: str) -> str | None:
        head = raw_stmt[:120].upper()
        if re.match(r"^CREATE\s+(?:OR\s+REPLACE\s+)?PROCEDURE\b", head):
            pdef = parse_procedure_def(raw_stmt, default_dataset=self.config.default_dataset)
            if pdef is not None:
                self._procedures[pdef.canonical_key] = pdef
                return f"procedure:{pdef.canonical_key}"
            return "procedure"
        for pat, lbl in (
            (r"^CREATE\s+(?:OR\s+REPLACE\s+)?MODEL\b", "model"),
            (r"^CREATE\s+(?:OR\s+REPLACE\s+)?EXTERNAL\s+TABLE\b", "external_table"),
            (r"^CREATE\s+(?:OR\s+REPLACE\s+)?ROW\s+ACCESS\s+POLICY\b", "row_access_policy"),
            (r"^CREATE\s+SCHEMA\b", ""),
        ):
            if re.match(pat, head):
                return lbl
        return None

    def register_sql(self, sql: str) -> list[str]:
        """Register BigQuery table functions, views, tables, ALTERs, or MERGEs from a SQL script."""
        self._ensure_registry_hydrated()
        registered: list[str] = []
        for raw_stmt in split_sql_statements(sql):
            special = self._register_special_head(raw_stmt)
            if special is not None:
                if special:
                    registered.append(special)
                continue
            parsed_stmts = _PARSED_STMT_CACHE.get(raw_stmt)
            if parsed_stmts is None:
                parsed_stmts = tuple(
                    s for s in sqlglot.parse(raw_stmt, read="bigquery") if s is not None
                )
                if len(_PARSED_STMT_CACHE) < 1024:
                    _PARSED_STMT_CACHE[raw_stmt] = parsed_stmts
            for stmt in parsed_stmts:
                res = self._execute_parsed_stmt(stmt)
                if res is not None:
                    registered.append(res)
        self.conn.commit()
        return registered

    def _materialize_stage(
        self,
        stage_name: str,
        drop_sql: str,
        create_sql: str,
        deps: frozenset[str],
    ) -> None:
        stage_sig = tuple(
            (
                dep,
                self._live_stage_sigs.get(dep)
                if dep.startswith("_bq_tvf_")
                else self._table_versions.get(dep, 0),
            )
            for dep in sorted(deps)
            if dep != stage_name
        )
        if stage_name in self._live_stage_sigs and self._live_stage_sigs[stage_name] == stage_sig:
            return
        self.conn.execute(drop_sql)
        self.conn.execute(create_sql)
        if drop_sql not in self._live_temp_drops:
            self._live_temp_drops.append(drop_sql)
        self._live_stage_sigs[stage_name] = stage_sig
        stage_cols = {
            str(r[0])
            for r in self.conn.execute("SELECT name FROM pragma_table_info(?)", (stage_name,))
        }
        for idx_col in INDEXED_JOIN_COLS:
            if idx_col in stage_cols:
                self.conn.execute(build_create_index_sql(stage_name, idx_col))
        self._stage_snapshot = self._current_stage_snapshot()

    def query(self, sql: str) -> RunnerQueryResult:
        """Execute a BigQuery query on SQLite with staged temp-table TVF execution."""
        t0 = time.perf_counter()
        reg_fp = self.registry.content_fingerprint
        cache_key = (reg_fp, self.config.default_dataset, sql)
        cached = _STAGED_QUERY_CACHE.get(cache_key)
        if cached is None:
            cached = load_staged_query(reg_fp, self.config.default_dataset, sql)
            if cached is not None and len(_STAGED_QUERY_CACHE) < 1024:
                _STAGED_QUERY_CACHE[cache_key] = cached
        if cached is None:
            self._ensure_registry_hydrated()
            reg_fp = self.registry.content_fingerprint
            cache_key = (reg_fp, self.config.default_dataset, sql)
            stmt = sqlglot.parse_one(sql, read="bigquery")
            stages, sqlite_sql = transpile_bigquery_staged(
                stmt,
                registry=self.registry,
                default_dataset=self.config.default_dataset,
            )
            prepared_stages = tuple(
                (
                    stage_name,
                    *_build_temp_table_as_sql(stage_name, stage_sql),
                    frozenset(m.lower() for m in _STAGE_DEP_RE.findall(stage_sql)),
                )
                for stage_name, stage_sql in stages
            )
            if len(_STAGED_QUERY_CACHE) < 1024:
                _STAGED_QUERY_CACHE[cache_key] = (prepared_stages, sqlite_sql)
            save_staged_query(reg_fp, self.config.default_dataset, sql, prepared_stages, sqlite_sql)
        else:
            prepared_stages, sqlite_sql = cached
        if self._current_stage_snapshot() != self._stage_snapshot:
            self.clear_temp_stages()
        for stage_name, drop_sql, create_sql, deps in prepared_stages:
            self._materialize_stage(stage_name, drop_sql, create_sql, deps)
        cur = self.conn.execute(sqlite_sql)
        cols = tuple(desc[0] for desc in (cur.description or ()))
        rows = tuple({col: row[col] for col in cols} for row in cur.fetchall())
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return RunnerQueryResult(
            sql=sql,
            sqlite_sql=sqlite_sql,
            columns=cols,
            rows=rows,
            elapsed_ms=elapsed_ms,
        )

    @property
    def default_dataset(self) -> str | None:
        return self.config.default_dataset

    def call_procedure(
        self,
        name: str,
        *args: object,
        ai_generate_table_handler: AiGenerateTableHandler | None = None,
    ) -> None:
        """Execute a registered BigQuery stored procedure offline."""
        self._ensure_registry_hydrated()
        key = canonical_procedure_key(name, self.config.default_dataset)
        pdef = self._procedures.get(key)
        if pdef is None:
            raise KeyError(f"Procedure {name!r} (key={key!r}) not registered.")
        execute_stored_procedure(
            self, pdef, args, ai_generate_table_handler=ai_generate_table_handler
        )

    def execute_script(
        self,
        sql: str,
        *,
        ai_generate_table_handler: AiGenerateTableHandler | None = None,
    ) -> None:
        """Execute a multi-statement BigQuery procedural script offline."""
        self._ensure_registry_hydrated()
        pdef = StoredProcedureDef(canonical_key="__script__", params=(), body_sql=sql)
        execute_stored_procedure(
            self, pdef, (), ai_generate_table_handler=ai_generate_table_handler
        )


def smoke_silver_fixtures(manifest_path: Path, *, max_seconds: float = 5.0) -> dict[str, object]:
    """Load all manifest fixtures, run real Silver `spans` + `model_calls` TVFs, and enforce CPU budget."""
    t0 = time.perf_counter()
    c0 = time.process_time()
    silver_sql_dir = manifest_path.resolve().parents[3] / "sql" / "silver"
    schema_dir = silver_sql_dir / "schema"
    with OfflineSqlRunner(RunnerConfig(current_date_utc="2026-11-26")) as runner:
        loaded = runner.load_silver_manifest(
            manifest_path,
            schema_dir=schema_dir if schema_dir.is_dir() else None,
        )
        raw_res = runner.query(
            """
            SELECT COUNT(*) AS span_count, COUNT(DISTINCT trace_id) AS trace_count
            FROM `obs_traces._AllSpans`
            """
        )
        if not raw_res.rows or int(str(raw_res.rows[0]["span_count"])) < 95:
            raise EmptyQueryResultError(f"Unexpected smoke span count: {raw_res.rows!r}")
        model_call_count = 0
        if (silver_sql_dir / "spans.sql").is_file() and (
            silver_sql_dir / "model_calls.sql"
        ).is_file():
            runner.register_silver_file(silver_sql_dir / "spans.sql")
            runner.register_silver_file(silver_sql_dir / "model_calls.sql")
            mc_res = runner.query(
                """
                SELECT COUNT(*) AS model_call_count
                FROM `showcase-project.silver_open.model_calls`(
                  TIMESTAMP '2026-11-01 00:00:00 UTC',
                  TIMESTAMP '2026-12-01 00:00:00 UTC'
                )
                """
            )
            model_call_count = int(str(mc_res.rows[0]["model_call_count"])) if mc_res.rows else 0
            if model_call_count < 1:
                raise EmptyQueryResultError("Silver model_calls smoke returned 0 rows.")
    elapsed = time.perf_counter() - t0
    cpu_sec = time.process_time() - c0
    if cpu_sec >= max_seconds:
        raise TimeoutError(
            f"Offline Silver fixture run took {cpu_sec:.3f}s CPU / {elapsed:.3f}s wall "
            f"(exceeds {max_seconds:.1f}s CPU ceiling)"
        )
    return {
        "fixture_tables": len(loaded),
        "total_rows_loaded": sum(item.row_count for item in loaded),
        "span_count": raw_res.rows[0]["span_count"],
        "trace_count": raw_res.rows[0]["trace_count"],
        "model_call_count": model_call_count,
        "cpu_sec": round(cpu_sec, 4),
        "elapsed_sec": round(elapsed, 4),
    }


def _main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run timed offline Silver fixture smoke.")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--max-seconds", type=float, default=5.0)
    args = parser.parse_args(argv)
    summary = smoke_silver_fixtures(args.manifest, max_seconds=args.max_seconds)
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main(sys.argv[1:]))
