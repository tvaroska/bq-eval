"""BigQuery stored-procedure parser and offline SQLite executor (`T-21`, `S-35`)."""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

import sqlglot
from sqlglot import exp

from bq_eval.runner.engine.aggregates import SqliteValue
from bq_eval.runner.engine.dml import (
    MergeContext,
    execute_merge_statement,
    split_bigquery_script_statements,
)
from bq_eval.runner.engine.tvf import (
    TableFunctionRegistry,
    parse_qualified_parts,
    transpile_bigquery_staged,
)

_PROC_HEADER_RE = re.compile(
    r"^CREATE\s+(?:OR\s+REPLACE\s+)?PROCEDURE\s+([`A-Za-z0-9_.-]+)\s*\(([\s\S]*?)\)\s*BEGIN\b([\s\S]*?)\bEND\s*$",
    re.IGNORECASE,
)
_DECLARE_RE = re.compile(
    r"^DECLARE\s+([A-Za-z_][A-Za-z0-9_]*)\s+([A-Za-z0-9_<>,\s]+?)(?:\s+DEFAULT\s+([\s\S]+))?$",
    re.IGNORECASE,
)
_SET_RE = re.compile(r"^SET\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([\s\S]+)$", re.IGNORECASE)
_TEMP_TABLE_RE = re.compile(
    r"^CREATE\s+(OR\s+REPLACE\s+)?TEMP(?:ORARY)?\s+TABLE\s+([`A-Za-z0-9_.-]+)\s+AS\s+([\s\S]+)$",
    re.IGNORECASE,
)
_TEMP_DDL_RE = re.compile(
    r"^CREATE\s+(OR\s+REPLACE\s+)?TEMP(?:ORARY)?\s+TABLE\s+([`A-Za-z0-9_.-]+)\s*\(([\s\S]+)\)$",
    re.IGNORECASE,
)
_ARRAY_STRUCT_RE = re.compile(
    r"^ARRAY\s*\(\s*SELECT\s+AS\s+STRUCT\s+([\s\S]+)\)$",
    re.IGNORECASE,
)
_EXEC_IMM_RE = re.compile(
    r"^EXECUTE\s+IMMEDIATE\s+([\s\S]+?)(?:\s+USING\s+([\s\S]+))?$",
    re.IGNORECASE,
)
_AI_GEN_TABLE_RE = re.compile(
    r"AI\.GENERATE_TABLE\s*\(\s*MODEL\s+(`[^`]+`|[A-Za-z0-9_.-]+)\s*,\s*\(([\s\S]*?)\)\s*,\s*STRUCT\s*\(([\s\S]*?)\)\s*\)",
    re.IGNORECASE,
)
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

AiGenerateTableHandler = Callable[
    [str, Sequence[Mapping[str, SqliteValue]], str],
    Sequence[Mapping[str, SqliteValue]],
]


class _ProcReturn(Exception):
    """Internal control-flow signal for BigQuery `RETURN;` inside a stored procedure."""


class ProcedureRunnerPort(Protocol):
    """Minimal runner interface required to execute stored procedures offline."""

    conn: sqlite3.Connection
    registry: TableFunctionRegistry
    _table_columns: dict[str, tuple[str, ...]]

    def _ensure_registry_hydrated(self) -> None: ...
    def _resolve_sqlite_table_name(self, raw_name: str) -> str: ...
    def clear_temp_stages(self) -> None: ...
    def query(self, sql: str) -> object: ...

    @property
    def default_dataset(self) -> str | None: ...


@dataclass(frozen=True)
class StoredProcedureDef:
    """Parsed BigQuery `CREATE [OR REPLACE] PROCEDURE` definition."""

    canonical_key: str
    params: tuple[tuple[str, str], ...]
    body_sql: str


def _split_top_level_commas(text: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    in_sq = False
    in_dq = False
    start = 0
    for i, ch in enumerate(text):
        if ch == "'" and not in_dq:
            in_sq = not in_sq
        elif ch == '"' and not in_sq:
            in_dq = not in_dq
        elif not in_sq and not in_dq:
            if ch in "(<":
                depth += 1
            elif ch in ")>":
                depth = max(0, depth - 1)
            elif ch == "," and depth == 0:
                piece = text[start:i].strip()
                if piece:
                    parts.append(piece)
                start = i + 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def canonical_procedure_key(name: str, default_dataset: str | None = None) -> str:
    """Normalize a BigQuery procedure name into lowercase `dataset.name` key."""
    dataset, proc_name = parse_qualified_parts(name.replace("`", ""))
    resolved_ds = dataset or default_dataset
    if resolved_ds:
        return f"{resolved_ds}.{proc_name}".lower()
    return proc_name.lower()


def parse_procedure_def(
    raw_stmt: str,
    *,
    default_dataset: str | None = None,
) -> StoredProcedureDef | None:
    """Parse a `CREATE [OR REPLACE] PROCEDURE` statement, or return `None` if not a procedure."""
    cleaned = raw_stmt.strip().rstrip(";").strip()
    match = _PROC_HEADER_RE.match(cleaned)
    if match is None:
        return None
    raw_name, raw_params, body_sql = match.group(1), match.group(2), match.group(3)
    canonical = canonical_procedure_key(raw_name, default_dataset)
    params: list[tuple[str, str]] = []
    for raw_p in _split_top_level_commas(raw_params):
        tokens = raw_p.split()
        if tokens and tokens[0].upper() in {"IN", "OUT", "INOUT"}:
            tokens = tokens[1:]
        if len(tokens) >= 2:
            params.append((tokens[0], " ".join(tokens[1:]).upper()))
    return StoredProcedureDef(canonical_key=canonical, params=tuple(params), body_sql=body_sql)


def _strip_comments_head(sql: str) -> str:
    i, n = 0, len(sql)
    while i < n:
        if sql[i].isspace():
            i += 1
        elif sql.startswith(("--", "#"), i):
            nl = sql.find("\n", i)
            i = n if nl == -1 else nl + 1
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = n if end == -1 else end + 2
        else:
            break
    return sql[i:].strip()


def _scan_quoted_literal(sql: str, idx: int) -> int:
    n = len(sql)
    q = sql[idx]
    j = idx + 1
    while j < n:
        if sql[j] == "\\":
            j += 2
        elif sql[j] == q:
            return j + 1
        else:
            j += 1
    return n


def _skip_quoted_or_comment(sql: str, idx: int) -> int | None:
    n = len(sql)
    res: int | None = None
    if sql.startswith(("--", "#"), idx):
        nl = sql.find("\n", idx)
        res = n if nl == -1 else nl + 1
    elif sql.startswith("/*", idx):
        end = sql.find("*/", idx + 2)
        res = n if end == -1 else end + 2
    elif sql[idx] == "`":
        end = sql.find("`", idx + 1)
        res = n if end == -1 else end + 1
    else:
        p_off = 1 if sql[idx] in {"r", "R", "b", "B"} else 0
        if sql.startswith(('"""', "'''"), idx + p_off):
            delim = sql[idx + p_off : idx + p_off + 3]
            j = idx + p_off + 3
            while j < n:
                if sql[j] == "\\":
                    j += 2
                    continue
                if sql.startswith(delim, j):
                    return j + 3
                j += 1
            return n
        elif p_off == 0 and sql[idx] in {"'", '"'}:
            res = _scan_quoted_literal(sql, idx)
    return res


def _read_ident(sql: str, start: int) -> tuple[str, int]:
    n = len(sql)
    j = start
    while j < n and (sql[j].isalnum() or sql[j] == "_"):
        j += 1
    return sql[start:j], j


def _next_word(sql: str, pos: int) -> tuple[str, int]:
    n = len(sql)
    k = pos
    while k < n and sql[k].isspace():
        k += 1
    word, end = _read_ident(sql, k)
    return word.upper(), end


def _is_procedural_keyword(sql: str, word: str, start: int, end: int) -> bool:
    if word not in {"IF", "WHILE"}:
        return False
    if start > 0 and sql[start - 1] == "(":
        return False
    k = end
    while k < len(sql) and sql[k].isspace():
        k += 1
    if k >= len(sql) or sql[k] == "(":
        return False
    if word == "IF":
        nxt, nxt_end = _next_word(sql, end)
        # Distinguish DDL `DROP TABLE IF EXISTS` / `CREATE TABLE IF NOT EXISTS` from procedural `IF ... THEN`.
        if nxt == "EXISTS" or (nxt == "NOT" and _next_word(sql, nxt_end)[0] == "EXISTS"):
            return False
    return True


def _advance_body_word(
    body_sql: str,
    idx: int,
    ctrl_depth: int,
    case_depth: int,
) -> tuple[int, int, int]:
    raw_word, j = _read_ident(body_sql, idx)
    word = raw_word.upper()
    nxt, nxt_end = _next_word(body_sql, j)
    next_idx = j
    if word == "CASE":
        case_depth += 1
    elif (word == "BEGIN" and nxt != "TRANSACTION") or _is_procedural_keyword(
        body_sql, word, idx, j
    ):
        ctrl_depth += 1
    elif word == "END":
        if nxt in {"IF", "WHILE", "LOOP", "FOR"}:
            next_idx = nxt_end
            ctrl_depth = max(0, ctrl_depth - 1)
        elif case_depth > 0:
            case_depth -= 1
        else:
            ctrl_depth = max(0, ctrl_depth - 1)
    return next_idx, ctrl_depth, case_depth


def split_procedure_body(body_sql: str) -> list[str]:
    """Split a procedure block into top-level procedural/SQL statements."""
    stmts: list[str] = []
    n = len(body_sql)
    i = start = ctrl_depth = case_depth = 0
    while i < n:
        skipped = _skip_quoted_or_comment(body_sql, i)
        if skipped is not None:
            i = skipped
        elif body_sql[i] == ";" and ctrl_depth == 0:
            piece = _strip_comments_head(body_sql[start:i])
            if piece:
                stmts.append(piece)
            start = i = i + 1
        elif body_sql[i].isalpha() or body_sql[i] == "_":
            i, ctrl_depth, case_depth = _advance_body_word(body_sql, i, ctrl_depth, case_depth)
        else:
            i += 1
    tail = _strip_comments_head(body_sql[start:])
    if tail:
        stmts.append(tail)
    return stmts


def _find_top_level_keyword(inner: str, target: str, start: int = 0) -> int | None:
    n = len(inner)
    i = start
    depth = 0
    while i < n:
        skipped = _skip_quoted_or_comment(inner, i)
        if skipped is not None:
            i = skipped
            continue
        ch = inner[i]
        if ch == "(":
            depth += 1
            i += 1
        elif ch == ")":
            depth = max(0, depth - 1)
            i += 1
        elif ch.isalpha() or ch == "_":
            raw_w, j = _read_ident(inner, i)
            w = raw_w.upper()
            nxt, nxt_end = _next_word(inner, j)
            if w == target and depth == 0:
                return i
            if (
                w in {"CASE", "WHILE"}
                or (w == "BEGIN" and nxt != "TRANSACTION")
                or _is_procedural_keyword(inner, w, i, j)
            ):
                depth += 1
            elif w == "END":
                depth = max(0, depth - 1)
                j = nxt_end if nxt in {"IF", "WHILE", "LOOP", "FOR"} else j
            i = j
        else:
            i += 1
    return None


def _split_if_branches(if_stmt: str) -> tuple[str, str, str | None]:
    """Split `IF <cond> THEN <then_body> [ELSE <else_body>] END IF`."""
    m = re.match(r"^IF\b([\s\S]*)\bEND\s+IF$", if_stmt.strip(), re.IGNORECASE)
    if m is None:
        raise ValueError(f"Malformed IF block: {if_stmt[:100]!r}")
    inner = m.group(1)
    then_pos = _find_top_level_keyword(inner, "THEN")
    if then_pos is None:
        raise ValueError(f"Missing THEN in IF block: {if_stmt[:100]!r}")
    cond = inner[:then_pos].strip()
    after_then = inner[then_pos + 4 :]
    else_pos = _find_top_level_keyword(after_then, "ELSE")
    if else_pos is None:
        return cond, after_then.strip(), None
    return cond, after_then[:else_pos].strip(), after_then[else_pos + 4 :].strip()


def _split_begin_exception(block_stmt: str) -> tuple[str, str | None]:
    """Split `BEGIN <try_body> [EXCEPTION WHEN ERROR THEN <catch_body>] END`."""
    m = re.match(r"^BEGIN\b([\s\S]*)\bEND$", block_stmt.strip(), re.IGNORECASE)
    if m is None:
        raise ValueError(f"Malformed BEGIN..END block: {block_stmt[:100]!r}")
    inner = m.group(1)
    exc_pos = _find_top_level_keyword(inner, "EXCEPTION")
    if exc_pos is None:
        return inner.strip(), None
    exc_m = re.match(r"EXCEPTION\s+WHEN\s+ERROR\s+THEN\b", inner[exc_pos:], re.IGNORECASE)
    if exc_m is None:
        return inner.strip(), None
    return inner[:exc_pos].strip(), inner[exc_pos + exc_m.end() :].strip()


def _split_while_block(while_stmt: str) -> tuple[str, str]:
    m = re.match(r"^WHILE\b([\s\S]*?)\bDO\b([\s\S]*)\bEND\s+WHILE$", while_stmt.strip(), re.I)
    if m is None:
        raise ValueError(f"Malformed WHILE block: {while_stmt[:100]!r}")
    return m.group(1).strip(), m.group(2).strip()


def _collect_block_sql(block: str, out: list[str]) -> None:
    for stmt in split_procedure_body(block):
        upper = stmt.upper()
        if upper.startswith("IF "):
            _, then_b, else_b = _split_if_branches(stmt)
            _collect_block_sql(then_b, out)
            if else_b:
                _collect_block_sql(else_b, out)
        elif upper.startswith("WHILE "):
            _, loop_b = _split_while_block(stmt)
            _collect_block_sql(loop_b, out)
        elif upper.startswith("BEGIN") and not upper.startswith("BEGIN TRANSACTION"):
            try_b, catch_b = _split_begin_exception(stmt)
            _collect_block_sql(try_b, out)
            if catch_b:
                _collect_block_sql(catch_b, out)
        elif upper.startswith(("CREATE ", "DELETE ", "INSERT ", "UPDATE ", "MERGE ")):
            ctas = _TEMP_TABLE_RE.match(stmt)
            out.append(ctas.group(3).strip() if ctas is not None else stmt)


def extract_procedure_sql_statements(proc_sql: str) -> list[str]:
    """Extract every inner SQL DML/CTAS/MERGE statement inside a `CREATE PROCEDURE` for AST checks."""
    pdef = parse_procedure_def(proc_sql)
    if pdef is None:
        return []
    out: list[str] = []
    _collect_block_sql(pdef.body_sql, out)
    return out


def _bq_literal(value: object, param_type: str | None = None) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    if param_type == "TIMESTAMP":
        return f"TIMESTAMP '{text}'"
    if param_type == "DATE":
        return f"DATE '{text}'"
    return f"'{text}'"


def _substitute_vars(
    sql: str,
    env: Mapping[str, object],
    var_types: Mapping[str, str],
    array_tables: Mapping[str, str],
) -> str:
    """Replace bound procedural variables (outside quotes/backticks/comments) and `UNNEST(arr)`."""
    if not env and not array_tables:
        return sql
    out: list[str] = []
    n = len(sql)
    i = 0
    while i < n:
        skipped = _skip_quoted_or_comment(sql, i)
        if skipped is not None:
            out.append(sql[i:skipped])
            i = skipped
            continue
        if sql[i].isalpha() or sql[i] == "_":
            ident, j = _read_ident(sql, i)
            if ident.upper() == "UNNEST":
                m_unn = re.match(r"\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)", sql[j:])
                if m_unn is not None and m_unn.group(1) in array_tables:
                    out.append(array_tables[m_unn.group(1)])
                    i = j + m_unn.end()
                    continue
            prev_ch = sql[i - 1] if i > 0 else ""
            if ident in env and prev_ch not in {".", "@"}:
                out.append(_bq_literal(env[ident], var_types.get(ident)))
            else:
                out.append(ident)
            i = j
            continue
        out.append(sql[i])
        i += 1
    return "".join(out)


def _strip_select_except(select_sql: str) -> tuple[str, tuple[str, ...]]:
    """Strip top-level `SELECT * EXCEPT (c1, c2)` cleanly (including CTE-prefixed queries)."""
    parsed = sqlglot.parse_one(select_sql, read="bigquery")
    excluded: list[str] = []
    if isinstance(parsed, exp.Select):
        for expr in parsed.expressions:
            if isinstance(expr, exp.Star) and expr.args.get("except_"):
                for ex in expr.args["except_"]:
                    excluded.append(ex.name)
                expr.set("except_", None)
    if not excluded:
        return select_sql, ()
    return parsed.sql(dialect="bigquery"), tuple(excluded)


def _unwrap_outer_parens(expr: str) -> str:
    s = expr.strip()
    while s.startswith("(") and s.endswith(")"):
        depth = 0
        matched_end = False
        i = 0
        n = len(s)
        while i < n:
            skipped = _skip_quoted_or_comment(s, i)
            if skipped is not None:
                i = skipped
                continue
            if s[i] == "(":
                depth += 1
            elif s[i] == ")":
                depth -= 1
                if depth == 0:
                    matched_end = i == n - 1
                    break
            i += 1
        if not matched_end:
            break
        s = s[1:-1].strip()
    return s


def _drop_temp_table_sql(sqlite_tbl: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(sqlite_tbl):
        raise ValueError(f"Unsafe table name: {sqlite_tbl!r}")
    return sqlglot.parse_one(f"DROP TABLE IF EXISTS {sqlite_tbl}", read="sqlite").sql(
        dialect="sqlite"
    )


def _create_temp_table_as_sql(stage_name: str, stage_sql: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(stage_name):
        raise ValueError(f"Unsafe stage table name: {stage_name!r}")
    return f"CREATE TEMPORARY TABLE {stage_name} AS {stage_sql}"


def _savepoint_sql(verb: str, depth: int) -> str:
    if verb not in {"SAVEPOINT", "RELEASE SAVEPOINT", "ROLLBACK TO SAVEPOINT"} or depth < 1:
        raise ValueError(f"Invalid savepoint control: {verb!r} depth={depth}")
    return f"{verb} _bq_proc_tx_{depth}"


def _materialize_rows_temp_table(
    runner: ProcedureRunnerPort,
    table_name: str,
    cols: Sequence[str],
    rows: Sequence[Mapping[str, SqliteValue]],
    *,
    replace: bool,
) -> None:
    if not _SAFE_IDENT_RE.fullmatch(table_name):
        raise ValueError(f"Unsafe procedure temp table name: {table_name!r}")
    sqlite_tbl = runner._resolve_sqlite_table_name(table_name)
    if not _SAFE_IDENT_RE.fullmatch(sqlite_tbl):
        raise ValueError(f"Unsafe resolved temp table name: {sqlite_tbl!r}")
    exists = runner.conn.execute(
        "SELECT 1 FROM sqlite_temp_master WHERE type='table' AND name=?", (sqlite_tbl,)
    ).fetchone()
    if not replace and exists is not None:
        raise sqlite3.OperationalError(f"table {sqlite_tbl} already exists")
    if replace:
        drop_sql = _drop_temp_table_sql(sqlite_tbl)
        runner.conn.execute(drop_sql)
    col_defs = [exp.ColumnDef(this=exp.to_identifier(c, quoted=True)) for c in cols]
    create_ast = exp.Create(
        this=exp.Schema(this=exp.to_table(sqlite_tbl), expressions=col_defs),
        kind="TABLE",
        properties=exp.Properties(expressions=[exp.TemporaryProperty()]),
    )
    create_sql = create_ast.sql(dialect="sqlite")
    runner.conn.execute(create_sql)
    if rows:
        insert_ast = exp.Insert(
            this=exp.Schema(
                this=exp.to_table(sqlite_tbl),
                expressions=[exp.to_identifier(c, quoted=True) for c in cols],
            ),
            expression=exp.Values(
                expressions=[exp.Tuple(expressions=[exp.Placeholder() for _ in cols])]
            ),
        )
        insert_sql = insert_ast.sql(dialect="sqlite")
        runner.conn.executemany(
            insert_sql,
            [tuple(r.get(c) for c in cols) for r in rows],
        )
    runner._table_columns[sqlite_tbl] = tuple(cols)


def _execute_bq_dml(runner: ProcedureRunnerPort, sql: str) -> None:
    runner._ensure_registry_hydrated()
    stmt = sqlglot.parse_one(sql, read="bigquery")
    stages, sqlite_sql = transpile_bigquery_staged(
        stmt, registry=runner.registry, default_dataset=runner.default_dataset
    )
    for stage_name, stage_sql in stages:
        drop_sql = _drop_temp_table_sql(stage_name)
        create_sql = _create_temp_table_as_sql(stage_name, stage_sql)
        runner.conn.execute(drop_sql)
        runner.conn.execute(create_sql)
    runner.conn.execute(sqlite_sql)
    runner.clear_temp_stages()


def _query_dicts(
    runner: ProcedureRunnerPort, sql: str
) -> tuple[tuple[str, ...], list[dict[str, SqliteValue]]]:
    res = runner.query(sql)
    cols = getattr(res, "columns", ())
    rows = getattr(res, "rows", ())
    return tuple(cols), [dict(r) for r in rows]


def _default_ai_generate_table_handler(
    _model_fqn: str,
    input_rows: Sequence[Mapping[str, SqliteValue]],
    _struct_args: str,
) -> list[dict[str, SqliteValue]]:
    out: list[dict[str, SqliteValue]] = []
    for row in input_rows:
        enriched = dict(row)
        enriched["reasoning_trace"] = "Offline stubbed AI.GENERATE_TABLE verdict: grounded."
        enriched["ordinal_score"] = 4
        enriched["status"] = ""
        enriched["full_response"] = (
            '{"usageMetadata":{"promptTokenCount":120,"candidatesTokenCount":32,"thoughtsTokenCount":16}}'
        )
        out.append(enriched)
    return out


class _ProcedureExecutor:
    def __init__(
        self,
        runner: ProcedureRunnerPort,
        pdef: StoredProcedureDef,
        args: Sequence[object],
        ai_handler: AiGenerateTableHandler | None,
    ) -> None:
        self.runner = runner
        self.pdef = pdef
        self.env: dict[str, object] = {}
        self.var_types: dict[str, str] = {}
        self.array_tables: dict[str, str] = {}
        self.ai_handler = ai_handler or _default_ai_generate_table_handler
        self.tx_depth = 0
        self.active_exc: Exception | None = None
        if len(args) != len(pdef.params):
            raise ValueError(
                f"Procedure {pdef.canonical_key} expects {len(pdef.params)} args, got {len(args)}"
            )
        for (pname, ptype), val in zip(pdef.params, args, strict=True):
            self.env[pname] = val
            self.var_types[pname] = ptype

    def _eval_scalar(self, expr_sql: str) -> SqliteValue:
        sub = _substitute_vars(expr_sql, self.env, self.var_types, self.array_tables)
        inner = _unwrap_outer_parens(sub)
        if re.match(r"^(?:WITH|SELECT)\b", inner, re.IGNORECASE):
            cols, rows = _query_dicts(self.runner, inner)
            return rows[0][cols[0]] if (rows and cols) else None
        _, rows = _query_dicts(self.runner, f"SELECT ({sub}) AS _v")
        return rows[0]["_v"] if rows else None

    def _exec_declare(self, stmt: str) -> None:
        m = _DECLARE_RE.match(stmt)
        if m is None:
            raise ValueError(f"Unsupported DECLARE: {stmt[:120]!r}")
        vname, vtype, default_expr = m.group(1), m.group(2).strip().upper(), m.group(3)
        self.var_types[vname] = vtype
        if vtype.startswith("ARRAY"):
            self.array_tables[vname] = f"_proc_arr_{vname}"
            self.env.pop(vname, None)
            return
        self.env[vname] = self._eval_scalar(default_expr) if default_expr is not None else None

    def _exec_set(self, stmt: str) -> None:
        m = _SET_RE.match(stmt)
        if m is None:
            raise ValueError(f"Unsupported SET: {stmt[:120]!r}")
        vname, rhs = m.group(1), m.group(2).strip()
        arr_m = _ARRAY_STRUCT_RE.match(rhs)
        if arr_m is not None:
            inner_sel = _substitute_vars(
                f"SELECT {arr_m.group(1)}", self.env, self.var_types, self.array_tables
            )
            cols, rows = _query_dicts(self.runner, inner_sel)
            tbl = self.array_tables.setdefault(vname, f"_proc_arr_{vname}")
            _materialize_rows_temp_table(self.runner, tbl, cols, rows, replace=True)
            return
        self.env[vname] = self._eval_scalar(rhs)

    def _exec_temp_ctas(self, stmt: str) -> None:
        m = _TEMP_TABLE_RE.match(stmt)
        if m is None:
            dm = _TEMP_DDL_RE.match(stmt)
            if dm is None:
                raise ValueError(f"Unsupported CREATE TEMP TABLE: {stmt[:120]!r}")
            replace = dm.group(1) is not None
            tbl = dm.group(2).replace("`", "").rsplit(".", 1)[-1]
            col_names = tuple(
                part.strip().split()[0].strip("`")
                for part in _split_top_level_commas(dm.group(3))
                if part.strip()
            )
            _materialize_rows_temp_table(self.runner, tbl, col_names, (), replace=replace)
            return
        replace = m.group(1) is not None
        tbl = m.group(2).replace("`", "").rsplit(".", 1)[-1]
        sub_sel = _substitute_vars(m.group(3).strip(), self.env, self.var_types, self.array_tables)
        clean_sel, excluded = _strip_select_except(sub_sel)
        cols, rows = _query_dicts(self.runner, clean_sel)
        excl_lower = {c.lower() for c in excluded}
        kept_cols = tuple(c for c in cols if c.lower() not in excl_lower)
        _materialize_rows_temp_table(self.runner, tbl, kept_cols, rows, replace=replace)

    def _exec_execute_immediate(self, stmt: str) -> None:
        m = _EXEC_IMM_RE.match(stmt)
        if m is None:
            raise ValueError(f"Unsupported EXECUTE IMMEDIATE: {stmt[:120]!r}")
        sql_val = self._eval_scalar(m.group(1).strip())
        if not isinstance(sql_val, str):
            raise ValueError("EXECUTE IMMEDIATE expression did not evaluate to a SQL string.")
        dyn_sql = sql_val
        if m.group(2):
            for binding in _split_top_level_commas(m.group(2)):
                bm = re.match(r"([\s\S]+?)\s+AS\s+([A-Za-z_][A-Za-z0-9_]*)$", binding, re.I)
                if bm is not None:
                    val = self._eval_scalar(bm.group(1).strip())
                    lit = _bq_literal(val)

                    def _replace_binding(_m: re.Match[str], rep: str = lit) -> str:
                        return rep

                    dyn_sql = re.sub(
                        rf"@{re.escape(bm.group(2))}\b",
                        _replace_binding,
                        dyn_sql,
                    )
        ai_m = _AI_GEN_TABLE_RE.search(dyn_sql)
        if ai_m is not None:
            model_fqn, inner_sel, struct_args = ai_m.group(1), ai_m.group(2), ai_m.group(3)
            clean_sel, excluded = _strip_select_except(inner_sel)
            cols, rows = _query_dicts(self.runner, clean_sel)
            excl_lower = {c.lower() for c in excluded}
            kept_cols = [c for c in cols if c.lower() not in excl_lower]
            trimmed_rows = [{c: r[c] for c in kept_cols} for r in rows]
            ai_rows = list(self.ai_handler(model_fqn, trimmed_rows, struct_args))
            ai_cols = tuple(ai_rows[0].keys()) if ai_rows else tuple(kept_cols)
            _materialize_rows_temp_table(
                self.runner, "_proc_ai_gen_tbl", ai_cols, ai_rows, replace=True
            )
            dyn_sql = dyn_sql[: ai_m.start()] + "_proc_ai_gen_tbl" + dyn_sql[ai_m.end() :]
        for piece in split_bigquery_script_statements(dyn_sql):
            _execute_bq_dml(self.runner, piece)

    def _exec_tx_control(self, upper: str) -> bool:
        if upper == "BEGIN TRANSACTION":
            self.tx_depth += 1
            sp_sql = _savepoint_sql("SAVEPOINT", self.tx_depth)
            self.runner.conn.execute(sp_sql)
            return True
        if upper == "COMMIT TRANSACTION":
            if self.tx_depth > 0:
                rel_sql = _savepoint_sql("RELEASE SAVEPOINT", self.tx_depth)
                self.runner.conn.execute(rel_sql)
                self.tx_depth -= 1
            return True
        if upper == "ROLLBACK TRANSACTION":
            if self.tx_depth > 0:
                rb_sql = _savepoint_sql("ROLLBACK TO SAVEPOINT", self.tx_depth)
                rel_sql = _savepoint_sql("RELEASE SAVEPOINT", self.tx_depth)
                self.runner.conn.execute(rb_sql)
                self.runner.conn.execute(rel_sql)
                self.tx_depth -= 1
            return True
        return False

    def _exec_raise(self, stmt: str) -> None:
        m_msg = re.search(r"MESSAGE\s*=\s*([\s\S]+)$", stmt, re.IGNORECASE)
        if m_msg is not None:
            raise RuntimeError(str(self._eval_scalar(m_msg.group(1).strip())))
        if self.active_exc is not None:
            raise self.active_exc
        raise RuntimeError("Stored procedure raised error.")

    def _exec_while(self, stmt: str) -> None:
        cond, loop_b = _split_while_block(stmt)
        for _ in range(100):
            if not bool(self._eval_scalar(cond)):
                return
            self.exec_block(loop_b)
        raise RuntimeError("Stored procedure WHILE loop exceeded 100 iterations.")

    def _exec_control_flow(self, stmt: str, upper: str) -> bool:
        if upper == "RETURN":
            raise _ProcReturn
        if upper.startswith("RAISE"):
            self._exec_raise(stmt)
        if upper.startswith("IF "):
            cond, then_b, else_b = _split_if_branches(stmt)
            if bool(self._eval_scalar(cond)):
                self.exec_block(then_b)
            elif else_b is not None:
                self.exec_block(else_b)
            return True
        if upper.startswith("WHILE "):
            self._exec_while(stmt)
            return True
        if upper.startswith("BEGIN"):
            self._exec_begin_try(stmt)
            return True
        return False

    def _exec_begin_try(self, stmt: str) -> None:
        try_b, catch_b = _split_begin_exception(stmt)
        try:
            self.exec_block(try_b)
        except _ProcReturn:
            raise
        except Exception as exc:
            if catch_b is None:
                raise
            prev_exc = self.active_exc
            self.active_exc = exc
            try:
                self.exec_block(catch_b)
            finally:
                self.active_exc = prev_exc

    def _exec_single(self, stmt: str) -> None:
        upper = stmt.upper()
        if self._exec_tx_control(upper) or self._exec_control_flow(stmt, upper):
            return
        if upper.startswith("DECLARE "):
            self._exec_declare(stmt)
        elif upper.startswith("SET "):
            self._exec_set(stmt)
        elif upper.startswith("CREATE ") and "TEMP" in upper[:40]:
            self._exec_temp_ctas(stmt)
        elif upper.startswith("EXECUTE IMMEDIATE"):
            self._exec_execute_immediate(stmt)
        elif upper.startswith("MERGE "):
            sub = _substitute_vars(stmt, self.env, self.var_types, self.array_tables)
            parsed = sqlglot.parse_one(sub, read="bigquery")
            if not isinstance(parsed, exp.Merge):
                raise ValueError(f"Expected MERGE AST: {sub[:100]!r}")
            ctx = MergeContext(
                conn=self.runner.conn,
                registry=self.runner.registry,
                default_dataset=self.runner.default_dataset,
                resolve_name=self.runner._resolve_sqlite_table_name,
            )
            execute_merge_statement(parsed, ctx)
        else:
            sub = _substitute_vars(stmt, self.env, self.var_types, self.array_tables)
            _execute_bq_dml(self.runner, sub)

    def exec_block(self, block_sql: str) -> None:
        for stmt in split_procedure_body(block_sql):
            self._exec_single(stmt)


def execute_stored_procedure(
    runner: ProcedureRunnerPort,
    pdef: StoredProcedureDef,
    args: Sequence[object],
    *,
    ai_generate_table_handler: AiGenerateTableHandler | None = None,
) -> None:
    """Execute a registered BigQuery stored procedure offline against SQLite (`T-21`)."""
    executor = _ProcedureExecutor(runner, pdef, args, ai_generate_table_handler)
    try:
        executor.exec_block(pdef.body_sql)
    except _ProcReturn:
        pass
    runner.conn.commit()
