"""Pure BigQuery-to-SQLite AST transpilation passes."""

from __future__ import annotations

import sqlglot
from sqlglot import exp

from bq_eval.runner.engine.silver_rewrites import (
    is_bool_ast_expr,
    rewrite_silver_bq_expr,
)
from bq_eval.runner.engine.sqlite_udfs import (
    TIMESTAMP_TRUNC_UNITS,
    TIMESTAMP_UNIT_TO_US,
)

# Every place where the offline runner is known to do something other than BigQuery:
# (name, what differs, SQLite functions the runner registers for it). A registered function is
# named here or in `sqlite_udfs.EXACT_SQLITE_FUNCTIONS`; an entry without functions is a
# difference outside the registered functions.
OFFLINE_APPROXIMATIONS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    (
        "ANY_VALUE",
        "Lowered to SQLite MAX(...): always the largest non-null value, where BigQuery may return any.",
        (),
    ),
    (
        "KNOWN_JSON_IDENTIFIERS",
        "Static 36-name JSON column/alias registry (`silver_rewrites._KNOWN_JSON_IDENTIFIERS`) "
        "identifies JSON values for `TO_JSON_STRING` / `JSON_OBJECT` without a full BigQuery catalog.",
        (),
    ),
    (
        "AI_GENERATE_TABLE",
        "Offline runner substitutes a deterministic synthetic judge handler when executing "
        "`AI.GENERATE_TABLE` unless a custom handler is injected.",
        (),
    ),
    (
        "VALUE_STORAGE",
        "BOOL is stored as 0 or 1, TIMESTAMP and DATE as ISO-8601 text, ARRAY, STRUCT and JSON as "
        "JSON text; SQLite does not enforce column types, so a type error BigQuery raises can pass.",
        (),
    ),
    (
        "STORAGE_BRIDGE_EXPORT_AND_LOAD",
        "`EXPORT DATA` and `LOAD DATA` of the storage-bridge transfer are never sent to an engine: "
        "the offline adapter copies the hand-off rows between two runners in memory.",
        (),
    ),
    (
        "SESSION_USER",
        "Returns `RunnerConfig.session_user`; no IAM identity is involved.",
        ("BQ_SESSION_USER", "SESSION_USER"),
    ),
    (
        "CURRENT_TIMESTAMP_AND_DATE",
        "A fixed clock from `RunnerConfig`, moved only by `set_current_timestamp`, instead of the "
        "time the statement starts.",
        ("BQ_CURRENT_TIMESTAMP", "BQ_CURRENT_DATE"),
    ),
    (
        "APPROX_QUANTILES",
        "Computed as exact sorted quantiles over in-memory group rows rather than BigQuery's "
        "streaming approximate quantile sketch.",
        ("BQ_APPROX_QUANTILE",),
    ),
    (
        "FARM_FINGERPRINT",
        "First 8 bytes of SHA-256 as a signed integer instead of FarmHash: stable and well spread, "
        "but never the number BigQuery returns.",
        ("BQ_FARM_FINGERPRINT",),
    ),
    (
        "JSON_SET",
        "Sets top-level keys only and skips NULL values; BigQuery follows nested paths and writes "
        "JSON null.",
        ("BQ_JSON_SET",),
    ),
    (
        "JCS_JAVASCRIPT_UDFS",
        "The four `LANGUAGE js` canonical-JSON functions run as the Python canonicalizer in "
        "`core/engine/jcs.py`; the JavaScript bodies run only in the node parity script.",
        (
            "BQ_JCS_CANONICALIZE",
            "BQ_JCS_TOOL_ARGS_CANONICALIZE",
            "BQ_JCS_SHA256",
            "BQ_JCS_TOOL_ARGS_SHA256",
        ),
    ),
    (
        "REGEXP",
        "Patterns run on Python `re`, not RE2: look-around and back-references work offline and "
        "fail in BigQuery, and `\\p{..}` classes fail offline.",
        ("REGEXP_REPLACE", "BQ_REGEXP_CONTAINS", "BQ_REGEXP_EXTRACT"),
    ),
    (
        "DIV_AND_MOD_BY_ZERO",
        "`DIV`, `MOD` and the `/` operator return NULL for a zero divisor; BigQuery raises a "
        "division-by-zero error.",
        ("BQ_INT_DIV", "BQ_MOD"),
    ),
    (
        "FORMAT_TIMESTAMP_AND_DATE",
        "Format elements go to Python `strftime` in UTC; of BigQuery's own elements only `%E3S` "
        "and `%E6S` are translated.",
        ("FORMAT_TIMESTAMP", "BQ_FORMAT_DATE"),
    ),
    (
        "PARSE_JSON",
        "Returns NULL for text that is not JSON; BigQuery `PARSE_JSON` raises.",
        ("BQ_PARSE_JSON",),
    ),
    (
        "JSON_TEXT_EMBEDDING",
        "A STRING that parses as a JSON object or array is embedded as JSON by `JSON_OBJECT` and "
        "by JSON array aggregation; BigQuery embeds a STRING as a string.",
        ("BQ_JSON_OBJECT", "BQ_JSON_ARRAY_AGG"),
    ),
    (
        "TO_JSON_STRING_SCALARS",
        "Renders scalars only: a BOOL arrives as 0 or 1 and is written as that number unless the "
        "translator rewrote the expression, and an INT64 beyond 2^53 stays a number where BigQuery "
        "writes a string.",
        ("TO_JSON_STRING", "JSON_FORMAT", "BQ_TO_JSON_SCALAR"),
    ),
    (
        "SAFE_CAST_FLOAT64",
        "Returns NULL for `inf` and `nan`; BigQuery returns the non-finite value.",
        ("BQ_SAFE_CAST_FLOAT64",),
    ),
    (
        "TIMESTAMP_PARSING",
        "Text is parsed by Python `datetime.fromisoformat` after a `UTC` or `Z` suffix is mapped; "
        "a named time zone other than UTC is rejected where BigQuery accepts it.",
        ("BQ_TIMESTAMP", "BQ_SAFE_CAST_TIMESTAMP"),
    ),
    (
        "UNIX_SECONDS_BEFORE_1970",
        "A fractional second is cut toward zero; BigQuery rounds down, so a timestamp before 1970 "
        "can differ by one.",
        ("BQ_UNIX_SECONDS",),
    ),
    (
        "CEIL",
        "Returns an integer and raises for an infinite or NaN argument; BigQuery returns FLOAT64 "
        "and passes both through.",
        ("CEIL",),
    ),
    (
        "JSON_QUERY",
        "Returns SQL NULL for a JSON null and writes object keys sorted, whatever the input; "
        "BigQuery returns JSON null when the input is JSON-typed.",
        ("JSON_QUERY", "BQ_JSON_QUERY"),
    ),
    (
        "TIMESTAMP_DIFF_MS",
        "Returns milliseconds as a float with its fraction, where `TIMESTAMP_DIFF(.., MILLISECOND)` "
        "returns a whole INT64; no statement the translator writes calls it.",
        ("TIMESTAMP_DIFF_MS",),
    ),
    (
        "JSON_STRIP_NULLS_ARRAYS",
        "Strips null values recursively including inside arrays (SQL-020); BigQuery "
        "`JSON_STRIP_NULLS` preserves array null elements unless `include_arrays => TRUE`.",
        ("JSON_STRIP_NULLS", "BQ_JSON_STRIP_NULLS"),
    ),
    (
        "JSON_VALUE_FLOAT_RENDERING",
        "Formats whole-number JSON floats like `1.0` via Python `str()` (SQL-020); BigQuery "
        "`JSON_VALUE` normalizes exact integer floats to `'1'`.",
        ("JSON_VALUE", "BQ_JSON_VALUE"),
    ),
    (
        "CAST_INT64_WHITESPACE",
        "Accepts leading/trailing whitespace via Python `int()` (SQL-020); BigQuery `CAST` / "
        "`SAFE_CAST` whitespace and hex/exponent edge rules are approximated.",
        ("BQ_CAST_INT64", "BQ_SAFE_CAST_INT64"),
    ),
    (
        "LPAD_RPAD_EDGES",
        "Raises on negative length or empty pad pattern to match BigQuery, but operates on Python "
        "Unicode code points rather than BigQuery BYTES overload semantics (SQL-020).",
        ("LPAD", "RPAD"),
    ),
    (
        "LIKE_BACKSLASH_ESCAPE",
        "SQLite `LIKE` does not treat backslash (`\\`) as an escape character by default where "
        "BigQuery `LIKE` escapes `\\%` and `\\_` with backslash (SQL-020).",
        ("LIKE",),
    ),
    (
        "ERROR_FUNCTION",
        "Raises a generic SQLite OperationalError when evaluated instead of BigQuery's formatted "
        "ERROR(message) text.",
        ("ERROR",),
    ),
)

_SQLITE_AGG_MAP: dict[str, type[exp.Expr]] = {
    "LOGICAL_OR": exp.Max,
    "LOGICAL_AND": exp.Min,
    "ANY_VALUE": exp.Max,
}

_ANONYMOUS_SQLITE_FN_MAP: dict[str, str] = {
    "JSON_SET": "BQ_JSON_SET",
    "STARTS_WITH": "BQ_STARTS_WITH",
    "UNIX_SECONDS": "BQ_UNIX_SECONDS",
    "TIMESTAMP_SECONDS": "BQ_TIMESTAMP_SECONDS",
    "DIV": "BQ_INT_DIV",
    "FARM_FINGERPRINT": "BQ_FARM_FINGERPRINT",
    "TIMESTAMP": "BQ_TIMESTAMP",
    "ARRAY_LENGTH": "BQ_ARRAY_LENGTH",
    "CHAR_LENGTH": "LENGTH",
    "CHARACTER_LENGTH": "LENGTH",
    "STRPOS": "INSTR",
    "FORMAT_DATE": "BQ_FORMAT_DATE",
    "GENERATE_UUID": "BQ_GENERATE_UUID",
    "LOG10": "BQ_LOG10",
}

_TEMPORAL_SINGLE_ARG_MAP: tuple[tuple[type[exp.Expr], str], ...] = (
    (exp.Date, "BQ_DATE"),
    (exp.UnixToTime, "BQ_TIMESTAMP_SECONDS"),
    (exp.TimeToUnix, "BQ_UNIX_SECONDS"),
    (exp.UnixSeconds, "BQ_UNIX_SECONDS"),
    (exp.Timestamp, "BQ_TIMESTAMP"),
)

_TEMPORAL_TWO_ARG_MAP: tuple[tuple[type[exp.Expr], str], ...] = (
    (exp.DateSub, "BQ_DATE_SUB_DAYS"),
    (exp.DateAdd, "BQ_DATE_ADD_DAYS"),
    (exp.IntDiv, "BQ_INT_DIV"),
)

_TWO_ARG_STRING_MAP: tuple[tuple[type[exp.Expr], str], ...] = (
    (exp.RegexpLike, "BQ_REGEXP_CONTAINS"),
    (exp.RegexpExtract, "BQ_REGEXP_EXTRACT"),
    (exp.StartsWith, "BQ_STARTS_WITH"),
    (exp.StrPosition, "INSTR"),
)


def _extract_bracket_offset(node: exp.Bracket, default: int | None = None) -> tuple[int, bool]:
    if not node.expressions:
        if default is not None:
            return default, True
        raise NotImplementedError(f"Unsupported empty array bracket: {node.sql('bigquery')}")
    expr = node.expressions[0]
    if isinstance(expr, exp.Literal) and expr.is_int:
        base = int(node.args.get("offset") or 0)
        idx = int(expr.this) - base
        if idx < 0:
            raise NotImplementedError(f"Unsupported negative array offset: {expr.this}")
        return idx, bool(node.args.get("safe"))
    if isinstance(expr, (exp.Anonymous, exp.Func)):
        fn_name = expr.name.upper() if isinstance(expr, exp.Anonymous) else expr.sql_name().upper()
        is_safe = fn_name.startswith("SAFE_") or bool(node.args.get("safe"))
        is_ordinal = "ORDINAL" in fn_name
        inner = expr.expressions[0] if expr.expressions else expr.this
        if isinstance(inner, exp.Literal) and inner.is_int:
            raw_idx = int(inner.this)
            idx = raw_idx - 1 if is_ordinal else raw_idx
            if idx < 0:
                raise NotImplementedError(f"Unsupported negative array offset: {raw_idx}")
            return idx, is_safe
    if default is not None:
        return default, True
    raise NotImplementedError(f"Unsupported dynamic array bracket offset: {node.sql('bigquery')}")


def _order_key_dir_exprs(order_node: exp.Order | None) -> list[exp.Expr]:
    pairs: list[exp.Expr] = []
    if order_node is not None:
        for ord_expr in order_node.expressions:
            pairs.append(ord_expr.this.copy())
            pairs.append(exp.Literal.number(1 if bool(ord_expr.args.get("desc")) else 0))
    return pairs


def _rewrite_bq_bracket(node: exp.Bracket) -> exp.Expr:
    target = node.this
    if isinstance(target, exp.ApproxQuantiles):
        buckets = (
            target.expression.copy() if target.expression is not None else exp.Literal.number(100)
        )
        offset, _ = _extract_bracket_offset(node, default=95)
        return exp.Anonymous(
            this="BQ_APPROX_QUANTILE",
            expressions=[target.this.copy(), buckets, exp.Literal.number(offset)],
        )
    ignore_nulls = False
    if isinstance(target, exp.IgnoreNulls):
        ignore_nulls = True
        target = target.this
    if isinstance(target, exp.ArrayAgg):
        offset, is_safe = _extract_bracket_offset(node)
        inner = target.this.copy()
        order_node: exp.Order | None = None
        while isinstance(inner, (exp.Limit, exp.Order, exp.IgnoreNulls)):
            if isinstance(inner, exp.IgnoreNulls):
                ignore_nulls = True
            elif isinstance(inner, exp.Order):
                order_node = inner
            inner = inner.this
        return exp.Anonymous(
            this="BQ_ARRAY_AT",
            expressions=[
                inner,
                exp.Literal.number(1 if ignore_nulls else 0),
                exp.Literal.number(offset),
                exp.Literal.number(1 if is_safe else 0),
                *_order_key_dir_exprs(order_node),
            ],
        )
    return node


def _extract_non_star_outer_cols(exprs: list[exp.Expr]) -> list[exp.Expr] | None:
    cols: list[exp.Expr] = []
    for expr in exprs:
        if isinstance(expr, exp.Star) or (
            isinstance(expr, exp.Column) and isinstance(expr.this, exp.Star)
        ):
            return None
        if isinstance(expr, exp.Alias) and expr.alias:
            cols.append(exp.column(expr.alias))
        elif isinstance(expr, exp.Column) and expr.name:
            cols.append(exp.column(expr.name))
        else:
            return None
    return cols


def _rewrite_bq_qualify(node: exp.Select) -> exp.Expr:
    qualify_cond = node.args["qualify"].this.copy()
    windows: list[tuple[str, exp.Window]] = []

    def _lift_window(expr: exp.Expr) -> exp.Expr:
        if isinstance(expr, exp.Window):
            alias_name = f"_qualify_rn_{len(windows)}"
            windows.append((alias_name, expr.copy()))
            return exp.column(alias_name)
        return expr

    lifted_cond = qualify_cond.transform(_lift_window)
    if not windows:
        return node
    inner = node.copy()
    outer_order = inner.args.get("order")
    outer_limit = inner.args.get("limit")
    outer_offset = inner.args.get("offset")
    inner.set("qualify", None)
    inner.set("order", None)
    inner.set("limit", None)
    inner.set("offset", None)
    for alias_name, win_expr in windows:
        inner.expressions.append(exp.alias_(win_expr, alias_name))
    outer_cols = _extract_non_star_outer_cols(list(node.expressions))
    outer = exp.select(*(outer_cols if outer_cols else [exp.Star()])).from_(inner.subquery("_q"))
    outer = outer.where(lifted_cond)
    if isinstance(outer_order, exp.Expr):
        outer.set("order", outer_order.copy())
    if isinstance(outer_limit, exp.Expr):
        outer.set("limit", outer_limit.copy())
    if isinstance(outer_offset, exp.Expr):
        outer.set("offset", outer_offset.copy())
    return outer


def _bool_to_bq_string_expr(inner: exp.Expr) -> exp.Expr:
    return exp.Case(
        ifs=[
            exp.If(this=exp.Is(this=inner.copy(), expression=exp.Null()), true=exp.Null()),
            exp.If(this=inner.copy(), true=exp.Literal.string("true")),
        ],
        default=exp.Literal.string("false"),
    )


def _rewrite_bq_cast_common(
    src: exp.Expr,
    dtype: exp.DataType,
    *,
    safe: bool,
) -> exp.Expr | None:
    if dtype.is_type(exp.DataType.Type.BOOLEAN):
        fn = "BQ_SAFE_CAST_BOOL" if safe else "BQ_CAST_BOOL"
        return exp.Anonymous(this=fn, expressions=[src.copy()])
    if dtype.is_type(
        exp.DataType.Type.INT,
        exp.DataType.Type.BIGINT,
        exp.DataType.Type.SMALLINT,
        exp.DataType.Type.TINYINT,
    ):
        fn = "BQ_SAFE_CAST_INT64" if safe else "BQ_CAST_INT64"
        return exp.Anonymous(this=fn, expressions=[src.copy()])
    if dtype.is_type(
        exp.DataType.Type.TIMESTAMP,
        exp.DataType.Type.TIMESTAMPTZ,
        exp.DataType.Type.DATETIME,
    ):
        fn = "BQ_SAFE_CAST_TIMESTAMP" if safe else "BQ_TIMESTAMP"
        return exp.Anonymous(this=fn, expressions=[src.copy()])
    if dtype.is_type(exp.DataType.Type.TEXT, exp.DataType.Type.VARCHAR, exp.DataType.Type.CHAR):
        if is_bool_ast_expr(src):
            return _bool_to_bq_string_expr(src)
    return None


def _rewrite_bq_try_cast(node: exp.TryCast) -> exp.Expr:
    if isinstance(node.to, exp.DataType):
        if node.to.is_type(exp.DataType.Type.FLOAT, exp.DataType.Type.DOUBLE):
            return exp.Anonymous(this="BQ_SAFE_CAST_FLOAT64", expressions=[node.this.copy()])
        if node.to.is_type(exp.DataType.Type.JSON) and isinstance(node.this, exp.Expr):
            return node.this.copy()
        common = _rewrite_bq_cast_common(node.this, node.to, safe=True)
        if common is not None:
            return common
    return exp.Cast(this=node.this, to=node.to)


def _rewrite_bq_cast(node: exp.Cast) -> exp.Expr:
    if not isinstance(node.to, exp.DataType):
        return node
    if node.to.is_type(exp.DataType.Type.JSON) and isinstance(node.this, exp.Expr):
        return node.this.copy()
    common = _rewrite_bq_cast_common(node.this, node.to, safe=False)
    return common if common is not None else node


def _extract_temporal_unit(node: exp.Expr, *, default: str | None = None) -> str:
    unit_node = node.args.get("unit")
    if isinstance(unit_node, exp.WeekStart):
        day = unit_node.name.upper() or "SUNDAY"
        return "WEEK" if day == "SUNDAY" else f"WEEK({day})"
    if isinstance(unit_node, exp.Expr) and unit_node.name:
        return unit_node.name.upper()
    if default is not None:
        return default
    raise ValueError(f"Missing temporal unit on {type(node).__name__}: {node.sql('bigquery')}")


def _rewrite_bq_timestamp_delta(
    node: exp.TimestampSub | exp.TimestampAdd,
    *,
    fn_name: str,
) -> exp.Expr:
    unit_name = _extract_temporal_unit(node)
    factor = TIMESTAMP_UNIT_TO_US.get(unit_name)
    if factor is None:
        raise ValueError(f"Unsupported TIMESTAMP_ADD/SUB unit: {unit_name!r}")
    raw_qty = node.expression.copy()
    if factor == 1:
        delta_expr: exp.Expr = raw_qty
    else:
        qty = (
            raw_qty
            if isinstance(raw_qty, (exp.Literal, exp.Column, exp.Paren))
            else exp.Paren(this=raw_qty)
        )
        delta_expr = exp.Mul(this=qty, expression=exp.Literal.number(factor))
    return exp.Anonymous(this=fn_name, expressions=[node.this.copy(), delta_expr])


def _rewrite_bq_timestamp_unit_fn(node: exp.TimestampTrunc | exp.TimestampDiff) -> exp.Expr:
    unit_name = _extract_temporal_unit(node)
    if isinstance(node, exp.TimestampTrunc):
        if unit_name not in TIMESTAMP_TRUNC_UNITS:
            raise ValueError(f"Unsupported TIMESTAMP_TRUNC unit: {unit_name!r}")
        return exp.Anonymous(
            this="BQ_TIMESTAMP_TRUNC",
            expressions=[node.this.copy(), exp.Literal.string(unit_name)],
        )
    if unit_name not in TIMESTAMP_UNIT_TO_US:
        raise ValueError(f"Unsupported TIMESTAMP_DIFF unit: {unit_name!r}")
    return exp.Anonymous(
        this="BQ_TIMESTAMP_DIFF",
        expressions=[node.this.copy(), node.expression.copy(), exp.Literal.string(unit_name)],
    )


def _rewrite_bq_generate_timestamp_array(node: exp.GenerateTimestampArray) -> exp.Expr:
    start, end, step = node.args.get("start"), node.args.get("end"), node.args.get("step")
    if not (
        isinstance(start, exp.Expr) and isinstance(end, exp.Expr) and isinstance(step, exp.Interval)
    ):
        raise ValueError(f"Unsupported GENERATE_TIMESTAMP_ARRAY: {node.sql('bigquery')}")
    unit_name = _extract_temporal_unit(step)
    factor = TIMESTAMP_UNIT_TO_US.get(unit_name)
    if factor is None:
        raise ValueError(f"Unsupported GENERATE_TIMESTAMP_ARRAY unit: {unit_name!r}")
    raw_qty = step.this
    if isinstance(raw_qty, exp.Literal):
        delta_expr: exp.Expr = exp.Literal.number(int(str(raw_qty.this)) * factor)
    elif isinstance(raw_qty, exp.Expr):
        delta_expr = exp.Mul(
            this=exp.Paren(this=raw_qty.copy()), expression=exp.Literal.number(factor)
        )
    else:
        raise ValueError(
            f"Missing step quantity in GENERATE_TIMESTAMP_ARRAY: {node.sql('bigquery')}"
        )
    return exp.Anonymous(
        this="BQ_GENERATE_TIMESTAMP_ARRAY",
        expressions=[start.copy(), end.copy(), delta_expr],
    )


_TEMPORAL_ZERO_ARG_MAP: dict[type[exp.Expr], str] = {
    exp.CurrentDate: "BQ_CURRENT_DATE",
    exp.CurrentTimestamp: "BQ_CURRENT_TIMESTAMP",
    exp.Uuid: "BQ_GENERATE_UUID",
}


def _rewrite_bq_temporal(node: exp.Expr) -> exp.Expr | None:
    rewritten: exp.Expr | None = None
    zero = _TEMPORAL_ZERO_ARG_MAP.get(type(node))
    single = dict(_TEMPORAL_SINGLE_ARG_MAP).get(type(node))
    two = dict(_TEMPORAL_TWO_ARG_MAP).get(type(node))
    if zero is not None:
        rewritten = exp.Anonymous(this=zero, expressions=[])
    elif single is not None:
        rewritten = exp.Anonymous(this=single, expressions=[node.this.copy()])
    elif two is not None:
        rewritten = exp.Anonymous(this=two, expressions=[node.this.copy(), node.expression.copy()])
    elif isinstance(node, (exp.TimestampTrunc, exp.TimestampDiff)):
        rewritten = _rewrite_bq_timestamp_unit_fn(node)
    elif isinstance(node, exp.TimestampSub):
        rewritten = _rewrite_bq_timestamp_delta(node, fn_name="BQ_TIMESTAMP_SUB_US")
    elif isinstance(node, exp.TimestampAdd):
        rewritten = _rewrite_bq_timestamp_delta(node, fn_name="BQ_TIMESTAMP_ADD_US")
    elif isinstance(node, exp.GenerateTimestampArray):
        rewritten = _rewrite_bq_generate_timestamp_array(node)
    elif (
        isinstance(node, exp.Extract)
        and isinstance(node.this, exp.Expr)
        and node.expression is not None
    ):
        part_name = node.this.name.upper()
        rewritten = exp.Anonymous(
            this="BQ_EXTRACT",
            expressions=[exp.Literal.string(part_name), node.expression.copy()],
        )
    elif isinstance(node, exp.TimeToStr):
        fn_out = (
            "BQ_FORMAT_DATE"
            if isinstance(node.this, (exp.Date, exp.CurrentDate))
            else "FORMAT_TIMESTAMP"
        )
        rewritten = exp.Anonymous(
            this=fn_out,
            expressions=[node.args["format"].copy(), node.this.copy()],
        )
    return rewritten


def _rewrite_bq_anonymous(node: exp.Anonymous) -> exp.Expr:
    upper_name = node.name.upper()
    if upper_name in {"SESSION_USER", "CURRENT_USER"}:
        return exp.Anonymous(this="BQ_SESSION_USER", expressions=[])
    mapped = _ANONYMOUS_SQLITE_FN_MAP.get(upper_name)
    if mapped is not None:
        return exp.Anonymous(this=mapped, expressions=[e.copy() for e in node.expressions])
    cls = _SQLITE_AGG_MAP.get(upper_name)
    if cls is not None and node.expressions:
        return cls(this=node.expressions[0])
    return node


def _json_path_expr(node: exp.Expr) -> exp.Expr:
    if not isinstance(node, exp.JSONPath):
        return node.copy()
    parts: list[str] = ["$"]
    for part in node.expressions:
        if isinstance(part, exp.JSONPathKey):
            escaped = str(part.this).replace('"', '\\"')
            parts.append(f'["{escaped}"]')
        elif isinstance(part, exp.JSONPathSubscript):
            parts.append(f"[{part.this}]")
    return exp.Literal.string("".join(parts))


def _rewrite_bq_trim(node: exp.Trim) -> exp.Expr:
    pos = str(node.args.get("position") or "").upper()
    fn = (
        "LTRIM"
        if pos in {"LEADING", "LEFT"}
        else ("RTRIM" if pos in {"TRAILING", "RIGHT"} else "TRIM")
    )
    args = [node.this.copy()]
    if isinstance(node.expression, exp.Expr):
        args.append(node.expression.copy())
    return exp.Anonymous(this=fn, expressions=args)


def _rewrite_bq_group_concat_or_simple_agg(node: exp.Expr) -> exp.Expr | None:
    if isinstance(node, (exp.AnyValue, exp.LogicalOr)):
        return exp.Max(this=node.this)
    if isinstance(node, exp.LogicalAnd):
        return exp.Min(this=node.this)
    if isinstance(node, exp.ArraySize):
        return exp.Anonymous(this="BQ_ARRAY_LENGTH", expressions=[node.this.copy()])
    if isinstance(node, exp.GroupConcat):
        inner = node.this.copy()
        sep = node.args.get("separator") or exp.Literal.string(",")
        if isinstance(inner, exp.Order) and inner.expressions:
            return exp.Anonymous(
                this="BQ_STRING_AGG",
                expressions=[inner.this.copy(), sep.copy(), *_order_key_dir_exprs(inner)],
            )
    return None


def _rewrite_bq_string_and_agg(node: exp.Expr) -> exp.Expr | None:
    rewritten: exp.Expr | None = None
    two_arg = dict(_TWO_ARG_STRING_MAP).get(type(node))
    if two_arg is not None:
        rhs = node.expression if node.expression is not None else node.args.get("substr")
        if isinstance(rhs, exp.Expr):
            rewritten = exp.Anonymous(this=two_arg, expressions=[node.this.copy(), rhs.copy()])
    elif isinstance(node, exp.Trim) and node.this is not None:
        rewritten = _rewrite_bq_trim(node)
    elif isinstance(node, exp.JSONExtractScalar) and node.expression is not None:
        rewritten = exp.Anonymous(
            this="BQ_JSON_VALUE",
            expressions=[node.this.copy(), _json_path_expr(node.expression)],
        )
    elif isinstance(node, exp.Bracket):
        rewritten = _rewrite_bq_bracket(node)
    else:
        rewritten = _rewrite_bq_group_concat_or_simple_agg(node)
    return rewritten


def _rewrite_bq_scalar(node: exp.Expr) -> exp.Expr | None:
    rewritten: exp.Expr | None = None
    if isinstance(node, exp.SafeDivide):
        num = node.this.copy().sql("sqlite")
        den = node.expression.copy().sql("sqlite")
        rewritten = sqlglot.parse_one(
            f"CASE WHEN ({den}) IS NULL OR ({den}) = 0 THEN NULL ELSE CAST(({num}) AS REAL) / ({den}) END",
            read="sqlite",
        )
    elif isinstance(node, exp.TryCast):
        rewritten = _rewrite_bq_try_cast(node)
    elif isinstance(node, exp.Cast):
        rewritten = _rewrite_bq_cast(node)
    elif isinstance(node, exp.Mod):
        rewritten = exp.Anonymous(
            this="BQ_MOD", expressions=[node.this.copy(), node.expression.copy()]
        )
    elif (
        isinstance(node, exp.Log)
        and node.expression is not None
        and isinstance(node.this, exp.Literal)
        and not node.this.is_string
        and str(node.this.this) == "10"
    ):
        rewritten = exp.Anonymous(this="BQ_LOG10", expressions=[node.expression.copy()])
    elif isinstance(node, (exp.SessionUser, exp.CurrentUser)):
        rewritten = exp.Anonymous(this="BQ_SESSION_USER", expressions=[])
    elif isinstance(node, exp.FarmFingerprint):
        fp_args = (
            [e.copy() for e in node.expressions]
            if node.expressions
            else ([node.this.copy()] if node.this is not None else [])
        )
        rewritten = exp.Anonymous(this="BQ_FARM_FINGERPRINT", expressions=fp_args)
    return rewritten


def rewrite_bq_node_for_sqlite(node: exp.Expr) -> exp.Expr:
    """Rewrite one BigQuery AST node into SQLite-compatible expressions."""
    silver_rewritten = rewrite_silver_bq_expr(node, json_path_fn=_json_path_expr)
    if silver_rewritten is not None:
        return silver_rewritten
    for helper in (_rewrite_bq_scalar, _rewrite_bq_string_and_agg, _rewrite_bq_temporal):
        rewritten = helper(node)
        if rewritten is not None:
            return rewritten
    if isinstance(node, exp.Select) and node.args.get("qualify") is not None:
        return _rewrite_bq_qualify(node)
    if isinstance(node, exp.Anonymous):
        return _rewrite_bq_anonymous(node)
    return node
