"""BigQuery Silver JSON, JCS, UNNEST, COUNTIF, and TO_JSON AST rewrites for SQLite."""

from __future__ import annotations

from collections.abc import Callable

from sqlglot import exp

from bq_eval.runner.engine.silver_udfs import BQ_JSON_BOOL_FALSE, BQ_JSON_BOOL_TRUE

_SCALAR_UDF_MAP: dict[str, str] = {
    "jcs_canonicalize": "BQ_JCS_CANONICALIZE",
    "jcs_tool_args_canonicalize": "BQ_JCS_TOOL_ARGS_CANONICALIZE",
    "jcs_sha256": "BQ_JCS_SHA256",
    "jcs_tool_args_sha256": "BQ_JCS_TOOL_ARGS_SHA256",
}

_BOOL_EXPR_TYPES: tuple[type[exp.Expr], ...] = (
    exp.Boolean,
    exp.Not,
    exp.And,
    exp.Or,
    exp.Is,
    exp.In,
    exp.EQ,
    exp.NEQ,
    exp.GT,
    exp.GTE,
    exp.LT,
    exp.LTE,
)

_KNOWN_JSON_IDENTIFIERS: frozenset[str] = frozenset(
    {
        "attributes",
        "labels",
        "resource",
        "events",
        "links",
        "otel",
        "json_payload",
        "ev_attributes",
        "open_labels",
        "restricted_labels",
        "extra_open_labels",
        "extra_restricted_labels",
        "payload",
        "payload_json",
        "prior_history",
        "mounted_skills",
        "act_chain",
        "allowed_landing_places",
        "output_messages",
        "msg",
        "out_msg",
        "opart",
        "part",
        "full_response",
        "trace",
        "rl",
        "ol",
        "r_act",
        "r_msk",
        "r_lbl",
        "g_act",
        "g_msk",
        "e_act",
        "e_msk",
        "adk_sys",
        "adk_tools",
    }
)

_JSON_RETURNING_ANONYMOUS: frozenset[str] = frozenset(
    {
        "JSON_QUERY",
        "BQ_JSON_QUERY",
        "PARSE_JSON",
        "BQ_PARSE_JSON",
        "JSON_OBJECT",
        "BQ_JSON_OBJECT",
        "BQ_JSON_OBJECT_MERGE",
        "JSON_ARRAY",
        "BQ_JSON_ARRAY",
        "JSON_STRIP_NULLS",
        "BQ_JSON_STRIP_NULLS",
        "BQ_STRUCT_OBJECT",
        "BQ_JSON_ARRAY_AGG",
        "BQ_JSON_SET",
    }
)


_JSON_LEAF_EXPRS = (
    exp.ParseJSON,
    exp.JSONExtract,
    exp.JSONObject,
    exp.JSONArray,
    exp.JSONStripNulls,
    exp.Struct,
)
_SIMPLE_JSON_AST_FNS: dict[type[exp.Expr], str] = {
    exp.ParseJSON: "BQ_PARSE_JSON",
    exp.JSONStripNulls: "BQ_JSON_STRIP_NULLS",
    exp.ByteLength: "BQ_BYTE_LENGTH",
}


def is_bool_ast_expr(expr: exp.Expr) -> bool:
    """Return True when a BigQuery AST expression produces a boolean value."""
    is_bool = isinstance(expr, _BOOL_EXPR_TYPES) or (
        isinstance(expr, exp.Anonymous)
        and expr.name.upper() in {"BQ_CAST_BOOL", "BQ_SAFE_CAST_BOOL"}
    )
    if isinstance(expr, (exp.Cast, exp.TryCast)) and isinstance(expr.to, exp.DataType):
        is_bool = expr.to.is_type(exp.DataType.Type.BOOLEAN)
    elif isinstance(expr, exp.Paren) and expr.this is not None:
        is_bool = is_bool_ast_expr(expr.this)
    elif isinstance(expr, exp.If):
        is_bool = any(
            isinstance(expr.args.get(k), exp.Expr) and is_bool_ast_expr(expr.args[k])
            for k in ("true", "false")
        )
    elif isinstance(expr, exp.Coalesce):
        is_bool = any(
            isinstance(a, exp.Expr) and is_bool_ast_expr(a) for a in (expr.this, *expr.expressions)
        )
    return is_bool


def _is_json_ast_expr(expr: exp.Expr) -> bool:
    """Return True when a BigQuery AST expression holds encoded JSON rather than a scalar string."""
    if isinstance(expr, _JSON_LEAF_EXPRS) or (
        isinstance(expr, exp.Anonymous) and expr.name.upper() in _JSON_RETURNING_ANONYMOUS
    ):
        return True
    is_json = False
    if isinstance(expr, exp.Cast) and isinstance(expr.to, exp.DataType):
        is_json = expr.to.is_type(exp.DataType.Type.JSON)
    elif isinstance(expr, exp.Column):
        is_json = expr.name.lower() in _KNOWN_JSON_IDENTIFIERS
    elif isinstance(expr, (exp.Paren, exp.Max, exp.Min, exp.AnyValue)) and isinstance(
        expr.this, exp.Expr
    ):
        is_json = _is_json_ast_expr(expr.this)
    elif isinstance(expr, exp.If):
        is_json = any(
            isinstance(expr.args.get(k), exp.Expr) and _is_json_ast_expr(expr.args[k])
            for k in ("true", "false")
        )
    elif isinstance(expr, exp.Coalesce):
        is_json = any(
            isinstance(a, exp.Expr) and _is_json_ast_expr(a) for a in (expr.this, *expr.expressions)
        )
    return is_json


def _extract_udf_short_name(node: exp.Expr) -> tuple[str, list[exp.Expr]] | None:
    if isinstance(node, exp.Anonymous):
        short = node.name.replace("`", "").rsplit(".", 1)[-1].lower()
        if short in _SCALAR_UDF_MAP:
            return _SCALAR_UDF_MAP[short], [e.copy() for e in node.expressions]
    if isinstance(node, exp.Dot) and isinstance(node.expression, exp.Anonymous):
        short = node.expression.name.replace("`", "").rsplit(".", 1)[-1].lower()
        if short in _SCALAR_UDF_MAP:
            return _SCALAR_UDF_MAP[short], [e.copy() for e in node.expression.expressions]
    return None


def _rewrite_to_json_array_agg(target: exp.Expr) -> exp.Expr | None:
    if isinstance(target, exp.IgnoreNulls):
        target = target.this
    if not isinstance(target, exp.ArrayAgg):
        return None
    inner = target.this.copy()
    distinct = False
    order_node: exp.Order | None = None
    while isinstance(inner, (exp.Limit, exp.Order, exp.IgnoreNulls, exp.Distinct)):
        if isinstance(inner, exp.Order):
            order_node = inner
        elif isinstance(inner, exp.Distinct):
            distinct = True
            if inner.expressions:
                inner = inner.expressions[0]
                continue
        inner = inner.this
    agg_args: list[exp.Expr] = [inner, exp.Literal.number(1 if distinct else 0)]
    if order_node is not None:
        for ord_expr in order_node.expressions:
            agg_args.append(ord_expr.this.copy())
            agg_args.append(exp.Literal.number(1 if bool(ord_expr.args.get("desc")) else 0))
    return exp.Anonymous(this="BQ_JSON_ARRAY_AGG", expressions=agg_args)


def _rewrite_in_unnest(node: exp.In) -> exp.Expr | None:
    unnest = node.args.get("unnest")
    if not (isinstance(unnest, exp.Unnest) and unnest.expressions):
        return None
    target = unnest.expressions[0]
    arr_expr: exp.Expr | None = None
    if isinstance(target, exp.JSONValueArray) and target.this is not None:
        arr_expr = target.this.copy()
    elif isinstance(target, exp.Anonymous) and target.name.upper() in {
        "JSON_VALUE_ARRAY",
        "JSON_EXTRACT_STRING_ARRAY",
    }:
        arr_expr = target.expressions[0].copy()
    if arr_expr is None:
        return None
    return exp.EQ(
        this=exp.Anonymous(this="BQ_JSON_ARRAY_CONTAINS", expressions=[arr_expr, node.this.copy()]),
        expression=exp.Literal.number(1),
    )


def _extract_sha256_hex_expr(inner: exp.Expr) -> exp.Expr | None:
    if isinstance(inner, (exp.SHA2, exp.SHA2Digest)) and inner.this is not None:
        return exp.Anonymous(this="BQ_SHA256_HEX", expressions=[inner.this.copy()])
    if isinstance(inner, exp.Anonymous) and inner.name.upper() == "SHA256" and inner.expressions:
        return exp.Anonymous(this="BQ_SHA256_HEX", expressions=[inner.expressions[0].copy()])
    return None


def _wrap_json_object_val(expr: exp.Expr) -> exp.Expr:
    copied = expr.copy()
    if not is_bool_ast_expr(copied):
        return copied
    if isinstance(copied, exp.Boolean):
        return exp.Literal.string(BQ_JSON_BOOL_TRUE if copied.this else BQ_JSON_BOOL_FALSE)
    return exp.Case(
        ifs=[
            exp.If(this=exp.Is(this=copied.copy(), expression=exp.Null()), true=exp.Null()),
            exp.If(this=copied.copy(), true=exp.Literal.string(BQ_JSON_BOOL_TRUE)),
        ],
        default=exp.Literal.string(BQ_JSON_BOOL_FALSE),
    )


_SQLITE_MAX_KV_ARGS = 120


def _chunked_kv_object_call(fn_name: str, kv_exprs: list[exp.Expr]) -> exp.Expr:
    """Keep variadic JSON/STRUCT UDF calls within upstream SQLite's 127-arg default limit."""
    if len(kv_exprs) <= _SQLITE_MAX_KV_ARGS:
        return exp.Anonymous(this=fn_name, expressions=kv_exprs)
    chunks: list[exp.Expr] = [
        exp.Anonymous(this=fn_name, expressions=kv_exprs[i : i + _SQLITE_MAX_KV_ARGS])
        for i in range(0, len(kv_exprs), _SQLITE_MAX_KV_ARGS)
    ]
    while len(chunks) > _SQLITE_MAX_KV_ARGS:
        chunks = [
            exp.Anonymous(
                this="BQ_JSON_OBJECT_MERGE",
                expressions=chunks[i : i + _SQLITE_MAX_KV_ARGS],
            )
            for i in range(0, len(chunks), _SQLITE_MAX_KV_ARGS)
        ]
    return exp.Anonymous(this="BQ_JSON_OBJECT_MERGE", expressions=chunks)


def _rewrite_json_object_pairs(exprs: list[exp.Expr]) -> list[exp.Expr]:
    return [
        _wrap_json_object_val(item) if idx % 2 == 1 else item.copy()
        for idx, item in enumerate(exprs)
    ]


def _rewrite_json_object_ast(node: exp.JSONObject) -> exp.Expr:
    raw_kv: list[exp.Expr] = []
    for item in node.expressions:
        if isinstance(item, exp.JSONKeyValue):
            raw_kv.extend([item.this, item.expression])
        else:
            raw_kv.append(item)
    return _chunked_kv_object_call("BQ_JSON_OBJECT", _rewrite_json_object_pairs(raw_kv))


def _rewrite_struct_ast(node: exp.Struct) -> exp.Expr:
    kv_exprs: list[exp.Expr] = []
    for idx, item in enumerate(node.expressions):
        if isinstance(item, exp.PropertyEQ) and item.expression is not None:
            field_name = item.this.name if isinstance(item.this, exp.Expr) else str(item.this)
            val_expr = item.expression
        elif isinstance(item, exp.Alias) and item.this is not None:
            field_name = item.alias or f"_field_{idx}"
            val_expr = item.this
        elif isinstance(item, exp.Column) and item.name:
            field_name = item.name
            val_expr = item
        else:
            field_name = f"_field_{idx}"
            val_expr = item
        kv_exprs.extend([exp.Literal.string(field_name), _wrap_json_object_val(val_expr)])
    return _chunked_kv_object_call("BQ_STRUCT_OBJECT", kv_exprs)


def _is_standalone_array_agg(node: exp.Expr) -> bool:
    parent = node.parent
    if isinstance(parent, (exp.Bracket, exp.IgnoreNulls, exp.JSONFormat)):
        return False
    return not (isinstance(parent, exp.Anonymous) and parent.name.upper() == "TO_JSON")


def _rewrite_to_json_string_target(inner: exp.Expr) -> exp.Expr:
    if _is_json_ast_expr(inner):
        return exp.Anonymous(this="BQ_TO_JSON_RAW", expressions=[inner.copy()])
    if is_bool_ast_expr(inner):
        return exp.Case(
            ifs=[
                exp.If(
                    this=exp.Is(this=inner.copy(), expression=exp.Null()),
                    true=exp.Literal.string("null"),
                ),
                exp.If(this=inner.copy(), true=exp.Literal.string("true")),
            ],
            default=exp.Literal.string("false"),
        )
    return exp.Anonymous(this="BQ_TO_JSON_SCALAR", expressions=[inner.copy()])


def _rewrite_silver_anonymous(node: exp.Anonymous) -> exp.Expr | None:
    upper = node.name.upper()
    out: exp.Expr | None = None
    single_arg_map = {
        "JSON_STRIP_NULLS": "BQ_JSON_STRIP_NULLS",
        "PARSE_JSON": "BQ_PARSE_JSON",
        "BYTE_LENGTH": "BQ_BYTE_LENGTH",
        "OCTET_LENGTH": "BQ_BYTE_LENGTH",
    }
    if upper in single_arg_map and node.expressions:
        out = exp.Anonymous(this=single_arg_map[upper], expressions=[node.expressions[0].copy()])
    elif upper == "JSON_ARRAY":
        out = exp.Anonymous(this="BQ_JSON_ARRAY", expressions=[e.copy() for e in node.expressions])
    elif upper == "JSON_OBJECT":
        out = _chunked_kv_object_call(
            "BQ_JSON_OBJECT",
            _rewrite_json_object_pairs(list(node.expressions)),
        )
    elif upper == "TO_JSON" and node.expressions:
        agg_rewrite = _rewrite_to_json_array_agg(node.expressions[0])
        out = agg_rewrite if agg_rewrite is not None else node.expressions[0].copy()
    elif upper == "TO_JSON_STRING" and node.expressions:
        out = _rewrite_to_json_string_target(node.expressions[0])
    elif upper == "TO_HEX" and node.expressions:
        out = _extract_sha256_hex_expr(node.expressions[0])
    return out


def _rewrite_silver_json_ast(
    node: exp.Expr,
    json_path_fn: Callable[[exp.Expr], exp.Expr],
) -> exp.Expr | None:
    out: exp.Expr | None = None
    simple_fn = _SIMPLE_JSON_AST_FNS.get(type(node))
    if simple_fn is not None and isinstance(node.this, exp.Expr):
        out = exp.Anonymous(this=simple_fn, expressions=[node.this.copy()])
    elif isinstance(node, exp.JSONFormat) and node.this is not None:
        if node.args.get("to_json"):
            agg_rewrite = _rewrite_to_json_array_agg(node.this)
            out = agg_rewrite if agg_rewrite is not None else node.this.copy()
        else:
            out = _rewrite_to_json_string_target(node.this)
    elif isinstance(node, exp.Hex) and node.this is not None:
        out = _extract_sha256_hex_expr(node.this)
    elif isinstance(node, exp.JSONExtract) and node.expression is not None:
        out = exp.Anonymous(
            this="BQ_JSON_QUERY",
            expressions=[node.this.copy(), json_path_fn(node.expression)],
        )
    elif isinstance(node, exp.JSONArray):
        out = exp.Anonymous(this="BQ_JSON_ARRAY", expressions=[e.copy() for e in node.expressions])
    elif isinstance(node, exp.JSONObject):
        out = _rewrite_json_object_ast(node)
    elif isinstance(node, exp.Struct):
        out = _rewrite_struct_ast(node)
    elif (
        isinstance(node, exp.ArrayAgg)
        or (isinstance(node, exp.IgnoreNulls) and isinstance(node.this, exp.ArrayAgg))
    ) and _is_standalone_array_agg(node):
        out = _rewrite_to_json_array_agg(node)
    return out


def rewrite_silver_bq_expr(
    node: exp.Expr,
    *,
    json_path_fn: Callable[[exp.Expr], exp.Expr],
) -> exp.Expr | None:
    """Rewrite BigQuery Silver JSON/JCS/UNNEST/SAFE/COUNTIF/TO_JSON AST nodes for SQLite."""
    out: exp.Expr | None = None
    udf_hit = _extract_udf_short_name(node)
    if udf_hit is not None:
        out = exp.Anonymous(this=udf_hit[0], expressions=udf_hit[1])
    elif isinstance(node, exp.SafeFunc) and node.this is not None:
        inner = node.this.copy()
        out = rewrite_silver_bq_expr(inner, json_path_fn=json_path_fn) or inner
    elif isinstance(node, exp.In):
        out = _rewrite_in_unnest(node)
    elif isinstance(node, (exp.Greatest, exp.Least)):
        fn = "BQ_GREATEST" if isinstance(node, exp.Greatest) else "BQ_LEAST"
        out = exp.Anonymous(
            this=fn, expressions=[node.this.copy(), *(e.copy() for e in node.expressions)]
        )
    elif isinstance(node, exp.CountIf):
        out = exp.Count(
            this=exp.Case(
                ifs=[exp.If(this=node.this.copy(), true=exp.Literal.number(1))],
                default=exp.Null(),
            )
        )
    elif isinstance(node, exp.Anonymous):
        out = _rewrite_silver_anonymous(node)
    else:
        out = _rewrite_silver_json_ast(node, json_path_fn)
    return out
