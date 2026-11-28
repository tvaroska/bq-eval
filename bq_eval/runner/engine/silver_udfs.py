"""SQLite UDF shims and RFC 8785 JCS functions for BigQuery Silver SQL execution."""

from __future__ import annotations

import functools
import hashlib
import json
import math
import sqlite3
from collections.abc import Callable, Mapping

from bq_eval.runner.engine.aggregates import SQLiteJsonArrayAgg

JsonWalkFn = Callable[[str], list[str | int]]
JsonStepFn = Callable[[object, list[str | int]], tuple[bool, object]]

MAX_JCS_INPUT_BYTES = 65_532
MAX_JCS_DEPTH = 64
BQ_JSON_BOOL_TRUE = "__BQ_JSON_BOOL_TRUE__"
BQ_JSON_BOOL_FALSE = "__BQ_JSON_BOOL_FALSE__"

DEFAULT_SILVER_SQL_PARAMS: Mapping[str, str] = {
    "PROJECT_ID": "showcase-project",
    "LOCATION": "US",
    "SILVER_INTERNAL_DATASET": "silver_internal",
    "SILVER_REF_DATASET": "silver_ref",
    "SILVER_OPEN_DATASET": "silver_open",
    "SILVER_RESTRICTED_DATASET": "silver_restricted",
    "TRACES_DATASET_ID": "obs_traces",
    "PLATFORM_TRACES_DATASET_ID": "platform_traces",
    "PLATFORM_TRACES_TABLE_ID": "_AllSpans",
    "LOGS_DATASET_ID": "obs_logs",
    "PLATFORM_LOGS_DATASET_ID": "platform_logs",
    "PLATFORM_LOGS_TABLE_ID": "_AllLogs",
    "READ_MARGIN_MINUTES": "60",
    "SETTLE_MINUTES": "5",
    "OUTCOME_LOOKBACK_DAYS": "30",
    "CONNECTION_ID": "us.vertex_ai_connection",
    "PAYLOAD_BUCKET": "showcase-project-payloads",
    "SHAPE3_PREFIX": "",
    "SHAPE3_FORMAT": "JSON",
    "SHAPE3_CACHE_OPTIONS": "",
    "DATASET_ID": "agent_eval",
    "GOLD_INTERNAL_DATASET": "agent_eval_internal",
    "GOLD_LOOKBACK_HOURS": "720",
}

SILVER_MANIFEST_TABLE_MAP: Mapping[str, str] = {
    "app_registry": "silver_ref.app_registry",
    "tools": "silver_ref.tools",
    "skill_registry": "silver_ref.skill_registry",
    "capacity_pools": "silver_ref.capacity_pools",
    "capacity_allocations": "silver_ref.capacity_allocations",
    "allowed_models": "silver_ref.allowed_models",
    "burst_metrics_1m": "silver_open.burst_metrics_1m",
    "unit_entitlements": "silver_internal.unit_entitlements",
    "workflow_events_sor": "silver_internal.workflow_events_sor",
    "workflow_events_platform": "silver_internal.workflow_events_platform",
    "workflow_events_app": "silver_internal.workflow_events_app",
}

_SCALAR_UDF_MAP: Mapping[str, str] = {
    "jcs_canonicalize": "BQ_JCS_CANONICALIZE",
    "jcs_tool_args_canonicalize": "BQ_JCS_TOOL_ARGS_CANONICALIZE",
    "jcs_sha256": "BQ_JCS_SHA256",
    "jcs_tool_args_sha256": "BQ_JCS_TOOL_ARGS_SHA256",
}


def render_silver_sql(sql: str, params: Mapping[str, str] | None = None) -> str:
    """Substitute `${PARAM}` placeholders in Silver SQL files using ADR-048 defaults."""
    merged = dict(DEFAULT_SILVER_SQL_PARAMS)
    if params:
        merged.update(params)
    rendered = sql
    for key, val in merged.items():
        rendered = rendered.replace(f"${{{key}}}", val)
    return rendered


def _compact_json(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


def _format_es6_number(value: int | float) -> str | None:
    f = float(value)
    if not math.isfinite(f):
        return None
    if f == 0.0:
        return "0"
    sign = "-" if f < 0 else ""
    raw = repr(abs(f))
    if "e" in raw or "E" in raw:
        mantissa_s, exp_s = raw.lower().split("e", 1)
        exp_val = int(exp_s)
        digits = mantissa_s.replace(".", "")
    else:
        int_part, _, frac_part = raw.partition(".")
        if int_part == "0":
            stripped = frac_part.lstrip("0")
            exp_val = -(len(frac_part) - len(stripped) + 1)
            digits = stripped
        else:
            exp_val = len(int_part) - 1
            digits = int_part + frac_part
    digits = digits.rstrip("0") or "0"
    if -6 <= exp_val < 21:
        pos = exp_val + 1
        if pos >= len(digits):
            return sign + digits + ("0" * (pos - len(digits)))
        if pos > 0:
            return sign + digits[:pos] + "." + digits[pos:]
        return sign + "0." + ("0" * (-pos)) + digits
    exp_sign = "+" if exp_val >= 0 else "-"
    mant = digits if len(digits) == 1 else f"{digits[0]}.{digits[1:]}"
    return f"{sign}{mant}e{exp_sign}{abs(exp_val)}"


def _has_lone_surrogate(text: str) -> bool:
    return any(0xD800 <= ord(ch) <= 0xDFFF for ch in text)


def _jcs_canonicalize_dict(mapping: dict[object, object], depth: int) -> str | None:
    if depth > MAX_JCS_DEPTH:
        return None
    str_items: list[tuple[str, object]] = []
    for k, v in mapping.items():
        ks = str(k)
        if _has_lone_surrogate(ks):
            return None
        str_items.append((ks, v))
    items = sorted(str_items, key=lambda kv: kv[0].encode("utf-16-be"))
    pairs: list[str] = []
    for k, v in items:
        cv = _jcs_canonicalize_obj(v, depth + 1)
        if cv is None:
            return None
        pairs.append(f"{json.dumps(k, ensure_ascii=False)}:{cv}")
    return "{" + ",".join(pairs) + "}"


def _jcs_canonicalize_obj(value: object, depth: int = 0) -> str | None:
    if depth > MAX_JCS_DEPTH:
        return None
    result: str | None = None
    if value is None:
        result = "null"
    elif isinstance(value, bool):
        result = "true" if value else "false"
    elif isinstance(value, (int, float)):
        result = _format_es6_number(value)
    elif isinstance(value, str):
        result = None if _has_lone_surrogate(value) else json.dumps(value, ensure_ascii=False)
    elif isinstance(value, list):
        parts = [_jcs_canonicalize_obj(item, depth + 1) for item in value]
        if all(p is not None for p in parts):
            result = "[" + ",".join(p for p in parts if p is not None) + "]"
    elif isinstance(value, dict):
        result = _jcs_canonicalize_dict(value, depth)
    return result


@functools.lru_cache(maxsize=4096)
def _cached_jcs_canonicalize(raw_json: str) -> str | None:
    try:
        if _has_lone_surrogate(raw_json) or len(raw_json.encode("utf-8")) > MAX_JCS_INPUT_BYTES:
            return None
        return _jcs_canonicalize_obj(json.loads(raw_json))
    except Exception:  # noqa: BLE001
        return None


def jcs_canonicalize_str(raw_json: object) -> str | None:
    """RFC 8785 JCS canonicalization with 65,532-byte UTF-8, depth, and surrogate guards (`ADR-041`)."""
    if raw_json is None or not isinstance(raw_json, str):
        return None
    return _cached_jcs_canonicalize(raw_json)


@functools.lru_cache(maxsize=4096)
def _cached_jcs_sha256(raw_json: str) -> str | None:
    canon = _cached_jcs_canonicalize(raw_json)
    return None if canon is None else hashlib.sha256(canon.encode("utf-8")).hexdigest()


def jcs_sha256_str(raw_json: object) -> str | None:
    """RFC 8785 JCS SHA-256 hex digest with 65,532-byte, depth, and surrogate guards (`ADR-041`)."""
    if raw_json is None or not isinstance(raw_json, str):
        return None
    return _cached_jcs_sha256(raw_json)


@functools.lru_cache(maxsize=4096)
def _cached_jcs_tool_args_canonicalize(tool_name: str, raw_args: str) -> str | None:
    try:
        if (
            _has_lone_surrogate(tool_name)
            or _has_lone_surrogate(raw_args)
            or len(raw_args.encode("utf-8")) > MAX_JCS_INPUT_BYTES
        ):
            return None
        canon = _jcs_canonicalize_obj({"tool_name": tool_name, "args": json.loads(raw_args)})
        if canon is None or len(canon.encode("utf-8")) > MAX_JCS_INPUT_BYTES:
            return None
        return canon
    except Exception:  # noqa: BLE001
        return None


def jcs_tool_args_canonicalize_str(tool_name: object, raw_args: object) -> str | None:
    """RFC 8785 JCS canonical JSON of `{\"tool_name\": ..., \"args\": ...}` (`ADR-041`)."""
    if not isinstance(tool_name, str) or not isinstance(raw_args, str):
        return None
    return _cached_jcs_tool_args_canonicalize(tool_name, raw_args)


@functools.lru_cache(maxsize=4096)
def _cached_jcs_tool_args_sha256(tool_name: str, raw_args: str) -> str | None:
    canon = _cached_jcs_tool_args_canonicalize(tool_name, raw_args)
    return None if canon is None else hashlib.sha256(canon.encode("utf-8")).hexdigest()


def jcs_tool_args_sha256_str(tool_name: object, raw_args: object) -> str | None:
    """RFC 8785 JCS SHA-256 of `{\"tool_name\": ..., \"args\": ...}` (`ADR-041`)."""
    if not isinstance(tool_name, str) or not isinstance(raw_args, str):
        return None
    return _cached_jcs_tool_args_sha256(tool_name, raw_args)


def make_json_query_fn(
    parse_tokens: JsonWalkFn,
    walk_tokens: JsonStepFn,
) -> Callable[[str | None, str], str | None]:
    """Build SQLite `BQ_JSON_QUERY(raw_json, path)` returning compact JSON or NULL."""

    @functools.lru_cache(maxsize=4096)
    def _cached_query(raw_json: str, path: str) -> str | None:
        try:
            data = json.loads(raw_json)
        except json.JSONDecodeError:
            return None
        if path.strip() == "$":
            return _compact_json(data)
        tokens = parse_tokens(path)
        if not tokens:
            return None
        matched, cur = walk_tokens(data, tokens)
        return _compact_json(cur) if matched and cur is not None else None

    def _sqlite_json_query(raw_json: str | None, path: str) -> str | None:
        if not raw_json or not isinstance(raw_json, str) or not isinstance(path, str):
            return None
        return _cached_query(raw_json, path)

    return _sqlite_json_query


@functools.lru_cache(maxsize=4096)
def _cached_parse_json(stripped: str) -> str | None:
    try:
        return _compact_json(json.loads(stripped))
    except json.JSONDecodeError:
        return None


def _sqlite_parse_json(raw: object) -> str | None:
    if raw is None or not isinstance(raw, str):
        return None
    stripped = raw.strip()
    return _cached_parse_json(stripped) if stripped else None


def _sqlite_json_array(*args: object) -> str:
    return _compact_json(list(args))


def _sqlite_struct_object(*args: object) -> str:
    """Encode a BigQuery `STRUCT(...)` as JSON while preserving raw string fields verbatim."""
    out: dict[str, object] = {}
    for idx in range(0, len(args) - 1, 2):
        key = args[idx]
        if key is None:
            continue
        val = args[idx + 1]
        if val == BQ_JSON_BOOL_TRUE:
            out[str(key)] = True
        elif val == BQ_JSON_BOOL_FALSE:
            out[str(key)] = False
        else:
            out[str(key)] = val
    return _compact_json(out)


def _sqlite_byte_length(raw: object) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, (bytes, bytearray)):
        return len(raw)
    return len(str(raw).encode("utf-8"))


def _sqlite_json_object(*args: object) -> str:
    out: dict[str, object] = {}
    for idx in range(0, len(args) - 1, 2):
        key = args[idx]
        if key is None:
            continue
        val = args[idx + 1]
        if val == BQ_JSON_BOOL_TRUE:
            out[str(key)] = True
            continue
        if val == BQ_JSON_BOOL_FALSE:
            out[str(key)] = False
            continue
        if isinstance(val, str) and val[:1] in "{[":
            try:
                parsed = json.loads(val)
                if isinstance(parsed, (dict, list)):
                    out[str(key)] = parsed
                    continue
            except json.JSONDecodeError:
                pass
        out[str(key)] = val
    return _compact_json(out)


def _strip_nulls_recursive(obj: object) -> object:
    if isinstance(obj, dict):
        return {k: _strip_nulls_recursive(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [_strip_nulls_recursive(item) for item in obj]
    return obj


def _sqlite_json_strip_nulls(raw: object) -> str | None:
    if raw is None or not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None
    return _compact_json(_strip_nulls_recursive(parsed))


def _sqlite_json_array_contains(raw_json_array: object, target: object) -> int:
    if raw_json_array is None or target is None or not isinstance(raw_json_array, str):
        return 0
    try:
        parsed = json.loads(raw_json_array)
    except json.JSONDecodeError:
        return 0
    if not isinstance(parsed, list):
        return 0
    target_str = str(target)
    return 1 if any(item is not None and str(item) == target_str for item in parsed) else 0


def _sqlite_json_ensure_array(raw: object) -> str:
    if raw is None or not isinstance(raw, str):
        return "[]"
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return "[]"
    if isinstance(parsed, list):
        return _compact_json(parsed)
    return "[]"


def _sqlite_greatest(*args: object) -> str | int | float | bytes | None:
    if not args or any(a is None for a in args):
        return None
    best = args[0]
    for item in args[1:]:
        if item > best:  # type: ignore[operator]
            best = item
    return best if isinstance(best, (str, int, float, bytes)) else str(best)


def _sqlite_least(*args: object) -> str | int | float | bytes | None:
    if not args or any(a is None for a in args):
        return None
    best = args[0]
    for item in args[1:]:
        if item < best:  # type: ignore[operator]
            best = item
    return best if isinstance(best, (str, int, float, bytes)) else str(best)


def _sqlite_sha256_hex(raw: object) -> str | None:
    if raw is None:
        return None
    return hashlib.sha256(str(raw).encode("utf-8")).hexdigest()


def _sqlite_lpad(value: object, length: object, pad: object = " ") -> str | None:
    if value is None or length is None or pad is None:
        return None
    text = str(value)
    target_len = int(str(length))
    if target_len <= 0:
        return ""
    if len(text) >= target_len:
        return text[:target_len]
    pad_str = str(pad) or " "
    needed = target_len - len(text)
    repeats = (needed // len(pad_str)) + 1
    return (pad_str * repeats)[:needed] + text


def _sqlite_rpad(value: object, length: object, pad: object = " ") -> str | None:
    if value is None or length is None or pad is None:
        return None
    text = str(value)
    target_len = int(str(length))
    if target_len <= 0:
        return ""
    if len(text) >= target_len:
        return text[:target_len]
    pad_str = str(pad) or " "
    needed = target_len - len(text)
    repeats = (needed // len(pad_str)) + 1
    return text + (pad_str * repeats)[:needed]


def register_silver_sqlite_udfs(
    conn: sqlite3.Connection,
    *,
    parse_tokens: JsonWalkFn,
    walk_tokens: JsonStepFn,
) -> None:
    """Register Silver JSON, JCS, array, and scalar compatibility UDFs on a SQLite connection."""
    json_query_fn = make_json_query_fn(parse_tokens, walk_tokens)
    conn.create_function("JSON_QUERY", 2, json_query_fn)
    conn.create_function("BQ_JSON_QUERY", 2, json_query_fn)
    conn.create_function("BQ_PARSE_JSON", 1, _sqlite_parse_json)
    conn.create_function("BQ_JSON_ARRAY", -1, _sqlite_json_array)
    conn.create_function("BQ_JSON_OBJECT", -1, _sqlite_json_object)
    conn.create_function("BQ_STRUCT_OBJECT", -1, _sqlite_struct_object)
    conn.create_function("BQ_BYTE_LENGTH", 1, _sqlite_byte_length)
    conn.create_function("BYTE_LENGTH", 1, _sqlite_byte_length)
    conn.create_function("JSON_STRIP_NULLS", 1, _sqlite_json_strip_nulls)
    conn.create_function("BQ_JSON_STRIP_NULLS", 1, _sqlite_json_strip_nulls)
    conn.create_function("BQ_JSON_ARRAY_CONTAINS", 2, _sqlite_json_array_contains)
    conn.create_function("BQ_JSON_ENSURE_ARRAY", 1, _sqlite_json_ensure_array)
    conn.create_function("BQ_GREATEST", -1, _sqlite_greatest)
    conn.create_function("BQ_LEAST", -1, _sqlite_least)
    conn.create_function("BQ_JCS_CANONICALIZE", 1, jcs_canonicalize_str)
    conn.create_function("BQ_JCS_TOOL_ARGS_CANONICALIZE", 2, jcs_tool_args_canonicalize_str)
    conn.create_function("BQ_JCS_SHA256", 1, jcs_sha256_str)
    conn.create_function("BQ_JCS_TOOL_ARGS_SHA256", 2, jcs_tool_args_sha256_str)
    conn.create_function("BQ_SHA256_HEX", 1, _sqlite_sha256_hex)
    conn.create_function("LPAD", 3, _sqlite_lpad)
    conn.create_function("LPAD", 2, _sqlite_lpad)
    conn.create_function("RPAD", 3, _sqlite_rpad)
    conn.create_function("RPAD", 2, _sqlite_rpad)
    conn.create_aggregate("BQ_JSON_ARRAY_AGG", -1, SQLiteJsonArrayAgg)  # type: ignore[arg-type]
