"""SQLite UDF shims and RFC 8785 JCS functions for BigQuery Silver SQL execution."""

from __future__ import annotations

import functools
import hashlib
import json
import sqlite3
from collections.abc import Callable, Mapping

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.engine.jcs import (
    MAX_JCS_DEPTH as MAX_JCS_DEPTH,
)
from bq_eval.core.engine.jcs import (
    MAX_JCS_INPUT_BYTES as MAX_JCS_INPUT_BYTES,
)
from bq_eval.core.engine.jcs import (
    jcs_canonicalize_json,
    jcs_tool_args_canonicalize,
)
from bq_eval.runner.contract.spec import OFFLINE_DEPLOY_SETTINGS
from bq_eval.runner.engine.aggregates import SQLiteJsonArrayAgg

JsonWalkFn = Callable[[str], list[str | int]]
JsonStepFn = Callable[[object, list[str | int]], tuple[bool, object]]

BQ_JSON_BOOL_TRUE = "__BQ_JSON_BOOL_TRUE__"
BQ_JSON_BOOL_FALSE = "__BQ_JSON_BOOL_FALSE__"


def silver_manifest_table_map(settings: DeploySettings | None = None) -> dict[str, str]:
    """Map Silver fixture table short names to `<dataset>.<table>` for `settings` (or offline defaults)."""
    cfg = settings or OFFLINE_DEPLOY_SETTINGS
    return {
        "app_registry": f"{cfg.silver_ref_dataset}.app_registry",
        "tools": f"{cfg.silver_ref_dataset}.tools",
        "skill_registry": f"{cfg.silver_ref_dataset}.skill_registry",
        "capacity_pools": f"{cfg.silver_ref_dataset}.capacity_pools",
        "capacity_allocations": f"{cfg.silver_ref_dataset}.capacity_allocations",
        "allowed_models": f"{cfg.silver_ref_dataset}.allowed_models",
        "burst_metrics_1m": f"{cfg.silver_open_dataset}.burst_metrics_1m",
        "unit_entitlements": f"{cfg.silver_internal_dataset}.unit_entitlements",
        "workflow_events_sor": f"{cfg.effective_workflow_events_sor_dataset}.workflow_events_sor",
        "workflow_events_platform": f"{cfg.effective_workflow_events_platform_dataset}.workflow_events_platform",
        "workflow_events_app": f"{cfg.effective_workflow_events_app_dataset}.workflow_events_app",
    }


SILVER_MANIFEST_TABLE_MAP: Mapping[str, str] = silver_manifest_table_map(OFFLINE_DEPLOY_SETTINGS)

_SCALAR_UDF_MAP: Mapping[str, str] = {
    "jcs_canonicalize": "BQ_JCS_CANONICALIZE",
    "jcs_tool_args_canonicalize": "BQ_JCS_TOOL_ARGS_CANONICALIZE",
    "jcs_sha256": "BQ_JCS_SHA256",
    "jcs_tool_args_sha256": "BQ_JCS_TOOL_ARGS_SHA256",
}


def _compact_json(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


@functools.lru_cache(maxsize=4096)
def _cached_jcs_canonicalize(raw_json: str) -> str | None:
    return jcs_canonicalize_json(raw_json)


def _jcs_canonicalize_str(raw_json: object) -> str | None:
    """RFC 8785 JCS canonicalization with 65,532-byte UTF-8, depth, and surrogate guards (`ADR-041`)."""
    if raw_json is None or not isinstance(raw_json, str):
        return None
    return _cached_jcs_canonicalize(raw_json)


@functools.lru_cache(maxsize=4096)
def _cached_jcs_sha256(raw_json: str) -> str | None:
    canon = _cached_jcs_canonicalize(raw_json)
    return None if canon is None else hashlib.sha256(canon.encode("utf-8")).hexdigest()


def _jcs_sha256_str(raw_json: object) -> str | None:
    """RFC 8785 JCS SHA-256 hex digest with 65,532-byte, depth, and surrogate guards (`ADR-041`)."""
    if raw_json is None or not isinstance(raw_json, str):
        return None
    return _cached_jcs_sha256(raw_json)


@functools.lru_cache(maxsize=4096)
def _cached_jcs_tool_args_canonicalize(tool_name: str, raw_args: str) -> str | None:
    return jcs_tool_args_canonicalize(tool_name, raw_args)


def _jcs_tool_args_canonicalize_str(tool_name: object, raw_args: object) -> str | None:
    """RFC 8785 JCS canonical JSON of `{\"tool_name\": ..., \"args\": ...}` (`ADR-041`)."""
    if not isinstance(tool_name, str) or not isinstance(raw_args, str):
        return None
    return _cached_jcs_tool_args_canonicalize(tool_name, raw_args)


@functools.lru_cache(maxsize=4096)
def _cached_jcs_tool_args_sha256(tool_name: str, raw_args: str) -> str | None:
    canon = _cached_jcs_tool_args_canonicalize(tool_name, raw_args)
    return None if canon is None else hashlib.sha256(canon.encode("utf-8")).hexdigest()


def _jcs_tool_args_sha256_str(tool_name: object, raw_args: object) -> str | None:
    """RFC 8785 JCS SHA-256 of `{\"tool_name\": ..., \"args\": ...}` (`ADR-041`)."""
    if not isinstance(tool_name, str) or not isinstance(raw_args, str):
        return None
    return _cached_jcs_tool_args_sha256(tool_name, raw_args)


def _make_json_query_fn(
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


def _sqlite_json_object_merge(*parts: object) -> str:
    """Merge JSON-object chunks emitted when a STRUCT or JSON_OBJECT exceeds SQLite's arg cap."""
    merged: dict[str, object] = {}
    for part in parts:
        if not isinstance(part, str):
            continue
        try:
            parsed = json.loads(part)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            merged.update(parsed)
    return _compact_json(merged)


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


def _comparable_scalar(value: object) -> tuple[int, float | str | bytes]:
    if isinstance(value, bool):
        return (0, float(int(value)))
    if isinstance(value, (int, float)):
        return (0, float(value))
    if isinstance(value, bytes):
        return (2, value)
    return (1, str(value))


def _sqlite_greatest(*args: object) -> str | int | float | bytes | None:
    if not args or any(a is None for a in args):
        return None
    best = args[0]
    best_key = _comparable_scalar(best)
    for item in args[1:]:
        item_key = _comparable_scalar(item)
        if item_key > best_key:
            best = item
            best_key = item_key
    return best if isinstance(best, (str, int, float, bytes)) else str(best)


def _sqlite_least(*args: object) -> str | int | float | bytes | None:
    if not args or any(a is None for a in args):
        return None
    best = args[0]
    best_key = _comparable_scalar(best)
    for item in args[1:]:
        item_key = _comparable_scalar(item)
        if item_key < best_key:
            best = item
            best_key = item_key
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
    if target_len < 0:
        raise ValueError(f"LPAD target length must be >= 0, got {target_len}")
    pad_str = str(pad)
    if not pad_str:
        raise ValueError("LPAD pattern must be non-empty")
    if target_len == 0:
        return ""
    if len(text) >= target_len:
        return text[:target_len]
    needed = target_len - len(text)
    repeats = (needed // len(pad_str)) + 1
    return (pad_str * repeats)[:needed] + text


def _sqlite_rpad(value: object, length: object, pad: object = " ") -> str | None:
    if value is None or length is None or pad is None:
        return None
    text = str(value)
    target_len = int(str(length))
    if target_len < 0:
        raise ValueError(f"RPAD target length must be >= 0, got {target_len}")
    pad_str = str(pad)
    if not pad_str:
        raise ValueError("RPAD pattern must be non-empty")
    if target_len == 0:
        return ""
    if len(text) >= target_len:
        return text[:target_len]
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
    json_query_fn = _make_json_query_fn(parse_tokens, walk_tokens)
    conn.create_function("JSON_QUERY", 2, json_query_fn)
    conn.create_function("BQ_JSON_QUERY", 2, json_query_fn)
    conn.create_function("BQ_PARSE_JSON", 1, _sqlite_parse_json)
    conn.create_function("BQ_JSON_ARRAY", -1, _sqlite_json_array)
    conn.create_function("BQ_JSON_OBJECT", -1, _sqlite_json_object)
    conn.create_function("BQ_JSON_OBJECT_MERGE", -1, _sqlite_json_object_merge)
    conn.create_function("BQ_STRUCT_OBJECT", -1, _sqlite_struct_object)
    conn.create_function("BQ_BYTE_LENGTH", 1, _sqlite_byte_length)
    conn.create_function("BYTE_LENGTH", 1, _sqlite_byte_length)
    conn.create_function("JSON_STRIP_NULLS", 1, _sqlite_json_strip_nulls)
    conn.create_function("BQ_JSON_STRIP_NULLS", 1, _sqlite_json_strip_nulls)
    conn.create_function("BQ_JSON_ARRAY_CONTAINS", 2, _sqlite_json_array_contains)
    conn.create_function("BQ_JSON_ENSURE_ARRAY", 1, _sqlite_json_ensure_array)
    conn.create_function("BQ_GREATEST", -1, _sqlite_greatest)
    conn.create_function("BQ_LEAST", -1, _sqlite_least)
    conn.create_function("BQ_JCS_CANONICALIZE", 1, _jcs_canonicalize_str)
    conn.create_function("BQ_JCS_TOOL_ARGS_CANONICALIZE", 2, _jcs_tool_args_canonicalize_str)
    conn.create_function("BQ_JCS_SHA256", 1, _jcs_sha256_str)
    conn.create_function("BQ_JCS_TOOL_ARGS_SHA256", 2, _jcs_tool_args_sha256_str)
    conn.create_function("BQ_SHA256_HEX", 1, _sqlite_sha256_hex)
    conn.create_function("LPAD", 3, _sqlite_lpad)
    conn.create_function("LPAD", 2, _sqlite_lpad)
    conn.create_function("RPAD", 3, _sqlite_rpad)
    conn.create_function("RPAD", 2, _sqlite_rpad)
    conn.create_aggregate("BQ_JSON_ARRAY_AGG", -1, SQLiteJsonArrayAgg)  # type: ignore[arg-type]
