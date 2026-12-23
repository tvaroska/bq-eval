"""SQLite scalar runtime shims matching BigQuery dialect semantics."""

from __future__ import annotations

import functools
import hashlib
import json
import math
import re
import sqlite3
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from bq_eval.runner.engine.aggregates import (
    SQLiteArrayAtAgg,
    SQLiteQuantileAgg,
    SQLiteStringAgg,
    SqliteValue,
)
from bq_eval.runner.engine.silver_udfs import register_silver_sqlite_udfs

_TZ_SUFFIX_RE = re.compile(r"\s+UTC$", re.IGNORECASE)
_INVALID_BQ_TS_FRAC_RE = re.compile(r"\.\d{7,}|,")
_INT_STR_RE = re.compile(r"^[+-]?\d+$")
_HEX_STR_RE = re.compile(r"^[+-]?0[xX][0-9a-fA-F]+$")
_UNESCAPED_BACKREF0_RE = re.compile(r"(?<!\\)((?:\\\\)*)\\0")
_JSON_PATH_TOKEN_RE = re.compile(
    r'\."((?:\\.|[^"\\])+)"|\.\'((?:\\.|[^\'\\])+)\'|\["((?:\\.|[^"\\])+)"\]|\[\'((?:\\.|[^\'\\])+)\'\]|\[(\d+)\]|\.([^.\[\]]+)'
)

TIMESTAMP_UNIT_TO_US: dict[str, int] = {
    "MICROSECOND": 1,
    "MILLISECOND": 1_000,
    "SECOND": 1_000_000,
    "MINUTE": 60_000_000,
    "HOUR": 3_600_000_000,
    "DAY": 86_400_000_000,
    "WEEK": 604_800_000_000,
}

TIMESTAMP_TRUNC_UNITS: frozenset[str] = frozenset(
    {"MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK"}
)


@functools.lru_cache(maxsize=4096)
def _normalize_bq_timestamp_str(raw: str) -> str | None:
    # BigQuery TIMESTAMP rejects >6 fractional digits and comma decimals; Python 3.11+ fromisoformat accepts both.
    if _INVALID_BQ_TS_FRAC_RE.search(raw):
        raise ValueError(f"Timestamp is not valid BigQuery microsecond format: {raw!r}")
    cleaned = _TZ_SUFFIX_RE.sub("+00:00", raw)
    if cleaned.endswith(("Z", "z")):
        cleaned = f"{cleaned[:-1]}+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat()


def normalize_bq_timestamp(value: object) -> str | None:
    """Normalize BigQuery timestamp strings to UTC ISO-8601 (`+00:00`) for exact string order."""
    if value is None:
        return None
    raw = str(value).strip()
    return _normalize_bq_timestamp_str(raw) if raw else None


def _sqlite_safe_cast_timestamp(value: object) -> str | None:
    """Mirror BigQuery `SAFE_CAST(x AS TIMESTAMP)` (invalid strings return NULL)."""
    try:
        return normalize_bq_timestamp(value)
    except ValueError:
        return None


def _format_json_scalar_float(value: float) -> str:
    if not math.isfinite(value):
        return str(value)
    if value == 0.0:
        return "0"
    sign = "-" if value < 0 else ""
    raw = repr(abs(value))
    if "e" in raw or "E" in raw:
        mant_s, exp_s = raw.lower().split("e", 1)
        exp_val = int(exp_s)
        digits = mant_s.replace(".", "")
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


def _json_scalar_to_str(val: object) -> str | None:
    if val is None or isinstance(val, (dict, list)):
        return None
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return _format_json_scalar_float(val)
    return str(val)


def _parse_json_path_tokens(path: str) -> list[str | int]:
    """Parse a BigQuery JSONPath selector into nested dict keys and list subscripts."""
    body = path[1:] if path.startswith("$") else path
    if not body:
        return []
    tokens: list[str | int] = []
    pos = 0
    for match in _JSON_PATH_TOKEN_RE.finditer(body):
        if match.start() != pos:
            return []
        pos = match.end()
        if match.group(5) is not None:
            tokens.append(int(match.group(5)))
        else:
            key = next(g for g in (*match.groups()[:4], match.group(6)) if g is not None)
            if match.group(1) is not None or match.group(3) is not None:
                key = key.replace('\\"', '"').replace("\\\\", "\\")
            elif match.group(2) is not None or match.group(4) is not None:
                key = key.replace("\\'", "'").replace("\\\\", "\\")
            tokens.append(key)
    return tokens if pos == len(body) else []


def _walk_json_tokens(data: object, tokens: list[str | int]) -> tuple[bool, object]:
    """Traverse parsed JSON strictly along nested tokens without flat dotted-key fallback."""
    cur: object = data
    for tok in tokens:
        if isinstance(tok, int):
            if isinstance(cur, list) and 0 <= tok < len(cur):
                cur = cur[tok]
            else:
                return False, None
        elif isinstance(cur, dict) and tok in cur:
            cur = cur[tok]
        else:
            return False, None
    return True, cur


@functools.lru_cache(maxsize=8192)
def _cached_json_value(raw_json: str, path: str) -> str | None:
    try:
        data = json.loads(raw_json)
    except json.JSONDecodeError:
        return None
    if path.strip() == "$":
        return _json_scalar_to_str(data)
    tokens = _parse_json_path_tokens(path)
    if not tokens:
        return None
    matched, cur = _walk_json_tokens(data, tokens)
    return _json_scalar_to_str(cur) if matched else None


def _sqlite_json_value(raw_json: str | None, path: str) -> str | None:
    if not raw_json or not isinstance(raw_json, str) or not isinstance(path, str):
        return None
    return _cached_json_value(raw_json, path)


@functools.lru_cache(maxsize=8192)
def _cached_load_struct(raw_json: str) -> object:
    try:
        return json.loads(raw_json)
    except json.JSONDecodeError:
        return None


def _coerce_struct_scalar(cur: object) -> SqliteValue:
    if cur is None:
        return None
    if isinstance(cur, bool):
        return 1 if cur else 0
    if isinstance(cur, (dict, list)):
        return json.dumps(cur, sort_keys=True)
    return cur if isinstance(cur, (str, int, float, bytes)) else str(cur)


def _sqlite_struct_field(raw_json: object, dotted_path: str) -> SqliteValue:
    """Extract a nested field from a JSON-encoded BigQuery STRUCT stored in SQLite."""
    if not isinstance(raw_json, str):
        return None
    cur: object = _cached_load_struct(raw_json)
    for part in dotted_path.split("."):
        if isinstance(cur, str) and cur[:1] == "{":
            cur = _cached_load_struct(cur)
        if not (isinstance(cur, dict) and part in cur):
            return None
        cur = cur[part]
    return _coerce_struct_scalar(cur)


def _sqlite_array_length(raw_json: object) -> int | None:
    if not isinstance(raw_json, str):
        return None
    try:
        parsed = json.loads(raw_json)
    except json.JSONDecodeError:
        return None
    return len(parsed) if isinstance(parsed, list) else None


@functools.lru_cache(maxsize=512)
def _compiled_regex(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern)


@functools.lru_cache(maxsize=4096)
def _cached_regexp_replace(value: str, pattern: str, replacement: str) -> str:
    py_repl = _UNESCAPED_BACKREF0_RE.sub(r"\1\\g<0>", replacement)
    return _compiled_regex(pattern).sub(py_repl, value)


def _sqlite_regexp_replace(value: object, pattern: object, replacement: object) -> str | None:
    if value is None or pattern is None or replacement is None:
        return None
    return _cached_regexp_replace(str(value), str(pattern), str(replacement))


def _parse_utc_dt(ts: str) -> datetime:
    norm = normalize_bq_timestamp(ts)
    if norm is None:
        raise ValueError(f"Empty timestamp: {ts!r}")
    return datetime.fromisoformat(norm)


def _sqlite_timestamp_diff(later: str | None, earlier: str | None, unit: str) -> int | None:
    if later is None or earlier is None:
        return None
    unit_key = unit.upper()
    divisor_us = TIMESTAMP_UNIT_TO_US.get(unit_key)
    if divisor_us is None:
        raise ValueError(f"Unsupported TIMESTAMP_DIFF unit: {unit!r}")
    delta = _parse_utc_dt(later) - _parse_utc_dt(earlier)
    total_us = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    if total_us < 0:
        return -(abs(total_us) // divisor_us)
    return total_us // divisor_us


def _sqlite_timestamp_diff_ms(later: str | None, earlier: str | None) -> float | None:
    if later is None or earlier is None:
        return None
    return (_parse_utc_dt(later) - _parse_utc_dt(earlier)).total_seconds() * 1000.0


def _sqlite_format_timestamp(fmt: str, ts: str | None) -> str | None:
    if ts is None:
        return None
    dt = _parse_utc_dt(ts)
    py_fmt = fmt.replace("%E6S", f"%S.{dt.microsecond:06d}").replace(
        "%E3S", f"%S.{dt.microsecond // 1000:03d}"
    )
    return dt.strftime(py_fmt)


def _sqlite_timestamp_trunc(ts: str | None, unit: str) -> str | None:
    if ts is None:
        return None
    dt = _parse_utc_dt(ts)
    unit_key = unit.upper()
    if unit_key == "MICROSECOND":
        out = dt
    elif unit_key == "MILLISECOND":
        out = dt.replace(microsecond=(dt.microsecond // 1000) * 1000)
    elif unit_key == "SECOND":
        out = dt.replace(microsecond=0)
    elif unit_key == "MINUTE":
        out = dt.replace(second=0, microsecond=0)
    elif unit_key == "HOUR":
        out = dt.replace(minute=0, second=0, microsecond=0)
    elif unit_key == "DAY":
        out = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    elif unit_key == "WEEK":
        days_since_sunday = (dt.weekday() + 1) % 7
        out = (dt - timedelta(days=days_since_sunday)).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
    else:
        raise ValueError(f"Unsupported TIMESTAMP_TRUNC unit: {unit!r}")
    return out.isoformat()


def _sqlite_timestamp_trunc_hour(ts: str | None) -> str | None:
    return _sqlite_timestamp_trunc(ts, "HOUR")


def _sqlite_timestamp_sub_us(ts: str | None, us: float | int | None) -> str | None:
    if ts is None or us is None:
        return None
    return (_parse_utc_dt(ts) - timedelta(microseconds=int(float(us)))).isoformat()


def _sqlite_timestamp_add_us(ts: str | None, us: float | int | None) -> str | None:
    if ts is None or us is None:
        return None
    return (_parse_utc_dt(ts) + timedelta(microseconds=int(float(us)))).isoformat()


def _sqlite_timestamp_sub_ms(ts: str | None, ms: float | int | None) -> str | None:
    if ts is None or ms is None:
        return None
    return (_parse_utc_dt(ts) - timedelta(milliseconds=int(float(ms)))).isoformat()


def _sqlite_timestamp_add_ms(ts: str | None, ms: float | int | None) -> str | None:
    if ts is None or ms is None:
        return None
    return (_parse_utc_dt(ts) + timedelta(milliseconds=int(float(ms)))).isoformat()


def _sqlite_unix_seconds(ts: str | None) -> int | None:
    if ts is None:
        return None
    return int(_parse_utc_dt(ts).timestamp())


def _sqlite_timestamp_seconds(sec: int | float | None) -> str | None:
    if sec is None:
        return None
    return datetime.fromtimestamp(int(sec), tz=UTC).isoformat()


def _sqlite_generate_timestamp_array(
    start_ts: str | None, end_ts: str | None, step_us: int | float | None
) -> str | None:
    if start_ts is None or end_ts is None or step_us is None:
        return None
    step_i = int(step_us)
    if step_i == 0:
        raise ValueError("GENERATE_TIMESTAMP_ARRAY step must be non-zero")
    cur, end = _parse_utc_dt(start_ts), _parse_utc_dt(end_ts)
    delta, out = timedelta(microseconds=step_i), []
    while cur <= end if step_i > 0 else cur >= end:
        out.append(cur.isoformat())
        cur += delta
    return json.dumps(out)


_EXTRACT_PART_HANDLERS: dict[str, object] = {
    "YEAR": lambda dt: dt.year,
    "ISOYEAR": lambda dt: dt.isocalendar().year,
    "QUARTER": lambda dt: (dt.month - 1) // 3 + 1,
    "MONTH": lambda dt: dt.month,
    "ISOWEEK": lambda dt: dt.isocalendar().week,
    "WEEK": lambda dt: int(dt.strftime("%U")),
    "DAY": lambda dt: dt.day,
    "DAYOFWEEK": lambda dt: ((dt.weekday() + 1) % 7) + 1,
    "DAYOFYEAR": lambda dt: dt.timetuple().tm_yday,
    "HOUR": lambda dt: dt.hour,
    "MINUTE": lambda dt: dt.minute,
    "SECOND": lambda dt: dt.second,
    "MILLISECOND": lambda dt: dt.microsecond // 1000,
    "MICROSECOND": lambda dt: dt.microsecond,
    "DATE": lambda dt: dt.strftime("%Y-%m-%d"),
    "TIME": lambda dt: dt.strftime("%H:%M:%S.%f") if dt.microsecond else dt.strftime("%H:%M:%S"),
}


def _sqlite_extract(part: str, value: object) -> SqliteValue:
    if value is None:
        return None
    dt = _parse_utc_dt(str(value))
    fn = _EXTRACT_PART_HANDLERS.get(part.upper())
    if fn is None or not callable(fn):
        raise ValueError(f"Unsupported EXTRACT part: {part!r}")
    out = fn(dt)
    return out if isinstance(out, (int, str)) else str(out)


def _sqlite_int_div(num: int | float | None, den: int | float | None) -> int | None:
    if num is None or den is None or den == 0:
        return None
    n_i, d_i = int(num), int(den)
    q = abs(n_i) // abs(d_i)
    return -q if (n_i < 0) ^ (d_i < 0) else q


def _sqlite_mod(num: int | float | None, den: int | float | None) -> int | None:
    if num is None or den is None or den == 0:
        return None
    n_i, d_i = int(num), int(den)
    rem = abs(n_i) % abs(d_i)
    return -rem if n_i < 0 and rem != 0 else rem


def _sqlite_regexp_contains(value: object, pattern: object) -> int | None:
    if value is None or pattern is None:
        return None
    return 1 if _compiled_regex(str(pattern)).search(str(value)) is not None else 0


def _sqlite_regexp_extract(value: object, pattern: object) -> str | None:
    if value is None or pattern is None:
        return None
    m = _compiled_regex(str(pattern)).search(str(value))
    if m is None:
        return None
    return m.group(1) if m.lastindex else m.group(0)


def _sqlite_starts_with(value: object, prefix: object) -> int | None:
    if value is None or prefix is None:
        return None
    return 1 if str(value).startswith(str(prefix)) else 0


def _sqlite_safe_cast_bool(value: object) -> int | None:
    """Mirror BigQuery `SAFE_CAST(x AS BOOL)` (case-insensitive exact 'true'/'false', no trim)."""
    if value is None:
        return None
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, int):
        return 0 if value == 0 else 1
    if isinstance(value, str):
        lowered = value.lower()
        if lowered == "true":
            return 1
        if lowered == "false":
            return 0
    return None


def _sqlite_cast_bool(value: object) -> int | None:
    if value is None:
        return None
    parsed = _sqlite_safe_cast_bool(value)
    if parsed is None:
        raise ValueError(f"Invalid BOOL literal: {value!r}")
    return parsed


def _sqlite_safe_cast_float64(value: object) -> float | None:
    """Mirror BigQuery `SAFE_CAST(x AS FLOAT64)` (invalid strings return NULL, never 0.0)."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        parsed = float(value)
        return parsed if math.isfinite(parsed) else None
    text = str(value).strip()
    if "_" in text:
        return None
    try:
        parsed = float(text)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _round_half_away_from_zero(value: float) -> int:
    return math.floor(value + 0.5) if value >= 0 else math.ceil(value - 0.5)


def _sqlite_safe_cast_int64(value: object) -> int | None:
    """Mirror BigQuery `SAFE_CAST(x AS INT64)` (half-away-from-zero floats, no underscores)."""
    parsed: int | None = None
    if isinstance(value, bool):
        parsed = 1 if value else 0
    elif isinstance(value, int):
        parsed = value
    elif isinstance(value, float):
        parsed = _round_half_away_from_zero(value) if math.isfinite(value) else None
    elif value is not None:
        text = str(value).strip()
        if _INT_STR_RE.fullmatch(text):
            parsed = int(text, 10)
        elif _HEX_STR_RE.fullmatch(text):
            parsed = int(text, 16)
    return parsed


def _sqlite_cast_int64(value: object) -> int | None:
    if value is None:
        return None
    parsed = _sqlite_safe_cast_int64(value)
    if parsed is None:
        raise ValueError(f"Invalid INT64 value: {value!r}")
    return parsed


def _sqlite_farm_fingerprint(value: object) -> int | None:
    """Deterministic 64-bit signed SHA-256 stand-in for BigQuery `FARM_FINGERPRINT`."""
    if value is None:
        return None
    digest = hashlib.sha256(str(value).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=True)


def _sqlite_date_sub_days(date_str: str | None, days: int | float | None) -> str | None:
    if date_str is None or days is None:
        return None
    dt = datetime.fromisoformat(str(date_str)[:10])
    return (dt - timedelta(days=int(days))).strftime("%Y-%m-%d")


def _sqlite_date_add_days(date_str: str | None, days: int | float | None) -> str | None:
    if date_str is None or days is None:
        return None
    dt = datetime.fromisoformat(str(date_str)[:10])
    return (dt + timedelta(days=int(days))).strftime("%Y-%m-%d")


def _sqlite_format_date(fmt: str, date_str: str | None) -> str | None:
    if date_str is None:
        return None
    dt = datetime.fromisoformat(str(date_str)[:10])
    return dt.strftime(fmt)


def _sqlite_json_set(raw_doc: str | None, *args: object) -> str:
    doc: dict[str, object]
    try:
        parsed = json.loads(raw_doc) if raw_doc else {}
        doc = parsed if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        doc = {}
    for idx in range(0, len(args) - 1, 2):
        path = str(args[idx])
        val = args[idx + 1]
        if val is None:
            continue
        key = path.removeprefix("$.").strip('"')
        doc[key] = val
    return json.dumps(doc, sort_keys=True)


def _sqlite_to_json_scalar(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return json.dumps(value)
    return json.dumps(str(value), ensure_ascii=False)


def _sqlite_sqrt(value: object) -> float | None:
    return None if value is None else math.sqrt(float(str(value)))


def _sqlite_log10(value: object) -> float | None:
    return None if value is None else math.log10(float(str(value)))


def _sqlite_pow(base: object, exponent: object) -> float | None:
    if base is None or exponent is None:
        return None
    return math.pow(float(str(base)), float(str(exponent)))


def _sqlite_ceil(value: object) -> int | None:
    return None if value is None else math.ceil(float(str(value)))


def _sqlite_trim1(v: object) -> str | None:
    return None if v is None else str(v).strip()


def _sqlite_trim2(v: object, c: object) -> str | None:
    return None if v is None or c is None else str(v).strip(str(c))


def _sqlite_ltrim1(v: object) -> str | None:
    return None if v is None else str(v).lstrip()


def _sqlite_ltrim2(v: object, c: object) -> str | None:
    return None if v is None or c is None else str(v).lstrip(str(c))


def _sqlite_rtrim1(v: object) -> str | None:
    return None if v is None else str(v).rstrip()


def _sqlite_rtrim2(v: object, c: object) -> str | None:
    return None if v is None or c is None else str(v).rstrip(str(c))


def _sqlite_lower(v: object) -> str | None:
    return None if v is None else str(v).lower()


def _sqlite_upper(v: object) -> str | None:
    return None if v is None else str(v).upper()


def _sqlite_date_str(ts: object) -> str | None:
    return str(ts)[:10] if ts is not None else None


def _sqlite_to_json_raw(v: object) -> str:
    return "null" if v is None else str(v)


def _sqlite_generate_uuid() -> str:
    return str(uuid.uuid4())


_STATIC_SCALAR_UDFS: tuple[tuple[str, int, Callable[..., SqliteValue]], ...] = (
    ("JSON_VALUE", 2, _sqlite_json_value),
    ("BQ_JSON_VALUE", 2, _sqlite_json_value),
    ("BQ_STRUCT_FIELD", 2, _sqlite_struct_field),
    ("BQ_ARRAY_LENGTH", 1, _sqlite_array_length),
    ("BQ_TIMESTAMP", 1, normalize_bq_timestamp),
    ("BQ_SAFE_CAST_TIMESTAMP", 1, _sqlite_safe_cast_timestamp),
    ("REGEXP_REPLACE", 3, _sqlite_regexp_replace),
    ("BQ_REGEXP_CONTAINS", 2, _sqlite_regexp_contains),
    ("BQ_REGEXP_EXTRACT", 2, _sqlite_regexp_extract),
    ("BQ_STARTS_WITH", 2, _sqlite_starts_with),
    ("BQ_JSON_SET", -1, _sqlite_json_set),
    ("BQ_CAST_BOOL", 1, _sqlite_cast_bool),
    ("BQ_SAFE_CAST_BOOL", 1, _sqlite_safe_cast_bool),
    ("BQ_SAFE_CAST_FLOAT64", 1, _sqlite_safe_cast_float64),
    ("BQ_CAST_INT64", 1, _sqlite_cast_int64),
    ("BQ_SAFE_CAST_INT64", 1, _sqlite_safe_cast_int64),
    ("BQ_FARM_FINGERPRINT", 1, _sqlite_farm_fingerprint),
    ("BQ_MOD", 2, _sqlite_mod),
    ("BQ_DATE_SUB_DAYS", 2, _sqlite_date_sub_days),
    ("BQ_DATE_ADD_DAYS", 2, _sqlite_date_add_days),
    ("BQ_FORMAT_DATE", 2, _sqlite_format_date),
    ("BQ_EXTRACT", 2, _sqlite_extract),
    ("BQ_GENERATE_UUID", 0, _sqlite_generate_uuid),
    ("GENERATE_UUID", 0, _sqlite_generate_uuid),
    ("SQRT", 1, _sqlite_sqrt),
    ("BQ_LOG10", 1, _sqlite_log10),
    ("POW", 2, _sqlite_pow),
    ("POWER", 2, _sqlite_pow),
    ("CEIL", 1, _sqlite_ceil),
    ("TRIM", 1, _sqlite_trim1),
    ("TRIM", 2, _sqlite_trim2),
    ("LTRIM", 1, _sqlite_ltrim1),
    ("LTRIM", 2, _sqlite_ltrim2),
    ("RTRIM", 1, _sqlite_rtrim1),
    ("RTRIM", 2, _sqlite_rtrim2),
    ("LOWER", 1, _sqlite_lower),
    ("UPPER", 1, _sqlite_upper),
    ("TIMESTAMP_DIFF_MS", 2, _sqlite_timestamp_diff_ms),
    ("BQ_TIMESTAMP_DIFF", 3, _sqlite_timestamp_diff),
    ("BQ_TIMESTAMP_SUB_MS", 2, _sqlite_timestamp_sub_ms),
    ("BQ_TIMESTAMP_ADD_MS", 2, _sqlite_timestamp_add_ms),
    ("BQ_TIMESTAMP_SUB_US", 2, _sqlite_timestamp_sub_us),
    ("BQ_TIMESTAMP_ADD_US", 2, _sqlite_timestamp_add_us),
    ("BQ_UNIX_SECONDS", 1, _sqlite_unix_seconds),
    ("BQ_TIMESTAMP_SECONDS", 1, _sqlite_timestamp_seconds),
    ("BQ_GENERATE_TIMESTAMP_ARRAY", 3, _sqlite_generate_timestamp_array),
    ("BQ_INT_DIV", 2, _sqlite_int_div),
    ("FORMAT_TIMESTAMP", 2, _sqlite_format_timestamp),
    ("BQ_TIMESTAMP_TRUNC", 2, _sqlite_timestamp_trunc),
    ("BQ_TIMESTAMP_TRUNC_HOUR", 1, _sqlite_timestamp_trunc_hour),
    ("BQ_DATE", 1, _sqlite_date_str),
    ("JSON_FORMAT", 1, _sqlite_to_json_scalar),
    ("TO_JSON_STRING", 1, _sqlite_to_json_scalar),
    ("BQ_TO_JSON_RAW", 1, _sqlite_to_json_raw),
    ("BQ_TO_JSON_SCALAR", 1, _sqlite_to_json_scalar),
)

# Registered functions (this table, `silver_udfs`, the aggregates and the clock in
# `new_sqlite_bq_conn`) with no known difference from the BigQuery construct they stand for. That is
# a reading of each implementation, not a run against BigQuery. A function with a known difference
# belongs in `transpiler.OFFLINE_APPROXIMATIONS` instead; a test fails for one that is in neither.
# `LIKE` is listed because `PRAGMA case_sensitive_like` re-registers it, to match BigQuery.
EXACT_SQLITE_FUNCTIONS: frozenset[str] = frozenset(
    {
        "BQ_ARRAY_AT",
        "BQ_ARRAY_LENGTH",
        "BQ_BYTE_LENGTH",
        "BQ_CAST_BOOL",
        "BQ_CAST_INT64",
        "BQ_DATE",
        "BQ_DATE_ADD_DAYS",
        "BQ_DATE_SUB_DAYS",
        "BQ_EXTRACT",
        "BQ_GENERATE_TIMESTAMP_ARRAY",
        "BQ_GENERATE_UUID",
        "BQ_GREATEST",
        "BQ_JSON_ARRAY",
        "BQ_JSON_ARRAY_CONTAINS",
        "BQ_JSON_ENSURE_ARRAY",
        "BQ_JSON_OBJECT_MERGE",
        "BQ_JSON_STRIP_NULLS",
        "BQ_JSON_VALUE",
        "BQ_LEAST",
        "BQ_LOG10",
        "BQ_SAFE_CAST_BOOL",
        "BQ_SAFE_CAST_INT64",
        "BQ_SHA256_HEX",
        "BQ_STARTS_WITH",
        "BQ_STRING_AGG",
        "BQ_STRUCT_FIELD",
        "BQ_STRUCT_OBJECT",
        "BQ_TIMESTAMP_ADD_MS",
        "BQ_TIMESTAMP_ADD_US",
        "BQ_TIMESTAMP_DIFF",
        "BQ_TIMESTAMP_SECONDS",
        "BQ_TIMESTAMP_SUB_MS",
        "BQ_TIMESTAMP_SUB_US",
        "BQ_TIMESTAMP_TRUNC",
        "BQ_TIMESTAMP_TRUNC_HOUR",
        "BQ_TO_JSON_RAW",
        "BYTE_LENGTH",
        "GENERATE_UUID",
        "JSON_STRIP_NULLS",
        "JSON_VALUE",
        "LIKE",
        "LOWER",
        "LPAD",
        "LTRIM",
        "POW",
        "POWER",
        "RPAD",
        "RTRIM",
        "SQRT",
        "TRIM",
        "UPPER",
    }
)


def new_sqlite_bq_conn(
    current_date_utc: str = "2026-11-21",
    current_timestamp_utc: str | None = None,
    session_user: str = "runner@example.invalid",
) -> sqlite3.Connection:
    """Create an in-memory SQLite connection registered with BigQuery-compatible UDFs."""
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA case_sensitive_like = ON")
    ts_now = normalize_bq_timestamp(current_timestamp_utc or f"{current_date_utc}T12:00:00+00:00")
    for fn_name, arity, fn in _STATIC_SCALAR_UDFS:
        conn.create_function(fn_name, arity, fn)
    for fn_name, val in (
        ("BQ_CURRENT_DATE", current_date_utc),
        ("BQ_CURRENT_TIMESTAMP", ts_now),
        ("BQ_SESSION_USER", session_user),
        ("SESSION_USER", session_user),
    ):
        conn.create_function(fn_name, 0, lambda v=val: v)
    # typeshed's sqlite3._AggregateProtocol models only 1-arg step(); these aggregates take variadic args.
    conn.create_aggregate("BQ_APPROX_QUANTILE", 3, SQLiteQuantileAgg)  # type: ignore[arg-type]
    conn.create_aggregate("BQ_ARRAY_AT", -1, SQLiteArrayAtAgg)  # type: ignore[arg-type]
    conn.create_aggregate("BQ_STRING_AGG", -1, SQLiteStringAgg)  # type: ignore[arg-type]
    register_silver_sqlite_udfs(
        conn,
        parse_tokens=_parse_json_path_tokens,
        walk_tokens=_walk_json_tokens,
    )
    return conn
