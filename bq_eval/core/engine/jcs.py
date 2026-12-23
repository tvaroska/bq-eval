"""RFC 8785 (JCS) JSON Canonicalization Scheme with 65,532-byte and 64-depth guards (`ADR-041`)."""

from __future__ import annotations

import hashlib
import json
import math

MAX_JCS_INPUT_BYTES = 65_532
MAX_JCS_DEPTH = 64


def _has_lone_surrogate(text: str) -> bool:
    """Return True when `text` contains an unpaired UTF-16 surrogate code point."""
    return any(0xD800 <= ord(ch) <= 0xDFFF for ch in text)


def _format_es6_number(value: int | float) -> str | None:
    """Format an integer or IEEE-754 float per ECMAScript / RFC 8785 Section 3.2.2.3."""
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
    """Canonicalize a parsed Python JSON value under RFC 8785."""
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


def jcs_canonicalize_json(raw_json: str) -> str | None:
    """Parse and canonicalize a UTF-8 JSON string within the 65,532-byte BigQuery guard."""
    try:
        if _has_lone_surrogate(raw_json) or len(raw_json.encode("utf-8")) > MAX_JCS_INPUT_BYTES:
            return None
        canon = _jcs_canonicalize_obj(json.loads(raw_json))
        if canon is None or len(canon.encode("utf-8")) > MAX_JCS_INPUT_BYTES:
            return None
        return canon
    except (TypeError, ValueError, OverflowError, UnicodeEncodeError):
        return None


def jcs_tool_args_canonicalize(tool_name: str, arguments: object) -> str | None:
    """Canonicalize `{\"tool_name\": ..., \"args\": ...}` under RFC 8785 (`ADR-041`)."""
    try:
        if _has_lone_surrogate(tool_name):
            return None
        parsed_args: object = arguments
        if isinstance(arguments, str):
            if (
                _has_lone_surrogate(arguments)
                or len(arguments.encode("utf-8")) > MAX_JCS_INPUT_BYTES
            ):
                return None
            parsed_args = json.loads(arguments)
        canon = _jcs_canonicalize_obj({"tool_name": tool_name, "args": parsed_args})
        if canon is None or len(canon.encode("utf-8")) > MAX_JCS_INPUT_BYTES:
            return None
        return canon
    except (TypeError, ValueError, OverflowError, UnicodeEncodeError):
        return None


def jcs_tool_args_sha256(tool_name: str, arguments: object) -> str | None:
    """Return lowercase SHA-256 hex digest of canonicalized `{\"tool_name\": ..., \"args\": ...}`."""
    canon = jcs_tool_args_canonicalize(tool_name, arguments)
    if canon is None:
        return None
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()
