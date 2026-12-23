"""SQLite aggregate UDFs and typed ORDER BY comparators for BigQuery offline execution."""

from __future__ import annotations

import functools
import json
import math
from collections.abc import Sequence

SqliteValue = str | int | float | bytes | None


def _compact_json(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


def _json_array_agg_elem(raw: object) -> object:
    if raw is None:
        return None
    if isinstance(raw, str) and raw[:1] in "{[":
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw
    return raw


@functools.total_ordering
class _DescOrderVal:
    __slots__ = ("val",)

    def __init__(self, val: int | float | str) -> None:
        self.val = val

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _DescOrderVal) and self.val == other.val

    def __lt__(self, other: object) -> bool:
        if not isinstance(other, _DescOrderVal):
            return NotImplemented
        if isinstance(self.val, str) and isinstance(other.val, str):
            return self.val > other.val
        if isinstance(self.val, (int, float)) and isinstance(other.val, (int, float)):
            return self.val > other.val
        return str(self.val) > str(other.val)


def _typed_order_key(
    keys: Sequence[object],
    dirs: Sequence[bool],
) -> tuple[tuple[int, object], ...]:
    """Build BigQuery-compatible typed per-key sort tuple (`NULLS FIRST` ASC, `NULLS LAST` DESC)."""
    cells: list[tuple[int, object]] = []
    for raw, desc in zip(keys, dirs, strict=True):
        if raw is None:
            cells.append((3 if desc else 0, 0))
        elif isinstance(raw, bool):
            ival = 1 if raw else 0
            cells.append((1, _DescOrderVal(ival) if desc else ival))
        elif isinstance(raw, (int, float)):
            fval = float(raw)
            cells.append((1, _DescOrderVal(fval) if desc else fval))
        else:
            sval = str(raw)
            cells.append((2, _DescOrderVal(sval) if desc else sval))
    return tuple(cells)


class SQLiteQuantileAgg:
    """Exact BigQuery `APPROX_QUANTILES(val, buckets)[OFFSET(offset)]` aggregate for SQLite."""

    def __init__(self) -> None:
        self.values: list[float] = []
        self.buckets = 100
        self.offset = 95

    def step(self, *args: object) -> None:
        value, buckets, offset = args
        if isinstance(value, (int, float)):
            self.values.append(float(value))
        elif value is not None:
            self.values.append(float(str(value)))
        self.buckets = int(str(buckets)) if buckets is not None else 100
        self.offset = int(str(offset)) if offset is not None else 95

    def finalize(self) -> float | None:
        if not self.values:
            return None
        ordered = sorted(self.values)
        n = len(ordered)
        idx = min(n - 1, max(0, math.ceil((self.offset / self.buckets) * n) - 1))
        return ordered[idx]


class SQLiteArrayAtAgg:
    """SQLite aggregate for `ARRAY_AGG(val [IGNORE NULLS] ORDER BY k_i [ASC|DESC])[SAFE_OFFSET(n)]`."""

    def __init__(self) -> None:
        self.items: list[tuple[tuple[tuple[int, object], ...], int, SqliteValue]] = []
        self.offset = 0
        self.is_safe = True

    def step(self, *args: object) -> None:
        val, ignore_nulls, offset, is_safe, *key_dir_args = args
        self.offset = int(str(offset))
        self.is_safe = bool(is_safe)
        if ignore_nulls and val is None:
            return
        keys = key_dir_args[0::2]
        dirs = [bool(d) for d in key_dir_args[1::2]]
        typed_val: SqliteValue = (
            val if isinstance(val, (str, int, float, bytes)) or val is None else str(val)
        )
        self.items.append((_typed_order_key(keys, dirs), len(self.items), typed_val))

    def finalize(self) -> SqliteValue:
        # In BigQuery, ARRAY_AGG with zero retained elements returns NULL, and NULL[OFFSET(n)] is NULL.
        if not self.items:
            return None
        self.items.sort(key=lambda item: (item[0], item[1]))
        if 0 <= self.offset < len(self.items):
            return self.items[self.offset][2]
        if self.is_safe:
            return None
        raise IndexError(f"ARRAY_AGG OFFSET({self.offset}) out of bounds (len={len(self.items)})")


class SQLiteStringAgg:
    """SQLite aggregate for `STRING_AGG(val, sep ORDER BY k_i [ASC|DESC])`."""

    def __init__(self) -> None:
        self.items: list[tuple[tuple[tuple[int, object], ...], int, str]] = []
        self.sep = ","

    def step(self, *args: object) -> None:
        val, sep, *key_dir_args = args
        self.sep = str(sep)
        if val is None:
            return
        keys = key_dir_args[0::2]
        dirs = [bool(d) for d in key_dir_args[1::2]]
        self.items.append((_typed_order_key(keys, dirs), len(self.items), str(val)))

    def finalize(self) -> str | None:
        if not self.items:
            return None
        self.items.sort(key=lambda item: (item[0], item[1]))
        return self.sep.join(item[2] for item in self.items)


class SQLiteJsonArrayAgg:
    """SQLite aggregate emitting a JSON array ordered by typed `(k_i, desc_i)` pairs."""

    def __init__(self) -> None:
        self.items: list[tuple[tuple[tuple[int, object], ...], int, object]] = []
        self.distinct = False

    def step(self, *args: object) -> None:
        val, distinct_flag, *key_dir_args = args
        if val is None:
            return
        self.distinct = bool(distinct_flag)
        keys = key_dir_args[0::2]
        dirs = [bool(d) for d in key_dir_args[1::2]]
        self.items.append(
            (
                _typed_order_key(keys, dirs),
                len(self.items),
                _json_array_agg_elem(val),
            )
        )

    def finalize(self) -> str | None:
        if not self.items:
            return None
        self.items.sort(key=lambda item: (item[0], item[1]))
        vals: list[object] = []
        seen: set[str] = set()
        for _, _, elem in self.items:
            if self.distinct:
                sig = _compact_json(elem)
                if sig in seen:
                    continue
                seen.add(sig)
            vals.append(elem)
        return _compact_json(vals)
