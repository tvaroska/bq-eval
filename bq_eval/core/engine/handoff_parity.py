"""Shared hub-versus-region view parity comparison and sanitized error classification.

Used by both the region-to-hub live proof driver and offline parity tests so pairing,
normalization, and column-multiset diffing live in one place.
"""

from __future__ import annotations

import collections
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

VIEW_CREATE_RE = re.compile(
    r"(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+`?([a-zA-Z0-9_.-]+)`?\s+AS\b"
)

PARITY_SKIP_COLUMNS: frozenset[str] = frozenset(
    {
        "staged_at",
        "transferred_at",
        "window_from_time",
        "window_to_time",
        "batch_id",
        "last_staged_at",
        "last_transferred_at",
    }
)

ParityStatus = Literal["equal", "different", "not_comparable", "plan_error"]


@dataclass(frozen=True)
class ViewParityRecord:
    """Comparison outcome for one `gold-hub` view against the region's view."""

    view_name: str
    status: ParityStatus
    hub_rows: int | None
    region_rows: int | None
    diff_columns: tuple[str, ...] = ()
    only_hub_columns: tuple[str, ...] = ()
    only_region_columns: tuple[str, ...] = ()
    reason: str = ""
    error_class: str | None = None

    def to_dict(self) -> dict[str, object]:
        """Serialize into a JSON-ready air-gapped dictionary."""
        return {
            "view_name": self.view_name,
            "status": self.status,
            "hub_rows": self.hub_rows,
            "region_rows": self.region_rows,
            "diff_columns": list(self.diff_columns),
            "only_hub_columns": list(self.only_hub_columns),
            "only_region_columns": list(self.only_region_columns),
            "reason": self.reason,
            "error_class": self.error_class,
        }


def extract_view_names(stmts: Sequence[tuple[str, str]]) -> list[str]:
    """Return unqualified view names created by rendered bootstrap `(label, sql)` pairs in order."""
    names: list[str] = []
    for _, stmt in stmts:
        match = VIEW_CREATE_RE.match(stmt.strip())
        if match is not None:
            names.append(match.group(1).rsplit(".", 1)[-1])
    return names


def _normalize_parity_value(value: object) -> str:
    """Normalize a cell value across BigQuery JSON strings and SQLite scalars for multiset comparison."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, (int, float)):
        return f"{float(value):.9g}"
    text = str(value)
    if text.lower() in {"true", "false"}:
        return "1" if text.lower() == "true" else "0"
    try:
        return f"{float(text):.9g}"
    except ValueError:
        return text


def _column_multisets(
    rows: Sequence[Mapping[str, object]],
    columns: Sequence[str],
) -> dict[str, collections.Counter[str]]:
    """Build per-column normalized value multisets over `rows`."""
    return {
        col: collections.Counter(_normalize_parity_value(dict(row).get(col)) for row in rows)
        for col in columns
    }


@dataclass(frozen=True)
class ViewQueryData:
    """Column names and row dicts returned by querying one view."""

    columns: Sequence[str]
    rows: Sequence[Mapping[str, object]]


_ERROR_CLASS_RULES: tuple[tuple[tuple[str, ...], str], ...] = (
    (("access denied", "permission_denied", "permission denied", "403"), "AccessDenied"),
    (("not found", "404", "no such table", "does not exist"), "NotFound"),
    (("resources exceeded", "query plan", "too complex", "depth"), "PlanError"),
    (("syntax error", "unrecognized name", "invalid query", "400"), "InvalidQuery"),
    (("timeout", "deadline exceeded", "504"), "Timeout"),
)


def classify_error_class(error: BaseException | str) -> str:
    """Map an exception or CLI error message to a short, air-gapped error class name."""
    lower = str(error).lower()
    for tokens, label in _ERROR_CLASS_RULES:
        if any(tok in lower for tok in tokens):
            return label
    return type(error).__name__ if isinstance(error, BaseException) else "CliError"


def compare_hub_and_region_view(
    view_name: str,
    *,
    source_region: str,
    hub: ViewQueryData,
    region: ViewQueryData,
) -> ViewParityRecord:
    """Compare one `gold-hub` view (filtered to `source_region`) with the region's own view.

    Returns a `ViewParityRecord` marking `equal`, `different` (naming differing columns),
    or `not_comparable` when the two views share no non-metadata columns.
    """
    filtered_hub = [
        row
        for row in hub.rows
        if "source_region" not in hub.columns
        or str(dict(row).get("source_region")) == source_region
    ]
    common = [
        col for col in hub.columns if col in region.columns and col not in PARITY_SKIP_COLUMNS
    ]
    only_hub = tuple(col for col in hub.columns if col not in region.columns)
    only_region = tuple(col for col in region.columns if col not in hub.columns)
    if not hub.columns and not region.columns and not filtered_hub and not region.rows:
        return ViewParityRecord(
            view_name=view_name,
            status="equal",
            hub_rows=0,
            region_rows=0,
            reason="both_empty",
        )
    if (not hub.columns or not region.columns) and len(filtered_hub) != len(region.rows):
        return ViewParityRecord(
            view_name=view_name,
            status="different",
            hub_rows=len(filtered_hub),
            region_rows=len(region.rows),
            only_hub_columns=only_hub,
            only_region_columns=only_region,
            reason="row_count_mismatch",
        )
    if not common:
        return ViewParityRecord(
            view_name=view_name,
            status="not_comparable",
            hub_rows=len(filtered_hub),
            region_rows=len(region.rows),
            only_hub_columns=only_hub,
            only_region_columns=only_region,
            reason="no_common_comparable_columns",
        )
    hub_ms = _column_multisets(filtered_hub, common)
    reg_ms = _column_multisets(region.rows, common)
    diff_cols = tuple(col for col in common if hub_ms[col] != reg_ms[col])
    if not diff_cols and len(filtered_hub) == len(region.rows):
        return ViewParityRecord(
            view_name=view_name,
            status="equal",
            hub_rows=len(filtered_hub),
            region_rows=len(region.rows),
            only_hub_columns=only_hub,
            only_region_columns=only_region,
        )
    reason = "row_count_mismatch" if not diff_cols else "column_value_mismatch"
    return ViewParityRecord(
        view_name=view_name,
        status="different",
        hub_rows=len(filtered_hub),
        region_rows=len(region.rows),
        diff_columns=diff_cols,
        only_hub_columns=only_hub,
        only_region_columns=only_region,
        reason=reason,
    )
