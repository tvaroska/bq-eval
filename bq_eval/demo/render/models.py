"""Typed presentation models and numeric formatters for the GM3 Light Workbench."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict

from bq_eval.core.contract.results import SQLTraceEvalSummary

BadgeTone = Literal["info", "ok", "warn", "err"]


class BadgeView(BaseModel):
    """Semantic status pill rendered in headers and table cells."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    label: str
    tone: BadgeTone = "info"


class CellView(BaseModel):
    """Typed table cell supporting monospace code, numeric alignment, or status badges."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    text: str
    align_right: bool = False
    code: bool = False
    strong: bool = False
    badge_tone: BadgeTone | None = None


class ColumnHeaderView(BaseModel):
    """Typed table column header."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    label: str
    align_right: bool = False


class TableView(BaseModel):
    """Typed data table rendered inside a GM3 card."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    columns: tuple[ColumnHeaderView, ...]
    rows: tuple[tuple[CellView, ...], ...]


class BannerView(BaseModel):
    """Callout banner displayed below a card's table."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    text: str
    tone: BadgeTone = "info"


class CardView(BaseModel):
    """Section card containing a heading, subtitle, optional table, and optional banner."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    title: str
    subtitle: str
    table: TableView | None = None
    banner: BannerView | None = None


class KpiCardView(BaseModel):
    """Top-row headline KPI card."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    label: str
    value: str
    caption: str
    badge: BadgeView | None = None


class TabView(BaseModel):
    """Single workbench tab panel."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    panel_id: str
    label: str
    cards: tuple[CardView, ...]


class PageView(BaseModel):
    """Complete view model for the 4-tab GM3 Light BQ Eval & FinOps Workbench."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    page_title: str
    brand_heading: str
    brand_subtitle: str
    active_corpus_id: str
    corpus_choices: tuple[tuple[str, str], ...]
    header_badges: tuple[BadgeView, ...]
    kpi_cards: tuple[KpiCardView, ...]
    tabs: tuple[TabView, ...]
    live_api: bool = False


def format_raw_judge_pass(summary: SQLTraceEvalSummary) -> str:
    """Format raw judge pass rate without coalescing `None` to `0.0%`."""
    if summary.raw_judge_pass_rate is None:
        return "NULL"
    return f"{summary.raw_judge_pass_rate * 100:.1f}%"


def format_calibrated_pass(summary: SQLTraceEvalSummary) -> str:
    """Format Rogan-Gladen calibrated pass rate + 95% CI, failing closed on `None`."""
    if summary.calibrated_pass_rate is None:
        return "NULL (Fail-Closed)"
    if summary.calibrated_ci_95_lower is not None and summary.calibrated_ci_95_upper is not None:
        return (
            f"{summary.calibrated_pass_rate * 100:.2f}% "
            f"[{summary.calibrated_ci_95_lower * 100:.2f}%, {summary.calibrated_ci_95_upper * 100:.2f}%]"
        )
    return f"{summary.calibrated_pass_rate * 100:.2f}%"


def format_cpvo_usd(cpvo_usd: float | None) -> str:
    """Format Cost per Verified Outcome, failing closed on `None`."""
    if cpvo_usd is None:
        return "NULL (Fail-Closed)"
    return f"${cpvo_usd:.4f}"


def format_irr_gate_verdict(
    gwet_ac2: float | None,
    passes_irr_gate: bool | None = None,
    *,
    required_ac2: float | None = None,
) -> tuple[str, str, BadgeTone]:
    """Derive IRR value, gate caption, and badge tone strictly from summary verdicts."""
    if gwet_ac2 is None:
        return ("NULL (Unjudged)", "UNJUDGED — no rater pairs evaluated (fail-closed)", "warn")
    gate_label = f">= {required_ac2:.4f} tier gate" if required_ac2 is not None else "tier IRR gate"
    if passes_irr_gate is True:
        return (f"{gwet_ac2:.4f}", f"PASS ({gate_label})", "ok")
    if passes_irr_gate is None:
        return (
            f"{gwet_ac2:.4f}",
            "FAIL (no calibrated app / gate unverified — fail-closed)",
            "err",
        )
    return (f"{gwet_ac2:.4f}", f"FAIL ({gate_label} not met — fail-closed)", "err")
