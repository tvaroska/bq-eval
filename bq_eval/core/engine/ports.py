"""Evaluation Backend Ports (offline `EvalBackend`, warehouse `WarehouseEvalBackend`, shared `HourlyBurndownBackend`)."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix, SQLTraceEvalSummary

QueryRunner = Callable[[str], Sequence[Mapping[str, object]]]
SummaryKey = tuple[str, str]


@dataclass(frozen=True)
class TraceEvalOptions:
    """Typed options passed whole when evaluating spans through `EvalBackend`."""

    judge_outcomes: Mapping[str, bool] | None = None
    rubric_outcomes_by_id: Mapping[str, Mapping[str, bool]] | None = None
    sme_confusion: (
        ConfusionMatrix
        | Mapping[str, ConfusionMatrix]
        | Mapping[tuple[str, str], ConfusionMatrix]
        | Mapping[tuple[str, str, str], ConfusionMatrix]
        | None
    ) = None
    rubric_id: str = "groundedness_4pt_v1"
    judge_cost_per_call_usd: float = 0.0025
    sme_ordinal_pairs: (
        Sequence[tuple[int, int]]
        | Mapping[str, Sequence[tuple[int, int]]]
        | Mapping[tuple[str, str], Sequence[tuple[int, int]]]
        | None
    ) = None
    sampling_strata: Mapping[str, str] | None = None
    sla_latency_ms: float = 5000.0
    bq_query_jobs: Sequence[BqQueryCostRow] = ()
    dual_human_sme_raters: bool = True
    sme_dual_rater_scores: Mapping[str, Sequence[tuple[str, int, str, int]]] | None = None


@runtime_checkable
class HourlyBurndownBackend(Protocol):
    """Shared capacity burndown port implemented by both offline and warehouse backends."""

    def read_hourly_burndown(
        self,
        spans: Sequence[OTelGenAISpanRecord] = (),
        *,
        prefer_staged: bool = False,
        from_time: str | None = None,
        to_time: str | None = None,
    ) -> Sequence[Mapping[str, object]]:
        """Read hourly capacity burndown rows from `v_capacity_hourly_burndown_export`.

        Inputs: optional `spans` for offline evaluation; `prefer_staged` selects the staged view.
        Returns: sequence of row mappings keyed by SQL column name.
        Raises: backend-specific query or runner errors (`RuntimeError`, `ValueError`, `OSError`).
        """
        ...


@runtime_checkable
class EvalBackend(HourlyBurndownBackend, Protocol):
    """Local in-memory evaluation port implemented by `OfflineEvalBackend` (`bq_eval.runner`)."""

    def evaluate_traces(
        self,
        spans: Sequence[OTelGenAISpanRecord],
        *,
        options: TraceEvalOptions | None = None,
    ) -> dict[SummaryKey, SQLTraceEvalSummary]:
        """Evaluate spans through Silver + Gold SQL and return `(source_region, app_id)` summaries.

        Inputs: non-empty or empty `spans` sequence and optional `TraceEvalOptions`.
        Returns: dict mapping `(source_region, app_id)` to validated `SQLTraceEvalSummary`.
        Raises: `ValueError` or `RuntimeError` if SQL translation, execution, or row parsing fails.
        """
        ...

    def evaluate_traces_and_burndown(
        self,
        spans: Sequence[OTelGenAISpanRecord],
        *,
        options: TraceEvalOptions | None = None,
    ) -> tuple[dict[SummaryKey, SQLTraceEvalSummary], Sequence[Mapping[str, object]]]:
        """Evaluate `(source_region, app_id)` summaries and hourly burndown rows in one pass.

        Inputs: `spans` sequence and optional `TraceEvalOptions`.
        Returns: `(summaries_by_key, hourly_burndown_rows)` tuple.
        Raises: `ValueError` or `RuntimeError` if SQL execution or row parsing fails.
        """
        ...


@runtime_checkable
class WarehouseEvalBackend(HourlyBurndownBackend, Protocol):
    """Warehouse summary & read-only query port implemented by `BigQueryEvalBackend`."""

    project_id: str
    dataset_id: str

    def run_query(self, sql: str) -> Sequence[Mapping[str, object]]:
        """Execute a read-only SQL query and return row mappings.

        Inputs: BigQuery `sql` query string.
        Returns: sequence of column-name-to-value row mappings.
        Raises: `RuntimeError` or `ValueError` on query failure, timeout, or invalid JSON output.
        """
        ...

    def read_summaries(
        self,
        *,
        rubric_id: str = "groundedness_4pt_v1",
        summary_view: str | None = None,
    ) -> dict[SummaryKey, SQLTraceEvalSummary]:
        """Read `(source_region, app_id)` evaluation & FinOps summaries from warehouse views.

        Inputs: `rubric_id` string selecting the rubric slice to query and optional `summary_view`
        override (defaults to the mode-appropriate summary view).
        Returns: dict mapping `(source_region, app_id)` to validated `SQLTraceEvalSummary`.
        Raises: `ValueError` or `RuntimeError` on invalid identifiers, query failure, or missing required columns.
        """
        ...
