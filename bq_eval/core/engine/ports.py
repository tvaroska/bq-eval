"""Evaluation Backend Ports & Adapters (offline `EvalBackend` and warehouse `WarehouseEvalBackend`)."""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from typing import Protocol, runtime_checkable

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import ConfusionMatrix, SQLTraceEvalSummary
from bq_eval.core.engine.sql_eval import (
    build_ai_generate_table_judge_sql,
    validate_sql_identifier,
)

QueryRunner = Callable[[str], Sequence[Mapping[str, object]]]

_ALLOWED_CALIBRATION_STATUSES: frozenset[str] = frozenset(
    {
        "CALIBRATED",
        "UNCALIBRATED",
        "UNJUDGED",
        "STALE_CALIBRATION",
        "MISSING_SESSION_CONTEXT",
    }
)


@runtime_checkable
class EvalBackend(Protocol):
    """Local in-memory evaluation port implemented by `OfflineEvalBackend` (`bq_eval.runner`)."""

    def evaluate_traces(  # noqa: PLR0913
        self,
        spans: Sequence[OTelGenAISpanRecord],
        *,
        judge_outcomes: Mapping[str, bool] | None = None,
        sme_confusion: ConfusionMatrix
        | Mapping[str, ConfusionMatrix]
        | Mapping[tuple[str, str], ConfusionMatrix]
        | Mapping[tuple[str, str, str], ConfusionMatrix]
        | None = None,
        rubric_id: str = "groundedness_4pt_v1",
        judge_cost_per_call_usd: float = 0.0025,
        sme_ordinal_pairs: Sequence[tuple[int, int]]
        | Mapping[str, Sequence[tuple[int, int]]]
        | Mapping[tuple[str, str], Sequence[tuple[int, int]]]
        | None = None,
        sampling_strata: Mapping[str, str] | None = None,
        sla_latency_ms: float = 5000.0,
    ) -> dict[str, SQLTraceEvalSummary]:
        """Evaluate traces through Silver + Gold SQL and return per-application summaries."""
        ...

    def evaluate_hourly_burndown_dicts(
        self,
        spans: Sequence[OTelGenAISpanRecord],
    ) -> Sequence[Mapping[str, object]]:
        """Evaluate Silver + Gold `v_capacity_hourly_burndown_export` rows locally."""
        ...

    def build_judge_sql(  # noqa: PLR0913
        self,
        *,
        project_id: str,
        dataset_id: str = "agent_eval",
        rubric_id: str = "groundedness_4pt_v1",
        canary_sample_pct: int = 5,
        run_id: str | None = None,
        judge_model: str | None = None,
        include_rule0_failures: bool = False,
    ) -> str:
        """Build the stratified Tier-2 judge SQL statement for this backend."""
        ...


@runtime_checkable
class WarehouseEvalBackend(Protocol):
    """Warehouse summary & read-only query port implemented by `BigQueryEvalBackend`."""

    project_id: str
    dataset_id: str

    def run_query(self, sql: str) -> Sequence[Mapping[str, object]]:
        """Execute a read-only SQL query and return row mappings."""
        ...

    def read_summaries(
        self,
        *,
        rubric_id: str = "groundedness_4pt_v1",
    ) -> dict[str, SQLTraceEvalSummary]:
        """Read per-application evaluation & FinOps summaries from warehouse views."""
        ...

    def build_judge_sql(  # noqa: PLR0913
        self,
        *,
        project_id: str | None = None,
        dataset_id: str | None = None,
        rubric_id: str = "groundedness_4pt_v1",
        canary_sample_pct: int = 5,
        run_id: str | None = None,
        judge_model: str | None = None,
        include_rule0_failures: bool = False,
    ) -> str:
        """Build the stratified Tier-2 judge SQL statement targeting this warehouse."""
        ...


def _optional_float(val: object) -> float | None:
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        raise ValueError(f"Expected numeric float value, got bool {val!r}.")
    parsed = float(val) if isinstance(val, (int, float)) else float(str(val))
    if not math.isfinite(parsed):
        raise ValueError(f"Expected finite float value, got {val!r}.")
    return parsed


def _optional_bool(val: object) -> bool | None:
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, int) and val in (0, 1):
        return bool(val)
    lowered = str(val).strip().lower()
    if lowered in {"true", "1"}:
        return True
    if lowered in {"false", "0"}:
        return False
    raise ValueError(f"Expected boolean value, got {val!r}.")


def _optional_int(val: object) -> int | None:
    if val is None or val == "":
        return None
    return parse_required_int(val)


def parse_required_int(val: object, default: int = 0) -> int:
    """Parse an integer column with exact 64-bit string handling and explicit fallback."""
    if val is None or val == "":
        return default
    if isinstance(val, bool):
        raise ValueError(f"Expected integer value, got bool {val!r}.")
    if isinstance(val, int):
        return val
    raw = str(val).strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        as_float = float(raw)
        if not math.isfinite(as_float) or not as_float.is_integer():
            raise ValueError(f"Expected integer value, got {val!r}.") from None
        return int(as_float)


def parse_required_float(val: object, default: float = 0.0) -> float:
    """Parse a finite float column with an explicit fallback for optional columns."""
    parsed = _optional_float(val)
    return default if parsed is None else parsed


def _strict_float(row: Mapping[str, object], key: str) -> float:
    parsed = _optional_float(row.get(key))
    if parsed is None:
        raise ValueError(f"Required numeric column {key!r} is NULL or missing.")
    return parsed


def _strict_int(row: Mapping[str, object], key: str) -> int:
    val = row.get(key)
    if val is None or (isinstance(val, str) and not val.strip()):
        raise ValueError(f"Required integer column {key!r} is NULL or missing.")
    return parse_required_int(val)


def mapping_to_summary(row: Mapping[str, object]) -> SQLTraceEvalSummary:
    """Validate and convert a BigQuery or SQLite summary row mapping into `SQLTraceEvalSummary`."""
    status_raw = str(row["calibration_status"])
    if status_raw not in _ALLOWED_CALIBRATION_STATUSES:
        raise ValueError(f"Invalid calibration_status {status_raw!r}")
    return SQLTraceEvalSummary.model_validate(
        {
            "source_region": str(row.get("source_region") or "local"),
            "apphub_application_id": str(row["apphub_application_id"]),
            "rubric_id": str(row["rubric_id"]),
            "risk_tier": row.get("risk_tier"),
            "total_traces": _strict_int(row, "total_traces"),
            "production_traces": _strict_int(row, "production_traces"),
            "rule0_pass_rate": _strict_float(row, "rule0_pass_rate"),
            "tool_success_rate": _strict_float(row, "tool_success_rate"),
            "p95_latency_ms": _strict_float(row, "p95_latency_ms"),
            "avg_cache_hit_ratio": parse_required_float(row.get("avg_cache_hit_ratio"), 0.0),
            "total_weighted_burndown_tokens": _strict_float(row, "total_weighted_burndown_tokens"),
            "judged_samples": _strict_int(row, "judged_samples"),
            "calibration_status": status_raw,
            "raw_judge_pass_rate": _optional_float(row.get("raw_judge_pass_rate")),
            "calibrated_pass_rate": _optional_float(row.get("calibrated_pass_rate")),
            "calibrated_ci_95_lower": _optional_float(row.get("calibrated_ci_95_lower")),
            "calibrated_ci_95_upper": _optional_float(row.get("calibrated_ci_95_upper")),
            "gwet_ac2": _optional_float(row.get("gwet_ac2")),
            "passes_irr_gate": _optional_bool(row.get("passes_irr_gate")),
            "production_inference_usd": _strict_float(row, "production_inference_usd"),
            "conflict_escalation_usd": _strict_float(row, "conflict_escalation_usd"),
            "agent_gym_eval_usd": _strict_float(row, "agent_gym_eval_usd"),
            "autorater_judge_usd": _strict_float(row, "autorater_judge_usd"),
            "optimize_usd": parse_required_float(row.get("optimize_usd"), 0.0),
            "bq_query_cost_usd": parse_required_float(row.get("bq_query_cost_usd"), 0.0),
            "unclassified_usd": parse_required_float(row.get("unclassified_usd"), 0.0),
            "total_spend_usd": _strict_float(row, "total_spend_usd"),
            "cost_per_verified_outcome_usd": _optional_float(
                row.get("cost_per_verified_outcome_usd")
            ),
            "outcome_total_count": parse_required_int(row.get("outcome_total_count"), 0),
            # A NULL count means "judge not calibrated" and must not turn into 0; a row that
            # lacks the column altogether has no outcome figures.
            "outcome_verified_count": (
                _optional_int(row["outcome_verified_count"])
                if "outcome_verified_count" in row
                else 0
            ),
            "outcome_cost_per_verified_ai_usd": _optional_float(
                row.get("outcome_cost_per_verified_ai_usd")
            ),
            "outcome_cost_per_verified_usd": _optional_float(
                row.get("outcome_cost_per_verified_usd")
            ),
        }
    )


class BigQueryEvalBackend:
    """Cloud BigQuery adapter implementing `WarehouseEvalBackend` via an injectable `QueryRunner`."""

    def __init__(
        self,
        *,
        project_id: str,
        dataset_id: str = "agent_eval",
        query_runner: QueryRunner | None = None,
    ) -> None:
        self.project_id = validate_sql_identifier(project_id, "project_id", allow_hyphen=True)
        self.dataset_id = validate_sql_identifier(dataset_id, "dataset_id")
        self._query_runner = query_runner

    def run_query(self, sql: str) -> Sequence[Mapping[str, object]]:
        """Run a read-only query through the configured `QueryRunner`."""
        if self._query_runner is None:
            raise ValueError(
                "BigQueryEvalBackend requires an explicit query_runner callable "
                "(for CLI execution, pass `bq_cli_query_runner(project_id)` from `bq_eval.deploy.engine.bq_client`)."
            )
        return self._query_runner(sql)

    def read_summaries(
        self,
        *,
        rubric_id: str = "groundedness_4pt_v1",
        summary_view: str = "v_staged_agent_eval_and_finops_summary",
    ) -> dict[str, SQLTraceEvalSummary]:
        """Read per-application evaluation & FinOps summaries from BigQuery views.

        Defaults to `v_staged_agent_eval_and_finops_summary` so BigQuery queries never hit
        unmaterialized view planner limits; when multiple `source_region` values share an
        `apphub_application_id`, keys rows as `<source_region>:<apphub_application_id>`.
        """
        valid_rubric = validate_sql_identifier(rubric_id, "rubric_id")
        valid_view = validate_sql_identifier(summary_view, "summary_view")
        sql = (
            f"SELECT * FROM `{self.project_id}.{self.dataset_id}.{valid_view}` "  # noqa: S608
            f"WHERE rubric_id = '{valid_rubric}' OR calibration_status = 'UNJUDGED' "
            "ORDER BY apphub_application_id"
        )
        rows = self.run_query(sql)
        parsed = [
            (str(raw_row.get("source_region") or "local"), mapping_to_summary(raw_row))
            for raw_row in rows
        ]
        regions_per_app: dict[str, set[str]] = {}
        for region, summary in parsed:
            regions_per_app.setdefault(summary.apphub_application_id, set()).add(region)

        selected: dict[str, SQLTraceEvalSummary] = {}
        for region, summary in parsed:
            key = (
                f"{region}:{summary.apphub_application_id}"
                if len(regions_per_app[summary.apphub_application_id]) > 1
                else summary.apphub_application_id
            )
            if summary.rubric_id == valid_rubric:
                selected[key] = summary
            elif key not in selected and summary.calibration_status == "UNJUDGED":
                selected[key] = summary.model_copy(update={"rubric_id": valid_rubric})
        return selected

    def build_judge_sql(  # noqa: PLR0913
        self,
        *,
        project_id: str | None = None,
        dataset_id: str | None = None,
        rubric_id: str = "groundedness_4pt_v1",
        canary_sample_pct: int = 5,
        run_id: str | None = None,
        judge_model: str | None = None,
        include_rule0_failures: bool = False,
    ) -> str:
        return build_ai_generate_table_judge_sql(
            project_id=project_id or self.project_id,
            dataset_id=dataset_id or self.dataset_id,
            rubric_id=rubric_id,
            canary_sample_pct=canary_sample_pct,
            run_id=run_id,
            judge_model=judge_model,
            include_rule0_failures=include_rule0_failures,
        )
