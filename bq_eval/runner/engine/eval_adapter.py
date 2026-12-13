"""Offline Silver + Gold SQL evaluation adapter (`OfflineEvalBackend` & `< 5s` `CI_ONLY` runner)."""

from __future__ import annotations

import json
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import (
    ConfusionMatrix,
    SQLTraceEvalSummary,
)
from bq_eval.core.contract.rubrics import CANONICAL_RUBRICS
from bq_eval.core.engine.calibration import agreement_at_k, threshold_corridor
from bq_eval.core.engine.ports import SummaryKey, TraceEvalOptions
from bq_eval.core.engine.summary_rows import mapping_to_summary
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import (
    GOLD_BOOT_ORDER as GOLD_BOOT_ORDER,
)
from bq_eval.runner.engine.bronze_bridge import (
    SILVER_BOOT_ORDER as SILVER_BOOT_ORDER,
)
from bq_eval.runner.engine.bronze_bridge import (
    open_ci_only_runner as open_ci_only_runner,
)
from bq_eval.runner.engine.bronze_bridge import (
    open_silver_gold_runner as open_silver_gold_runner,
)
from bq_eval.runner.engine.bronze_bridge import (
    populate_runner_from_spans as populate_runner_from_spans,
)
from bq_eval.runner.engine.bronze_bridge import (
    spans_to_bronze_bundle as spans_to_bronze_bundle,
)

_VALID_STRATA = frozenset(
    {
        "HEALTHY_POPULATION",
        "HEALTHY",
        "FULL_POPULATION",
        "ERROR_OR_SLA_TAIL",
        "LOOP_OR_ERROR_TAIL",
        "HEALTHY_SLOW",
    }
)


def _match_stratum_map(
    sme_map: Mapping[str, ConfusionMatrix]
    | Mapping[tuple[str, str], ConfusionMatrix]
    | Mapping[tuple[str, str, str], ConfusionMatrix],
    app_id: str,
    rubric_id: str,
) -> list[tuple[str, ConfusionMatrix]]:
    three = [
        (str(k[2]), v)
        for k, v in sme_map.items()
        if isinstance(k, tuple) and len(k) == 3 and k[0] == app_id and k[1] == rubric_id
    ]
    if three:
        return three
    two = [
        (str(k[1]), v)
        for k, v in sme_map.items()
        if isinstance(k, tuple) and len(k) == 2 and k[0] == app_id and k[1] in _VALID_STRATA
    ]
    if two:
        return two
    for key, val in sme_map.items():
        if key == (app_id, rubric_id):
            return [("HEALTHY_POPULATION", val)]
    for key, val in sme_map.items():
        if key == app_id:
            return [("HEALTHY_POPULATION", val)]
    return []


def _resolve_per_app_rubric_strata_cms(
    sme_confusion: ConfusionMatrix
    | Mapping[str, ConfusionMatrix]
    | Mapping[tuple[str, str], ConfusionMatrix]
    | Mapping[tuple[str, str, str], ConfusionMatrix]
    | None,
    app_id: str,
    rubric_id: str,
) -> list[tuple[str, ConfusionMatrix]]:
    if sme_confusion is None:
        return []
    if isinstance(sme_confusion, ConfusionMatrix):
        return [("HEALTHY_POPULATION", sme_confusion)]
    return _match_stratum_map(sme_confusion, app_id, rubric_id)


def _resolve_per_app_rubric_pairs(
    sme_ordinal_pairs: Sequence[tuple[int, int]]
    | Mapping[str, Sequence[tuple[int, int]]]
    | Mapping[tuple[str, str], Sequence[tuple[int, int]]]
    | None,
    app_id: str,
    rubric_id: str,
) -> Sequence[tuple[int, int]] | None:
    if sme_ordinal_pairs is None:
        return None
    if isinstance(sme_ordinal_pairs, Mapping):
        for key, val in sme_ordinal_pairs.items():
            if key == (app_id, rubric_id):
                return val
        for key, val in sme_ordinal_pairs.items():
            if key == app_id:
                return val
        return None
    return sme_ordinal_pairs


_OFFLINE_JUDGE_SNAPSHOT_ID = "offline_judge_fixed_rate_v1"
_OFFLINE_JUDGE_PROMPT_SHA256 = "offline-prompt-sha256-v1"
_OFFLINE_CAL_SNAPSHOT_ID = "offline-cal-snap-v1"
_OFFLINE_VALIDATION_EXPIRY = "2099-12-31"


@dataclass(frozen=True)
class _SmeTarget:
    app_id: str
    rub_id: str
    labeled_at_iso: str
    dual_human_sme_raters: bool = True


@dataclass(frozen=True)
class _SmeScorePair:
    h_ord: int | None
    h_pass: bool | None
    j_ord: int | None
    j_pass: bool | None
    sampling_stratum: str = "HEALTHY_POPULATION"
    rater_a_id: str | None = None
    rater_a_score: int | None = None
    rater_b_id: str | None = None
    rater_b_score: int | None = None


def _make_sme_row(
    prefix: str,
    seq: int,
    target: _SmeTarget,
    scores: _SmeScorePair,
) -> dict[str, object]:
    row: dict[str, object] = {
        "label_id": f"{prefix}-{seq}",
        "trace_id": f"sme-tr-{seq}",
        "apphub_application_id": target.app_id,
        "rubric_id": target.rub_id,
        "rater_id": "offline_sme",
        "sampling_stratum": scores.sampling_stratum,
        "rule0_pass": True,
        "human_ordinal_score": scores.h_ord,
        "human_pass": scores.h_pass,
        "judge_ordinal_score": scores.j_ord,
        "judge_pass": scores.j_pass,
        "labeled_at": target.labeled_at_iso,
    }
    has_explicit_dual = (
        scores.rater_a_id is not None
        and scores.rater_b_id is not None
        and scores.rater_a_score is not None
        and scores.rater_b_score is not None
    )
    if has_explicit_dual or target.dual_human_sme_raters:
        row["rubric_version"] = "1.0"
        row["judge_model_snapshot_id"] = _OFFLINE_JUDGE_SNAPSHOT_ID
        row["judge_prompt_sha256"] = _OFFLINE_JUDGE_PROMPT_SHA256
        row["calibration_snapshot_id"] = _OFFLINE_CAL_SNAPSHOT_ID
        row["validation_expiry_date"] = _OFFLINE_VALIDATION_EXPIRY
    if has_explicit_dual:
        row["rater_a_id"] = scores.rater_a_id
        row["rater_b_id"] = scores.rater_b_id
        row["rater_a_score"] = scores.rater_a_score
        row["rater_b_score"] = scores.rater_b_score
    elif target.dual_human_sme_raters and scores.h_ord is not None:
        row["rater_a_id"] = "offline_sme_a"
        row["rater_b_id"] = "offline_sme_b"
        row["rater_a_score"] = scores.h_ord
        row["rater_b_score"] = scores.h_ord
    return row


def _append_cm_rows(
    rows: list[dict[str, object]],
    seq: int,
    target: _SmeTarget,
    strata_cms: Sequence[tuple[str, ConfusionMatrix]],
    *,
    include_ordinals: bool,
) -> int:
    prefix = "sme-full" if include_ordinals else "sme-cm"
    for stratum, cm in strata_cms:
        cells = (
            (4 if include_ordinals else None, True, 4 if include_ordinals else None, True, cm.tp),
            (4 if include_ordinals else None, True, 2 if include_ordinals else None, False, cm.fn),
            (1 if include_ordinals else None, False, 1 if include_ordinals else None, False, cm.tn),
            (1 if include_ordinals else None, False, 4 if include_ordinals else None, True, cm.fp),
        )
        for h_ord, h_pass, j_ord, j_pass, count in cells:
            scores = _SmeScorePair(
                h_ord=h_ord,
                h_pass=h_pass,
                j_ord=j_ord,
                j_pass=j_pass,
                sampling_stratum=stratum,
            )
            for _ in range(count):
                seq += 1
                rows.append(_make_sme_row(prefix, seq, target, scores))
    return seq


def _sme_rows_for_app_rubric(  # noqa: PLR0913
    target: _SmeTarget,
    passing_score: int,
    strata_cms: Sequence[tuple[str, ConfusionMatrix]],
    pairs: Sequence[tuple[int, int]] | None,
    dual_scores: Sequence[tuple[str, int, str, int]] | None,
    seq: int,
) -> tuple[list[dict[str, object]], int]:
    rows: list[dict[str, object]] = []
    if strata_cms:
        seq = _append_cm_rows(
            rows,
            seq,
            target,
            strata_cms,
            include_ordinals=(pairs is None),
        )
    if pairs is not None:
        prefix = "sme-ord" if strata_cms else "sme-pair"
        for idx, (h_ord, j_ord) in enumerate(pairs):
            seq += 1
            dual = dual_scores[idx] if dual_scores is not None and idx < len(dual_scores) else None
            scores = _SmeScorePair(
                h_ord=int(h_ord),
                h_pass=None if strata_cms else (int(h_ord) >= passing_score),
                j_ord=int(j_ord),
                j_pass=None if strata_cms else (int(j_ord) >= passing_score),
                rater_a_id=dual[0] if dual is not None else None,
                rater_a_score=int(dual[1]) if dual is not None else None,
                rater_b_id=dual[2] if dual is not None else None,
                rater_b_score=int(dual[3]) if dual is not None else None,
            )
            rows.append(_make_sme_row(prefix, seq, target, scores))
    return rows, seq


def _build_sme_label_rows(
    app_ids: Sequence[str],
    rubric_ids: Sequence[str],
    options: TraceEvalOptions,
    labeled_at_iso: str,
) -> list[dict[str, object]]:
    sme_rows: list[dict[str, object]] = []
    seq = 0
    for app_id in app_ids:
        for rub_id in rubric_ids:
            passing_score = (
                CANONICAL_RUBRICS[rub_id].passing_score if rub_id in CANONICAL_RUBRICS else 3
            )
            target = _SmeTarget(
                app_id=app_id,
                rub_id=rub_id,
                labeled_at_iso=labeled_at_iso,
                dual_human_sme_raters=options.dual_human_sme_raters,
            )
            dual_scores = (
                options.sme_dual_rater_scores.get(app_id)
                if options.sme_dual_rater_scores is not None
                else None
            )
            batch, seq = _sme_rows_for_app_rubric(
                target,
                passing_score,
                _resolve_per_app_rubric_strata_cms(options.sme_confusion, app_id, rub_id),
                _resolve_per_app_rubric_pairs(options.sme_ordinal_pairs, app_id, rub_id),
                dual_scores,
                seq,
            )
            sme_rows.extend(batch)
    return sme_rows


def _fixed_judge_pricing_row(judge_cost_per_call_usd: float) -> dict[str, object]:
    out_rate = float(judge_cost_per_call_usd) * 1_000_000.0
    return {
        "model_name": "offline_judge_fixed_rate",
        "provider": "google",
        "lifecycle_track": "long_term_ga",
        "effective_start": "1970-01-01T00:00:00+00:00",
        "effective_end": "2099-12-31T23:59:59+00:00",
        "input_usd_per_1m": 1.0,
        "cached_input_usd_per_1m": 0.0,
        "cache_write_5m_usd_per_1m": 0.0,
        "cache_write_1h_usd_per_1m": 0.0,
        "output_usd_per_1m": out_rate,
        "long_context_threshold_tokens": None,
        "long_context_input_usd_per_1m": 1.0,
        "long_context_cached_usd_per_1m": 0.0,
        "long_context_output_usd_per_1m": out_rate,
        "burndown_uncached_weight": 1.0,
        "burndown_cached_weight": 0.1,
        "burndown_cache_write_5m_weight": 1.0,
        "burndown_cache_write_1h_weight": 1.0,
        "burndown_output_weight": 4.0,
        "burndown_long_uncached_weight": 1.0,
        "burndown_long_cached_weight": 0.1,
        "burndown_long_output_weight": 4.0,
        "priority_paygo_multiplier": 1.8,
        "flex_paygo_multiplier": 0.5,
        "min_cache_tokens": 0,
    }


def _collect_rubric_outcomes(
    rubric_id: str,
    judge_outcomes: Mapping[str, bool] | None,
    rubric_outcomes_by_id: Mapping[str, Mapping[str, bool]] | None,
) -> dict[str, Mapping[str, bool]]:
    rubric_map: dict[str, Mapping[str, bool]] = {}
    if judge_outcomes:
        rubric_map[rubric_id] = judge_outcomes
    if rubric_outcomes_by_id:
        rubric_map.update({k: v for k, v in rubric_outcomes_by_id.items() if v})
    return rubric_map


def _build_offline_eval_rows(
    rubric_map: Mapping[str, Mapping[str, bool]],
    trace_eval_rows: Mapping[str, Mapping[str, object]],
    sampling_strata: Mapping[str, str] | None,
    evaluated_at_iso: str,
    *,
    include_provenance: bool = True,
) -> list[dict[str, object]]:
    eval_rows: list[dict[str, object]] = []
    seq = 0
    for rub_id, outcomes in rubric_map.items():
        for tid, passed in outcomes.items():
            t_meta = trace_eval_rows.get(tid)
            app_id = str(t_meta["apphub_application_id"]) if t_meta else "unregistered_app"
            r0_ok = bool(t_meta["rule0_pass"]) if t_meta else False
            out_id = t_meta["outcome_id"] if t_meta else None
            stratum = (
                sampling_strata.get(tid, "CANARY_5PCT")
                if sampling_strata is not None
                else "CANARY_5PCT"
            )
            seq += 1
            row: dict[str, object] = {
                "eval_id": f"offline-ev-{seq}",
                "eval_run_id": "offline-run-1",
                "trace_id": tid,
                "outcome_id": out_id,
                "apphub_application_id": app_id,
                "rubric_id": rub_id,
                "rubric_version": "1.0" if include_provenance else None,
                "judge_model": "offline_judge_fixed_rate",
                "judge_model_snapshot_id": (
                    _OFFLINE_JUDGE_SNAPSHOT_ID if include_provenance else None
                ),
                "judge_prompt_sha256": (
                    _OFFLINE_JUDGE_PROMPT_SHA256 if include_provenance else None
                ),
                "seed": 42 if include_provenance else None,
                "sampling_stratum": stratum,
                "rule0_pass": r0_ok,
                "reasoning_trace": "offline verdict",
                "ordinal_score": 4 if passed else 1,
                "binary_pass": bool(passed),
                "judge_status": "SCORED",
                "judge_input_tokens": 0,
                "judge_output_tokens": 1,
                "judge_thinking_tokens": 0,
                "evaluated_at": evaluated_at_iso,
            }
            eval_rows.append(row)
    return eval_rows


def _select_summaries_for_rubric(
    all_res: Mapping[tuple[str, str], SQLTraceEvalSummary],
    rubric_id: str,
) -> dict[SummaryKey, SQLTraceEvalSummary]:
    """Select exact-rubric summaries keyed by `(source_region, app_id)` with `UNJUDGED` fallback."""
    selected: dict[SummaryKey, SQLTraceEvalSummary] = {}
    for (_app_id, rub), summary in all_res.items():
        key: SummaryKey = (summary.source_region, summary.apphub_application_id)
        if rub == rubric_id:
            selected[key] = summary
        elif key not in selected and summary.calibration_status == "UNJUDGED":
            selected[key] = summary.model_copy(update={"rubric_id": rubric_id})
    return selected


class OfflineEvalBackend:
    """In-memory Silver + Gold BigQuery SQL evaluation adapter (`bq_eval.runner`)."""

    def _run_eval_session(
        self,
        spans: Sequence[OTelGenAISpanRecord],
        options: TraceEvalOptions,
        *,
        include_burndown: bool = False,
    ) -> tuple[dict[tuple[str, str], SQLTraceEvalSummary], Sequence[Mapping[str, object]]]:
        if not spans:
            return {}, ()
        max_end = max(s.end_time.astimezone(UTC) for s in spans)
        now_dt = max_end + timedelta(minutes=10)
        cfg = RunnerConfig(
            current_date_utc=now_dt.strftime("%Y-%m-%d"),
            current_timestamp_utc=now_dt.isoformat(),
            default_dataset="agent_eval",
        )
        with open_silver_gold_runner(cfg) as runner:
            populate_runner_from_spans(
                runner,
                spans,
                sla_latency_ms=options.sla_latency_ms,
                bq_query_jobs=options.bq_query_jobs,
            )
            rubric_map = _collect_rubric_outcomes(
                options.rubric_id, options.judge_outcomes, options.rubric_outcomes_by_id
            )
            if rubric_map:
                runner.load_rows(
                    "agent_eval.model_pricing_catalog",
                    [_fixed_judge_pricing_row(options.judge_cost_per_call_usd)],
                    append=True,
                )
            trace_eval_rows = {
                str(r["trace_id"]): r
                for r in runner.query(
                    "SELECT trace_id, apphub_application_id, outcome_id, rule0_pass "
                    "FROM `agent_eval.v_trace_sql_evaluation`"
                ).rows
            }
            app_ids = sorted({str(r["apphub_application_id"]) for r in trace_eval_rows.values()})
            evaluated_at_iso = (max_end + timedelta(minutes=1)).isoformat()
            eval_rows = _build_offline_eval_rows(
                rubric_map,
                trace_eval_rows,
                options.sampling_strata,
                evaluated_at_iso,
                include_provenance=bool(
                    options.dual_human_sme_raters or options.sme_dual_rater_scores
                ),
            )
            if eval_rows:
                runner.load_rows("agent_eval_internal.eval_results", eval_rows, append=True)

            sme_rows = _build_sme_label_rows(
                app_ids,
                sorted(set(rubric_map) | {options.rubric_id}),
                options,
                evaluated_at_iso,
            )
            if sme_rows:
                runner.load_rows("agent_eval.sme_labels", sme_rows, append=True)

            raw_rows = runner.query(
                "SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary` "
                "ORDER BY apphub_application_id, rubric_id"
            ).rows
            hourly_rows: Sequence[Mapping[str, object]] = (
                runner.query(
                    "SELECT * FROM `agent_eval.v_capacity_hourly_burndown_export` "
                    "ORDER BY source_region, timestamp, tenant, model, finops_traffic_type, serving_traffic_type"
                ).rows
                if include_burndown
                else ()
            )
            out: dict[tuple[str, str], SQLTraceEvalSummary] = {}
            for r in raw_rows:
                summary = mapping_to_summary(r)
                if (
                    summary.calibration_status == "UNJUDGED"
                    and options.rubric_id != summary.rubric_id
                ):
                    summary = summary.model_copy(update={"rubric_id": options.rubric_id})
                out[(summary.apphub_application_id, summary.rubric_id)] = summary
            return out, hourly_rows

    def evaluate_all_rubrics(
        self,
        spans: Sequence[OTelGenAISpanRecord],
        *,
        options: TraceEvalOptions | None = None,
    ) -> dict[tuple[str, str], SQLTraceEvalSummary]:
        """Evaluate Silver + Gold SQL across one or more rubrics and return `(app_id, rubric_id)` summaries."""
        summaries, _ = self._run_eval_session(spans, options or TraceEvalOptions())
        return summaries

    def evaluate_traces_and_burndown(
        self,
        spans: Sequence[OTelGenAISpanRecord],
        *,
        options: TraceEvalOptions | None = None,
    ) -> tuple[dict[SummaryKey, SQLTraceEvalSummary], Sequence[Mapping[str, object]]]:
        """Evaluate `(source_region, app_id)` summaries and hourly burndown in one Silver + Gold runner session."""
        eff = options or TraceEvalOptions()
        all_res, hourly_rows = self._run_eval_session(spans, eff, include_burndown=True)
        return _select_summaries_for_rubric(all_res, eff.rubric_id), hourly_rows

    def evaluate_traces(
        self,
        spans: Sequence[OTelGenAISpanRecord],
        *,
        options: TraceEvalOptions | None = None,
    ) -> dict[SummaryKey, SQLTraceEvalSummary]:
        """Evaluate traces through Silver + Gold SQL and return `(source_region, app_id)` summaries."""
        eff = options or TraceEvalOptions()
        all_res = self.evaluate_all_rubrics(spans, options=eff)
        return _select_summaries_for_rubric(all_res, eff.rubric_id)

    def read_hourly_burndown(
        self,
        spans: Sequence[OTelGenAISpanRecord] = (),
        *,
        prefer_staged: bool = False,
        from_time: str | None = None,
        to_time: str | None = None,
    ) -> Sequence[Mapping[str, object]]:
        """Evaluate Silver + Gold `v_capacity_hourly_burndown_export` rows locally."""
        _ = prefer_staged
        if not spans:
            return ()
        max_end = max(s.end_time.astimezone(UTC) for s in spans)
        now_dt = max_end + timedelta(minutes=10)
        cfg = RunnerConfig(
            current_date_utc=now_dt.strftime("%Y-%m-%d"),
            current_timestamp_utc=now_dt.isoformat(),
            default_dataset="agent_eval",
        )
        preds: list[str] = []
        if from_time is not None:
            norm_from = datetime.fromisoformat(from_time.replace("Z", "+00:00")).astimezone(UTC)
            preds.append(f"usage_hour >= TIMESTAMP '{norm_from.strftime('%Y-%m-%dT%H:%M:%SZ')}'")
        if to_time is not None:
            norm_to = datetime.fromisoformat(to_time.replace("Z", "+00:00")).astimezone(UTC)
            preds.append(f"usage_hour < TIMESTAMP '{norm_to.strftime('%Y-%m-%dT%H:%M:%SZ')}'")
        where_sql = f"WHERE {' AND '.join(preds)} " if preds else ""
        sql = (
            "SELECT * FROM `agent_eval.v_capacity_hourly_burndown_export` "  # noqa: S608
            + where_sql
            + "ORDER BY source_region, timestamp, tenant, model, finops_traffic_type, serving_traffic_type"
        )
        with open_silver_gold_runner(cfg) as runner:
            populate_runner_from_spans(runner, spans)
            return runner.query(sql).rows


def evaluate_step1_traces(
    spans: Sequence[OTelGenAISpanRecord],
    *,
    sla_latency_ms: float = 5000.0,
) -> dict[str, dict[str, object]]:
    """Run Silver + Gold `v_trace_sql_evaluation` locally and return `{trace_id: row_dict}`."""
    if not spans:
        return {}
    max_end = max(s.end_time.astimezone(UTC) for s in spans)
    now_dt = max_end + timedelta(minutes=10)
    cfg = RunnerConfig(
        current_date_utc=now_dt.strftime("%Y-%m-%d"),
        current_timestamp_utc=now_dt.isoformat(),
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        populate_runner_from_spans(runner, spans, sla_latency_ms=sla_latency_ms)
        rows = runner.query("SELECT * FROM `agent_eval.v_trace_sql_evaluation`").rows
        return {str(r["trace_id"]): dict(r) for r in rows}


def _summarize_agreement_at_k(
    judge_verdict_samples: Mapping[str, Sequence[int | str | float]],
) -> dict[str, object]:
    per_item = {
        str(item_id): agreement_at_k(samples) for item_id, samples in judge_verdict_samples.items()
    }
    vals = list(per_item.values())
    return {
        "per_item": per_item,
        "min": min(vals) if vals else None,
        "mean": (sum(vals) / len(vals)) if vals else None,
    }


def _evaluate_ci_only_corridor(
    export_rows: Sequence[Mapping[str, object]],
    *,
    min_mean: float,
    max_std: float | None,
    min_p05: float | None,
) -> dict[str, object]:
    scores: list[float] = []
    for row in export_rows:
        raw_score = row.get("ci_only_pareto_score")
        if raw_score is None:
            raise ValueError(
                "Cannot evaluate CI_ONLY threshold_corridor when a candidate has NULL ci_only_pareto_score."
            )
        scores.append(float(str(raw_score)))
    return threshold_corridor(
        scores,
        min_mean=min_mean,
        max_std=max_std,
        min_p05=min_p05,
    ).model_dump()


def run_ci_only_eval(  # noqa: PLR0913
    spans: Sequence[OTelGenAISpanRecord],
    *,
    max_seconds: float = 5.0,
    include_equivalence_clusters: bool = False,
    corridor_min_mean: float | None = None,
    corridor_max_std: float | None = None,
    corridor_min_p05: float | None = None,
    judge_verdict_samples: Mapping[str, Sequence[int | str | float]] | None = None,
) -> dict[str, object]:
    """Execute `< 5s` CPU `CI_ONLY` deterministic Rule-0 + Optimizer Gold export offline (`UC5`, `UC7`)."""
    t0 = time.perf_counter()
    c0 = time.process_time()
    if not spans:
        if corridor_min_mean is not None:
            _evaluate_ci_only_corridor(
                (),
                min_mean=corridor_min_mean,
                max_std=corridor_max_std,
                min_p05=corridor_min_p05,
            )
        empty_out: dict[str, object] = {
            "calibration_mode": "CI_ONLY",
            "total_traces": 0,
            "candidates": [],
            "cache_mode": "warm",
            "cpu_sec": 0.0,
            "elapsed_sec": 0.0,
        }
        if include_equivalence_clusters:
            empty_out["equivalence_clusters"] = {
                "cluster_count": 0,
                "representative_trace_ids": [],
                "rows": [],
            }
        if judge_verdict_samples is not None:
            empty_out["agreement_at_k"] = _summarize_agreement_at_k(judge_verdict_samples)
        return empty_out
    max_end = max(s.end_time.astimezone(UTC) for s in spans)
    now_dt = max_end + timedelta(minutes=10)
    cfg = RunnerConfig(
        current_date_utc=now_dt.strftime("%Y-%m-%d"),
        current_timestamp_utc=now_dt.isoformat(),
        default_dataset="agent_eval",
    )
    runner, cache_mode = open_ci_only_runner(cfg)
    with runner:
        populate_runner_from_spans(runner, spans)
        export_rows = [
            {
                **dict(r),
                "mounted_skills": (
                    json.loads(str(r["mounted_skills"]))
                    if isinstance(r.get("mounted_skills"), str)
                    else r.get("mounted_skills")
                ),
            }
            for r in runner.query("SELECT * FROM `agent_eval.v_optimizer_gold_export`").rows
        ]
        cluster_rows = (
            [
                dict(r)
                for r in runner.query(
                    "SELECT * FROM `agent_eval.v_step2_trace_equivalence_clusters` "
                    "ORDER BY equivalence_cluster_id, cluster_rank"
                ).rows
            ]
            if include_equivalence_clusters
            else None
        )
    elapsed = time.perf_counter() - t0
    cpu_sec = time.process_time() - c0
    if cpu_sec >= max_seconds:
        raise TimeoutError(
            f"CI_ONLY runner exceeded {max_seconds:.1f}s CPU ceiling "
            f"({cpu_sec:.3f}s CPU / {elapsed:.3f}s wall, cache_mode={cache_mode})"
        )
    result: dict[str, object] = {
        "calibration_mode": "CI_ONLY",
        "total_traces": len({s.trace_id for s in spans}),
        "candidates": export_rows,
        "cache_mode": cache_mode,
        "cpu_sec": round(cpu_sec, 4),
        "elapsed_sec": round(elapsed, 4),
    }
    if cluster_rows is not None:
        rep_ids = [
            str(r["trace_id"]) for r in cluster_rows if bool(r.get("is_cluster_representative"))
        ]
        result["equivalence_clusters"] = {
            "cluster_count": len({str(r["equivalence_cluster_id"]) for r in cluster_rows}),
            "representative_trace_ids": rep_ids,
            "rows": cluster_rows,
        }
    if corridor_min_mean is not None:
        result["threshold_corridor"] = _evaluate_ci_only_corridor(
            export_rows,
            min_mean=corridor_min_mean,
            max_std=corridor_max_std,
            min_p05=corridor_min_p05,
        )
    if judge_verdict_samples is not None:
        result["agreement_at_k"] = _summarize_agreement_at_k(judge_verdict_samples)
    return result
