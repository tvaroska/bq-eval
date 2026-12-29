"""Showcase Silver + Gold offline replay, Markdown scorecard, and JSON formatter."""

from __future__ import annotations

import functools
import json
import math
from pathlib import Path
from typing import Any, Literal

from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import ConfusionMatrix, SQLTraceEvalSummary
from bq_eval.core.engine.calibration import rogan_gladen_calibrate
from bq_eval.core.engine.cost import compute_span_cost_usd
from bq_eval.core.engine.ports import EvalBackend, TraceEvalOptions
from bq_eval.demo.bundles import (
    DEFAULT_M2_RECEIPT_PATH as DEFAULT_M2_RECEIPT_PATH,
)
from bq_eval.demo.bundles import (
    DEFAULT_M2_SHA256_PATH as DEFAULT_M2_SHA256_PATH,
)
from bq_eval.demo.bundles import (
    build_golden_4app_bundle as build_golden_4app_bundle,
)
from bq_eval.demo.bundles import (
    build_retail_2app_bundle as build_retail_2app_bundle,
)
from bq_eval.demo.bundles import (
    build_showcase_dataset as build_showcase_dataset,
)
from bq_eval.demo.bundles import (
    load_m2_live_bundle as load_m2_live_bundle,
)
from bq_eval.demo.bundles import (
    load_scenario_bundle as load_scenario_bundle,
)
from bq_eval.demo.bundles import (
    verify_receipt_sha256 as verify_receipt_sha256,
)
from bq_eval.demo.contract.results import (
    LiveFleetReceipt,
    ScenarioCorpusBundle,
    ShowcaseRunArtifacts,
)
from bq_eval.demo.render.view import (
    format_blank_scores_note,
    format_calibrated_pass,
    format_cpvo_usd,
    format_irr_gate_verdict,
    format_raw_judge_pass,
)
from bq_eval.finops.contract.chargeback import ThreePoolChargebackSummary
from bq_eval.finops.contract.results import (
    EvalFinOpsROI,
    FocusChargebackRow,
    HourlyBurndownExportRow,
    ModelOption,
    OffPeakSchedulePlan,
    ParetoEvalResult,
)
from bq_eval.finops.engine.capacity_export import mapping_to_hourly_row
from bq_eval.finops.engine.chargeback_three_pool import (
    TrafficLane,
    allocate_focus_three_pool_hourly_chargeback,
    contiguous_utc_hours,
    parse_utc_hour,
    traffic_lane_for_finops_type,
)
from bq_eval.finops.engine.spend import (
    allocate_focus_hourly_chargeback,
    compute_eval_finops_roi,
    compute_pareto_frontier,
    diagnose_prefix_cache_dilution,
    plan_off_peak_eval_schedule,
)
from bq_eval.runner.engine.eval_adapter import OfflineEvalBackend

CorpusChoice = Literal["m2-live", "golden-4app", "retail-2app"]


def _derive_dynamic_eval_roi(
    bundle: ScenarioCorpusBundle,
    summaries: dict[str, SQLTraceEvalSummary],
) -> EvalFinOpsROI:
    traces_by_id: dict[str, list[OTelGenAISpanRecord]] = {}
    for span in bundle.spans:
        traces_by_id.setdefault(span.trace_id, []).append(span)
    total_traces = max(1, len(traces_by_id))
    tail_traces = 0
    for t_spans in traces_by_id.values():
        trace_latency_ms = (
            max(s.end_time for s in t_spans) - min(s.start_time for s in t_spans)
        ).total_seconds() * 1000.0
        has_error = any(not s.rule0_pass or s.status_code == "ERROR" for s in t_spans)
        if has_error or trace_latency_ms > 5000.0:
            tail_traces += 1
    total_judged = sum(s.judged_samples for s in summaries.values())
    total_judge_usd = sum(s.autorater_judge_usd for s in summaries.values())
    judge_cost = (
        (total_judge_usd / total_judged) if total_judged > 0 and total_judge_usd > 0 else 0.0025
    )
    return compute_eval_finops_roi(
        total_production_traces=total_traces,
        error_or_sla_tail_rate=tail_traces / total_traces,
        canary_sample_rate=0.05,
        judge_cost_per_trace_usd=judge_cost,
    )


def _resolve_model_calibrated_rate(
    bundle: ScenarioCorpusBundle,
    summary: SQLTraceEvalSummary,
    *,
    single_model_app: bool,
    model_pass_count: int,
    judged_r0: int,
) -> float | None:
    if summary.calibrated_pass_rate is None or judged_r0 == 0:
        return None
    if single_model_app:
        return summary.calibrated_pass_rate
    confusion = bundle.sme_confusion_by_app.get(summary.apphub_application_id)
    if confusion is None:
        return None
    try:
        return rogan_gladen_calibrate(
            observed_pass_rate=model_pass_count / judged_r0,
            sample_size=judged_r0,
            confusion=confusion,
            risk_tier=summary.risk_tier,
        ).calibrated_pass_rate
    except ValueError:
        return None


def _summarize_model_group(
    group_traces: list[tuple[str, list[OTelGenAISpanRecord]]],
    judge_outcomes: dict[str, bool],
) -> tuple[list[float], int, int, int, int, float]:
    latencies: list[float] = []
    rule0_ok = 0
    judged_r0 = 0
    model_pass_count = 0
    fab_count = 0
    spend_usd = 0.0
    for trace_id, t_spans in group_traces:
        lat_ms = (
            max(s.end_time for s in t_spans) - min(s.start_time for s in t_spans)
        ).total_seconds() * 1000.0
        latencies.append(lat_ms)
        r0 = all(s.rule0_pass and s.status_code != "ERROR" for s in t_spans)
        rule0_ok += int(r0)
        spend_usd += sum(compute_span_cost_usd(s) for s in t_spans)
        if r0 and trace_id in judge_outcomes:
            judged_r0 += 1
            passed = bool(judge_outcomes[trace_id])
            model_pass_count += int(passed)
            explicit_fab = any(
                str(s.attributes.get("fabrication", "")).strip().lower() == "true" for s in t_spans
            )
            if explicit_fab or not passed:
                fab_count += 1
    return latencies, rule0_ok, judged_r0, model_pass_count, fab_count, spend_usd


def _derive_dynamic_pareto_candidates(
    bundle: ScenarioCorpusBundle,
    summaries: dict[str, SQLTraceEvalSummary],
) -> ParetoEvalResult:
    traces_by_id: dict[str, list[OTelGenAISpanRecord]] = {}
    for span in bundle.spans:
        traces_by_id.setdefault(span.trace_id, []).append(span)

    grouped: dict[tuple[str, str], list[tuple[str, list[OTelGenAISpanRecord]]]] = {}
    for trace_id, t_spans in traces_by_id.items():
        app_id = next(
            (s.resolved_application_id for s in t_spans if s.parent_span_id is None),
            t_spans[0].resolved_application_id,
        )
        llm_spans = [s for s in t_spans if s.model_name and s.model_name != "none"]
        primary_model = (
            max(llm_spans, key=lambda s: s.input_tokens + s.output_tokens).model_name
            if llm_spans
            else "none"
        )
        grouped.setdefault((app_id, primary_model), []).append((trace_id, t_spans))

    models_per_app: dict[str, int] = {}
    for app_id, _ in grouped:
        models_per_app[app_id] = models_per_app.get(app_id, 0) + 1

    candidates: list[ModelOption] = []
    for (app_id, model_name), group_traces in sorted(grouped.items()):
        summary = summaries.get(app_id)
        if summary is None:
            continue
        latencies, rule0_ok, judged_r0, model_pass_count, fab_count, spend_usd = (
            _summarize_model_group(group_traces, bundle.judge_outcomes)
        )
        single_model_app = models_per_app[app_id] == 1
        cal_rate = _resolve_model_calibrated_rate(
            bundle,
            summary,
            single_model_app=single_model_app,
            model_pass_count=model_pass_count,
            judged_r0=judged_r0,
        )
        if cal_rate is None:
            continue
        n_traces = len(group_traces)
        rule0_rate = summary.rule0_pass_rate if single_model_app else (rule0_ok / n_traces)
        if rule0_rate <= 0.0 or cal_rate <= 0.0:
            continue
        latencies.sort()
        p95_idx = min(len(latencies) - 1, max(0, math.ceil(0.95 * len(latencies)) - 1))
        candidates.append(
            ModelOption(
                config_id=f"{app_id}::{model_name}",
                model_name=model_name,
                rule0_pass_rate=rule0_rate,
                fabrication_rate=fab_count / judged_r0,
                calibrated_pass_rate=cal_rate,
                cost_per_verified_outcome_usd=spend_usd / (n_traces * rule0_rate * cal_rate),
                p95_latency_ms=latencies[p95_idx],
            )
        )
    return compute_pareto_frontier(candidates)


def _compute_hourly_chargeback_and_schedule(
    bundle: ScenarioCorpusBundle,
    summaries: dict[str, SQLTraceEvalSummary],
    hourly_rows: list[HourlyBurndownExportRow],
) -> tuple[list[FocusChargebackRow], ThreePoolChargebackSummary, OffPeakSchedulePlan]:
    app_ids = sorted(summaries)
    raw_hours = [r.timestamp or r.usage_hour for r in hourly_rows]
    if raw_hours:
        parsed_hours = [parse_utc_hour(ts) for ts in raw_hours]
        span_hours = int((max(parsed_hours) - min(parsed_hours)).total_seconds() // 3600) + 1
        grid = contiguous_utc_hours(raw_hours, max_hours=max(168, span_hours))
    else:
        grid = contiguous_utc_hours(["1970-01-01T00:00:00Z"], max_hours=168)

    hour_index = {dt: idx for idx, dt in enumerate(grid)}
    hourly_by_app: dict[str, list[float]] = {app_id: [0.0] * len(grid) for app_id in app_ids}
    hourly_by_app_lane: dict[tuple[str, TrafficLane], list[float]] = {
        (app_id, "prod"): [0.0] * len(grid) for app_id in app_ids
    }
    for row in hourly_rows:
        if row.apphub_application_id in hourly_by_app:
            idx = hour_index.get(parse_utc_hour(row.timestamp or row.usage_hour))
            if idx is not None:
                hourly_by_app[row.apphub_application_id][idx] += row.weighted_burndown_tokens
                lane = traffic_lane_for_finops_type(
                    row.finops_traffic_type or "production_inference"
                )
                lane_series = hourly_by_app_lane.setdefault(
                    (row.apphub_application_id, lane), [0.0] * len(grid)
                )
                lane_series[idx] += row.weighted_burndown_tokens

    hourly_reserved_pt = bundle.reserved_pt_capacity_tokens / len(grid)
    cost_centers = {
        app_id: bundle.app_cost_centers.get(app_id, "UNASSIGNED") for app_id in hourly_by_app
    }
    funded_gsus = {app_id: (10.0 if app_id != "unregistered_app" else 0.0) for app_id in app_ids}
    focus_rows = allocate_focus_hourly_chargeback(
        hourly_burndown_by_app=hourly_by_app,
        app_cost_centers=cost_centers,
        hourly_reserved_pt_capacity_tokens=hourly_reserved_pt,
        reserved_pt_fixed_cost_usd=bundle.reserved_pt_fixed_cost_usd,
        payg_overflow_usd_per_1m_weighted=0.15,
    )
    three_pool = allocate_focus_three_pool_hourly_chargeback(
        hourly_demand_by_app_lane=hourly_by_app_lane,
        app_cost_centers=cost_centers,
        funded_gsus_by_app=funded_gsus,
        hourly_reserved_pt_capacity_tokens=hourly_reserved_pt,
        reserved_pt_fixed_cost_usd=bundle.reserved_pt_fixed_cost_usd,
        paygo_spillover_usd_per_1m_by_app=0.15,
    )

    hourly_totals = [sum(series[h] for series in hourly_by_app.values()) for h in range(len(grid))]
    batch_eval_tokens = max(1.0, sum(hourly_totals) * 0.15)
    off_peak_plan = plan_off_peak_eval_schedule(
        hourly_production_burndown=hourly_totals,
        hourly_reserved_pt_capacity=hourly_reserved_pt,
        total_batch_eval_tokens=batch_eval_tokens,
    )
    return focus_rows, three_pool, off_peak_plan


def _evaluate_bundle(
    bundle: ScenarioCorpusBundle,
    *,
    offline_twin_summaries: dict[str, SQLTraceEvalSummary] | None = None,
    backend: EvalBackend | None = None,
    dynamic_finops: bool = False,
) -> ShowcaseRunArtifacts:
    if not bundle.spans:
        raise ValueError(f"Scenario bundle {bundle.corpus_id!r} contains zero spans.")
    active_backend: EvalBackend = backend or OfflineEvalBackend()
    sme_pairs_arg: dict[str, list[tuple[int, int]]] | None = (
        {app: list(pairs) for app, pairs in bundle.sme_ordinal_pairs_by_app.items()}
        if bundle.sme_ordinal_pairs_by_app
        else None
    )
    sme_conf_arg: dict[str, ConfusionMatrix] | None = (
        dict(bundle.sme_confusion_by_app) if bundle.sme_confusion_by_app else None
    )
    eval_options = TraceEvalOptions(
        judge_outcomes=bundle.judge_outcomes,
        sme_confusion=sme_conf_arg,
        sme_ordinal_pairs=sme_pairs_arg,
        sampling_strata=bundle.sampling_strata or None,
        rubric_id=bundle.rubric_id,
        dual_human_sme_raters=bundle.calibration_provenance == "synthetic_seed",
        sme_dual_rater_scores=(
            {app: list(rows) for app, rows in bundle.sme_dual_rater_scores_by_app.items()}
            if bundle.sme_dual_rater_scores_by_app
            else None
        ),
    )
    summaries_by_key, raw_hourly = active_backend.evaluate_traces_and_burndown(
        bundle.spans,
        options=eval_options,
    )
    summaries = {
        app_id: summary
        for (region, app_id), summary in summaries_by_key.items()
        if region == "local"
    }
    hourly_rows = [mapping_to_hourly_row(r) for r in raw_hourly]
    if not summaries:
        raise ValueError(
            f"Scenario bundle {bundle.corpus_id!r} produced zero application summaries."
        )

    ac2: float | None = next(
        (
            s.gwet_ac2
            for s in summaries.values()
            if s.calibration_status == "CALIBRATED" and s.gwet_ac2 is not None
        ),
        None,
    )
    if ac2 is None:
        ac2 = next(
            (
                s.gwet_ac2
                for s in summaries.values()
                if s.passes_irr_gate is False and s.gwet_ac2 is not None
            ),
            None,
        )
    if ac2 is None:
        ac2 = next((s.gwet_ac2 for s in summaries.values() if s.gwet_ac2 is not None), None)

    pareto = _derive_dynamic_pareto_candidates(bundle, summaries)
    if dynamic_finops:
        eval_roi = _derive_dynamic_eval_roi(bundle, summaries)
    else:
        eval_roi = compute_eval_finops_roi(
            total_production_traces=100_000,
            error_or_sla_tail_rate=0.03,
            canary_sample_rate=0.05,
            judge_cost_per_trace_usd=0.0025,
        )

    target_app = bundle.dilution_target_app_id or next(iter(summaries))
    target_spans = [s for s in bundle.spans if s.resolved_application_id == target_app]
    cache_dilution = diagnose_prefix_cache_dilution(
        spans=target_spans,
        distinct_prompt_variants=bundle.distinct_prompt_variants,
        target_cache_hit_ratio=0.75,
    )

    focus_rows, three_pool, off_peak_plan = _compute_hourly_chargeback_and_schedule(
        bundle, summaries, hourly_rows
    )

    return ShowcaseRunArtifacts(
        corpus_id=bundle.corpus_id,
        summaries=summaries,
        gwet_ac2=ac2,
        eval_roi=eval_roi,
        cache_dilution=cache_dilution,
        pareto=pareto,
        focus_chargeback=tuple(focus_rows),
        three_pool_chargeback=three_pool,
        off_peak_plan=off_peak_plan,
        calibration_provenance=bundle.calibration_provenance,
        finops_model_source=("derived_from_corpus" if dynamic_finops else "illustrative_reference"),
        live_receipt=bundle.live_receipt,
        offline_twin_summaries=offline_twin_summaries,
    )


@functools.lru_cache(maxsize=3)
def _cached_builtin_corpus(corpus: CorpusChoice) -> ShowcaseRunArtifacts:
    default_backend = OfflineEvalBackend()
    if corpus == "retail-2app":
        return _evaluate_bundle(build_retail_2app_bundle(), backend=default_backend)
    if corpus == "golden-4app":
        return _evaluate_bundle(
            build_golden_4app_bundle(), backend=default_backend, dynamic_finops=True
        )
    twin_summaries = _cached_builtin_corpus("retail-2app").summaries
    return _evaluate_bundle(
        load_m2_live_bundle(),
        offline_twin_summaries=twin_summaries,
        backend=default_backend,
    )


def run_showcase_pipeline(
    corpus: CorpusChoice = "m2-live",
    *,
    scenario_file: Path | None = None,
    backend: EvalBackend | None = None,
) -> ShowcaseRunArtifacts:
    """Execute the Tier 1-3 evaluation and FinOps pipeline over the selected corpus."""
    if scenario_file is not None:
        active_backend: EvalBackend = backend or OfflineEvalBackend()
        custom_bundle = load_scenario_bundle(scenario_file)
        return _evaluate_bundle(custom_bundle, backend=active_backend, dynamic_finops=True)

    if corpus not in {"m2-live", "golden-4app", "retail-2app"}:
        raise ValueError(
            f"Unsupported corpus '{corpus}'. Expected m2-live, golden-4app, or retail-2app."
        )
    if backend is None:
        return _cached_builtin_corpus(corpus)

    if corpus == "retail-2app":
        return _evaluate_bundle(build_retail_2app_bundle(), backend=backend)
    if corpus == "golden-4app":
        return _evaluate_bundle(build_golden_4app_bundle(), backend=backend, dynamic_finops=True)
    twin_artifacts = _evaluate_bundle(build_retail_2app_bundle(), backend=backend)
    return _evaluate_bundle(
        load_m2_live_bundle(),
        offline_twin_summaries=twin_artifacts.summaries,
        backend=backend,
    )


def format_demo_json(artifacts: ShowcaseRunArtifacts) -> str:
    """Serialize `ShowcaseRunArtifacts` + deterministic `README.md` KPI table JSON."""
    twin = artifacts.offline_twin_summaries or artifacts.summaries
    kpi_table: dict[str, Any] = {}

    if "order-support-agent" in twin:
        order = twin["order-support-agent"]
        cat = twin.get("catalog-enrichment-agent")
        kpi_table["offline_twin_50_traces"] = {
            "order_support_agent": {
                "total_traces": order.total_traces,
                "sql_rule0_pass_rate": round(order.rule0_pass_rate, 6),
                "raw_judge_pass_rate": (
                    round(order.raw_judge_pass_rate, 6)
                    if order.raw_judge_pass_rate is not None
                    else None
                ),
                "calibrated_pass_rate": (
                    round(order.calibrated_pass_rate, 6)
                    if order.calibrated_pass_rate is not None
                    else None
                ),
                "calibrated_ci_95": (
                    [
                        round(order.calibrated_ci_95_lower, 6),
                        round(order.calibrated_ci_95_upper, 6),
                    ]
                    if order.calibrated_ci_95_lower is not None
                    and order.calibrated_ci_95_upper is not None
                    else None
                ),
                "cost_per_verified_outcome_usd": (
                    round(order.cost_per_verified_outcome_usd, 6)
                    if order.cost_per_verified_outcome_usd is not None
                    else None
                ),
            },
            "unjudged_app_fail_closed": (
                {
                    "apphub_application_id": cat.apphub_application_id,
                    "total_traces": cat.total_traces,
                    "calibration_status": cat.calibration_status,
                    "calibrated_pass_rate": cat.calibrated_pass_rate,
                    "cost_per_verified_outcome_usd": cat.cost_per_verified_outcome_usd,
                }
                if cat is not None
                else None
            ),
            "judge_spend_savings_pct": round(artifacts.eval_roi.savings_pct, 2),
            "baseline_100pct_judge_usd": round(artifacts.eval_roi.baseline_100pct_judge_usd, 2),
            "stratified_3tier_judge_usd": round(artifacts.eval_roi.stratified_3tier_judge_usd, 2),
        }

    if artifacts.live_receipt is not None:
        lr = artifacts.live_receipt
        kyc_sum = artifacts.summaries.get("kyc-address-verification")
        kpi_table["summary_provenance"] = lr.summary_provenance
        kpi_table["live_kyc_280_cases"] = {
            "total_cases": lr.kyc_cohort.total_cases,
            "structural_step1_rejects": lr.kyc_cohort.structural_step1_rejects,
            "po_box_step1_traps_caught": lr.kyc_cohort.po_box_step1_traps_caught,
            "ocr_step1_rejects": lr.kyc_cohort.ocr_step1_rejects,
            "judged_rows": kyc_sum.judged_samples if kyc_sum is not None else None,
            "step2_semantic_traps_caught": lr.kyc_cohort.step2_semantic_traps_caught,
            "step2_semantic_traps_total": lr.kyc_cohort.step2_semantic_traps_total,
            "trap_recall": lr.kyc_cohort.trap_recall,
            "trap_recall_wilson_ci_95": list(lr.kyc_cohort.trap_recall_wilson_ci_95),
            "false_positives": lr.kyc_cohort.false_positives,
            "clean_cases_evaluated": lr.kyc_cohort.clean_cases_evaluated,
            "argon_binary_agreed": lr.kyc_cohort.flash_argon_binary_agreed,
            "argon_calibration_pairs": lr.kyc_cohort.argon_calibration_pairs,
            "gwet_ac2": round(artifacts.gwet_ac2, 4) if artifacts.gwet_ac2 is not None else None,
            "calibrated_pass_rate": (
                round(kyc_sum.calibrated_pass_rate, 4)
                if kyc_sum is not None and kyc_sum.calibrated_pass_rate is not None
                else None
            ),
            "calibrated_ci_95": (
                [
                    round(kyc_sum.calibrated_ci_95_lower, 4),
                    round(kyc_sum.calibrated_ci_95_upper, 4),
                ]
                if kyc_sum is not None
                and kyc_sum.calibrated_ci_95_lower is not None
                and kyc_sum.calibrated_ci_95_upper is not None
                else None
            ),
        }
        kpi_table["live_rfp_cliff_35_cases"] = {
            m.source_mode: {
                "agent_name": m.agent_name,
                "verified_outcomes": m.verified_outcomes,
                "input_tokens": m.input_tokens,
                "ai_cost_per_verified_outcome_usd": m.ai_cost_per_verified_outcome_usd,
                "total_cost_per_verified_outcome_usd": m.total_cost_per_verified_outcome_usd,
            }
            for m in lr.rfp_modalities
        }
        shadow_cohort = next(
            (c for c in lr.attribution_cohorts if c.apphub_application_id == "unregistered_app"),
            None,
        )
        kpi_table["live_skill_18_cases_and_shadow_10"] = {
            "skill_id": lr.skill_lineage.skill_id,
            "day1_version": lr.skill_lineage.day1_version,
            "day2_version": lr.skill_lineage.day2_version,
            "day1_cpvo_usd": lr.skill_lineage.day1_cpvo_usd,
            "day2_cpvo_usd": lr.skill_lineage.day2_cpvo_usd,
            "cpvo_reduction_pct": lr.skill_lineage.cpvo_reduction_pct,
            "day1_human_reviews_per_outcome": lr.skill_lineage.day1_human_reviews_per_outcome,
            "day2_human_reviews_per_outcome": lr.skill_lineage.day2_human_reviews_per_outcome,
            "day2_in_policy_auto_approved": lr.skill_lineage.day2_in_policy_auto_approved,
            "day2_in_policy_total": lr.skill_lineage.day2_in_policy_total,
            "day2_out_of_policy_escalated": lr.skill_lineage.day2_out_of_policy_escalated,
            "day2_out_of_policy_total": lr.skill_lineage.day2_out_of_policy_total,
            "unregistered_shadow_attribution_coverage_pct": (
                shadow_cohort.attribution_coverage_pct if shadow_cohort is not None else None
            ),
        }

    payload = {
        "corpus_id": artifacts.corpus_id,
        "kpi_table": kpi_table,
        "artifacts": artifacts.model_dump(mode="json"),
    }
    return json.dumps(payload, indent=2, sort_keys=True)


def _render_live_receipt_markdown(
    receipt: LiveFleetReceipt,
    *,
    has_calibrated_app: bool = False,
) -> str:
    kyc = receipt.kyc_cohort
    step1_total = (
        kyc.structural_step1_rejects + kyc.po_box_step1_traps_caught + kyc.ocr_step1_rejects
    )
    if has_calibrated_app:
        rfp_parts = "; ".join(
            f"`{m.source_mode}` (`{m.verified_outcomes}` outcomes, AI `${m.ai_cost_per_verified_outcome_usd:.5f}`/outcome, total `${m.total_cost_per_verified_outcome_usd:.5f}`/outcome)"
            for m in receipt.rfp_modalities
        )
        sl = receipt.skill_lineage
        skill_line = (
            f"- **Skill Lineage (`{sl.skill_id}`):** `{sl.day1_version}` (`${sl.day1_cpvo_usd:.5f}`/outcome) -> "
            f"`{sl.day2_version}` (`${sl.day2_cpvo_usd:.6f}`/outcome, `{sl.cpvo_reduction_pct:.1f}%` CPVO reduction; "
            f"human reviews `{sl.day1_human_reviews_per_outcome:.2f}` -> `{sl.day2_human_reviews_per_outcome:.2f}`/outcome)\n"
        )
    else:
        rfp_parts = "; ".join(
            f"`{m.source_mode}` (`{m.verified_outcomes}` rules-only closed outcomes, `{m.input_tokens:,}` input tokens; calibrated CPVO `NULL`)"
            for m in receipt.rfp_modalities
        )
        sl = receipt.skill_lineage
        skill_line = (
            f"- **Skill Lineage (`{sl.skill_id}`):** `{sl.day1_version}` -> `{sl.day2_version}` "
            f"(calibrated CPVO `NULL` — 0 calibrated apps in corpus; "
            f"human reviews `{sl.day1_human_reviews_per_outcome:.2f}` -> `{sl.day2_human_reviews_per_outcome:.2f}`/outcome)\n"
        )
    attr_parts = "; ".join(
        f"`{c.apphub_application_id}` (`{c.attributed_traces}/{c.total_traces}` attributed, `${c.attributed_spend_usd + c.unattributed_spend_usd:.5f}`, `{c.attribution_coverage_pct:.1f}%`)"
        for c in receipt.attribution_cohorts
    )
    outcome_label = (
        "closed outcomes" if has_calibrated_app else "rules-only closed outcomes (not calibrated)"
    )
    return (
        f"\n## 5. Reconstructed Fleet Cohort Receipts (`{receipt.run_id}`)\n\n"
        f"- **Provenance & Scope:** `{receipt.summary_provenance}` (`{receipt.labeled_fleet_cases}` labeled cases, "
        f"`{receipt.cumulative_closed_outcomes}` {outcome_label}, `{receipt.cumulative_allspans_count}` spans; "
        f"lag p50 `{receipt.allspans_ingestion_lag_p50_ms:.0f} ms`, p95 `{receipt.allspans_ingestion_lag_p95_ms:,.0f} ms`)\n"
        f"- **KYC Funnel (`{kyc.total_cases}` cases):** `{kyc.structural_step1_rejects}` structural + "
        f"`{kyc.po_box_step1_traps_caught}` PO Box + `{kyc.ocr_step1_rejects}` OCR = `{step1_total}` `0`-token Step-1 rejects; "
        f"`{kyc.step2_semantic_traps_caught}/{kyc.step2_semantic_traps_total}` Step-2 traps caught "
        f"(`{kyc.trap_recall * 100:.1f}%`, `{kyc.false_positives}/{kyc.clean_cases_evaluated}` false positives, "
        f"`{kyc.flash_argon_binary_agreed}/{kyc.argon_calibration_pairs}` Flash-vs-Argon)\n"
        f"- **Benefits RFP Modalities:** {rfp_parts}\n"
        f"{skill_line}"
        f"- **Attribution Cohorts:** {attr_parts}\n"
    )


def render_markdown_report(artifacts: ShowcaseRunArtifacts) -> str:
    """Format a concise Markdown executive scorecard dynamically over `artifacts.summaries`."""
    summary_lines = "\n".join(
        f"| `{s.apphub_application_id}` | {s.total_traces} | {s.rule0_pass_rate * 100:.1f}% | "
        f"`{s.calibration_status}` | {format_raw_judge_pass(s)} | {format_calibrated_pass(s)} | "
        f"{s.total_weighted_burndown_tokens:,.0f} | ${s.total_spend_usd:.4f} | "
        f"{format_cpvo_usd(s.cost_per_verified_outcome_usd)} |"
        for s in artifacts.summaries.values()
    )
    primary_cal = next(
        (
            s
            for s in artifacts.summaries.values()
            if s.calibration_status == "CALIBRATED" and s.calibrated_pass_rate is not None
        ),
        None,
    )
    primary_gate: bool | None
    if primary_cal is not None:
        primary_gate = primary_cal.passes_irr_gate
    elif any(s.passes_irr_gate is False for s in artifacts.summaries.values()):
        primary_gate = False
    else:
        primary_gate = None
    irr_val, irr_caption, _ = format_irr_gate_verdict(
        artifacts.gwet_ac2,
        primary_gate,
    )
    provenance_note = ""
    if artifacts.calibration_provenance != "human_sme_verified":
        prov_label = (
            "model-vs-model Flash/Argon proxy ratings"
            if artifacts.calibration_provenance == "model_vs_model_proxy"
            else "deterministic synthetic ratings fixture"
        )
        provenance_note = (
            f"\n- **Calibration Provenance:** `{artifacts.calibration_provenance}` ({prov_label}; "
            "0 blind dual-human SME sheets collected yet; production gates stay fail-closed under `ADR-049`)"
        )
    blank_text = format_blank_scores_note(artifacts.summaries, artifacts.calibration_provenance)
    blank_note = f"\n- **Why Scores Are Blank:** {blank_text}" if blank_text else ""

    roi = artifacts.eval_roi
    dil = artifacts.cache_dilution
    rec = artifacts.pareto.recommended_default
    rec_line = (
        f"`{rec.config_id}` (`{rec.model_name}`, CPVO `${rec.cost_per_verified_outcome_usd:.4f}`)"
        if rec is not None
        else "`none` (`NULL` - no candidate passed zero-fabrication and Rule-0 gates)"
    )

    if artifacts.three_pool_chargeback is not None:
        tp = artifacts.three_pool_chargeback
        chargeback_section = (
            "## 4. FOCUS 1.2 Three-Pool Chargeback & Off-Peak PT Water-Filling\n\n"
            "| Allocation Owner | Cost Center | Lane | Weighted Burndown | Pool 1 Active PT | "
            "Pool 2 Backfill PT | Pool 2 Idle PT | Pool 3 Spillover | Total Allocated |\n"
            "| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |\n"
            + "\n".join(
                f"| `{r.apphub_application_id}` | `{r.cost_center}` | `{r.traffic_lane}` | "
                f"{r.weighted_burndown_tokens:,.0f} | ${r.pool1_active_pt_usd:.2f} | "
                f"${r.pool2_waterfill_pt_usd:.2f} | ${r.pool2_unutilized_idle_usd:.2f} | "
                f"${r.pool3_involuntary_spillover_usd + r.pool3_tenant_burst_spillover_usd:.2f} | "
                f"${r.total_allocated_usd:.2f} |"
                for r in tp.rows
            )
            + f"\n\n- **Three-Pool Reconciliation:** Fixed PT `${tp.reserved_pt_fixed_cost_usd:.2f}` + "
            f"PayGo spillover `${tp.total_paygo_spillover_usd:.2f}` = `${tp.total_allocated_usd:.2f}` "
            f"(drift `${tp.reconciliation_drift_usd:.4f}`)."
        )
    else:
        focus_lines = "\n".join(
            f"| `{row.apphub_application_id}` | `{row.cost_center}` | "
            f"{row.weighted_burndown_tokens:,.0f} | {row.utilization_share * 100:.1f}% | "
            f"${row.utilized_pt_cost_usd:.2f} | ${row.unutilized_idle_capacity_tax_usd:.2f} | "
            f"${row.payg_overflow_cost_usd:.2f} | ${row.total_allocated_cost_usd:.2f} |"
            for row in artifacts.focus_chargeback
        )
        chargeback_section = (
            "## 4. FOCUS 1.2 Provisioned Throughput Chargeback & Off-Peak PT Water-Filling\n\n"
            "| Allocation Owner | Cost Center | Weighted Burndown | Demand / Idle Ratio | "
            "Utilized PT | Idle Capacity Tax | PAYG Overflow | Total Allocated |\n"
            "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |\n" + focus_lines
        )

    live_section = (
        _render_live_receipt_markdown(
            artifacts.live_receipt,
            has_calibrated_app=primary_cal is not None,
        )
        if artifacts.live_receipt is not None
        else ""
    )

    model_source_tag = (
        "illustrative model derived from corpus traces"
        if artifacts.finops_model_source == "derived_from_corpus"
        else "illustrative reference model"
    )
    return f"""# BQ Eval & FinOps Executive Scorecard (`bq-eval`, Corpus `{artifacts.corpus_id}`)

## 1. Tier 1-3 Application Quality & Cost per Verified Outcome (`CPVO`)

| Application ID | Traces | Rule 0 Pass (Rules-Only) | Calibration Status | Raw Judge | Rogan-Gladen Calibrated | Weighted Burndown | Total Spend | CPVO |
| :--- | ---: | ---: | :--- | ---: | :--- | ---: | ---: | ---: |
{summary_lines}

- **Rules-Only vs. Calibrated Outcomes:** `Rule 0 Pass` is a deterministic rules-only count (`0` LLM tokens), separate from calibrated verified outcomes (which stay `NULL` unless an application is `CALIBRATED`).
- **Inter-Rater Reliability (`Gwet's AC2`):** `{irr_val}` ({irr_caption}){provenance_note}{blank_note}

## 2. 3-Tier Evaluation Funnel FinOps ROI (`{roi.total_production_traces:,}` Production Traces — {model_source_tag})

- **Baseline (`100%` LLM-as-a-Judge):** `${roi.baseline_100pct_judge_usd:,.2f}` (`{roi.total_production_traces:,}` judge calls)
- **3-Tier Stratified Funnel (`5%` Canary + `100%` Error/SLA-Tail):** `${roi.stratified_3tier_judge_usd:,.2f}` (`{roi.tier2_total_judged_traces:,}` judge calls)
- **Illustrative Net Evaluation Savings:** **`${roi.net_savings_usd:,.2f}` (`{roi.savings_pct:.1f}%` modeled reduction)**

## 3. Prefix-Cache Hit Ratio & Zero-Fabrication Pareto Frontier ({model_source_tag})

- **Observed Prefix-Cache Hit Ratio (`{dil.apphub_application_id}`):** `{dil.observed_cache_hit_ratio * 100:.1f}%` across `{dil.distinct_prompt_variants}` prompt variants (target `{dil.target_cache_hit_ratio * 100:.1f}%`)
- **Action:** {dil.recommendation}
- **Recommended Default Routing (`fabrication_rate = 0.0%` Gate):** {rec_line}

{chargeback_section}

- **Off-Peak PT Batch-Eval Coverage:** `{artifacts.off_peak_plan.zero_marginal_cost_coverage_pct:.1f}%` of `{artifacts.off_peak_plan.total_batch_eval_tokens_requested:,.0f}` batch eval tokens scheduled into zero-marginal-cost PT valleys (illustrative savings `${artifacts.off_peak_plan.avoided_payg_cost_usd:.2f}`).
{live_section}"""
