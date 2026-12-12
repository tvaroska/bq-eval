"""Pre-flight Judge SQL Token, Long-Context Cliff, and Cost Estimator."""

from __future__ import annotations

import math
from dataclasses import dataclass

from bq_eval.core.contract.otel import LONG_CONTEXT_THRESHOLD_TOKENS
from bq_eval.core.contract.pricing import DEFAULT_MODEL_SKUS, ModelPricingSKU, normalize_model_name
from bq_eval.core.contract.rubrics import CANONICAL_RUBRICS, build_autorater_system_prompt
from bq_eval.core.engine.sql_eval import build_combined_autorater_system_prompt

__all__ = [
    "JudgeExplainPlan",
    "JudgeExplainSpec",
    "estimate_judge_batch_cost",
    "format_judge_explain_text",
]


@dataclass(frozen=True)
class JudgeExplainSpec:
    """Inputs for pre-flight judge token, cliff, and cost estimation."""

    rubric_ids: tuple[str, ...]
    judge_model: str | None = None
    canary_sample_pct: int = 5
    total_traces: int = 1000
    tail_traces: int = 50
    mean_trace_tokens: int = 2500
    max_output_tokens: int = 2048
    thinking_tokens: int = 128
    flex_tier: bool = False
    judge_model_snapshot_id: str | None = None


@dataclass(frozen=True)
class JudgeExplainPlan:
    """Estimated pre-flight tokens, cliff risks, and USD spend before judge dispatch."""

    judge_model: str
    rubric_ids: tuple[str, ...]
    estimated_selected_traces: int
    separate_input_tokens: int
    coalesced_input_tokens: int
    saved_input_tokens: int
    saved_input_pct: float
    estimated_output_tokens: int
    estimated_thinking_tokens: int
    separate_tokens_per_call: int
    coalesced_tokens_per_call: int
    hits_long_context_cliff: bool
    separate_cost_usd: float
    coalesced_cost_usd: float
    notes: tuple[str, ...]


def _resolve_explain_model(rubric_ids: tuple[str, ...], judge_model: str | None) -> str:
    if not rubric_ids:
        raise ValueError("At least one rubric_id is required for judge explain.")
    unknown = [rid for rid in rubric_ids if rid not in CANONICAL_RUBRICS]
    if unknown:
        raise ValueError(f"Unknown rubric_id(s): {unknown}")
    if len(set(rubric_ids)) != len(rubric_ids):
        raise ValueError(f"Duplicate rubric_id values are not allowed: {rubric_ids}")
    resolved_models = {judge_model or CANONICAL_RUBRICS[rid].judge_model for rid in rubric_ids}
    if len(resolved_models) != 1:
        raise ValueError(
            "Coalesced multi-rubric explain requires one shared judge_model; "
            f"got {sorted(resolved_models)}."
        )
    selected = next(iter(resolved_models))
    norm = normalize_model_name(selected)
    if norm not in DEFAULT_MODEL_SKUS:
        raise ValueError(f"Unknown judge pricing SKU for model {selected!r} ({norm!r}).")
    return selected


@dataclass(frozen=True)
class _PriceBatchUsage:
    input_tokens: int
    output_tokens: int
    thinking_tokens: int
    tokens_per_call: int
    flex_tier: bool


def _price_batch_usd(sku: ModelPricingSKU, usage: _PriceBatchUsage) -> float:
    multiplier = sku.flex_paygo_multiplier if usage.flex_tier else 1.0
    is_cliff = (
        sku.long_context_threshold_tokens is not None
        and usage.tokens_per_call > sku.long_context_threshold_tokens
    )
    in_rate = sku.long_context_input_usd_per_1m if is_cliff else sku.input_usd_per_1m
    out_rate = sku.long_context_output_usd_per_1m if is_cliff else sku.output_usd_per_1m
    usd = (
        (usage.input_tokens / 1_000_000.0) * in_rate
        + ((usage.output_tokens + usage.thinking_tokens) / 1_000_000.0) * out_rate
    ) * multiplier
    return round(usd, 6)


def estimate_judge_batch_cost(spec: JudgeExplainSpec) -> JudgeExplainPlan:
    """Estimate selected traces, prompt prefill savings, cliff risk, and USD cost before running SQL.

    Inputs: validated `JudgeExplainSpec` with rubric IDs, traffic counts, and token assumptions.
    Returns: deterministic `JudgeExplainPlan` comparing separate vs. coalesced multi-rubric judging.
    """
    if spec.total_traces < 0 or spec.tail_traces < 0 or spec.mean_trace_tokens < 0:
        raise ValueError("Trace and token counts must be non-negative.")
    if spec.tail_traces > spec.total_traces:
        raise ValueError("tail_traces cannot exceed total_traces.")
    if not (1 <= spec.canary_sample_pct <= 100):
        raise ValueError("canary_sample_pct must be between 1 and 100.")
    if spec.max_output_tokens <= 0 or spec.thinking_tokens < 0:
        raise ValueError("max_output_tokens must be positive and thinking_tokens non-negative.")

    selected_model = _resolve_explain_model(spec.rubric_ids, spec.judge_model)
    sku = DEFAULT_MODEL_SKUS[normalize_model_name(selected_model)]
    healthy_pool = spec.total_traces - spec.tail_traces
    canary_selected = math.ceil(healthy_pool * (spec.canary_sample_pct / 100.0))
    selected_traces = min(spec.total_traces, spec.tail_traces + canary_selected)

    single_sys_tokens = [
        max(1, len(build_autorater_system_prompt(CANONICAL_RUBRICS[rid])) // 4)
        for rid in spec.rubric_ids
    ]
    combined_sys_tokens = max(
        1,
        len(build_combined_autorater_system_prompt(spec.rubric_ids, judge_model=selected_model))
        // 4,
    )

    per_trace_separate_in = sum(sys_t + spec.mean_trace_tokens for sys_t in single_sys_tokens)
    per_trace_coalesced_in = combined_sys_tokens + spec.mean_trace_tokens
    separate_in = selected_traces * per_trace_separate_in
    coalesced_in = selected_traces * per_trace_coalesced_in
    saved_in = max(0, separate_in - coalesced_in)
    saved_pct = round((saved_in / separate_in) * 100.0, 2) if separate_in > 0 else 0.0

    n_rubrics = len(spec.rubric_ids)
    est_out_per_rubric = min(spec.max_output_tokens, 256)
    est_out_total = selected_traces * n_rubrics * est_out_per_rubric
    est_think_total = selected_traces * n_rubrics * spec.thinking_tokens

    sep_max_call = max(single_sys_tokens) + spec.mean_trace_tokens
    coal_call = per_trace_coalesced_in
    hits_cliff = max(sep_max_call, coal_call) > LONG_CONTEXT_THRESHOLD_TOKENS

    sep_usd = _price_batch_usd(
        sku,
        _PriceBatchUsage(
            input_tokens=separate_in,
            output_tokens=est_out_total,
            thinking_tokens=est_think_total,
            tokens_per_call=sep_max_call,
            flex_tier=spec.flex_tier,
        ),
    )
    coal_usd = _price_batch_usd(
        sku,
        _PriceBatchUsage(
            input_tokens=coalesced_in,
            output_tokens=est_out_total,
            thinking_tokens=est_think_total,
            tokens_per_call=coal_call,
            flex_tier=spec.flex_tier,
        ),
    )

    notes: list[str] = [
        "Tokens estimated at ~4 chars/token; BigQuery dry-run returns 0 B on federated Lakehouse/Iceberg tables."
    ]
    if hits_cliff:
        notes.append(
            f"LONG_CONTEXT_CLIFF: prompt tokens/call exceed {LONG_CONTEXT_THRESHOLD_TOKENS:,}; 2x cliff pricing applies."
        )
    if spec.judge_model_snapshot_id is None:
        notes.append(
            "SNAPSHOT_NOT_PINNED: runtime relies on full_response.$.modelVersion; pass --judge-model-snapshot-id to lock calibration provenance."
        )
    return JudgeExplainPlan(
        judge_model=selected_model,
        rubric_ids=spec.rubric_ids,
        estimated_selected_traces=selected_traces,
        separate_input_tokens=separate_in,
        coalesced_input_tokens=coalesced_in,
        saved_input_tokens=saved_in,
        saved_input_pct=saved_pct,
        estimated_output_tokens=est_out_total,
        estimated_thinking_tokens=est_think_total,
        separate_tokens_per_call=sep_max_call,
        coalesced_tokens_per_call=coal_call,
        hits_long_context_cliff=hits_cliff,
        separate_cost_usd=sep_usd,
        coalesced_cost_usd=coal_usd,
        notes=tuple(notes),
    )


def format_judge_explain_text(plan: JudgeExplainPlan) -> str:
    """Render a concise human-readable pre-flight judge execution and cost plan."""
    rubrics_csv = ", ".join(plan.rubric_ids)
    lines = [
        f"BQ Eval Judge Pre-Flight Plan (model={plan.judge_model}, rubrics={len(plan.rubric_ids)}: {rubrics_csv})",
        f"  Selected traces (tail + canary): {plan.estimated_selected_traces:,}",
        f"  Tokens/call (separate max vs coalesced): {plan.separate_tokens_per_call:,} vs {plan.coalesced_tokens_per_call:,}",
        f"  Input tokens (separate vs coalesced):    {plan.separate_input_tokens:,} vs {plan.coalesced_input_tokens:,} (saved {plan.saved_input_tokens:,} / {plan.saved_input_pct:.2f}%)",
        f"  Est. output + thinking tokens:           {plan.estimated_output_tokens:,} + {plan.estimated_thinking_tokens:,}",
        f"  Est. USD (separate vs coalesced):        ${plan.separate_cost_usd:.6f} vs ${plan.coalesced_cost_usd:.6f}",
        f"  Long-context >200K cliff triggered:      {'YES' if plan.hits_long_context_cliff else 'no'}",
    ]
    for note in plan.notes:
        lines.append(f"  Note: {note}")
    return "\n".join(lines)
