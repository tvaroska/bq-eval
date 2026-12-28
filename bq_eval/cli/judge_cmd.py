"""CLI Subparser & Runner for `bq-eval judge-sql` (SQL Generation & Pre-Flight Explain)."""

from __future__ import annotations

import argparse

from bq_eval.core.contract.pricing import MANAGED_EVALUATE_AGENT_METRICS
from bq_eval.core.engine.judge_explain import (
    JudgeExplainSpec,
    estimate_judge_batch_cost,
    format_judge_explain_text,
)
from bq_eval.core.engine.sql_eval import (
    MultiRubricJudgeConfig,
    build_ai_evaluate_agent_sql,
    build_ai_generate_table_judge_sql,
    build_ai_generate_table_multi_rubric_judge_sql,
)

__all__ = ["register_judge_sql_subparser", "run_judge_sql_command"]


def register_judge_sql_subparser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """Register `bq-eval judge-sql` parser options for SQL generation and pre-flight explain."""
    sql_p = subparsers.add_parser(
        "judge-sql",
        help="Generate stratified BigQuery judge SQL (AI.GENERATE_TABLE or Preview AI.EVALUATE_AGENT).",
    )
    sql_p.add_argument(
        "--engine",
        choices=("generate-table", "evaluate-agent"),
        default="generate-table",
        help="Judge SQL engine: generate-table (4-pt rubrics) or evaluate-agent (Preview managed metrics).",
    )
    sql_p.add_argument("--project-id", default="enterprise-ai-prod", help="GCP Project ID.")
    sql_p.add_argument("--dataset-id", default="agent_eval", help="BigQuery Dataset ID.")
    sql_p.add_argument(
        "--rubric-id",
        default="groundedness_4pt_v1",
        help="Canonical 4-point ordinal rubric ID (for --engine generate-table).",
    )
    sql_p.add_argument(
        "--rubric-ids",
        default=None,
        help="Comma-separated rubric IDs for single-pass coalesced multi-rubric judging.",
    )
    sql_p.add_argument(
        "--judge-model",
        choices=("gemini-3.8-flash", "gemini-4-argon"),
        default=None,
        help="Optional autorater model override for --engine generate-table (defaults to rubric setting).",
    )
    sql_p.add_argument(
        "--judge-model-snapshot-id",
        default=None,
        help="Optional pinned judge model snapshot ID stamped into eval_results.",
    )
    sql_p.add_argument(
        "--eval-view",
        default="v_eval_agent_turns",
        help="Gold AgentData turn view name over Silver traces/payloads (for --engine evaluate-agent).",
    )
    sql_p.add_argument(
        "--managed-metrics",
        default=None,
        help="Comma-separated Preview AI.EVALUATE_AGENT managed metric names (for --engine evaluate-agent).",
    )
    sql_p.add_argument(
        "--canary-pct",
        type=int,
        default=None,
        help="Canary sampling percentage for healthy traces (defaults to 5 for generate-table, 10 for evaluate-agent).",
    )
    sql_p.add_argument(
        "--run-id",
        default=None,
        help="Optional fleet run_id filter against fleet_case_outcomes.",
    )
    sql_p.add_argument(
        "--include-rule0-failures",
        action="store_true",
        help="Include traces failing Rule 0 / Step-1 checks in judge-sql (default: routine mode skips them).",
    )
    sql_p.add_argument(
        "--gold-lookback-hours",
        type=int,
        default=720,
        help="Lookback window in hours for Silver trace_payloads (default: 720).",
    )
    sql_p.add_argument(
        "--failure-first-sampling",
        action="store_true",
        help="When an app exceeds 75%% Rule-0 pass, route 100%% of Rule-0 failures and bimodal non-tail cases ahead of canary sampling.",
    )
    sql_p.add_argument(
        "--source-region",
        default=None,
        help="Optional regional perimeter identifier matched against allowed_models.region (matches quota_guard.sql).",
    )
    sql_p.add_argument(
        "--explain",
        action="store_true",
        help="Print pre-flight token, cliff, and USD cost plan instead of raw SQL.",
    )
    sql_p.add_argument(
        "--est-traces",
        type=int,
        default=1000,
        help="Estimated total eligible traces in window for --explain (default: 1000).",
    )
    sql_p.add_argument(
        "--est-tail-traces",
        type=int,
        default=50,
        help="Estimated 100%%-sampled tail traces in window for --explain (default: 50).",
    )
    sql_p.add_argument(
        "--est-trace-tokens",
        type=int,
        default=2500,
        help="Estimated mean untrusted payload tokens per trace for --explain (default: 2500).",
    )
    sql_p.add_argument(
        "--flex",
        action="store_true",
        help="Apply 0.5x DEFERRED/OFFPEAK/legacy FLEX PayGo pricing multiplier in --explain output.",
    )


def _parse_rubric_ids(args: argparse.Namespace) -> tuple[str, ...]:
    if args.rubric_ids:
        parsed = tuple(item.strip() for item in str(args.rubric_ids).split(",") if item.strip())
        if not parsed:
            raise ValueError("--rubric-ids must specify at least one rubric_id.")
        return parsed
    return (str(args.rubric_id),)


def run_judge_sql_command(args: argparse.Namespace) -> int:
    """Execute `bq-eval judge-sql` for SQL generation or pre-flight `--explain`."""
    if args.engine == "evaluate-agent":
        if args.explain:
            raise ValueError("--explain is supported only with --engine generate-table.")
        metrics = (
            tuple(m.strip() for m in args.managed_metrics.split(",") if m.strip())
            if args.managed_metrics
            else MANAGED_EVALUATE_AGENT_METRICS
        )
        canary_pct = 10 if args.canary_pct is None else args.canary_pct
        print(
            build_ai_evaluate_agent_sql(
                project_id=args.project_id,
                dataset_id=args.dataset_id,
                eval_view=args.eval_view,
                managed_metrics=metrics,
                canary_sample_pct=canary_pct,
                run_id=args.run_id,
                judge_model_snapshot_id=args.judge_model_snapshot_id,
            )
        )
        return 0

    canary_pct = 5 if args.canary_pct is None else args.canary_pct
    rubric_ids = _parse_rubric_ids(args)
    if args.explain:
        plan = estimate_judge_batch_cost(
            JudgeExplainSpec(
                rubric_ids=rubric_ids,
                judge_model=args.judge_model,
                canary_sample_pct=canary_pct,
                total_traces=args.est_traces,
                tail_traces=args.est_tail_traces,
                mean_trace_tokens=args.est_trace_tokens,
                flex_tier=bool(args.flex),
                judge_model_snapshot_id=args.judge_model_snapshot_id,
            )
        )
        print(format_judge_explain_text(plan))
        return 0

    if len(rubric_ids) > 1:
        sql = build_ai_generate_table_multi_rubric_judge_sql(
            MultiRubricJudgeConfig(
                project_id=args.project_id,
                rubric_ids=rubric_ids,
                dataset_id=args.dataset_id,
                canary_sample_pct=canary_pct,
                run_id=args.run_id,
                judge_model=args.judge_model,
                include_rule0_failures=bool(args.include_rule0_failures),
                judge_model_snapshot_id=args.judge_model_snapshot_id,
                gold_lookback_hours=int(getattr(args, "gold_lookback_hours", 720)),
                failure_first_sampling=bool(getattr(args, "failure_first_sampling", False)),
                source_region=getattr(args, "source_region", None),
            )
        )
    else:
        sql = build_ai_generate_table_judge_sql(
            project_id=args.project_id,
            dataset_id=args.dataset_id,
            rubric_id=rubric_ids[0],
            canary_sample_pct=canary_pct,
            run_id=args.run_id,
            judge_model=args.judge_model,
            include_rule0_failures=bool(args.include_rule0_failures),
            judge_model_snapshot_id=args.judge_model_snapshot_id,
            gold_lookback_hours=int(getattr(args, "gold_lookback_hours", 720)),
            failure_first_sampling=bool(getattr(args, "failure_first_sampling", False)),
            source_region=getattr(args, "source_region", None),
        )
    print(sql)
    return 0
