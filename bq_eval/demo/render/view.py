"""Typed, pure-view presentation models and page builder for the GM3 Light Workbench.

Separates view construction from HTML serialization so every numeric cell, calibration
badge, and fail-closed `NULL` string is deterministically testable without engine imports.
"""

from __future__ import annotations

from bq_eval.demo.contract.results import ShowcaseRunArtifacts
from bq_eval.demo.render.cards import (
    build_calibration_provenance_banner,
    build_chargeback_card,
    build_live_receipt_cards,
    build_pareto_table,
    build_summaries_table,
)
from bq_eval.demo.render.models import (
    BadgeTone as BadgeTone,
)
from bq_eval.demo.render.models import (
    BadgeView as BadgeView,
)
from bq_eval.demo.render.models import (
    BannerView as BannerView,
)
from bq_eval.demo.render.models import (
    CardView as CardView,
)
from bq_eval.demo.render.models import (
    CellView as CellView,
)
from bq_eval.demo.render.models import (
    ColumnHeaderView as ColumnHeaderView,
)
from bq_eval.demo.render.models import (
    KpiCardView as KpiCardView,
)
from bq_eval.demo.render.models import (
    PageView as PageView,
)
from bq_eval.demo.render.models import (
    TableView as TableView,
)
from bq_eval.demo.render.models import (
    TabView as TabView,
)
from bq_eval.demo.render.models import (
    format_calibrated_pass as format_calibrated_pass,
)
from bq_eval.demo.render.models import (
    format_cpvo_usd as format_cpvo_usd,
)
from bq_eval.demo.render.models import (
    format_irr_gate_verdict as format_irr_gate_verdict,
)
from bq_eval.demo.render.models import (
    format_raw_judge_pass as format_raw_judge_pass,
)


def _calibration_kpi_card(artifacts: ShowcaseRunArtifacts) -> KpiCardView:
    calibrated_primary = next(
        (
            s
            for s in artifacts.summaries.values()
            if s.calibration_status == "CALIBRATED" and s.calibrated_pass_rate is not None
        ),
        None,
    )
    if calibrated_primary is None or calibrated_primary.calibrated_pass_rate is None:
        return KpiCardView(
            label="Calibrated True Pass Rate",
            value="NULL (Fail-Closed)",
            caption="No calibrated application in corpus (fail-closed)",
            badge=BadgeView(label="FAIL-CLOSED", tone="warn"),
        )

    cal_val = f"{calibrated_primary.calibrated_pass_rate * 100:.2f}%"
    if (
        calibrated_primary.calibrated_ci_95_lower is not None
        and calibrated_primary.calibrated_ci_95_upper is not None
    ):
        cal_cap = (
            f"{calibrated_primary.apphub_application_id} · 95% CI "
            f"[{calibrated_primary.calibrated_ci_95_lower * 100:.2f}%, "
            f"{calibrated_primary.calibrated_ci_95_upper * 100:.2f}%]"
        )
    else:
        cal_cap = f"{calibrated_primary.apphub_application_id} · Rogan-Gladen calibrated"

    if artifacts.calibration_provenance == "model_vs_model_proxy":
        cal_badge = BadgeView(label="PROXY LABELS (0 SME SHEETS)", tone="warn")
    elif artifacts.calibration_provenance == "synthetic_seed":
        cal_badge = BadgeView(label="SYNTHETIC SEED (0 SME SHEETS)", tone="warn")
    else:
        cal_badge = BadgeView(label="CALIBRATED", tone="ok")
    return KpiCardView(
        label="Calibrated True Pass Rate",
        value=cal_val,
        caption=cal_cap,
        badge=cal_badge,
    )


def _irr_kpi_card(artifacts: ShowcaseRunArtifacts) -> KpiCardView:
    calibrated_primary = next(
        (
            s
            for s in artifacts.summaries.values()
            if s.calibration_status == "CALIBRATED" and s.calibrated_pass_rate is not None
        ),
        None,
    )
    primary_passes_gate: bool | None
    if calibrated_primary is not None:
        primary_passes_gate = calibrated_primary.passes_irr_gate
    elif any(s.passes_irr_gate is False for s in artifacts.summaries.values()):
        primary_passes_gate = False
    else:
        primary_passes_gate = None

    irr_val, irr_cap, irr_tone = format_irr_gate_verdict(artifacts.gwet_ac2, primary_passes_gate)
    if primary_passes_gate is True and artifacts.calibration_provenance == "model_vs_model_proxy":
        return KpiCardView(
            label="Ordinal IRR (Gwet's AC2)",
            value=irr_val,
            caption="Flash-vs-Argon proxy PASS (0 human SME sheets — ADR-049 prod fail-closed)",
            badge=BadgeView(label="PROXY ONLY", tone="warn"),
        )
    if primary_passes_gate is True and artifacts.calibration_provenance == "synthetic_seed":
        return KpiCardView(
            label="Ordinal IRR (Gwet's AC2)",
            value=irr_val,
            caption="Synthetic seed PASS (0 human SME sheets — ADR-049 prod fail-closed)",
            badge=BadgeView(label="SYNTHETIC", tone="warn"),
        )
    return KpiCardView(
        label="Ordinal IRR (Gwet's AC2)",
        value=irr_val,
        caption=irr_cap,
        badge=BadgeView(
            label="PASS" if irr_tone == "ok" else ("FAIL" if irr_tone == "err" else "UNJUDGED"),
            tone=irr_tone,
        ),
    )


def build_showcase_page_view(
    artifacts: ShowcaseRunArtifacts,
    *,
    live_api: bool = False,
) -> PageView:
    """Construct the complete 4-tab `PageView` from `ShowcaseRunArtifacts`."""
    roi = artifacts.eval_roi
    dil = artifacts.cache_dilution
    plan = artifacts.off_peak_plan

    kpi_cards = (
        _calibration_kpi_card(artifacts),
        KpiCardView(
            label="3-Tier Eval FinOps Savings",
            value=f"{roi.savings_pct:.1f}%",
            caption=(
                f"${roi.net_savings_usd:,.2f} saved vs. ${roi.baseline_100pct_judge_usd:,.2f} "
                f"({roi.tier2_total_judged_traces:,}/{roi.total_production_traces:,} judged)"
            ),
            badge=BadgeView(label="TIERED FUNNEL", tone="info"),
        ),
        _irr_kpi_card(artifacts),
        KpiCardView(
            label="Off-Peak PT Valley Coverage",
            value=f"{plan.zero_marginal_cost_coverage_pct:.1f}%",
            caption=(
                f"{plan.scheduled_in_free_pt_valley_tokens:,.0f}/"
                f"{plan.total_batch_eval_tokens_requested:,.0f} tokens (${plan.avoided_payg_cost_usd:.2f} saved)"
            ),
            badge=BadgeView(label="WATER-FILLING", tone="ok"),
        ),
    )

    quality_cards: list[CardView] = [
        CardView(
            title=f"Application Quality & Cost per Verified Outcome ({artifacts.corpus_id})",
            subtitle=(
                "Evaluated inside each regional perimeter: deterministic SQL gates on 100% of traces, "
                "stratum-weighted Rogan-Gladen calibration, and text-free Gold Hub rollups."
            ),
            table=build_summaries_table(artifacts.summaries),
            banner=build_calibration_provenance_banner(artifacts.calibration_provenance),
        )
    ]
    if artifacts.offline_twin_summaries:
        quality_cards.append(
            CardView(
                title="50-Trace Retail Reference Corpus (Offline BigQuery-SQL Runner)",
                subtitle=(
                    "Deterministic 2-application reference corpus verifying < 1e-12 "
                    "Silver + Gold BigQuery-SQL runner vs. Python parity."
                ),
                table=build_summaries_table(artifacts.offline_twin_summaries),
            )
        )

    roi_card = CardView(
        title="3-Tier Evaluation Funnel FinOps ROI",
        subtitle="Comparing 100% LLM-as-a-Judge spend against deterministic SQL screening + canary/tail sampling.",
        table=TableView(
            columns=(
                ColumnHeaderView(label="Funnel Stage"),
                ColumnHeaderView(label="Evaluated Traces", align_right=True),
                ColumnHeaderView(label="LLM Judge Spend (USD)", align_right=True),
                ColumnHeaderView(label="Notes"),
            ),
            rows=(
                (
                    CellView(text="Baseline (100% LLM-as-a-Judge)"),
                    CellView(text=f"{roi.total_production_traces:,}", align_right=True),
                    CellView(text=f"${roi.baseline_100pct_judge_usd:,.2f}", align_right=True),
                    CellView(text="Every production trace sent to LLM judge"),
                ),
                (
                    CellView(text="Tier 1 (0-Token Deterministic SQL Checks)"),
                    CellView(text=f"{roi.tier1_sql_evaluated_traces:,}", align_right=True),
                    CellView(text="$0.00", align_right=True, strong=True),
                    CellView(
                        text="Screens schema, tool status, loop count, and structural policies"
                    ),
                ),
                (
                    CellView(text="Tier 2 Stratified Judge (Canary + Error/SLA Tail)"),
                    CellView(text=f"{roi.tier2_total_judged_traces:,}", align_right=True),
                    CellView(
                        text=f"${roi.stratified_3tier_judge_usd:,.2f}",
                        align_right=True,
                        strong=True,
                    ),
                    CellView(
                        text=(
                            f"{roi.tier2_canary_traces:,} healthy canary + "
                            f"{roi.tier2_error_tail_traces:,} error/SLA tail"
                        )
                    ),
                ),
            ),
        ),
        banner=BannerView(
            text=(
                f"Net evaluation judge savings: ${roi.net_savings_usd:,.2f} "
                f"({roi.savings_pct:.1f}% reduction vs. 100% LLM judging)."
            ),
            tone="ok",
        ),
    )

    has_calibrated_app = any(
        s.calibration_status == "CALIBRATED" and s.calibrated_pass_rate is not None
        for s in artifacts.summaries.values()
    )
    receipt_cards: list[CardView] = [roi_card]
    if artifacts.live_receipt is not None:
        receipt_cards.extend(
            build_live_receipt_cards(
                artifacts.live_receipt,
                has_calibrated_app=has_calibrated_app,
            )
        )

    rec = artifacts.pareto.recommended_default
    pareto_banner_text = (
        f"Recommended default routing: {rec.config_id} ({rec.model_name}, "
        f"CPVO ${rec.cost_per_verified_outcome_usd:.4f}, calibrated pass {rec.calibrated_pass_rate * 100:.1f}%)."
        if rec is not None
        else "No candidate satisfied zero-fabrication and Rule-0 >= 98.0% eligibility gates."
    )
    pareto_cards = (
        CardView(
            title=f"Prefix-Cache 1/N Dilution Diagnostics ({dil.apphub_application_id})",
            subtitle="Detects dynamic system-prompt interpolation that fragments implicit/explicit prefix caching.",
            table=TableView(
                columns=(
                    ColumnHeaderView(label="Application ID"),
                    ColumnHeaderView(label="Prompt Variants (N)", align_right=True),
                    ColumnHeaderView(label="1/N Ceiling", align_right=True),
                    ColumnHeaderView(label="Observed Hit Ratio", align_right=True),
                    ColumnHeaderView(label="Target Hit Ratio", align_right=True),
                    ColumnHeaderView(label="Recoverable Burndown", align_right=True),
                    ColumnHeaderView(label="Recoverable Window USD", align_right=True),
                ),
                rows=(
                    (
                        CellView(text=dil.apphub_application_id, code=True),
                        CellView(text=f"{dil.distinct_prompt_variants}", align_right=True),
                        CellView(
                            text=f"{dil.theoretical_dilution_ceiling * 100:.1f}%", align_right=True
                        ),
                        CellView(
                            text=f"{dil.observed_cache_hit_ratio * 100:.1f}%", align_right=True
                        ),
                        CellView(text=f"{dil.target_cache_hit_ratio * 100:.1f}%", align_right=True),
                        CellView(
                            text=f"{dil.recoverable_weighted_burndown_tokens:,.0f}",
                            align_right=True,
                        ),
                        CellView(
                            text=f"${dil.recoverable_window_usd:.4f}",
                            align_right=True,
                            strong=True,
                        ),
                    ),
                ),
            ),
            banner=BannerView(
                text=dil.recommendation,
                tone=(
                    "warn"
                    if (
                        dil.dilution_detected
                        or dil.observed_cache_hit_ratio < dil.target_cache_hit_ratio
                    )
                    else "ok"
                ),
            ),
        ),
        CardView(
            title="Zero-Fabrication (0.00%) Cost-vs-Quality Pareto Frontier",
            subtitle=(
                "Derived from calibrated corpus traces (fail-closed NULL when no application is CALIBRATED). "
                "Disqualifies any model option with fabrication_rate > 0.0% or rule0_pass_rate < 98.0%."
            ),
            table=build_pareto_table(artifacts.pareto),
            banner=BannerView(
                text=pareto_banner_text,
                tone="ok" if rec is not None else "warn",
            ),
        ),
    )

    finops_cards = (
        build_chargeback_card(artifacts),
        CardView(
            title="Off-Peak Provisioned Throughput Valley Water-Filling",
            subtitle="Equalizes total load from the deepest off-peak PT valleys upward before spilling to PAYG.",
            table=TableView(
                columns=(
                    ColumnHeaderView(label="Hour Slot"),
                    ColumnHeaderView(
                        label="Scheduled Batch Eval Burndown Tokens", align_right=True
                    ),
                ),
                rows=tuple(
                    (
                        CellView(text=f"Hour {idx:02d}", code=True),
                        CellView(text=f"{tokens:,.1f}", align_right=True),
                    )
                    for idx, tokens in enumerate(plan.hourly_scheduled_eval_tokens)
                ),
            ),
            banner=BannerView(
                text=(
                    f"Scheduled {plan.scheduled_in_free_pt_valley_tokens:,.0f} of "
                    f"{plan.total_batch_eval_tokens_requested:,.0f} batch eval tokens into zero-marginal-cost "
                    f"PT valleys ({plan.zero_marginal_cost_coverage_pct:.1f}% coverage; "
                    f"${plan.avoided_payg_cost_usd:.2f} PAYG avoided; "
                    f"{plan.remaining_payg_spillover_tokens:,.0f} spillover tokens)."
                ),
                tone="ok" if plan.remaining_payg_spillover_tokens == 0.0 else "info",
            ),
        ),
    )

    tabs = (
        TabView(panel_id="tab-quality", label="1. Quality & CPVO", cards=tuple(quality_cards)),
        TabView(
            panel_id="tab-receipts",
            label="2. Live Fleet & 3-Tier ROI",
            cards=tuple(receipt_cards),
        ),
        TabView(panel_id="tab-pareto", label="3. Prefix Cache & Pareto", cards=pareto_cards),
        TabView(panel_id="tab-finops", label="4. FOCUS 1.2 & PT Valleys", cards=finops_cards),
    )

    return PageView(
        page_title="Agent Eval and FinOps on Borderless Lakehouse (bq-eval)",
        brand_heading="Agent Eval and FinOps on Borderless Lakehouse",
        brand_subtitle=(
            "Per-Region Perimeter (Bronze, 4-Dataset Silver & Local Judges/SME) · "
            "Text-Free Regional BigQuery Gold Hubs · 3-Pool FOCUS 1.2 FinOps"
        ),
        active_corpus_id=artifacts.corpus_id,
        corpus_choices=(
            ("m2-live", "m2-live (343-Case Fleet Receipt)"),
            ("golden-4app", "golden-4app (4-App Seed Corpus)"),
            ("retail-2app", "retail-2app (50-Trace Reference Corpus)"),
        ),
        header_badges=(
            BadgeView(label=f"Corpus: {artifacts.corpus_id}", tone="info"),
            BadgeView(
                label="Live HTTP Server" if live_api else "Static HTML Export",
                tone="ok" if live_api else "info",
            ),
        ),
        kpi_cards=kpi_cards,
        tabs=tabs,
        live_api=live_api,
    )
