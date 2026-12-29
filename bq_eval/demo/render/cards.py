"""Table and card builders for the 4-tab GM3 Light Workbench (`bq_eval.demo.render`)."""

from __future__ import annotations

from bq_eval.core.contract.results import SQLTraceEvalSummary
from bq_eval.demo.contract.results import (
    CalibrationProvenance,
    LiveFleetReceipt,
    ShowcaseRunArtifacts,
)
from bq_eval.demo.render.models import (
    BadgeTone,
    BannerView,
    CardView,
    CellView,
    ColumnHeaderView,
    TableView,
    format_calibrated_pass,
    format_cpvo_usd,
    format_raw_judge_pass,
)
from bq_eval.finops.contract.results import ModelOption, ParetoEvalResult


def _status_badge_tone(status: str) -> BadgeTone:
    if status == "CALIBRATED":
        return "ok"
    if status == "UNCALIBRATED":
        return "err"
    return "warn"


def build_calibration_provenance_banner(provenance: CalibrationProvenance) -> BannerView | None:
    """Return an explicit warning callout whenever demo labels are proxy or synthetic."""
    if provenance == "model_vs_model_proxy":
        return BannerView(
            text=(
                "Calibration provenance: Flash-vs-Argon model-vs-model proxy ratings (0 blind "
                "dual-human SME sheets collected yet). Production deployments keep passes_irr_gate "
                "fail-closed under ADR-049 until >= 100 RL-1/RL-2 / >= 10 RL-3..5 human SME sheets are imported."
            ),
            tone="warn",
        )
    if provenance == "synthetic_seed":
        return BannerView(
            text=(
                "Calibration provenance: deterministic synthetic SME fixture using synthetic ratings "
                "(0 blind dual-human SME sheets collected yet). Production deployments require "
                "validated human SME sheets via scripts/blind_sme_kit.py under ADR-049."
            ),
            tone="warn",
        )
    return None


def build_summaries_table(summaries: dict[str, SQLTraceEvalSummary]) -> TableView:
    """Build the per-application quality, calibration, and CPVO table."""
    cols = (
        ColumnHeaderView(label="Application ID"),
        ColumnHeaderView(label="Rubric"),
        ColumnHeaderView(label="Traces", align_right=True),
        ColumnHeaderView(label="Rule 0 Pass", align_right=True),
        ColumnHeaderView(label="Status"),
        ColumnHeaderView(label="Raw Judge", align_right=True),
        ColumnHeaderView(label="Calibrated Pass [95% CI]", align_right=True),
        ColumnHeaderView(label="IRR (AC2)", align_right=True),
        ColumnHeaderView(label="Weighted Burndown", align_right=True),
        ColumnHeaderView(label="Total Spend", align_right=True),
        ColumnHeaderView(label="CPVO (USD)", align_right=True),
    )
    rows: list[tuple[CellView, ...]] = []
    for summary in summaries.values():
        irr_text = f"{summary.gwet_ac2:.4f}" if summary.gwet_ac2 is not None else "NULL"
        is_unjudged = summary.calibration_status == "UNJUDGED" or summary.judged_samples == 0
        rubric_cell = (
            CellView(text="— (unjudged)", code=False)
            if is_unjudged
            else CellView(text=summary.rubric_id, code=True)
        )
        rows.append(
            (
                CellView(text=summary.apphub_application_id, code=True),
                rubric_cell,
                CellView(text=f"{summary.total_traces:,}", align_right=True),
                CellView(text=f"{summary.rule0_pass_rate * 100:.1f}%", align_right=True),
                CellView(
                    text=summary.calibration_status,
                    badge_tone=_status_badge_tone(summary.calibration_status),
                ),
                CellView(text=format_raw_judge_pass(summary), align_right=True),
                CellView(text=format_calibrated_pass(summary), align_right=True),
                CellView(text=irr_text, align_right=True),
                CellView(
                    text=f"{summary.total_weighted_burndown_tokens:,.0f}",
                    align_right=True,
                ),
                CellView(text=f"${summary.total_spend_usd:.4f}", align_right=True),
                CellView(
                    text=format_cpvo_usd(summary.cost_per_verified_outcome_usd),
                    align_right=True,
                    strong=summary.cost_per_verified_outcome_usd is not None,
                ),
            )
        )
    return TableView(columns=cols, rows=tuple(rows))


def build_pareto_table(pareto: ParetoEvalResult) -> TableView:
    """Build the zero-fabrication Pareto frontier comparison table."""
    frontier_ids = {opt.config_id for opt in pareto.pareto_frontier}
    rec_id = pareto.recommended_default.config_id if pareto.recommended_default else None

    cols = (
        ColumnHeaderView(label="Config ID"),
        ColumnHeaderView(label="Model"),
        ColumnHeaderView(label="Rule 0 Pass", align_right=True),
        ColumnHeaderView(label="Fabrication Rate", align_right=True),
        ColumnHeaderView(label="Calibrated Pass", align_right=True),
        ColumnHeaderView(label="P95 Latency", align_right=True),
        ColumnHeaderView(label="CPVO (USD)", align_right=True),
        ColumnHeaderView(label="Disposition"),
    )

    def _row_for_option(opt: ModelOption, *, eligible: bool) -> tuple[CellView, ...]:
        if not eligible:
            reasons: list[str] = []
            if opt.fabrication_rate > 0.0:
                reasons.append(f"fabrication {opt.fabrication_rate * 100:.1f}% > 0.0%")
            if opt.rule0_pass_rate < 0.98:
                reasons.append(f"Rule 0 {opt.rule0_pass_rate * 100:.1f}% < 98.0%")
            disp_label = f"DISQUALIFIED ({', '.join(reasons) or 'gate failed'})"
            disp_tone: BadgeTone = "err"
        elif opt.config_id == rec_id:
            disp_label = "RECOMMENDED FRONTIER"
            disp_tone = "ok"
        elif opt.config_id in frontier_ids:
            disp_label = "PARETO FRONTIER"
            disp_tone = "info"
        else:
            disp_label = "DOMINATED"
            disp_tone = "warn"

        return (
            CellView(text=opt.config_id, code=True),
            CellView(text=opt.model_name, code=True),
            CellView(text=f"{opt.rule0_pass_rate * 100:.1f}%", align_right=True),
            CellView(text=f"{opt.fabrication_rate * 100:.2f}%", align_right=True),
            CellView(text=f"{opt.calibrated_pass_rate * 100:.1f}%", align_right=True),
            CellView(text=f"{opt.p95_latency_ms:,.0f} ms", align_right=True),
            CellView(
                text=f"${opt.cost_per_verified_outcome_usd:.4f}",
                align_right=True,
                strong=(opt.config_id == rec_id),
            ),
            CellView(text=disp_label, badge_tone=disp_tone),
        )

    rows = [
        *(_row_for_option(opt, eligible=True) for opt in pareto.eligible_options),
        *(_row_for_option(opt, eligible=False) for opt in pareto.disqualified_options),
    ]
    return TableView(columns=cols, rows=tuple(rows))


def build_live_receipt_cards(
    receipt: LiveFleetReceipt,
    *,
    has_calibrated_app: bool = False,
) -> tuple[CardView, ...]:
    """Build the 4 empirical cohort cards from `m2_live_receipt.json`."""
    kyc = receipt.kyc_cohort
    kyc_card = CardView(
        title=f"Empirical KYC 2-Stage Funnel & Argon Calibration ({receipt.run_id})",
        subtitle=(
            f"{receipt.labeled_fleet_cases:,} labeled fleet cases · "
            f"{receipt.cumulative_closed_outcomes:,} closed outcomes · "
            f"{receipt.cumulative_allspans_count:,} spans "
            f"(lag p50={receipt.allspans_ingestion_lag_p50_ms:.0f} ms, "
            f"p95={receipt.allspans_ingestion_lag_p95_ms / 1000.0:.2f} s)"
        ),
        table=TableView(
            columns=(
                ColumnHeaderView(label="Metric"),
                ColumnHeaderView(label="Measured Value", align_right=True),
                ColumnHeaderView(label="Verification Note"),
            ),
            rows=(
                (
                    CellView(text="Step 1 Rule-Check Rejects"),
                    CellView(
                        text=(
                            f"{kyc.structural_step1_rejects} structural + "
                            f"{kyc.po_box_step1_traps_caught} PO Box + "
                            f"{kyc.ocr_step1_rejects} OCR"
                        ),
                        align_right=True,
                        strong=True,
                    ),
                    CellView(
                        text=(
                            f"{kyc.structural_step1_rejects + kyc.po_box_step1_traps_caught + kyc.ocr_step1_rejects}"
                            f" of {kyc.total_cases} cases rejected at 0 judge tokens"
                        )
                    ),
                ),
                (
                    CellView(text="Step 2 Semantic Trap Recall (Flash)"),
                    CellView(
                        text=(
                            f"{kyc.step2_semantic_traps_caught}/{kyc.step2_semantic_traps_total} "
                            f"({kyc.trap_recall * 100:.1f}% "
                            f"[{kyc.trap_recall_wilson_ci_95[0] * 100:.1f}%, "
                            f"{kyc.trap_recall_wilson_ci_95[1] * 100:.1f}%])"
                        ),
                        align_right=True,
                        strong=True,
                    ),
                    CellView(
                        text=(
                            f"{kyc.false_positives}/{kyc.clean_cases_evaluated} false positives; "
                            f"{kyc.held_out_traps_caught}/{kyc.held_out_traps_total} held-out traps"
                        )
                    ),
                ),
                (
                    CellView(text="Flash vs. Argon Reference Agreement"),
                    CellView(
                        text=f"{kyc.flash_argon_binary_agreed}/{kyc.argon_calibration_pairs} binary pass",
                        align_right=True,
                        strong=True,
                    ),
                    CellView(
                        text="Model-vs-model reference check (regulated MRM still requires ~100 human SME labels)"
                    ),
                ),
            ),
        ),
    )

    rfp_card = CardView(
        title="Empirical RFP Modality & >200K Context Cliff",
        subtitle=(
            "Comparing structured A2A exchange, workhorse Flash PDF extraction, and >200K Argon PDF cliff."
            if has_calibrated_app
            else "Rules-only closed outcomes (0 calibrated apps in corpus; calibrated CPVO stays NULL)."
        ),
        table=TableView(
            columns=(
                ColumnHeaderView(label="Source Mode"),
                ColumnHeaderView(label="Agent"),
                ColumnHeaderView(
                    label="Verified Outcomes" if has_calibrated_app else "Rules-Only Closed",
                    align_right=True,
                ),
                ColumnHeaderView(label="Input Tokens", align_right=True),
                ColumnHeaderView(label="AI Cost / Outcome", align_right=True),
                ColumnHeaderView(label="Total Cost / Outcome", align_right=True),
            ),
            rows=tuple(
                (
                    CellView(text=m.source_mode, code=True),
                    CellView(text=m.agent_name, code=True),
                    CellView(text=f"{m.verified_outcomes:,}", align_right=True),
                    CellView(text=f"{m.input_tokens:,}", align_right=True),
                    CellView(
                        text=(
                            f"${m.ai_cost_per_verified_outcome_usd:.5f}"
                            if has_calibrated_app
                            else "NULL (Fail-Closed)"
                        ),
                        align_right=True,
                        strong=has_calibrated_app,
                    ),
                    CellView(
                        text=(
                            f"${m.total_cost_per_verified_outcome_usd:.5f}"
                            if has_calibrated_app
                            else "NULL (Fail-Closed)"
                        ),
                        align_right=True,
                    ),
                )
                for m in receipt.rfp_modalities
            ),
        ),
    )

    sl = receipt.skill_lineage
    skill_card = CardView(
        title=f"Compiled Skill Lineage ROI ({sl.skill_id})",
        subtitle=(
            f"Version {sl.day1_version} to {sl.day2_version} ({sl.cpvo_reduction_pct:.1f}% CPVO reduction, "
            f"excluding human reviewer wages)."
            if has_calibrated_app
            else (
                f"Version {sl.day1_version} to {sl.day2_version} (calibrated CPVO NULL — 0 calibrated apps in corpus; "
                "deterministic review/cycle-time deltas only)."
            )
        ),
        table=TableView(
            columns=(
                ColumnHeaderView(label="Skill Version"),
                ColumnHeaderView(label="CPVO (USD)", align_right=True),
                ColumnHeaderView(label="Human Reviews / Outcome", align_right=True),
                ColumnHeaderView(label="Avg Cycle Time", align_right=True),
                ColumnHeaderView(label="Policy Gate Outcomes"),
            ),
            rows=(
                (
                    CellView(text=sl.day1_version, code=True),
                    CellView(
                        text=(
                            f"${sl.day1_cpvo_usd:.5f}"
                            if has_calibrated_app
                            else "NULL (Fail-Closed)"
                        ),
                        align_right=True,
                    ),
                    CellView(text=f"{sl.day1_human_reviews_per_outcome:.2f}", align_right=True),
                    CellView(text=f"{sl.day1_avg_cycle_seconds:.2f} s", align_right=True),
                    CellView(text="Baseline Argon escalation + mandatory human review"),
                ),
                (
                    CellView(text=sl.day2_version, code=True),
                    CellView(
                        text=(
                            f"${sl.day2_cpvo_usd:.6f}"
                            if has_calibrated_app
                            else "NULL (Fail-Closed)"
                        ),
                        align_right=True,
                        strong=has_calibrated_app,
                    ),
                    CellView(text=f"{sl.day2_human_reviews_per_outcome:.2f}", align_right=True),
                    CellView(text=f"{sl.day2_avg_cycle_seconds:.2f} s", align_right=True),
                    CellView(
                        text=(
                            f"{sl.day2_in_policy_auto_approved}/{sl.day2_in_policy_total} in-policy auto, "
                            f"{sl.day2_out_of_policy_escalated}/{sl.day2_out_of_policy_total} out-of-policy escalated"
                        )
                    ),
                ),
            ),
        ),
    )

    attr_card = CardView(
        title="App Hub Attribution Coverage & Unregistered Shadow Isolation",
        subtitle="Fail-closed fallback isolates unregistered services to unregistered_app.",
        table=TableView(
            columns=(
                ColumnHeaderView(label="App Hub Application ID"),
                ColumnHeaderView(label="Total Traces", align_right=True),
                ColumnHeaderView(label="Attributed Spend", align_right=True),
                ColumnHeaderView(label="Unattributed Spend", align_right=True),
                ColumnHeaderView(label="Coverage", align_right=True),
                ColumnHeaderView(label="Gate"),
            ),
            rows=tuple(
                (
                    CellView(text=c.apphub_application_id, code=True),
                    CellView(text=f"{c.total_traces:,}", align_right=True),
                    CellView(text=f"${c.attributed_spend_usd:.4f}", align_right=True),
                    CellView(text=f"${c.unattributed_spend_usd:.5f}", align_right=True),
                    CellView(text=f"{c.attribution_coverage_pct:.1f}%", align_right=True),
                    CellView(
                        text="PASS" if c.passes_coverage_gate else "ISOLATED SHADOW",
                        badge_tone="ok" if c.passes_coverage_gate else "warn",
                    ),
                )
                for c in receipt.attribution_cohorts
            ),
        ),
    )
    return (kyc_card, rfp_card, skill_card, attr_card)


def build_chargeback_card(artifacts: ShowcaseRunArtifacts) -> CardView:
    """Build the canonical 3-Pool FOCUS 1.2 chargeback card (or synthetic 2-pool fallback)."""
    if artifacts.three_pool_chargeback is not None:
        tp = artifacts.three_pool_chargeback
        return CardView(
            title="FOCUS 1.2 Three-Pool Provisioned Throughput Chargeback",
            subtitle=(
                "Allocates Pool 1 active production PT, Pool 2 off-peak eval/optimize backfill & "
                "platform idle PT, and Pool 3 involuntary vs. tenant-burst PayGo spillover."
            ),
            table=TableView(
                columns=(
                    ColumnHeaderView(label="Allocation Owner"),
                    ColumnHeaderView(label="Cost Center"),
                    ColumnHeaderView(label="Traffic Lane"),
                    ColumnHeaderView(label="Weighted Burndown", align_right=True),
                    ColumnHeaderView(label="Pool 1 Active PT", align_right=True),
                    ColumnHeaderView(label="Pool 2 Backfill PT", align_right=True),
                    ColumnHeaderView(label="Pool 2 Idle PT", align_right=True),
                    ColumnHeaderView(label="Pool 3 Spillover", align_right=True),
                    ColumnHeaderView(label="Total Allocated", align_right=True),
                ),
                rows=tuple(
                    (
                        CellView(text=r.apphub_application_id, code=True),
                        CellView(text=r.cost_center, code=True),
                        CellView(text=r.traffic_lane, code=True),
                        CellView(text=f"{r.weighted_burndown_tokens:,.0f}", align_right=True),
                        CellView(text=f"${r.pool1_active_pt_usd:.2f}", align_right=True),
                        CellView(text=f"${r.pool2_waterfill_pt_usd:.2f}", align_right=True),
                        CellView(text=f"${r.pool2_unutilized_idle_usd:.2f}", align_right=True),
                        CellView(
                            text=(
                                f"${r.pool3_involuntary_spillover_usd + r.pool3_tenant_burst_spillover_usd:.2f}"
                            ),
                            align_right=True,
                        ),
                        CellView(
                            text=f"${r.total_allocated_usd:.2f}",
                            align_right=True,
                            strong=True,
                        ),
                    )
                    for r in tp.rows
                ),
            ),
            banner=BannerView(
                text=(
                    f"Fixed PT commitment ${tp.reserved_pt_fixed_cost_usd:.2f} + PayGo spillover "
                    f"${tp.total_paygo_spillover_usd:.2f} = ${tp.total_allocated_usd:.2f} total "
                    f"(reconciliation drift ${tp.reconciliation_drift_usd:.4f})."
                ),
                tone="ok",
            ),
        )

    return CardView(
        title="FOCUS 1.2 Provisioned Throughput Chargeback",
        subtitle=(
            "Separates utilized PT burndown from unutilized idle capacity tax "
            "(platform-shared-reservation) and PAYG spillover."
        ),
        table=TableView(
            columns=(
                ColumnHeaderView(label="Allocation Owner"),
                ColumnHeaderView(label="Cost Center"),
                ColumnHeaderView(label="Weighted Burndown", align_right=True),
                ColumnHeaderView(label="Demand / Idle Ratio", align_right=True),
                ColumnHeaderView(label="Utilized PT", align_right=True),
                ColumnHeaderView(label="Idle Capacity Tax", align_right=True),
                ColumnHeaderView(label="PAYG Overflow", align_right=True),
                ColumnHeaderView(label="Total Allocated", align_right=True),
            ),
            rows=tuple(
                (
                    CellView(text=r.apphub_application_id, code=True),
                    CellView(text=r.cost_center, code=True),
                    CellView(text=f"{r.weighted_burndown_tokens:,.0f}", align_right=True),
                    CellView(text=f"{r.utilization_share * 100:.1f}%", align_right=True),
                    CellView(text=f"${r.utilized_pt_cost_usd:.2f}", align_right=True),
                    CellView(text=f"${r.unutilized_idle_capacity_tax_usd:.2f}", align_right=True),
                    CellView(text=f"${r.payg_overflow_cost_usd:.2f}", align_right=True),
                    CellView(
                        text=f"${r.total_allocated_cost_usd:.2f}",
                        align_right=True,
                        strong=True,
                    ),
                )
                for r in artifacts.focus_chargeback
            ),
        ),
    )
