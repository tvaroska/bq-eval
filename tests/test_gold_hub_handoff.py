"""Region-to-hub text-free hand-off, isolated `gold-hub` execution, and single-summary parity (`ADR-054`)."""

from __future__ import annotations

import json
import re
import shutil
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix
from bq_eval.deploy.engine.bootstrap import (
    render_bootstrap_statements,
    validate_bootstrap_offline,
)
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import REPO_ROOT, SQL_DIR, make_span, open_runner_for_spans, seed_sme_confusion


def _open_isolated_gold_hub_runner(config: RunnerConfig | None = None) -> OfflineSqlRunner:
    """Boot ONLY rendered `--mode gold-hub` SQL into an empty runner with zero stand-ins.

    Creates zero `silver_*`, `agent_eval_internal`, or Bronze tables so any external
    leakage or dangling reference fails loudly at query time (`ADR-056`).
    """
    cfg = config or RunnerConfig(
        current_date_utc="2026-11-25",
        current_timestamp_utc="2026-11-25T12:00:00+00:00",
        default_dataset="agent_eval",
    )
    runner = OfflineSqlRunner(cfg)
    stmts = render_bootstrap_statements(mode="gold-hub", project_id="hub-proj")
    for _, stmt in stmts:
        runner.register_sql(stmt)
    return runner


def _assert_hub_resilience_and_orphan_guard(
    hub: OfflineSqlRunner,
    text_free_verdicts: Sequence[Mapping[str, Any]],
) -> None:
    """Verify Stage-2 retry updates CPVO immediately, untraced zero-cost outcomes stay non-NULL, and orphans fail closed."""
    hub.load_rows(
        "agent_eval_handoff.gold_handoff_eval_verdicts",
        [
            {
                "source_region": "local",
                "window_from_time": "2026-11-25T09:00:00+00:00",
                "window_to_time": "2026-11-25T11:00:00+00:00",
                **row,
                "eval_id": f"{row['eval_id']}-retry",
                "eval_run_id": "run-hub-retry",
                "ordinal_score": 4,
                "binary_pass": True,
                "evaluated_at": "2026-11-25T10:15:00+00:00",
            }
            for row in text_free_verdicts
            if not row["binary_pass"]
        ],
        append=True,
    )
    retried_cpvo = hub.query(
        "SELECT verified_outcomes FROM `agent_eval.v_hub_cost_per_verified_outcome` "
        "WHERE apphub_application_id = 'hub-parity-app'"
    ).rows[0]
    assert int(str(retried_cpvo["verified_outcomes"])) == 3

    hub.load_rows(
        "agent_eval_handoff.gold_handoff_outcomes",
        [
            {
                "source_region": "local",
                "window_from_time": "2026-11-25T09:00:00+00:00",
                "window_to_time": "2026-11-25T11:00:00+00:00",
                "outcome_id": "out-untraced-zero",
                "apphub_application_id": "hub-parity-app",
                "business_unit": "operations",
                "outcome_status": "open",
                "is_verified": False,
                "activity_time": "2026-11-25T10:20:00+00:00",
                "trace_count": 0,
                "unpriced_spans": 0,
                "ai_cost_usd": 0.0,
                "infra_cost_usd": 0.0,
                "staged_at": "2026-11-25T10:20:00+00:00",
            }
        ],
        append=True,
    )
    untraced_cpvo = hub.query(
        "SELECT total_outcomes, cost_per_verified_outcome_usd "
        "FROM `agent_eval.v_hub_cost_per_verified_outcome` "
        "WHERE apphub_application_id = 'hub-parity-app'"
    ).rows[0]
    assert int(str(untraced_cpvo["total_outcomes"])) == 5
    assert untraced_cpvo["cost_per_verified_outcome_usd"] is not None

    hub.load_rows(
        "agent_eval_handoff.gold_handoff_eval_verdicts",
        [
            {
                "source_region": "local",
                "window_from_time": "2026-11-25T09:00:00+00:00",
                "window_to_time": "2026-11-25T11:00:00+00:00",
                "eval_id": "ev-orphan-1",
                "eval_run_id": "run-hub-orphan",
                "trace_id": "tr-missing-from-handoff",
                "apphub_application_id": "hub-parity-app",
                "rubric_id": "groundedness_4pt_v1",
                "judge_model": "gemini-3.8-flash",
                "sampling_stratum": "CANARY_5PCT",
                "rule0_pass": True,
                "ordinal_score": 4,
                "binary_pass": True,
                "judge_status": "SCORED",
                "judge_input_tokens": 600,
                "judge_output_tokens": 60,
                "judge_thinking_tokens": 0,
                "evaluated_at": "2026-11-25T10:25:00+00:00",
            }
        ],
        append=True,
    )
    orphan_sum = hub.query(
        "SELECT calibration_status, calibrated_pass_rate "
        "FROM `agent_eval.v_agent_eval_and_finops_summary` "
        "WHERE apphub_application_id = 'hub-parity-app'"
    ).rows[0]
    assert orphan_sum["calibration_status"] == "UNCALIBRATED"
    assert orphan_sum["calibrated_pass_rate"] is None


def test_gold_hub_mode_closure_and_boundary_guards(tmp_path: Path) -> None:
    """`gold-hub` has zero dangling refs, zero `tenant_id`, zero restricted refs, and positive controls."""
    report, stmts = validate_bootstrap_offline(mode="gold-hub", project_id="hub-proj")
    assert report.passed, report.errors
    joined = "\n;\n".join(stmt for _, stmt in stmts)

    created = set(
        re.findall(
            r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:TABLE\s+FUNCTION|TABLE|VIEW|PROCEDURE)\s+"
            r"(?:IF\s+NOT\s+EXISTS\s+)?`hub-proj\.((?:agent_eval|agent_eval_handoff)\.[a-zA-Z0-9_]+)`",
            joined,
            re.IGNORECASE,
        )
    )
    referenced = set(
        re.findall(r"`hub-proj\.((?:agent_eval|agent_eval_handoff)\.[a-zA-Z0-9_]+)`", joined)
    )
    assert sorted(referenced - created) == [], f"Dangling hub refs: {sorted(referenced - created)}"
    assert "silver_open" not in joined.lower()
    assert "silver_ref" not in joined.lower()
    assert "eval_results" not in joined.lower()
    joined_no_literals = re.sub(r"'(?:\\.|[^'])*'", "''", joined)
    assert "reasoning_trace" not in joined_no_literals.lower()
    assert {
        "agent_eval_handoff.gold_handoff_trace_eval",
        "agent_eval_handoff.gold_handoff_outcomes",
        "agent_eval_handoff.gold_handoff_outcome_traces",
        "agent_eval_handoff.gold_handoff_eval_verdicts",
        "agent_eval_handoff.gold_handoff_sme_labels",
        "agent_eval_handoff.gold_handoff_bq_query_jobs",
        "agent_eval_handoff.gold_handoff_batches",
        "agent_eval.v_eval_verdicts_text_free",
        "agent_eval.v_eval_verdict_priced",
        "agent_eval.v_eval_calibration_metrics",
        "agent_eval.v_hub_outcome_rollup",
        "agent_eval.v_hub_app_outcomes",
        "agent_eval.v_hub_cost_per_verified_outcome",
        "agent_eval.v_agent_eval_and_finops_summary",
        "agent_eval.v_step3_paired_run_comparison",
        "agent_eval.v_step3_policy_nfr_gate",
    }.issubset(created)

    # Positive controls: tenant_id or direct eval_results view read in gold-hub MUST fail validation.
    mutated_sql = tmp_path / "sql"
    shutil.copytree(SQL_DIR, mutated_sql)
    handoff_path = mutated_sql / "gold" / "shared" / "calibration_views.sql"
    orig_handoff = handoff_path.read_text(encoding="utf-8")

    handoff_path.write_text(
        orig_handoff
        + "\nCREATE OR REPLACE VIEW `agent_eval.v_bad_tenant` AS SELECT 'x' AS tenant_id;\n",
        encoding="utf-8",
    )
    bad_tenant, _ = validate_bootstrap_offline(
        mode="gold-hub", project_id="hub-proj", sql_dir=mutated_sql
    )
    assert not bad_tenant.passed
    assert any("tenant_id" in err for err in bad_tenant.errors), bad_tenant.errors

    handoff_path.write_text(
        orig_handoff  # noqa: S608
        + "\nCREATE VIEW `agent_eval.v_bad_verdict` AS /* .v_eval_verdicts_text_free` */ "
        "SELECT eval_id FROM `agent_eval.eval_results`;\n",
        encoding="utf-8",
    )
    bad_verdict, _ = validate_bootstrap_offline(
        mode="gold-hub", project_id="hub-proj", sql_dir=mutated_sql
    )
    assert not bad_verdict.passed
    assert any("v_eval_verdicts_text_free" in err for err in bad_verdict.errors), bad_verdict.errors


def test_single_summary_body_prevents_live_staged_hub_drift() -> None:
    """Only `calibrated_summary.sql` and `outcome_rollup.sql` define summary/outcome rollups."""
    summary_views_sql = (SQL_DIR / "gold" / "regional" / "outcome_adapters.sql").read_text(
        encoding="utf-8"
    )
    staged_sql = (SQL_DIR / "gold" / "regional" / "staging_restricted.sql").read_text(
        encoding="utf-8"
    )
    handoff_sql = (SQL_DIR / "gold" / "shared" / "calibration_views.sql").read_text(
        encoding="utf-8"
    ) + (SQL_DIR / "gold" / "hub" / "handoff_health.sql").read_text(encoding="utf-8")
    gates_sql = (SQL_DIR / "gold" / "regional" / "eval_gates.sql").read_text(encoding="utf-8")
    cost_sql = (SQL_DIR / "gold" / "regional" / "cost_views.sql").read_text(encoding="utf-8")
    assert "v_agent_eval_and_finops_summary" not in summary_views_sql
    assert "v_staged_agent_eval_and_finops_summary" not in staged_sql
    assert "v_live_summary_app_outcomes" not in summary_views_sql
    assert "v_staged_app_outcomes" not in staged_sql
    assert "v_hub_app_outcomes" not in handoff_sql
    assert "v_cost_per_verified_outcome" not in gates_sql
    assert "v_enterprise_cost_per_verified_outcome" not in summary_views_sql
    assert "v_hub_cost_per_verified_outcome" not in handoff_sql
    assert "rule0_pass" not in cost_sql

    with open_silver_gold_runner() as runner:
        live_cols = runner.query(
            "SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary`"
        ).columns
        staged_cols = runner.query(
            "SELECT * FROM `agent_eval.v_staged_agent_eval_and_finops_summary`"
        ).columns
        hub_cols = runner.query(
            "SELECT * FROM `agent_eval.v_hub_agent_eval_and_finops_summary`"
        ).columns
    assert live_cols == staged_cols == hub_cols
    assert "source_region" in live_cols
    assert "missing_session_context_count" in live_cols
    assert len(live_cols) == 37


def test_region_to_hub_handoff_end_to_end_isolated_hub_execution() -> None:
    """In-region staging publishes tenant-free hand-off rows that drive an isolated `gold-hub` to 1e-12 parity."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        *[
            make_span(
                f"tr-hub-ok-{i:02d}",
                f"sp-hub-ok-{i:02d}",
                app_id="hub-parity-app",
                outcome_id=f"out-hub-{i % 4}",
                offset_s=i,
                base_time=base,
                attributes={"bq_eval.tenant_id": "tenant-alpha" if i % 2 == 0 else "tenant-beta"},
            )
            for i in range(16)
        ],
        *[
            make_span(
                f"tr-hub-slow-{i:02d}",
                f"sp-hub-slow-{i:02d}",
                app_id="hub-parity-app",
                outcome_id=f"out-hub-{i % 4}",
                latency_ms=8_000.0,
                offset_s=30 + i,
                base_time=base,
                attributes={"bq_eval.tenant_id": "tenant-alpha"},
            )
            for i in range(8)
        ],
    ]
    bq_jobs = [
        BqQueryCostRow(
            job_id="job-hub-1",
            apphub_application_id="hub-parity-app",
            outcome_id="out-hub-0",
            total_bytes_billed=1024**3,
            total_slot_ms=500,
            pricing_mode="on_demand",
            query_cost_usd=0.05,
        )
    ]

    with open_runner_for_spans(
        spans,
        bq_query_jobs=bq_jobs,
        current_date_utc="2026-11-25",
        current_timestamp_utc="2026-11-25T12:00:00+00:00",
    ) as region:
        region.load_rows(
            "silver_internal.workflow_events_sor",
            [
                {
                    "event_id": f"ev-close-{idx}",
                    "event_time": "2026-11-25T10:05:00+00:00",
                    "event_type": "outcome.closed",
                    "source_system": "core_ledger",
                    "outcome_id": f"out-hub-{idx}",
                    "trace_id": f"tr-hub-ok-{idx:02d}",
                    "payload_json": json.dumps(
                        {
                            "outcome_status": "succeeded" if idx < 3 else "failed",
                            "evaluation_score_label": "verified",
                        }
                    ),
                }
                for idx in range(4)
            ],
            append=True,
        )
        eval_rows = [
            {
                "eval_id": f"ev-hub-{s.trace_id}",
                "eval_run_id": "run-hub-1",
                "trace_id": s.trace_id,
                "apphub_application_id": "hub-parity-app",
                "rubric_id": "groundedness_4pt_v1",
                "judge_model": "gemini-3.8-flash",
                "sampling_stratum": "ERROR_OR_SLA_TAIL" if s.latency_ms > 5000 else "CANARY_5PCT",
                "rule0_pass": True,
                "reasoning_trace": "SENSITIVE_IN_REGION_RATIONALE_DO_NOT_EXPORT",
                "ordinal_score": 4 if idx % 4 != 0 else 1,
                "binary_pass": idx % 4 != 0,
                "judge_status": "SCORED",
                "judge_input_tokens": 600,
                "judge_output_tokens": 60,
                "judge_thinking_tokens": 0,
                "evaluated_at": "2026-11-25T10:06:00+00:00",
            }
            for idx, s in enumerate(spans)
        ]
        region.load_rows("agent_eval.eval_results", eval_rows, append=True)
        seed_sme_confusion(
            region,
            "hub-parity-app",
            ConfusionMatrix(tp=18, fn=1, tn=8, fp=1),
            sampling_stratum="HEALTHY_POPULATION",
        )
        seed_sme_confusion(
            region,
            "hub-parity-app",
            ConfusionMatrix(tp=18, fn=1, tn=8, fp=1),
            sampling_stratum="ERROR_OR_SLA_TAIL",
        )

        # Call regional staging twice to verify idempotent hand-off publication (open + restricted).
        for _ in range(2):
            region.call_procedure(
                "agent_eval.refresh_gold_open_staging",
                "2026-11-25T09:00:00+00:00",
                "2026-11-25T11:00:00+00:00",
            )
            region.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging",
                "2026-11-25T09:00:00+00:00",
                "2026-11-25T11:00:00+00:00",
            )

        handoff_traces = region.query("SELECT * FROM `agent_eval_handoff.gold_handoff_trace_eval`")
        handoff_outcomes = region.query("SELECT * FROM `agent_eval_handoff.gold_handoff_outcomes`")
        handoff_outcome_traces = region.query(
            "SELECT * FROM `agent_eval_handoff.gold_handoff_outcome_traces`"
        )
        text_free_verdicts = region.query("SELECT * FROM `agent_eval.v_eval_verdicts_text_free`")
        assert len(handoff_traces.rows) == 24
        assert len(handoff_outcomes.rows) == 4
        assert len(handoff_outcome_traces.rows) == 24
        assert "tenant_id" not in handoff_traces.columns
        assert "tenant_id" not in handoff_outcomes.columns
        assert "tenant_id" not in handoff_outcome_traces.columns
        assert "reasoning_trace" not in text_free_verdicts.columns
        assert all("SENSITIVE_IN_REGION_RATIONALE" not in str(r) for r in text_free_verdicts.rows)

        live_sum = region.query(
            "SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'hub-parity-app'"
        ).rows[0]
        staged_sum = region.query(
            "SELECT * FROM `agent_eval.v_staged_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'hub-parity-app'"
        ).rows[0]
        colocated_hub_sum = region.query(
            "SELECT * FROM `agent_eval.v_hub_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'hub-parity-app'"
        ).rows[0]

        # Feed an isolated 0-stand-in `gold-hub` strictly through the Hub Transfer Port adapter.
        with _open_isolated_gold_hub_runner() as hub:
            receipt = transfer_region_to_hub_offline(
                region,
                hub,
                source_region="local",
                from_time="2026-11-25T09:00:00+00:00",
                to_time="2026-11-25T11:00:00+00:00",
            )
            assert receipt.trace_eval_count == 24
            assert receipt.outcome_count == 4
            assert receipt.outcome_trace_count == 24
            assert receipt.eval_verdict_count == 24
            assert receipt.sme_label_count > 0
            assert receipt.bq_query_job_count == 1
            assert receipt.open_waterfall_count == 24
            assert receipt.open_kpi_count >= 1
            assert len(hub.query("SELECT * FROM `agent_eval.v_trace_waterfall`").rows) == 24
            assert (
                len(hub.query("SELECT * FROM `agent_eval.v_capacity_hourly_burndown_export`").rows)
                >= 1
            )
            health = hub.query("SELECT * FROM `agent_eval.v_hub_handoff_health`").rows
            assert len(health) == 1 and health[0]["health_status"] == "HEALTHY"
            _assert_isolated_hub_parity(
                hub, live_sum, staged_sum, colocated_hub_sum, text_free_verdicts.rows
            )


def _assert_isolated_hub_parity(
    hub: OfflineSqlRunner,
    live_sum: Mapping[str, Any],
    staged_sum: Mapping[str, Any],
    colocated_hub_sum: Mapping[str, Any],
    text_free_verdicts: Sequence[Mapping[str, Any]],
) -> None:
    hub_sum = hub.query(
        "SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary` "
        "WHERE apphub_application_id = 'hub-parity-app'"
    ).rows[0]
    assert hub_sum["calibration_status"] == "CALIBRATED"
    for col in (
        "raw_judge_pass_rate",
        "calibrated_pass_rate",
        "calibrated_ci_95_lower",
        "calibrated_ci_95_upper",
        "autorater_judge_usd",
        "total_spend_usd",
        "cost_per_verified_outcome_usd",
        "outcome_cost_per_verified_ai_usd",
        "outcome_cost_per_verified_usd",
    ):
        assert float(str(hub_sum[col])) == pytest.approx(float(str(live_sum[col])), abs=1e-12)
        assert float(str(hub_sum[col])) == pytest.approx(float(str(staged_sum[col])), abs=1e-12)
        assert float(str(hub_sum[col])) == pytest.approx(
            float(str(colocated_hub_sum[col])), abs=1e-12
        )

    hub_cpvo = hub.query(
        "SELECT * FROM `agent_eval.v_hub_cost_per_verified_outcome` "
        "WHERE apphub_application_id = 'hub-parity-app'"
    ).rows[0]
    assert int(str(hub_cpvo["total_outcomes"])) == 4
    assert int(str(hub_cpvo["verified_outcomes"])) == 2
    assert int(str(hub_cpvo["unverified_or_failed_outcomes"])) == 2
    assert float(str(hub_cpvo["estimated_infra_cost_usd"])) > 0.0
    assert float(str(hub_cpvo["bq_query_cost_usd"])) == pytest.approx(0.05, abs=1e-12)
    assert float(str(hub_cpvo["cost_per_verified_outcome_usd"])) == pytest.approx(
        float(str(hub_sum["outcome_cost_per_verified_usd"])), abs=1e-12
    )
    assert len(hub.query("SELECT * FROM `agent_eval.v_step3_eval_runs`").rows) == 2
    assert hub.query("SELECT * FROM `agent_eval.v_step3_policy_nfr_gate`").rows == ()
    assert len(hub.query("SELECT * FROM `agent_eval.v_app_risk_governance`").rows) == 1
    assert (
        REPO_ROOT / "sql" / "gold" / "shared" / "calibrated_summary.sql"
    ).stat().st_size <= 35_000
    assert (REPO_ROOT / "sql" / "gold" / "shared" / "outcome_rollup.sql").stat().st_size <= 35_000
    _assert_hub_resilience_and_orphan_guard(hub, text_free_verdicts)
