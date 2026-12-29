"""Regression tests for `M19.5` `H-3` FinOps, Monitoring, SCD-2 thresholds, & Ports (`ADR-083`)."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from bq_eval.cli.capacity_cmd import build_capacity_export_envelope
from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.deploy.engine.bq_client import BigQueryEvalBackend
from bq_eval.finops.contract.capacity_export import (
    AppRiskGovernanceRow,
    CapacityExportInputs,
    ReservationInput,
)
from bq_eval.finops.contract.results import HourlyBurndownExportRow, ModelOption
from bq_eval.finops.engine.regional_capacity_export import build_capacity_export
from bq_eval.finops.engine.spend import compute_pareto_frontier
from bq_eval.runner.engine.loader import OfflineSqlRunner
from bq_eval.upload.contract.hook import ReferenceUploadConfig
from bq_eval.upload.engine.hook import (
    AsyncReferenceUploadHook,
    LocalDirectoryStorageWriter,
    hive_partition_uri,
)
from tests.conftest import make_eval_result_row, make_span, open_runner_for_spans


@pytest.mark.unit
def test_h3_ac11_and_arch013_reservation_and_model_split() -> None:
    """`AC-11` (`reservation_assumed`) and `ARCH-013` (unified PayGo rate + model-split isolation)."""
    h0 = "2026-12-01T00:00:00Z"

    def _row(region: str, app_id: str, model: str, tokens: float) -> HourlyBurndownExportRow:
        return HourlyBurndownExportRow(
            source_region=region,
            usage_hour=h0,
            timestamp=h0,
            apphub_application_id=app_id,
            tenant=app_id,
            model_name=model,
            model=model,
            finops_traffic_type="production_inference",
            distinct_traces=1,
            span_count=1,
            input_tokens=1,
            cached_input_tokens=0,
            cached_tokens=0,
            uncached_input_tokens=1,
            output_tokens=1,
            thinking_tokens=0,
            thoughts_tokens=0,
            long_context_cliff_spans=0,
            weighted_burndown_tokens=tokens,
            precomputed_weighted_burndown_tokens=tokens,
            total_cost_usd=0.0,
        )

    hourly_dict = _row("us-central1", "app-a", "gemini-3.8-flash", 100_000.0).model_dump()

    def _fake_bq(sql: str) -> list[dict[str, object]]:
        return [hourly_dict] if "v_capacity_hourly_burndown_export" in sql else []

    base_ns = argparse.Namespace(
        corpus="m2-live",
        scenario_file=None,
        project_id="demo-proj",
        dataset_id="agent_eval",
        location="US",
        from_time=None,
        to_time=None,
        silver_open_dataset="silver_open",
        silver_ref_dataset="silver_ref",
        gold_handoff_dataset=None,
        prefer_staged=False,
        model=None,
        provisioned_gsus=None,
        reserved_fixed_cost_usd=None,
        reserved_pt_capacity_tokens=None,
        safety_headroom=0.85,
        max_hours=720,
    )
    assumed_env = build_capacity_export_envelope(base_ns, query_runner=_fake_bq)
    assert assumed_env.reservation_assumed is True
    assert assumed_env.model_dump(mode="json")["reservation_assumed"] is True

    explicit_ns = argparse.Namespace(**{**vars(base_ns), "provisioned_gsus": 12})
    explicit_env = build_capacity_export_envelope(explicit_ns, query_runner=_fake_bq)
    assert explicit_env.reservation_assumed is False
    assert "reservation_assumed" not in explicit_env.model_dump(mode="json")

    mixed_env = build_capacity_export(
        CapacityExportInputs(
            corpus_id="arch013",
            hourly_rows=(
                _row("us", "app-flash", "gemini-3.8-flash", 1_000_000.0),
                _row("us", "app-argon", "gemini-4-argon", 2_000_000.0),
            ),
            governance_rows=(
                AppRiskGovernanceRow(
                    source_region="us",
                    apphub_application_id="app-flash",
                    risk_tier="RL-3b",
                    autonomy_tier="HUMAN_IN_LOOP",
                    lifecycle_track_policy="long_term_ga_only",
                    funded_gsus=10.0,
                    pt_commitment_months=1,
                    spillover_tier="standard",
                    model_lifecycle_track="long_term_ga",
                    required_ac2_gate=0.8,
                    pt_commitment_allowed=True,
                ),
            ),
            reservation=ReservationInput(
                provisioned_gsus=10,
                reserved_pt_fixed_cost_usd=100.0,
                reserved_pt_capacity_tokens=2_000_000.0,
            ),
            model="gemini-3.8-flash",
            paygo_spillover_usd_per_1m_by_app={"app-flash": 1.25, "app-argon": 2.50},
        )
    )
    assert mixed_env.residual_schedule_requests[
        "us"
    ].paygo_per_1m_burndown_tokens_usd == pytest.approx(1.25)
    by_app = {r.apphub_application_id: r for r in mixed_env.three_pool_chargeback.rows}
    assert by_app["app-flash"].pool1_active_pt_usd == pytest.approx(50.0)
    assert by_app["platform-shared-reservation"].pool2_unutilized_idle_usd == pytest.approx(50.0)
    assert by_app["app-argon"].pool1_active_pt_usd == pytest.approx(0.0)
    assert by_app["app-argon"].pool3_tenant_burst_spillover_usd == pytest.approx(5.0)
    assert mixed_env.three_pool_chargeback.reconciliation_drift_usd < 1e-12


@pytest.mark.unit
def test_h3_arch014_arch017_and_pareto_thresholds(tmp_path: Path) -> None:
    """`ARCH-014` (`hook.py`), `ARCH-017` (`summary_view`), & optimizer cost/latency/retry thresholds."""
    with pytest.raises(ValueError, match="timezone-aware"):
        hive_partition_uri("gs://bucket/prefix", datetime(2026, 11, 26, 14, 30), "rec-naive")
    writer = LocalDirectoryStorageWriter(tmp_path / "hook_out", base_path="gs://bucket/prefix")
    assert writer.supports_parquet is False
    hook = AsyncReferenceUploadHook(
        ReferenceUploadConfig(base_path="gs://bucket/prefix"),
        writer,
        start_worker=False,
    )
    with pytest.raises(ValueError, match="not JSON compliant: nan"):
        hook.enqueue(
            "rec-nan",
            {"score": float("nan")},
            timestamp_utc=datetime(2026, 11, 26, 14, 30, tzinfo=UTC),
        )

    seen_sql: list[str] = []

    def _capture(sql: str) -> list[dict[str, object]]:
        seen_sql.append(sql)
        return []

    hub_backend = BigQueryEvalBackend(project_id="hub-proj", mode="gold-hub", query_runner=_capture)
    reg_backend = BigQueryEvalBackend(
        project_id="reg-proj", mode="regional-eval", query_runner=_capture
    )
    hub_backend.read_summaries()
    reg_backend.read_summaries()
    reg_backend.read_summaries(summary_view="v_agent_eval_and_finops_summary")
    assert "v_agent_eval_and_finops_summary`" in seen_sql[0]
    assert "v_staged_agent_eval_and_finops_summary`" in seen_sql[1]
    assert "v_agent_eval_and_finops_summary`" in seen_sql[2]

    ok_opt = ModelOption(
        config_id="cfg-ok",
        model_name="gemini-3.8-flash",
        rule0_pass_rate=0.99,
        fabrication_rate=0.0,
        calibrated_pass_rate=0.92,
        cost_per_verified_outcome_usd=0.02,
        p95_latency_ms=900.0,
        retry_rate=0.01,
    )
    high_retry = ok_opt.model_copy(update={"config_id": "cfg-retry", "retry_rate": 0.12})
    high_cost = ok_opt.model_copy(
        update={"config_id": "cfg-cost", "cost_per_verified_outcome_usd": 0.09}
    )
    missing_retry = ok_opt.model_copy(update={"config_id": "cfg-no-retry", "retry_rate": None})
    pareto = compute_pareto_frontier(
        [ok_opt, high_retry, high_cost, missing_retry],
        max_cost_per_verified_outcome_usd=0.05,
        max_p95_latency_ms=1500.0,
        max_retry_rate=0.05,
    )
    assert [c.config_id for c in pareto.pareto_frontier] == ["cfg-ok"]
    assert {c.config_id for c in pareto.disqualified_options} == {
        "cfg-retry",
        "cfg-cost",
        "cfg-no-retry",
    }


def _h3_sql_spans() -> list[OTelGenAISpanRecord]:
    t_old = datetime(2026, 11, 25, 9, 30, 0, tzinfo=UTC)
    t_new = datetime(2026, 11, 25, 10, 30, 0, tzinfo=UTC)
    return [
        make_span(
            "tr-scd-old",
            "sp-scd-old",
            app_id="scd-app",
            latency_ms=1500.0,
            offset_s=0,
            base_time=t_old,
            attributes={
                "gen_ai.response.time_to_first_chunk": 0.25,
                "gen_ai.agent.version": "v2.1.0",
                "gen_ai.workflow.name": "wf-scd",
                "bq_eval.context_layer_sha256": "ctx-sha-aaa",
                "bq_eval.skill_sha256": "skill-sha-aaa",
                "bq_eval.tool_definitions_sha256": "tools-sha-aaa",
            },
        ),
        make_span(
            "tr-scd-new",
            "sp-scd-new-r1",
            app_id="scd-app",
            http_status_code=429,
            latency_ms=100.0,
            offset_s=-2,
            base_time=t_new,
        ),
        make_span(
            "tr-scd-new",
            "sp-scd-new-r2",
            app_id="scd-app",
            http_status_code=429,
            latency_ms=100.0,
            offset_s=-1,
            base_time=t_new,
        ),
        make_span(
            "tr-scd-new",
            "sp-scd-new",
            app_id="scd-app",
            latency_ms=1500.0,
            offset_s=0,
            base_time=t_new,
            attributes={
                "gen_ai.response.time_to_first_chunk": 0.50,
                "gen_ai.agent.version": "v2.1.0",
                "gen_ai.workflow.name": "wf-scd",
                "bq_eval.context_layer_sha256": "ctx-sha-aaa",
                "bq_eval.skill_sha256": "skill-sha-aaa",
                "bq_eval.tool_definitions_sha256": "tools-sha-aaa",
            },
        ),
        make_span(
            "tr-scd-drift",
            "sp-scd-drift",
            app_id="scd-app",
            latency_ms=1200.0,
            offset_s=5,
            base_time=t_new,
            attributes={
                "gen_ai.response.time_to_first_chunk": 0.30,
                "bq_eval.context_layer_sha256": "ctx-sha-drifted",
                "bq_eval.skill_sha256": "skill-sha-drifted",
                "bq_eval.tool_definitions_sha256": "tools-sha-aaa",
            },
        ),
        make_span(
            "tr-burn-1",
            "sp-burn-1",
            app_id="burn-app",
            http_status_code=429,
            latency_ms=400.0,
            offset_s=0,
            base_time=datetime(2026, 11, 25, 10, 0, 10, tzinfo=UTC),
        ),
        make_span(
            "tr-burn-2",
            "sp-burn-2",
            app_id="burn-app",
            http_status_code=429,
            latency_ms=400.0,
            offset_s=0,
            base_time=datetime(2026, 11, 25, 10, 5, 10, tzinfo=UTC),
        ),
        make_span(
            "tr-guard-1",
            "sp-guard-1",
            app_id="scd-app",
            latency_ms=300.0,
            offset_s=10,
            base_time=t_new,
        ),
        make_span(
            "tr-dark-1",
            "sp-dark-1",
            app_id="unregistered_app",
            outcome_id=None,
            latency_ms=200.0,
            offset_s=0,
            base_time=t_new,
            attributes={"bq_eval.receive_time": "2026-11-25T10:36:00+00:00"},
        ),
        make_span(
            "tr-samp-fast",
            "sp-samp-fast",
            app_id="sampled-app",
            latency_ms=100.0,
            offset_s=0,
            base_time=t_new,
            attributes={"bq_eval.sampling_probability": 0.05},
        ),
        make_span(
            "tr-samp-slow",
            "sp-samp-slow",
            app_id="sampled-app",
            latency_ms=9000.0,
            offset_s=10,
            base_time=t_new,
            attributes={"bq_eval.sampling_probability": 1.0},
        ),
        make_span(
            "tr-ext-cp",
            "sp-ext-cp",
            app_id="ext-cp-app",
            outcome_id="out-ext-cp",
            latency_ms=300.0,
            offset_s=12,
            base_time=t_new,
        ),
        make_span(
            "tr-scd-expired",
            "sp-scd-expired",
            app_id="expired-thresh-app",
            latency_ms=300.0,
            offset_s=14,
            base_time=t_new,
        ),
    ]


def _seed_h3_sql_tables(runner: OfflineSqlRunner) -> None:
    runner.conn.execute(
        "UPDATE obs_traces___AllSpans SET receive_time = '2026-11-25 10:36:00.000000 UTC' "
        "WHERE trace_id = 'tr-dark-1'"
    )
    runner.conn.execute(
        "UPDATE silver_ref__app_registry SET sampling_mode = 'sampled' WHERE app_id = 'sampled-app'"
    )
    runner.load_rows(
        "silver_internal.workflow_events_platform",
        [
            {
                "event_id": "ev-guard-blk-1",
                "event_time": "2026-11-25T10:30:11+00:00",
                "event_type": "guardrail.intervention",
                "source_system": "model-armor",
                "trace_id": "tr-guard-1",
                "control_action": "block",
                "payload_json": json.dumps({"reason": "policy_block"}),
            }
        ],
        append=True,
    )
    runner.load_rows(
        "agent_eval.workload_thresholds",
        [
            {
                "apphub_application_id": "scd-app",
                "cost_center": "CC-OLD",
                "sla_latency_ms": 1000.0,
                "max_tool_calls": 2,
                "updated_at": "2026-11-25T09:00:00+00:00",
                "effective_from": "2026-11-25T09:00:00+00:00",
                "effective_to": "2026-11-25T10:00:00+00:00",
            },
            {
                "apphub_application_id": "scd-app",
                "cost_center": "CC-NEW",
                "sla_latency_ms": 5000.0,
                "max_tool_calls": 8,
                "updated_at": "2026-11-25T10:00:00+00:00",
                "effective_from": "2026-11-25T10:00:00+00:00",
                "effective_to": None,
            },
            {
                "apphub_application_id": "ext-cp-app",
                "cost_center": "CC-EXT",
                "sla_latency_ms": 2000.0,
                "is_external_counterparty": False,
                "updated_at": "2026-11-25T09:00:00+00:00",
                "effective_from": "2026-11-25T09:00:00+00:00",
                "effective_to": None,
            },
            {
                "apphub_application_id": "ext-cp-app",
                "cost_center": "CC-EXT",
                "sla_latency_ms": 2000.0,
                "is_external_counterparty": True,
                "updated_at": "2026-11-25T10:00:00+00:00",
                "effective_from": "2026-11-25T10:00:00+00:00",
                "effective_to": None,
            },
            {
                "apphub_application_id": "expired-thresh-app",
                "cost_center": "CC-EXPIRED",
                "sla_latency_ms": 999.0,
                "updated_at": "2026-11-25T08:00:00+00:00",
                "effective_from": "2026-11-25T08:00:00+00:00",
                "effective_to": "2026-11-25T09:00:00+00:00",
            },
        ],
        append=False,
    )
    ev_rows = [
        {
            **make_eval_result_row(
                eid, run_id, tid, "scd-app", rubric_id="groundedness_4pt_v1", evaluated_at=ts
            ),
            "case_id": case_id,
            "judge_prompt_sha256": "p" * 64,
        }
        for eid, run_id, tid, case_id, ts in (
            ("ev-ab-base", "run-base", "tr-scd-old", "case-ab-1", "2026-11-25T10:31:00+00:00"),
            ("ev-ab-same", "run-cand-same", "tr-scd-new", "case-ab-1", "2026-11-25T10:32:00+00:00"),
            (
                "ev-ab-drift",
                "run-cand-drift",
                "tr-scd-drift",
                "case-ab-1",
                "2026-11-25T10:33:00+00:00",
            ),
            ("ev-ab-p-b1", "run-base-part", "tr-scd-old", "case-p1", "2026-11-25T10:34:00+00:00"),
            ("ev-ab-p-b2", "run-base-part", "tr-scd-new", "case-p2", "2026-11-25T10:34:30+00:00"),
            ("ev-ab-p-c1", "run-cand-part", "tr-scd-old", "case-p1", "2026-11-25T10:35:00+00:00"),
        )
    ]
    runner.load_rows("agent_eval_internal.eval_results", ev_rows, append=False)


def _assert_h3_monitoring_and_burn(runner: OfflineSqlRunner) -> None:
    waste = {
        str(r["apphub_application_id"]): r
        for r in runner.query(
            "SELECT * FROM `agent_eval.v_wasted_spend_and_latency_monitoring`"
        ).rows
    }
    scd_w = waste["scd-app"]
    assert float(str(scd_w["p50_ttft_ms"])) >= 250.0
    assert float(str(scd_w["p95_ttft_ms"])) == pytest.approx(500.0)
    assert 0.0 < float(str(scd_w["avg_critical_path_latency_ratio"])) <= 1.0
    assert float(str(scd_w["wasted_retry_spend_usd"])) > 0.0
    assert float(str(scd_w["wasted_guardrail_blocked_spend_usd"])) > 0.0
    assert (
        float(str(scd_w["total_wasted_spend_usd"])) <= float(str(scd_w["total_spend_usd"])) + 1e-12
    )
    assert float(str(waste["burn-app"]["wasted_429_spend_usd"])) > 0.0

    breaches = runner.query(
        "SELECT apphub_application_id, sla_latency_ms, breach_reason, burn_lookback_ratio, "
        "burn_rate_5m, burn_rate_20m, predictive_burn_alert, burn_severity "
        "FROM `agent_eval.v_live_slo_and_429_breaches` ORDER BY window_5m_start"
    ).rows
    burn_rows = [r for r in breaches if r["apphub_application_id"] == "burn-app"]
    assert burn_rows
    assert float(str(burn_rows[-1]["burn_lookback_ratio"])) <= 4.0
    assert float(str(burn_rows[-1]["burn_rate_5m"])) >= 14.4
    assert float(str(burn_rows[-1]["burn_rate_20m"])) >= 14.4
    assert bool(burn_rows[-1]["predictive_burn_alert"]) is True
    assert burn_rows[-1]["burn_severity"] == "PAGE_FAST_BURN"
    scd_breaches = [r for r in breaches if r["apphub_application_id"] == "scd-app"]
    assert any(
        float(str(r["sla_latency_ms"])) == pytest.approx(1000.0)
        and r["breach_reason"] == "SLA_LATENCY"
        for r in scd_breaches
    )
    assert any(
        float(str(r["sla_latency_ms"])) == pytest.approx(5000.0) and r["breach_reason"] == "OK"
        for r in scd_breaches
    )


@pytest.mark.sql_runner
def test_h3_threshold_validity_ttft_waste_burn_weighted_p95_and_scaffold_parity() -> None:
    """`SQL-018` SCD-2 thresholds, hot scalar labels, TTFT/waste, predictive burn (`<=4`), hygiene, weighted p95, & A/B `scaffold_parity_ok`."""
    with open_runner_for_spans(
        _h3_sql_spans(),
        current_date_utc="2026-11-25",
        current_timestamp_utc="2026-11-25T12:00:00+00:00",
    ) as runner:
        _seed_h3_sql_tables(runner)

        tr_open = {
            str(r["trace_id"]): r
            for r in runner.query(
                "SELECT trace_id, service_name, workflow_name, agent_version, context_layer_sha256 "
                "FROM `showcase-project.silver_open.traces_open`("
                "TIMESTAMP '2026-11-25 09:00:00 UTC', TIMESTAMP '2026-11-25 11:00:00 UTC')"
            ).rows
        }
        assert tr_open["tr-scd-old"]["agent_version"] == "v2.1.0"
        assert tr_open["tr-scd-old"]["context_layer_sha256"] == "ctx-sha-aaa"

        eval_rows = {
            str(r["trace_id"]): r
            for r in runner.query(
                "SELECT trace_id, cost_center, sla_latency_ms, is_healthy_slow_tail "
                "FROM `agent_eval.v_trace_sql_evaluation` "
                "WHERE trace_id IN ('tr-scd-old', 'tr-scd-new', 'tr-scd-expired')"
            ).rows
        }
        assert eval_rows["tr-scd-old"]["cost_center"] == "CC-OLD"
        assert float(str(eval_rows["tr-scd-old"]["sla_latency_ms"])) == pytest.approx(1000.0)
        assert bool(eval_rows["tr-scd-old"]["is_healthy_slow_tail"]) is True
        assert eval_rows["tr-scd-new"]["cost_center"] == "CC-NEW"
        assert float(str(eval_rows["tr-scd-new"]["sla_latency_ms"])) == pytest.approx(5000.0)
        assert bool(eval_rows["tr-scd-new"]["is_healthy_slow_tail"]) is False
        assert eval_rows["tr-scd-expired"]["cost_center"] == "UNASSIGNED"

        _assert_h3_monitoring_and_burn(runner)

        hygiene = {
            str(r["apphub_application_id"]): r
            for r in runner.query("SELECT * FROM `agent_eval.v_hub_monitoring_hygiene`").rows
        }
        dark = hygiene["unregistered_app"]
        assert bool(dark["is_dark_agent"]) is True
        assert int(str(dark["dark_agent_traces"])) == 1
        assert int(str(dark["missing_identity_traces"])) == 1
        assert bool(dark["remote_fragment_pending"]) is True
        assert int(str(dark["remote_fragment_pending_traces"])) == 1
        assert bool(hygiene["scd-app"]["is_dark_agent"]) is False

        step1 = {
            str(r["apphub_application_id"]): r
            for r in runner.query(
                "SELECT apphub_application_id, p95_latency_ms FROM `agent_eval.v_step1_cost_per_outcome`"
            ).rows
        }
        assert float(str(step1["sampled-app"]["p95_latency_ms"])) == pytest.approx(100.0)

        nfr = {
            str(r["candidate_run_id"]): r
            for r in runner.query(
                "SELECT candidate_run_id, span_cost_delta_usd, caller_retry_delta, "
                "context_drift_traces, scaffold_parity_ok "
                "FROM `agent_eval.v_step3_policy_nfr_gate` WHERE baseline_run_id = 'run-base'"
            ).rows
        }
        assert bool(nfr["run-cand-same"]["scaffold_parity_ok"]) is True
        assert int(str(nfr["run-cand-same"]["context_drift_traces"])) == 0
        # Silver caller_retry_count is cumulative per 429 streak (0 + 1 + 2 = 3 across tr-scd-new's 3 spans).
        assert int(str(nfr["run-cand-same"]["caller_retry_delta"])) == 3
        assert float(str(nfr["run-cand-same"]["span_cost_delta_usd"])) > 0.0
        assert bool(nfr["run-cand-drift"]["scaffold_parity_ok"]) is False
        assert int(str(nfr["run-cand-drift"]["context_drift_traces"])) == 1

        part_nfr = runner.query(
            "SELECT missing_or_unscored_candidates, span_cost_delta_usd, caller_retry_delta, "
            "repeated_tool_call_delta, scaffold_parity_ok "
            "FROM `agent_eval.v_step3_policy_nfr_gate` "
            "WHERE baseline_run_id = 'run-base-part' AND candidate_run_id = 'run-cand-part'"
        ).rows[0]
        assert int(str(part_nfr["missing_or_unscored_candidates"])) == 1
        assert part_nfr["span_cost_delta_usd"] is None
        assert part_nfr["caller_retry_delta"] is None
        assert part_nfr["repeated_tool_call_delta"] is None
        assert bool(part_nfr["scaffold_parity_ok"]) is False

        ext_slices = runner.query(
            "SELECT outcome_id FROM `agent_eval.gold_effective_outcome_slices`("
            "TIMESTAMP '2026-11-25 09:00:00 UTC', TIMESTAMP '2026-11-25 11:00:00 UTC') "
            "WHERE outcome_id = 'out-ext-cp'"
        ).rows
        assert ext_slices == ()


@pytest.mark.unit
def test_s3_omitted_model_matches_explicit_highest_demand_model_pool() -> None:
    """`S-3`: omitted `--model` binds highest-demand model before matching `capacity_pools`."""
    hours = ("2026-11-25T08:00:00Z", "2026-11-25T09:00:00Z", "2026-11-25T10:00:00Z")
    burndown = [
        {
            "source_region": "us-central1",
            "usage_hour": ts,
            "timestamp": ts,
            "apphub_application_id": "s3-app",
            "tenant": "s3-app",
            "model_name": model,
            "model": model,
            "finops_traffic_type": "production_inference",
            "distinct_traces": 1,
            "span_count": 1,
            "input_tokens": int(tok),
            "cached_input_tokens": 0,
            "cached_tokens": 0,
            "uncached_input_tokens": int(tok),
            "output_tokens": 0,
            "thinking_tokens": 0,
            "thoughts_tokens": 0,
            "long_context_cliff_spans": 0,
            "weighted_burndown_tokens": tok,
            "precomputed_weighted_burndown_tokens": tok,
            "total_cost_usd": 0.0,
        }
        for ts in hours
        for model, tok in (("gemini-3.8-flash", 300_000.0), ("gemini-4-argon", 100_000.0))
    ]
    pools = [
        {
            "source_region": "us-central1",
            "model": "gemini-3.8-flash",
            "committed_units": 10.0,
            "unit_rate": 10.0,
            "reserved_capacity_tpm": 10_000.0,
            "effective_from": "2026-01-01T00:00:00Z",
            "effective_to": None,
        },
        {
            "source_region": "us-central1",
            "model": "gemini-4-argon",
            "committed_units": 5.0,
            "unit_rate": 10.0,
            "reserved_capacity_tpm": 5_000.0,
            "effective_from": "2026-01-01T00:00:00Z",
            "effective_to": None,
        },
    ]

    def _q(sql: str) -> list[dict[str, object]]:
        if "v_capacity_hourly_burndown_export" in sql:
            return burndown
        if "capacity_pools" in sql:
            return pools
        return []

    def _run(model_arg: str | None) -> tuple[str, float]:
        ns = argparse.Namespace(
            corpus="m2-live",
            scenario_file=None,
            project_id="demo-proj",
            dataset_id="agent_eval",
            location="US",
            from_time=None,
            to_time=None,
            silver_open_dataset="silver_open",
            silver_ref_dataset="silver_ref",
            gold_handoff_dataset=None,
            prefer_staged=False,
            model=model_arg,
            provisioned_gsus=10,
            reserved_fixed_cost_usd=None,
            reserved_pt_capacity_tokens=None,
            safety_headroom=0.85,
            max_hours=720,
        )
        env = build_capacity_export_envelope(ns, query_runner=_q)
        return env.model, env.three_pool_chargeback.reserved_pt_fixed_cost_usd

    auto_model, auto_cost = _run(None)
    exp_model, exp_cost = _run("gemini-3.8-flash")
    assert auto_model == exp_model == "gemini-3.8-flash"
    assert auto_cost == pytest.approx(300.0)
    assert exp_cost == pytest.approx(300.0)


@pytest.mark.sql_runner
def test_s4_governance_blocks_unknown_lifecycle_on_funded_long_term_ga_policy() -> None:
    """`S-4`: `pt_commitment_allowed` requires a positive `long_term_ga` lifecycle match."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-s4-1", "sp-s4-1", app_id="s4-app", model_name="unlisted-model", base_time=base
        ),
        make_span(
            "tr-s4-2",
            "sp-s4-2",
            app_id="s4-app",
            model_name="registered-unknown-model",
            offset_s=1,
            base_time=base,
        ),
        make_span(
            "tr-s4-3",
            "sp-s4-3",
            app_id="s4-app",
            model_name="gemini-3.8-flash",
            offset_s=2,
            base_time=base,
        ),
    ]
    with open_runner_for_spans(
        spans, current_date_utc="2026-11-25", current_timestamp_utc="2026-11-25T12:00:00+00:00"
    ) as runner:
        runner.load_rows(
            "agent_eval.workload_thresholds",
            [
                {
                    "apphub_application_id": "s4-app",
                    "funded_gsus": 4.0,
                    "lifecycle_track_policy": "long_term_ga_only",
                    "pt_commitment_months": 0,
                    "updated_at": base.isoformat(),
                }
            ],
            append=False,
        )
        runner.load_rows(
            "agent_eval.model_pricing_catalog",
            [
                {
                    "model_name": "registered-unknown-model",
                    "provider": "google",
                    "lifecycle_track": "unknown",
                    "effective_start": "2026-01-01T00:00:00+00:00",
                    "effective_end": "2099-12-31T23:59:59+00:00",
                    "input_usd_per_1m": 0.15,
                    "cached_input_usd_per_1m": 0.015,
                    "output_usd_per_1m": 0.60,
                    "long_context_threshold_tokens": 200_000,
                    "long_context_input_usd_per_1m": 0.30,
                    "long_context_cached_usd_per_1m": 0.03,
                    "long_context_output_usd_per_1m": 2.50,
                    "burndown_uncached_weight": 1.0,
                    "burndown_cached_weight": 0.1,
                    "burndown_output_weight": 4.0,
                    "burndown_long_uncached_weight": 2.0,
                    "burndown_long_cached_weight": 0.2,
                    "burndown_long_output_weight": 7.5,
                    "priority_paygo_multiplier": 1.8,
                    "flex_paygo_multiplier": 0.5,
                    "min_cache_tokens": 1024,
                }
            ],
            append=True,
        )
        by_model = {
            str(r["model_name"]): (
                str(r["model_lifecycle_track"]),
                bool(r["pt_commitment_allowed"]),
            )
            for r in runner.query(
                "SELECT model_name, model_lifecycle_track, pt_commitment_allowed "
                "FROM `agent_eval.v_app_risk_governance` WHERE apphub_application_id = 's4-app'"
            ).rows
        }
    assert by_model["unlisted-model"] == ("unknown", False)
    assert by_model["registered-unknown-model"] == ("unknown", False)
    assert by_model["gemini-3.8-flash"] == ("long_term_ga", True)


@pytest.mark.unit
def test_s6_purchased_units_or_assumed_flag_even_when_cost_known() -> None:
    """`S-6`: 1- and 10-unit orders never silently yield 4; explicit overrides hold; cost-only flags assumed."""
    h0 = "2026-12-01T00:00:00Z"
    row = HourlyBurndownExportRow(
        source_region="us-central1",
        usage_hour=h0,
        timestamp=h0,
        apphub_application_id="s6-app",
        tenant="s6-app",
        model_name="gemini-3.8-flash",
        model="gemini-3.8-flash",
        finops_traffic_type="production_inference",
        distinct_traces=1,
        span_count=1,
        input_tokens=1,
        cached_input_tokens=0,
        cached_tokens=0,
        uncached_input_tokens=1,
        output_tokens=1,
        thinking_tokens=0,
        thoughts_tokens=0,
        long_context_cliff_spans=0,
        weighted_burndown_tokens=60_000.0,
        precomputed_weighted_burndown_tokens=60_000.0,
        total_cost_usd=0.0,
    ).model_dump()

    def _run(
        pools: list[dict[str, object]],
        gsus: int | None = None,
        cost: float | None = None,
        cap: float | None = None,
        to_time: str | None = None,
    ) -> tuple[int, bool]:
        ns = argparse.Namespace(
            corpus="m2-live",
            scenario_file=None,
            project_id="demo-proj",
            dataset_id="agent_eval",
            location="US",
            from_time=h0 if to_time else None,
            to_time=to_time,
            silver_open_dataset="silver_open",
            silver_ref_dataset="silver_ref",
            gold_handoff_dataset=None,
            prefer_staged=False,
            model="gemini-3.8-flash",
            provisioned_gsus=gsus,
            reserved_fixed_cost_usd=cost,
            reserved_pt_capacity_tokens=cap,
            safety_headroom=0.85,
            max_hours=720,
        )

        def _query(sql: str) -> list[dict[str, object]]:
            if "v_capacity_hourly_burndown_export" in sql:
                return [row]
            return pools if "capacity_pools" in sql else []

        env = build_capacity_export_envelope(ns, query_runner=_query)
        return env.residual_schedule_requests[
            "us-central1"
        ].provisioned_gsus, env.reservation_assumed

    def _pool(units: float) -> list[dict[str, object]]:
        return [
            {
                "source_region": "us-central1",
                "model": "gemini-3.8-flash",
                "committed_units": units,
                "unit_rate": 10.0,
                "reserved_capacity_tpm": 1_000.0 * units,
                "effective_from": h0,
                "effective_to": None,
            }
        ]

    for units in (1, 10):
        assert _run(_pool(float(units))) == (units, False)
    assert _run(_pool(10.0), gsus=6) == (6, False)
    assert _run([], cost=100.0) == (4, True)
    assert _run([], cap=60_000.0) == (4, True)
    assert _run(_pool(1.5)) == (4, True)
    assert _run([{**_pool(10.0)[0], "unit_rate": 0.0}]) == (10, True)
    h1 = "2026-12-01T01:00:00Z"
    assert _run(
        [{**_pool(2.0)[0], "effective_to": h1}, {**_pool(5.0)[0], "effective_from": h1}],
        to_time="2026-12-01T02:00:00Z",
    ) == (4, True)
