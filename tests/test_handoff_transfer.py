"""Two-region sequential Hub transfer, one-unit staging isolation, and CLI adapter tests (`ADR-055`)."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from bq_eval.cli.app import main as cli_main
from bq_eval.core.contract.handoff import HandoffTransferSpec
from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix
from bq_eval.deploy.engine.bootstrap import render_bootstrap_statements
from bq_eval.deploy.engine.handoff_transfer import (
    compute_transfer_manifest_sha256,
    execute_bigquery_handoff_transfer,
    render_gcs_bridge_transfer_sql,
    render_same_location_transfer_sql,
)
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import (
    BRONZE_LOG_EXTRA_COLS,
    BRONZE_SPAN_EXTRA_COLS,
    SHAPE3_EXTRA_COLS,
    populate_runner_from_spans,
)
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import make_span, seed_sme_confusion
from tests.test_gold_hub_handoff import _open_isolated_gold_hub_runner

_WINDOW_FROM = "2026-11-25T09:00:00+00:00"
_WINDOW_TO = "2026-11-25T11:00:00+00:00"
_BASE_TIME = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)

pytestmark = pytest.mark.sql_runner


def _open_regional_runner(
    *,
    source_region: str,
    session_user: str = "full-staging-sa@example.invalid",
) -> OfflineSqlRunner:
    """Boot a 720h Silver + Gold runner stamped with `source_region`."""
    runner = OfflineSqlRunner(
        RunnerConfig(
            current_date_utc="2026-11-25",
            current_timestamp_utc="2026-11-25T12:00:00+00:00",
            default_dataset="agent_eval",
            session_user=session_user,
        )
    )
    runner.load_rows("obs_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
    runner.load_rows("platform_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
    runner.load_rows("obs_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
    runner.load_rows("platform_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
    runner.load_rows("silver_restricted.shape3_payloads", (), extra_columns=SHAPE3_EXTRA_COLS)
    stmts = render_bootstrap_statements(
        mode="gold",
        project_id="test-proj",
        gold_lookback_hours=720,
        source_region=source_region,
    )
    for _, stmt in stmts:
        runner.register_sql(stmt)
    return runner


def _seed_region_workload(
    region: OfflineSqlRunner,
    *,
    prefix: str,
    app_id: str,
    business_unit: str,
    bq_cost_usd: float,
) -> None:
    spans = [
        *[
            make_span(
                f"tr-{prefix}-ok-{i:02d}",
                f"sp-{prefix}-ok-{i:02d}",
                app_id=app_id,
                outcome_id=f"out-{prefix}-{i % 4}",
                offset_s=i,
                base_time=_BASE_TIME,
                attributes={
                    "gcp.apphub.business_unit": business_unit,
                    "bq_eval.tenant_id": f"tenant-{prefix}-{i % 2}",
                },
            )
            for i in range(12)
        ],
        *[
            make_span(
                f"tr-{prefix}-slow-{i:02d}",
                f"sp-{prefix}-slow-{i:02d}",
                app_id=app_id,
                outcome_id=f"out-{prefix}-{i % 4}",
                latency_ms=7_500.0,
                offset_s=30 + i,
                base_time=_BASE_TIME,
                attributes={
                    "gcp.apphub.business_unit": business_unit,
                    "bq_eval.tenant_id": f"tenant-{prefix}-0",
                },
            )
            for i in range(6)
        ],
    ]
    bq_jobs = [
        BqQueryCostRow(
            job_id=f"job-{prefix}-1",
            apphub_application_id=app_id,
            outcome_id=f"out-{prefix}-0",
            total_bytes_billed=1024**3,
            total_slot_ms=400,
            pricing_mode="on_demand",
            query_cost_usd=bq_cost_usd,
        )
    ]
    populate_runner_from_spans(region, spans, bq_query_jobs=bq_jobs)
    region.load_rows(
        "silver_internal.workflow_events_sor",
        [
            {
                "event_id": f"ev-close-{prefix}-{idx}",
                "event_time": "2026-11-25T10:05:00+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": f"out-{prefix}-{idx}",
                "trace_id": f"tr-{prefix}-ok-{idx:02d}",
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
    region.load_rows(
        "agent_eval.eval_results",
        [
            {
                "eval_id": f"ev-{prefix}-{sp.trace_id}",
                "eval_run_id": f"run-{prefix}-1",
                "trace_id": sp.trace_id,
                "apphub_application_id": app_id,
                "rubric_id": "groundedness_4pt_v1",
                "judge_model": "gemini-3.8-flash",
                "sampling_stratum": "ERROR_OR_SLA_TAIL" if sp.latency_ms > 5000 else "CANARY_5PCT",
                "rule0_pass": True,
                "reasoning_trace": f"PRIVATE_RATIONALE_{prefix.upper()}",
                "ordinal_score": 4 if idx % 4 != 0 else 1,
                "binary_pass": idx % 4 != 0,
                "judge_status": "SCORED",
                "judge_input_tokens": 500,
                "judge_output_tokens": 50,
                "judge_thinking_tokens": 0,
                "evaluated_at": "2026-11-25T10:06:00+00:00",
            }
            for idx, sp in enumerate(spans)
        ],
        append=True,
    )
    seed_sme_confusion(
        region,
        app_id,
        ConfusionMatrix(tp=16, fn=1, tn=8, fp=1),
        sampling_stratum="HEALTHY_POPULATION",
    )
    seed_sme_confusion(
        region,
        app_id,
        ConfusionMatrix(tp=14, fn=1, tn=7, fp=1),
        sampling_stratum="ERROR_OR_SLA_TAIL",
    )


def _assert_37_columns_equal(
    actual: Mapping[str, Any],
    expected: Mapping[str, Any],
    cols: Sequence[str],
    *,
    label: str,
) -> None:
    assert len(cols) == 37
    for col in cols:
        av, ev = actual[col], expected[col]
        if isinstance(ev, (int, float)) and not isinstance(ev, bool):
            assert av is not None, f"{label}.{col}: expected {ev}, got None"
            assert float(str(av)) == pytest.approx(float(ev), abs=1e-12), (
                f"{label}.{col}: {av} != {ev}"
            )
        else:
            assert av == ev, f"{label}.{col}: {av!r} != {ev!r}"


def test_two_region_sequential_transfer_matches_all_37_hub_columns() -> None:
    """A 0-stand-in Hub fed solely by transfer matches all 37 columns for two regions loaded sequentially."""
    with (
        _open_regional_runner(source_region="us-central1") as us_reg,
        _open_regional_runner(source_region="europe-west1") as eu_reg,
        _open_isolated_gold_hub_runner() as hub,
    ):
        _seed_region_workload(
            us_reg, prefix="us", app_id="us-kyc-app", business_unit="retail", bq_cost_usd=0.04
        )
        _seed_region_workload(
            eu_reg, prefix="eu", app_id="eu-claims-app", business_unit="claims", bq_cost_usd=0.07
        )

        us_reg.call_procedure("agent_eval.refresh_gold_open_staging", _WINDOW_FROM, _WINDOW_TO)
        us_reg.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
        )
        eu_reg.call_procedure("agent_eval.refresh_gold_open_staging", _WINDOW_FROM, _WINDOW_TO)
        eu_reg.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
        )

        us_live_res = us_reg.query(
            "SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'us-kyc-app'"
        )
        eu_live_res = eu_reg.query(
            "SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'eu-claims-app'"
        )
        cols = us_live_res.columns
        us_live = us_live_res.rows[0]
        eu_live = eu_live_res.rows[0]
        assert us_live["calibration_status"] == "CALIBRATED"
        assert eu_live["calibration_status"] == "CALIBRATED"

        r_us = transfer_region_to_hub_offline(
            us_reg, hub, source_region="us-central1", from_time=_WINDOW_FROM, to_time=_WINDOW_TO
        )
        assert (
            r_us.trace_eval_count == 18 and r_us.outcome_count == 4 and r_us.bq_query_job_count == 1
        )
        expected_us_sha = compute_transfer_manifest_sha256(
            source_region="us-central1",
            batch_id=r_us.batch_id,
            window_from_time=_WINDOW_FROM,
            window_to_time=_WINDOW_TO,
            counts={
                "gold_handoff_trace_eval": r_us.trace_eval_count,
                "gold_handoff_outcomes": r_us.outcome_count,
                "gold_handoff_outcome_traces": r_us.outcome_trace_count,
                "gold_handoff_eval_verdicts": r_us.eval_verdict_count,
                "gold_handoff_sme_labels": r_us.sme_label_count,
                "gold_handoff_bq_query_jobs": r_us.bq_query_job_count,
                "gold_handoff_tombstones": r_us.tombstone_count,
                "gold_handoff_staging_runs": r_us.staging_run_count,
                "gold_handoff_open_waterfall": r_us.open_waterfall_count,
                "gold_handoff_open_kpi": r_us.open_kpi_count,
                "gold_handoff_request_reconciliation": len(
                    hub.query(
                        "SELECT * FROM `agent_eval_handoff.gold_handoff_request_reconciliation` "
                        "WHERE source_region = 'us-central1'"
                    ).rows
                ),
                "gold_handoff_nudge_events": len(
                    hub.query(
                        "SELECT * FROM `agent_eval_handoff.gold_handoff_nudge_events` "
                        "WHERE source_region = 'us-central1'"
                    ).rows
                ),
                "gold_handoff_burst_metrics_1m": len(
                    hub.query(
                        "SELECT * FROM `agent_eval_handoff.gold_handoff_burst_metrics_1m` "
                        "WHERE source_region = 'us-central1'"
                    ).rows
                ),
                "gold_handoff_app_registry": len(
                    hub.query(
                        "SELECT * FROM `agent_eval_handoff.gold_handoff_app_registry` "
                        "WHERE source_region = 'us-central1'"
                    ).rows
                ),
                "gold_handoff_capacity_pools": len(
                    hub.query(
                        "SELECT * FROM `agent_eval_handoff.gold_handoff_capacity_pools` "
                        "WHERE source_region = 'us-central1'"
                    ).rows
                ),
                "gold_handoff_capacity_allocations": len(
                    hub.query(
                        "SELECT * FROM `agent_eval_handoff.gold_handoff_capacity_allocations` "
                        "WHERE source_region = 'us-central1'"
                    ).rows
                ),
                "gold_handoff_allowed_models": len(
                    hub.query(
                        "SELECT * FROM `agent_eval_handoff.gold_handoff_allowed_models` "
                        "WHERE source_region = 'us-central1'"
                    ).rows
                ),
                "gold_handoff_workload_thresholds": len(
                    hub.query(
                        "SELECT * FROM `agent_eval_handoff.gold_handoff_workload_thresholds` "
                        "WHERE source_region = 'us-central1'"
                    ).rows
                ),
            },
        )
        assert r_us.manifest_sha256 == expected_us_sha

        r_eu = transfer_region_to_hub_offline(
            eu_reg, hub, source_region="europe-west1", from_time=_WINDOW_FROM, to_time=_WINDOW_TO
        )
        assert (
            r_eu.trace_eval_count == 18 and r_eu.outcome_count == 4 and r_eu.bq_query_job_count == 1
        )

        # Re-run region 1 to verify idempotency and zero cross-region deletion.
        r_us_replay = transfer_region_to_hub_offline(
            us_reg, hub, source_region="us-central1", from_time=_WINDOW_FROM, to_time=_WINDOW_TO
        )
        assert r_us_replay.manifest_sha256 == r_us.manifest_sha256

        hub_by_app = {
            str(r["apphub_application_id"]): r
            for r in hub.query("SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary`").rows
        }
        assert set(hub_by_app) == {"us-kyc-app", "eu-claims-app"}
        _assert_37_columns_equal(hub_by_app["us-kyc-app"], us_live, cols, label="us-kyc-app")
        _assert_37_columns_equal(hub_by_app["eu-claims-app"], eu_live, cols, label="eu-claims-app")

        batches = hub.query("SELECT * FROM `agent_eval_handoff.gold_handoff_batches`").rows
        assert {str(b["source_region"]) for b in batches} == {"us-central1", "europe-west1"}
        verdicts = hub.query("SELECT * FROM `agent_eval_handoff.gold_handoff_eval_verdicts`").rows
        assert len(verdicts) == 36
        assert all("PRIVATE_RATIONALE" not in str(row) for row in verdicts)


def _assert_multi_bu_and_completeness_guards(
    runner: OfflineSqlRunner,
    *,
    full_sa: str,
    retail_sa: str,
) -> None:
    runner.set_session_user(full_sa)
    runner.call_procedure(
        "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
    )

    unowned_sa = "unowned-admin-sa@example.invalid"
    both_bu_sa = "both-bu-sa@example.invalid"
    runner.load_rows(
        "silver_internal.unit_entitlements",
        [
            {"principal_email": unowned_sa, "business_unit": "__unowned__", "tenant_id": "*"},
            {"principal_email": both_bu_sa, "business_unit": "retail", "tenant_id": "*"},
            {"principal_email": both_bu_sa, "business_unit": "finance", "tenant_id": "*"},
        ],
        append=True,
    )
    for sa in (unowned_sa, both_bu_sa):
        runner.set_session_user(sa)
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
        )
        xbu_rows = runner.query(
            "SELECT outcome_id, business_unit FROM `agent_eval_handoff.gold_handoff_outcomes` "
            "WHERE outcome_id = 'out-fin-0'"
        ).rows
        assert len(xbu_rows) == 1
        assert xbu_rows[0]["business_unit"] is None

    runner.register_sql(
        "CREATE OR REPLACE TABLE FUNCTION `test-proj.silver_restricted.traces`("
        "from_time TIMESTAMP, to_time TIMESTAMP) AS ("
        "SELECT t.*, t.restricted_labels AS labels "
        "FROM `test-proj.silver_internal.traces_base`(from_time, to_time) AS t "
        "WHERE t.trace_id != 'tr-ret-0'"
        ");"
    )
    runner.set_session_user(retail_sa)
    with pytest.raises(RuntimeError, match="open vs restricted settled trace count mismatch"):
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
        )
    ret_traces = runner.query(
        "SELECT trace_id FROM `agent_eval_handoff.gold_handoff_trace_eval` "
        "WHERE business_unit = 'retail'"
    ).rows
    assert len(ret_traces) == 6


def test_one_unit_staging_preserves_peer_unit_and_blocks_partial_or_cross_bu() -> None:
    """One-unit staging leaves peer units intact (6/6 verified); partial-tenant, unentitled, and cross-BU runs refuse."""
    full_sa = "full-sa@example.invalid"
    retail_sa = "retail-sa@example.invalid"
    partial_sa = "tenant-only-sa@example.invalid"
    nobody_sa = "unentitled-sa@example.invalid"

    spans = [
        *[
            make_span(
                f"tr-ret-{i}",
                f"sp-ret-{i}",
                app_id="retail-app",
                outcome_id=f"out-ret-{i}",
                offset_s=i,
                base_time=_BASE_TIME,
                attributes={
                    "gcp.apphub.business_unit": "retail",
                    "bq_eval.tenant_id": "t-ret-1",
                },
            )
            for i in range(6)
        ],
        *[
            make_span(
                f"tr-fin-{i}",
                f"sp-fin-{i}",
                app_id="finance-app",
                outcome_id=f"out-fin-{i}",
                offset_s=10 + i,
                base_time=_BASE_TIME,
                attributes={
                    "gcp.apphub.business_unit": "finance",
                    "bq_eval.tenant_id": "t-fin-1",
                },
            )
            for i in range(6)
        ],
    ]
    close_events = [
        {
            "event_id": f"ev-close-{prefix}-{i}",
            "event_time": "2026-11-25T10:05:00+00:00",
            "event_type": "outcome.closed",
            "source_system": "core_ledger",
            "outcome_id": f"out-{prefix}-{i}",
            "trace_id": f"tr-{prefix}-{i}",
            "payload_json": '{"outcome_status":"succeeded","evaluation_score_label":"verified"}',
        }
        for prefix in ("ret", "fin")
        for i in range(6)
    ]

    with _open_regional_runner(source_region="us-central1", session_user=full_sa) as runner:
        populate_runner_from_spans(runner, spans)
        runner.load_rows("silver_internal.workflow_events_sor", close_events, append=True)
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {"principal_email": retail_sa, "business_unit": "retail", "tenant_id": "*"},
                {"principal_email": partial_sa, "business_unit": "retail", "tenant_id": "t-ret-1"},
            ],
            append=True,
        )

        # Full-entitlement SA stages both retail and finance cleanly.
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
        )

        # Re-run as retail-only SA: finance rows MUST remain intact (6 traces, 6/6 verified outcomes).
        runner.set_session_user(retail_sa)
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
        )

        fin_traces = runner.query(
            "SELECT trace_id FROM `agent_eval_handoff.gold_handoff_trace_eval` "
            "WHERE business_unit = 'finance'"
        ).rows
        fin_outcomes = runner.query(
            "SELECT outcome_id, is_verified FROM `agent_eval_handoff.gold_handoff_outcomes` "
            "WHERE business_unit = 'finance'"
        ).rows
        fin_cpvo = runner.query(
            "SELECT total_outcomes, verified_outcomes, cost_per_verified_outcome_usd "
            "FROM `agent_eval.v_hub_cost_per_verified_outcome` "
            "WHERE apphub_application_id = 'finance-app'"
        ).rows[0]
        assert len(fin_traces) == 6
        assert len(fin_outcomes) == 6
        assert sum(int(str(r["is_verified"])) for r in fin_outcomes) == 6
        assert int(str(fin_cpvo["total_outcomes"])) == 6
        assert int(str(fin_cpvo["verified_outcomes"])) == 6
        assert fin_cpvo["cost_per_verified_outcome_usd"] is not None

        # Tenant-partial SA MUST be refused before modifying any rows.
        runner.set_session_user(partial_sa)
        with pytest.raises(RuntimeError, match="tenant-scoped"):
            runner.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
            )

        # Unentitled SA MUST be refused before modifying any rows.
        runner.set_session_user(nobody_sa)
        with pytest.raises(RuntimeError, match="zero unit_entitlements"):
            runner.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
            )

        # Cross-BU outcome spanning retail + finance MUST be refused for retail-only SA (leaving existing rows untouched).
        runner.load_rows(
            "silver_internal.workflow_events_sor",
            [
                {
                    "event_id": "ev-xbu-link",
                    "event_time": "2026-11-25T10:06:00+00:00",
                    "event_type": "outcome.linked",
                    "source_system": "core_ledger",
                    "outcome_id": "out-ret-0",
                    "trace_id": "tr-ret-0",
                    "payload_json": '{"linked_outcome_id":"out-fin-0"}',
                }
            ],
            append=True,
        )
        runner.set_session_user(retail_sa)
        with pytest.raises(RuntimeError, match="span business units outside caller entitlements"):
            runner.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
            )
        _assert_multi_bu_and_completeness_guards(runner, full_sa=full_sa, retail_sa=retail_sa)


def test_bigquery_transfer_adapters_and_cli_rendering(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Both BigQuery transfer adapters and `bq-eval transfer-handoff` CLI enforce contracts and receipts."""
    spec = HandoffTransferSpec(
        source_region="europe-west2",
        from_time="2026-11-25T09:00:00Z",
        to_time="2026-11-25T11:00:00Z",
        source_project="reg-eu-proj",
        hub_project="hub-eu-proj",
    )
    same_sql = render_same_location_transfer_sql(spec)
    assert "BEGIN TRANSACTION;" in same_sql and "COMMIT TRANSACTION;" in same_sql
    assert "source_region = 'europe-west2'" in same_sql
    assert "v_eval_verdicts_text_free" in same_sql
    assert "eval_results" not in same_sql
    assert "reasoning_trace" not in same_sql
    assert "tenant_id" not in same_sql

    exp_sql, load_sql = render_gcs_bridge_transfer_sql(
        spec.model_copy(update={"staging_gcs_uri": "gs://hub-eu-bridge/handoff"})
    )
    assert exp_sql.count("EXPORT DATA OPTIONS") == 19
    assert load_sql.count("LOAD DATA OVERWRITE") == 19
    assert "LOAD DATA OVERWRITE TEMP TABLE" not in load_sql
    assert "CREATE OR REPLACE TEMP TABLE _xfer_gold_handoff_sme_labels" in load_sql
    assert "IF v_cnt_gold_handoff_sme_labels > 0 THEN" in load_sql
    assert "loaded row manifest mismatch" in load_sql
    assert "gs://hub-eu-bridge/handoff/region=europe-west2/" in exp_sql
    assert "gs://hub-eu-bridge/handoff/region=europe-west2/" in load_sql

    executed: list[tuple[str, str]] = []

    def _mock_src(sql: str) -> Sequence[Mapping[str, object]]:
        executed.append(("src", sql))
        return ()

    def _mock_hub(sql: str) -> Sequence[Mapping[str, object]]:
        executed.append(("hub", sql))
        if sql.startswith("SELECT MAX(watermark_to_time)"):
            return ({"watermark_to_time": "2026-11-25T08:45:00+00:00"},)
        if sql.startswith("SELECT * FROM"):
            return (
                {
                    "source_region": "europe-west2",
                    "batch_id": "xfer-europe-west2-20261125T090000Z-20261125T110000Z",
                    "window_from_time": "2026-11-25T09:00:00+00:00",
                    "window_to_time": "2026-11-25T11:00:00+00:00",
                    "trace_eval_count": 12,
                    "outcome_count": 3,
                    "outcome_trace_count": 12,
                    "eval_verdict_count": 6,
                    "sme_label_count": 20,
                    "bq_query_job_count": 2,
                    "manifest_sha256": "a" * 64,
                    "transferred_at": "2026-11-25T11:05:00+00:00",
                },
            )
        return ()

    receipt = execute_bigquery_handoff_transfer(
        spec.model_copy(
            update={"transport": "gcs_bridge", "staging_gcs_uri": "gs://hub-eu-bridge/handoff"}
        ),
        source_runner=_mock_src,
        hub_runner=_mock_hub,
    )
    assert [tag for tag, _ in executed] == ["hub", "src", "hub", "hub"]
    assert (
        "DECLARE v_wm_from TIMESTAMP DEFAULT TIMESTAMP '2026-11-25 08:45:00.000000 UTC';"
        in executed[1][1]
    )
    assert "staged_at > v_wm_from" in executed[1][1]
    assert receipt.trace_eval_count == 12 and receipt.eval_verdict_count == 6

    out_sql = tmp_path / "bridge.sql"
    rc = cli_main(
        [
            "transfer-handoff",
            "--source-region",
            "us-central1",
            "--from-time",
            "2026-11-25T09:00:00Z",
            "--to-time",
            "2026-11-25T11:00:00Z",
            "--source-project",
            "reg-us-proj",
            "--hub-project",
            "hub-us-proj",
            "--transport",
            "gcs_bridge",
            "--staging-gcs-uri",
            "gs://hub-us-bridge/handoff",
            "--sql-out",
            str(out_sql),
            "--format",
            "json",
        ]
    )
    assert rc == 0
    cli_payload = json.loads(capsys.readouterr().out)
    assert cli_payload["transport"] == "gcs_bridge"
    assert (tmp_path / "bridge.export.sql").is_file()
    assert (tmp_path / "bridge.load.sql").is_file()

    # Missing staging_gcs_uri for gcs_bridge returns CLI error code 2.
    bad_rc = cli_main(
        [
            "transfer-handoff",
            "--source-region",
            "us-central1",
            "--from-time",
            "2026-11-25T09:00:00Z",
            "--to-time",
            "2026-11-25T11:00:00Z",
            "--source-project",
            "reg-us-proj",
            "--hub-project",
            "hub-us-proj",
            "--transport",
            "gcs_bridge",
        ]
    )
    assert bad_rc == 2
    capsys.readouterr()


def _run_rendered_gcs_bridge_offline(
    region: OfflineSqlRunner,
    hub: OfflineSqlRunner,
    export_sql: str,
    load_sql: str,
    *,
    drop_table_row: str | None = None,
) -> None:
    """Execute rendered Mode-3 `(export_sql, load_sql)` via an in-memory GCS Parquet store."""
    from bq_eval.deploy.engine.bootstrap import split_sql_statements_stdlib

    gcs_store: dict[str, tuple[tuple[str, ...], list[dict[str, Any]]]] = {}
    export_re = re.compile(
        r"(?is)^EXPORT\s+DATA\s+OPTIONS\s*\([^)]*uri\s*=\s*'([^']+)'[^)]*\)\s*AS\s+([\s\S]+)$"
    )
    export_preamble: list[str] = []
    export_selects: list[tuple[str, str]] = []
    for stmt in split_sql_statements_stdlib(export_sql):
        em = export_re.match(stmt)
        if em is not None:
            export_selects.append((em.group(1), em.group(2).strip()))
        else:
            export_preamble.append(stmt)
    region.execute_script(";\n".join(export_preamble) + ";")
    # Capture EXPORT DATA queries while region temp tables remain active on the same connection.
    for uri, select_sql in export_selects:
        sql_with_vars = (
            select_sql.replace("v_batch", "'xfer-us-central1-gcs-bridge'")
            .replace("v_from", "TIMESTAMP '2026-11-25 09:00:00.000000 UTC'")
            .replace("v_to", "TIMESTAMP '2026-11-25 11:00:00.000000 UTC'")
        )
        res = region.query(sql_with_vars)
        rows = [dict(r) for r in res.rows]
        if drop_table_row and f"/{drop_table_row}/" in uri and rows:
            rows = rows[:-1]
        gcs_store[uri] = (res.columns, rows)

    load_re = re.compile(
        r"(?is)LOAD\s+DATA\s+OVERWRITE\s+`[^.]+\.([^`]+)`[\s\S]*?uris\s*=\s*\['([^']+)'\]\s*\);"
    )
    loaded_uris: list[tuple[str, str]] = []

    def _strip_load(match: re.Match[str]) -> str:
        loaded_uris.append((match.group(1), match.group(2)))
        return ""

    executable_load_sql = load_re.sub(_strip_load, load_sql)
    for stage_fqn, uri in loaded_uris:
        cols, rows = gcs_store[uri]
        hub.load_rows(stage_fqn, rows, extra_columns=cols, append=False)
    hub.execute_script(executable_load_sql)


def test_gcs_bridge_rendered_sql_executes_offline_and_blocks_tampering() -> None:
    """Rendered Mode-3 GCS bridge export/load scripts execute offline and refuse tampered row counts."""
    spec = HandoffTransferSpec(
        source_region="us-central1",
        from_time=_WINDOW_FROM,
        to_time=_WINDOW_TO,
        source_project="test-proj",
        hub_project="hub-proj",
        transport="gcs_bridge",
        staging_gcs_uri="gs://hub-us-bridge/handoff",
        batch_id="xfer-us-central1-gcs-bridge",
    )
    export_sql, load_sql = render_gcs_bridge_transfer_sql(spec)
    with (
        _open_regional_runner(source_region="us-central1") as region,
        _open_isolated_gold_hub_runner() as hub,
        _open_isolated_gold_hub_runner() as tamper_hub,
    ):
        _seed_region_workload(
            region, prefix="gcs", app_id="gcs-app", business_unit="retail", bq_cost_usd=0.06
        )
        region.call_procedure("agent_eval.refresh_gold_open_staging", _WINDOW_FROM, _WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
        )
        _run_rendered_gcs_bridge_offline(region, hub, export_sql, load_sql)
        batches = hub.query("SELECT * FROM `agent_eval_handoff.gold_handoff_batches`").rows
        assert len(batches) == 1
        assert batches[0]["transport_mode"] == "gcs_bridge"
        assert int(str(batches[0]["trace_eval_count"])) == 18
        assert int(str(batches[0]["outcome_count"])) == 4

        with pytest.raises(RuntimeError, match="loaded row manifest mismatch"):
            _run_rendered_gcs_bridge_offline(
                region,
                tamper_hub,
                export_sql,
                load_sql,
                drop_table_row="gold_handoff_trace_eval",
            )
        assert (
            tamper_hub.query("SELECT * FROM `agent_eval_handoff.gold_handoff_batches`").rows == ()
        )
