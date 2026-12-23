"""Watermark catch-up, tombstones, cross-region key isolation, direct script execution & closure tests (`ADR-056`)."""

from __future__ import annotations

import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import HANDOFF_SCHEMA_TABLES, HandoffTransferSpec
from bq_eval.core.contract.results import BqQueryCostRow
from bq_eval.core.engine.sql_render import bootstrap_statements
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from bq_eval.deploy.engine.handoff_transfer import render_same_location_transfer_sql
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import (
    BRONZE_LOG_EXTRA_COLS,
    BRONZE_SPAN_EXTRA_COLS,
    SHAPE3_EXTRA_COLS,
    populate_runner_from_spans,
)
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import REPO_ROOT, SQL_DIR, make_eval_result_row, make_span
from tests.support import open_isolated_gold_hub_runner, open_regional_runner, seed_region_workload


def _close_ev(eid: str, oid: str, tid: str, ts: str) -> dict[str, object]:
    return {
        "event_id": eid,
        "event_time": ts,
        "event_type": "outcome.closed",
        "source_system": "core_ledger",
        "outcome_id": oid,
        "trace_id": tid,
        "payload_json": '{"outcome_status":"succeeded","evaluation_score_label":"verified"}',
    }


@pytest.mark.sql_runner
def test_watermark_catchup_late_trace_and_settle_boundary() -> None:
    """Watermark transfer catches up >2h late traces and back-dated staging preserves 5-min boundary traces."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        t_initial = datetime(2026, 11, 25, 9, 30, 0, tzinfo=UTC)
        # Boundary trace started at 09:58 and arrived at 10:01 (unsettled for [09:00, 10:00) at 5-min settle).
        t_boundary = datetime(2026, 11, 25, 9, 58, 0, tzinfo=UTC)
        spans = [
            make_span(
                "tr-wm-1",
                "sp-wm-1",
                app_id="wm-app",
                outcome_id="out-wm-1",
                base_time=t_initial,
                attributes={"gcp.apphub.business_unit": "retail"},
            ),
            make_span(
                "tr-boundary",
                "sp-boundary",
                app_id="wm-app",
                outcome_id="out-wm-2",
                base_time=t_boundary,
                latency_ms=180_000.0,
                attributes={"gcp.apphub.business_unit": "retail"},
            ),
        ]
        populate_runner_from_spans(region, spans)
        region.load_rows(
            "silver_internal.workflow_events_sor",
            [
                _close_ev("ev-wm-1", "out-wm-1", "tr-wm-1", "2026-11-25T09:35:00+00:00"),
                _close_ev("ev-wm-2", "out-wm-2", "tr-boundary", "2026-11-25T10:02:00+00:00"),
            ],
            append=True,
        )

        # Window 1 [09:00, 10:00) staged at 10:05: settles tr-wm-1 only (tr-boundary arrived at 10:01 > 09:55).
        region.set_current_timestamp("2026-11-25T10:05:00+00:00")
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T09:00:00+00:00",
            "2026-11-25T10:00:00+00:00",
        )
        r1 = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T10:00:00+00:00",
        )
        assert r1.trace_eval_count == 1
        assert r1.watermark_to_time.startswith("2026-11-25T10:05:00")

        # Late trace from 06:00 (>2h old) arrives and is backfilled at 11:05; Window 2 [10:00, 11:00) runs at 11:10.
        t_late = datetime(2026, 11, 25, 6, 0, 0, tzinfo=UTC)
        late_span = make_span(
            "tr-late-6am",
            "sp-late-6am",
            app_id="wm-app",
            outcome_id="out-late-6am",
            base_time=t_late,
            attributes={"gcp.apphub.business_unit": "retail"},
        )
        populate_runner_from_spans(region, [*spans, late_span])
        region.load_rows(
            "silver_internal.workflow_events_sor",
            [_close_ev("ev-late", "out-late-6am", "tr-late-6am", "2026-11-25T06:05:00+00:00")],
            append=True,
        )
        region.set_current_timestamp("2026-11-25T11:05:00+00:00")
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T05:30:00+00:00",
            "2026-11-25T06:30:00+00:00",
        )
        region.set_current_timestamp("2026-11-25T11:10:00+00:00")
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T10:00:00+00:00",
            "2026-11-25T11:00:00+00:00",
        )

        # Transfer ONLY [10:00, 11:00): watermark catch-up must pull BOTH tr-boundary AND tr-late-6am!
        r2 = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T10:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        hub_tids = {
            str(r["trace_id"])
            for r in hub.query(
                "SELECT trace_id FROM `agent_eval_handoff.gold_handoff_trace_eval`"
            ).rows
        }
        assert hub_tids == {"tr-wm-1", "tr-boundary", "tr-late-6am"}
        hub_oids = {
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcomes`"
            ).rows
        }
        assert hub_oids == {"out-wm-1", "out-wm-2", "out-late-6am"}
        hub_ot_pairs = {
            (str(r["outcome_id"]), str(r["trace_id"]))
            for r in hub.query(
                "SELECT outcome_id, trace_id FROM `agent_eval_handoff.gold_handoff_outcome_traces`"
            ).rows
        }
        assert hub_ot_pairs == {
            ("out-wm-1", "tr-wm-1"),
            ("out-wm-2", "tr-boundary"),
            ("out-late-6am", "tr-late-6am"),
        }
        assert r2.watermark_from_time == r1.watermark_to_time
        assert r2.watermark_to_time.startswith("2026-11-25T11:10:00")


def _seed_tombstone_and_job_region(region: OfflineSqlRunner) -> None:
    t0 = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-t1",
            "sp-t1",
            app_id="tomb-app",
            outcome_id="out-primary",
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-t2",
            "sp-t2",
            app_id="tomb-app",
            outcome_id="out-target",
            offset_s=5,
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
    ]
    jobs = [
        BqQueryCostRow(
            job_id="job-edit-1",
            apphub_application_id="tomb-app",
            outcome_id="out-target",
            total_bytes_billed=1024**3,
            total_slot_ms=100,
            pricing_mode="on_demand",
            query_cost_usd=0.10,
        )
    ]
    populate_runner_from_spans(region, spans, bq_query_jobs=jobs)
    region.load_rows(
        "silver_internal.workflow_events_sor",
        [
            _close_ev("ev-c1", "out-primary", "tr-t1", "2026-11-25T10:05:00+00:00"),
            _close_ev("ev-c2", "out-target", "tr-t2", "2026-11-25T10:05:00+00:00"),
        ],
        append=True,
    )
    region.load_rows(
        "agent_eval_internal.eval_results",
        [
            make_eval_result_row(
                "ev-del-1", "run-1", "tr-t1", "tomb-app", evaluated_at="2026-11-25T10:06:00+00:00"
            ),
            make_eval_result_row(
                "ev-keep-2", "run-1", "tr-t2", "tomb-app", evaluated_at="2026-11-25T10:06:00+00:00"
            ),
        ],
        append=True,
    )
    region.set_current_timestamp("2026-11-25T10:20:00+00:00")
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


@pytest.mark.sql_runner
def test_tombstones_verdict_removal_and_job_edit_sync_to_hub() -> None:
    """Merged-outcome tombstones, deleted verdicts, and edited BQ query jobs sync to Hub."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_tombstone_and_job_region(region)
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        assert {
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcomes`"
            ).rows
        } == {"out-primary", "out-target"}

        # Merge out-primary -> out-target, delete ev-del-1, and update job-edit-1 cost to $0.45.
        region.load_rows(
            "silver_internal.workflow_events_sor",
            [
                {
                    "event_id": "ev-link-merge",
                    "event_time": "2026-11-25T10:30:00+00:00",
                    "event_type": "outcome.linked",
                    "source_system": "core_ledger",
                    "outcome_id": "out-primary",
                    "trace_id": "tr-t1",
                    "payload_json": json.dumps({"linked_outcome_id": "out-target"}),
                }
            ],
            append=True,
        )
        region.conn.execute(
            "DELETE FROM agent_eval_internal__eval_results WHERE eval_id = 'ev-del-1'"
        )
        region.conn.execute(
            "UPDATE agent_eval__bq_query_jobs SET query_cost_usd = 0.45 WHERE job_id = 'job-edit-1'"
        )
        region.set_current_timestamp("2026-11-25T11:20:00+00:00")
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
        r_fix = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T11:00:00+00:00",
            to_time="2026-11-25T12:00:00+00:00",
        )
        assert r_fix.tombstone_count >= 1
        assert {
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcomes`"
            ).rows
        } == {"out-target"}
        assert {
            str(r["eval_id"])
            for r in hub.query(
                "SELECT eval_id FROM `agent_eval_handoff.gold_handoff_eval_verdicts`"
            ).rows
        } == {"ev-keep-2"}
        job_row = hub.query(
            "SELECT query_cost_usd FROM `agent_eval_handoff.gold_handoff_bq_query_jobs` "
            "WHERE job_id = 'job-edit-1'"
        ).rows[0]
        assert float(str(job_row["query_cost_usd"])) == pytest.approx(0.45, abs=1e-12)


@pytest.mark.sql_runner
def test_refused_staging_surfaces_in_regional_and_hub_health() -> None:
    """Refused staging run persists REFUSED row and surfaces STAGING_REFUSED in Hub and region health."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_tombstone_and_job_region(region)
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        region.set_session_user("unentitled-sa@example.invalid")
        region.set_current_timestamp("2026-11-25T11:45:00+00:00")
        with pytest.raises(RuntimeError, match="zero unit_entitlements"):
            region.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging",
                "2026-11-25T11:00:00+00:00",
                "2026-11-25T12:00:00+00:00",
            )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T11:30:00+00:00",
            to_time="2026-11-25T12:00:00+00:00",
        )
        health = hub.query(
            "SELECT health_status, last_staging_status, last_refusal_reason "
            "FROM `agent_eval.v_hub_handoff_health` WHERE source_region = 'us-central1'"
        ).rows[0]
        assert health["health_status"] == "STAGING_REFUSED"
        assert health["last_staging_status"] == "REFUSED"
        assert "zero unit_entitlements" in str(health["last_refusal_reason"])

        reg_health = region.query(
            "SELECT staging_health_status, last_staging_status, last_refusal_reason "
            "FROM `agent_eval.v_regional_handoff_staging_health` WHERE source_region = 'us-central1'"
        ).rows[0]
        assert reg_health["staging_health_status"] == "STAGING_REFUSED"
        assert reg_health["last_staging_status"] == "REFUSED"
        assert "zero unit_entitlements" in str(reg_health["last_refusal_reason"])


def _seed_tombstone_pair(region: OfflineSqlRunner) -> None:
    t0 = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-del",
            "sp-del",
            app_id="tomb-guard-app",
            outcome_id="out-del",
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-keep",
            "sp-keep",
            app_id="tomb-guard-app",
            outcome_id="out-keep",
            offset_s=5,
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
    ]
    populate_runner_from_spans(region, spans)
    region.load_rows(
        "silver_internal.workflow_events_sor",
        [
            _close_ev("ev-g1", "out-del", "tr-del", "2026-11-25T10:05:00+00:00"),
            _close_ev("ev-g2", "out-keep", "tr-keep", "2026-11-25T10:05:00+00:00"),
        ],
        append=True,
    )
    region.set_current_timestamp("2026-11-25T10:20:00+00:00")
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


def _tombstone_row(entity_type: str, entity_id: str, staged_at: str) -> dict[str, object]:
    return {
        "source_region": "us-central1",
        "window_from_time": "2026-11-25T09:00:00+00:00",
        "window_to_time": "2026-11-25T11:00:00+00:00",
        "entity_type": entity_type,
        "entity_id": entity_id,
        "reason": "removed",
        "staged_at": staged_at,
    }


@pytest.mark.sql_runner
def test_hub_tombstone_deletes_existing_trace_and_outcome_rows() -> None:
    """Incoming trace and outcome tombstones delete out-of-window rows across all three Hub tables."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_tombstone_pair(region)
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        region.load_rows(
            "agent_eval_handoff.gold_handoff_tombstones",
            [
                _tombstone_row("trace", "tr-del", "2026-11-25T11:20:00+00:00"),
                _tombstone_row("outcome", "out-del", "2026-11-25T11:20:00+00:00"),
            ],
            append=True,
        )
        # Disjoint transfer window [11:00, 12:00) ensures only the tombstone DELETE guards can remove 10:00 rows.
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T11:00:00+00:00",
            to_time="2026-11-25T12:00:00+00:00",
        )
        assert {
            str(r["trace_id"])
            for r in hub.query(
                "SELECT trace_id FROM `agent_eval_handoff.gold_handoff_trace_eval`"
            ).rows
        } == {"tr-keep"}
        assert {
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcomes`"
            ).rows
        } == {"out-keep"}
        assert {
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcome_traces`"
            ).rows
        } == {"out-keep"}


@pytest.mark.sql_runner
def test_hub_tombstone_anti_resurrection_blocks_older_replay() -> None:
    """Out-of-order replay of an older batch cannot resurrect tombstoned trace, outcome, or outcome_trace rows."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_regional_runner(source_region="us-central1") as stale_region,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_tombstone_pair(region)
        _seed_tombstone_pair(stale_region)
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        region.load_rows(
            "agent_eval_handoff.gold_handoff_tombstones",
            [
                _tombstone_row("trace", "tr-del", "2026-11-25T11:20:00+00:00"),
                _tombstone_row("outcome", "out-del", "2026-11-25T11:20:00+00:00"),
            ],
            append=True,
        )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T11:00:00+00:00",
            to_time="2026-11-25T12:00:00+00:00",
        )
        # Replay stale_region's 10:20 snapshot (older than Hub's 11:20 tombstones) into Hub.
        transfer_region_to_hub_offline(
            stale_region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
            batch_id="xfer-us-central1-stale-replay",
        )
        assert {
            str(r["trace_id"])
            for r in hub.query(
                "SELECT trace_id FROM `agent_eval_handoff.gold_handoff_trace_eval`"
            ).rows
        } == {"tr-keep"}
        assert {
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcomes`"
            ).rows
        } == {"out-keep"}
        assert {
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcome_traces`"
            ).rows
        } == {"out-keep"}


@pytest.mark.sql_runner
def test_hub_tombstone_upsert_is_monotonic_across_batches() -> None:
    """Subsequent batches with newer or empty tombstones never wipe earlier Hub tombstones."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        _seed_tombstone_pair(region)
        region.load_rows(
            "agent_eval_handoff.gold_handoff_tombstones",
            [_tombstone_row("trace", "tr-del", "2026-11-25T11:20:00+00:00")],
            append=True,
        )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T11:00:00+00:00",
            to_time="2026-11-25T12:00:00+00:00",
        )
        # Replace regional tombstones with only the newer 12:20 row (simulating regional TTL expiry).
        region.load_rows(
            "agent_eval_handoff.gold_handoff_tombstones",
            [_tombstone_row("outcome", "out-later", "2026-11-25T12:20:00+00:00")],
            append=False,
        )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T12:00:00+00:00",
            to_time="2026-11-25T13:00:00+00:00",
        )
        # Empty-tombstone batch must also preserve all previously recorded Hub tombstones.
        region.load_rows("agent_eval_handoff.gold_handoff_tombstones", [], append=False)
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T13:00:00+00:00",
            to_time="2026-11-25T14:00:00+00:00",
        )
        tomb_keys = {
            (str(r["entity_type"]), str(r["entity_id"]))
            for r in hub.query(
                "SELECT entity_type, entity_id FROM `agent_eval_handoff.gold_handoff_tombstones`"
            ).rows
        }
        assert tomb_keys == {("trace", "tr-del"), ("outcome", "out-later")}


@pytest.mark.slow
def test_cross_region_colliding_ids_and_per_region_calibration() -> None:
    """Identical trace/outcome/app/eval IDs across two regions never collide and calibrate per region."""
    with (
        open_regional_runner(source_region="us-central1") as us_reg,
        open_regional_runner(source_region="europe-west1") as eu_reg,
        open_isolated_gold_hub_runner() as hub,
    ):
        seed_region_workload(
            us_reg,
            prefix="shared",
            app_id="global-kyc-app",
            business_unit="retail",
            bq_cost_usd=0.05,
        )
        seed_region_workload(
            eu_reg,
            prefix="shared",
            app_id="global-kyc-app",
            business_unit="retail",
            bq_cost_usd=0.12,
        )
        # Drop SME labels in europe-west1 so us-central1 is CALIBRATED while europe-west1 is UNCALIBRATED.
        eu_reg.conn.execute("DELETE FROM agent_eval__sme_labels")

        for reg in (us_reg, eu_reg):
            reg.call_procedure(
                "agent_eval.refresh_gold_open_staging",
                "2026-11-25T09:00:00+00:00",
                "2026-11-25T11:00:00+00:00",
            )
            reg.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging",
                "2026-11-25T09:00:00+00:00",
                "2026-11-25T11:00:00+00:00",
            )
        transfer_region_to_hub_offline(
            us_reg,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        transfer_region_to_hub_offline(
            eu_reg,
            hub,
            source_region="europe-west1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )

        rows = hub.query(
            "SELECT source_region, apphub_application_id, calibration_status, "
            "calibrated_pass_rate, bq_query_cost_usd, outcome_total_count "
            "FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "ORDER BY source_region"
        ).rows
        assert len(rows) == 2
        by_region = {str(r["source_region"]): r for r in rows}
        assert by_region["us-central1"]["calibration_status"] == "CALIBRATED"
        assert by_region["us-central1"]["calibrated_pass_rate"] is not None
        assert float(str(by_region["us-central1"]["bq_query_cost_usd"])) == pytest.approx(0.05)
        assert by_region["europe-west1"]["calibration_status"] == "UNCALIBRATED"
        assert by_region["europe-west1"]["calibrated_pass_rate"] is None
        assert float(str(by_region["europe-west1"]["bq_query_cost_usd"])) == pytest.approx(0.12)
        assert int(str(by_region["europe-west1"]["outcome_total_count"])) == 4


@pytest.mark.slow
def test_rendered_same_location_sql_executes_directly_on_offline_runner() -> None:
    """Production `gold_hub_transfer.sql.tpl` rendered by Python executes directly via `execute_script`."""
    runner = OfflineSqlRunner(
        RunnerConfig(
            current_date_utc="2026-11-25",
            current_timestamp_utc="2026-11-25T12:00:00+00:00",
            default_dataset="agent_eval",
            session_user="full-staging-sa@example.invalid",
        )
    )
    with runner:
        runner.load_rows("obs_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
        runner.load_rows("platform_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
        runner.load_rows("obs_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
        runner.load_rows("platform_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
        runner.load_rows("silver_restricted.shape3_payloads", (), extra_columns=SHAPE3_EXTRA_COLS)
        for _, stmt in bootstrap_statements(
            DeploySettings(
                mode="gold",
                project_id="test-proj",
                source_region="us-central1",
                gold_lookback_hours=720,
            )
        ):
            runner.register_sql(stmt)
        # Create separate Hub handoff tables in `hub_handoff` inside the same runner.
        for _, stmt in bootstrap_statements(
            DeploySettings(
                mode="gold-hub",
                project_id="hub-proj",
                dataset_id="hub_eval",
                gold_handoff_dataset="hub_handoff",
            )
        ):
            runner.register_sql(stmt)

        seed_region_workload(
            runner, prefix="tpl", app_id="tpl-app", business_unit="retail", bq_cost_usd=0.09
        )
        runner.call_procedure(
            "agent_eval.refresh_gold_open_staging",
            "2026-11-25T09:00:00+00:00",
            "2026-11-25T11:00:00+00:00",
        )
        runner.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T09:00:00+00:00",
            "2026-11-25T11:00:00+00:00",
        )
        spec = HandoffTransferSpec(
            source_region="us-central1",
            from_time="2026-11-25T09:00:00Z",
            to_time="2026-11-25T11:00:00Z",
            source_project="test-proj",
            hub_project="hub-proj",
            source_handoff_dataset="agent_eval_handoff",
            hub_handoff_dataset="hub_handoff",
        )
        sql_script = render_same_location_transfer_sql(spec)
        runner.execute_script(sql_script)

        batch = runner.query("SELECT * FROM `hub_handoff.gold_handoff_batches`").rows
        assert len(batch) == 1
        assert int(str(batch[0]["trace_eval_count"])) == 18
        assert int(str(batch[0]["outcome_count"])) == 4
        assert int(str(batch[0]["bq_query_job_count"])) == 1
        assert int(str(batch[0]["open_waterfall_count"])) == 18
        assert len(str(batch[0]["manifest_sha256"])) == 64

        hub_sum = runner.query(
            "SELECT * FROM `hub_eval.v_agent_eval_and_finops_summary` "
            "WHERE source_region = 'us-central1' AND apphub_application_id = 'tpl-app'"
        ).rows
        assert len(hub_sum) == 1
        assert hub_sum[0]["calibration_status"] == "CALIBRATED"
        assert float(str(hub_sum[0]["bq_query_cost_usd"])) == pytest.approx(0.09, abs=1e-12)


@pytest.mark.unit
def test_python_and_terraform_share_single_transfer_template_and_closure_rejects_dangling(
    tmp_path: Path,
) -> None:
    """Terraform uses the exact same `gold_hub_transfer.sql.tpl`, and mode closure rejects undeclared refs."""
    tf_main = (REPO_ROOT / "terraform" / "main.tf").read_text(encoding="utf-8")
    assert (
        'templatefile("${path.module}/../sql/gold/templates/gold_hub_transfer.sql.tpl"' in tf_main
    )
    assert "BEGIN TRANSACTION;" not in tf_main
    for tname in HANDOFF_SCHEMA_TABLES:
        assert f'"{tname}"' in tf_main

    # Single look-back source of truth in DeploySettings: 720h -> 30d, 168h -> 7d, smaller override rejected.
    assert DeploySettings(gold_lookback_hours=168).effective_outcome_lookback_days == 7
    assert DeploySettings(gold_lookback_hours=720).effective_outcome_lookback_days == 30
    with pytest.raises(ValueError, match="must be >= gold_lookback_hours"):
        DeploySettings(gold_lookback_hours=720, outcome_lookback_days=7)

    # Positive control: undeclared silver_open reference in gold-hub fails closure validation.
    mut_sql = tmp_path / "sql"
    shutil.copytree(SQL_DIR, mut_sql)
    cpvo_path = mut_sql / "gold" / "hub" / "cpvo_views.sql"
    bad_view = (
        "\nCREATE OR REPLACE VIEW `agent_eval.v_bad_open_leak` AS "
        "SELECT 1 AS x FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.burst_metrics_1m`;\n"
    )
    cpvo_path.write_text(cpvo_path.read_text(encoding="utf-8") + bad_view, encoding="utf-8")
    report, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold-hub", project_id="hub-proj"), sql_dir=mut_sql
    )
    assert not report.passed
    assert any("undeclared" in err or "silver_open" in err for err in report.errors), report.errors
    assert timedelta(hours=DeploySettings().gold_lookback_hours).days == 30
