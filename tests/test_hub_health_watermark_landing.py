"""Tests for Hub/regional staleness and expected-region health, low-water watermark, and event landing datasets."""

from __future__ import annotations

import argparse
import json
import re
from datetime import UTC, datetime

import pytest

from bq_eval.cli.bootstrap_cmd import register_bootstrap_subparser, run_bootstrap_command
from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import (
    OPEN_HANDOFF_TABLES,
    RESTRICTED_HANDOFF_TABLES,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffTransferSpec,
)
from bq_eval.core.contract.sql_manifest import BootstrapMode
from bq_eval.deploy.engine.bootstrap import (
    render_bootstrap_statements,
    validate_bootstrap_offline,
)
from bq_eval.deploy.engine.handoff_transfer import (
    render_gcs_bridge_transfer_sql,
    render_same_location_transfer_sql,
)
from bq_eval.deploy.engine.silver_deploy import build_silver_routine_authorizations
from bq_eval.runner.contract.spec import OFFLINE_DEPLOY_SETTINGS, RunnerConfig
from bq_eval.runner.engine.bronze_bridge import (
    BRONZE_LOG_EXTRA_COLS,
    BRONZE_SPAN_EXTRA_COLS,
    SHAPE3_EXTRA_COLS,
    populate_runner_from_spans,
    register_bootstrap,
)
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from bq_eval.runner.engine.silver_udfs import SILVER_MANIFEST_TABLE_MAP, silver_manifest_table_map
from tests.conftest import REPO_ROOT, SQL_DIR, make_span
from tests.support import (
    SILVER_SCHEMA_DIR,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
    seed_shared_app_region,
)

_OPEN_STAGING = "agent_eval.refresh_gold_open_staging"
_RESTRICTED_STAGING = "agent_eval_internal.refresh_gold_restricted_staging"
_OPEN_SNAPSHOT_TABLES: tuple[str, ...] = (
    "gold_handoff_sme_labels",
    "gold_handoff_app_registry",
    "gold_handoff_capacity_pools",
    "gold_handoff_capacity_allocations",
    "gold_handoff_allowed_models",
    "gold_handoff_workload_thresholds",
)


def _close_ev(eid: str, oid: str, tid: str, ts: str) -> dict[str, object]:
    return {
        "event_id": eid,
        "event_time": ts,
        "event_type": "outcome.closed",
        "source_system": "core_ledger",
        "outcome_id": oid,
        "trace_id": tid,
        "payload_json": json.dumps(
            {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
        ),
    }


@pytest.mark.unit
def test_watermark_writer_split_rendered_from_contract_and_matches_terraform() -> None:
    """Open (13) and restricted (5) writer lists partition the 18 tables and drive Python + Terraform."""
    assert len(RESTRICTED_HANDOFF_TABLES) == 5
    assert len(OPEN_HANDOFF_TABLES) == 13
    assert set(RESTRICTED_HANDOFF_TABLES).isdisjoint(OPEN_HANDOFF_TABLES)
    assert set(RESTRICTED_HANDOFF_TABLES) | set(OPEN_HANDOFF_TABLES) == set(
        TRANSFERRED_HANDOFF_TABLES
    )

    spec = HandoffTransferSpec(
        source_region="us-central1",
        from_time=WINDOW_FROM,
        to_time=WINDOW_TO,
        source_project="region-proj",
        hub_project="hub-proj",
        staging_gcs_uri="gs://hub-bridge/handoff",
    )
    same_sql = render_same_location_transfer_sql(spec)
    _, load_sql = render_gcs_bridge_transfer_sql(spec)
    for rendered in (same_sql, load_sql):
        assert "SELECT MIN(writer_ts)" in rendered
        assert "GREATEST(" in rendered
        arms = rendered.split("SELECT MAX(ts) AS writer_ts")
        assert len(arms) == 3
        open_tables = re.findall(
            r"SELECT MAX\(staged_at\) AS ts FROM _xfer_(gold_handoff_[a-z0-9_]+)", arms[1]
        )
        rest_tables = re.findall(
            r"SELECT MAX\(staged_at\) AS ts FROM _xfer_(gold_handoff_[a-z0-9_]+)", arms[2]
        )
        assert tuple(open_tables) == OPEN_HANDOFF_TABLES
        assert tuple(rest_tables) == RESTRICTED_HANDOFF_TABLES

    tf_main = (REPO_ROOT / "terraform" / "main.tf").read_text(encoding="utf-8")
    m = re.search(r"restricted_handoff_tables\s*=\s*\[([\s\S]*?)\]", tf_main)
    assert m is not None
    tf_restricted = tuple(re.findall(r'"(gold_handoff_[a-z0-9_]+)"', m.group(1)))
    assert tf_restricted == RESTRICTED_HANDOFF_TABLES
    assert "open_writer_watermark_sql" in tf_main
    assert "restricted_writer_watermark_sql" in tf_main


@pytest.mark.sql_runner
def test_watermark_slow_restricted_writer_crosses_on_next_transfer() -> None:
    """A restricted run stamped earlier than a previously transferred open run still crosses in a disjoint window."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        t_init = datetime(2026, 11, 25, 9, 30, 0, tzinfo=UTC)
        t_old_race = datetime(2026, 11, 25, 7, 15, 0, tzinfo=UTC)
        initial_span = make_span(
            "tr-race-init",
            "sp-race-init",
            app_id="race-app",
            outcome_id="out-race-init",
            base_time=t_init,
            attributes={"gcp.apphub.business_unit": "retail"},
        )
        populate_runner_from_spans(region, [initial_span])
        region.load_rows(
            "silver_internal.workflow_events_sor",
            [
                _close_ev(
                    "ev-race-init", "out-race-init", "tr-race-init", "2026-11-25T09:35:00+00:00"
                )
            ],
            append=True,
        )

        # Baseline: both writers publish at 10:10 -> Transfer 1 advances watermark to 10:10.
        region.set_current_timestamp("2026-11-25T10:10:00+00:00")
        region.call_procedure(
            _OPEN_STAGING, "2026-11-25T09:00:00+00:00", "2026-11-25T10:00:00+00:00"
        )
        region.call_procedure(
            _RESTRICTED_STAGING, "2026-11-25T09:00:00+00:00", "2026-11-25T10:00:00+00:00"
        )
        r1 = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T10:00:00+00:00",
        )
        assert r1.watermark_to_time.startswith("2026-11-25T10:10:00")

        # Slow-writer race: open writer commits at 10:30 before a slower restricted run stamped at 10:20 commits.
        race_span = make_span(
            "tr-race-slow",
            "sp-race-slow",
            app_id="race-app",
            outcome_id="out-race-slow",
            base_time=t_old_race,
            attributes={"gcp.apphub.business_unit": "retail"},
        )
        populate_runner_from_spans(region, [initial_span, race_span])
        region.load_rows(
            "silver_internal.workflow_events_sor",
            [
                _close_ev(
                    "ev-race-slow", "out-race-slow", "tr-race-slow", "2026-11-25T07:20:00+00:00"
                )
            ],
            append=True,
        )
        region.set_current_timestamp("2026-11-25T10:30:00+00:00")
        region.call_procedure(
            _OPEN_STAGING, "2026-11-25T07:00:00+00:00", "2026-11-25T08:00:00+00:00"
        )

        # Transfer 2 runs between open's commit (10:30) and restricted's commit (10:20).
        r2 = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T10:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        assert r2.watermark_to_time == r1.watermark_to_time

        # Slow restricted writer now finishes with staged_at = 10:20 (< open's 10:30) for old window [07:00, 08:00).
        region.set_current_timestamp("2026-11-25T10:20:00+00:00")
        region.call_procedure(
            _RESTRICTED_STAGING, "2026-11-25T07:00:00+00:00", "2026-11-25T08:00:00+00:00"
        )

        # Transfer 3 covers [11:00, 12:00) (disjoint from [07:00, 08:00)): slow restricted rows MUST reach Hub.
        r3 = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T11:00:00+00:00",
            to_time="2026-11-25T12:00:00+00:00",
        )
        hub_tids = {
            str(r["trace_id"])
            for r in hub.query(
                "SELECT trace_id FROM `agent_eval_handoff.gold_handoff_trace_eval`"
            ).rows
        }
        hub_oids = {
            str(r["outcome_id"])
            for r in hub.query(
                "SELECT outcome_id FROM `agent_eval_handoff.gold_handoff_outcomes`"
            ).rows
        }
        assert "tr-race-slow" in hub_tids
        assert "out-race-slow" in hub_oids
        assert r3.watermark_to_time.startswith("2026-11-25T10:20:00")

        # Once restricted catches up to 10:30, a follow-up transfer with nothing new moves zero incremental rows.
        region.set_current_timestamp("2026-11-25T10:30:00+00:00")
        region.call_procedure(
            _RESTRICTED_STAGING, "2026-11-25T10:00:00+00:00", "2026-11-25T11:00:00+00:00"
        )
        r4 = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T12:00:00+00:00",
            to_time="2026-11-25T13:00:00+00:00",
        )
        assert r4.watermark_to_time.startswith("2026-11-25T10:30:00")

        r5_idle = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T13:00:00+00:00",
            to_time="2026-11-25T14:00:00+00:00",
        )
        assert r5_idle.watermark_to_time == r4.watermark_to_time
        assert r5_idle.trace_eval_count == 0
        assert r5_idle.outcome_count == 0
        assert r5_idle.open_waterfall_count == 0
        assert r5_idle.open_kpi_count == 0


@pytest.mark.sql_runner
def test_watermark_open_anchor_requires_nonempty_snapshot_table() -> None:
    """With non-empty open snapshots, open's staged_at anchors low-water; when all 6 are empty, restricted advances."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub_anchored,
        open_isolated_gold_hub_runner() as hub_empty_snaps,
    ):
        seed_shared_app_region(
            region,
            tag="us",
            input_tokens=4_000,
            bq_cost_usd=0.03,
            funded_gsus=20.0,
            pool_id="pool-us",
            model_eol="2027-01-15",
        )
        region.set_current_timestamp("2026-11-25T10:10:00+00:00")
        region.call_procedure(_OPEN_STAGING, WINDOW_FROM, WINDOW_TO)
        region.call_procedure(_RESTRICTED_STAGING, WINDOW_FROM, WINDOW_TO)
        for target in (hub_anchored, hub_empty_snaps):
            base = transfer_region_to_hub_offline(
                region,
                target,
                source_region="us-central1",
                from_time=WINDOW_FROM,
                to_time=WINDOW_TO,
            )
            assert base.watermark_to_time.startswith("2026-11-25T10:10:00")

        # Restricted advances to 10:25 while open stays at 10:10; transfer window [12:00, 13:00) has no open rows.
        region.set_current_timestamp("2026-11-25T10:25:00+00:00")
        region.call_procedure(
            _RESTRICTED_STAGING, "2026-11-25T11:00:00+00:00", "2026-11-25T12:00:00+00:00"
        )
        anchored = transfer_region_to_hub_offline(
            region,
            hub_anchored,
            source_region="us-central1",
            from_time="2026-11-25T12:00:00+00:00",
            to_time="2026-11-25T13:00:00+00:00",
        )
        # Non-empty whole-snapshot open tables carry staged_at = 10:10 and hold the watermark at 10:10.
        assert anchored.watermark_to_time.startswith("2026-11-25T10:10:00")

        # Clearing all 6 whole-snapshot tables removes open's anchor when no incremental open rows arrive.
        for tbl in _OPEN_SNAPSHOT_TABLES:
            region.load_rows(f"agent_eval_handoff.{tbl}", (), append=False)
        unanchored = transfer_region_to_hub_offline(
            region,
            hub_empty_snaps,
            source_region="us-central1",
            from_time="2026-11-25T12:00:00+00:00",
            to_time="2026-11-25T13:00:00+00:00",
            active_window_hours=1,
        )
        assert unanchored.watermark_to_time.startswith("2026-11-25T10:25:00")


def _boot_health_hub(
    *,
    staleness_minutes: int = 120,
    expected_regions: tuple[str, ...] = (),
    now_ts: str = "2026-11-25T12:00:00+00:00",
) -> OfflineSqlRunner:
    cfg = RunnerConfig(
        current_date_utc=now_ts[:10],
        current_timestamp_utc=now_ts,
        default_dataset="agent_eval",
    )
    runner = OfflineSqlRunner(cfg)
    settings = DeploySettings(
        mode="gold-hub",
        project_id="hub-proj",
        handoff_staleness_minutes=staleness_minutes,
        hub_expected_regions=expected_regions,
    )
    for _, stmt in render_bootstrap_statements(settings=settings):
        runner.register_sql(stmt)
    return runner


def _batch_row(source_region: str, batch_id: str, transferred_at: str) -> dict[str, object]:
    return {
        "source_region": source_region,
        "batch_id": batch_id,
        "window_from_time": WINDOW_FROM,
        "window_to_time": WINDOW_TO,
        "watermark_from_time": "2026-11-25T09:00:00+00:00",
        "watermark_to_time": transferred_at,
        "transport_mode": "bq_same_location",
        "trace_eval_count": 1,
        "outcome_count": 1,
        "outcome_trace_count": 1,
        "eval_verdict_count": 1,
        "sme_label_count": 0,
        "bq_query_job_count": 0,
        "tombstone_count": 0,
        "staging_run_count": 1,
        "open_waterfall_count": 1,
        "open_kpi_count": 1,
        "manifest_sha256": "a" * 64,
        "transferred_at": transferred_at,
    }


def _staging_run_row(
    source_region: str,
    run_id: str,
    status: str,
    staged_at: str,
    *,
    reason: str | None = None,
) -> dict[str, object]:
    return {
        "source_region": source_region,
        "window_from_time": WINDOW_FROM,
        "window_to_time": WINDOW_TO,
        "run_id": run_id,
        "caller_principal": "full-staging-sa@example.invalid",
        "run_status": status,
        "refusal_reason": reason,
        "open_settled_trace_count": 1,
        "restricted_settled_trace_count": 1,
        "staged_outcome_count": 1,
        "tombstone_count": 0,
        "staged_at": staged_at,
    }


@pytest.mark.sql_runner
def test_hub_handoff_health_states_order_threshold_and_expected_regions() -> None:
    """Hub health reports all 6 states in precedence order and includes never-staged expected regions."""
    now = "2026-11-25T12:00:00+00:00"
    expected = (
        "reg-never-staged",
        "reg-refused-old",
        "reg-never-xfer-old",
        "reg-stalled-clean",
        "reg-stalled-after-refusal",
        "reg-boundary-ok",
        "reg-degraded-fresh",
        "reg-healthy",
    )
    with _boot_health_hub(staleness_minutes=60, expected_regions=expected, now_ts=now) as hub:
        hub.load_rows(
            "agent_eval_handoff.gold_handoff_batches",
            [
                _batch_row("reg-refused-old", "b-ref", "2026-11-25T08:00:00+00:00"),
                _batch_row("reg-stalled-clean", "b-st1", "2026-11-25T10:59:00+00:00"),
                _batch_row("reg-stalled-after-refusal", "b-st2", "2026-11-25T09:00:00+00:00"),
                _batch_row("reg-boundary-ok", "b-bnd", "2026-11-25T11:00:00+00:00"),
                _batch_row("reg-degraded-fresh", "b-deg", "2026-11-25T11:30:00+00:00"),
                _batch_row("reg-healthy", "b-ok", "2026-11-25T11:45:00+00:00"),
            ],
            append=True,
        )
        hub.load_rows(
            "agent_eval_handoff.gold_handoff_staging_runs",
            [
                _staging_run_row(
                    "reg-refused-old",
                    "r-ref",
                    "REFUSED",
                    "2026-11-25T08:00:00+00:00",
                    reason="zero unit_entitlements",
                ),
                _staging_run_row(
                    "reg-never-xfer-old", "r-nx", "SUCCEEDED", "2026-11-25T08:00:00+00:00"
                ),
                _staging_run_row(
                    "reg-stalled-clean", "r-st1", "SUCCEEDED", "2026-11-25T10:59:00+00:00"
                ),
                _staging_run_row(
                    "reg-stalled-after-refusal",
                    "r-st2-ref",
                    "REFUSED",
                    "2026-11-25T08:30:00+00:00",
                    reason="mismatch",
                ),
                _staging_run_row(
                    "reg-stalled-after-refusal",
                    "r-st2-ok",
                    "SUCCEEDED",
                    "2026-11-25T09:00:00+00:00",
                ),
                _staging_run_row(
                    "reg-boundary-ok", "r-bnd", "SUCCEEDED", "2026-11-25T11:00:00+00:00"
                ),
                _staging_run_row(
                    "reg-degraded-fresh",
                    "r-deg-ref",
                    "REFUSED",
                    "2026-11-25T11:00:00+00:00",
                    reason="mismatch",
                ),
                _staging_run_row(
                    "reg-degraded-fresh", "r-deg-ok", "SUCCEEDED", "2026-11-25T11:30:00+00:00"
                ),
                _staging_run_row("reg-healthy", "r-ok", "SUCCEEDED", "2026-11-25T11:45:00+00:00"),
            ],
            append=True,
        )
        res = hub.query("SELECT * FROM `agent_eval.v_hub_handoff_health` ORDER BY source_region")
        assert len(res.columns) == 18
        assert res.columns[-2:] == ("staleness_minutes", "health_status")
        by_reg = {str(r["source_region"]): r for r in res.rows}
        assert set(by_reg) == set(expected)

        assert by_reg["reg-never-staged"]["health_status"] == "NEVER_STAGED"
        assert by_reg["reg-never-staged"]["staleness_minutes"] is None
        assert by_reg["reg-never-staged"]["last_staging_status"] == "UNKNOWN"
        assert int(str(by_reg["reg-never-staged"]["total_staging_runs"])) == 0

        assert by_reg["reg-refused-old"]["health_status"] == "STAGING_REFUSED"
        assert int(str(by_reg["reg-refused-old"]["staleness_minutes"])) == 240
        assert by_reg["reg-never-xfer-old"]["health_status"] == "NEVER_TRANSFERRED"
        assert by_reg["reg-stalled-clean"]["health_status"] == "STALLED"
        assert int(str(by_reg["reg-stalled-clean"]["staleness_minutes"])) == 61
        assert by_reg["reg-stalled-after-refusal"]["health_status"] == "STALLED"
        assert by_reg["reg-boundary-ok"]["health_status"] == "HEALTHY"
        assert int(str(by_reg["reg-boundary-ok"]["staleness_minutes"])) == 60
        assert by_reg["reg-degraded-fresh"]["health_status"] == "DEGRADED_RECENT_REFUSAL"
        assert by_reg["reg-healthy"]["health_status"] == "HEALTHY"


@pytest.mark.sql_runner
def test_regional_staging_health_stalled_precedence_and_default_two_region_parity() -> None:
    """Regional health surfaces STALLED with refusal > stalled > degraded > healthy; empty expected regions keep 2 rows."""
    with open_regional_runner(source_region="us-central1") as region:
        region.load_rows(
            "agent_eval_handoff.gold_handoff_staging_runs",
            [
                _staging_run_row(
                    "us-refused-old", "r1", "REFUSED", "2026-11-25T08:00:00+00:00", reason="guard"
                ),
                _staging_run_row(
                    "us-stalled-deg", "r2a", "REFUSED", "2026-11-25T08:00:00+00:00", reason="guard"
                ),
                _staging_run_row("us-stalled-deg", "r2b", "SUCCEEDED", "2026-11-25T09:00:00+00:00"),
                _staging_run_row("us-stalled-ok", "r3", "SUCCEEDED", "2026-11-25T09:59:00+00:00"),
                _staging_run_row(
                    "us-degraded", "r4a", "REFUSED", "2026-11-25T10:30:00+00:00", reason="guard"
                ),
                _staging_run_row("us-degraded", "r4b", "SUCCEEDED", "2026-11-25T11:30:00+00:00"),
                _staging_run_row("us-healthy", "r5", "SUCCEEDED", "2026-11-25T11:45:00+00:00"),
            ],
            append=True,
        )
        region.load_rows(
            "agent_eval_handoff.gold_handoff_tombstones",
            [
                {
                    "source_region": "us-never-staged",
                    "window_from_time": WINDOW_FROM,
                    "window_to_time": WINDOW_TO,
                    "entity_type": "outcome",
                    "entity_id": "out-x",
                    "reason": "merged",
                    "staged_at": "2026-11-25T11:50:00+00:00",
                }
            ],
            append=True,
        )
        rows = {
            str(r["source_region"]): r
            for r in region.query(
                "SELECT source_region, staging_staleness_minutes, staging_health_status "
                "FROM `agent_eval.v_regional_handoff_staging_health`"
            ).rows
        }
        assert rows["us-never-staged"]["staging_health_status"] == "NEVER_STAGED"
        assert rows["us-refused-old"]["staging_health_status"] == "STAGING_REFUSED"
        assert rows["us-stalled-deg"]["staging_health_status"] == "STALLED"
        assert rows["us-stalled-ok"]["staging_health_status"] == "STALLED"
        assert int(str(rows["us-stalled-ok"]["staging_staleness_minutes"])) == 121
        assert rows["us-degraded"]["staging_health_status"] == "DEGRADED_RECENT_REFUSAL"
        assert rows["us-healthy"]["staging_health_status"] == "HEALTHY"

    # Default settings (empty hub_expected_regions, 120m threshold) keep exact 2-region rows; stale region turns STALLED.
    with _boot_health_hub(now_ts="2026-11-25T12:00:00+00:00") as hub:
        hub.load_rows(
            "agent_eval_handoff.gold_handoff_batches",
            [
                _batch_row("us-central1", "b-us", "2026-11-25T11:50:00+00:00"),
                _batch_row("europe-west1", "b-eu", "2026-11-25T09:00:00+00:00"),
            ],
            append=True,
        )
        hub.load_rows(
            "agent_eval_handoff.gold_handoff_staging_runs",
            [
                _staging_run_row("us-central1", "r-us", "SUCCEEDED", "2026-11-25T11:50:00+00:00"),
                _staging_run_row("europe-west1", "r-eu", "SUCCEEDED", "2026-11-25T09:00:00+00:00"),
            ],
            append=True,
        )
        by_reg = {
            str(r["source_region"]): str(r["health_status"])
            for r in hub.query(
                "SELECT source_region, health_status FROM `agent_eval.v_hub_handoff_health`"
            ).rows
        }
        assert by_reg == {"us-central1": "HEALTHY", "europe-west1": "STALLED"}


@pytest.mark.unit
def test_event_landing_settings_render_across_modes_auth_cli_and_terraform() -> None:
    """Three separate event landing datasets isolate every mode's SQL, routine auth, CLI flags, and Terraform vars."""
    separate = DeploySettings(
        project_id="demo-proj",
        workflow_events_sor_dataset="landing_sor",
        workflow_events_platform_dataset="landing_platform",
        workflow_events_app_dataset="landing_app",
        handoff_staleness_minutes=90,
        hub_expected_regions=("us-central1", "europe-west1"),
    )
    modes: tuple[BootstrapMode, ...] = ("silver", "regional-eval", "gold-hub", "gold")
    for mode in modes:
        cfg = separate.model_copy(update={"mode": mode})
        report, stmts = validate_bootstrap_offline(settings=cfg)
        assert report.passed, (mode, report.errors)
        assert report.unresolved_placeholders == ()
        joined = "\n".join(stmt for _, stmt in stmts)
        if mode == "gold-hub":
            assert "workflow_events_" not in joined
        else:
            for ds, tbl in (
                ("landing_sor", "workflow_events_sor"),
                ("landing_platform", "workflow_events_platform"),
                ("landing_app", "workflow_events_app"),
            ):
                assert f"`demo-proj.{ds}.{tbl}`" in joined, (mode, tbl)
                assert f"`demo-proj.silver_internal.{tbl}`" not in joined, (mode, tbl)
                refs = re.findall(rf"`([^`]+\.{tbl})`", joined)
                assert refs and set(refs) == {f"demo-proj.{ds}.{tbl}"}, (mode, tbl, refs)

    # Defaults follow silver_internal_dataset automatically.
    custom_int = render_bootstrap_statements(
        DeploySettings(mode="silver", project_id="demo-proj", silver_internal_dataset="custom_int")
    )
    custom_int_sql = "\n".join(stmt for _, stmt in custom_int)
    for tbl in ("workflow_events_sor", "workflow_events_platform", "workflow_events_app"):
        assert f"`demo-proj.custom_int.{tbl}`" in custom_int_sql

    # Routine authorizations: default dict unchanged; separate landing datasets authorize all 3 reader TVFs.
    default_auth = build_silver_routine_authorizations(DeploySettings(project_id="demo-proj"))
    explicit_default_auth = build_silver_routine_authorizations(
        DeploySettings(
            project_id="demo-proj",
            workflow_events_sor_dataset="silver_internal",
            workflow_events_platform_dataset="silver_internal",
            workflow_events_app_dataset="silver_internal",
        )
    )
    assert default_auth == explicit_default_auth
    sep_auth = build_silver_routine_authorizations(settings=separate)
    for ds in ("landing_sor", "landing_platform", "landing_app"):
        assert sep_auth[ds] == (
            ("demo-proj", "silver_internal", "events_landed"),
            ("demo-proj", "silver_internal", "trace_aux_agg"),
            ("demo-proj", "silver_open", "outcome_links"),
        )

    # Validation rejects bad settings.
    with pytest.raises(ValueError, match="greater than 0"):
        DeploySettings(handoff_staleness_minutes=0)
    with pytest.raises(ValueError, match="hub_expected_regions"):
        DeploySettings(hub_expected_regions=("bad region!",))
    with pytest.raises(ValueError, match="workflow_events_sor_dataset"):
        DeploySettings(workflow_events_sor_dataset="bad;ds")

    # CLI bootstrap parser wires all 5 new flags.
    parser = argparse.ArgumentParser()
    register_bootstrap_subparser(parser.add_subparsers(dest="command"))
    parsed = parser.parse_args(
        [
            "bootstrap",
            "--mode",
            "gold",
            "--project-id",
            "cli-proj",
            "--workflow-events-sor-dataset",
            "landing_sor",
            "--workflow-events-platform-dataset",
            "landing_platform",
            "--workflow-events-app-dataset",
            "landing_app",
            "--handoff-staleness-minutes",
            "90",
            "--hub-expected-regions",
            "us-central1,europe-west1",
        ]
    )
    assert run_bootstrap_command(parsed) == 0

    # Terraform exposes landing dataset variables and additive per-tier writer IAM in iam_and_security.tf (ADR-077).
    tf_vars = (REPO_ROOT / "terraform" / "variables.tf").read_text(encoding="utf-8")
    tf_main = (REPO_ROOT / "terraform" / "main.tf").read_text(encoding="utf-8")
    tf_sec = (REPO_ROOT / "terraform" / "iam_and_security.tf").read_text(encoding="utf-8")
    for var_name in (
        "handoff_staleness_minutes",
        "hub_expected_regions",
        "workflow_events_sor_dataset_id",
        "workflow_events_platform_dataset_id",
        "workflow_events_app_dataset_id",
        "workflow_events_sor_writer_members",
        "workflow_events_platform_writer_members",
        "workflow_events_app_writer_members",
    ):
        assert f'variable "{var_name}"' in tf_vars
    assert 'resource "google_bigquery_dataset" "workflow_events_landing"' in tf_main
    assert 'resource "google_bigquery_dataset_iam_member" "workflow_events_sor_writers"' in tf_sec
    assert "google_bigquery_dataset_iam_policy" not in tf_main + tf_sec


@pytest.mark.sql_runner
def test_offline_runner_executes_silver_with_three_separate_event_landing_datasets() -> None:
    """Offline runner loads the real Silver manifest into three separate landing datasets and evaluates events."""
    cfg = OFFLINE_DEPLOY_SETTINGS.model_copy(
        update={
            "mode": "silver",
            "workflow_events_sor_dataset": "landing_sor",
            "workflow_events_platform_dataset": "landing_platform",
            "workflow_events_app_dataset": "landing_app",
        }
    )
    tmap = silver_manifest_table_map(cfg)
    assert tmap["workflow_events_sor"] == "landing_sor.workflow_events_sor"
    assert tmap["workflow_events_platform"] == "landing_platform.workflow_events_platform"
    assert tmap["workflow_events_app"] == "landing_app.workflow_events_app"
    assert SILVER_MANIFEST_TABLE_MAP["workflow_events_sor"] == "silver_internal.workflow_events_sor"

    manifest_path = REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json"
    with OfflineSqlRunner(RunnerConfig(current_date_utc="2026-11-26")) as runner:
        runner.load_rows("obs_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
        runner.load_rows("platform_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
        runner.load_rows("obs_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
        runner.load_rows("platform_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
        runner.load_rows("silver_restricted.shape3_payloads", (), extra_columns=SHAPE3_EXTRA_COLS)
        register_bootstrap(runner, cfg)
        runner.load_silver_manifest(manifest_path, schema_dir=SILVER_SCHEMA_DIR, settings=cfg)

        # Confirm the three tables landed outside silver_internal.
        sqlite_tables = {
            str(r[0])
            for r in runner.conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert "landing_sor__workflow_events_sor" in sqlite_tables
        assert "landing_platform__workflow_events_platform" in sqlite_tables
        assert "landing_app__workflow_events_app" in sqlite_tables
        assert "silver_internal__workflow_events_sor" not in sqlite_tables
        assert "silver_internal__workflow_events_platform" not in sqlite_tables
        assert "silver_internal__workflow_events_app" not in sqlite_tables

        by_class = {
            (str(r["source_class"]), bool(r["is_authoritative"])): int(str(r["cnt"]))
            for r in runner.query(
                "SELECT source_class, is_authoritative, COUNT(*) AS cnt "
                "FROM `showcase-project.silver_open.events_open`("
                "TIMESTAMP '2026-11-01 00:00:00 UTC', TIMESTAMP '2026-12-01 00:00:00 UTC') "
                "GROUP BY 1, 2"
            ).rows
        }
        assert by_class.get(("system_of_record", True), 0) >= 1
        assert by_class.get(("platform", False), 0) >= 1
        assert by_class.get(("application", False), 0) >= 1

        links = runner.query(
            "SELECT COUNT(*) AS cnt FROM `showcase-project.silver_open.outcome_links`("
            "TIMESTAMP '2026-11-01 00:00:00 UTC', TIMESTAMP '2026-12-01 00:00:00 UTC')"
        ).rows
        assert int(str(links[0]["cnt"])) >= 1

        aux = runner.query(
            "SELECT COUNT(*) AS cnt FROM `showcase-project.silver_internal.trace_aux_agg`("
            "TIMESTAMP '2026-11-01 00:00:00 UTC', TIMESTAMP '2026-12-01 00:00:00 UTC')"
        ).rows
        assert int(str(aux[0]["cnt"])) >= 1

    # Sanity check: SQL_DIR default Silver rendering matches explicit silver_internal byte-for-byte.
    default_silver = render_bootstrap_statements(
        DeploySettings(mode="silver", project_id="demo-proj"), sql_dir=SQL_DIR
    )
    explicit_silver = render_bootstrap_statements(
        DeploySettings(
            mode="silver",
            project_id="demo-proj",
            workflow_events_sor_dataset="silver_internal",
            workflow_events_platform_dataset="silver_internal",
            workflow_events_app_dataset="silver_internal",
        ),
        sql_dir=SQL_DIR,
    )
    assert default_silver == explicit_silver
