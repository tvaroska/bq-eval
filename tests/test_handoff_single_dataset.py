"""All 18 transferred tables pass through the regional hand-off dataset: renders, writers, refusal, late changes, parity."""

from __future__ import annotations

import argparse
import json
import re
import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest
from pydantic import ValidationError

from bq_eval.cli.transfer_cmd import register_transfer_handoff_subparser
from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import (
    HANDOFF_PROVENANCE_COLUMNS,
    HANDOFF_SCHEMA_TABLES,
    HANDOFF_WATERMARK_COLUMN,
    OPEN_HANDOFF_TABLES,
    RESTRICTED_HANDOFF_TABLES,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffTransferSpec,
)
from bq_eval.core.engine.handoff_schema import load_handoff_schemas
from bq_eval.deploy.engine.bootstrap import render_bootstrap_statements
from bq_eval.deploy.engine.handoff_contract import validate_handoff_contracts
from bq_eval.deploy.engine.handoff_transfer import (
    render_gcs_bridge_transfer_sql,
    render_same_location_transfer_sql,
)
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import REPO_ROOT, SQL_DIR
from tests.support import (
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
    run_rendered_gcs_bridge_offline,
    seed_shared_app_region,
)

_OPEN_STAGING = "agent_eval.refresh_gold_open_staging"
_RESTRICTED_STAGING = "agent_eval_internal.refresh_gold_restricted_staging"
_RUN_LOG = "gold_handoff_staging_runs"
_BATCH_LOG = "gold_handoff_batches"
_ISO_Z_RE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z")

# The regional relation each copied hand-off table mirrors; the transfer used to read these directly.
_REGIONAL_SOURCE_OF_COPY: dict[str, str] = {
    "gold_handoff_eval_verdicts": "agent_eval.v_eval_verdicts_text_free",
    "gold_handoff_sme_labels": "agent_eval.sme_labels",
    "gold_handoff_bq_query_jobs": "agent_eval.v_regional_bq_query_jobs",
    "gold_handoff_burst_metrics_1m": "silver_open.burst_metrics_1m",
    "gold_handoff_app_registry": "silver_ref.app_registry",
    "gold_handoff_capacity_pools": "silver_ref.capacity_pools",
    "gold_handoff_capacity_allocations": "silver_ref.capacity_allocations",
    "gold_handoff_allowed_models": "silver_ref.allowed_models",
    "gold_handoff_workload_thresholds": "agent_eval.workload_thresholds",
}

# Hub rows per table for the two-region shared-application seed, measured before the region published the nine copies.
_HUB_ROWS_BEFORE_SINGLE_DATASET: dict[str, int] = {
    "gold_handoff_trace_eval": 14,
    "gold_handoff_outcomes": 4,
    "gold_handoff_outcome_traces": 14,
    "gold_handoff_eval_verdicts": 12,
    "gold_handoff_sme_labels": 40,
    "gold_handoff_bq_query_jobs": 2,
    "gold_handoff_tombstones": 0,
    "gold_handoff_staging_runs": 2,
    "gold_handoff_open_waterfall": 14,
    "gold_handoff_open_kpi": 4,
    "gold_handoff_request_reconciliation": 4,
    "gold_handoff_nudge_events": 2,
    "gold_handoff_burst_metrics_1m": 2,
    "gold_handoff_app_registry": 4,
    "gold_handoff_capacity_pools": 2,
    "gold_handoff_capacity_allocations": 2,
    "gold_handoff_allowed_models": 2,
    "gold_handoff_workload_thresholds": 4,
    "gold_handoff_batches": 2,
}


def _spec(**overrides: str) -> HandoffTransferSpec:
    values = {
        "source_region": "us-central1",
        "from_time": WINDOW_FROM,
        "to_time": WINDOW_TO,
        "source_project": "region-proj",
        "hub_project": "hub-proj",
        "source_handoff_dataset": "region_handoff",
        "hub_handoff_dataset": "hub_handoff",
        "staging_gcs_uri": "gs://hub-bridge/handoff",
    }
    values.update(overrides)
    return HandoffTransferSpec.model_validate(values)


def _rows(runner: OfflineSqlRunner, relation: str, where: str = "") -> list[dict[str, object]]:
    suffix = f" WHERE {where}" if where else ""
    return [dict(r) for r in runner.query(f"SELECT * FROM `{relation}`{suffix}").rows]  # noqa: S608


def _cell(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(int(value))
    text = str(value)
    # The offline loader rewrites a trailing Z as +00:00 when it mirrors rows into the Hub runner: same instant.
    if _ISO_Z_RE.fullmatch(text):
        return f"{text[:-1]}+00:00"
    try:
        return f"{float(text):.9g}"
    except ValueError:
        return text


def _bag(rows: Sequence[Mapping[str, object]], cols: Sequence[str]) -> list[tuple[str, ...]]:
    return sorted(tuple(_cell(row.get(col)) for col in cols) for row in rows)


def _hub_tables(hub: OfflineSqlRunner, tables: Sequence[str]) -> dict[str, list[str]]:
    return {
        tname: sorted(
            json.dumps(row, sort_keys=True, default=str)
            for row in _rows(hub, f"agent_eval_handoff.{tname}")
        )
        for tname in tables
    }


def _stage(region: OfflineSqlRunner, at: str, from_time: str, to_time: str) -> None:
    region.set_current_timestamp(at)
    region.call_procedure(_OPEN_STAGING, from_time, to_time)
    region.call_procedure(_RESTRICTED_STAGING, from_time, to_time)


def _replace_rows(region: OfflineSqlRunner, relation: str, **changes: object) -> None:
    rows = _rows(region, relation)
    assert rows, relation
    region.load_rows(relation, [{**row, **changes} for row in rows], append=False)


def _late_verdict(eval_id: str, evaluated_at: str) -> dict[str, object]:
    return {
        "eval_id": eval_id,
        "eval_run_id": "run-late",
        "trace_id": "tr-us-ok-01",
        "apphub_application_id": "shared-global-app",
        "rubric_id": "groundedness_4pt_v1",
        "judge_model": "gemini-3.8-flash",
        "sampling_stratum": "CANARY_5PCT",
        "rule0_pass": True,
        "reasoning_trace": "PRIVATE_LATE",
        "ordinal_score": 2,
        "binary_pass": False,
        "judge_status": "SCORED",
        "judge_input_tokens": 300,
        "judge_output_tokens": 50,
        "judge_thinking_tokens": 0,
        "evaluated_at": evaluated_at,
    }


def _late_job(job_id: str, created_at: str) -> dict[str, object]:
    return {
        "job_id": job_id,
        "apphub_application_id": "shared-global-app",
        "outcome_id": "out-shared-1",
        "total_bytes_billed": 2 * 1024**3,
        "total_slot_ms": 700,
        "pricing_mode": "on_demand",
        "query_cost_usd": 0.21,
        "created_at": created_at,
    }


def _change_all_nine_sources(region: OfflineSqlRunner, *, verdict_at: str, older: str) -> None:
    """Change every regional relation behind the nine copied tables; `older` lies before any staged window."""
    region.load_rows(
        "agent_eval_internal.eval_results",
        [_late_verdict("ev-late-verdict", verdict_at)],
        append=True,
    )
    label = _rows(region, "agent_eval.sme_labels")[0]
    region.load_rows("agent_eval.sme_labels", [{**label, "label_id": "label-late"}], append=True)
    region.load_rows("agent_eval.bq_query_jobs", [_late_job("job-late", older)], append=True)
    minute = _rows(region, "silver_open.burst_metrics_1m")[0]
    region.load_rows(
        "silver_open.burst_metrics_1m",
        [{**minute, "minute_utc": older, "http_429_count": 99}],
        append=True,
    )
    _replace_rows(region, "agent_eval.workload_thresholds", monthly_budget_usd=4321.0)
    _replace_rows(region, "silver_ref.app_registry", owner="late-owner")
    _replace_rows(region, "silver_ref.capacity_pools", unit_rate=9.9)
    _replace_rows(region, "silver_ref.capacity_allocations", cost_center="CC-LATE")
    _replace_rows(region, "silver_ref.allowed_models", migration_target_model="gemini-4-argon")


def _hub_shows_all_nine_changes(hub: OfflineSqlRunner) -> dict[str, bool]:
    def has(table: str, where: str) -> bool:
        return bool(_rows(hub, f"agent_eval_handoff.{table}", where))

    return {
        "gold_handoff_eval_verdicts": has(
            "gold_handoff_eval_verdicts", "eval_id = 'ev-late-verdict'"
        ),
        "gold_handoff_sme_labels": has("gold_handoff_sme_labels", "label_id = 'label-late'"),
        "gold_handoff_bq_query_jobs": has("gold_handoff_bq_query_jobs", "job_id = 'job-late'"),
        "gold_handoff_burst_metrics_1m": has(
            "gold_handoff_burst_metrics_1m", "http_429_count = 99"
        ),
        "gold_handoff_workload_thresholds": has(
            "gold_handoff_workload_thresholds", "monthly_budget_usd = 4321.0"
        ),
        "gold_handoff_app_registry": has("gold_handoff_app_registry", "owner = 'late-owner'"),
        "gold_handoff_capacity_pools": has("gold_handoff_capacity_pools", "unit_rate = 9.9"),
        "gold_handoff_capacity_allocations": has(
            "gold_handoff_capacity_allocations", "cost_center = 'CC-LATE'"
        ),
        "gold_handoff_allowed_models": has(
            "gold_handoff_allowed_models", "migration_target_model = 'gemini-4-argon'"
        ),
    }


@pytest.mark.unit
def test_rendered_transfer_names_no_regional_dataset_but_the_handoff() -> None:
    """Same-location and storage-bridge renders read the hand-off dataset only; the three renderers share one variable set."""
    same_sql = render_same_location_transfer_sql(_spec())
    export_sql, load_sql = render_gcs_bridge_transfer_sql(_spec())
    for label, sql in (("same-location", same_sql), ("bridge export", export_sql)):
        assert set(re.findall(r"`region-proj\.([A-Za-z0-9_]+)\.", sql)) == {"region_handoff"}, label
        read = set(re.findall(r"`region-proj\.region_handoff\.(gold_handoff_[a-z0-9_]+)`", sql))
        assert read == set(TRANSFERRED_HANDOFF_TABLES), label
    assert "region-proj" not in load_sql
    for sql in (same_sql, export_sql, load_sql):
        for former_source in (
            "v_eval_verdicts_text_free",
            "v_regional_bq_query_jobs",
            "silver_ref",
            "silver_open",
            "agent_eval",
        ):
            assert former_source not in sql

    watermark_tables = re.findall(
        r"SELECT MAX\(staged_at\) AS ts FROM _xfer_(gold_handoff_[a-z0-9_]+)", same_sql
    )
    assert sorted(watermark_tables) == sorted(TRANSFERRED_HANDOFF_TABLES)
    assert watermark_tables == [*OPEN_HANDOFF_TABLES, *RESTRICTED_HANDOFF_TABLES]

    tpl = (SQL_DIR / "gold" / "templates" / "gold_hub_transfer.sql.tpl").read_text(encoding="utf-8")
    placeholders = set(re.findall(r"\$\{([a-z0-9_]+)\}", tpl))
    assert {p for p in placeholders if p.startswith("source_")} == {
        "source_project",
        "source_handoff_dataset",
        "source_region",
    }
    tf_main = (REPO_ROOT / "terraform" / "main.tf").read_text(encoding="utf-8")
    tf_call = tf_main.split('gold_hub_transfer.sql.tpl", {', 1)[1].split("})", 1)[0]
    assert set(re.findall(r"(?m)^\s+([a-z0-9_]+)\s+=", tf_call)) == placeholders

    removed = {"source_gold_dataset", "source_silver_ref_dataset", "source_silver_open_dataset"}
    assert not removed & set(HandoffTransferSpec.model_fields)
    with pytest.raises(ValidationError):
        _spec(source_gold_dataset="agent_eval")
    parser = argparse.ArgumentParser()
    register_transfer_handoff_subparser(parser.add_subparsers(dest="command"))
    cli_args = [
        "transfer-handoff",
        "--source-region=us-central1",
        f"--from-time={WINDOW_FROM}",
        f"--to-time={WINDOW_TO}",
        "--source-project=region-proj",
        "--hub-project=hub-proj",
    ]
    assert not removed & set(vars(parser.parse_args(cli_args)))
    for field in sorted(removed):
        with pytest.raises(SystemExit):
            parser.parse_args([*cli_args, f"--{field.replace('_', '-')}=other"])


@pytest.mark.unit
def test_regional_deploy_writes_18_handoff_tables_and_hub_deploy_none(tmp_path: Path) -> None:
    """The region publishes all 18 transferred tables; the batch log, the 19th, is written by the transfer at the Hub."""
    insert_re = re.compile(
        r"INSERT INTO `demo-proj\.agent_eval_handoff\.(gold_handoff_[a-z0-9_]+)`"
    )
    regional = render_bootstrap_statements(
        DeploySettings(mode="regional-eval", project_id="demo-proj")
    )
    written = {name for _, stmt in regional for name in insert_re.findall(stmt)}
    assert written == set(TRANSFERRED_HANDOFF_TABLES)
    assert len(written) == 18 and _BATCH_LOG not in written
    hub = render_bootstrap_statements(DeploySettings(mode="gold-hub", project_id="demo-proj"))
    assert not any(insert_re.search(stmt) for _, stmt in hub)
    assert "INSERT INTO `hub-proj.hub_handoff.gold_handoff_batches`" in (
        render_same_location_transfer_sql(_spec())
    )

    gold_stmts = [pair for pair in regional if not pair[0].startswith("silver/")]
    _, errs = validate_handoff_contracts(SQL_DIR, gold_stmts, require_staging_writers=True)
    assert errs == [], errs
    without_open_staging = [
        pair for pair in gold_stmts if not pair[0].startswith("gold/regional/staging_open.sql")
    ]
    _, missing = validate_handoff_contracts(
        SQL_DIR, without_open_staging, require_staging_writers=True
    )
    assert any(
        "missing INSERT writers" in err and all(t in err for t in _REGIONAL_SOURCE_OF_COPY)
        for err in missing
    ), missing

    schemas, schema_errs = load_handoff_schemas(SQL_DIR)
    assert schema_errs == [], schema_errs
    for tname in TRANSFERRED_HANDOFF_TABLES:
        assert schemas[tname][-1].name == HANDOFF_WATERMARK_COLUMN, tname
    mut_sql = tmp_path / "sql"
    shutil.copytree(SQL_DIR, mut_sql)
    schema_path = mut_sql / "gold" / "schema" / "gold_handoff_app_registry.json"
    cols = json.loads(schema_path.read_text(encoding="utf-8"))
    schema_path.write_text(json.dumps(cols[:-1]), encoding="utf-8")
    _, drift = load_handoff_schemas(mut_sql)
    assert any("gold_handoff_app_registry" in err and "must end with" in err for err in drift), (
        drift
    )


def _assert_storage_bridge_brings_only_the_run_log(
    region: OfflineSqlRunner,
    bridge_hub: OfflineSqlRunner,
    unchanged: Mapping[str, Sequence[str]],
) -> None:
    """Run the rendered storage-bridge export and load against a region whose newest run was refused."""
    export_sql, load_sql = render_gcs_bridge_transfer_sql(
        HandoffTransferSpec(
            source_region="us-central1",
            from_time=WINDOW_FROM,
            to_time=WINDOW_TO,
            source_project="test-proj",
            hub_project="hub-proj",
            transport="gcs_bridge",
            staging_gcs_uri="gs://hub-us-bridge/handoff",
            batch_id="xfer-us-central1-gcs-bridge",
        )
    )
    run_rendered_gcs_bridge_offline(region, bridge_hub, export_sql, load_sql)
    assert _hub_tables(bridge_hub, list(unchanged)) == unchanged
    bridge_runs = _rows(bridge_hub, f"agent_eval_handoff.{_RUN_LOG}")
    assert sorted(str(r["run_status"]) for r in bridge_runs) == ["REFUSED", "SUCCEEDED"]
    bridge_batch = _rows(
        bridge_hub, f"agent_eval_handoff.{_BATCH_LOG}", "transport_mode = 'gcs_bridge'"
    )[0]
    assert int(str(bridge_batch["trace_eval_count"])) == 0
    assert int(str(bridge_batch["eval_verdict_count"])) == 0
    assert bridge_batch["watermark_to_time"] == bridge_batch["watermark_from_time"]


@pytest.mark.slow
def test_refused_staging_run_stops_all_tables_until_the_next_successful_run() -> None:
    """After a refusal only the run log crosses; what the region staged meanwhile crosses after it recovers."""
    data_tables = [t for t in TRANSFERRED_HANDOFF_TABLES if t != _RUN_LOG]
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
        open_isolated_gold_hub_runner() as bridge_hub,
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
        _stage(region, "2026-11-25T11:10:00+00:00", WINDOW_FROM, WINDOW_TO)
        for target in (hub, bridge_hub):
            first = transfer_region_to_hub_offline(
                region,
                target,
                source_region="us-central1",
                from_time=WINDOW_FROM,
                to_time=WINDOW_TO,
            )
        assert first.trace_eval_count == 7 and first.eval_verdict_count == 6
        before = _hub_tables(hub, data_tables)
        bridge_before = _hub_tables(bridge_hub, data_tables)
        assert all(before[t] for t in data_tables if t != "gold_handoff_tombstones")

        late_to = "2026-11-25T11:30:00+00:00"
        _change_all_nine_sources(
            region, verdict_at="2026-11-25T11:20:00+00:00", older="2026-11-25T08:30:00+00:00"
        )
        region.set_current_timestamp("2026-11-25T11:40:00+00:00")
        region.call_procedure(_OPEN_STAGING, WINDOW_FROM, late_to)
        region.set_session_user("unentitled-sa@example.invalid")
        region.set_current_timestamp("2026-11-25T11:45:00+00:00")
        with pytest.raises(RuntimeError, match="zero unit_entitlements"):
            region.call_procedure(_RESTRICTED_STAGING, WINDOW_FROM, late_to)
        staged_verdicts = _rows(
            region, "agent_eval_handoff.gold_handoff_eval_verdicts", "eval_id = 'ev-late-verdict'"
        )
        assert len(staged_verdicts) == 1

        refused = transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=late_to
        )
        assert _hub_tables(hub, data_tables) == before
        assert not any(_hub_shows_all_nine_changes(hub).values())
        assert refused.watermark_to_time == refused.watermark_from_time == first.watermark_to_time
        assert refused.staging_run_count == 2
        assert (
            refused.trace_eval_count
            + refused.outcome_count
            + refused.outcome_trace_count
            + refused.eval_verdict_count
            + refused.sme_label_count
            + refused.bq_query_job_count
            + refused.tombstone_count
            + refused.open_waterfall_count
            + refused.open_kpi_count
        ) == 0
        hub_runs = _rows(hub, f"agent_eval_handoff.{_RUN_LOG}")
        assert sorted(str(r["run_status"]) for r in hub_runs) == ["REFUSED", "SUCCEEDED"]
        health = _rows(hub, "agent_eval.v_hub_handoff_health", "source_region = 'us-central1'")[0]
        assert health["health_status"] == "STAGING_REFUSED"

        _assert_storage_bridge_brings_only_the_run_log(region, bridge_hub, bridge_before)

        region.set_session_user("full-staging-sa@example.invalid")
        region.set_current_timestamp("2026-11-25T11:50:00+00:00")
        wider_to = "2026-11-25T11:35:00+00:00"
        region.call_procedure(_RESTRICTED_STAGING, WINDOW_FROM, wider_to)
        recovered = transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=wider_to
        )
        assert _hub_shows_all_nine_changes(hub) == dict.fromkeys(_REGIONAL_SOURCE_OF_COPY, True)
        assert recovered.watermark_from_time == first.watermark_to_time
        # Low-water rule: open published at 11:40 and restricted recovered at 11:50, so watermark advances to 11:40.
        assert recovered.watermark_to_time.startswith("2026-11-25T11:40:00")
        assert recovered.trace_eval_count == 7 and recovered.open_waterfall_count == 7
        health = _rows(hub, "agent_eval.v_hub_handoff_health", "source_region = 'us-central1'")[0]
        assert health["health_status"] == "DEGRADED_RECENT_REFUSAL"

        # The refused run is the newest one inside this narrower window, yet the region's newest run succeeded.
        replay = transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=late_to
        )
        assert replay.trace_eval_count == 7 and replay.staging_run_count == 3


@pytest.mark.sql_runner
def test_late_changes_to_the_nine_copied_tables_reach_the_hub_only_through_staging() -> None:
    """A late verdict, label, query job, burst minute, thresholds or catalogue change crosses on the transfer after staging."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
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
        _stage(region, "2026-11-25T11:10:00+00:00", WINDOW_FROM, WINDOW_TO)
        first = transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        assert first.watermark_to_time.startswith("2026-11-25T11:10:00")

        next_from, next_to = WINDOW_TO, "2026-11-25T12:00:00+00:00"
        _change_all_nine_sources(
            region, verdict_at="2026-11-25T11:30:00+00:00", older="2026-11-25T07:30:00+00:00"
        )
        unstaged = transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=next_from, to_time=next_to
        )
        assert not any(_hub_shows_all_nine_changes(hub).values())
        assert unstaged.watermark_to_time == first.watermark_to_time

        region.set_current_timestamp("2026-11-25T12:30:00+00:00")
        region.call_procedure(_OPEN_STAGING, next_from, next_to)
        # A one-hour active window leaves the 07:30 job and burst minute to the watermark alone.
        staged = transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time=next_from,
            to_time=next_to,
            active_window_hours=1,
        )
        assert _hub_shows_all_nine_changes(hub) == dict.fromkeys(_REGIONAL_SOURCE_OF_COPY, True)
        assert staged.watermark_from_time == first.watermark_to_time
        # Low-water rule: only open staged at 12:30 while restricted's newest run is 11:10, so watermark holds at 11:10.
        assert staged.watermark_to_time == first.watermark_to_time
        hub_verdicts = _rows(hub, "agent_eval_handoff.gold_handoff_eval_verdicts")
        assert len(hub_verdicts) == 7
        assert all("PRIVATE" not in json.dumps(row, default=str) for row in hub_verdicts)
        hub_minutes = _rows(hub, "agent_eval_handoff.gold_handoff_burst_metrics_1m")
        assert len(hub_minutes) == 2

        region.conn.execute(
            "DELETE FROM agent_eval_internal__eval_results WHERE eval_id = 'ev-late-verdict'"
        )
        region.conn.execute("DELETE FROM agent_eval__sme_labels WHERE label_id = 'label-late'")
        region.set_current_timestamp("2026-11-25T12:40:00+00:00")
        region.call_procedure(_OPEN_STAGING, next_from, next_to)
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=next_from, to_time=next_to
        )
        after_delete = _hub_shows_all_nine_changes(hub)
        assert not after_delete["gold_handoff_eval_verdicts"]
        assert not after_delete["gold_handoff_sme_labels"]
        assert after_delete["gold_handoff_bq_query_jobs"]
        assert len(_rows(hub, "agent_eval_handoff.gold_handoff_burst_metrics_1m")) == 2


@pytest.mark.slow
def test_hub_rows_for_two_region_seed_equal_what_the_transfer_read_directly_before() -> None:
    """For the shared-application seed the Hub holds the same rows as when nine tables were read from Gold and Silver."""
    schemas, _ = load_handoff_schemas(SQL_DIR)
    stamped = {*HANDOFF_PROVENANCE_COLUMNS, HANDOFF_WATERMARK_COLUMN}
    with (
        open_regional_runner(source_region="us-central1") as us_reg,
        open_regional_runner(source_region="europe-west1") as eu_reg,
        open_isolated_gold_hub_runner() as hub,
    ):
        seed_shared_app_region(
            us_reg,
            tag="us",
            input_tokens=4_000,
            bq_cost_usd=0.03,
            funded_gsus=20.0,
            pool_id="pool-us",
            model_eol="2027-01-15",
        )
        seed_shared_app_region(
            eu_reg,
            tag="eu",
            input_tokens=16_000,
            bq_cost_usd=0.11,
            funded_gsus=55.0,
            pool_id="pool-eu",
            model_eol="2027-06-30",
        )
        regions = {"us-central1": us_reg, "europe-west1": eu_reg}
        for reg in regions.values():
            reg.call_procedure(_OPEN_STAGING, WINDOW_FROM, WINDOW_TO)
            reg.call_procedure(_RESTRICTED_STAGING, WINDOW_FROM, WINDOW_TO)
        for name, reg in regions.items():
            transfer_region_to_hub_offline(
                reg, hub, source_region=name, from_time=WINDOW_FROM, to_time=WINDOW_TO
            )

        hub_counts = {
            tname: len(_rows(hub, f"agent_eval_handoff.{tname}")) for tname in HANDOFF_SCHEMA_TABLES
        }
        assert hub_counts == _HUB_ROWS_BEFORE_SINGLE_DATASET

        for name, reg in regions.items():
            for tname in TRANSFERRED_HANDOFF_TABLES:
                all_cols = [c.name for c in schemas[tname]]
                hub_rows = _rows(hub, f"agent_eval_handoff.{tname}", f"source_region = '{name}'")
                staged_rows = _rows(reg, f"agent_eval_handoff.{tname}")
                assert _bag(hub_rows, all_cols) == _bag(staged_rows, all_cols), (name, tname)
                source = _REGIONAL_SOURCE_OF_COPY.get(tname)
                if source is None:
                    continue
                business_cols = [c for c in all_cols if c not in stamped]
                assert _bag(hub_rows, business_cols) == _bag(_rows(reg, source), business_cols), (
                    name,
                    tname,
                )
                assert {str(r["window_from_time"]) for r in hub_rows} == {WINDOW_FROM}, (
                    name,
                    tname,
                )
                assert {str(r["window_to_time"]) for r in hub_rows} == {WINDOW_TO}, (name, tname)
