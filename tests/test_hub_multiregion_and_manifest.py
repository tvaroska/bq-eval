"""ADR-057 tests: two-region shared-app Hub isolation, template execution proof, manifest `side` & gate readability."""

from __future__ import annotations

import argparse
import json
import re
import shutil
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest

from bq_eval.cli.capacity_cmd import build_capacity_export_envelope
from bq_eval.core.contract.handoff import HandoffTransferSpec
from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix
from bq_eval.core.contract.sql_manifest import SQL_MANIFEST, SqlManifestEntry
from bq_eval.core.engine.ports import BigQueryEvalBackend
from bq_eval.deploy.engine.bootstrap import (
    render_bootstrap_statements,
    validate_bootstrap_offline,
)
from bq_eval.deploy.engine.handoff_contract import validate_manifest_invariants
from bq_eval.finops.engine.capacity_export import hourly_burndown_rows
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import SQL_DIR, make_span, seed_sme_confusion
from tests.test_gold_hub_handoff import _open_isolated_gold_hub_runner
from tests.test_handoff_transfer import _open_regional_runner

_WINDOW_FROM = "2026-11-25T09:00:00+00:00"
_WINDOW_TO = "2026-11-25T11:00:00+00:00"
_BASE_TIME = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
_VIEW_NAME_RE = re.compile(
    r"(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+`?([a-zA-Z0-9_.-]+)`?\s+AS\b"
)


def _assert_manifest_content_negative_controls(tmp_path: Path) -> None:
    mut_hub_leak = tmp_path / "hub_leak"
    shutil.copytree(SQL_DIR, mut_hub_leak)
    hh_path = mut_hub_leak / "gold" / "hub" / "handoff_health.sql"
    bad_leak_sql = (
        "\nCREATE OR REPLACE VIEW `agent_eval.v_bad_leak` AS "
        "SELECT 1 AS x FROM `${PROJECT_ID}.${SILVER_OPEN_DATASET}.burst_metrics_1m`;\n"
    )
    hh_path.write_text(hh_path.read_text(encoding="utf-8") + bad_leak_sql, encoding="utf-8")
    errs_hub_leak = validate_manifest_invariants(mut_hub_leak)
    assert any("must never read regional/Silver/Bronze" in e for e in errs_hub_leak), errs_hub_leak

    mut_reg_hub = tmp_path / "reg_hub"
    shutil.copytree(SQL_DIR, mut_reg_hub)
    reg_path = mut_reg_hub / "gold" / "regional" / "cpvo_views.sql"
    reg_path.write_text(
        "CREATE OR REPLACE VIEW `agent_eval.v_only_handoff` AS "
        "SELECT source_region FROM `${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_batches`;\n",
        encoding="utf-8",
    )
    errs_reg_hub = validate_manifest_invariants(mut_reg_hub)
    assert any("reads only hand-off tables" in e for e in errs_reg_hub), errs_reg_hub

    mut_outward = tmp_path / "outward_unpinned"
    shutil.copytree(SQL_DIR, mut_outward)
    out_path = mut_outward / "gold" / "outward" / "hub_capacity_and_governance.sql"
    out_path.write_text(
        out_path.read_text(encoding="utf-8")
        + "\nCREATE OR REPLACE VIEW `agent_eval.v_unpinned_outward` AS SELECT 1 AS x;\n",
        encoding="utf-8",
    )
    errs_outward = validate_manifest_invariants(mut_outward)
    assert any("v_unpinned_outward" in e for e in errs_outward), errs_outward

    mut_tpl = tmp_path / "stray_tpl"
    shutil.copytree(SQL_DIR, mut_tpl)
    (mut_tpl / "gold" / "templates" / "stray.sql.tpl").write_text("SELECT 1;\n", encoding="utf-8")
    errs_tpl = validate_manifest_invariants(mut_tpl)
    assert any("missing from SQL_TEMPLATE_FILES" in e for e in errs_tpl), errs_tpl


@pytest.mark.unit
def test_manifest_side_folder_and_orphan_enforcement_negative_controls(tmp_path: Path) -> None:
    """`validate_manifest_invariants` actively enforces `side`, folder prefix, `open_only`, and 1:1 disk coverage."""
    assert validate_manifest_invariants(SQL_DIR) == []

    bad_modes = list(SQL_MANIFEST)
    hub_idx = next(i for i, e in enumerate(bad_modes) if e.side == "hub")
    bad_modes[hub_idx] = bad_modes[hub_idx].model_copy(
        update={"modes": ("regional-eval", "gold-hub", "gold")}
    )
    errs_modes = validate_manifest_invariants(SQL_DIR, bad_modes)
    assert any("requires modes=" in e for e in errs_modes), errs_modes

    bad_folder = list(SQL_MANIFEST)
    bad_folder[hub_idx] = SqlManifestEntry(
        path="gold/regional/cost_views.sql",
        layer="gold",
        side="hub",
        stage="gold_summary_and_finops",
        modes=("gold-hub", "gold"),
        open_only=True,
    )
    errs_folder = validate_manifest_invariants(SQL_DIR, bad_folder)
    assert any("path folder does not match" in e for e in errs_folder), errs_folder

    bad_open = list(SQL_MANIFEST)
    bad_open[hub_idx] = bad_open[hub_idx].model_copy(update={"open_only": False})
    errs_open = validate_manifest_invariants(SQL_DIR, bad_open)
    assert any("must set open_only=True" in e for e in errs_open), errs_open

    mut_orphan = tmp_path / "orphan_sql"
    shutil.copytree(SQL_DIR, mut_orphan)
    (mut_orphan / "gold" / "regional" / "stray_untracked.sql").write_text(
        "SELECT 1;\n", encoding="utf-8"
    )
    r_orphan, _ = validate_bootstrap_offline(
        mode="gold-hub", project_id="hub-proj", sql_dir=mut_orphan
    )
    assert not r_orphan.passed
    assert any("missing from SQL_MANIFEST" in e for e in r_orphan.errors), r_orphan.errors

    mut_legacy = tmp_path / "legacy_sql"
    shutil.copytree(SQL_DIR, mut_legacy)
    (mut_legacy / "core").mkdir(parents=True, exist_ok=True)
    (mut_legacy / "core" / "stray.sql").write_text("SELECT 1;\n", encoding="utf-8")
    r_legacy, _ = validate_bootstrap_offline(
        mode="gold-hub", project_id="hub-proj", sql_dir=mut_legacy
    )
    assert not r_legacy.passed
    assert any("Legacy sql/core/" in e for e in r_legacy.errors), r_legacy.errors
    _assert_manifest_content_negative_controls(tmp_path)


@pytest.mark.unit
def test_eval_gates_readable_multiline_and_under_routine_cap() -> None:
    """`gold/regional/eval_gates.sql` is formatted cleanly, holds *why* comments, and stays under BQ's 32 KB body cap."""
    gates_path = SQL_DIR / "gold" / "regional" / "eval_gates.sql"
    gates_text = gates_path.read_text(encoding="utf-8")
    assert gates_path.stat().st_size <= 35_000
    assert "v_gold_worm_snapshot_candidates" not in gates_text
    assert "v_optimizer_gold_export" not in gates_text
    assert gates_text.count("-- ") >= 10
    assert gates_text.count("unregistered_tool_count") == 1
    assert gates_text.count("core_rule0_pass AND") == 1
    max_line = max(len(line) for line in gates_text.splitlines())
    assert max_line <= 145, f"Compacted SQL line detected ({max_line} chars)"

    report, stmts = validate_bootstrap_offline(
        mode="regional-eval",
        project_id="very-long-gcp-project-id-01234",
    )
    assert report.passed, report.errors
    tf_stmt = next(
        stmt
        for _, stmt in stmts
        if "TABLE FUNCTION `very-long-gcp-project-id-01234.agent_eval.gold_trace_sql_evaluation`"
        in stmt
    )
    assert len(tf_stmt.encode("utf-8")) <= 32_768


@pytest.mark.sql_runner
def test_offline_transfer_executes_production_template_positive_control(tmp_path: Path) -> None:
    """Mutating `sql/gold/templates/gold_hub_transfer.sql.tpl` directly affects `transfer_region_to_hub_offline`."""
    mut_sql = tmp_path / "sql"
    shutil.copytree(SQL_DIR, mut_sql)
    tpl_path = mut_sql / "gold" / "templates" / "gold_hub_transfer.sql.tpl"
    tpl_text = tpl_path.read_text(encoding="utf-8")
    assert "BEGIN TRANSACTION;" in tpl_text
    tpl_path.write_text(
        tpl_text.replace(
            "BEGIN TRANSACTION;",
            "RAISE USING MESSAGE = 'TEMPLATE_MUTANT_EXECUTED';\nBEGIN TRANSACTION;",
            1,
        ),
        encoding="utf-8",
    )
    with (
        _open_regional_runner(source_region="us-central1") as region,
        _open_isolated_gold_hub_runner() as hub,
    ):
        with pytest.raises(RuntimeError, match="TEMPLATE_MUTANT_EXECUTED"):
            transfer_region_to_hub_offline(
                region,
                hub,
                source_region="us-central1",
                from_time=_WINDOW_FROM,
                to_time=_WINDOW_TO,
                sql_dir=mut_sql,
            )


def _seed_shared_app_region(  # noqa: PLR0913
    region: OfflineSqlRunner,
    *,
    tag: str,
    input_tokens: int,
    bq_cost_usd: float,
    funded_gsus: float,
    pool_id: str,
    model_eol: str,
) -> None:
    """Seed identical `apphub_application_id` + `outcome_id` with region-specific metrics."""
    app_id = "shared-global-app"
    partner_id = "shared-partner-app"
    spans = [
        *[
            make_span(
                f"tr-{tag}-ok-{i:02d}",
                f"sp-{tag}-ok-{i:02d}",
                app_id=app_id,
                outcome_id=f"out-shared-{i % 2}",
                session_id=f"sess-shared-{tag}",
                input_tokens=input_tokens,
                output_tokens=200,
                latency_ms=400.0 if tag == "us" else 6_200.0,
                http_status_code=200 if i > 0 else 429,
                offset_s=i,
                base_time=_BASE_TIME,
                attributes={
                    "gcp.apphub.business_unit": "retail",
                    "bq_eval.tenant_id": f"tenant-{tag}",
                },
            )
            for i in range(6)
        ],
        make_span(
            f"tr-{tag}-partner-0",
            f"sp-{tag}-partner-0",
            app_id=partner_id,
            outcome_id="out-partner-0",
            input_tokens=input_tokens,
            output_tokens=100,
            offset_s=20,
            base_time=_BASE_TIME,
            attributes={
                "gcp.apphub.business_unit": "retail",
                "apphub.external": "true",
            },
        ),
    ]
    bq_jobs = [
        BqQueryCostRow(
            job_id=f"job-{tag}-shared",
            apphub_application_id=app_id,
            outcome_id="out-shared-0",
            total_bytes_billed=1024**3,
            total_slot_ms=500,
            pricing_mode="on_demand",
            query_cost_usd=bq_cost_usd,
        )
    ]
    populate_runner_from_spans(region, spans, bq_query_jobs=bq_jobs)
    region_name = "us-central1" if tag == "us" else "europe-west1"
    region.load_rows(
        "silver_ref.capacity_pools",
        [
            {
                "order_id": f"ord-{tag}",
                "pool_id": pool_id,
                "runtime_pool_id": pool_id,
                "cloud_provider": "gcp",
                "scope_key": f"gcp:{region_name}:gemini-3.8-flash",
                "model": "gemini-3.8-flash",
                "region": region_name,
                "committed_units": 100.0,
                "unit_rate": 1.2 if tag == "us" else 2.4,
                "renewal_type": "FIXED_TERM",
                "expiry_date": "2027-01-01",
                "min_cache_tokens": 2048,
                "supports_priority_paygo": True,
                "emits_traffic_type": True,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=True,
    )
    region.load_rows(
        "silver_ref.capacity_allocations",
        [
            {
                "allocation_id": f"alloc-{tag}",
                "pool_id": pool_id,
                "order_id": f"ord-{tag}",
                "runtime_pool_id": pool_id,
                "app_id": app_id,
                "business_unit": "retail",
                "cost_center": f"CC-{tag.upper()}",
                "funded_units": funded_gsus,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=True,
    )
    region.load_rows(
        "silver_ref.allowed_models",
        [
            {
                "provider": "gcp",
                "model": "gemini-3.8-flash",
                "region": region_name,
                "environment": "prod",
                "business_unit": "retail",
                "risk_tier": "RL-3b",
                "app_id": app_id,
                "is_allowed": True,
                "invokable_status": "active",
                "zdr_allowed": True,
                "lifecycle_tier": "long_term_ga",
                "eol_date": model_eol,
                "deprecation_notice_days": 90,
                "migration_target_model": f"gemini-4-{tag}",
                "min_cache_tokens": 2048,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=True,
    )
    region.load_rows(
        "silver_open.burst_metrics_1m",
        [
            {
                "minute_utc": "2026-11-25T10:00:00+00:00",
                "runtime_pool_id": pool_id,
                "trace_owner_app_id": app_id,
                "risk_tier": "RL-3b",
                "window_sec": 60,
                "weighted_burndown_units": 25_000.0 if tag == "us" else 90_000.0,
                "committed_capacity_units": 100.0,
                "peak_burst_ratio": 1.15 if tag == "us" else 2.40,
                "pt_requests": 50,
                "priority_spillover_requests": 2 if tag == "us" else 9,
                "standard_spillover_requests": 0,
                "involuntary_spillover_requests": 1 if tag == "us" else 4,
                "http_429_count": 1 if tag == "us" else 7,
                "gateway_failover_count": 0,
                "caller_retry_count": 0,
            }
        ],
        append=True,
    )
    region.load_rows(
        "silver_internal.workflow_events_sor",
        [
            {
                "event_id": f"ev-close-{tag}-{idx}",
                "event_time": "2026-11-25T10:05:00+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": f"out-shared-{idx}",
                "trace_id": f"tr-{tag}-ok-{idx:02d}",
                "payload_json": json.dumps(
                    {
                        "outcome_status": "succeeded",
                        "evaluation_score_label": "verified",
                    }
                ),
            }
            for idx in range(2)
        ],
        append=True,
    )
    region.load_rows(
        "silver_internal.workflow_events_app",
        [
            {
                "event_id": f"ev-nudge-{tag}-1",
                "event_time": "2026-11-25T10:04:00+00:00",
                "event_type": "feedback.thumbs_up",
                "source_system": "ui",
                "outcome_id": "out-shared-0",
                "trace_id": f"tr-{tag}-ok-00",
                "nudge_id": "nudge-shared-1",
                "payload_json": "{}",
            }
        ],
        append=True,
    )
    region.load_rows(
        "agent_eval.eval_results",
        [
            {
                "eval_id": f"ev-{tag}-{sp.trace_id}",
                "eval_run_id": f"run-{tag}-1",
                "trace_id": sp.trace_id,
                "apphub_application_id": app_id,
                "rubric_id": "groundedness_4pt_v1",
                "judge_model": "gemini-3.8-flash",
                "sampling_stratum": "CANARY_5PCT",
                "rule0_pass": True,
                "reasoning_trace": f"PRIVATE_{tag}",
                "ordinal_score": 4,
                "binary_pass": True,
                "judge_status": "SCORED",
                "judge_input_tokens": 300,
                "judge_output_tokens": 50,
                "judge_thinking_tokens": 0,
                "evaluated_at": "2026-11-25T10:06:00+00:00",
            }
            for sp in spans
            if sp.resolved_application_id == app_id
        ],
        append=True,
    )
    seed_sme_confusion(
        region,
        app_id,
        ConfusionMatrix(tp=12, fn=1, tn=6, fp=1),
        sampling_stratum="HEALTHY_POPULATION",
    )


def _assert_multiregion_capacity_export_v12(hub: OfflineSqlRunner) -> None:
    def _hub_query_bridge(sql: str) -> list[dict[str, object]]:
        rewritten = sql.replace("`hub-proj.agent_eval.", "`agent_eval.").replace(
            "`hub-proj.agent_eval_handoff.", "`agent_eval_handoff."
        )
        return [dict(r) for r in hub.query(rewritten).rows]

    args = argparse.Namespace(
        corpus="m2-live",
        scenario_file=None,
        model="gemini-3.8-flash",
        provisioned_gsus=100,
        reserved_fixed_cost_usd=None,
        reserved_pt_capacity_tokens=None,
        safety_headroom=0.20,
        max_hours=720,
        project_id="hub-proj",
        dataset_id="agent_eval",
        silver_open_dataset="silver_open",
        gold_handoff_dataset="agent_eval_handoff",
        prefer_staged=False,
    )
    backend = BigQueryEvalBackend(
        project_id="hub-proj",
        dataset_id="agent_eval",
        query_runner=_hub_query_bridge,
    )
    hourly = hourly_burndown_rows(backend, prefer_staged=False)
    assert {r.source_region for r in hourly} == {"us-central1", "europe-west1"}

    envelope = build_capacity_export_envelope(args, query_runner=_hub_query_bridge)
    assert envelope.schema_version == "1.2"
    assert {r.source_region for r in envelope.burst_metrics_1m} == {"us-central1", "europe-west1"}
    assert {r.source_region for r in envelope.app_risk_governance} == {
        "us-central1",
        "europe-west1",
    }
    assert {r.source_region for r in envelope.lob_model_lifecycle} == {
        "us-central1",
        "europe-west1",
    }
    cb_rows = envelope.three_pool_chargeback.rows
    assert all(":" not in r.apphub_application_id for r in cb_rows)
    cb_pairs = {(r.source_region, r.apphub_application_id) for r in cb_rows}
    assert ("us-central1", "shared-global-app") in cb_pairs
    assert ("europe-west1", "shared-global-app") in cb_pairs
    assert envelope.three_pool_chargeback.reconciliation_drift_usd < 1e-12
    assert set(envelope.residual_schedule_requests) == {"us-central1", "europe-west1"}
    us_sched = envelope.residual_schedule_requests["us-central1"]
    eu_sched = envelope.residual_schedule_requests["europe-west1"]
    assert us_sched.source_region == "us-central1"
    assert eu_sched.source_region == "europe-west1"
    assert sum(eu_sched.revenue_tpm_by_hour) > sum(us_sched.revenue_tpm_by_hour) * 2.5

    def _bu_fallback_runner(sql: str) -> Sequence[Mapping[str, object]]:
        if "workload_thresholds" in sql:
            return ()
        rows = _hub_query_bridge(sql)
        if "v_lob_model_lifecycle_export" in sql:
            return [
                {
                    **r,
                    "business_unit": (
                        "EMEA_RETAIL" if r.get("source_region") == "europe-west1" else "US_RETAIL"
                    ),
                }
                for r in rows
            ]
        return rows

    fb_env = build_capacity_export_envelope(args, query_runner=_bu_fallback_runner)
    fb_by_key = {
        (r.source_region, r.apphub_application_id): r
        for r in fb_env.three_pool_chargeback.rows
        if r.traffic_lane == "prod"
    }
    assert fb_by_key[("europe-west1", "shared-global-app")].cost_center == "EMEA_RETAIL"
    assert fb_by_key[("us-central1", "shared-global-app")].cost_center == "US_RETAIL"


@pytest.mark.sql_runner
def test_two_region_shared_app_id_isolates_all_26_hub_views_and_capacity_export() -> None:
    """Two regions sharing identical `apphub_application_id` stay isolated across all 26 non-pricing Hub views."""
    hub_stmts = render_bootstrap_statements(mode="gold-hub", project_id="hub-proj")
    hub_views = sorted(
        m.group(1).rsplit(".", 1)[-1]
        for _, stmt in hub_stmts
        if (m := _VIEW_NAME_RE.match(stmt)) is not None
    )
    assert "v_default_model_pricing" in hub_views
    non_pricing_views = [v for v in hub_views if v != "v_default_model_pricing"]
    assert len(non_pricing_views) == 26, (len(non_pricing_views), non_pricing_views)

    with (
        _open_regional_runner(source_region="us-central1") as us_reg,
        _open_regional_runner(source_region="europe-west1") as eu_reg,
        _open_isolated_gold_hub_runner() as hub,
    ):
        _seed_shared_app_region(
            us_reg,
            tag="us",
            input_tokens=4_000,
            bq_cost_usd=0.03,
            funded_gsus=20.0,
            pool_id="pool-us",
            model_eol="2027-01-15",
        )
        _seed_shared_app_region(
            eu_reg,
            tag="eu",
            input_tokens=16_000,
            bq_cost_usd=0.11,
            funded_gsus=55.0,
            pool_id="pool-eu",
            model_eol="2027-06-30",
        )
        for reg in (us_reg, eu_reg):
            reg.call_procedure("agent_eval.refresh_gold_open_staging", _WINDOW_FROM, _WINDOW_TO)
            reg.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging", _WINDOW_FROM, _WINDOW_TO
            )

        transfer_region_to_hub_offline(
            us_reg, hub, source_region="us-central1", from_time=_WINDOW_FROM, to_time=_WINDOW_TO
        )
        transfer_region_to_hub_offline(
            eu_reg, hub, source_region="europe-west1", from_time=_WINDOW_FROM, to_time=_WINDOW_TO
        )
        # Replay region 1 via HandoffTransferSpec to verify idempotency and zero cross-region outcome deletion.
        transfer_region_to_hub_offline(
            us_reg,
            hub,
            spec=HandoffTransferSpec(
                source_region="us-central1",
                from_time=_WINDOW_FROM,
                to_time=_WINDOW_TO,
                source_project="offline-region",
                hub_project="offline-hub",
                transport="offline",
            ),
        )

        # Every single one of the 26 non-pricing Hub views MUST expose `source_region`.
        for vname in non_pricing_views:
            res = hub.query(f"SELECT * FROM `agent_eval.{vname}`")  # noqa: S608
            assert "source_region" in res.columns, f"{vname} missing source_region: {res.columns}"

        # Hub outcome rollup & CPVO must keep both regions' identical outcome_ids intact after replay.
        rollup_keys = {
            (str(r["source_region"]), str(r["outcome_id"]))
            for r in hub.query(
                "SELECT source_region, outcome_id FROM `agent_eval.v_hub_outcome_rollup` "
                "WHERE outcome_id LIKE 'out-shared-%'"
            ).rows
        }
        assert rollup_keys == {
            ("us-central1", "out-shared-0"),
            ("us-central1", "out-shared-1"),
            ("europe-west1", "out-shared-0"),
            ("europe-west1", "out-shared-1"),
        }
        cpvo_by_reg = {
            str(r["source_region"]): r
            for r in hub.query(
                "SELECT source_region, total_outcomes, verified_outcomes, "
                "cost_per_verified_outcome_usd "
                "FROM `agent_eval.v_hub_cost_per_verified_outcome` "
                "WHERE apphub_application_id = 'shared-global-app'"
            ).rows
        }
        assert set(cpvo_by_reg) == {"us-central1", "europe-west1"}
        assert int(str(cpvo_by_reg["us-central1"]["verified_outcomes"])) == 2
        assert int(str(cpvo_by_reg["europe-west1"]["verified_outcomes"])) == 2
        assert float(str(cpvo_by_reg["europe-west1"]["cost_per_verified_outcome_usd"])) > float(
            str(cpvo_by_reg["us-central1"]["cost_per_verified_outcome_usd"])
        )

        # Assert all 12 newly region-keyed views keep us-central1 & europe-west1 strictly separate.
        for vname in (
            "v_capacity_hourly_burndown_export",
            "v_staged_capacity_hourly_burndown_export",
            "v_attribution_coverage",
            "v_counterparty_spend",
            "v_infra_cost_estimate",
            "v_app_risk_governance",
            "v_lob_model_lifecycle_export",
            "v_focus_three_pool_hourly_chargeback",
            "v_interaction_session_lineage",
            "v_nudge_feedback_summary",
            "v_live_slo_and_429_breaches",
            "v_inference_request_reconciliation",
        ):
            rows = hub.query(f"SELECT * FROM `agent_eval.{vname}`").rows  # noqa: S608
            regions = {str(r["source_region"]) for r in rows}
            assert regions == {"us-central1", "europe-west1"}, (
                f"{vname} pooled or dropped regions: {regions} (rows={len(rows)})"
            )

        # Spot-check distinct per-region figures for the shared app ID (never summed together!).
        cap_by_reg = {
            str(r["source_region"]): r
            for r in hub.query(
                "SELECT * FROM `agent_eval.v_capacity_hourly_burndown_export` "
                "WHERE apphub_application_id = 'shared-global-app'"
            ).rows
        }
        assert int(str(cap_by_reg["us-central1"]["input_tokens"])) == 24_000
        assert int(str(cap_by_reg["europe-west1"]["input_tokens"])) == 96_000

        gov_by_reg = {
            str(r["source_region"]): r
            for r in hub.query(
                "SELECT * FROM `agent_eval.v_app_risk_governance` "
                "WHERE apphub_application_id = 'shared-global-app'"
            ).rows
        }
        assert float(str(gov_by_reg["us-central1"]["funded_gsus"])) == pytest.approx(20.0)
        assert float(str(gov_by_reg["europe-west1"]["funded_gsus"])) == pytest.approx(55.0)

        lob_by_reg = {
            str(r["source_region"]): r
            for r in hub.query(
                "SELECT * FROM `agent_eval.v_lob_model_lifecycle_export` "
                "WHERE model_name = 'gemini-3.8-flash'"
            ).rows
        }
        assert lob_by_reg["us-central1"]["migration_target_model"] == "gemini-4-us"
        assert lob_by_reg["europe-west1"]["migration_target_model"] == "gemini-4-eu"
        _assert_multiregion_capacity_export_v12(hub)
