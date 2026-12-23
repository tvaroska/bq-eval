"""ADR-057 tests: two-region shared-app Hub isolation, template execution proof, manifest `side` & gate readability."""

from __future__ import annotations

import argparse
import re
import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest

from bq_eval.cli.capacity_cmd import build_capacity_export_envelope
from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import HandoffTransferSpec
from bq_eval.core.contract.sql_manifest import SQL_MANIFEST, SqlManifestEntry
from bq_eval.core.engine.sql_render import bootstrap_statements
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from bq_eval.deploy.engine.bq_client import BigQueryEvalBackend
from bq_eval.deploy.engine.handoff_contract import validate_manifest_invariants
from bq_eval.finops.engine.capacity_export import hourly_burndown_rows
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import SQL_DIR
from tests.support import (
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
    seed_shared_app_region,
)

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


@pytest.mark.sql_runner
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
        DeploySettings(mode="gold-hub", project_id="hub-proj"), sql_dir=mut_orphan
    )
    assert not r_orphan.passed
    assert any("missing from SQL_MANIFEST" in e for e in r_orphan.errors), r_orphan.errors

    mut_legacy = tmp_path / "legacy_sql"
    shutil.copytree(SQL_DIR, mut_legacy)
    (mut_legacy / "core").mkdir(parents=True, exist_ok=True)
    (mut_legacy / "core" / "stray.sql").write_text("SELECT 1;\n", encoding="utf-8")
    r_legacy, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold-hub", project_id="hub-proj"), sql_dir=mut_legacy
    )
    assert not r_legacy.passed
    assert any("Legacy sql/core/" in e for e in r_legacy.errors), r_legacy.errors
    _assert_manifest_content_negative_controls(tmp_path)


@pytest.mark.unit
def test_eval_gates_readable_multiline_and_under_routine_cap() -> None:
    """The rule gate and the two links after it are formatted cleanly, hold *why* comments, and stay under BQ's 32 KB body cap."""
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
    later_links = (
        ("tail_classes.sql", "gold_trace_tail_classes"),
        ("trace_cost.sql", "gold_trace_sql_evaluation"),
    )
    for file_name, _ in later_links:
        link_path = SQL_DIR / "gold" / "regional" / file_name
        assert link_path.stat().st_size <= 35_000, file_name
        link_max = max(len(line) for line in link_path.read_text(encoding="utf-8").splitlines())
        assert link_max <= 145, f"Compacted SQL line detected in {file_name} ({link_max} chars)"

    report, stmts = validate_bootstrap_offline(
        DeploySettings(
            mode="regional-eval",
            project_id="very-long-gcp-project-id-01234",
        )
    )
    assert report.passed, report.errors
    for function_name in ("gold_trace_rule_gate", *(name for _, name in later_links)):
        tf_stmt = next(
            stmt
            for _, stmt in stmts
            if f"TABLE FUNCTION `very-long-gcp-project-id-01234.agent_eval.{function_name}`" in stmt
        )
        assert len(tf_stmt.encode("utf-8")) <= 32_768, function_name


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
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        with pytest.raises(RuntimeError, match="TEMPLATE_MUTANT_EXECUTED"):
            transfer_region_to_hub_offline(
                region,
                hub,
                source_region="us-central1",
                from_time=WINDOW_FROM,
                to_time=WINDOW_TO,
                sql_dir=mut_sql,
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
    assert envelope.schema_version == "1.3"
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
def test_two_region_shared_app_id_isolates_all_30_hub_views_and_capacity_export() -> None:
    """Two regions sharing identical `apphub_application_id` stay isolated across all 30 non-pricing Hub views."""
    hub_stmts = bootstrap_statements(DeploySettings(mode="gold-hub", project_id="hub-proj"))
    hub_views = sorted(
        m.group(1).rsplit(".", 1)[-1]
        for _, stmt in hub_stmts
        if (m := _VIEW_NAME_RE.match(stmt)) is not None
    )
    static_lookup_views = {"v_default_model_pricing", "v_risk_tier_agreement_gates"}
    assert static_lookup_views <= set(hub_views)
    non_pricing_views = [v for v in hub_views if v not in static_lookup_views]
    assert len(non_pricing_views) == 32, (len(non_pricing_views), non_pricing_views)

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
        for reg in (us_reg, eu_reg):
            reg.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
            reg.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
            )

        transfer_region_to_hub_offline(
            us_reg, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        transfer_region_to_hub_offline(
            eu_reg, hub, source_region="europe-west1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        # Replay region 1 via HandoffTransferSpec to verify idempotency and zero cross-region outcome deletion.
        transfer_region_to_hub_offline(
            us_reg,
            hub,
            spec=HandoffTransferSpec(
                source_region="us-central1",
                from_time=WINDOW_FROM,
                to_time=WINDOW_TO,
                source_project="offline-region",
                hub_project="offline-hub",
                transport="offline",
            ),
        )

        # Every single one of the 30 non-pricing Hub views MUST expose `source_region`.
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
                "total_cost_with_infra_usd, cost_per_verified_outcome_usd "
                "FROM `agent_eval.v_hub_cost_per_verified_outcome` "
                "WHERE apphub_application_id = 'shared-global-app'"
            ).rows
        }
        assert set(cpvo_by_reg) == {"us-central1", "europe-west1"}
        # The seed's judge scored without review labels: verified outcomes are unknown in both regions.
        for region_cpvo in cpvo_by_reg.values():
            assert int(str(region_cpvo["total_outcomes"])) == 2
            assert region_cpvo["verified_outcomes"] is None
            assert region_cpvo["cost_per_verified_outcome_usd"] is None
        assert float(str(cpvo_by_reg["europe-west1"]["total_cost_with_infra_usd"])) > float(
            str(cpvo_by_reg["us-central1"]["total_cost_with_infra_usd"])
        )

        _assert_two_region_per_view_figures(hub)


def _assert_two_region_per_view_figures(hub: OfflineSqlRunner) -> None:
    for vname in (
        "v_capacity_hourly_burndown_export",
        "v_staged_capacity_hourly_burndown_export",
        "v_attribution_coverage",
        "v_counterparty_spend",
        "v_infra_cost_estimate",
        "v_app_risk_governance",
        "v_lob_model_lifecycle_export",
        "v_focus_three_pool_hourly_chargeback",
        "v_hub_three_pool_cost_per_verified_outcome",
        "v_focus_billing_reconciliation",
        "v_focus_billing_region_summary",
        "v_interaction_session_lineage",
        "v_nudge_feedback_summary",
        "v_live_slo_and_429_breaches",
        "v_hub_monitoring_hygiene",
        "v_wasted_spend_and_latency_monitoring",
        "v_inference_request_reconciliation",
    ):
        rows = hub.query(f"SELECT * FROM `agent_eval.{vname}`").rows  # noqa: S608
        regions = {str(r["source_region"]) for r in rows}
        assert regions == {"us-central1", "europe-west1"}, (
            f"{vname} pooled or dropped regions: {regions} (rows={len(rows)})"
        )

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
