"""Cloud Billing FOCUS 1.2 ingestion MERGE builder, Python parity, and Hub SQL reconciliation tests (G-03 / ADR-077)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from bq_eval.finops.contract.billing import (
    FocusBillingExportRow,
    ModeledDailySpendRow,
)
from bq_eval.finops.engine.billing_reconciliation import (
    FOCUS_RECONCILIATION_TOLERANCE_PCT,
    UNMAPPED_SUBSCRIPTION_APP_ID,
    build_focus_billing_sync_sql,
    reconcile_focus_billing,
)
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import (
    make_span,
    open_runner_for_spans,
    parse_bigquery_sql,
)
from tests.support import (
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
    seed_shared_app_region,
)


@pytest.mark.unit
def test_build_focus_billing_sync_sql_validates_identifiers_and_parses_bigquery() -> None:
    """`build_focus_billing_sync_sql` supports repeated_kv and json Tags, aggregates grain, and rejects injection."""
    sql_kv = build_focus_billing_sync_sql(
        billing_project_id="finops-billing-01",
        billing_dataset_id="gcp_billing_immutable",
        billing_table_id="gcp_billing_export_focus_012345",
        hub_project_id="eval-hub-prod",
        lookback_days=7,
    )
    assert "MERGE INTO `eval-hub-prod.agent_eval.cloud_billing_focus_export`" in sql_kv
    assert "FROM UNNEST(src.Tags) AS t" in sql_kv
    assert "AND NULLIF(TRIM(t.value), '') IS NOT NULL" in sql_kv
    assert "GROUP BY " in sql_kv
    assert "COALESCE(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', billing_period_start), '')" in sql_kv
    assert "COALESCE(consumed_unit, '')" in sql_kv
    assert "COALESCE(sku_description, '')" in sql_kv
    assert "COALESCE(region_id, '')" in sql_kv
    assert "src.EffectiveCost" in sql_kv
    assert "src.BilledCost" in sql_kv
    assert "src.CommitmentDiscountId" in sql_kv
    assert len(parse_bigquery_sql(sql_kv, "focus_sync_kv")) == 1

    sql_json = build_focus_billing_sync_sql(
        billing_project_id="finops-billing-01",
        billing_dataset_id="gcp_billing_immutable",
        billing_table_id="focus_v1_view",
        hub_project_id="eval-hub-prod",
        tags_format="json",
        service_names=(),
        cost_center_tag_keys=(),
    )
    assert "JSON_VALUE(src.Tags," in sql_json
    assert "src.ServiceName IN" not in sql_json
    assert len(parse_bigquery_sql(sql_json, "focus_sync_json")) == 1

    with pytest.raises(ValueError, match="billing_project_id"):
        build_focus_billing_sync_sql(
            billing_project_id="bad; DROP TABLE x",
            billing_dataset_id="ds",
            billing_table_id="tbl",
            hub_project_id="eval-hub-prod",
        )
    with pytest.raises(ValueError, match="lookback_days"):
        build_focus_billing_sync_sql(
            billing_project_id="finops-billing-01",
            billing_dataset_id="ds",
            billing_table_id="tbl",
            hub_project_id="eval-hub-prod",
            lookback_days=0,
        )
    with pytest.raises(ValueError, match="workload_tag_keys"):
        build_focus_billing_sync_sql(
            billing_project_id="finops-billing-01",
            billing_dataset_id="ds",
            billing_table_id="tbl",
            hub_project_id="eval-hub-prod",
            workload_tag_keys=(),
        )


@pytest.mark.unit
def test_reconcile_focus_billing_boundaries_and_statuses() -> None:
    """Verify exact <=2.0% threshold, unmapped subscription rollups, Tax exclusion, and fail-closed unpriced spend."""
    assert FOCUS_RECONCILIATION_TOLERANCE_PCT == pytest.approx(2.0)

    modeled = [
        ModeledDailySpendRow(
            source_region="us-central1",
            billing_date="2026-11-25",
            apphub_application_id="app-reconciled",
            modeled_pt_committed_usd=60.0,
            modeled_paygo_usd=42.0,
            modeled_list_equivalent_usd=110.0,
        ),
        ModeledDailySpendRow(
            source_region="us-central1",
            billing_date="2026-11-25",
            apphub_application_id="app-drift",
            modeled_pt_committed_usd=0.0,
            modeled_paygo_usd=102.01,
            modeled_list_equivalent_usd=102.01,
        ),
        ModeledDailySpendRow(
            source_region="us-central1",
            billing_date="2026-11-25",
            apphub_application_id="app-no-billing",
            modeled_pt_committed_usd=0.0,
            modeled_paygo_usd=15.0,
            modeled_list_equivalent_usd=15.0,
        ),
        ModeledDailySpendRow(
            source_region="europe-west1",
            billing_date="2026-11-25",
            apphub_application_id="app-unpriced",
            modeled_pt_committed_usd=10.0,
            modeled_paygo_usd=None,
            modeled_list_equivalent_usd=None,
        ),
    ]
    focus = [
        FocusBillingExportRow(
            billing_row_id="row-1",
            billing_account_id="01ABCD-234567-89EFGH",
            charge_period_start="2026-11-25T10:00:00+00:00",
            charge_period_end="2026-11-25T11:00:00+00:00",
            source_region="us-central1",
            region_id="us-central1",
            service_name="Vertex AI",
            charge_category="Usage",
            pricing_category="Committed",
            commitment_discount_id="pt-order-1",
            commitment_discount_status="Used",
            workload_id="app-reconciled",
            list_cost_usd=110.0,
            contracted_cost_usd=100.0,
            effective_cost_usd=100.0,
            billed_cost_usd=95.0,
            ingested_at="2026-11-25T12:00:00+00:00",
        ),
        FocusBillingExportRow(
            billing_row_id="row-tax",
            billing_account_id="01ABCD-234567-89EFGH",
            charge_period_start="2026-11-25T10:00:00+00:00",
            charge_period_end="2026-11-25T11:00:00+00:00",
            source_region="us-central1",
            region_id="us-central1",
            service_name="Vertex AI",
            charge_category="Tax",
            workload_id="app-reconciled",
            effective_cost_usd=0.0,
            billed_cost_usd=8.50,
            ingested_at="2026-11-25T12:00:00+00:00",
        ),
        FocusBillingExportRow(
            billing_row_id="row-2",
            billing_account_id="01ABCD-234567-89EFGH",
            charge_period_start="2026-11-25T10:00:00+00:00",
            charge_period_end="2026-11-25T11:00:00+00:00",
            source_region="us-central1",
            region_id="us-central1",
            service_name="Vertex AI",
            charge_category="Usage",
            pricing_category="Standard",
            workload_id="app-drift",
            effective_cost_usd=100.0,
            billed_cost_usd=100.0,
            ingested_at="2026-11-25T12:00:00+00:00",
        ),
        FocusBillingExportRow(
            billing_row_id="row-unmapped",
            billing_account_id="01ABCD-234567-89EFGH",
            charge_period_start="2026-11-25T10:00:00+00:00",
            charge_period_end="2026-11-25T11:00:00+00:00",
            source_region="us-central1",
            region_id="us-central1",
            service_name="Vertex AI",
            charge_category="Usage",
            pricing_category="Committed",
            commitment_discount_id="pt-order-unused",
            commitment_discount_status="Unused",
            workload_id=None,
            effective_cost_usd=19.0,
            billed_cost_usd=19.0,
            ingested_at="2026-11-25T12:00:00+00:00",
        ),
        FocusBillingExportRow(
            billing_row_id="row-eu",
            billing_account_id="01ABCD-234567-89EFGH",
            charge_period_start="2026-11-25T10:00:00+00:00",
            charge_period_end="2026-11-25T11:00:00+00:00",
            source_region="europe-west1",
            region_id="europe-west1",
            service_name="Vertex AI",
            charge_category="Usage",
            workload_id="app-unpriced",
            effective_cost_usd=12.0,
            billed_cost_usd=12.0,
            ingested_at="2026-11-25T12:00:00+00:00",
        ),
    ]

    app_rows, reg_rows = reconcile_focus_billing(modeled, focus)
    by_app = {(r.source_region, r.apphub_application_id): r for r in app_rows}
    by_reg = {r.source_region: r for r in reg_rows}

    # Exactly +2.0% reconciles; tax is broken out separately without breaking reconciliation.
    rec = by_app[("us-central1", "app-reconciled")]
    assert rec.reconciliation_status == "RECONCILED"
    assert rec.effective_reconciliation_delta_pct == pytest.approx(2.0)
    assert rec.focus_tax_usd == pytest.approx(8.50)

    # +2.01% breaches the 2.0% threshold.
    assert by_app[("us-central1", "app-drift")].reconciliation_status == "DRIFT_ALERT"
    assert by_app[("us-central1", "app-no-billing")].reconciliation_status == "NO_BILLING_DATA"
    assert by_app[("us-central1", "app-no-billing")].effective_reconciliation_delta_pct is None

    # Unmapped workload_id=NULL row stays visible at app grain and rolls into region summary.
    unmapped = by_app[("us-central1", UNMAPPED_SUBSCRIPTION_APP_ID)]
    assert unmapped.is_unmapped_subscription is True
    assert unmapped.reconciliation_status == "UNMAPPED_SUBSCRIPTION_SPEND"
    assert unmapped.focus_unused_commitment_usd == pytest.approx(19.0)

    # us-central1 modeled total = 102 + 102.01 + 15 = 219.01 vs FOCUS effective = 100 + 100 + 19 = 219.00 (+0.0046%) -> RECONCILED.
    us_reg = by_reg["us-central1"]
    assert us_reg.unmapped_subscription_effective_usd == pytest.approx(19.0)
    assert us_reg.focus_unused_commitment_usd == pytest.approx(19.0)
    assert us_reg.focus_tax_usd == pytest.approx(8.50)
    assert us_reg.reconciliation_status == "RECONCILED"

    # Unpriced modeled spend stays fail-closed at both app and region grains.
    assert (
        by_app[("europe-west1", "app-unpriced")].reconciliation_status == "UNPRICED_MODELED_SPEND"
    )
    assert by_reg["europe-west1"].reconciliation_status == "UNPRICED_MODELED_SPEND"
    assert by_reg["europe-west1"].modeled_three_pool_usd is None

    # Non-UTC offset timestamps normalize to UTC billing_date matching BigQuery DATE(charge_period_start).
    tz_app, _ = reconcile_focus_billing(
        [
            ModeledDailySpendRow(
                source_region="us-central1",
                billing_date="2026-11-26",
                apphub_application_id="app-tz",
                modeled_pt_committed_usd=0.0,
                modeled_paygo_usd=10.0,
                modeled_list_equivalent_usd=10.0,
            )
        ],
        [
            FocusBillingExportRow(
                billing_row_id="row-tz",
                billing_account_id="01ABCD-234567-89EFGH",
                charge_period_start="2026-11-25T23:30:00-05:00",
                charge_period_end="2026-11-26T00:30:00-05:00",
                source_region="us-central1",
                region_id="us-central1",
                service_name="Vertex AI",
                charge_category="Usage",
                workload_id="app-tz",
                effective_cost_usd=10.0,
                billed_cost_usd=10.0,
                ingested_at="2026-11-26T05:00:00+00:00",
            )
        ],
    )
    assert len(tz_app) == 1
    assert tz_app[0].billing_date == "2026-11-26"
    assert tz_app[0].reconciliation_status == "RECONCILED"


@pytest.mark.sql_runner
def test_focus_billing_reconciliation_views_multiregion_and_sql_python_parity() -> None:
    """Two-region Hub views isolate identical app IDs, roll up unmapped rows, and match Python parity."""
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

        # Before loading FOCUS rows, all apps across both regions report NO_BILLING_DATA with isolation.
        empty_app_rows = {
            (str(r["source_region"]), str(r["apphub_application_id"])): r
            for r in hub.query("SELECT * FROM `agent_eval.v_focus_billing_reconciliation`").rows
        }
        empty_reg_rows = {
            str(r["source_region"]): r
            for r in hub.query("SELECT * FROM `agent_eval.v_focus_billing_region_summary`").rows
        }
        assert set(empty_reg_rows) == {"us-central1", "europe-west1"}
        assert empty_reg_rows["us-central1"]["reconciliation_status"] == "NO_BILLING_DATA"
        assert empty_reg_rows["europe-west1"]["reconciliation_status"] == "NO_BILLING_DATA"

        us_shared_modeled = float(
            str(empty_app_rows[("us-central1", "shared-global-app")]["modeled_three_pool_usd"])
        )
        us_partner_modeled = float(
            str(empty_app_rows[("us-central1", "shared-partner-app")]["modeled_three_pool_usd"])
        )
        us_idle_modeled = float(
            str(
                empty_app_rows[("us-central1", "platform-shared-reservation")][
                    "modeled_three_pool_usd"
                ]
            )
        )
        us_reg_modeled = float(str(empty_reg_rows["us-central1"]["modeled_three_pool_usd"]))
        eu_shared_modeled = float(
            str(empty_app_rows[("europe-west1", "shared-global-app")]["modeled_three_pool_usd"])
        )
        eu_partner_modeled = float(
            str(empty_app_rows[("europe-west1", "shared-partner-app")]["modeled_three_pool_usd"])
        )
        us_date = str(empty_reg_rows["us-central1"]["billing_date"])
        eu_date = str(empty_reg_rows["europe-west1"]["billing_date"])

        # Seed FOCUS rows:
        # - us-central1: split across mapped apps + unmapped PT subscription (including platform idle) + Tax so
        #   app-level flags UNMAPPED_SUBSCRIPTION_SPEND while region-level reconciles within 0.0%!
        # - europe-west1: 10% drift on both mapped apps -> DRIFT_ALERT at app and region grains!
        us_unmapped_pt = us_idle_modeled + us_shared_modeled * 0.3
        focus_seed = [
            FocusBillingExportRow(
                billing_row_id="us-mapped-shared",
                billing_account_id="01DEMO-000001-000001",
                sub_account_id="proj-us",
                charge_period_start=f"{us_date}T10:00:00+00:00",
                charge_period_end=f"{us_date}T11:00:00+00:00",
                source_region="us-central1",
                region_id="us-central1",
                service_name="Vertex AI",
                charge_category="Usage",
                pricing_category="Committed",
                commitment_discount_id="pt-us-1",
                commitment_discount_status="Used",
                workload_id="shared-global-app",
                list_cost_usd=us_shared_modeled * 0.8,
                contracted_cost_usd=us_shared_modeled * 0.7,
                effective_cost_usd=us_shared_modeled * 0.7,
                billed_cost_usd=us_shared_modeled * 0.7,
                ingested_at=f"{us_date}T12:00:00+00:00",
            ),
            FocusBillingExportRow(
                billing_row_id="us-mapped-partner",
                billing_account_id="01DEMO-000001-000001",
                sub_account_id="proj-us",
                charge_period_start=f"{us_date}T10:00:00+00:00",
                charge_period_end=f"{us_date}T11:00:00+00:00",
                source_region="us-central1",
                region_id="us-central1",
                service_name="Vertex AI",
                charge_category="Usage",
                pricing_category="Standard",
                workload_id="shared-partner-app",
                effective_cost_usd=us_partner_modeled,
                billed_cost_usd=us_partner_modeled,
                ingested_at=f"{us_date}T12:00:00+00:00",
            ),
            FocusBillingExportRow(
                billing_row_id="us-unmapped-pt",
                billing_account_id="01DEMO-000001-000001",
                sub_account_id="proj-us",
                charge_period_start=f"{us_date}T10:00:00+00:00",
                charge_period_end=f"{us_date}T11:00:00+00:00",
                source_region="us-central1",
                region_id="us-central1",
                service_name="Vertex AI",
                charge_category="Usage",
                pricing_category="Committed",
                commitment_discount_id="pt-us-1",
                commitment_discount_status="Unused",
                workload_id=None,
                effective_cost_usd=us_unmapped_pt,
                billed_cost_usd=us_unmapped_pt,
                ingested_at=f"{us_date}T12:00:00+00:00",
            ),
            FocusBillingExportRow(
                billing_row_id="us-tax",
                billing_account_id="01DEMO-000001-000001",
                sub_account_id="proj-us",
                charge_period_start=f"{us_date}T10:00:00+00:00",
                charge_period_end=f"{us_date}T11:00:00+00:00",
                source_region="us-central1",
                region_id="us-central1",
                service_name="Vertex AI",
                charge_category="Tax",
                workload_id="shared-global-app",
                effective_cost_usd=0.0,
                billed_cost_usd=2.25,
                ingested_at=f"{us_date}T12:00:00+00:00",
            ),
            FocusBillingExportRow(
                billing_row_id="eu-drift-shared",
                billing_account_id="01DEMO-000001-000001",
                sub_account_id="proj-eu",
                charge_period_start=f"{eu_date}T10:00:00+00:00",
                charge_period_end=f"{eu_date}T11:00:00+00:00",
                source_region="europe-west1",
                region_id="europe-west1",
                service_name="Vertex AI",
                charge_category="Usage",
                pricing_category="Standard",
                workload_id="shared-global-app",
                effective_cost_usd=eu_shared_modeled * 0.90,
                billed_cost_usd=eu_shared_modeled * 0.90,
                ingested_at=f"{eu_date}T12:00:00+00:00",
            ),
            FocusBillingExportRow(
                billing_row_id="eu-drift-partner",
                billing_account_id="01DEMO-000001-000001",
                sub_account_id="proj-eu",
                charge_period_start=f"{eu_date}T10:00:00+00:00",
                charge_period_end=f"{eu_date}T11:00:00+00:00",
                source_region="europe-west1",
                region_id="europe-west1",
                service_name="Vertex AI",
                charge_category="Usage",
                pricing_category="Standard",
                workload_id="shared-partner-app",
                effective_cost_usd=eu_partner_modeled * 0.90,
                billed_cost_usd=eu_partner_modeled * 0.90,
                ingested_at=f"{eu_date}T12:00:00+00:00",
            ),
        ]
        hub.load_rows(
            "agent_eval.cloud_billing_focus_export",
            [r.model_dump() for r in focus_seed],
            append=False,
        )

        sql_app = {
            (str(r["source_region"]), str(r["apphub_application_id"])): r
            for r in hub.query("SELECT * FROM `agent_eval.v_focus_billing_reconciliation`").rows
        }
        sql_reg = {
            str(r["source_region"]): r
            for r in hub.query("SELECT * FROM `agent_eval.v_focus_billing_region_summary`").rows
        }

        assert sql_app[("us-central1", UNMAPPED_SUBSCRIPTION_APP_ID)]["reconciliation_status"] == (
            "UNMAPPED_SUBSCRIPTION_SPEND"
        )
        assert bool(
            sql_app[("us-central1", UNMAPPED_SUBSCRIPTION_APP_ID)]["is_unmapped_subscription"]
        )
        assert (
            sql_app[("us-central1", "shared-partner-app")]["reconciliation_status"] == "RECONCILED"
        )
        assert sql_reg["us-central1"]["reconciliation_status"] == "RECONCILED"
        assert float(str(sql_reg["us-central1"]["focus_effective_cost_usd"])) == pytest.approx(
            us_reg_modeled
        )
        assert float(str(sql_reg["us-central1"]["focus_tax_usd"])) == pytest.approx(2.25)
        assert float(
            str(sql_reg["us-central1"]["unmapped_subscription_effective_usd"])
        ) == pytest.approx(us_unmapped_pt)
        assert (
            sql_app[("europe-west1", "shared-global-app")]["reconciliation_status"] == "DRIFT_ALERT"
        )
        assert sql_reg["europe-west1"]["reconciliation_status"] == "DRIFT_ALERT"

        # Verify 100% SQL-vs-Python parity on exact modeled inputs.
        py_modeled = [
            ModeledDailySpendRow(
                source_region=str(r["source_region"]),
                billing_date=str(r["billing_date"]),
                apphub_application_id=str(r["apphub_application_id"]),
                modeled_pt_committed_usd=float(str(r["modeled_pt_committed_usd"])),
                modeled_paygo_usd=float(str(r["modeled_paygo_usd"])),
                modeled_list_equivalent_usd=float(str(r["modeled_list_equivalent_usd"])),
            )
            for r in empty_app_rows.values()
        ]
        py_app_list, py_reg_list = reconcile_focus_billing(py_modeled, focus_seed)
        py_reg = {r.source_region: r for r in py_reg_list}
        for region in ("us-central1", "europe-west1"):
            assert sql_reg[region]["reconciliation_status"] == py_reg[region].reconciliation_status
            assert float(
                str(sql_reg[region]["effective_reconciliation_delta_pct"])
            ) == pytest.approx(py_reg[region].effective_reconciliation_delta_pct, abs=1e-6)
        assert len(py_app_list) == len(sql_app)


@pytest.mark.sql_runner
def test_focus_billing_reconciliation_fail_closed_on_unpriced_model() -> None:
    """Unpriced modeled PayGo spans must surface `UNPRICED_MODELED_SPEND` with NULL deltas in both views."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-unpriced-1",
            "sp-unpriced-1",
            app_id="unpriced-app",
            model_name="custom-unlisted-model-v9",
            input_tokens=2_000,
            output_tokens=200,
            base_time=base,
        ),
    ]
    with open_runner_for_spans(spans) as runner:
        runner.load_rows(
            "agent_eval.cloud_billing_focus_export",
            [
                FocusBillingExportRow(
                    billing_row_id="row-unp-1",
                    billing_account_id="01DEMO-000001-000001",
                    charge_period_start="2026-11-25T10:00:00+00:00",
                    charge_period_end="2026-11-25T11:00:00+00:00",
                    source_region="local",
                    region_id="us-central1",
                    service_name="Vertex AI",
                    charge_category="Usage",
                    workload_id="unpriced-app",
                    effective_cost_usd=5.0,
                    billed_cost_usd=5.0,
                    ingested_at="2026-11-25T12:00:00+00:00",
                ).model_dump()
            ],
            append=False,
        )
        app_row = runner.query(
            "SELECT * FROM `agent_eval.v_focus_billing_reconciliation` "
            "WHERE apphub_application_id = 'unpriced-app'"
        ).rows[0]
        reg_row = runner.query("SELECT * FROM `agent_eval.v_focus_billing_region_summary`").rows[0]
        assert app_row["reconciliation_status"] == "UNPRICED_MODELED_SPEND"
        assert app_row["modeled_three_pool_usd"] is None
        assert app_row["effective_reconciliation_delta_pct"] is None
        assert reg_row["reconciliation_status"] == "UNPRICED_MODELED_SPEND"
        assert reg_row["modeled_three_pool_usd"] is None


@pytest.mark.unit
def test_focus_sync_cli_renders_sql_and_supports_dry_run_and_apply(
    tmp_path: object, capsys: pytest.CaptureFixture[str]
) -> None:
    """`bq-eval focus-sync` wires `build_focus_billing_sync_sql` into CLI + --dry-run/--apply."""
    import json
    import subprocess
    from pathlib import Path

    from bq_eval.cli.app import build_parser, main
    from bq_eval.cli.focus_cmd import run_focus_sync_command

    assert isinstance(tmp_path, Path)
    sql_out = tmp_path / "focus_sync.sql"
    rc = main(
        [
            "focus-sync",
            "--billing-project-id",
            "finops-billing-01",
            "--billing-dataset-id",
            "gcp_billing_immutable",
            "--billing-table-id",
            "gcp_billing_export_focus_012345",
            "--hub-project-id",
            "eval-hub-prod",
            "--lookback-days",
            "7",
            "--tags-format",
            "json",
            "--all-services",
            "--sql-out",
            str(sql_out),
            "--format",
            "json",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "rendered"
    assert payload["lookback_days"] == 7
    assert payload["tags_format"] == "json"
    assert payload["service_names"] == []
    rendered_sql = sql_out.read_text(encoding="utf-8")
    assert "MERGE INTO `eval-hub-prod.agent_eval.cloud_billing_focus_export`" in rendered_sql
    assert "JSON_VALUE(src.Tags," in rendered_sql

    seen_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        seen_cmds.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    args = build_parser().parse_args(
        [
            "focus-sync",
            "--billing-project-id",
            "finops-billing-01",
            "--billing-dataset-id",
            "gcp_billing_immutable",
            "--billing-table-id",
            "gcp_billing_export_focus_012345",
            "--hub-project-id",
            "eval-hub-prod",
            "--dry-run",
            "--format",
            "json",
        ]
    )
    assert run_focus_sync_command(args, which_fn=lambda _: "/usr/bin/bq", run_cmd=_fake_run) == 0
    dry_payload = json.loads(capsys.readouterr().out)
    assert dry_payload["status"] == "dry_run_ok"
    assert "--dry_run" in seen_cmds[-1]


@pytest.mark.sql_runner
def test_s5_focus_billing_currency_guard_and_fx_conversion() -> None:
    """`S-5`: FOCUS sync SQL, Python reconciliation, and Terraform reject silent non-USD rows."""
    import sqlite3

    from bq_eval.runner.contract.spec import RunnerConfig
    from bq_eval.runner.engine.loader import OfflineSqlRunner
    from tests.conftest import REPO_ROOT

    with pytest.raises(ValueError, match="fx_rate_to_usd"):
        build_focus_billing_sync_sql(
            billing_project_id="finops-billing-01",
            billing_dataset_id="billing_ds",
            billing_table_id="focus_tbl",
            hub_project_id="eval-hub-prod",
            expected_billing_currency="EUR",
        )
    with pytest.raises(ValueError, match=r"None or 1\.0"):
        build_focus_billing_sync_sql(
            billing_project_id="finops-billing-01",
            billing_dataset_id="billing_ds",
            billing_table_id="focus_tbl",
            hub_project_id="eval-hub-prod",
            expected_billing_currency="USD",
            fx_rate_to_usd=1.2,
        )
    with pytest.raises(ValueError, match="non-USD billing_currency"):
        reconcile_focus_billing(
            [],
            [
                FocusBillingExportRow(
                    billing_row_id="eur-1",
                    billing_account_id="01ABCD-234567-89EFGH",
                    charge_period_start="2026-11-25T10:00:00+00:00",
                    charge_period_end="2026-11-25T11:00:00+00:00",
                    source_region="europe-west1",
                    service_name="Vertex AI",
                    billing_currency="EUR",
                    effective_cost_usd=100.0,
                    billed_cost_usd=100.0,
                    ingested_at="2026-11-25T12:00:00+00:00",
                )
            ],
        )

    tf_text = (REPO_ROOT / "terraform" / "main.tf").read_text(encoding="utf-8")
    assert "src.BillingCurrency" in tf_text
    assert "focus_billing_fx_rate_to_usd" in tf_text

    cfg = RunnerConfig(
        current_date_utc="2026-11-25", current_timestamp_utc="2026-11-25T12:00:00+00:00"
    )
    runner = OfflineSqlRunner(cfg)
    runner.execute_script(
        """
        CREATE TABLE `billing_ds.focus_tbl` (
          BillingAccountId STRING, SubAccountId STRING,
          ChargePeriodStart TIMESTAMP, ChargePeriodEnd TIMESTAMP, BillingPeriodStart TIMESTAMP,
          RegionId STRING, ServiceName STRING, SkuId STRING, SkuDescription STRING,
          ChargeCategory STRING, PricingCategory STRING,
          CommitmentDiscountId STRING, CommitmentDiscountStatus STRING,
          BillingCurrency STRING, ListCost FLOAT64, ContractedCost FLOAT64,
          EffectiveCost FLOAT64, BilledCost FLOAT64,
          ConsumedQuantity FLOAT64, ConsumedUnit STRING, Tags STRING
        );
        CREATE TABLE `agent_eval.cloud_billing_focus_export` (
          billing_row_id STRING, billing_account_id STRING, sub_account_id STRING,
          charge_period_start TIMESTAMP, charge_period_end TIMESTAMP, billing_period_start TIMESTAMP,
          source_region STRING, region_id STRING, service_name STRING, sku_id STRING,
          sku_description STRING, charge_category STRING, pricing_category STRING,
          commitment_discount_id STRING, commitment_discount_status STRING,
          workload_id STRING, cost_center STRING,
          list_cost_usd FLOAT64, contracted_cost_usd FLOAT64,
          effective_cost_usd FLOAT64, billed_cost_usd FLOAT64,
          consumed_quantity FLOAT64, consumed_unit STRING, tags_json STRING, ingested_at TIMESTAMP
        );
        """
    )
    runner.load_rows(
        "billing_ds.focus_tbl",
        [
            {
                "BillingAccountId": "01ABCD-234567-89EFGH",
                "SubAccountId": "sub-1",
                "ChargePeriodStart": "2026-11-25T10:00:00+00:00",
                "ChargePeriodEnd": "2026-11-25T11:00:00+00:00",
                "BillingPeriodStart": "2026-11-01T00:00:00+00:00",
                "RegionId": "europe-west1",
                "ServiceName": "Vertex AI",
                "SkuId": "sku-1",
                "SkuDescription": "Gemini",
                "ChargeCategory": "Usage",
                "PricingCategory": "Standard",
                "CommitmentDiscountId": None,
                "CommitmentDiscountStatus": None,
                "BillingCurrency": "EUR",
                "ListCost": 100.0,
                "ContractedCost": 100.0,
                "EffectiveCost": 100.0,
                "BilledCost": 100.0,
                "ConsumedQuantity": 1.0,
                "ConsumedUnit": "requests",
                "Tags": '{"apphub_application_id": "app-eur"}',
            }
        ],
        append=False,
    )
    usd_sql = (
        build_focus_billing_sync_sql(
            billing_project_id="finops-billing-01",
            billing_dataset_id="billing_ds",
            billing_table_id="focus_tbl",
            hub_project_id="eval-hub-prod",
            tags_format="json",
        )
        .replace("`finops-billing-01.", "`")
        .replace("`eval-hub-prod.", "`")
    )
    with pytest.raises(sqlite3.OperationalError):
        runner.execute_script(usd_sql)

    eur_sql = (
        build_focus_billing_sync_sql(
            billing_project_id="finops-billing-01",
            billing_dataset_id="billing_ds",
            billing_table_id="focus_tbl",
            hub_project_id="eval-hub-prod",
            tags_format="json",
            expected_billing_currency="EUR",
            fx_rate_to_usd=1.1,
        )
        .replace("`finops-billing-01.", "`")
        .replace("`eval-hub-prod.", "`")
    )
    runner.execute_script(eur_sql)
    out = runner.query(
        "SELECT effective_cost_usd, billed_cost_usd FROM `agent_eval.cloud_billing_focus_export`"
    ).rows
    assert len(out) == 1
    assert float(str(out[0]["effective_cost_usd"])) == pytest.approx(110.0)
    assert float(str(out[0]["billed_cost_usd"])) == pytest.approx(110.0)
