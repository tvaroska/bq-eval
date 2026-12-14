"""Offline contract and SQL tests for `ADR-046` Multi-Cloud Modes 1-3 (`M20-2`)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.multicloud import (
    InCloudJudgeVerdict,
    RemoteFragmentWatermark,
    SpokeCatalogSpec,
)
from bq_eval.deploy.engine.bootstrap import _validate_backtick_identifiers
from bq_eval.deploy.engine.multicloud_port import (
    render_mode1_direct_external_sql,
    render_mode2_federated_open_sql,
    render_mode3_staged_hub_load_sql,
)
from tests.conftest import parse_bigquery_sql


@pytest.mark.unit
@pytest.mark.parametrize(
    "uri",
    [
        "gs://cold-proj-01/iceberg/metadata/v1.metadata.json",
        "s3://aws-agent-bucket-01/iceberg/metadata/v2.metadata.json",
        "abfss://lake@storageacct01.dfs.core.windows.net/iceberg/metadata/v2.metadata.json",
        "abfss://lake/iceberg/metadata/v2.metadata.json",
    ],
)
def test_deploy_settings_accepts_gcs_s3_and_abfss_iceberg_uris(uri: str) -> None:
    """`DeploySettings.shape3_iceberg_metadata_uri` accepts gs://, s3://, and abfss:// (`M20-2`)."""
    cfg = DeploySettings(shape3_format="ICEBERG", shape3_iceberg_metadata_uri=uri)
    assert cfg.effective_shape3_iceberg_uri == uri


@pytest.mark.unit
def test_deploy_settings_and_bootstrap_allow_declared_four_part_lakehouse_tables() -> None:
    """Declared 4-part `Project.Catalog.Namespace.Table` identifiers pass DeploySettings and bootstrap."""
    four_part = "aws-hub-proj.glue_catalog.agent_ns.traces_open"
    cfg = DeploySettings(
        multicloud_mode="mode_2_federated_open",
        lakehouse_catalog_tables=(four_part,),
    )
    assert cfg.lakehouse_catalog_tables == (four_part,)
    errs = _validate_backtick_identifiers(
        "mode2_query",
        f"SELECT trace_id FROM `{four_part}` WHERE 1 = 1;",  # noqa: S608
        allowed_four_part=frozenset({four_part.lower()}),
    )
    assert errs == []
    bad_errs = _validate_backtick_identifiers(
        "undeclared",
        "SELECT trace_id FROM `other-proj.cat.ns.tbl`;",
        allowed_four_part=frozenset({four_part.lower()}),
    )
    assert len(bad_errs) == 1


@pytest.mark.unit
def test_multicloud_modes_1_2_3_sql_parse_and_contracts() -> None:
    """Modes 1-3 SQL builders emit valid BigQuery GoogleSQL and enforce `ADR-046` invariants."""
    m1_spec = SpokeCatalogSpec(
        spoke_id="aws-useast-1",
        cloud_provider="aws",
        mode="mode_1_direct",
        hub_project_id="eval-hub-us-east4",
        hub_location="us-east4",
        connection_id="us-east4.aws_cci_conn",
        four_part_table="eval-hub-us-east4.glue_cat.bronze.otel_spans",
    )
    m1_sql = render_mode1_direct_external_sql(m1_spec)
    assert "unit_entitlements" in m1_sql
    assert "`eval-hub-us-east4.glue_cat.bronze.otel_spans`" in m1_sql
    assert len(parse_bigquery_sql(m1_sql, "m20_mode1")) == 1

    m2_spec = SpokeCatalogSpec(
        spoke_id="aws-open-1",
        cloud_provider="aws",
        mode="mode_2_federated_open",
        hub_project_id="eval-hub-us-east4",
        hub_location="us-east4",
        connection_id="us-east4.aws_cci_conn",
        iceberg_metadata_uri="s3://aws-open-bucket/iceberg/metadata/v1.metadata.json",
        refresh_interval_seconds=300,
    )
    m2_sql = render_mode2_federated_open_sql(m2_spec)
    assert "CREATE OR REPLACE EXTERNAL TABLE" in m2_sql
    assert "s3://aws-open-bucket/iceberg/metadata/v1.metadata.json" in m2_sql
    assert "v_s3_iceberg_proxy_requests" in m2_sql
    assert len(parse_bigquery_sql(m2_sql, "m20_mode2")) >= 2

    m3_spec = SpokeCatalogSpec(
        spoke_id="azure-eu-1",
        cloud_provider="azure",
        mode="mode_3_staged_hub",
        hub_project_id="eval-hub-eu",
        hub_location="EU",
        connection_id="eu.sts_conn",
        staging_gcs_uri="gs://hub-eu-staging/azure-eu-1/*.parquet",
    )
    m3_sql = render_mode3_staged_hub_load_sql(m3_spec, batch_id="batch-20261214-01")
    assert "LOAD DATA OVERWRITE" in m3_sql
    assert "remote_fragment_pending" in m3_sql
    assert len(parse_bigquery_sql(m3_sql, "m20_mode3")) == 2


@pytest.mark.unit
def test_in_cloud_judge_and_remote_fragment_watermark_contracts() -> None:
    """In-cloud judge requires ZDR + temp=0.0; skew watermark flags in-flight fragments."""
    now = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
    verdict = InCloudJudgeVerdict(
        trace_id="tr-aws-1",
        rubric_id="correctness_v1",
        judge_cloud="aws",
        judge_model_snapshot_id="anthropic.claude-sonnet-4-5-20250929-v1:0",
        ordinal_score=4,
        zdr_allowed=True,
        temperature=0.0,
        seed=42,
        verdict_ts_utc=now,
    )
    assert verdict.judge_cloud == "aws"

    with pytest.raises(ValueError, match="zdr_allowed"):
        InCloudJudgeVerdict(
            trace_id="tr-aws-2",
            rubric_id="correctness_v1",
            judge_cloud="azure",
            judge_model_snapshot_id="gpt-4o-2024-11-20",
            ordinal_score=3,
            zdr_allowed=False,
            verdict_ts_utc=now,
        )

    wm = RemoteFragmentWatermark(
        spoke_id="aws-open-1",
        transfer_watermark_utc=now - timedelta(minutes=10),
        catalog_snapshot_utc=now - timedelta(minutes=12),
        refresh_interval_seconds=300,
    )
    assert wm.is_remote_fragment_pending(now - timedelta(minutes=5)) is True
    assert wm.is_remote_fragment_pending(now - timedelta(minutes=30)) is False
