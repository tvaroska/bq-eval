"""Offline SQL and circuit-breaker tests for `enterprise` Silver profile (`M20-3`)."""

from __future__ import annotations

import pytest

from bq_eval.core.contract.enterprise import EnterpriseSilverConfig
from bq_eval.deploy.engine.enterprise_silver import (
    evaluate_enterprise_circuit_breaker,
    render_enterprise_append_cycle_sql,
    render_enterprise_incremental_mv_ddl,
    render_enterprise_search_index_ddl,
    render_enterprise_spans_settled_ddl,
)
from tests.conftest import parse_bigquery_sql


@pytest.mark.unit
def test_enterprise_silver_ddl_mv_and_search_index_gate() -> None:
    """`enterprise` DDL, Open Incremental MV, and >= 10 GB Search Index parse cleanly."""
    cfg = EnterpriseSilverConfig(project_id="eval-ent-prod")

    ddl = render_enterprise_spans_settled_ddl(cfg)
    assert "spans_settled" in ddl
    assert "spans_late_arrival_sidecar" in ddl
    assert "enterprise_watermarks" in ddl
    assert len(parse_bigquery_sql(ddl, "ent_ddl")) == 3

    mv_ddl = render_enterprise_incremental_mv_ddl(cfg)
    assert "CREATE MATERIALIZED VIEW IF NOT EXISTS" in mv_ddl
    assert "enable_refresh = true" in mv_ddl
    assert len(parse_bigquery_sql(mv_ddl, "ent_mv")) == 1

    assert render_enterprise_search_index_ddl(cfg, table_size_gb=9.9) == ""
    idx_ddl = render_enterprise_search_index_ddl(cfg, table_size_gb=10.0)
    assert "NO_OP_ANALYZER" in idx_ddl
    assert "CREATE SEARCH INDEX IF NOT EXISTS idx_spans_settled_trace" in idx_ddl


@pytest.mark.unit
def test_enterprise_append_cycle_appends_vs_watermark_fallback_and_circuit_breaker() -> None:
    """Append cycle supports `APPENDS()` + watermark fallback and fails closed on slot/bytes limits."""
    cfg = EnterpriseSilverConfig(
        project_id="eval-ent-prod",
        max_bytes_billed=1_000_000,
        max_slot_ms_per_cycle=50_000,
    )

    sql_appends = render_enterprise_append_cycle_sql(cfg, use_appends_tvf=True)
    assert (
        "APPENDS(TABLE `eval-ent-prod.silver_internal.spans_settled`, v_cycle_start, NULL)"
        in sql_appends
    )
    assert "MERGE INTO `eval-ent-prod.silver_internal.enterprise_watermarks`" in sql_appends
    assert "spans_late_arrival_sidecar" in sql_appends
    # `sqlglot` does not yet support BigQuery's `APPENDS(TABLE ...)` keyword argument; parse the 6 DDL/DML statements.
    appends_prefix = sql_appends.rsplit("SELECT * FROM APPENDS(", 1)[0]
    assert len(parse_bigquery_sql(appends_prefix, "ent_appends")) == 6

    sql_fallback = render_enterprise_append_cycle_sql(cfg, use_appends_tvf=False)
    assert "APPENDS(" not in sql_fallback
    assert "arrival_watermark_utc > v_last_wm" in sql_fallback
    assert len(parse_bigquery_sql(sql_fallback, "ent_fallback")) == 7

    ok = evaluate_enterprise_circuit_breaker(cfg, bytes_billed=500_000, total_slot_ms=10_000)
    assert ok.tripped is False

    tripped_bytes = evaluate_enterprise_circuit_breaker(
        cfg, bytes_billed=1_000_001, total_slot_ms=10_000
    )
    assert tripped_bytes.tripped is True
    assert "max_bytes_billed" in tripped_bytes.reason

    tripped_slots = evaluate_enterprise_circuit_breaker(
        cfg, bytes_billed=500_000, total_slot_ms=50_001
    )
    assert tripped_slots.tripped is True
    assert "max_slot_ms_per_cycle" in tripped_slots.reason
