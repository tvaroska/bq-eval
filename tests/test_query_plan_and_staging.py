"""Silver query-plan scan budgets, Gold OOM/dedup/Shape-3 guards & Split-SA staging tests."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime

import pytest
import sqlglot
from sqlglot import exp

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import FinOpsTrafficType, OTelGenAISpanRecord
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.engine.sql_render import render_sql
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from bq_eval.deploy.engine.silver_deploy import (
    SILVER_SQL_ORDER,
    build_gold_view_authorizations,
    build_silver_routine_authorizations,
)
from bq_eval.runner.contract.spec import OFFLINE_DEPLOY_SETTINGS, RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner
from tests.conftest import REPO_ROOT, SQL_DIR, make_span, open_runner_for_spans, seed_sme_confusion

SILVER_DIR = SQL_DIR / "silver"
GOLD_DIR = SQL_DIR / "gold"


def _extract_short_name(raw: str) -> tuple[str, str]:
    """Return `(dataset, object_name)` lowercased from backticked or dotted SQL identifiers."""
    parts = [p.strip("`").lower() for p in raw.strip().split(".") if p.strip("`")]
    if len(parts) >= 2:
        return parts[-2], parts[-1]
    return "", parts[-1] if parts else ""


def _load_silver_tvf_asts() -> dict[str, exp.Expr]:
    tvfs: dict[str, exp.Expr] = {}
    for rel in SILVER_SQL_ORDER:
        if rel == "silver/shape3.sql":
            continue
        rendered = render_sql((SQL_DIR / rel).read_text(encoding="utf-8"), OFFLINE_DEPLOY_SETTINGS)
        for stmt in sqlglot.parse(rendered, read="bigquery"):
            if not isinstance(stmt, exp.Create) or stmt.expression is None:
                continue
            if not isinstance(stmt.this, exp.UserDefinedFunction):
                continue
            if stmt.args.get("returns") is not None:
                continue
            if not isinstance(stmt.this.this, exp.Table):
                continue
            _, tvf_name = _extract_short_name(stmt.this.this.sql("bigquery"))
            if tvf_name:
                tvfs[tvf_name] = stmt.expression
    return tvfs


def _iter_child_exprs(node: exp.Expr, *, skip_with: bool = False) -> list[exp.Expr]:
    out: list[exp.Expr] = []
    for key, val in node.args.items():
        if skip_with and key == "with_":
            continue
        items = val if isinstance(val, list) else [val]
        out.extend(item for item in items if isinstance(item, exp.Expr))
    return out


def _count_obs_spans_scans(
    node: exp.Expr,
    tvf_bodies: Mapping[str, exp.Expr],
    cte_costs: Mapping[str, int] | None = None,
) -> int:
    """Recursively count `obs_traces._AllSpans` scans using BigQuery's CTE-inlining semantics."""
    scope = dict(cte_costs or {})
    if isinstance(node, exp.Subquery) and node.this is not None:
        return _count_obs_spans_scans(node.this, tvf_bodies, scope)

    with_clause = node.args.get("with_")
    if isinstance(with_clause, exp.With):
        for cte in with_clause.expressions:
            alias = cte.alias.lower()
            if alias and cte.this is not None:
                scope[alias] = _count_obs_spans_scans(cte.this, tvf_bodies, scope)

    if isinstance(node, exp.Union):
        arms = [arm for arm in (node.this, node.expression) if arm is not None]
        return sum(_count_obs_spans_scans(arm, tvf_bodies, scope) for arm in arms)

    return sum(
        _walk_non_with_expr(child, tvf_bodies, scope)
        for child in _iter_child_exprs(node, skip_with=True)
    )


def _count_table_node_scans(
    node: exp.Table,
    tvf_bodies: Mapping[str, exp.Expr],
    scope: Mapping[str, int],
) -> int:
    if isinstance(node.this, exp.Anonymous):
        _, fn_name = _extract_short_name(node.this.name)
        return (
            _count_obs_spans_scans(tvf_bodies[fn_name], tvf_bodies) if fn_name in tvf_bodies else 0
        )
    db_l = node.db.lower().strip("`")
    raw_name = node.name
    if not db_l and "." in raw_name:
        db_l, name_l = _extract_short_name(raw_name)
    else:
        name_l = raw_name.lower().strip("`")
    if not db_l and name_l in scope:
        return scope[name_l]
    return 1 if (db_l == "obs_traces" and name_l == "_allspans") else 0


def _walk_non_with_expr(
    node: exp.Expr,
    tvf_bodies: Mapping[str, exp.Expr],
    scope: Mapping[str, int],
) -> int:
    if isinstance(node, (exp.Select, exp.Union)):
        return _count_obs_spans_scans(node, tvf_bodies, scope)
    if isinstance(node, exp.Table):
        return _count_table_node_scans(node, tvf_bodies, scope)
    if isinstance(node, exp.Anonymous):
        _, fn_name = _extract_short_name(node.name)
        if fn_name in tvf_bodies:
            return _count_obs_spans_scans(tvf_bodies[fn_name], tvf_bodies)
    return sum(_walk_non_with_expr(child, tvf_bodies, scope) for child in _iter_child_exprs(node))


@pytest.mark.sql_runner
def test_silver_base_scan_budget_under_ten() -> None:
    """Every Silver TVF executes strictly `< 10` `_AllSpans` scans even under BigQuery CTE inlining."""
    tvf_bodies = _load_silver_tvf_asts()
    counts = {name: _count_obs_spans_scans(body, tvf_bodies) for name, body in tvf_bodies.items()}

    assert counts["spans"] == 1
    assert counts["model_calls"] == 1
    assert counts["tool_calls_base"] == 2
    assert counts["tool_calls_open"] == 2
    assert counts["tool_calls"] == 3
    assert counts["outcome_links"] == 0
    assert counts["events_landed"] == 1
    assert counts["events_base"] <= 3
    assert counts["events_open"] <= 3
    assert counts["events"] <= 3
    assert counts["trace_aux_agg"] == 1
    assert counts["traces_base"] == 4
    assert counts["traces_open"] == 4
    assert counts["traces"] == 4
    assert counts["trace_payloads"] <= 8
    assert counts["outcomes_base"] <= 4
    assert counts["outcomes_open"] <= 4
    assert counts["outcomes"] <= 4
    assert all(c < 10 for c in counts.values()), f"Silver TVF scan budget exceeded: {counts}"


@pytest.mark.sql_runner
def test_gold_oom_pricing_dedup_clustering_and_shape3_options() -> None:
    """Verify OOM fix, deduplicated pricing/events joins, workflow clustering, Shape-3 options & Gold TVFs."""
    summary_sql = (GOLD_DIR / "regional" / "outcome_adapters.sql").read_text(encoding="utf-8")
    assert not re.search(r"STRING_AGG\([^)]*\)\s*OVER\s*\(\s*\)", summary_sql, re.IGNORECASE)

    cost_sql = (GOLD_DIR / "regional" / "cost_views.sql").read_text(encoding="utf-8")
    gcc_body = cost_sql.split("CREATE OR REPLACE VIEW `agent_eval.v_regional_bq_query_jobs`")[0]
    assert gcc_body.count("v_default_model_pricing") == 1

    chain_sql = "".join(
        (GOLD_DIR / "regional" / name).read_text(encoding="utf-8")
        for name in ("eval_gates.sql", "tail_classes.sql", "trace_cost.sql")
    )
    tse_body = chain_sql.split(
        "CREATE OR REPLACE TABLE FUNCTION `agent_eval.gold_trace_rule_gate`"
    )[1].split("CREATE OR REPLACE VIEW `agent_eval.v_trace_sql_evaluation`")[0]
    for read_once in (
        "${SILVER_RESTRICTED_DATASET}.events`(",
        "${SILVER_RESTRICTED_DATASET}.traces`(",
        "${SILVER_RESTRICTED_DATASET}.tool_calls`(",
        "FROM `agent_eval.gold_call_costs`(",
        "FROM `agent_eval.gold_trace_rule_gate`(",
        "FROM `agent_eval.gold_trace_tail_classes`(",
    ):
        assert tse_body.count(read_once) == 1, read_once
    assert "CREATE OR REPLACE VIEW `agent_eval.v_outcomes`" not in chain_sql
    cpvo_sql = (GOLD_DIR / "regional" / "cpvo_views.sql").read_text(encoding="utf-8")
    v_outcomes_body = cpvo_sql.split("CREATE OR REPLACE VIEW `agent_eval.v_outcomes`")[1].split(
        "CREATE OR REPLACE VIEW `agent_eval.v_skill_lineage_roi`"
    )[0]
    assert "agent_eval.v_live_outcome_rollup" in v_outcomes_body
    rollup_sql = "\n".join(
        line
        for line in (GOLD_DIR / "shared" / "outcome_rollup.sql")
        .read_text(encoding="utf-8")
        .splitlines()
        if not line.lstrip().startswith("--")
    )
    assert rollup_sql.count("${OUTCOME_TRACES_RELATION}") == 1
    status_tpl_sql, summary_tpl_sql = (
        "\n".join(
            line
            for line in (GOLD_DIR / "shared" / name).read_text(encoding="utf-8").splitlines()
            if not line.lstrip().startswith("--")
        )
        for name in ("calibration_status.sql", "calibrated_summary.sql")
    )
    assert status_tpl_sql.count("${SUMMARY_TRACES_RELATION}") == 1
    assert summary_tpl_sql.count("${SUMMARY_TRACES_RELATION}") == 0
    assert summary_tpl_sql.count("${SUMMARY_CALIBRATION_STATUS_RELATION}") == 1

    wf_sql = (SILVER_DIR / "workflow_events.sql").read_text(encoding="utf-8")
    assert wf_sql.count("CLUSTER BY event_type, outcome_id, trace_id, action_id;") == 3

    parq_report, parq_stmts = validate_bootstrap_offline(
        DeploySettings(
            mode="silver",
            project_id="cold-proj-01",
            shape3_format="PARQUET",
        )
    )
    assert parq_report.passed, parq_report.errors
    s3_parq = next(stmt for label, stmt in parq_stmts if label == "silver/shape3.sql#1")
    assert "format = 'PARQUET'" in s3_parq
    assert "metadata_cache_mode = 'MANUAL'" in s3_parq
    assert "max_staleness = INTERVAL 30 MINUTE" in s3_parq

    ice_report, ice_stmts = validate_bootstrap_offline(
        DeploySettings(
            mode="silver",
            project_id="cold-proj-01",
            shape3_format="ICEBERG",
        )
    )
    assert ice_report.passed, ice_report.errors
    s3_ice = next(stmt for label, stmt in ice_stmts if label == "silver/shape3.sql#1")
    assert "format = 'ICEBERG'" in s3_ice
    assert "hive_partition_uri_prefix" not in s3_ice

    # Parameterized Gold TVFs match thin CURRENT_TIMESTAMP() wrapper views in OfflineSqlRunner.
    base = datetime(2026, 11, 22, 12, 0, 0, tzinfo=UTC)
    spans = [make_span("tr-gold-tvf-1", "sp-gold-tvf-1", app_id="tvf-test-app", base_time=base)]
    with open_runner_for_spans(spans) as runner:
        wf_view = runner.query(
            "SELECT trace_id, span_id, span_cost_usd FROM `agent_eval.v_trace_waterfall`"
        )
        wf_tvf = runner.query(
            "SELECT trace_id, span_id, span_cost_usd FROM `agent_eval.gold_trace_waterfall`("
            "TIMESTAMP '2026-11-01 00:00:00 UTC', TIMESTAMP '2026-12-01 00:00:00 UTC')"
        )
        assert wf_view.rows == wf_tvf.rows and len(wf_tvf.rows) >= 1

        ev_view = runner.query(
            "SELECT trace_id, apphub_application_id, rule0_pass FROM `agent_eval.v_trace_sql_evaluation`"
        )
        ev_tvf = runner.query(
            "SELECT trace_id, apphub_application_id, rule0_pass FROM `agent_eval.gold_trace_sql_evaluation`("
            "TIMESTAMP '2026-11-01 00:00:00 UTC', TIMESTAMP '2026-12-01 00:00:00 UTC')"
        )
        assert ev_view.rows == ev_tvf.rows and len(ev_tvf.rows) == 1


def _staged_tenant_isolation_rows() -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    staged_traces: list[dict[str, object]] = [
        {
            "trace_id": "tr-acme-1",
            "apphub_application_id": "wealth-advisor-uc9",
            "business_unit": "wealth",
            "tenant_id": "tenant-acme-01",
            "effective_risk_tier": "RL-2",
            "risk_tier": "RL-2",
            "outcome_id": "out-acme-1",
            "outcome_owner": "wealth-advisor-uc9",
            "conversation_id": "conv-a1",
            "previous_interaction_id": None,
            "trace_start_time": "2026-11-25T10:00:00+00:00",
            "trace_end_time": "2026-11-25T10:00:02+00:00",
            "trace_latency_ms": 2000.0,
            "span_count": 3,
            "model_call_count": 1,
            "tool_call_count": 1,
            "tool_error_count": 0,
            "http_429_count": 0,
            "content_missing_call_count": 0,
            "platform_guardrail_blocks": 0,
            "rule0_pass": True,
            "is_loop_or_error_tail": False,
            "is_healthy_slow_tail": False,
            "primary_traffic_type": "production_inference",
            "weighted_burndown_tokens": 100.0,
            "production_inference_usd": 0.10,
            "conflict_escalation_usd": 0.0,
            "agent_gym_eval_usd": 0.0,
            "span_autorater_judge_usd": 0.0,
            "optimize_usd": 0.0,
            "unclassified_usd": 0.0,
            "unpriced_spans": 0,
            "trace_span_cost_usd": 0.10,
            "cache_hit_ratio": 0.5,
            "has_trace_payload": True,
            "empty_prior_history": True,
            "payload_read_incomplete": False,
            "prior_turn_matched": True,
            "staged_at": "2026-11-25T10:05:00+00:00",
        },
        {
            "trace_id": "tr-other-99",
            "apphub_application_id": "wealth-advisor-uc9",
            "business_unit": "wealth",
            "tenant_id": "tenant-other-99",
            "effective_risk_tier": "RL-2",
            "risk_tier": "RL-2",
            "outcome_id": "out-other-99",
            "outcome_owner": "wealth-advisor-uc9",
            "conversation_id": "conv-o99",
            "previous_interaction_id": None,
            "trace_start_time": "2026-11-25T10:01:00+00:00",
            "trace_end_time": "2026-11-25T10:01:05+00:00",
            "trace_latency_ms": 5000.0,
            "span_count": 3,
            "model_call_count": 1,
            "tool_call_count": 1,
            "tool_error_count": 1,
            "http_429_count": 0,
            "content_missing_call_count": 0,
            "platform_guardrail_blocks": 0,
            "rule0_pass": False,
            "is_loop_or_error_tail": True,
            "is_healthy_slow_tail": False,
            "primary_traffic_type": "production_inference",
            "weighted_burndown_tokens": 900.0,
            "production_inference_usd": 9.90,
            "conflict_escalation_usd": 0.0,
            "agent_gym_eval_usd": 0.0,
            "span_autorater_judge_usd": 0.0,
            "optimize_usd": 0.0,
            "unclassified_usd": 0.0,
            "unpriced_spans": 0,
            "trace_span_cost_usd": 9.90,
            "cache_hit_ratio": 0.0,
            "has_trace_payload": True,
            "empty_prior_history": True,
            "payload_read_incomplete": False,
            "prior_turn_matched": True,
            "staged_at": "2026-11-25T10:05:00+00:00",
        },
    ]
    staged_outcomes: list[dict[str, object]] = [
        {
            "outcome_id": "out-acme-1",
            "apphub_application_id": "wealth-advisor-uc9",
            "business_unit": "wealth",
            "tenant_id": "tenant-acme-01",
            "outcome_status": "succeeded",
            "is_verified": True,
            "activity_time": "2026-11-25T10:00:02+00:00",
            "unpriced_spans": 0,
            "ai_cost_usd": 0.10,
            "infra_cost_usd": 0.0,
            "staged_at": "2026-11-25T10:05:00+00:00",
        },
        {
            "outcome_id": "out-other-99",
            "apphub_application_id": "wealth-advisor-uc9",
            "business_unit": "wealth",
            "tenant_id": "tenant-other-99",
            "outcome_status": "succeeded",
            "is_verified": True,
            "activity_time": "2026-11-25T10:01:05+00:00",
            "unpriced_spans": 0,
            "ai_cost_usd": 9.90,
            "infra_cost_usd": 0.0,
            "staged_at": "2026-11-25T10:05:00+00:00",
        },
    ]
    return staged_traces, staged_outcomes


@pytest.mark.sql_runner
def test_split_sa_gold_staging_zero_json_and_uc4_tenant_isolation() -> None:
    """Open staged tables carry zero JSON columns; restricted 2-hop staging prevents UC4 cross-tenant leaks."""
    open_sql = (GOLD_DIR / "regional" / "staging_open_sources.sql").read_text(encoding="utf-8")
    for table_name in ("gold_staged_open_waterfall", "gold_staged_open_kpi"):
        m = re.search(
            rf"CREATE TABLE IF NOT EXISTS `agent_eval\.{table_name}`\s*\((.*?)\)\s*PARTITION BY",
            open_sql,
            re.DOTALL,
        )
        assert m is not None, f"Missing staged open table {table_name}"
        assert not re.search(r"\bJSON\b", m.group(1)), f"{table_name} must stay zero-JSON"

    routine_auth = build_silver_routine_authorizations(
        DeploySettings(project_id="proj-x"),
        gold_dataset_id="agent_eval",
    )
    # Zero Gold routines may ever be authorized on `silver_internal`; `requests` reads platform logs, not shared `obs_logs`.
    silver_int_entries = routine_auth.get("silver_internal", ())
    assert not any(ds == "agent_eval" for _, ds, _ in silver_int_entries)
    assert ("proj-x", "silver_open", "requests") in silver_int_entries
    assert ("proj-x", "silver_open", "requests") not in routine_auth.get("obs_logs", ())

    view_auth = build_gold_view_authorizations(DeploySettings(project_id="proj-x"))
    assert {tbl for _, _, tbl in view_auth["silver_internal"]} == {
        "v_staged_trace_eval",
        "v_staged_outcomes",
        "v_staged_outcome_traces",
    }
    assert {tbl for _, _, tbl in view_auth["agent_eval_internal"]} == {
        "v_staged_trace_eval",
        "v_staged_outcomes",
        "v_staged_outcome_traces",
        "v_eval_verdicts_text_free",
        "v_gold_worm_snapshot_candidates",
    }

    staged_traces, staged_outcomes = _staged_tenant_isolation_rows()

    with open_silver_gold_runner(
        RunnerConfig(
            default_dataset="agent_eval",
            session_user="analyst-tenant-a@example.invalid",
        )
    ) as runner:
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {
                    "principal_email": "analyst-tenant-a@example.invalid",
                    "business_unit": "wealth",
                    "tenant_id": "tenant-acme-01",
                }
            ],
            append=True,
        )
        runner.load_rows("agent_eval_internal.gold_staged_trace_eval", staged_traces, append=True)
        runner.load_rows("agent_eval_internal.gold_staged_outcomes", staged_outcomes, append=True)
        runner.load_rows(
            "agent_eval.gold_staged_open_kpi",
            [
                {
                    "usage_hour": "2026-11-25T10:00:00+00:00",
                    "timestamp": "2026-11-25T10:00:00Z",
                    "apphub_application_id": "wealth-advisor-uc9",
                    "tenant": "wealth-advisor-uc9",
                    "model_name": "gemini-3.8-flash",
                    "model": "gemini-3.8-flash",
                    "finops_traffic_type": "production_inference",
                    "serving_traffic_type": "STANDARD",
                    "distinct_traces": 2,
                    "span_count": 2,
                    "ok_span_count": 2,
                    "error_span_count": 0,
                    "http_429_count": 0,
                    "spillover_span_count": 2,
                    "input_tokens": 1000,
                    "cached_input_tokens": 0,
                    "cached_tokens": 0,
                    "cache_write_5m_tokens": 0,
                    "cache_write_1h_tokens": 0,
                    "uncached_input_tokens": 1000,
                    "output_tokens": 200,
                    "thinking_tokens": 0,
                    "thoughts_tokens": 0,
                    "long_context_cliff_spans": 0,
                    "weighted_burndown_tokens": 1800.0,
                    "precomputed_weighted_burndown_tokens": 1800.0,
                    "total_cost_usd": 10.0,
                    "staged_at": "2026-11-25T10:05:00+00:00",
                }
            ],
            append=True,
        )

        # Tenant-scoped analyst sees ONLY tenant-acme-01 traces, spend, and outcomes (0 UC4 leakage).
        tr_rows = runner.query("SELECT trace_id, tenant_id FROM `agent_eval.v_staged_trace_eval`")
        assert tr_rows.rows == ({"trace_id": "tr-acme-1", "tenant_id": "tenant-acme-01"},)

        summary = runner.query(
            "SELECT total_traces, production_inference_usd, outcome_verified_count, outcome_cost_per_verified_ai_usd "
            "FROM `agent_eval.v_staged_agent_eval_and_finops_summary`"
        ).rows
        assert len(summary) == 1
        assert summary[0]["total_traces"] == 1
        assert float(str(summary[0]["production_inference_usd"])) == pytest.approx(0.10, abs=1e-9)
        assert summary[0]["outcome_verified_count"] == 1
        assert float(str(summary[0]["outcome_cost_per_verified_ai_usd"])) == pytest.approx(
            0.10, abs=1e-9
        )

        # Open staged KPI remains readable regardless of restricted tenant scope.
        kpi = runner.query("SELECT * FROM `agent_eval.v_staged_capacity_hourly_burndown_export`")
        assert len(kpi.rows) == 1

    # Unentitled caller sees 0 rows in restricted staged views.
    with open_silver_gold_runner(
        RunnerConfig(
            default_dataset="agent_eval",
            session_user="nobody@example.invalid",
        )
    ) as denied_runner:
        denied_runner.load_rows(
            "agent_eval_internal.gold_staged_trace_eval", staged_traces, append=True
        )
        denied_runner.load_rows(
            "agent_eval_internal.gold_staged_outcomes", staged_outcomes, append=True
        )
        assert denied_runner.query("SELECT * FROM `agent_eval.v_staged_trace_eval`").rows == ()
        assert (
            denied_runner.query(
                "SELECT * FROM `agent_eval.v_staged_agent_eval_and_finops_summary`"
            ).rows
            == ()
        )


@pytest.mark.unit
def test_repo_root_reference_keeps_summary_under_cap() -> None:
    """Guard `sql/gold/regional/outcome_adapters.sql` and `eval_gates.sql` stay compact."""
    assert (
        REPO_ROOT / "sql" / "gold" / "regional" / "outcome_adapters.sql"
    ).stat().st_size <= 35_000
    assert (REPO_ROOT / "sql" / "gold" / "regional" / "eval_gates.sql").stat().st_size <= 35_000


_STAGED_TRACE_COPY_COLS = (
    "trace_id",
    "apphub_application_id",
    "business_unit",
    "effective_risk_tier",
    "risk_tier",
    "outcome_id",
    "outcome_owner",
    "conversation_id",
    "previous_interaction_id",
    "trace_start_time",
    "trace_end_time",
    "trace_latency_ms",
    "span_count",
    "model_call_count",
    "tool_call_count",
    "repeated_tool_call_count",
    "tool_error_count",
    "http_429_count",
    "content_missing_call_count",
    "platform_guardrail_blocks",
    "rule0_pass",
    "is_loop_or_error_tail",
    "is_healthy_slow_tail",
    "primary_traffic_type",
    "weighted_burndown_tokens",
    "production_inference_usd",
    "conflict_escalation_usd",
    "agent_gym_eval_usd",
    "span_autorater_judge_usd",
    "optimize_usd",
    "unclassified_usd",
    "unpriced_spans",
    "trace_span_cost_usd",
    "sampling_mode",
    "sampling_probability",
    "scaled_trace_weight",
    "cache_hit_ratio",
    "context_layer_sha256",
)


def _staged_rows_from_live_eval(live_te: object) -> list[dict[str, object]]:
    return [
        {
            **{k: r[k] for k in _STAGED_TRACE_COPY_COLS},
            "tenant_id": "tenant-a",
            "has_trace_payload": False,
            "empty_prior_history": True,
            "payload_read_incomplete": False,
            "prior_turn_matched": True,
            "staged_at": "2026-11-25T10:06:00+00:00",
        }
        for r in live_te  # type: ignore[attr-defined]
    ]


def _staged_matches_live_spans(base: datetime) -> list[OTelGenAISpanRecord]:
    return [
        *[
            make_span(
                f"tr-st-prod-{i:02d}",
                f"sp-st-prod-{i:02d}",
                app_id="staged-parity-app",
                offset_s=i,
                base_time=base,
            )
            for i in range(20)
        ],
        *[
            make_span(
                f"tr-st-eval-{i:02d}",
                f"sp-st-eval-{i:02d}",
                app_id="staged-parity-app",
                finops_traffic_type=FinOpsTrafficType.AGENT_GYM_EVAL,
                offset_s=30 + i,
                base_time=base,
            )
            for i in range(20)
        ],
        *[
            make_span(
                f"tr-st-err-{i:02d}",
                f"sp-st-err-{i:02d}",
                app_id="staged-parity-app",
                status_code="ERROR",
                rule0_pass=False,
                offset_s=60 + i,
                base_time=base,
            )
            for i in range(20)
        ],
    ]


@pytest.mark.sql_runner
def test_staged_matches_live() -> None:
    """`v_staged_agent_eval_and_finops_summary` matches live `v_agent_eval_and_finops_summary` & isolates multi-tenant outcomes."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    with open_runner_for_spans(_staged_matches_live_spans(base)) as runner:
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {
                    "principal_email": "runner@example.invalid",
                    "business_unit": "operations",
                    "tenant_id": "*",
                }
            ],
            append=True,
        )
        eval_rows = [
            {
                "eval_id": f"ev-sp-{tid}",
                "eval_run_id": "run-sp",
                "trace_id": tid,
                "apphub_application_id": "staged-parity-app",
                "rubric_id": "groundedness_4pt_v1",
                "rubric_version": "1.0",
                "judge_model": "gemini-3.8-flash",
                "judge_model_snapshot_id": "gemini-3.8-flash-001",
                "judge_prompt_sha256": "test-prompt-sha256-v1",
                "seed": 42,
                "sampling_stratum": "CANARY_5PCT",
                "rule0_pass": True,
                "ordinal_score": 4 if passed else 1,
                "binary_pass": passed,
                "judge_status": "SCORED",
                "judge_input_tokens": 500,
                "judge_output_tokens": 50,
                "judge_thinking_tokens": 0,
                "evaluated_at": "2026-11-25T10:05:00+00:00",
            }
            for tid, passed in [
                *((f"tr-st-prod-{i:02d}", i < 13) for i in range(20)),
                *((f"tr-st-eval-{i:02d}", False) for i in range(20)),
                *((f"tr-st-err-{i:02d}", False) for i in range(20)),
            ]
        ]
        runner.load_rows("agent_eval_internal.eval_results", eval_rows, append=True)
        seed_sme_confusion(
            runner,
            "staged-parity-app",
            ConfusionMatrix(tp=87, fn=2, tn=7, fp=4),
            sampling_stratum="HEALTHY_POPULATION",
        )
        seed_sme_confusion(
            runner,
            "staged-parity-app",
            ConfusionMatrix(tp=87, fn=2, tn=7, fp=4),
            sampling_stratum="ERROR_OR_SLA_TAIL",
        )

        live_te = runner.query("SELECT * FROM `agent_eval.v_trace_sql_evaluation`").rows
        runner.load_rows(
            "agent_eval_internal.gold_staged_trace_eval",
            _staged_rows_from_live_eval(live_te),
            append=False,
        )

        live_sum = runner.query(
            "SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'staged-parity-app'"
        ).rows[0]
        staged_trace_sum = runner.query(
            "SELECT * FROM `agent_eval.v_staged_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'staged-parity-app'"
        ).rows[0]

        assert (
            int(str(staged_trace_sum["judged_samples"]))
            == int(str(live_sum["judged_samples"]))
            == 20
        )
        assert (
            staged_trace_sum["calibration_status"] == live_sum["calibration_status"] == "CALIBRATED"
        )
        assert float(str(staged_trace_sum["raw_judge_pass_rate"])) == pytest.approx(0.65, abs=1e-12)
        for col in (
            "raw_judge_pass_rate",
            "calibrated_pass_rate",
            "calibrated_ci_95_lower",
            "calibrated_ci_95_upper",
            "autorater_judge_usd",
            "total_spend_usd",
            "cost_per_verified_outcome_usd",
            "ai_cost_per_verified_outcome_usd",
        ):
            assert float(str(staged_trace_sum[col])) == pytest.approx(
                float(str(live_sum[col])), abs=1e-12
            )

        runner.load_rows(
            "agent_eval_internal.gold_staged_outcomes",
            [
                {
                    "outcome_id": "out-cross-tenant",
                    "apphub_application_id": "staged-parity-app",
                    "business_unit": "unassigned_bu",
                    "tenant_id": None,
                    "outcome_status": "succeeded",
                    "is_verified": True,
                    "activity_time": "2026-11-25T10:05:00+00:00",
                    "unpriced_spans": 0,
                    "ai_cost_usd": 0.50,
                    "infra_cost_usd": 0.0,
                    "staged_at": "2026-11-25T10:06:00+00:00",
                }
            ],
            append=False,
        )
        staged_outcome_sum = runner.query(
            "SELECT * FROM `agent_eval.v_staged_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'staged-parity-app'"
        ).rows[0]
        assert float(str(staged_outcome_sum["cost_per_verified_outcome_usd"])) == pytest.approx(
            0.50, abs=1e-12
        )
        assert staged_outcome_sum["cpvo_status"] == "VALID"

        # Cross-tenant (`tenant_id = NULL`) outcome is invisible to a single-tenant principal.
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {
                    "principal_email": "runner@example.invalid",
                    "business_unit": "unassigned_bu",
                    "tenant_id": "tenant-a",
                }
            ],
            append=False,
        )
        tenant_scoped = runner.query(
            "SELECT outcome_total_count, outcome_verified_count "
            "FROM `agent_eval.v_staged_agent_eval_and_finops_summary` "
            "WHERE apphub_application_id = 'staged-parity-app'"
        ).rows[0]
        assert int(str(tenant_scoped["outcome_total_count"])) == 0
        assert int(str(tenant_scoped["outcome_verified_count"])) == 0
