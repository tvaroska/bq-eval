"""Python-vs-SQL engine parity, outward contract mutation, warehouse CLI & packaged SME kit tests."""

from __future__ import annotations

import argparse
import shutil
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from bq_eval.cli.capacity_cmd import build_capacity_export_envelope
from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import (
    FinOpsTrafficType,
    GenAISpanKind,
    OTelGenAISpanRecord,
    ServingTrafficType,
    TracePayloadRecord,
)
from bq_eval.core.engine.sql_eval import (
    _escape_sql_xml_expr,
    build_ai_generate_table_judge_sql,
)
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from bq_eval.deploy.engine.handoff_contract import OUTWARD_CONTRACT_VIEWS
from bq_eval.finops.contract.capacity_export import (
    CAPACITY_EXPORT_SCHEMA_VERSION,
    CapacityExportEnvelope,
)
from bq_eval.finops.engine.chargeback_three_pool import (
    TrafficLane,
    allocate_focus_three_pool_hourly_chargeback,
    traffic_lane_for_finops_type,
)
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import SQL_DIR, make_span, normalize_ai_tvf_sql, parse_bigquery_sql


def _build_three_pool_parity_spans(base: datetime) -> list[OTelGenAISpanRecord]:
    specs = (
        (
            "a1",
            "app-a",
            "gemini-3.8-flash",
            40_000,
            2_000,
            FinOpsTrafficType.PRODUCTION_INFERENCE,
            ServingTrafficType.PROVISIONED_THROUGHPUT,
            0,
            "CC-A",
        ),
        (
            "a2",
            "app-a",
            "gemini-3.8-flash",
            40_000,
            2_000,
            FinOpsTrafficType.PRODUCTION_INFERENCE,
            ServingTrafficType.STANDARD,
            5,
            "CC-A",
        ),
        (
            "b1",
            "app-b",
            "gemini-3.8-flash",
            10_000,
            500,
            FinOpsTrafficType.AGENT_GYM_EVAL,
            ServingTrafficType.STANDARD,
            10,
            "CC-B",
        ),
        (
            "b2",
            "app-b",
            "gemini-3.8-flash",
            10_000,
            500,
            FinOpsTrafficType.OPTIMIZE,
            ServingTrafficType.PROVISIONED_THROUGHPUT,
            15,
            "CC-B",
        ),
        (
            "u1",
            "app-unpriced",
            "unpriced-custom-model",
            5_000,
            500,
            FinOpsTrafficType.PRODUCTION_INFERENCE,
            ServingTrafficType.STANDARD,
            20,
            "CC-U",
        ),
    )
    return [
        make_span(
            f"tr-cb-{sid}",
            f"sp-cb-{sid}",
            app_id=app,
            model_name=model,
            input_tokens=in_tok,
            cached_input_tokens=0,
            output_tokens=out_tok,
            thinking_tokens=0,
            finops_traffic_type=ft,
            serving_traffic_type=st,
            offset_s=off,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": cc},
        )
        for sid, app, model, in_tok, out_tok, ft, st, off, cc in specs
    ]


@pytest.mark.sql_runner
def test_three_pool_chargeback_python_vs_sql_parity(silver_gold_runner: OfflineSqlRunner) -> None:
    """Python `allocate_focus_three_pool_hourly_chargeback` agrees with SQL `v_focus_three_pool_hourly_chargeback`."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    populate_runner_from_spans(silver_gold_runner, _build_three_pool_parity_spans(base))
    silver_gold_runner.conn.execute(
        "UPDATE agent_eval__workload_thresholds SET funded_gsus = 2.0 "
        "WHERE apphub_application_id IN ('app-a', 'app-b')"
    )
    silver_gold_runner.conn.execute(
        "UPDATE agent_eval__workload_thresholds SET funded_gsus = 0.0 "
        "WHERE apphub_application_id = 'app-unpriced'"
    )

    sql_rows = silver_gold_runner.query(
        "SELECT * FROM `agent_eval.v_focus_three_pool_hourly_chargeback` "
        "ORDER BY apphub_application_id, traffic_lane"
    ).rows
    by_key = {(str(r["apphub_application_id"]), str(r["traffic_lane"])): r for r in sql_rows}
    assert ("app-a", "prod") in by_key
    assert ("app-b", "eval") in by_key
    assert ("app-b", "optimize") in by_key
    assert ("app-unpriced", "prod") in by_key

    # Unpriced spillover fails closed to NULL in SQL.
    assert by_key[("app-unpriced", "prod")]["pool3_tenant_burst_spillover_usd"] is None
    assert by_key[("app-unpriced", "prod")]["pool3_involuntary_spillover_usd"] is None

    # Compare lane mapping & spillover direction (burst vs involuntary) between Python and SQL.
    demand: dict[tuple[str, TrafficLane], list[float]] = {}
    lane_cases: tuple[tuple[str, TrafficLane], ...] = (
        ("app-a", "prod"),
        ("app-b", "eval"),
        ("app-b", "optimize"),
    )
    for app_id, lane in lane_cases:
        demand[(app_id, lane)] = [
            float(str(by_key[(app_id, lane)]["total_weighted_burndown_tokens"]))
        ]
    assert traffic_lane_for_finops_type("production_inference") == "prod"
    assert traffic_lane_for_finops_type("agent_gym_eval") == "eval"
    assert traffic_lane_for_finops_type("optimize") == "optimize"

    pt_total = sum(float(str(by_key[k]["pt_burndown_tokens"])) for k in lane_cases)
    sql_burst_a = float(str(by_key[("app-a", "prod")]["pool3_tenant_burst_spillover_usd"]))
    sql_invol_b = float(str(by_key[("app-b", "eval")]["pool3_involuntary_spillover_usd"]))
    paygo_tok_a = float(str(by_key[("app-a", "prod")]["paygo_burndown_tokens"]))
    paygo_tok_b = float(str(by_key[("app-b", "eval")]["paygo_burndown_tokens"]))
    rate_a = (sql_burst_a / paygo_tok_a) * 1_000_000.0
    rate_b = (sql_invol_b / paygo_tok_b) * 1_000_000.0

    py_report = allocate_focus_three_pool_hourly_chargeback(
        hourly_demand_by_app_lane=demand,
        app_cost_centers={"app-a": "CC-A", "app-b": "CC-B"},
        funded_gsus_by_app={"app-a": 2.0, "app-b": 2.0},
        hourly_reserved_pt_capacity_tokens=pt_total,
        reserved_pt_fixed_cost_usd=100.0,
        paygo_spillover_usd_per_1m_by_app={"app-a": rate_a, "app-b": rate_b},
    )
    py_by_key = {(r.apphub_application_id, r.traffic_lane): r for r in py_report.rows}
    assert sql_burst_a > 0.0
    assert float(str(by_key[("app-a", "prod")]["pool3_involuntary_spillover_usd"])) == 0.0
    assert py_by_key[("app-a", "prod")].pool3_tenant_burst_spillover_usd > 0.0
    assert py_by_key[("app-a", "prod")].pool3_involuntary_spillover_usd == 0.0
    assert sql_invol_b > 0.0
    assert float(str(by_key[("app-b", "eval")]["pool3_tenant_burst_spillover_usd"])) == 0.0
    assert py_by_key[("app-b", "eval")].pool3_involuntary_spillover_usd > 0.0
    assert py_by_key[("app-b", "eval")].pool3_tenant_burst_spillover_usd == 0.0
    # Total spillover USD and per-app funded shares match numerically between Python and SQL.
    py_spill_total = sum(
        r.pool3_tenant_burst_spillover_usd + r.pool3_involuntary_spillover_usd
        for r in py_report.rows
    )
    assert py_spill_total == pytest.approx(sql_burst_a + sql_invol_b, abs=1e-6)
    assert float(str(by_key[("app-a", "prod")]["funded_gsu_share"])) == pytest.approx(0.5)
    assert float(str(by_key[("app-b", "eval")]["funded_gsu_share"])) == pytest.approx(0.5)
    assert py_report.reconciliation_drift_usd == pytest.approx(0.0, abs=1e-9)


@pytest.mark.sql_runner
def test_three_pool_partial_use_empty_hours_and_slide8_142_usd_parity(
    silver_gold_runner: OfflineSqlRunner,
) -> None:
    """SQL and Python match at partial use, on empty hours, and on `78 + 27 + 15 + 22 = 142` USD (`M0-1`)."""
    base = datetime(2026, 11, 25, 0, 0, 0, tzinfo=UTC)
    attrs = {"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": "CC-S8"}
    pt_schedule: tuple[tuple[str, int, int, int, FinOpsTrafficType], ...] = (
        *[(f"p{h}", h, 200_000, 200_000, FinOpsTrafficType.PRODUCTION_INFERENCE) for h in range(7)],
        (
            "p7",
            7,
            200_000,
            150_000,
            FinOpsTrafficType.PRODUCTION_INFERENCE,
        ),  # partial prod ($8 + $2 idle)
        (
            "e8",
            8,
            100_000,
            150_000,
            FinOpsTrafficType.AGENT_GYM_EVAL,
        ),  # partial eval ($7 + $3 idle)
        # Hour 9 is intentionally empty (0 spans -> $10 full-hour platform_idle).
        ("o10", 10, 200_000, 200_000, FinOpsTrafficType.OPTIMIZE),
        ("o11", 11, 200_000, 200_000, FinOpsTrafficType.OPTIMIZE),
    )
    spans: list[OTelGenAISpanRecord] = [
        *[
            make_span(
                f"tr-s8-{sid}",
                f"sp-s8-{sid}",
                app_id="app-slide8",
                model_name="gemini-4-argon",
                input_tokens=in_tok,
                cached_input_tokens=0,
                output_tokens=out_tok,
                thinking_tokens=0,
                finops_traffic_type=ft,
                serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
                base_time=base + timedelta(hours=hr),
                attributes=attrs,
            )
            for sid, hr, in_tok, out_tok, ft in pt_schedule
        ],
        *[
            make_span(
                f"tr-s8-b{i}",
                f"sp-s8-b{i}",
                app_id="app-slide8",
                model_name="gemini-4-argon",
                input_tokens=160_000,
                cached_input_tokens=0,
                output_tokens=400_000,
                thinking_tokens=0,
                finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
                serving_traffic_type=ServingTrafficType.STANDARD,
                offset_s=10 + i,
                base_time=base,
                attributes=attrs,
            )
            for i in range(10)
        ],
    ]
    populate_runner_from_spans(silver_gold_runner, spans)
    silver_gold_runner.load_rows(
        "silver_ref.capacity_pools",
        [
            {
                "order_id": "ord-slide8",
                "pool_id": "rt-slide8",
                "runtime_pool_id": "rt-slide8",
                "cloud_provider": "gcp",
                "scope_key": "gcp:local:gemini-4-argon",
                "model": "gemini-4-argon",
                "region": "local",
                "committed_units": 10.0,
                "unit_rate": 1.0,
                "reserved_capacity_tpm": 1_000_000.0 / 60.0,
                "renewal_type": "FIXED_TERM",
                "expiry_date": "2027-06-30",
                "min_cache_tokens": 4096,
                "supports_priority_paygo": True,
                "emits_traffic_type": True,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=False,
    )
    silver_gold_runner.load_rows(
        "silver_ref.capacity_allocations",
        [
            {
                "allocation_id": "alloc-slide8",
                "pool_id": "rt-slide8",
                "order_id": "ord-slide8",
                "runtime_pool_id": "rt-slide8",
                "app_id": "app-slide8",
                "business_unit": "retail",
                "cost_center": "CC-S8",
                "funded_units": 10.0,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        ],
        append=False,
    )
    sql_rows = silver_gold_runner.query(
        "SELECT * FROM `agent_eval.v_focus_three_pool_hourly_chargeback` "
        "ORDER BY usage_hour, apphub_application_id, traffic_lane"
    ).rows
    sql_active = sum(float(str(r["pool1_active_pt_usd"])) for r in sql_rows)
    sql_offpeak = sum(float(str(r["pool2_waterfill_pt_usd"])) for r in sql_rows)
    sql_idle = sum(float(str(r["pool2_unutilized_idle_usd"])) for r in sql_rows)
    sql_burst = sum(float(str(r["pool3_tenant_burst_spillover_usd"])) for r in sql_rows)
    sql_invol = sum(float(str(r["pool3_involuntary_spillover_usd"])) for r in sql_rows)
    assert sql_active == pytest.approx(78.0, abs=1e-6)
    assert sql_offpeak == pytest.approx(27.0, abs=1e-6)
    assert sql_idle == pytest.approx(15.0, abs=1e-6)
    assert sql_burst == pytest.approx(22.0, abs=1e-6)
    assert sql_invol == pytest.approx(0.0, abs=1e-9)
    assert sql_active + sql_offpeak + sql_idle + sql_burst == pytest.approx(142.0, abs=1e-6)
    idle_by_hour = {
        str(r["usage_hour"]): float(str(r["pool2_unutilized_idle_usd"]))
        for r in sql_rows
        if r["traffic_lane"] == "platform_idle"
    }
    assert idle_by_hour == {
        "2026-11-25T07:00:00+00:00": pytest.approx(2.0, abs=1e-6),
        "2026-11-25T08:00:00+00:00": pytest.approx(3.0, abs=1e-6),
        "2026-11-25T09:00:00+00:00": pytest.approx(10.0, abs=1e-6),
    }
    py_report = allocate_focus_three_pool_hourly_chargeback(
        hourly_demand_by_app_lane={
            ("app-slide8", "prod"): [18_600_000.0]
            + [1_000_000.0] * 6
            + [800_000.0, 0.0, 0.0, 0.0, 0.0],
            ("app-slide8", "eval"): [0.0] * 8 + [700_000.0, 0.0, 0.0, 0.0],
            ("app-slide8", "optimize"): [0.0] * 10 + [1_000_000.0, 1_000_000.0],
        },
        app_cost_centers={"app-slide8": "CC-S8"},
        funded_gsus_by_app={"app-slide8": 10.0},
        hourly_reserved_pt_capacity_tokens=1_000_000.0,
        reserved_pt_fixed_cost_usd=120.0,
        paygo_spillover_usd_per_1m_by_app={"app-slide8": 1.25},
    )
    assert sum(r.pool1_active_pt_usd for r in py_report.rows) == pytest.approx(sql_active, abs=1e-6)
    assert sum(r.pool2_waterfill_pt_usd for r in py_report.rows) == pytest.approx(
        sql_offpeak, abs=1e-6
    )
    assert py_report.platform_idle_usd == pytest.approx(sql_idle, abs=1e-6)
    assert sum(r.pool3_tenant_burst_spillover_usd for r in py_report.rows) == pytest.approx(
        sql_burst, abs=1e-6
    )
    assert py_report.total_allocated_usd == pytest.approx(142.0, abs=1e-6)
    assert py_report.reconciliation_drift_usd == pytest.approx(0.0, abs=1e-9)


@pytest.mark.sql_runner
def test_judge_sql_builder_vs_step2_prompts_and_quota_guard_parity(
    silver_gold_runner: OfflineSqlRunner,
) -> None:
    """Python `build_ai_generate_table_judge_sql` matches SQL `v_step2_trace_rubric_prompts` filtering & XML escaping."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    j_attrs = {"gcp.apphub.business_unit": "retail"}
    spans = [
        *[
            sp
            for tid, sid, lat, off in (
                ("tr-j-healthy", "sp-j-healthy", 400.0, 0),
                ("tr-j-slow-tail", "sp-j-slow-tail", 8_000.0, 10),
            )
            for sp in (
                make_span(
                    tid,
                    sid,
                    app_id="judge-app",
                    latency_ms=lat,
                    offset_s=off,
                    base_time=base,
                    attributes=j_attrs,
                ),
                make_span(
                    tid,
                    f"{sid}-rag",
                    parent_span_id=sid,
                    span_kind=GenAISpanKind.EXECUTE_TOOL,
                    tool_name="policy_search",
                    app_id="judge-app",
                    model_name="none",
                    input_tokens=0,
                    cached_input_tokens=0,
                    output_tokens=0,
                    latency_ms=80.0,
                    offset_s=off + 1,
                    base_time=base,
                    attributes=j_attrs,
                ),
            )
        ],
        make_span(
            "tr-j-r0-fail",
            "sp-j-r0-fail",
            app_id="judge-app",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=20,
            base_time=base,
            attributes=j_attrs,
        ),
    ]
    payloads = [
        TracePayloadRecord(
            trace_id=sp.trace_id,
            apphub_application_id="judge-app",
            user_prompt="Verify <script>&alert(1)</script>",
            retrieved_context="Policy A & B > C",
            final_response="Approved <ok>",
            ingested_at=sp.end_time,
        )
        for sp in spans
    ]
    populate_runner_from_spans(silver_gold_runner, spans, payloads=payloads)

    # Routine SQL view `v_step2_trace_rubric_prompts` filters out Rule-0 failures & XML-escapes untrusted text.
    prompt_rows = silver_gold_runner.query(
        "SELECT trace_id, prompt, tail_class, step1_pass "
        "FROM `agent_eval.v_step2_trace_rubric_prompts` "
        "WHERE rubric_id = 'groundedness_4pt_v1' ORDER BY trace_id"
    ).rows
    assert {str(r["trace_id"]) for r in prompt_rows} == {"tr-j-healthy", "tr-j-slow-tail"}
    for row in prompt_rows:
        prompt_text = str(row["prompt"])
        assert "&lt;script&gt;&amp;alert(1)&lt;/script&gt;" in prompt_text
        assert "Policy A &amp; B &gt; C" in prompt_text
        assert "Approved &lt;ok&gt;" in prompt_text
        assert "<script>" not in prompt_text

    # Python `build_ai_generate_table_judge_sql` parses as valid BigQuery AST with matching escaping & gating.
    py_sql = build_ai_generate_table_judge_sql(
        project_id="test-proj",
        dataset_id="agent_eval",
        rubric_id="groundedness_4pt_v1",
        canary_sample_pct=100,
    )
    parsed_stmts = parse_bigquery_sql(normalize_ai_tvf_sql(py_sql))
    assert len(parsed_stmts) == 1
    assert _escape_sql_xml_expr("p.user_prompt") in py_sql
    assert _escape_sql_xml_expr("p.retrieved_context") in py_sql
    assert _escape_sql_xml_expr("p.final_response") in py_sql
    assert "WHERE t.rule0_pass\n" in py_sql
    assert "ERROR_OR_SLA_TAIL" in py_sql and "CANARY_100PCT" in py_sql

    # Executable `run_daily_quota_guarded_judge` selects the exact same Rule-0 passing set and logs COMMITTED.
    silver_gold_runner.call_procedure(
        "agent_eval.run_daily_quota_guarded_judge",
        "groundedness_4pt_v1",
        100,
        2048,
        "LOW",
        24,
        "run-parity-01",
    )
    judged = silver_gold_runner.query(
        "SELECT trace_id, sampling_stratum FROM `agent_eval_internal.eval_results` "
        "WHERE eval_run_id = 'run-parity-01' ORDER BY trace_id"
    ).rows
    assert {str(r["trace_id"]) for r in judged} == {"tr-j-healthy", "tr-j-slow-tail"}
    by_tid = {str(r["trace_id"]): str(r["sampling_stratum"]) for r in judged}
    assert by_tid["tr-j-slow-tail"] == "ERROR_OR_SLA_TAIL"
    assert by_tid["tr-j-healthy"] == "CANARY_100PCT"
    run_log = silver_gold_runner.query(
        "SELECT exit_reason, selected_count FROM `agent_eval.eval_quota_run_log` "
        "WHERE eval_run_id = 'run-parity-01'"
    ).rows
    assert len(run_log) == 1 and run_log[0]["exit_reason"] == "COMMITTED"


@pytest.mark.unit
def test_outward_view_contract_mutation_fails_bootstrap_validation(tmp_path: Path) -> None:
    """Positive control: renaming any column on an outward contract view fails offline validation."""
    mut_sql = tmp_path / "sql"
    shutil.copytree(SQL_DIR, mut_sql)
    cap_path = mut_sql / "gold" / "outward" / "hub_capacity_and_governance.sql"
    cap_text = cap_path.read_text(encoding="utf-8")
    assert "AS pt_commitment_allowed" in cap_text
    cap_path.write_text(
        cap_text.replace("AS pt_commitment_allowed", "AS pt_commitment_permitted", 1),
        encoding="utf-8",
    )
    report, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold-hub", project_id="hub-proj"),
        sql_dir=mut_sql,
    )
    assert not report.passed
    assert any("v_app_risk_governance" in e and "drifted" in e for e in report.errors)
    assert len(OUTWARD_CONTRACT_VIEWS) == 8


def _mock_burndown_row(
    app_id: str, tokens: float, cost_usd: float, **overrides: object
) -> dict[str, object]:
    in_tok = int(str(overrides.get("input_tokens", 100_000)))
    cached = int(str(overrides.get("cached_tokens", 0)))
    thinking = int(str(overrides.get("thinking_tokens", 0)))
    spans = int(str(overrides.get("span_count", 20)))
    row: dict[str, object] = {
        "usage_hour": "2026-11-25T10:00:00Z",
        "timestamp": "2026-11-25T10:00:00Z",
        "apphub_application_id": app_id,
        "tenant": app_id,
        "model_name": "gemini-3.8-flash",
        "model": "gemini-3.8-flash",
        "finops_traffic_type": "production_inference",
        "serving_traffic_type": "PROVISIONED_THROUGHPUT",
        "distinct_traces": 10,
        "span_count": spans,
        "ok_span_count": spans,
        "error_span_count": 0,
        "http_429_count": 0,
        "spillover_span_count": 0,
        "input_tokens": in_tok,
        "cached_input_tokens": cached,
        "cached_tokens": cached,
        "cache_write_5m_tokens": 0,
        "cache_write_1h_tokens": 0,
        "uncached_input_tokens": in_tok - cached,
        "output_tokens": 5_000,
        "thinking_tokens": thinking,
        "thoughts_tokens": thinking,
        "long_context_cliff_spans": 0,
        "weighted_burndown_tokens": tokens,
        "precomputed_weighted_burndown_tokens": tokens,
        "total_cost_usd": cost_usd,
    }
    row.update(overrides)
    return row


def _mock_gov_row(app_id: str, funded_gsus: float, **overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "apphub_application_id": app_id,
        "risk_tier": "RL-2",
        "autonomy_tier": "HUMAN_ON_LOOP",
        "lifecycle_track_policy": "long_term_ga_only",
        "funded_gsus": funded_gsus,
        "pt_commitment_months": 6,
        "spillover_tier": "priority",
        "model_name": "gemini-3.8-flash",
        "model_lifecycle_track": "long_term_ga",
        "required_ac2_gate": 0.85,
        "gwet_ac2": 0.91,
        "passes_ac2_gate": True,
        "pt_commitment_allowed": True,
    }
    row.update(overrides)
    return row


@pytest.mark.unit
def test_capacity_export_warehouse_bigquery_backend_path_returns_typed_v1_1() -> None:
    """`capacity-export --project-id` queries `BigQueryEvalBackend` (incl. `capacity_pools`) and emits typed v1.3."""
    queries_seen: list[str] = []

    def _mock_runner(sql: str) -> Sequence[Mapping[str, object]]:
        queries_seen.append(sql)
        if "v_staged_capacity_hourly_burndown_export" in sql:
            return [
                _mock_burndown_row(
                    "wh-app",
                    106_000.0,
                    0.18,
                    cached_tokens=20_000,
                    thinking_tokens=1_000,
                    usage_hour="2026-11-25T10:00:00+00:00",
                )
            ]
        if "gold_handoff_burst_metrics_1m" in sql:
            return [
                {
                    "minute_utc": "2026-11-25T10:01:00Z",
                    "runtime_pool_id": "pool-us",
                    "trace_owner_app_id": "wh-app",
                    "risk_tier": "RL-2",
                    "window_sec": "60",
                    "weighted_burndown_units": "5000.0",
                    "committed_capacity_units": "10000.0",
                    "peak_burst_ratio": "0.5",
                    "pt_requests": "10",
                    "priority_spillover_requests": "0",
                    "standard_spillover_requests": "0",
                    "involuntary_spillover_requests": "0",
                    "http_429_count": "0",
                    "gateway_failover_count": "0",
                    "caller_retry_count": "0",
                }
            ]
        if "v_app_risk_governance" in sql:
            return [_mock_gov_row("wh-app", 4.0)]
        if "v_lob_model_lifecycle_export" in sql:
            return [
                {
                    "business_unit": "wealth",
                    "apphub_application_id": "wh-app",
                    "risk_tier": "RL-2",
                    "model_name": "gemini-3.8-flash",
                    "provider": "google",
                    "lifecycle_track": "long_term_ga",
                    "eol_date": None,
                    "migration_target_model": None,
                    "zdr_allowed": True,
                    "call_count": "20",
                    "weighted_burndown_tokens": "106000.0",
                    "total_cost_usd": "0.18",
                }
            ]
        if "workload_thresholds" in sql:
            return [{"apphub_application_id": "wh-app", "cost_center": "CC-WEALTH-01"}]
        if "gold_handoff_capacity_pools" in sql:
            return [
                {
                    "source_region": "local",
                    "model": "gemini-3.8-flash",
                    "committed_units": "4.0",
                    "unit_rate": "3.0",
                    "reserved_capacity_tpm": "120000.0",
                    "effective_from": "2026-01-01T00:00:00Z",
                    "effective_to": None,
                }
            ]
        raise AssertionError(f"Unexpected warehouse query: {sql}")

    args = argparse.Namespace(
        corpus="m2-live",
        scenario_file=None,
        project_id="hub-prod-01",
        dataset_id="agent_eval",
        silver_open_dataset="silver_open",
        gold_handoff_dataset="agent_eval_handoff",
        prefer_staged=True,
        model=None,
        provisioned_gsus=4,
        reserved_fixed_cost_usd=None,
        reserved_pt_capacity_tokens=None,
        safety_headroom=0.85,
        max_hours=168,
    )
    env = build_capacity_export_envelope(args, query_runner=_mock_runner)
    assert isinstance(env, CapacityExportEnvelope)
    assert env.schema_version == CAPACITY_EXPORT_SCHEMA_VERSION
    assert env.corpus_id == "bigquery:hub-prod-01.agent_eval"
    assert env.model == "gemini-3.8-flash"
    assert set(env.residual_schedule_requests) == {"local"}
    assert env.residual_schedule_requests["local"].source_region == "local"
    assert env.three_pool_chargeback.rows[0].source_region == "local"
    assert len(env.burst_metrics_1m) == 1
    assert len(env.app_risk_governance) == 1
    assert len(env.lob_model_lifecycle) == 1
    assert len(queries_seen) == 6
    assert env.three_pool_chargeback.reserved_pt_fixed_cost_usd == pytest.approx(12.0)
    assert env.three_pool_chargeback.platform_idle_usd > 0.0
    assert env.three_pool_chargeback.rows[0].cost_center == "CC-WEALTH-01"
    assert any("v_staged_capacity_hourly_burndown_export" in q for q in queries_seen)
    assert any("gold_handoff_burst_metrics_1m" in q for q in queries_seen)
    assert any("gold_handoff_capacity_pools" in q for q in queries_seen)


@pytest.mark.unit
def test_capacity_export_envelope_uses_funded_gsus_and_cost_centers() -> None:
    """`build_capacity_export_envelope` maps cost centers and splits burst vs involuntary spillover."""

    def _cap_runner(sql: str) -> Sequence[Mapping[str, object]]:
        if "v_capacity_hourly_burndown_export" in sql or "v_staged_capacity_hourly" in sql:
            return (
                _mock_burndown_row(
                    "big-app",
                    70_000.0,
                    0.05,
                    input_tokens=50_000,
                    output_tokens=5_000,
                    distinct_traces=5,
                    span_count=5,
                ),
                _mock_burndown_row(
                    "small-app",
                    50_000.0,
                    0.04,
                    input_tokens=10_000,
                    output_tokens=1_000,
                    distinct_traces=1,
                    span_count=1,
                ),
            )
        if "v_app_risk_governance" in sql:
            return (
                _mock_gov_row(
                    "big-app",
                    8.0,
                    autonomy_tier="HUMAN_IN_LOOP",
                    pt_commitment_months=12,
                    required_ac2_gate=0.8,
                    gwet_ac2=0.85,
                ),
                _mock_gov_row(
                    "small-app",
                    2.0,
                    risk_tier="RL-3b",
                    autonomy_tier="ASSISTIVE",
                    lifecycle_track_policy="short_term_ga_allowed",
                    pt_commitment_months=3,
                    spillover_tier="standard",
                    required_ac2_gate=0.7,
                    gwet_ac2=0.8,
                ),
            )
        if "workload_thresholds" in sql:
            return (
                {"apphub_application_id": "big-app", "cost_center": "CC-BIG"},
                {"apphub_application_id": "small-app", "cost_center": "CC-SMALL"},
            )
        return ()

    ns = argparse.Namespace(
        project_id="hub-proj",
        dataset_id="agent_eval",
        prefer_staged=True,
        silver_open_dataset="silver_open",
        gold_handoff_dataset="agent_eval_handoff",
        corpus="m2-live",
        scenario_file=None,
        model=None,
        provisioned_gsus=10,
        reserved_fixed_cost_usd=100.0,
        reserved_pt_capacity_tokens=100_000.0,
        safety_headroom=0.2,
        max_hours=24,
    )
    env = build_capacity_export_envelope(ns, query_runner=_cap_runner)
    rows_by_app = {r.apphub_application_id: r for r in env.three_pool_chargeback.rows}
    assert rows_by_app["big-app"].cost_center == "CC-BIG"
    assert rows_by_app["small-app"].cost_center == "CC-SMALL"
    assert rows_by_app["big-app"].pool3_involuntary_spillover_usd > 0.0
    assert rows_by_app["big-app"].pool3_tenant_burst_spillover_usd == 0.0
    assert rows_by_app["small-app"].pool3_tenant_burst_spillover_usd > 0.0
    assert rows_by_app["small-app"].pool3_involuntary_spillover_usd == 0.0
    assert rows_by_app["big-app"].pool1_active_pt_usd == pytest.approx(100.0 * (70.0 / 120.0))
    assert rows_by_app["small-app"].pool1_active_pt_usd == pytest.approx(100.0 * (50.0 / 120.0))
