"""Python-vs-SQL engine parity, outward contract mutation, warehouse CLI & packaged SME kit tests."""

from __future__ import annotations

import argparse
import csv
import json
import shutil
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest

from bq_eval.cli.app import main as cli_main
from bq_eval.cli.capacity_cmd import build_capacity_export_envelope
from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import (
    FinOpsTrafficType,
    GenAISpanKind,
    OTelGenAISpanRecord,
    ServingTrafficType,
    TracePayloadRecord,
)
from bq_eval.core.contract.sme import SmeExportManifest, SmeImportReceipt
from bq_eval.core.engine.sql_eval import (
    _escape_sql_xml_expr,
    build_ai_generate_table_judge_sql,
)
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from bq_eval.deploy.engine.bq_client import BigQueryEvalBackend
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
    return [
        make_span(
            "tr-cb-a1",
            "sp-cb-a1",
            app_id="app-a",
            input_tokens=40_000,
            cached_input_tokens=0,
            output_tokens=2_000,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": "CC-A"},
        ),
        make_span(
            "tr-cb-a2",
            "sp-cb-a2",
            app_id="app-a",
            input_tokens=40_000,
            cached_input_tokens=0,
            output_tokens=2_000,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.STANDARD,
            offset_s=5,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": "CC-A"},
        ),
        make_span(
            "tr-cb-b1",
            "sp-cb-b1",
            app_id="app-b",
            input_tokens=10_000,
            cached_input_tokens=0,
            output_tokens=500,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.AGENT_GYM_EVAL,
            serving_traffic_type=ServingTrafficType.STANDARD,
            offset_s=10,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": "CC-B"},
        ),
        make_span(
            "tr-cb-b2",
            "sp-cb-b2",
            app_id="app-b",
            input_tokens=10_000,
            cached_input_tokens=0,
            output_tokens=500,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.OPTIMIZE,
            serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
            offset_s=15,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": "CC-B"},
        ),
        make_span(
            "tr-cb-u1",
            "sp-cb-u1",
            app_id="app-unpriced",
            model_name="unpriced-custom-model",
            input_tokens=5_000,
            cached_input_tokens=0,
            output_tokens=500,
            thinking_tokens=0,
            finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
            serving_traffic_type=ServingTrafficType.STANDARD,
            offset_s=20,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail", "gcp.apphub.cost_center": "CC-U"},
        ),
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
def test_judge_sql_builder_vs_step2_prompts_and_quota_guard_parity(
    silver_gold_runner: OfflineSqlRunner,
) -> None:
    """Python `build_ai_generate_table_judge_sql` matches SQL `v_step2_trace_rubric_prompts` filtering & XML escaping."""
    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-j-healthy",
            "sp-j-healthy",
            app_id="judge-app",
            latency_ms=400.0,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-j-healthy",
            "sp-j-healthy-rag",
            parent_span_id="sp-j-healthy",
            span_kind=GenAISpanKind.EXECUTE_TOOL,
            tool_name="policy_search",
            app_id="judge-app",
            model_name="none",
            input_tokens=0,
            cached_input_tokens=0,
            output_tokens=0,
            latency_ms=80.0,
            offset_s=1,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-j-slow-tail",
            "sp-j-slow-tail",
            app_id="judge-app",
            latency_ms=8_000.0,
            offset_s=10,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-j-slow-tail",
            "sp-j-slow-tail-rag",
            parent_span_id="sp-j-slow-tail",
            span_kind=GenAISpanKind.EXECUTE_TOOL,
            tool_name="policy_search",
            app_id="judge-app",
            model_name="none",
            input_tokens=0,
            cached_input_tokens=0,
            output_tokens=0,
            latency_ms=80.0,
            offset_s=11,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-j-r0-fail",
            "sp-j-r0-fail",
            app_id="judge-app",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=20,
            base_time=base,
            attributes={"gcp.apphub.business_unit": "retail"},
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


@pytest.mark.unit
def test_capacity_export_warehouse_bigquery_backend_path_returns_typed_v1_1() -> None:
    """`capacity-export --project-id` queries `BigQueryEvalBackend` (staged & Hub burst) and emits typed v1.1."""
    queries_seen: list[str] = []

    def _mock_runner(sql: str) -> Sequence[Mapping[str, object]]:
        queries_seen.append(sql)
        if "v_staged_capacity_hourly_burndown_export" in sql:
            return [
                {
                    "usage_hour": "2026-11-25T10:00:00+00:00",
                    "timestamp": "2026-11-25T10:00:00Z",
                    "apphub_application_id": "wh-app",
                    "tenant": "wh-app",
                    "model_name": "gemini-3.8-flash",
                    "model": "gemini-3.8-flash",
                    "finops_traffic_type": "production_inference",
                    "serving_traffic_type": "PROVISIONED_THROUGHPUT",
                    "distinct_traces": "10",
                    "span_count": "20",
                    "ok_span_count": "20",
                    "error_span_count": "0",
                    "http_429_count": "0",
                    "spillover_span_count": "0",
                    "input_tokens": "100000",
                    "cached_input_tokens": "20000",
                    "cached_tokens": "20000",
                    "cache_write_5m_tokens": "0",
                    "cache_write_1h_tokens": "0",
                    "uncached_input_tokens": "80000",
                    "output_tokens": "5000",
                    "thinking_tokens": "1000",
                    "thoughts_tokens": "1000",
                    "long_context_cliff_spans": "0",
                    "weighted_burndown_tokens": "106000.0",
                    "precomputed_weighted_burndown_tokens": "106000.0",
                    "total_cost_usd": "0.18",
                }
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
            return [
                {
                    "apphub_application_id": "wh-app",
                    "risk_tier": "RL-2",
                    "autonomy_tier": "HUMAN_ON_LOOP",
                    "lifecycle_track_policy": "long_term_ga_only",
                    "funded_gsus": "4.0",
                    "pt_commitment_months": "6",
                    "spillover_tier": "priority",
                    "model_name": "gemini-3.8-flash",
                    "model_lifecycle_track": "long_term_ga",
                    "required_ac2_gate": "0.85",
                    "gwet_ac2": "0.91",
                    "passes_ac2_gate": True,
                    "pt_commitment_allowed": True,
                }
            ]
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
    assert len(queries_seen) == 5
    assert env.three_pool_chargeback.rows[0].cost_center == "CC-WEALTH-01"
    assert any("v_staged_capacity_hourly_burndown_export" in q for q in queries_seen)
    assert any("gold_handoff_burst_metrics_1m" in q for q in queries_seen)


@pytest.mark.unit
def test_packaged_sme_kit_cli_export_and_import_roundtrip(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`bq-eval sme-kit export` & `import` run directly from the packaged CLI with typed contracts."""
    traces_path = tmp_path / "traces.jsonl"
    rows = [
        {
            "trace_id": f"tr-sme-{i:03d}",
            "apphub_application_id": "kyc-app",
            "user_prompt": f"Review document #{i}",
            "retrieved_context": f"Policy rule #{i}",
            "final_response": f"Verdict #{i}",
            "judge_ordinal_score": 4 if i < 12 else 1,
            "rule0_pass": True,
            "sampling_stratum": "HEALTHY_POPULATION" if i % 2 == 0 else "ERROR_OR_SLA_TAIL",
        }
        for i in range(20)
    ]
    traces_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    out_dir = tmp_path / "pack"
    sealed_key = tmp_path / "sealed" / "key.json"
    rc_exp = cli_main(
        [
            "sme-kit",
            "export",
            "--traces-jsonl",
            str(traces_path),
            "--out-dir",
            str(out_dir),
            "--sealed-key-out",
            str(sealed_key),
            "--rubric-id",
            "groundedness_4pt_v1",
            "--min-cases",
            "20",
        ]
    )
    assert rc_exp == 0
    manifest = SmeExportManifest.model_validate_json(capsys.readouterr().out)
    assert manifest.case_count == 20
    assert (out_dir / "rater_a_blind_workbench.html").is_file()

    # Fill completed CSVs for both raters cleanly.
    score_by_tid = {r["trace_id"]: str(r["judge_ordinal_score"]) for r in rows}
    for slot in ("rater_a", "rater_b"):
        in_csv = out_dir / f"{slot}_blind_sheet.csv"
        done_csv = tmp_path / f"{slot}_done.csv"
        with in_csv.open("r", encoding="utf-8", newline="") as fin:
            reader = list(csv.DictReader(fin))
        with done_csv.open("w", encoding="utf-8", newline="") as fout:
            writer = csv.DictWriter(fout, fieldnames=list(reader[0].keys()))
            writer.writeheader()
            for r in reader:
                r["human_ordinal_score"] = score_by_tid[r["trace_id"]]
                writer.writerow(r)

    receipt_out = tmp_path / "receipt.json"
    sql_out = tmp_path / "merge.sql"
    rc_imp = cli_main(
        [
            "sme-kit",
            "import",
            "--rater-a-csv",
            str(tmp_path / "rater_a_done.csv"),
            "--rater-b-csv",
            str(tmp_path / "rater_b_done.csv"),
            "--rater-a-id",
            "alice_sme",
            "--rater-b-id",
            "bob_sme",
            "--sealed-key",
            str(sealed_key),
            "--export-manifest",
            str(out_dir / "export_manifest.json"),
            "--receipt-out",
            str(receipt_out),
            "--bq-sql-out",
            str(sql_out),
            "--min-cases",
            "20",
            "--risk-tier",
            "RL-3b",
        ]
    )
    assert rc_imp == 0
    receipt = SmeImportReceipt.model_validate_json(capsys.readouterr().out)
    assert receipt.calibration_status == "CALIBRATED"
    assert receipt.passes_irr_gate is True
    assert "MERGE INTO" in sql_out.read_text(encoding="utf-8")


@pytest.mark.unit
def test_bigquery_eval_backend_multi_region_summaries_and_capacity_funded_gsus() -> None:
    """`BigQueryEvalBackend.read_summaries` avoids planner-unsafe live view & keeps colliding regions separate."""
    seen_sql: list[str] = []

    def _summary_runner(sql: str) -> Sequence[Mapping[str, object]]:
        seen_sql.append(sql)
        return (
            {
                "source_region": "us-central1",
                "apphub_application_id": "shared-app",
                "rubric_id": "groundedness_4pt_v1",
                "risk_tier": "RL-3b",
                "required_ac2_gate": 0.8,
                "total_traces": 10,
                "production_traces": 10,
                "rule0_pass_rate": 1.0,
                "tool_success_rate": 1.0,
                "p95_latency_ms": 500.0,
                "avg_cache_hit_ratio": 0.2,
                "total_weighted_burndown_tokens": 1000.0,
                "missing_session_context_count": 0,
                "judged_samples": 10,
                "calibration_status": "CALIBRATED",
                "raw_judge_pass_rate": 0.9,
                "calibrated_pass_rate": 0.88,
                "calibrated_ci_95_lower": 0.8,
                "calibrated_ci_95_upper": 0.95,
                "gwet_ac2": 0.86,
                "passes_irr_gate": True,
                "unpriced_spans": 0,
                "production_inference_usd": 0.1,
                "conflict_escalation_usd": 0.0,
                "agent_gym_eval_usd": 0.0,
                "autorater_judge_usd": 0.01,
                "optimize_usd": 0.0,
                "bq_query_cost_usd": 0.0,
                "unclassified_usd": 0.0,
                "total_spend_usd": 0.11,
            },
            {
                "source_region": "europe-west1",
                "apphub_application_id": "shared-app",
                "rubric_id": "groundedness_4pt_v1",
                "risk_tier": "RL-3b",
                "required_ac2_gate": 0.8,
                "total_traces": 25,
                "production_traces": 25,
                "rule0_pass_rate": 1.0,
                "tool_success_rate": 1.0,
                "p95_latency_ms": 600.0,
                "avg_cache_hit_ratio": 0.3,
                "total_weighted_burndown_tokens": 2500.0,
                "missing_session_context_count": 0,
                "judged_samples": 25,
                "calibration_status": "CALIBRATED",
                "raw_judge_pass_rate": 0.92,
                "calibrated_pass_rate": 0.9,
                "calibrated_ci_95_lower": 0.83,
                "calibrated_ci_95_upper": 0.96,
                "gwet_ac2": 0.88,
                "passes_irr_gate": True,
                "unpriced_spans": 0,
                "production_inference_usd": 0.25,
                "conflict_escalation_usd": 0.0,
                "agent_gym_eval_usd": 0.0,
                "autorater_judge_usd": 0.02,
                "optimize_usd": 0.0,
                "bq_query_cost_usd": 0.0,
                "unclassified_usd": 0.0,
                "total_spend_usd": 0.27,
            },
        )

    backend = BigQueryEvalBackend(project_id="hub-proj", query_runner=_summary_runner)
    summaries = backend.read_summaries()
    assert "v_staged_agent_eval_and_finops_summary" in seen_sql[0]
    assert set(summaries) == {("us-central1", "shared-app"), ("europe-west1", "shared-app")}
    assert summaries[("us-central1", "shared-app")].total_traces == 10
    assert summaries[("europe-west1", "shared-app")].total_traces == 25


@pytest.mark.unit
def test_capacity_export_envelope_uses_funded_gsus_and_cost_centers() -> None:
    """`build_capacity_export_envelope` maps cost centers and splits burst vs involuntary spillover."""

    def _cap_runner(sql: str) -> Sequence[Mapping[str, object]]:
        if "v_capacity_hourly_burndown_export" in sql or "v_staged_capacity_hourly" in sql:
            return (
                {
                    "usage_hour": "2026-11-25T10:00:00Z",
                    "timestamp": "2026-11-25T10:00:00Z",
                    "apphub_application_id": "big-app",
                    "tenant": "big-app",
                    "model_name": "gemini-3.8-flash",
                    "model": "gemini-3.8-flash",
                    "finops_traffic_type": "production_inference",
                    "serving_traffic_type": "PROVISIONED_THROUGHPUT",
                    "distinct_traces": 5,
                    "span_count": 5,
                    "ok_span_count": 5,
                    "error_span_count": 0,
                    "http_429_count": 0,
                    "spillover_span_count": 0,
                    "input_tokens": 50000,
                    "cached_input_tokens": 0,
                    "cached_tokens": 0,
                    "cache_write_5m_tokens": 0,
                    "cache_write_1h_tokens": 0,
                    "uncached_input_tokens": 50000,
                    "output_tokens": 5000,
                    "thinking_tokens": 0,
                    "thoughts_tokens": 0,
                    "long_context_cliff_spans": 0,
                    "weighted_burndown_tokens": 70000.0,
                    "precomputed_weighted_burndown_tokens": 70000.0,
                    "total_cost_usd": 0.05,
                },
                {
                    "usage_hour": "2026-11-25T10:00:00Z",
                    "timestamp": "2026-11-25T10:00:00Z",
                    "apphub_application_id": "small-app",
                    "tenant": "small-app",
                    "model_name": "gemini-3.8-flash",
                    "model": "gemini-3.8-flash",
                    "finops_traffic_type": "production_inference",
                    "serving_traffic_type": "PROVISIONED_THROUGHPUT",
                    "distinct_traces": 1,
                    "span_count": 1,
                    "ok_span_count": 1,
                    "error_span_count": 0,
                    "http_429_count": 0,
                    "spillover_span_count": 0,
                    "input_tokens": 10000,
                    "cached_input_tokens": 0,
                    "cached_tokens": 0,
                    "cache_write_5m_tokens": 0,
                    "cache_write_1h_tokens": 0,
                    "uncached_input_tokens": 10000,
                    "output_tokens": 1000,
                    "thinking_tokens": 0,
                    "thoughts_tokens": 0,
                    "long_context_cliff_spans": 0,
                    "weighted_burndown_tokens": 50000.0,
                    "precomputed_weighted_burndown_tokens": 50000.0,
                    "total_cost_usd": 0.04,
                },
            )
        if "v_app_risk_governance" in sql:
            return (
                {
                    "apphub_application_id": "big-app",
                    "risk_tier": "RL-2",
                    "autonomy_tier": "HUMAN_IN_LOOP",
                    "lifecycle_track_policy": "long_term_ga_only",
                    "funded_gsus": 8.0,
                    "pt_commitment_months": 12,
                    "spillover_tier": "priority",
                    "model_name": "gemini-3.8-flash",
                    "model_lifecycle_track": "long_term_ga",
                    "required_ac2_gate": 0.8,
                    "gwet_ac2": 0.85,
                    "passes_ac2_gate": True,
                    "pt_commitment_allowed": True,
                },
                {
                    "apphub_application_id": "small-app",
                    "risk_tier": "RL-3b",
                    "autonomy_tier": "ASSISTIVE",
                    "lifecycle_track_policy": "short_term_ga_allowed",
                    "funded_gsus": 2.0,
                    "pt_commitment_months": 3,
                    "spillover_tier": "standard",
                    "model_name": "gemini-3.8-flash",
                    "model_lifecycle_track": "long_term_ga",
                    "required_ac2_gate": 0.7,
                    "gwet_ac2": 0.8,
                    "passes_ac2_gate": True,
                    "pt_commitment_allowed": True,
                },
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
