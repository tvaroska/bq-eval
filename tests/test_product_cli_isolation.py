"""Subprocess proof that product CLI commands run without `sqlglot`, `bq_eval.demo`, or `bq_eval.runner`."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent


def _run_subprocess_script(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-B", "-c", code],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.unit
def test_importing_cli_app_loads_no_demo_runner_or_sqlglot() -> None:
    """Importing `bq_eval.cli` and `bq_eval.cli.app` loads no demo, runner, or `sqlglot` modules."""
    probe = (
        "import sys\n"
        "import bq_eval.cli\n"
        "import bq_eval.cli.app\n"
        "bad = sorted(\n"
        "    m for m in sys.modules\n"
        "    if m.startswith(('sqlglot', 'bq_eval.demo', 'bq_eval.runner'))\n"
        ")\n"
        "print(bad)\n"
        "assert not bad, bad\n"
    )
    res = _run_subprocess_script(probe)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
    assert res.stdout.strip() == "[]"


_PRODUCT_CLI_CAP_STUB = """
def _stub_query_runner(sql):
    if "v_staged_capacity_hourly_burndown_export" in sql or "v_capacity_hourly_burndown_export" in sql:
        return [{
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
        }]
    if "burst_metrics_1m" in sql:
        return [{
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
        }]
    if "v_app_risk_governance" in sql:
        return [{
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
        }]
    if "v_lob_model_lifecycle_export" in sql:
        return [{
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
        }]
    if "workload_thresholds" in sql:
        return [{"apphub_application_id": "wh-app", "cost_center": "CC-WEALTH-01"}]
    raise AssertionError(f"Unexpected query: {sql}")
"""


@pytest.mark.sql_runner
def test_product_commands_run_offline_with_sqlglot_blocked(tmp_path: Path) -> None:
    """All product CLI commands succeed offline with `sqlglot` blocked and never load demo or runner."""
    traces_jsonl = tmp_path / "one_trace.jsonl"
    traces_jsonl.write_text(
        json.dumps(
            {
                "apphub_application_id": "kyc-app",
                "final_response": "ok",
                "judge_ordinal_score": 4,
                "retrieved_context": "ctx",
                "trace_id": "tr-1",
                "user_prompt": "verify",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    xfer_sql = tmp_path / "handoff_xfer.sql"
    sme_out = tmp_path / "sme_pack"
    sealed_key = tmp_path / "sealed_key.json"

    probe = f"""
import argparse, io, json, pathlib, sys
from contextlib import redirect_stdout

sys.modules["sqlglot"] = None

from bq_eval.cli.app import main
from bq_eval.cli.capacity_cmd import build_capacity_export_envelope

def _run(argv):
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = main(argv)
    assert rc == 0, (argv, rc, buf.getvalue())
    return buf.getvalue()

for mode in ("silver", "regional-eval", "gold-hub", "gold"):
    out = _run(["bootstrap", "--mode", mode, "--project-id", "demo-proj"])
    assert "PASS" in out, (mode, out)

xfer_out = _run([
    "transfer-handoff",
    "--source-region", "us-central1",
    "--from-time", "2026-11-25T09:00:00Z",
    "--to-time", "2026-11-25T11:00:00Z",
    "--source-project", "demo-region",
    "--hub-project", "demo-hub",
    "--sql-out", {str(xfer_sql)!r},
])
assert "BQ Eval Hub Transfer Plan" in xfer_out
assert pathlib.Path({str(xfer_sql)!r}).stat().st_size > 0

assert "AI.GENERATE_TABLE" in _run(["judge-sql", "--project-id", "demo-proj"])
assert "AI.EVALUATE_AGENT" in _run([
    "judge-sql", "--engine", "evaluate-agent", "--project-id", "demo-proj"
])

sme_out_txt = _run([
    "sme-kit", "export",
    "--traces-jsonl", {str(traces_jsonl)!r},
    "--out-dir", {str(sme_out)!r},
    "--sealed-key-out", {str(sealed_key)!r},
    "--min-cases", "1",
])
assert "sealed_key_sha256" in json.loads(sme_out_txt)
assert pathlib.Path({str(sealed_key)!r}).is_file()

{_PRODUCT_CLI_CAP_STUB}

cap_args = argparse.Namespace(
    corpus="m2-live",
    scenario_file=None,
    project_id="demo-proj",
    dataset_id="agent_eval",
    silver_open_dataset="silver_open",
    gold_handoff_dataset=None,
    prefer_staged=False,
    model=None,
    provisioned_gsus=4,
    reserved_fixed_cost_usd=None,
    reserved_pt_capacity_tokens=None,
    safety_headroom=0.85,
    max_hours=168,
)
env = build_capacity_export_envelope(cap_args, query_runner=_stub_query_runner)
assert env.schema_version == "1.3"
assert env.corpus_id == "bigquery:demo-proj.agent_eval"

assert sys.modules["sqlglot"] is None
leaked = sorted(
    m for m in sys.modules
    if m.startswith(("bq_eval.demo", "bq_eval.runner"))
)
assert not leaked, f"Leaked optional modules: {{leaked}}"
print("PRODUCT_CLI_OK")
"""
    res = _run_subprocess_script(probe)
    assert res.returncode == 0, f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
    assert res.stdout.strip() == "PRODUCT_CLI_OK"


@pytest.mark.unit
@pytest.mark.parametrize(
    "argv",
    [
        ["demo"],
        ["loadgen"],
        ["serve"],
        ["capacity-export", "--corpus", "m2-live"],
    ],
)
def test_demo_commands_fail_with_single_sentence_naming_extra(argv: list[str]) -> None:
    """Demo commands fail cleanly with one sentence naming the `demo` extra when `sqlglot` is absent."""
    probe = (
        "import sys\n"
        "sys.modules['sqlglot'] = None\n"
        "from bq_eval.cli.app import main\n"
        f"raise SystemExit(main({argv!r}))\n"
    )
    res = _run_subprocess_script(probe)
    assert res.returncode == 2, f"Expected exit 2 for {argv}, got {res.returncode}:\n{res.stderr}"
    assert "Traceback" not in res.stderr
    lines = [line for line in res.stderr.splitlines() if line.strip()]
    assert len(lines) == 1, f"Expected one clear error sentence, got {lines!r}"
    assert "demo" in lines[0]
    assert "bq-eval[demo]" in lines[0]
