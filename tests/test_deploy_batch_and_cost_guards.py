"""Bootstrap batching & Provisioned Throughput committed-cost double-count guard tests."""

from __future__ import annotations

import json
import subprocess
from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.cli.bootstrap_cmd import _run_gcp_dry_run
from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import OTelGenAISpanRecord, ServingTrafficType
from bq_eval.core.engine.cost import compute_span_cost_usd
from bq_eval.core.engine.sql_text import split_sql_statements
from bq_eval.core.engine.summary_rows import parse_required_int
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from bq_eval.deploy.engine.bq_client import (
    BootstrapApplyOptions,
    CliProcessHooks,
    _apply_dataset_routine_authorizations,
    apply_bootstrap_statements,
    batch_bootstrap_statements,
    bq_cli_query_runner,
)

pytestmark = pytest.mark.unit


def test_bootstrap_batching_reduces_spawns_and_pt_committed_cost_guard() -> None:
    """Topological bootstrap batching compacts `silver`/`gold` into 3-5 scripts and `cost.py` guards PT double-counts."""
    silver_cfg = DeploySettings(mode="silver", project_id="demo-proj")
    gold_cfg = DeploySettings(mode="gold", project_id="demo-proj")
    _, silver_stmts = validate_bootstrap_offline(silver_cfg)
    _, gold_stmts = validate_bootstrap_offline(gold_cfg)

    silver_batches = batch_bootstrap_statements(silver_stmts)
    gold_batches = batch_bootstrap_statements(gold_stmts)
    assert [name for name, _, _ in silver_batches] == [
        "silver_base",
        "silver_shape3",
        "silver_routines",
    ]
    assert [name for name, _, _ in gold_batches] == [
        "silver_base",
        "silver_shape3",
        "silver_routines",
        "gold_core",
        "gold_summary_and_finops",
    ]
    assert sum(len(lbls) for _, lbls, _ in gold_batches) == len(gold_stmts)
    assert all(len(sql.encode("utf-8")) <= 512_000 for _, _, sql in gold_batches)
    comment_batches = batch_bootstrap_statements(
        [("c#1", "SELECT 1 -- trailing comment"), ("c#2", "SELECT 2")]
    )
    assert len(split_sql_statements(comment_batches[0][2])) == 2

    apply_calls: list[str] = []

    def _run_with_empty_shape3(
        cmd: list[str], **kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        sql_in = str(kwargs.get("input", ""))
        apply_calls.append(sql_in)
        if sql_in.startswith("CREATE EXTERNAL TABLE"):
            return subprocess.CompletedProcess(
                args=cmd,
                returncode=1,
                stdout="",
                stderr="Cannot query hive partitioned data without any associated files.",
            )
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

    assert (
        apply_bootstrap_statements(
            gold_cfg,
            gold_stmts,
            options=BootstrapApplyOptions(
                apply_silver_routine_auth=False,
                hooks=CliProcessHooks(
                    which_fn=lambda _: "/usr/bin/bq",
                    run_cmd=_run_with_empty_shape3,
                ),
            ),
        )
        == []
    )
    assert len(apply_calls) == 6
    assert (
        "CREATE TABLE IF NOT EXISTS `demo-proj.silver_restricted.shape3_payloads`" in apply_calls[2]
    )

    fail_fast_calls: list[str] = []

    def _fail_first_batch(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        fail_fast_calls.append(str(kwargs.get("input", "")))
        return subprocess.CompletedProcess(args=cmd, returncode=1, stdout="", stderr="boom")

    errs = apply_bootstrap_statements(
        gold_cfg,
        gold_stmts,
        options=BootstrapApplyOptions(
            apply_silver_routine_auth=False,
            hooks=CliProcessHooks(
                which_fn=lambda _: "/usr/bin/bq",
                run_cmd=_fail_first_batch,
            ),
        ),
    )
    assert len(fail_fast_calls) == 1
    assert len(errs) == 1 and "silver_base" in errs[0]

    dry_calls: list[str] = []

    def _record_dry_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        dry_calls.append(str(kwargs.get("input", "")))
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

    dry_errs = _run_gcp_dry_run(
        gold_cfg,
        gold_stmts,
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=_record_dry_run,
    )
    assert dry_errs == []
    assert 3 <= len(dry_calls) <= 5

    t0 = datetime(2026, 11, 22, 12, 0, 0, tzinfo=UTC)
    pt_span = OTelGenAISpanRecord(
        trace_id="tr-pt-guard",
        span_id="sp-pt-guard",
        start_time=t0,
        end_time=t0 + timedelta(seconds=1),
        latency_ms=1000.0,
        model_name="gemini-3.8-flash",
        input_tokens=100_000,
        output_tokens=5_000,
        serving_traffic_type=ServingTrafficType.PROVISIONED_THROUGHPUT,
    )
    paygo_span = pt_span.model_copy(update={"serving_traffic_type": ServingTrafficType.STANDARD})
    assert compute_span_cost_usd(pt_span) > 0.0
    assert compute_span_cost_usd(pt_span, include_committed_list_equivalent=False) == 0.0
    assert compute_span_cost_usd(
        paygo_span, include_committed_list_equivalent=False
    ) == pytest.approx(compute_span_cost_usd(paygo_span), abs=1e-12)
    bad_pt_span = pt_span.model_copy(update={"model_name": "unknown-model-sku"})
    with pytest.raises(ValueError, match="Unknown model_name"):
        compute_span_cost_usd(bad_pt_span, include_committed_list_equivalent=False)


def test_query_runner_sets_max_rows() -> None:
    """`bq_cli_query_runner` passes `--max_rows`, fails on truncation/error, and `parse_required_int` preserves >2^53."""
    seen_cmds: list[list[str]] = []

    def _ok(cmd: list[str], **_kw: object) -> subprocess.CompletedProcess[str]:
        seen_cmds.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, json.dumps([{"x": "1"}, {"x": "2"}]), "")

    runner = bq_cli_query_runner(
        "demo-proj",
        max_rows=5,
        hooks=CliProcessHooks(which_fn=lambda _: "/usr/bin/bq", run_cmd=_ok),
    )
    rows = runner("SELECT 1")
    assert len(rows) == 2 and "--max_rows=5" in seen_cmds[0]
    trunc_runner = bq_cli_query_runner(
        "demo-proj",
        max_rows=5,
        hooks=CliProcessHooks(
            which_fn=lambda _: "/usr/bin/bq",
            run_cmd=lambda c, **_k: subprocess.CompletedProcess(
                c, 0, json.dumps([{"x": i} for i in range(5)]), ""
            ),
        ),
    )
    with pytest.raises(RuntimeError, match="max_rows=5"):
        trunc_runner("SELECT 1")
    fail_runner = bq_cli_query_runner(
        "demo-proj",
        hooks=CliProcessHooks(
            which_fn=lambda _: "/usr/bin/bq",
            run_cmd=lambda c, **_k: subprocess.CompletedProcess(c, 1, "", "bad sql"),
        ),
    )
    with pytest.raises(OSError, match="BigQuery query failed"):
        fail_runner("SELECT 1")
    assert parse_required_int("9007199254740993") == 9007199254740993


def test_reauthorises_after_failed_batch() -> None:
    """Failed Gold batch still re-authorizes Silver routines, rejects non-external errors, guards malformed JSON."""
    stmts = [
        (
            "silver/spans.sql#1",
            "CREATE OR REPLACE TABLE FUNCTION `demo-proj.silver_internal.spans`(a TIMESTAMP, b TIMESTAMP) AS (SELECT 1)",
        ),
        (
            "silver/shape3.sql#1",
            "CREATE EXTERNAL TABLE IF NOT EXISTS `demo-proj.silver_restricted.shape3_payloads` OPTIONS (uris=['gs://b/p/*'])",
        ),
        (
            "gold/regional/eval_gates.sql#1",
            "CREATE OR REPLACE VIEW `demo-proj.agent_eval.v_broken` AS SELECT 1",
        ),
    ]
    auth_calls: list[list[str]] = []

    def _run_fail_gold(cmd: list[str], **kw: object) -> subprocess.CompletedProcess[str]:
        sql_in = str(kw.get("input", ""))
        if cmd[:3] == ["/usr/bin/bq", "show", "--format=prettyjson"]:
            auth_calls.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, '{"etag":"e-tag-1","access":[]}', "")
        if cmd[:2] == ["/usr/bin/bq", "update"]:
            auth_calls.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, "", "")
        return subprocess.CompletedProcess(
            cmd, 1 if "v_broken" in sql_in else 0, "", "gold boom" if "v_broken" in sql_in else ""
        )

    errs = apply_bootstrap_statements(
        DeploySettings(mode="gold", project_id="demo-proj"),
        stmts,
        options=BootstrapApplyOptions(
            apply_silver_routine_auth=True,
            hooks=CliProcessHooks(which_fn=lambda _: "/usr/bin/bq", run_cmd=_run_fail_gold),
        ),
    )
    assert any("gold boom" in e for e in errs) and any(
        c[:2] == ["/usr/bin/bq", "update"] for c in auth_calls
    )
    ext_errs = apply_bootstrap_statements(
        DeploySettings(mode="silver", project_id="demo-proj"),
        stmts[:2],
        options=BootstrapApplyOptions(
            apply_silver_routine_auth=False,
            hooks=CliProcessHooks(
                which_fn=lambda _: "/usr/bin/bq",
                run_cmd=lambda c, **kw: subprocess.CompletedProcess(
                    c,
                    1 if "CREATE EXTERNAL TABLE" in str(kw.get("input", "")) else 0,
                    "",
                    "not an external table",
                ),
            ),
        ),
    )
    assert any("not an external table" in e for e in ext_errs)
    bad_err = _apply_dataset_routine_authorizations(
        "demo-proj",
        {"obs_traces": (("demo-proj", "silver_internal", "spans"),)},
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda c, **_k: subprocess.CompletedProcess(c, 0, "not-json", ""),
    )
    assert any("invalid JSON" in e for e in bad_err)
