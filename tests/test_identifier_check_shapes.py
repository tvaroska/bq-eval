"""Unit tests for `AC-6`, `AC-8`, `ARCH-005`, `ARCH-016`, `ARCH-019`, and timed GCP auth (`H-1`)."""

from __future__ import annotations

import json
import subprocess
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from pydantic import ValidationError

from bq_eval.cli import server as cli_server
from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.engine.sql_read_set import extract_statement_read_write
from bq_eval.deploy.engine.bootstrap import _validate_backtick_identifiers
from bq_eval.deploy.engine.bq_client import (
    CliProcessHooks,
    _apply_dataset_routine_authorizations,
    obtain_gcp_access_token,
)
from bq_eval.deploy.engine.silver_deploy import build_silver_routine_authorizations

pytestmark = pytest.mark.unit


def test_ac6_identifier_check_catches_split_backticks_unquoted_and_execute_immediate() -> None:
    """`AC-6`: Reject split-backtick, unquoted 4-part, schema >2-part, and dynamic `EXECUTE IMMEDIATE` refs."""
    assert _validate_backtick_identifiers("s1", "SELECT * FROM `p`.`a`.`b`.`c`")
    assert _validate_backtick_identifiers("s2", "SELECT * FROM my-proj.a.b.c")
    assert _validate_backtick_identifiers("s3", "SELECT * FROM my_proj.a.b.c")
    assert _validate_backtick_identifiers("s4", "CREATE SCHEMA IF NOT EXISTS `p`.`other`.`ds`")
    assert _validate_backtick_identifiers("s5", "CREATE SCHEMA IF NOT EXISTS p.other.ds")
    assert _validate_backtick_identifiers("s6", "EXECUTE IMMEDIATE 'SELECT * FROM `p.a.b.c`'")
    assert _validate_backtick_identifiers(
        "s7", "EXECUTE IMMEDIATE CONCAT('SELECT * FROM ', '`p`.`a`.`b`.`c`')"
    )
    assert _validate_backtick_identifiers("s8", "SELECT * FROM ` demo .ds.tbl`")

    # Single-part column aliases with whitespace, INFORMATION_SCHEMA, allowed lakehouse, and struct paths stay valid.
    assert not _validate_backtick_identifiers("ok1", "SELECT 1 AS `my col` FROM `p.ds.tbl`")
    assert not _validate_backtick_identifiers("ok2", "SELECT a.b.c.d FROM `p.ds.tbl`")
    assert not _validate_backtick_identifiers(
        "ok3", "SELECT * FROM `p.region-us.INFORMATION_SCHEMA.JOBS_BY_PROJECT`"
    )
    assert not _validate_backtick_identifiers(
        "ok4",
        "SELECT * FROM `p.aws_glue.bronze.spans`",
        allowed_four_part=frozenset({"p.aws_glue.bronze.spans"}),
    )


def test_ac8_read_set_handles_execute_immediate_truncate_drop_and_subquery_alias_scopes() -> None:
    """`AC-8`: `sql_read_set` parses `EXECUTE IMMEDIATE`, writes on TRUNCATE/DROP, and scoped aliases."""
    rw_exec = extract_statement_read_write(
        "CREATE OR REPLACE PROCEDURE `p.agent_eval.p1`() BEGIN "
        "EXECUTE IMMEDIATE 'INSERT INTO `p.agent_eval_internal.eval_results` "
        "SELECT * FROM `p.silver_restricted.traces`'; END",
        project_id="p",
    )
    assert "p.agent_eval_internal.eval_results" in rw_exec.writes
    assert "p.silver_restricted.traces" in rw_exec.reads

    rw_trunc = extract_statement_read_write(
        "TRUNCATE TABLE `p.agent_eval.old_tbl`",
        project_id="p",
    )
    assert rw_trunc.writes == frozenset({"p.agent_eval.old_tbl"})
    assert rw_trunc.reads == frozenset()

    rw_drop = extract_statement_read_write(
        "DROP TABLE IF EXISTS `p.agent_eval.stale_tbl`",
        project_id="p",
    )
    assert rw_drop.writes == frozenset({"p.agent_eval.stale_tbl"})
    assert rw_drop.reads == frozenset()

    # Subquery alias `silver_restricted` must not mask an outer 2-part read `silver_restricted.traces`.
    rw_scope = extract_statement_read_write(
        "SELECT (SELECT COUNT(*) FROM `p.agent_eval.ok_tbl` AS silver_restricted), t.x "
        "FROM silver_restricted.traces AS t",
        project_id="p",
    )
    assert "p.silver_restricted.traces" in rw_scope.reads


def test_arch005_and_arch019_dotted_bronze_guards_and_explicit_routine_auth() -> None:
    """`ARCH-005` rejects hyphenated project-ID Bronze paths; `ARCH-019` emits dotted paths explicitly."""
    with pytest.raises(ValidationError, match=r"catalog\.namespace"):
        DeploySettings(traces_dataset_id="other-proj.obs_traces")
    with pytest.raises(ValidationError, match=r"catalog\.namespace"):
        DeploySettings(logs_dataset_id="other-proj.obs_logs")

    cfg = DeploySettings(project_id="demo-proj", traces_dataset_id="aws_glue_catalog.otel_bronze")
    auth_map = build_silver_routine_authorizations(cfg)
    assert "aws_glue_catalog.otel_bronze" in auth_map
    assert ("demo-proj", "silver_internal", "spans") in auth_map["aws_glue_catalog.otel_bronze"]

    errs = _apply_dataset_routine_authorizations(
        "demo-proj",
        {"aws_glue_catalog.otel_bronze": auth_map["aws_glue_catalog.otel_bronze"]},
        which_fn=lambda _: "/usr/bin/bq",
        run_cmd=lambda *a, **kw: subprocess.CompletedProcess(a[0], 0, "", ""),
    )
    assert errs and "aws_glue_catalog.otel_bronze" in errs[0]


def test_arch016_server_returns_500_without_leaking_oserror_text(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`ARCH-016`: `OSError` in workbench routes returns HTTP 500 with a fixed message (no path leak)."""
    missing_file = tmp_path / "secret_dir" / "missing_scenario.json"
    server = cli_server.create_workbench_server(
        host="127.0.0.1",
        port=0,
        corpus="retail-2app",
        scenario_file=missing_file,
    )
    monkeypatch.setattr(
        server,
        "get_artifacts",
        lambda _corpus: (_ for _ in ()).throw(OSError(f"No such file: {missing_file}")),
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        raw_host, port = server.server_address[:2]
        host = raw_host.decode("ascii") if isinstance(raw_host, bytes) else raw_host
        base = f"http://{host}:{port}"
        for path in ("/index.html", "/api/v1/demo"):
            with pytest.raises(urllib.error.HTTPError) as exc_info:
                opener.open(f"{base}{path}", timeout=30)
            assert exc_info.value.code == 500
            body = json.loads(exc_info.value.read().decode("utf-8"))
            assert body == {"error": "Internal server error."}
            assert "secret_dir" not in json.dumps(body)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_gcp_access_token_helper_enforces_timeout_on_gcloud_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`H-1`: `obtain_gcp_access_token` falls back to `gcloud` with an explicit timeout."""
    import sys

    monkeypatch.setitem(sys.modules, "google.auth", None)
    seen_timeouts: list[object] = []

    def _fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        seen_timeouts.append(kwargs.get("timeout"))
        return subprocess.CompletedProcess(cmd, 0, "tok-123\n", "")

    tok = obtain_gcp_access_token(
        timeout_s=15.0,
        hooks=CliProcessHooks(which_fn=lambda _: "/usr/bin/gcloud", run_cmd=_fake_run),
    )
    assert tok == "tok-123"
    assert seen_timeouts == [15.0]
