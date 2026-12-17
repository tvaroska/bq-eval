"""Tests for the two-project region-to-hub live proof driver, Ports, and receipt validator."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import TRANSFERRED_HANDOFF_TABLES
from bq_eval.core.engine.handoff_parity import ViewQueryData, compare_hub_and_region_view
from bq_eval.core.engine.live_proof_seed import (
    CALIBRATED_APP_ID,
    FREE_TEXT_SENTINEL_EMAIL,
    FREE_TEXT_SENTINEL_SENTENCE,
    UNCALIBRATED_APP_ID,
    build_live_bronze_table_rows,
    build_region_proof_seed,
)
from bq_eval.deploy.engine.bq_client import CliProcessHooks
from bq_eval.deploy.engine.region_hub_proof import (
    DEFAULT_RECEIPT_REL_PATH,
    RegionHubProofError,
    run_region_hub_proof,
    validate_region_hub_receipt,
)
from bq_eval.deploy.engine.region_hub_proof_cli import (
    DRIVER_LABEL_KEY,
    DRIVER_LABEL_VALUE,
    BigQueryCliProofAdapter,
    RegionHubProofConfig,
)
from bq_eval.deploy.engine.region_hub_proof_ddl import (
    deploy_settings_for,
    normalize_bq_seed_row,
    parse_bq_json_output,
)
from scripts.run_region_hub_live_proof import (
    REPO_ROOT,
    OfflineRunnerProofAdapter,
    collect_provenance,
    main,
)


def _ok_proc(cmd: list[str], stdout: str = "") -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")


def _err_proc(cmd: list[str], stderr: str) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(cmd, 1, stdout="", stderr=stderr)


def _fake_batch_row(sql: str) -> dict[str, object]:
    is_gcs = "-gcs'" in sql
    return {
        "source_region": "us-central1",
        "batch_id": "xfer-us-central1-proof01-gcs" if is_gcs else "xfer-us-central1-proof01-same",
        "window_from_time": "2026-11-25T09:00:00+00:00",
        "window_to_time": "2026-11-25T11:00:00+00:00",
        "watermark_from_time": "1970-01-01T00:00:00+00:00",
        "watermark_to_time": "2026-11-25T10:06:00+00:00",
        "transport_mode": "gcs_bridge" if is_gcs else "bq_same_location",
        "trace_eval_count": 9,
        "outcome_count": 3,
        "outcome_trace_count": 9,
        "eval_verdict_count": 8,
        "sme_label_count": 37,
        "bq_query_job_count": 1,
        "tombstone_count": 0,
        "staging_run_count": 2,
        "open_waterfall_count": 9,
        "open_kpi_count": 2,
        "manifest_sha256": "a" * 64,
        "transferred_at": "2026-11-25T11:01:00+00:00",
    }


@dataclass
class _FakeCloudCli:
    """Deterministic fake `bq`/`gcloud` command runner for unit tests."""

    existing_datasets: Mapping[str, dict[str, str]] = field(default_factory=dict)
    bucket_labels: dict[str, dict[str, str]] = field(default_factory=dict)
    fail_step5_transfer: bool = False
    impersonate_fail_times: int = 0
    iam_binding_fail_times: int = 0
    transfer_fail_times: int = 0
    plan_error_view: str | None = None
    datasets: dict[str, dict[str, str]] = field(init=False)
    commands: list[list[str]] = field(default_factory=list, init=False)
    sql_inputs: list[tuple[list[str], str]] = field(default_factory=list, init=False)
    _imp_attempts: int = field(default=0, init=False)
    _iam_binding_attempts: int = field(default=0, init=False)
    _xfer_attempts: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        self.datasets = {k: dict(v) for k, v in self.existing_datasets.items()}
        self.bucket_labels = {k: dict(v) for k, v in self.bucket_labels.items()}

    def hooks(self) -> CliProcessHooks:
        return CliProcessHooks(which_fn=lambda name: name, run_cmd=self.run)

    def _handle_bq_show(self, cmd: list[str]) -> subprocess.CompletedProcess[str]:
        target = cmd[-1]
        if target not in self.datasets:
            return _err_proc(cmd, f"BigQuery error: Not found: Dataset {target}")
        return _ok_proc(
            cmd, json.dumps({"labels": self.datasets[target], "access": [], "etag": "etag-1"})
        )

    def _handle_impersonated_query(
        self,
        cmd: list[str],
        sql: str,
    ) -> subprocess.CompletedProcess[str]:
        if "agent_eval_internal.eval_results" in sql or "silver_restricted.events" in sql:
            return _err_proc(cmd, "BigQuery error: Access Denied: Permission denied on dataset")
        if sql.lstrip().startswith("SELECT ") and "MAX(watermark_to_time)" in sql:
            return _ok_proc(cmd, json.dumps([{"watermark_to_time": None}]))
        if sql.lstrip().startswith("SELECT * FROM ") and "gold_handoff_batches" in sql:
            return _ok_proc(cmd, json.dumps([_fake_batch_row(sql)]))
        if self.fail_step5_transfer:
            return _err_proc(cmd, "BigQuery error: Invalid query in transfer script")
        self._xfer_attempts += 1
        if self._xfer_attempts <= self.transfer_fail_times:
            return _err_proc(cmd, "BigQuery error: Access Denied (IAM propagating)")
        return _ok_proc(cmd, "[]")

    def _handle_bq_query(self, cmd: list[str], sql: str) -> subprocess.CompletedProcess[str]:
        if any(arg.startswith("--oauth_access_token=") for arg in cmd):
            return self._handle_impersonated_query(cmd, sql)
        if (
            self.plan_error_view
            and sql.lstrip().startswith("SELECT * FROM ")
            and f".{self.plan_error_view}`" in sql
        ):
            return _err_proc(cmd, "BigQuery error: Resources exceeded during query plan")
        canned: list[tuple[bool, object]] = [
            ("INFORMATION_SCHEMA.TABLES" in sql, [{"cnt": "0"}]),
            (
                "gold_handoff_staging_runs" in sql,
                [{"source_region": "us-central1", "run_status": "SUCCEEDED"}],
            ),
            ("COUNTIF(" in sql and "AS row_count" in sql, [{"row_count": "0"}]),
            ("COUNT(" in sql and "AS row_count" in sql, [{"row_count": "3"}]),
            (
                "workflow_events_app" in sql,
                [{"payload_json": json.dumps({"feedback_reason": FREE_TEXT_SENTINEL_SENTENCE})}],
            ),
            (
                "agent_eval_handoff.gold_handoff_" in sql,
                [{"source_region": "us-central1", "event_id": "ev-1"}],
            ),
            (
                "SELECT * FROM `" in sql,
                [
                    {
                        "source_region": "us-central1",
                        "apphub_application_id": CALIBRATED_APP_ID,
                        "total_traces": "9",
                    }
                ],
            ),
        ]
        for matched, rows in canned:
            if matched:
                return _ok_proc(cmd, json.dumps(rows))
        return _ok_proc(cmd, "[]")

    def _handle_bq(self, cmd: list[str], sql: str) -> subprocess.CompletedProcess[str]:
        sub = next((p for p in cmd[1:] if not p.startswith("--")), "")
        if sub == "show":
            return self._handle_bq_show(cmd)
        if sub == "mk":
            self.datasets[cmd[-1]] = {DRIVER_LABEL_KEY: DRIVER_LABEL_VALUE}
            return _ok_proc(cmd)
        if sub == "update":
            for part in cmd:
                if part.startswith("--set_label="):
                    k, v = part.split("=", 1)[1].split(":", 1)
                    self.datasets.setdefault(cmd[-1], {})[k] = v
            return _ok_proc(cmd)
        if sub == "rm":
            self.datasets.pop(cmd[-1], None)
            return _ok_proc(cmd)
        if sub == "query":
            return self._handle_bq_query(cmd, sql)
        return _ok_proc(cmd)

    def _handle_gcloud(self, cmd: list[str]) -> subprocess.CompletedProcess[str]:
        if cmd[1:4] == ["config", "get-value", "account"]:
            return _ok_proc(cmd, "operator-caller@example.invalid\n")
        if cmd[1:3] == ["projects", "add-iam-policy-binding"]:
            self._iam_binding_attempts += 1
            if self._iam_binding_attempts <= self.iam_binding_fail_times:
                return _err_proc(
                    cmd,
                    "ERROR: INVALID_ARGUMENT: Service account bq-eval-xfer@example.invalid does not exist.",
                )
        elif cmd[1:3] == ["auth", "print-access-token"]:
            self._imp_attempts += 1
            if self._imp_attempts <= self.impersonate_fail_times:
                return _err_proc(cmd, "ERROR: PERMISSION_DENIED: Caller lacks tokenCreator")
            return _ok_proc(cmd, "fake-impersonated-token\n")
        elif cmd[1:3] == ["storage", "buckets"] and len(cmd) >= 5:
            bname = cmd[4].removeprefix("gs://")
            if cmd[3] == "create":
                self.bucket_labels.setdefault(bname, {})
            elif cmd[3] == "update":
                self.bucket_labels.setdefault(bname, {})[DRIVER_LABEL_KEY] = DRIVER_LABEL_VALUE
            elif cmd[3] == "describe":
                return _ok_proc(cmd, json.dumps({"labels": self.bucket_labels.get(bname, {})}))
        return _ok_proc(cmd)

    def run(self, *args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        cmd = [str(x) for x in args[0]] if args and isinstance(args[0], (list, tuple)) else []
        sql = str(kwargs.get("input") or "")
        self.commands.append(cmd)
        if sql:
            self.sql_inputs.append((cmd, sql))
        if not cmd:
            return _ok_proc(cmd)
        if cmd[0] == "bq":
            return self._handle_bq(cmd, sql)
        if cmd[0] == "gcloud":
            return self._handle_gcloud(cmd)
        return _ok_proc(cmd)


@pytest.mark.unit
def test_shared_seed_and_parity_helpers() -> None:
    """Shared seed covers two apps, calibration split, and free-text sentinel; parity helper diffs cleanly."""
    seed = build_region_proof_seed("us-central1")
    apps = {sp.resolved_application_id for sp in seed.spans}
    assert apps == {CALIBRATED_APP_ID, UNCALIBRATED_APP_ID}
    assert any(sp.rule0_pass for sp in seed.spans)
    assert any(not sp.rule0_pass for sp in seed.spans)
    sme_apps = {str(r["apphub_application_id"]) for r in seed.table_rows["agent_eval.sme_labels"]}
    assert sme_apps == {CALIBRATED_APP_ID}
    assert FREE_TEXT_SENTINEL_EMAIL in seed.free_text_sentinel

    # Verify live BigQuery seed rows match DDL columns and JSON column normalization.
    bronze = build_live_bronze_table_rows(seed, landing_place="proj.obs_traces._AllSpans")
    span0 = bronze["obs_traces._AllSpans"][0]
    assert "apphub.application.id" in span0["resource"]["attributes"]  # type: ignore[index]
    assert "bq_eval.traffic_type" in span0["attributes"]  # type: ignore[operator]
    app0 = bronze["silver_ref.app_registry"][0]
    assert "apphub_application_id" in app0
    assert "cost_center" not in app0
    assert "autonomy_tier" not in app0
    assert app0["allowed_landing_places"] == ["proj.obs_traces._AllSpans"]
    thr0 = bronze["agent_eval.workload_thresholds"][0]
    assert "storage_usd_per_outcome" in thr0
    assert "storage_cost_usd_per_outcome" not in thr0
    assert "updated_at" in thr0
    job0 = bronze["agent_eval.bq_query_jobs"][0]
    assert "created_at" in job0
    assert "creation_time" not in job0
    wf0 = normalize_bq_seed_row(seed.table_rows["silver_internal.workflow_events_sor"][0])
    assert isinstance(wf0["payload_json"], dict)
    assert wf0["payload_json"]["outcome_status"] == "succeeded"
    sme0 = seed.table_rows["agent_eval.sme_labels"][0]
    assert {"rater_id", "rule0_pass", "human_pass", "judge_pass"}.issubset(sme0)
    assert parse_bq_json_output('RequestsDependencyWarning: urllib3\n[{"cnt": "1"}]\n') == [
        {"cnt": "1"}
    ]

    eq = compare_hub_and_region_view(
        "v_demo",
        source_region="us-central1",
        hub=ViewQueryData(
            columns=("source_region", "app", "n", "staged_at"),
            rows=[{"source_region": "us-central1", "app": "a", "n": "10", "staged_at": "t1"}],
        ),
        region=ViewQueryData(columns=("app", "n"), rows=[{"app": "a", "n": 10}]),
    )
    assert eq.status == "equal"

    diff = compare_hub_and_region_view(
        "v_demo",
        source_region="us-central1",
        hub=ViewQueryData(
            columns=("source_region", "app", "n"),
            rows=[{"source_region": "us-central1", "app": "a", "n": 11}],
        ),
        region=ViewQueryData(columns=("app", "n"), rows=[{"app": "a", "n": 10}]),
    )
    assert diff.status == "different"
    assert diff.diff_columns == ("n",)

    empty_eq = compare_hub_and_region_view(
        "v_empty",
        source_region="us-central1",
        hub=ViewQueryData(columns=(), rows=[]),
        region=ViewQueryData(columns=(), rows=[]),
    )
    assert empty_eq.status == "equal"
    assert empty_eq.reason == "both_empty"

    empty_mismatch = compare_hub_and_region_view(
        "v_empty",
        source_region="us-central1",
        hub=ViewQueryData(columns=(), rows=[]),
        region=ViewQueryData(columns=("app",), rows=[{"app": "a"}]),
    )
    assert empty_mismatch.status == "different"
    assert empty_mismatch.reason == "row_count_mismatch"


def _assert_happy_path_cli_invariants(
    fake: _FakeCloudCli,
    raw_receipt: str,
    log_path: Path,
) -> None:
    assert any(cmd[:4] == ["gcloud", "iam", "service-accounts", "create"] for cmd in fake.commands)
    assert any(
        cmd[:4] == ["gcloud", "iam", "service-accounts", "add-iam-policy-binding"]
        and "--role=roles/iam.serviceAccountTokenCreator" in cmd
        for cmd in fake.commands
    )
    assert "operator-caller@example.invalid" not in raw_receipt
    assert "operator-caller@example.invalid" not in log_path.read_text(encoding="utf-8")
    assert any(
        cmd[:3] == ["gcloud", "auth", "print-access-token"]
        and any(arg.startswith("--impersonate-service-account=") for arg in cmd)
        for cmd in fake.commands
    )
    assert any(
        cmd[0] == "bq" and any(arg.startswith("--oauth_access_token=") for arg in cmd)
        for cmd in fake.commands
    )
    assert any(cmd[:4] == ["gcloud", "storage", "buckets", "create"] for cmd in fake.commands)
    assert any(cmd[:4] == ["gcloud", "storage", "buckets", "delete"] for cmd in fake.commands)

    # Explicit Bronze DDL runs BEFORE regional-eval deploy, and `bq load` never uses `--autodetect`.
    bronze_ddl_idxs = [
        idx
        for idx, (_, sql) in enumerate(fake.sql_inputs)
        if sql.lstrip().startswith("CREATE TABLE IF NOT EXISTS")
        and ("._AllSpans`" in sql or "._AllLogs`" in sql)
    ]
    deploy_idxs = [
        idx
        for idx, (_, sql) in enumerate(fake.sql_inputs)
        if "CREATE OR REPLACE TABLE FUNCTION" in sql
    ]
    assert len(bronze_ddl_idxs) == 2
    assert deploy_idxs and max(bronze_ddl_idxs) < min(deploy_idxs)
    load_cmds = [
        cmd for cmd in fake.commands if len(cmd) >= 2 and cmd[0] == "bq" and cmd[1] == "load"
    ]
    assert load_cmds
    assert all("--noreplace" in cmd and "--autodetect" not in cmd for cmd in load_cmds)
    assert any("unit_entitlements" in sql and "SESSION_USER()" in sql for _, sql in fake.sql_inputs)

    # Negative access checks and GCS bridge export both bill hub_project (zero region IAM).
    neg_cmds = [
        cmd
        for cmd, sql in fake.sql_inputs
        if any(arg.startswith("--oauth_access_token=") for arg in cmd)
        and ("agent_eval_internal.eval_results" in sql or "silver_restricted.events" in sql)
    ]
    assert len(neg_cmds) == 2
    assert all("--project_id=hub-project-example" in cmd for cmd in neg_cmds)
    export_cmds = [cmd for cmd, sql in fake.sql_inputs if "EXPORT DATA OPTIONS" in sql]
    assert export_cmds
    assert all("--project_id=hub-project-example" in cmd for cmd in export_cmds)


@pytest.mark.unit
def test_fake_cli_happy_path_deploy_grants_impersonation_negative_checks_and_teardown(
    tmp_path: Path,
) -> None:
    """Fake CLI verifies deploy, grants, impersonated transfer, negative checks, plan_error handling, and teardown."""
    fake = _FakeCloudCli(plan_error_view="v_hub_handoff_health")
    receipt_path = tmp_path / "region_hub_live_receipt.json"
    log_path = tmp_path / "live_run.log"
    cfg = RegionHubProofConfig(
        region_project="region-project-example",
        hub_project="hub-project-example",
        location="US",
        source_region="us-central1",
        receipt_out=receipt_path,
        log_out=log_path,
    )
    adapter = BigQueryCliProofAdapter(config=cfg, hooks=fake.hooks(), sleep_fn=lambda _: None)
    provenance = collect_provenance()
    receipt = run_region_hub_proof(cfg, adapter, provenance=provenance)
    adapter.flush_log()

    assert receipt_path.is_file()
    assert (tmp_path / "SHA256SUMS").is_file()
    assert log_path.is_file()
    raw_receipt = receipt_path.read_text(encoding="utf-8")
    assert "region-project-example" not in raw_receipt
    assert "hub-project-example" not in raw_receipt
    assert "iam.gserviceaccount.com" not in raw_receipt
    assert "gs://" not in raw_receipt

    errors = validate_region_hub_receipt(receipt, current_sql_hashes=provenance.sql_file_sha256)
    assert not errors, errors

    _assert_happy_path_cli_invariants(fake, raw_receipt, log_path)

    neg = receipt["negative_checks"]
    assert isinstance(neg, Mapping)
    assert neg["status"] == "verified"
    assert neg["region_gold"]["denied"] is True
    assert neg["region_gold"]["error_class"] == "AccessDenied"
    assert neg["region_restricted_silver"]["denied"] is True
    assert neg["region_restricted_silver"]["error_class"] == "AccessDenied"

    parity = receipt["view_parity"]
    assert isinstance(parity, list)
    health_rec = next(r for r in parity if r["view_name"] == "v_hub_handoff_health")
    assert health_rec["status"] == "plan_error"
    assert health_rec["error_class"] == "PlanError"

    staged_parity = receipt["staged_summary_parity"]
    assert isinstance(staged_parity, Mapping)
    assert (
        staged_parity["view_name"]
        == "v_agent_eval_and_finops_summary__vs__v_staged_agent_eval_and_finops_summary"
    )
    assert staged_parity["status"] == "equal"

    probes = receipt["probes"]
    assert isinstance(probes, Mapping)
    for key in (
        "regional_live_outcome_rollup",
        "regional_live_outcomes",
        "regional_live_skill_lineage_roi",
        "step3_uncalibrated_null_check",
        "hub_health_sanitization_check",
    ):
        assert probes[key]["ok"] is True
    assert probes["step3_uncalibrated_null_check"]["row_count"] == 0


@pytest.mark.unit
def test_fake_cli_iam_propagation_retries_succeed_on_third_attempt(tmp_path: Path) -> None:
    """Transient IAM binding and propagation errors retry and succeed."""
    fake = _FakeCloudCli(iam_binding_fail_times=2, impersonate_fail_times=2, transfer_fail_times=2)
    slept: list[float] = []
    cfg = RegionHubProofConfig(
        region_project="region-project-example",
        hub_project="hub-project-example",
        location="US",
        source_region="us-central1",
        receipt_out=tmp_path / "receipt.json",
    )
    adapter = BigQueryCliProofAdapter(
        config=cfg,
        hooks=fake.hooks(),
        iam_retry_delays_s=(1.0, 2.0, 3.0),
        sleep_fn=slept.append,
    )
    receipt = run_region_hub_proof(cfg, adapter, provenance=collect_provenance())
    assert receipt["same_location_transfer"]["status"] == "completed"  # type: ignore[index]
    assert slept == [1.0, 2.0, 1.0, 2.0, 1.0, 2.0]


@pytest.mark.unit
def test_fake_cli_step5_failure_stops_before_step6_and_allows_teardown_only(tmp_path: Path) -> None:
    """Failure in step 5 stops before step 6 (zero bucket/bridge commands) and `--teardown-only` still works."""
    fake = _FakeCloudCli(fail_step5_transfer=True)
    cfg = RegionHubProofConfig(
        region_project="region-project-example",
        hub_project="hub-project-example",
        location="US",
        source_region="us-central1",
        receipt_out=tmp_path / "receipt.json",
    )
    adapter = BigQueryCliProofAdapter(config=cfg, hooks=fake.hooks(), sleep_fn=lambda _: None)
    provenance = collect_provenance()

    with pytest.raises(RegionHubProofError) as exc_info:
        run_region_hub_proof(cfg, adapter, provenance=provenance)
    assert exc_info.value.step == "same_location_transfer"
    assert not any(cmd[:3] == ["gcloud", "storage", "buckets"] for cmd in fake.commands)
    assert not (tmp_path / "receipt.json").exists()

    td_cfg = RegionHubProofConfig(
        region_project="region-project-example",
        hub_project="hub-project-example",
        location="US",
        source_region="us-central1",
        teardown_only=True,
    )
    td_adapter = BigQueryCliProofAdapter(config=td_cfg, hooks=fake.hooks(), sleep_fn=lambda _: None)
    td_out = run_region_hub_proof(td_cfg, td_adapter, provenance=provenance)
    assert td_out["mode"] == "teardown_only"
    assert td_out["teardown"]["deleted_service_account"] is True  # type: ignore[index]
    assert len(td_out["teardown"]["deleted_datasets"]) > 0  # type: ignore[index]


@pytest.mark.unit
def test_fake_cli_preflight_and_teardown_refuse_unlabelled_resources(tmp_path: Path) -> None:
    """Preflight refuses unlabelled pre-existing datasets; teardown never deletes unlabelled resources."""
    fake = _FakeCloudCli(
        existing_datasets={"region-project-example:agent_eval": {"owner": "someone_else"}},
        bucket_labels={"unlabelled-bucket": {"owner": "someone_else"}},
    )
    cfg = RegionHubProofConfig(
        region_project="region-project-example",
        hub_project="hub-project-example",
        location="US",
        source_region="us-central1",
        receipt_out=tmp_path / "receipt.json",
    )
    adapter = BigQueryCliProofAdapter(config=cfg, hooks=fake.hooks(), sleep_fn=lambda _: None)
    provenance = collect_provenance()

    with pytest.raises(RegionHubProofError) as exc_info:
        run_region_hub_proof(cfg, adapter, provenance=provenance)
    assert exc_info.value.step == "preflight"

    td_cfg = RegionHubProofConfig(
        region_project="region-project-example",
        hub_project="hub-project-example",
        location="US",
        source_region="us-central1",
        teardown_only=True,
    )
    td_adapter = BigQueryCliProofAdapter(config=td_cfg, hooks=fake.hooks(), sleep_fn=lambda _: None)
    td_out = run_region_hub_proof(td_cfg, td_adapter, provenance=provenance)
    assert "region:agent_eval" in td_out["teardown"]["refused_unlabelled"]  # type: ignore[index]
    assert not any(cmd[0] == "bq" and "rm" in cmd for cmd in fake.commands)


@pytest.mark.unit
def test_plan_mode_prints_commands_and_executes_nothing(capsys: pytest.CaptureFixture[str]) -> None:
    """`--plan` prints every external command in order without invoking subprocesses."""
    rc = main(
        [
            "--region-project",
            "region-project-example",
            "--hub-project",
            "hub-project-example",
            "--location",
            "US",
            "--source-region",
            "us-central1",
            "--plan",
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "apply_bootstrap_statements(mode=regional-eval" in out
    assert "apply_bootstrap_statements(mode=gold-hub" in out
    assert "gcloud iam service-accounts create" in out
    assert "--role=roles/iam.serviceAccountTokenCreator" in out
    assert "--impersonate-service-account=" in out
    assert "gcloud storage buckets create" in out
    assert "bq rm -r -f -d" in out
    assert "--autodetect" not in out


@pytest.mark.unit
def test_dataset_prefix_prefixes_every_dataset_in_plan_and_keeps_air_gap(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """`--dataset-prefix` prefixes every regional and hub dataset in `--plan` with zero unprefixed refs."""
    rc = main(
        [
            "--region-project",
            "region-project-example",
            "--hub-project",
            "hub-project-example",
            "--location",
            "US",
            "--source-region",
            "us-central1",
            "--dataset-prefix",
            "proof_",
            "--plan",
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    for base_ds in (
        "obs_traces",
        "obs_logs",
        "silver_internal",
        "silver_ref",
        "silver_open",
        "silver_restricted",
        "agent_eval",
        "agent_eval_internal",
        "agent_eval_handoff",
    ):
        assert f"proof_{base_ds}" in out
        assert f":{base_ds}" not in out
        assert f"region-project-example.{base_ds}." not in out
        assert f"hub-project-example.{base_ds}." not in out

    assert DeploySettings(project_id="demo-eu", location="EU").connection_id == (
        "eu.vertex_ai_connection"
    )
    eu_cfg = RegionHubProofConfig(
        region_project="region-eu-example",
        hub_project="hub-eu-example",
        location="EU",
        source_region="europe-west1",
    )
    eu_settings = deploy_settings_for(eu_cfg, "regional-eval")
    assert eu_settings.connection_id == "eu.vertex_ai_connection"
    assert eu_settings.flash_judge_endpoint.endswith(
        "/locations/eu/publishers/google/models/gemini-3.8-flash"
    )


@pytest.mark.unit
def test_receipt_validator_catches_drift_missing_view_leak_and_airgap() -> None:
    """Receipt validator rejects drifted hashes, missing views, free-text leaks, and air-gap leaks."""
    hashes = {"gold/shared/ddl.sql": "a" * 64}
    base: dict[str, object] = {
        "schema_version": "1.0",
        "git_commit_sha": "abc1234",
        "git_dirty": False,
        "sql_changed_since_live_capture": False,
        "sql_file_sha256": dict(hashes),
        "deploy": {"hub": {"standin_table_count": 0}},
        "view_parity": [{"view_name": "v_one", "status": "equal"}],
        "free_text_audit": {
            "region_restricted_present": True,
            "any_hub_leak": False,
            "hub_tables": dict.fromkeys(TRANSFERRED_HANDOFF_TABLES, False),
        },
    }
    assert (
        validate_region_hub_receipt(base, current_sql_hashes=hashes, expected_hub_views=["v_one"])
        == []
    )

    drifted = {**base, "sql_file_sha256": {"gold/shared/ddl.sql": "b" * 64}}
    assert any(
        "drifted" in e
        for e in validate_region_hub_receipt(
            drifted, current_sql_hashes=hashes, expected_hub_views=["v_one"]
        )
    )

    missing_v = validate_region_hub_receipt(
        base, current_sql_hashes=hashes, expected_hub_views=["v_one", "v_two"]
    )
    assert any("missing gold-hub views" in e for e in missing_v)

    leaked_ft = {
        **base,
        "free_text_audit": {
            "region_restricted_present": True,
            "any_hub_leak": True,
            "hub_tables": {
                **dict.fromkeys(TRANSFERRED_HANDOFF_TABLES, False),
                "gold_handoff_nudge_events": True,
            },
        },
    }
    assert any(
        "any_hub_leak" in e
        for e in validate_region_hub_receipt(
            leaked_ft, current_sql_hashes=hashes, expected_hub_views=["v_one"]
        )
    )

    leaked_sa = {**base, "note": "svc@example.iam.gserviceaccount.com"}
    assert any(
        "Air-gap" in e
        for e in validate_region_hub_receipt(
            leaked_sa, current_sql_hashes=hashes, expected_hub_views=["v_one"]
        )
    )


@pytest.mark.unit
def test_committed_region_hub_live_receipt_if_present() -> None:
    """Validate `benchmarks/results/region_hub_live_receipt.json` when committed; skip when absent."""
    receipt_path = REPO_ROOT / DEFAULT_RECEIPT_REL_PATH
    if not receipt_path.is_file():
        pytest.skip(
            "benchmarks/results/region_hub_live_receipt.json not yet captured from live run"
        )
    provenance = collect_provenance()
    payload = json.loads(receipt_path.read_text(encoding="utf-8"))
    errors = validate_region_hub_receipt(payload, current_sql_hashes=provenance.sql_file_sha256)
    assert not errors, f"Invalid committed region-hub live receipt: {errors}"


@pytest.mark.slow
def test_offline_rehearsal_steps_2_to_9_end_to_end(tmp_path: Path) -> None:
    """Execute steps 2 to 9 end-to-end on the offline runner and verify the generated receipt."""
    receipt_path = tmp_path / "region_hub_live_receipt.json"
    cfg = RegionHubProofConfig(
        region_project="offline-region-example",
        hub_project="offline-hub-example",
        location="US",
        source_region="us-central1",
        receipt_out=receipt_path,
        sql_dir=REPO_ROOT / "sql",
    )
    adapter = OfflineRunnerProofAdapter(sql_dir=REPO_ROOT / "sql")
    provenance = collect_provenance()
    try:
        receipt = run_region_hub_proof(cfg, adapter, provenance=provenance)
    finally:
        adapter.close()

    assert receipt_path.is_file()
    assert (tmp_path / "SHA256SUMS").is_file()
    errors = validate_region_hub_receipt(receipt, current_sql_hashes=provenance.sql_file_sha256)
    assert not errors, f"Offline rehearsal receipt failed validation: {errors}"

    assert receipt["deploy"]["hub"]["standin_table_count"] == 0  # type: ignore[index]
    assert receipt["transfer_identity"]["status"] == "not_exercised_offline"  # type: ignore[index]
    assert receipt["negative_checks"]["status"] == "not_exercised_offline"  # type: ignore[index]
    assert receipt["gcs_bridge_transfer"]["status"] == "not_exercised_offline"  # type: ignore[index]
    assert receipt["probes"]["events_open_3level"]["ok"] is True  # type: ignore[index]
    assert receipt["probes"]["rule_gate_chain"]["ok"] is True  # type: ignore[index]
    assert receipt["probes"]["timestamp_tvf_column"]["ok"] is True  # type: ignore[index]
    assert receipt["probes"]["regional_live_outcome_rollup"]["ok"] is True  # type: ignore[index]
    assert receipt["probes"]["regional_live_outcomes"]["ok"] is True  # type: ignore[index]
    assert receipt["probes"]["regional_live_skill_lineage_roi"]["ok"] is True  # type: ignore[index]
    assert receipt["probes"]["step3_uncalibrated_null_check"]["ok"] is True  # type: ignore[index]
    assert receipt["probes"]["step3_uncalibrated_null_check"]["row_count"] == 0  # type: ignore[index]
    assert receipt["probes"]["hub_health_sanitization_check"]["ok"] is True  # type: ignore[index]
    assert receipt["staged_summary_parity"]["status"] == "equal"  # type: ignore[index]
    assert receipt["staging"]["run_log_count"] >= 1  # type: ignore[index]
    assert receipt["free_text_audit"]["region_restricted_present"] is True  # type: ignore[index]
    assert receipt["free_text_audit"]["any_hub_leak"] is False  # type: ignore[index]
    parity = receipt["view_parity"]
    assert isinstance(parity, list) and len(parity) >= 20
    assert not any(r["status"] == "plan_error" for r in parity)
