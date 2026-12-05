"""BigQuery/gcloud CLI adapter implementing `RegionHubProofPort`."""

from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import HandoffTransferReceipt, HandoffTransferSpec
from bq_eval.core.engine.handoff_parity import classify_error_class
from bq_eval.core.engine.live_proof_seed import (
    RegionProofSeedBundle,
    build_live_bronze_table_rows,
)
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.deploy.engine.bq_client import (
    BootstrapApplyOptions,
    CliProcessHooks,
    apply_bootstrap_statements,
    format_bq_job_labels,
)
from bq_eval.deploy.engine.handoff_transfer import execute_bigquery_handoff_transfer
from bq_eval.deploy.engine.region_hub_proof_ddl import (
    bucket_name_for_run,
    build_bronze_table_ddl_statements,
    build_dataset_acl_payload,
    build_unit_entitlements_seed_sql,
    parse_bq_json_object,
    parse_bq_json_output,
    prefixed_dataset,
    redact_cmd,
    sa_id_for_run,
    sanitized_cli_error,
    write_temp_json_file,
    write_temp_seed_jsonl,
)
from bq_eval.deploy.engine.region_hub_proof_port import (
    DRIVER_LABEL_KEY,
    DRIVER_LABEL_VALUE,
    DRIVER_LABELS,
    HUB_DATASETS,
    REGION_DATASETS,
    BridgeBucketResult,
    DeployStepResult,
    IdentityProvisionResult,
    ProjectRole,
    RegionHubProofConfig,
    RegionHubProofPort,
    TeardownRequest,
    TeardownResult,
)

__all__ = [
    "DRIVER_LABELS",
    "DRIVER_LABEL_KEY",
    "DRIVER_LABEL_VALUE",
    "HUB_DATASETS",
    "REGION_DATASETS",
    "BigQueryCliProofAdapter",
    "BridgeBucketResult",
    "DeployStepResult",
    "IdentityProvisionResult",
    "ProjectRole",
    "RegionHubProofConfig",
    "RegionHubProofPort",
    "TeardownRequest",
    "TeardownResult",
]

_TRANSIENT_IAM_TOKENS: tuple[str, ...] = (
    "access denied",
    "permission_denied",
    "permission denied",
    "403",
    "not found",
    "does not have",
)
_DEFAULT_IAM_RETRY_DELAYS_S: tuple[float, ...] = (10.0, 15.0, 20.0, 30.0, 45.0)


@dataclass
class BigQueryCliProofAdapter:
    """Live `bq` + `gcloud` CLI adapter implementing `RegionHubProofPort`."""

    config: RegionHubProofConfig
    hooks: CliProcessHooks = field(default_factory=CliProcessHooks)
    iam_retry_delays_s: tuple[float, ...] = _DEFAULT_IAM_RETRY_DELAYS_S
    sleep_fn: Callable[[float], None] = time.sleep
    recorded_commands: list[str] = field(default_factory=list)
    _log_lines: list[str] = field(default_factory=list)
    _token_cache: dict[str, str] = field(default_factory=dict)
    _caller_account: str | None = field(default=None, init=False)

    @property
    def adapter_kind(self) -> Literal["live_cli", "offline_runner", "plan"]:
        return "plan" if self.config.plan_only else "live_cli"

    def _project_for(self, role: ProjectRole) -> str:
        return self.config.region_project if role == "region" else self.config.hub_project

    def _bin(self, name: str) -> str:
        if self.config.plan_only:
            return name
        found = self.hooks.which_fn(name)
        if found is None:
            raise OSError(f"`{name}` CLI not found on PATH.")
        return found

    def _exec(
        self,
        cmd: Sequence[str],
        *,
        stdin_text: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        secrets = (self._caller_account,) if self._caller_account else ()
        rendered = redact_cmd(cmd, secret_values=secrets)
        self.recorded_commands.append(rendered)
        self._log_lines.append(f"$ {rendered}")
        if self.config.plan_only:
            return subprocess.CompletedProcess(list(cmd), 0, stdout="", stderr="")
        proc = self.hooks.run_cmd(
            list(cmd),
            input=stdin_text,
            text=True,
            capture_output=True,
            check=False,
        )
        self._log_lines.append(f"exit={proc.returncode}")
        return proc

    def flush_log(self) -> None:
        """Write command trace to `--log-out` (caller-provided path outside repo) if configured."""
        if self.config.log_out is None:
            return
        self.config.log_out.parent.mkdir(parents=True, exist_ok=True)
        self.config.log_out.write_text("\n".join(self._log_lines) + "\n", encoding="utf-8")

    def _mint_impersonated_token(self, service_account: str) -> str:
        if self.config.plan_only:
            cmd = [
                self._bin("gcloud"),
                "auth",
                "print-access-token",
                f"--impersonate-service-account={service_account}",
            ]
            self._exec(cmd)
            return "<IMPERSONATED_TOKEN>"
        cached = self._token_cache.get(service_account)
        if cached:
            return cached
        gcloud_bin = self._bin("gcloud")
        cmd = [
            gcloud_bin,
            "auth",
            "print-access-token",
            f"--impersonate-service-account={service_account}",
        ]
        last_err = ""
        for attempt in range(len(self.iam_retry_delays_s) + 1):
            proc = self._exec(cmd)
            if proc.returncode == 0 and proc.stdout.strip():
                token = proc.stdout.strip()
                self._token_cache[service_account] = token
                return token
            last_err = sanitized_cli_error(proc)
            if attempt < len(self.iam_retry_delays_s) and any(
                tok in last_err.lower() for tok in _TRANSIENT_IAM_TOKENS
            ):
                self.sleep_fn(self.iam_retry_delays_s[attempt])
                continue
            break
        raise OSError(
            f"Impersonated token mint failed ({classify_error_class(last_err)}): {last_err}"
        )

    def _inspect_dataset_labels(self, project_id: str, dataset_id: str) -> dict[str, str] | None:
        """Return dataset labels dict if dataset exists, or None when not found."""
        bq_bin = self._bin("bq")
        proc = self._exec([bq_bin, "show", "--format=prettyjson", f"{project_id}:{dataset_id}"])
        if self.config.plan_only:
            return None
        if proc.returncode != 0:
            detail = f"{proc.stdout or ''}\n{proc.stderr or ''}".lower()
            if "not found" in detail or "404" in detail:
                return None
            raise OSError(
                f"Dataset inspection failed for {dataset_id}: {sanitized_cli_error(proc)}"
            )
        meta = parse_bq_json_object(proc.stdout or "")
        labels = meta.get("labels", {})
        return {str(k): str(v) for k, v in labels.items()} if isinstance(labels, dict) else {}

    def preflight_check_datasets(
        self,
        role: ProjectRole,
        project_id: str,
        datasets: Sequence[str],
    ) -> list[str]:
        """Refuse to start if any target dataset exists without the driver label."""
        _ = role
        unlabelled: list[str] = []
        for ds in datasets:
            labels = self._inspect_dataset_labels(project_id, ds)
            if labels is not None and labels.get(DRIVER_LABEL_KEY) != DRIVER_LABEL_VALUE:
                unlabelled.append(ds)
        return unlabelled

    def label_datasets(
        self,
        role: ProjectRole,
        project_id: str,
        datasets: Sequence[str],
    ) -> None:
        """Create missing target datasets and stamp the driver ownership label on each."""
        _ = role
        bq_bin = self._bin("bq")
        loc = validate_sql_identifier(self.config.location, "location", allow_hyphen=True)
        for ds in datasets:
            valid_ds = validate_sql_identifier(ds, "dataset_id")
            self._exec(
                [
                    bq_bin,
                    "mk",
                    "--dataset",
                    "--force",
                    f"--location={loc}",
                    f"--label={DRIVER_LABEL_KEY}:{DRIVER_LABEL_VALUE}",
                    f"{project_id}:{valid_ds}",
                ]
            )
            self._exec(
                [
                    bq_bin,
                    "update",
                    f"--set_label={DRIVER_LABEL_KEY}:{DRIVER_LABEL_VALUE}",
                    f"{project_id}:{valid_ds}",
                ]
            )

    def ensure_bronze_tables(
        self,
        role: ProjectRole,
        project_id: str,
        settings: DeploySettings,
    ) -> None:
        """Create empty Bronze `_AllSpans` and `_AllLogs` tables with explicit BigQuery DDL."""
        _ = role
        for _, ddl_sql in build_bronze_table_ddl_statements(project_id, settings):
            self._run_bq_sql(project_id, ddl_sql, expect_json=False)

    def deploy_mode(
        self,
        role: ProjectRole,
        settings: DeploySettings,
        stmts: Sequence[tuple[str, str]],
    ) -> DeployStepResult:
        """Apply rendered bootstrap SQL via `apply_bootstrap_statements`."""
        _ = role
        total = len(stmts)
        if self.config.plan_only:
            self._exec(
                [
                    self._bin("bq"),
                    "query",
                    f"--project_id={settings.project_id}",
                    f"--location={settings.location}",
                    "--use_legacy_sql=false",
                    "--format=none",
                    *format_bq_job_labels(DRIVER_LABELS),
                    f"# apply_bootstrap_statements(mode={settings.mode}, statements={total})",
                ]
            )
            return DeployStepResult(
                mode=settings.mode,
                statements_total=total,
                statements_applied=total,
                statements_skipped=0,
                statements_failed=0,
                standin_table_count=0,
            )

        def _recording_run(*args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
            if args and isinstance(args[0], (list, tuple)):
                self.recorded_commands.append(redact_cmd([str(x) for x in args[0]]))
            return self.hooks.run_cmd(*args, **kwargs)

        opts = BootstrapApplyOptions(
            ensure_traces_link=False,
            apply_silver_routine_auth=True,
            labels=DRIVER_LABELS,
            hooks=CliProcessHooks(which_fn=self.hooks.which_fn, run_cmd=_recording_run),
        )
        errors = apply_bootstrap_statements(settings, stmts, options=opts)
        standin_count = 0
        if not errors and settings.mode == "gold-hub":
            _, standin_rows = self.run_query(
                "hub",
                f"SELECT COUNT(*) AS cnt FROM `{settings.project_id}.{settings.dataset_id}.INFORMATION_SCHEMA.TABLES` "  # noqa: S608
                "WHERE table_type = 'BASE TABLE' AND table_name LIKE '%standin%'",
            )
            if standin_rows:
                standin_count = int(str(standin_rows[0].get("cnt") or 0))
        return DeployStepResult(
            mode=settings.mode,
            statements_total=total,
            statements_applied=0 if errors else total,
            statements_skipped=0,
            statements_failed=len(errors),
            standin_table_count=standin_count,
            errors=tuple(errors),
        )

    def seed_region(self, project_id: str, seed: RegionProofSeedBundle) -> dict[str, int]:
        """Load JSONL seed rows into regional Bronze, Silver, and Gold tables via `bq load`."""
        bq_bin = self._bin("bq")
        loc = validate_sql_identifier(self.config.location, "location", allow_hyphen=True)
        prefix = self.config.dataset_prefix
        traces_ds = prefixed_dataset(prefix, "obs_traces")
        landing_place = f"{project_id}.{traces_ds}._AllSpans"
        all_tables: dict[str, Sequence[Mapping[str, object]]] = {
            **build_live_bronze_table_rows(seed, landing_place=landing_place),
            **seed.table_rows,
        }
        counts: dict[str, int] = {}
        for raw_fqn, rows in all_tables.items():
            base_ds, table_name = raw_fqn.split(".", 1)
            dataset_id = prefixed_dataset(prefix, base_ds)
            counts[raw_fqn] = len(rows)
            if not rows:
                continue
            target = f"{project_id}:{dataset_id}.{table_name}"
            cmd_base = [
                bq_bin,
                "load",
                "--quiet",
                f"--project_id={project_id}",
                f"--location={loc}",
                "--source_format=NEWLINE_DELIMITED_JSON",
                "--noreplace",
            ]
            if self.config.plan_only:
                self._exec(
                    [*cmd_base, target, f"<seed:{dataset_id}.{table_name}:{len(rows)}_rows.jsonl>"]
                )
                continue
            tmp_path = write_temp_seed_jsonl(rows)
            try:
                proc = self._exec([*cmd_base, target, str(tmp_path)])
            finally:
                tmp_path.unlink(missing_ok=True)
            if proc.returncode != 0:
                raise OSError(
                    f"bq load failed for {dataset_id}.{table_name}: {sanitized_cli_error(proc)}"
                )
        self._run_bq_sql(
            project_id,
            build_unit_entitlements_seed_sql(project_id, prefix),
            expect_json=False,
        )
        return counts

    def _run_bq_sql(
        self,
        project_id: str,
        sql: str,
        *,
        as_identity: str | None = None,
        expect_json: bool = True,
        retry_iam: bool = False,
    ) -> list[dict[str, object]]:
        bq_bin = self._bin("bq")
        loc = validate_sql_identifier(self.config.location, "location", allow_hyphen=True)
        token_flags: tuple[str, ...] = ()
        if as_identity is not None:
            token = self._mint_impersonated_token(as_identity)
            token_flags = (f"--oauth_access_token={token}",)

        if self.config.plan_only:
            first_line = next((ln.strip() for ln in sql.splitlines() if ln.strip()), "")
            cmd = [
                bq_bin,
                *token_flags,
                "query",
                "--quiet",
                f"--project_id={project_id}",
                f"--location={loc}",
                "--use_legacy_sql=false",
                "--format=json" if expect_json else "--format=none",
                *format_bq_job_labels(DRIVER_LABELS),
                f"# {first_line[:140]}",
            ]
            self._exec(cmd, stdin_text=sql)
            return []

        cmd = [
            bq_bin,
            *token_flags,
            "query",
            "--quiet",
            f"--project_id={project_id}",
            f"--location={loc}",
            "--use_legacy_sql=false",
            "--format=json" if expect_json else "--format=none",
            "--max_rows=100000",
            *format_bq_job_labels(DRIVER_LABELS),
        ]
        attempts = (len(self.iam_retry_delays_s) + 1) if retry_iam else 1
        last_err = ""
        for attempt in range(attempts):
            proc = self._exec(cmd, stdin_text=sql)
            if proc.returncode == 0:
                return parse_bq_json_output(proc.stdout) if expect_json else []
            last_err = sanitized_cli_error(proc)
            if attempt + 1 < attempts and any(
                tok in last_err.lower() for tok in _TRANSIENT_IAM_TOKENS
            ):
                self.sleep_fn(self.iam_retry_delays_s[attempt])
                continue
            break
        raise OSError(f"BigQuery query failed ({classify_error_class(last_err)}): {last_err}")

    def run_query(
        self,
        role: ProjectRole,
        sql: str,
        *,
        as_identity: str | None = None,
    ) -> tuple[tuple[str, ...], list[dict[str, object]]]:
        """Run a SQL query via `bq` and return `(columns, rows)`."""
        rows = self._run_bq_sql(
            self._project_for(role),
            sql,
            as_identity=as_identity,
            expect_json=True,
            retry_iam=False,
        )
        cols = tuple(rows[0].keys()) if rows else ()
        return cols, rows

    def run_script(
        self,
        role: ProjectRole,
        sql: str,
        *,
        as_identity: str | None = None,
    ) -> None:
        """Execute a multi-statement BigQuery SQL script."""
        self._run_bq_sql(
            self._project_for(role),
            sql,
            as_identity=as_identity,
            expect_json=False,
            retry_iam=as_identity is not None,
        )

    def call_procedure(
        self,
        role: ProjectRole,
        procedure_fqn: str,
        args_sql: Sequence[str],
        *,
        as_identity: str | None = None,
    ) -> None:
        """Invoke a BigQuery stored procedure."""
        project_id = self._project_for(role)
        call_sql = f"CALL `{project_id}.{procedure_fqn}`({', '.join(args_sql)});"
        self._run_bq_sql(
            project_id,
            call_sql,
            as_identity=as_identity,
            expect_json=False,
            retry_iam=False,
        )

    def _grant_dataset_role(
        self, project_id: str, dataset_id: str, sa_email: str, role: str
    ) -> None:
        bq_bin = self._bin("bq")
        show = self._exec([bq_bin, "show", "--format=prettyjson", f"{project_id}:{dataset_id}"])
        if self.config.plan_only:
            self._exec(
                [
                    bq_bin,
                    "update",
                    f"--source=<acl:{role}:{sa_email}>",
                    f"{project_id}:{dataset_id}",
                ]
            )
            return
        if show.returncode != 0:
            raise OSError(f"Dataset ACL read failed for {dataset_id}: {sanitized_cli_error(show)}")
        meta = json.loads(show.stdout or "{}")
        tmp_path = write_temp_json_file(build_dataset_acl_payload(meta, sa_email, role))
        try:
            upd = self._exec(
                [bq_bin, "update", f"--source={tmp_path}", f"{project_id}:{dataset_id}"]
            )
        finally:
            tmp_path.unlink(missing_ok=True)
        if upd.returncode != 0:
            raise OSError(f"Dataset ACL update failed for {dataset_id}: {sanitized_cli_error(upd)}")

    def _resolve_caller_member(self) -> str:
        gcloud_bin = self._bin("gcloud")
        proc = self._exec([gcloud_bin, "config", "get-value", "account"])
        if self.config.plan_only:
            return "user:<active-account>"
        account = proc.stdout.strip().splitlines()[-1].strip() if proc.stdout.strip() else ""
        if proc.returncode != 0 or not account:
            raise OSError(f"Failed to resolve active gcloud account: {sanitized_cli_error(proc)}")
        self._caller_account = account
        prefix = "serviceAccount" if account.endswith(".gserviceaccount.com") else "user"
        return f"{prefix}:{account}"

    def _exec_iam_binding(self, cmd: list[str], *, label: str) -> None:
        if self.config.plan_only:
            self._exec(cmd)
            return
        last_err = ""
        for attempt in range(len(self.iam_retry_delays_s) + 1):
            proc = self._exec(cmd)
            if proc.returncode == 0:
                return
            last_err = sanitized_cli_error(proc)
            lower = last_err.lower()
            retryable = any(
                tok in lower
                for tok in ("does not exist", "not found", "concurrent", "aborted", "404", "409")
            )
            if retryable and attempt < len(self.iam_retry_delays_s):
                self.sleep_fn(self.iam_retry_delays_s[attempt])
                continue
            break
        raise OSError(f"IAM binding failed for {label}: {last_err}")

    def provision_transfer_identity(
        self,
        config: RegionHubProofConfig,
    ) -> IdentityProvisionResult:
        """Create ephemeral transfer SA in hub project with least-privilege dataset and job grants."""
        gcloud_bin = self._bin("gcloud")
        sa_id = sa_id_for_run(config.run_id)
        sa_email = f"{sa_id}@{config.hub_project}.iam.gserviceaccount.com"
        create_proc = self._exec(
            [
                gcloud_bin,
                "iam",
                "service-accounts",
                "create",
                sa_id,
                f"--project={config.hub_project}",
                "--display-name=BQ Eval Region-Hub Transfer Proof SA",
            ]
        )
        if not self.config.plan_only and create_proc.returncode != 0:
            detail = sanitized_cli_error(create_proc)
            if "already exists" not in detail.lower():
                raise OSError(f"Failed to create transfer service account: {detail}")

        caller_member = self._resolve_caller_member()
        self._exec_iam_binding(
            [
                gcloud_bin,
                "iam",
                "service-accounts",
                "add-iam-policy-binding",
                sa_email,
                f"--project={config.hub_project}",
                f"--member={caller_member}",
                "--role=roles/iam.serviceAccountTokenCreator",
            ],
            label="hub:sa:roles/iam.serviceAccountTokenCreator",
        )
        self._exec_iam_binding(
            [
                gcloud_bin,
                "projects",
                "add-iam-policy-binding",
                config.hub_project,
                f"--member=serviceAccount:{sa_email}",
                "--role=roles/bigquery.jobUser",
                "--condition=None",
            ],
            label="hub:project:roles/bigquery.jobUser",
        )
        handoff_ds = prefixed_dataset(config.dataset_prefix, "agent_eval_handoff")
        self._grant_dataset_role(config.region_project, handoff_ds, sa_email, "READER")
        self._grant_dataset_role(config.hub_project, handoff_ds, sa_email, "WRITER")
        return IdentityProvisionResult(
            status="planned" if self.config.plan_only else "provisioned",
            service_account_email=sa_email,
            grants_applied=(
                "hub:sa:roles/iam.serviceAccountTokenCreator",
                "region:agent_eval_handoff:READER",
                "hub:project:roles/bigquery.jobUser",
                "hub:agent_eval_handoff:WRITER",
            ),
        )

    def run_same_location_transfer(
        self,
        spec: HandoffTransferSpec,
        *,
        as_identity: str | None = None,
    ) -> HandoffTransferReceipt:
        """Run same-location transfer through `execute_bigquery_handoff_transfer` as `as_identity`."""

        def _impersonated_runner(sql: str) -> Sequence[Mapping[str, object]]:
            return self._run_bq_sql(
                spec.hub_project,
                sql,
                as_identity=as_identity,
                expect_json=True,
                retry_iam=as_identity is not None,
            )

        if self.config.plan_only:
            _impersonated_runner(f"-- same-location transfer batch {spec.batch_id}")
            return HandoffTransferReceipt(
                source_region=spec.source_region,
                batch_id=spec.batch_id or "planned-batch",
                window_from_time=spec.from_time,
                window_to_time=spec.to_time,
                transport_mode="bq_same_location",
                manifest_sha256="0" * 64,
                transferred_at="1970-01-01T00:00:00+00:00",
            )
        return execute_bigquery_handoff_transfer(
            spec,
            sql_dir=self.config.sql_dir,
            hub_runner=_impersonated_runner,
        )

    def ensure_bridge_bucket(
        self,
        config: RegionHubProofConfig,
        transfer_sa: str | None,
    ) -> BridgeBucketResult:
        """Reuse `--bridge-bucket` or create an ephemeral labelled bucket and grant SA objectAdmin."""
        gcloud_bin = self._bin("gcloud")
        created = config.bridge_bucket is None
        bucket = config.bridge_bucket or bucket_name_for_run(config.hub_project, config.run_id)
        if created:
            proc = self._exec(
                [
                    gcloud_bin,
                    "storage",
                    "buckets",
                    "create",
                    f"gs://{bucket}",
                    f"--project={config.hub_project}",
                    f"--location={config.location}",
                    "--uniform-bucket-level-access",
                ]
            )
            if not self.config.plan_only and proc.returncode != 0:
                detail = sanitized_cli_error(proc)
                if "already exists" not in detail.lower():
                    raise OSError(f"Failed to create bridge bucket: {detail}")
            self._exec(
                [
                    gcloud_bin,
                    "storage",
                    "buckets",
                    "update",
                    f"gs://{bucket}",
                    f"--update-labels={DRIVER_LABEL_KEY}={DRIVER_LABEL_VALUE}",
                ]
            )
        if transfer_sa:
            self._exec_iam_binding(
                [
                    gcloud_bin,
                    "storage",
                    "buckets",
                    "add-iam-policy-binding",
                    f"gs://{bucket}",
                    f"--member=serviceAccount:{transfer_sa}",
                    "--role=roles/storage.objectAdmin",
                ],
                label="hub:bucket:roles/storage.objectAdmin",
            )
        prefix = f"gs://{bucket}/bq-eval-proof/{config.run_id}"
        return BridgeBucketResult(
            status="planned" if self.config.plan_only else "ready",
            bucket_name=bucket,
            created_bucket=created,
            staging_gcs_uri=prefix,
        )

    def run_gcs_bridge_transfer(
        self,
        spec: HandoffTransferSpec,
        *,
        as_identity: str | None = None,
    ) -> HandoffTransferReceipt | None:
        """Run Mode-3 GCS bridge transfer via `execute_bigquery_handoff_transfer`."""

        def _src_runner(sql: str) -> Sequence[Mapping[str, object]]:
            # Bill the export job in hub_project (same location) so transfer_sa needs zero IAM on region_project.
            return self._run_bq_sql(
                spec.hub_project,
                sql,
                as_identity=as_identity,
                expect_json=True,
                retry_iam=as_identity is not None,
            )

        def _hub_runner(sql: str) -> Sequence[Mapping[str, object]]:
            return self._run_bq_sql(
                spec.hub_project,
                sql,
                as_identity=as_identity,
                expect_json=True,
                retry_iam=as_identity is not None,
            )

        if self.config.plan_only:
            _src_runner(f"-- gcs-bridge export batch {spec.batch_id}")
            _hub_runner(f"-- gcs-bridge load batch {spec.batch_id}")
            return HandoffTransferReceipt(
                source_region=spec.source_region,
                batch_id=spec.batch_id or "planned-gcs-batch",
                window_from_time=spec.from_time,
                window_to_time=spec.to_time,
                transport_mode="gcs_bridge",
                manifest_sha256="0" * 64,
                transferred_at="1970-01-01T00:00:00+00:00",
            )
        return execute_bigquery_handoff_transfer(
            spec,
            sql_dir=self.config.sql_dir,
            source_runner=_src_runner,
            hub_runner=_hub_runner,
        )

    def _delete_labelled_datasets(
        self,
        project_id: str,
        role_prefix: str,
        datasets: Sequence[str],
    ) -> tuple[list[str], list[str]]:
        bq_bin = self._bin("bq")
        deleted: list[str] = []
        refused: list[str] = []
        for ds in datasets:
            labels = self._inspect_dataset_labels(project_id, ds)
            if self.config.plan_only:
                self._exec([bq_bin, "rm", "-r", "-f", "-d", f"{project_id}:{ds}"])
                deleted.append(f"{role_prefix}:{ds}")
                continue
            if labels is None:
                continue
            if labels.get(DRIVER_LABEL_KEY) != DRIVER_LABEL_VALUE:
                refused.append(f"{role_prefix}:{ds}")
                continue
            proc = self._exec([bq_bin, "rm", "-r", "-f", "-d", f"{project_id}:{ds}"])
            if proc.returncode == 0:
                deleted.append(f"{role_prefix}:{ds}")
        return deleted, refused

    def teardown(self, request: TeardownRequest) -> TeardownResult:
        """Delete only driver-labelled datasets, ephemeral SA, bridge objects, and created bucket."""
        gcloud_bin = self._bin("gcloud")
        reg_del, reg_ref = self._delete_labelled_datasets(
            request.region_project, "region", request.region_datasets
        )
        hub_del, hub_ref = self._delete_labelled_datasets(
            request.hub_project, "hub", request.hub_datasets
        )
        deleted_sa = False
        sa_email = request.transfer_sa or (
            f"{sa_id_for_run(self.config.run_id)}@{request.hub_project}.iam.gserviceaccount.com"
        )
        if sa_email:
            self._exec(
                [
                    gcloud_bin,
                    "projects",
                    "remove-iam-policy-binding",
                    request.hub_project,
                    f"--member=serviceAccount:{sa_email}",
                    "--role=roles/bigquery.jobUser",
                ]
            )
            rm_sa = self._exec(
                [
                    gcloud_bin,
                    "iam",
                    "service-accounts",
                    "delete",
                    sa_email,
                    f"--project={request.hub_project}",
                    "--quiet",
                ]
            )
            deleted_sa = rm_sa.returncode == 0

        deleted_objects = False
        deleted_bucket = False
        if request.bridge_bucket and request.bridge_prefix:
            rm_obj = self._exec(
                [
                    gcloud_bin,
                    "storage",
                    "rm",
                    "--recursive",
                    f"{request.bridge_prefix}/**",
                ]
            )
            deleted_objects = rm_obj.returncode == 0
        if request.bridge_bucket and request.created_bucket:
            desc = self._exec(
                [
                    gcloud_bin,
                    "storage",
                    "buckets",
                    "describe",
                    f"gs://{request.bridge_bucket}",
                    "--format=json",
                ]
            )
            if self.config.plan_only:
                self._exec(
                    [gcloud_bin, "storage", "buckets", "delete", f"gs://{request.bridge_bucket}"]
                )
                deleted_bucket = True
            elif desc.returncode == 0:
                meta = json.loads(desc.stdout or "{}")
                blabels = meta.get("labels", {})
                if (
                    isinstance(blabels, dict)
                    and blabels.get(DRIVER_LABEL_KEY) == DRIVER_LABEL_VALUE
                ):
                    rm_b = self._exec(
                        [
                            gcloud_bin,
                            "storage",
                            "buckets",
                            "delete",
                            f"gs://{request.bridge_bucket}",
                        ]
                    )
                    deleted_bucket = rm_b.returncode == 0
                else:
                    hub_ref.append("bridge_bucket")

        return TeardownResult(
            status="planned" if self.config.plan_only else "completed",
            deleted_datasets=(*reg_del, *hub_del),
            refused_unlabelled=(*reg_ref, *hub_ref),
            deleted_service_account=deleted_sa,
            deleted_bucket_objects=deleted_objects,
            deleted_bucket=deleted_bucket,
        )
