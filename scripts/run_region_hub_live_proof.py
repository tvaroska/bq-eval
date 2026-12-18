#!/usr/bin/env python3
"""Two-project BigQuery region-to-hub live proof driver (rehearsable offline).

One command executes preflight, regional-eval + gold-hub deploy, seeding, staging,
impersonated same-location transfer + negative access checks, GCS bridge transfer,
view-by-view parity comparison, free-text audit, air-gapped receipt writing, and
labelled teardown. Use `--plan` to print every external command without executing any.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Literal

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from bq_eval.core.contract.deploy_settings import DeploySettings  # noqa: E402
from bq_eval.core.contract.handoff import HandoffTransferReceipt, HandoffTransferSpec  # noqa: E402
from bq_eval.core.engine.live_proof_seed import RegionProofSeedBundle  # noqa: E402
from bq_eval.deploy.engine.region_hub_proof import (  # noqa: E402
    DEFAULT_RECEIPT_REL_PATH,
    ProofRunProvenance,
    RegionHubProofError,
    run_region_hub_proof,
    validate_region_hub_receipt,
)
from bq_eval.deploy.engine.region_hub_proof_cli import (  # noqa: E402
    BigQueryCliProofAdapter,
    BridgeBucketResult,
    DeployStepResult,
    IdentityProvisionResult,
    ProjectRole,
    RegionHubProofConfig,
    TeardownRequest,
    TeardownResult,
)
from scripts.bq_dry_run import (  # noqa: E402
    collect_sql_and_template_files,
    compute_sql_file_sha256,
)

if TYPE_CHECKING:
    from bq_eval.runner.engine.loader import OfflineSqlRunner

SQL_DIR = REPO_ROOT / "sql"
_CLOCK_DATE = "2026-11-25"
_CLOCK_TIMESTAMP = "2026-11-25T12:00:00+00:00"
_TS_LITERAL_RE = re.compile(r"^TIMESTAMP\s+'([^']+)'$", re.IGNORECASE)


def collect_provenance(
    *,
    repo_root: Path = REPO_ROOT,
    sql_dir: Path = SQL_DIR,
) -> ProofRunProvenance:
    """Collect SQL+template SHA-256 hashes, short git HEAD SHA, and working-tree dirty flag."""
    hashes = compute_sql_file_sha256(collect_sql_and_template_files(sql_dir))
    git_bin = shutil.which("git")
    commit = "unknown"
    dirty = False
    if git_bin is not None:
        rev = subprocess.run(  # noqa: S603
            [git_bin, "rev-parse", "--short", "HEAD"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        if rev.returncode == 0 and rev.stdout.strip():
            commit = rev.stdout.strip()
        st = subprocess.run(  # noqa: S603
            [git_bin, "status", "--porcelain"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        dirty = st.returncode == 0 and bool(st.stdout.strip())
    return ProofRunProvenance(sql_file_sha256=hashes, git_commit_sha=commit, git_dirty=dirty)


class OfflineRunnerProofAdapter:
    """Offline `OfflineSqlRunner` adapter implementing `RegionHubProofPort` for rehearsal tests.

    Imports `bq_eval.runner` lazily inside methods so live CLI runs and `--plan` never load `sqlglot`.
    """

    adapter_kind: Literal["live_cli", "offline_runner", "plan"] = "offline_runner"

    def __init__(self, *, sql_dir: Path | None = None) -> None:
        self._sql_dir = sql_dir or SQL_DIR
        self._region: OfflineSqlRunner | None = None
        self._hub: OfflineSqlRunner | None = None

    def close(self) -> None:
        """Close underlying SQLite connections."""
        if self._region is not None:
            self._region.close()
            self._region = None
        if self._hub is not None:
            self._hub.close()
            self._hub = None

    def _runner(self, role: ProjectRole) -> OfflineSqlRunner:
        target = self._region if role == "region" else self._hub
        if target is None:
            raise RuntimeError(f"Offline runner for role={role!r} has not been deployed yet.")
        return target

    def preflight_check_datasets(
        self,
        role: ProjectRole,
        project_id: str,
        datasets: Sequence[str],
    ) -> list[str]:
        """Offline runners start empty, so no conflicting unlabelled datasets exist."""
        _ = (role, project_id, datasets)
        return []

    def label_datasets(
        self,
        role: ProjectRole,
        project_id: str,
        datasets: Sequence[str],
    ) -> None:
        """Dataset labelling is a BigQuery metadata operation and a no-op offline."""
        _ = (role, project_id, datasets)

    def ensure_bronze_tables(
        self,
        role: ProjectRole,
        project_id: str,
        settings: DeploySettings,
    ) -> None:
        """Offline `deploy_mode` registers empty Bronze tables directly on SQLite."""
        _ = (role, project_id, settings)

    def deploy_mode(
        self,
        role: ProjectRole,
        settings: DeploySettings,
        stmts: Sequence[tuple[str, str]],
    ) -> DeployStepResult:
        """Boot an isolated in-memory `OfflineSqlRunner` from `stmts`."""
        from bq_eval.runner.contract.spec import RunnerConfig
        from bq_eval.runner.engine.bronze_bridge import (
            BRONZE_LOG_EXTRA_COLS,
            BRONZE_SPAN_EXTRA_COLS,
            SHAPE3_EXTRA_COLS,
        )
        from bq_eval.runner.engine.loader import OfflineSqlRunner

        cfg = RunnerConfig(
            current_date_utc=_CLOCK_DATE,
            current_timestamp_utc=_CLOCK_TIMESTAMP,
            default_dataset="agent_eval",
            session_user="full-staging-sa@example.invalid",
        )
        runner = OfflineSqlRunner(cfg)
        if role == "region":
            runner.load_rows("obs_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
            runner.load_rows("platform_traces._AllSpans", (), extra_columns=BRONZE_SPAN_EXTRA_COLS)
            runner.load_rows("obs_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
            runner.load_rows("platform_logs._AllLogs", (), extra_columns=BRONZE_LOG_EXTRA_COLS)
            runner.load_rows(
                "silver_restricted.shape3_payloads", (), extra_columns=SHAPE3_EXTRA_COLS
            )

        errors: list[str] = []
        applied = 0
        for label, stmt in stmts:
            try:
                runner.register_sql(stmt)
                applied += 1
            except (RuntimeError, ValueError) as exc:
                errors.append(f"{label}: {exc}")
                break
        runner.clear_temp_stages()

        if role == "region":
            self._region = runner
        else:
            self._hub = runner

        standin_count = 0
        if role == "hub":
            tbl_rows = runner.conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
            standin_count = sum(
                1
                for (name,) in tbl_rows
                if "standin" in str(name).lower() or str(name).startswith("silver_")
            )
        return DeployStepResult(
            mode=settings.mode,
            statements_total=len(stmts),
            statements_applied=applied,
            statements_skipped=0,
            statements_failed=len(errors),
            standin_table_count=standin_count,
            errors=tuple(errors),
        )

    def seed_region(self, project_id: str, seed: RegionProofSeedBundle) -> dict[str, int]:
        """Populate the regional offline runner using the shared seed bundle."""
        _ = project_id
        from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans

        region = self._runner("region")
        populate_runner_from_spans(region, list(seed.spans), bq_query_jobs=list(seed.bq_query_jobs))
        counts: dict[str, int] = {
            "obs_traces._AllSpans": len(seed.spans),
            "agent_eval.bq_query_jobs": len(seed.bq_query_jobs),
        }
        for table_fqn, rows in seed.table_rows.items():
            region.load_rows(table_fqn, list(rows), append=True)
            counts[table_fqn] = len(rows)
        return counts

    def run_query(
        self,
        role: ProjectRole,
        sql: str,
        *,
        as_identity: str | None = None,
    ) -> tuple[tuple[str, ...], list[dict[str, object]]]:
        """Run a SQL query on the selected offline runner."""
        _ = as_identity
        res = self._runner(role).query(sql)
        return res.columns, [dict(r) for r in res.rows]

    def run_script(
        self,
        role: ProjectRole,
        sql: str,
        *,
        as_identity: str | None = None,
    ) -> None:
        """Execute a multi-statement SQL script on the selected offline runner."""
        _ = as_identity
        self._runner(role).execute_script(sql)

    def call_procedure(
        self,
        role: ProjectRole,
        procedure_fqn: str,
        args_sql: Sequence[str],
        *,
        as_identity: str | None = None,
    ) -> None:
        """Invoke a stored procedure on the selected offline runner."""
        _ = as_identity
        parsed_args: list[str] = []
        for arg in args_sql:
            m = _TS_LITERAL_RE.match(arg.strip())
            parsed_args.append(m.group(1) if m is not None else arg.strip().strip("'"))
        self._runner(role).call_procedure(procedure_fqn, *parsed_args)

    def provision_transfer_identity(
        self,
        config: RegionHubProofConfig,
    ) -> IdentityProvisionResult:
        """IAM provisioning is not exercised offline."""
        _ = config
        return IdentityProvisionResult(status="not_exercised_offline")

    def run_same_location_transfer(
        self,
        spec: HandoffTransferSpec,
        *,
        as_identity: str | None = None,
    ) -> HandoffTransferReceipt:
        """Execute the production transfer template offline via `transfer_region_to_hub_offline`."""
        _ = as_identity
        from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline

        return transfer_region_to_hub_offline(
            self._runner("region"),
            self._runner("hub"),
            spec=spec,
            sql_dir=self._sql_dir,
        )

    def ensure_bridge_bucket(
        self,
        config: RegionHubProofConfig,
        transfer_sa: str | None,
    ) -> BridgeBucketResult:
        """GCS bucket provisioning is not exercised offline."""
        _ = (config, transfer_sa)
        return BridgeBucketResult(status="not_exercised_offline")

    def run_gcs_bridge_transfer(
        self,
        spec: HandoffTransferSpec,
        *,
        as_identity: str | None = None,
    ) -> HandoffTransferReceipt | None:
        """GCS bridge transfer is not exercised offline."""
        _ = (spec, as_identity)
        return None

    def teardown(self, request: TeardownRequest) -> TeardownResult:
        """Close offline runners and mark cloud teardown as not exercised offline."""
        _ = request
        self.close()
        return TeardownResult(status="not_exercised_offline")


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for the region-to-hub live proof driver."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--region-project", help="Regional GCP project ID.")
    parser.add_argument("--hub-project", help="Hub GCP project ID.")
    parser.add_argument("--location", help="BigQuery location (e.g. US, EU, us-central1).")
    parser.add_argument("--source-region", help="Logical source region label (e.g. us-central1).")
    parser.add_argument(
        "--bridge-bucket",
        default=None,
        help="Optional existing GCS bucket for the Mode-3 bridge step.",
    )
    parser.add_argument(
        "--receipt-out",
        type=Path,
        default=REPO_ROOT / DEFAULT_RECEIPT_REL_PATH,
        help="Output path for the air-gapped JSON receipt.",
    )
    parser.add_argument("--keep", action="store_true", help="Keep created cloud resources.")
    parser.add_argument(
        "--teardown-only",
        action="store_true",
        help="Only tear down resources carrying the driver label.",
    )
    parser.add_argument(
        "--plan",
        action="store_true",
        help="Print every external command in order without executing any.",
    )
    parser.add_argument(
        "--log-out",
        type=Path,
        default=None,
        help="Optional log file path outside the repository for raw CLI command traces.",
    )
    parser.add_argument("--run-id", default="proof01", help="Short run suffix for ephemeral names.")
    parser.add_argument(
        "--dataset-prefix",
        default="",
        help="Optional safe identifier prefix for all regional and hub datasets (e.g. bqeval_proof_).",
    )
    parser.add_argument(
        "--rap-grantee",
        default=None,
        help="Explicit row-access-policy grantee on unit_entitlements (user:, group:, serviceAccount:, or domain:; required for live runs).",
    )
    parser.add_argument(
        "--verify-receipt",
        type=Path,
        default=None,
        help="Validate an existing region-hub receipt JSON offline and exit.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for live run, `--plan` preview, `--teardown-only`, or `--verify-receipt`."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.verify_receipt is not None:
        provenance = collect_provenance()
        payload = json.loads(args.verify_receipt.read_text(encoding="utf-8"))
        errors = validate_region_hub_receipt(payload, current_sql_hashes=provenance.sql_file_sha256)
        if errors:
            for err in errors:
                print(f"ERROR: {err}", file=sys.stderr)
            return 1
        print(json.dumps({"status": "OK", "path": str(args.verify_receipt)}))
        return 0

    missing = [
        flag
        for flag, val in (
            ("--region-project", args.region_project),
            ("--hub-project", args.hub_project),
            ("--location", args.location),
            ("--source-region", args.source_region),
        )
        if not val
    ]
    if missing:
        parser.error(f"the following arguments are required: {', '.join(missing)}")

    if not (args.plan or args.teardown_only) and not args.rap_grantee:
        parser.error(
            "live execution requires an explicit --rap-grantee (user:, group:, serviceAccount:, or domain:)"
        )

    config = RegionHubProofConfig(
        region_project=args.region_project,
        hub_project=args.hub_project,
        location=args.location,
        source_region=args.source_region,
        bridge_bucket=args.bridge_bucket,
        receipt_out=args.receipt_out,
        keep=args.keep,
        teardown_only=args.teardown_only,
        plan_only=args.plan,
        log_out=args.log_out,
        sql_dir=SQL_DIR,
        run_id=args.run_id,
        dataset_prefix=args.dataset_prefix,
        rap_grantee=args.rap_grantee or "group:bq-eval-readers@example.com",
    )
    adapter = BigQueryCliProofAdapter(config=config)
    provenance = collect_provenance()
    try:
        result = run_region_hub_proof(config, adapter, provenance=provenance)
    except RegionHubProofError as exc:
        adapter.flush_log()
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    adapter.flush_log()
    if config.plan_only:
        for idx, cmd in enumerate(adapter.recorded_commands, start=1):
            print(f"{idx:03d}: {cmd}")
        return 0
    print(json.dumps({"status": "OK", "adapter_kind": result.get("adapter_kind")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
