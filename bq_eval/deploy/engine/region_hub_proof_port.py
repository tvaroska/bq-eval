"""Port protocol and typed config/result records for the two-project region-hub live proof."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import HandoffTransferReceipt, HandoffTransferSpec
from bq_eval.core.engine.live_proof_seed import RegionProofSeedBundle

DRIVER_LABEL_KEY = "bq_eval_proof"
DRIVER_LABEL_VALUE = "region_hub_live"
DRIVER_LABELS: Mapping[str, str] = {DRIVER_LABEL_KEY: DRIVER_LABEL_VALUE}

REGION_DATASETS: tuple[str, ...] = (
    "obs_traces",
    "obs_logs",
    "silver_internal",
    "silver_ref",
    "silver_open",
    "silver_restricted",
    "agent_eval",
    "agent_eval_internal",
    "agent_eval_handoff",
)
HUB_DATASETS: tuple[str, ...] = (
    "agent_eval",
    "agent_eval_handoff",
)

ProjectRole = Literal["region", "hub"]


@dataclass(frozen=True)
class RegionHubProofConfig:
    """Validated inputs for one region-to-hub proof run."""

    region_project: str
    hub_project: str
    location: str
    source_region: str
    bridge_bucket: str | None = None
    receipt_out: Path = Path("benchmarks/results/region_hub_live_receipt.json")
    keep: bool = False
    teardown_only: bool = False
    plan_only: bool = False
    log_out: Path | None = None
    sql_dir: Path | None = None
    run_id: str = "proof01"
    dataset_prefix: str = ""
    rap_grantee: str = "group:bq-eval-readers@example.com"


@dataclass(frozen=True)
class DeployStepResult:
    """Outcome of deploying one bootstrap mode onto a project."""

    mode: str
    statements_total: int
    statements_applied: int
    statements_skipped: int
    statements_failed: int
    standin_table_count: int
    errors: tuple[str, ...] = ()


@dataclass(frozen=True)
class IdentityProvisionResult:
    """Outcome of provisioning the ephemeral least-privilege transfer service account."""

    status: Literal["provisioned", "not_exercised_offline", "planned"]
    service_account_email: str | None = None
    grants_applied: tuple[str, ...] = ()


@dataclass(frozen=True)
class BridgeBucketResult:
    """Outcome of preparing the GCS storage-bridge bucket."""

    status: Literal["ready", "not_exercised_offline", "planned"]
    bucket_name: str | None = None
    created_bucket: bool = False
    staging_gcs_uri: str = ""


@dataclass(frozen=True)
class TeardownResult:
    """Outcome of deleting driver-labelled resources."""

    status: Literal["completed", "skipped_keep", "not_exercised_offline", "planned"]
    deleted_datasets: tuple[str, ...] = ()
    refused_unlabelled: tuple[str, ...] = ()
    deleted_service_account: bool = False
    deleted_bucket_objects: bool = False
    deleted_bucket: bool = False


@dataclass(frozen=True)
class TeardownRequest:
    """Parameters passed to `RegionHubProofPort.teardown`."""

    region_project: str
    hub_project: str
    region_datasets: tuple[str, ...]
    hub_datasets: tuple[str, ...]
    transfer_sa: str | None = None
    bridge_bucket: str | None = None
    created_bucket: bool = False
    bridge_prefix: str = ""


class RegionHubProofPort(Protocol):
    """Minimal external-execution Port shared by the live CLI and offline runner adapters."""

    @property
    def adapter_kind(self) -> Literal["live_cli", "offline_runner", "plan"]:
        """Return whether this adapter runs live CLI commands, offline SQLite, or plan preview."""
        ...

    def preflight_check_datasets(
        self,
        role: ProjectRole,
        project_id: str,
        datasets: Sequence[str],
    ) -> list[str]:
        """Return any existing datasets in `datasets` that lack the driver's ownership label."""
        ...

    def deploy_mode(
        self,
        role: ProjectRole,
        settings: DeploySettings,
        stmts: Sequence[tuple[str, str]],
    ) -> DeployStepResult:
        """Apply rendered bootstrap statements through the product deploy path."""
        ...

    def label_datasets(
        self,
        role: ProjectRole,
        project_id: str,
        datasets: Sequence[str],
    ) -> None:
        """Ensure target datasets exist and carry the driver's ownership label."""
        ...

    def ensure_bronze_tables(
        self,
        role: ProjectRole,
        project_id: str,
        settings: DeploySettings,
    ) -> None:
        """Create empty Bronze `_AllSpans` and `_AllLogs` tables with explicit BigQuery DDL."""
        ...

    def seed_region(self, project_id: str, seed: RegionProofSeedBundle) -> dict[str, int]:
        """Load the shared proof seed corpus into the regional project and return row counts."""
        ...

    def run_query(
        self,
        role: ProjectRole,
        sql: str,
        *,
        as_identity: str | None = None,
    ) -> tuple[tuple[str, ...], list[dict[str, object]]]:
        """Run a SQL query and return `(column_names, rows)`."""
        ...

    def run_script(
        self,
        role: ProjectRole,
        sql: str,
        *,
        as_identity: str | None = None,
    ) -> None:
        """Execute a multi-statement SQL script."""
        ...

    def call_procedure(
        self,
        role: ProjectRole,
        procedure_fqn: str,
        args_sql: Sequence[str],
        *,
        as_identity: str | None = None,
    ) -> None:
        """Invoke a BigQuery stored procedure."""
        ...

    def provision_transfer_identity(
        self,
        config: RegionHubProofConfig,
    ) -> IdentityProvisionResult:
        """Create an ephemeral transfer service account with least-privilege grants."""
        ...

    def run_same_location_transfer(
        self,
        spec: HandoffTransferSpec,
        *,
        as_identity: str | None = None,
    ) -> HandoffTransferReceipt:
        """Execute the single production transfer template in same-location mode."""
        ...

    def ensure_bridge_bucket(
        self,
        config: RegionHubProofConfig,
        transfer_sa: str | None,
    ) -> BridgeBucketResult:
        """Prepare a GCS bridge bucket (reusing `--bridge-bucket` or creating a labelled one)."""
        ...

    def run_gcs_bridge_transfer(
        self,
        spec: HandoffTransferSpec,
        *,
        as_identity: str | None = None,
    ) -> HandoffTransferReceipt | None:
        """Execute the Mode-3 GCS storage-bridge transfer once; returns None if offline no-op."""
        ...

    def teardown(self, request: TeardownRequest) -> TeardownResult:
        """Delete only resources carrying the driver's label or created in this run."""
        ...
