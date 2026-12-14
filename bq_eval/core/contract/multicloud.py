"""Typed `ADR-046` multi-cloud & multi-region contracts (Modes 1-3, In-Cloud Judge, KMS-HMAC, skew)."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from bq_eval.core.contract.deploy_settings import (
    _FOUR_PART_TABLE_RE,
    _ICEBERG_METADATA_URI_RE,
    MulticloudAdapterMode,
)

CloudProvider = Literal["gcp", "aws", "azure", "onprem"]
_SPOKE_ID_RE = re.compile(r"^[a-zA-Z0-9_-]{2,64}$")
_LOCATION_RE = re.compile(r"^[a-zA-Z0-9_-]{2,32}$")
_CONNECTION_RE = re.compile(r"^[a-zA-Z0-9_.-]{3,128}$")
_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_PROJECT_RE = re.compile(r"^[a-zA-Z0-9_-]{2,64}$")
_MIN_REFRESH_SECONDS = 300


class SpokeCatalogSpec(BaseModel):
    """Contract for a remote cloud spoke federated or staged into a BigQuery Hub (`ADR-046`)."""

    model_config = ConfigDict(frozen=True, extra="forbid", str_strip_whitespace=True)

    spoke_id: str
    cloud_provider: CloudProvider
    mode: MulticloudAdapterMode
    hub_project_id: str
    hub_dataset_id: str = "agent_eval"
    hub_location: str
    connection_id: str
    four_part_table: str = ""
    iceberg_metadata_uri: str = ""
    staging_gcs_uri: str = ""
    refresh_interval_seconds: int = Field(default=300, ge=_MIN_REFRESH_SECONDS)
    max_bytes_billed: int = Field(default=50_000_000_000, gt=0)
    hmac_key_version: int = Field(default=1, ge=1)

    @model_validator(mode="after")
    def _validate_contract(self) -> SpokeCatalogSpec:
        if not _SPOKE_ID_RE.fullmatch(self.spoke_id):
            raise ValueError(f"Invalid spoke_id: {self.spoke_id!r}")
        if not _PROJECT_RE.fullmatch(self.hub_project_id):
            raise ValueError(f"Invalid hub_project_id: {self.hub_project_id!r}")
        if not _IDENT_RE.fullmatch(self.hub_dataset_id):
            raise ValueError(f"Invalid hub_dataset_id: {self.hub_dataset_id!r}")
        if not _LOCATION_RE.fullmatch(self.hub_location):
            raise ValueError(f"Invalid hub_location: {self.hub_location!r}")
        if not _CONNECTION_RE.fullmatch(self.connection_id):
            raise ValueError(f"Invalid connection_id: {self.connection_id!r}")
        if self.four_part_table and not _FOUR_PART_TABLE_RE.fullmatch(self.four_part_table):
            raise ValueError(
                f"four_part_table must be Project.Catalog.Namespace.Table, got {self.four_part_table!r}"
            )
        if self.iceberg_metadata_uri and not _ICEBERG_METADATA_URI_RE.fullmatch(
            self.iceberg_metadata_uri
        ):
            raise ValueError(f"Invalid iceberg_metadata_uri: {self.iceberg_metadata_uri!r}")
        if self.mode in ("mode_1_direct", "mode_2_federated_open") and not (
            self.four_part_table or self.iceberg_metadata_uri
        ):
            raise ValueError(f"{self.mode} requires four_part_table or iceberg_metadata_uri.")
        if self.mode == "mode_3_staged_hub" and not self.staging_gcs_uri.startswith("gs://"):
            raise ValueError("mode_3_staged_hub requires staging_gcs_uri starting with 'gs://'.")
        return self


class InCloudJudgeVerdict(BaseModel):
    """Text-free verdict exported from an in-VPC AWS Bedrock / Azure OpenAI Judge Port (`ADR-046`)."""

    model_config = ConfigDict(frozen=True, extra="forbid", str_strip_whitespace=True)

    trace_id: str
    rubric_id: str
    judge_cloud: Literal["aws", "azure"]
    judge_model_snapshot_id: str
    ordinal_score: int = Field(ge=1, le=4)
    zdr_allowed: bool
    temperature: float = 0.0
    seed: int = 0
    hmac_key_version: int = Field(default=1, ge=1)
    verdict_ts_utc: datetime

    @model_validator(mode="after")
    def _validate_in_cloud_judge(self) -> InCloudJudgeVerdict:
        if not self.zdr_allowed:
            raise ValueError("In-Cloud Judge Port requires allowed_models.zdr_allowed = true.")
        if self.temperature != 0.0:
            raise ValueError("In-Cloud Judge Port requires deterministic temperature = 0.0.")
        if not self.judge_model_snapshot_id:
            raise ValueError("In-Cloud Judge Port requires an immutable judge_model_snapshot_id.")
        return self


class RemoteFragmentWatermark(BaseModel):
    """Skew-watermark evaluator for cross-cloud split traces (`remote_fragment_pending = true`)."""

    model_config = ConfigDict(frozen=True, extra="forbid", str_strip_whitespace=True)

    spoke_id: str
    transfer_watermark_utc: datetime
    catalog_snapshot_utc: datetime | None = None
    refresh_interval_seconds: int = Field(default=_MIN_REFRESH_SECONDS, ge=_MIN_REFRESH_SECONDS)

    def effective_freshness_utc(self) -> datetime:
        """Return conservative freshness watermark across transfer and catalog snapshot."""
        wm = self.transfer_watermark_utc.astimezone(UTC)
        if self.catalog_snapshot_utc is None:
            return wm
        snap = self.catalog_snapshot_utc.astimezone(UTC)
        return min(wm, snap)

    def is_remote_fragment_pending(self, trace_start_utc: datetime) -> bool:
        """Return True when trace_start_utc is newer than the remote spoke's freshness + refresh lag."""
        threshold = self.effective_freshness_utc() - timedelta(
            seconds=self.refresh_interval_seconds
        )
        return trace_start_utc.astimezone(UTC) > threshold
