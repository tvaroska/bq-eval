"""Typed `DeploySettings`: the one settings value that fills the SQL for deploy and the offline runner."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from bq_eval.core.contract.sql_manifest import BootstrapMode

_PROJECT_RE = re.compile(r"^[a-zA-Z0-9_-]{2,64}$")
_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_CATALOG_NAMESPACE_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}\.[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_LOCATION_RE = re.compile(r"^[a-zA-Z0-9_-]{2,32}$")
_CONNECTION_RE = re.compile(r"^[a-zA-Z0-9_.-]{3,128}$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_PREFIX_RE = re.compile(r"^[a-zA-Z0-9_./-]*$")
_ENDPOINT_RE = re.compile(r"^[a-zA-Z0-9_./:-]{2,256}$")
_ICEBERG_METADATA_URI_RE = re.compile(
    r"^(?:"
    r"(?:gs|s3)://[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]/[a-zA-Z0-9_./-]+\.json"
    r"|abfss://[a-z0-9][a-z0-9-]{1,62}(?:@[a-z0-9]{3,24}\.dfs\.core\.windows\.net)?/[a-zA-Z0-9_./-]+\.json"
    r")$"
)
_FOUR_PART_TABLE_RE = re.compile(
    r"^[a-zA-Z0-9_-]{2,64}\.[a-zA-Z_][a-zA-Z0-9_]{0,127}\.[a-zA-Z_][a-zA-Z0-9_]{0,127}\.[a-zA-Z_][a-zA-Z0-9_]{0,127}$"
)
_RAP_GRANTEE_RE = re.compile(r"^(?:user|group|serviceAccount|domain):[a-zA-Z0-9_.@+-]+$")

MulticloudAdapterMode = Literal["mode_1_direct", "mode_2_federated_open", "mode_3_staged_hub"]


def default_connection_id_for_location(location: str) -> str:
    """Return the location-qualified BigQuery Cloud Resource connection ID."""
    cleaned = location.strip().lower() or "us"
    return f"{cleaned}.vertex_ai_connection"


def _require_match(value: str, pattern: re.Pattern[str], name: str) -> str:
    cleaned = value.strip()
    if not cleaned or not pattern.fullmatch(cleaned) or ".." in cleaned:
        raise ValueError(f"Invalid {name} {value!r}: must match {pattern.pattern}")
    return cleaned


class DeploySettings(BaseModel):
    """Single validated deployment configuration threaded across Silver, Gold, CLI and the offline runner."""

    model_config = ConfigDict(frozen=True, extra="forbid", str_strip_whitespace=True)

    mode: BootstrapMode = "gold"
    project_id: str = "showcase-project"
    dataset_id: str = "agent_eval"
    location: str = "US"
    connection_id: str = "us.vertex_ai_connection"
    payload_bucket: str | None = None
    payload_prefix: str = "bq-eval/"
    traces_dataset_id: str = "obs_traces"
    platform_traces_dataset_id: str = "silver_internal"
    platform_traces_table_id: str = "platform_spans"
    logs_dataset_id: str = "obs_logs"
    platform_logs_dataset_id: str = "silver_internal"
    platform_logs_table_id: str = "platform_logs"
    seed_dataset_id: str = "agent_eval_seed"
    silver_internal_dataset: str = "silver_internal"
    silver_ref_dataset: str = "silver_ref"
    silver_open_dataset: str = "silver_open"
    silver_restricted_dataset: str = "silver_restricted"
    workflow_events_sor_dataset: str | None = None
    workflow_events_platform_dataset: str | None = None
    workflow_events_app_dataset: str | None = None
    gold_internal_dataset: str = "agent_eval_internal"
    gold_handoff_dataset: str = "agent_eval_handoff"
    source_region: str = "local"
    hub_mode: bool | None = None
    # Two missed 60m transfer windows (operations cadence 15-60m; matches the 2h scheduled look-back).
    handoff_staleness_minutes: int = Field(default=120, gt=0)
    hub_expected_regions: tuple[str, ...] = ()
    read_margin_minutes: int = Field(default=60, gt=0)
    settle_minutes: int = Field(default=5, gt=0)
    gold_lookback_hours: int = Field(default=720, gt=0)
    outcome_lookback_days: int | None = Field(default=None, gt=0)
    shape3_prefix: str = "bq-eval/shape3/"
    shape3_format: str = "JSON"
    shape3_metadata_cache_mode: str = ""
    shape3_max_staleness_minutes: int = Field(default=30, gt=0)
    shape3_iceberg_metadata_uri: str = ""
    multicloud_mode: MulticloudAdapterMode | None = None
    lakehouse_catalog_tables: tuple[str, ...] = ()
    flash_judge_endpoint: str = "gemini-3.8-flash"
    argon_judge_endpoint: str = "gemini-4-argon"
    rap_grantee: str = "group:bq-eval-readers@example.com"
    rap_admin_grantee: str = ""

    def _validate_dataset_fields(self) -> None:
        for field_name in (
            "silver_internal_dataset",
            "silver_ref_dataset",
            "silver_open_dataset",
            "silver_restricted_dataset",
            "gold_internal_dataset",
            "gold_handoff_dataset",
            "platform_traces_table_id",
            "platform_logs_table_id",
        ):
            _require_match(getattr(self, field_name), _IDENT_RE, field_name)
        for field_name in (
            "workflow_events_sor_dataset",
            "workflow_events_platform_dataset",
            "workflow_events_app_dataset",
        ):
            raw_opt = getattr(self, field_name)
            if raw_opt is not None and raw_opt != "":
                _require_match(raw_opt, _IDENT_RE, field_name)
        for region in self.hub_expected_regions:
            _require_match(region, _LOCATION_RE, "hub_expected_regions")
        # Bronze read-only inputs may point to a BigLake Metastore `catalog.namespace` path (no hyphenated project IDs).
        for field_name in (
            "traces_dataset_id",
            "platform_traces_dataset_id",
            "logs_dataset_id",
            "platform_logs_dataset_id",
        ):
            raw = getattr(self, field_name).strip()
            if "." in raw:
                if not _CATALOG_NAMESPACE_RE.fullmatch(raw) or ".." in raw:
                    raise ValueError(
                        f"Invalid {field_name} {raw!r}: dotted Bronze paths must be BigLake "
                        "`catalog.namespace` identifiers (no hyphens or project-ID prefixes)."
                    )
            else:
                _require_match(raw, _IDENT_RE, field_name)

    def _validate_shape3_and_lookback(self) -> None:
        clean_prefix = self.payload_prefix.strip().lstrip("/")
        if not _PREFIX_RE.fullmatch(clean_prefix) or ".." in clean_prefix:
            raise ValueError(f"Invalid payload_prefix {self.payload_prefix!r}")
        clean_shape3_prefix = self.shape3_prefix.strip().lstrip("/")
        if not _PREFIX_RE.fullmatch(clean_shape3_prefix) or ".." in clean_shape3_prefix:
            raise ValueError(f"Invalid shape3_prefix {self.shape3_prefix!r}")

        fmt = self.shape3_format.strip().upper()
        if fmt not in {"JSON", "PARQUET", "NEWLINE_DELIMITED_JSON", "ICEBERG"}:
            raise ValueError(f"Invalid shape3_format: {self.shape3_format!r}")
        cache_mode = self.shape3_metadata_cache_mode.strip().upper()
        if cache_mode not in {"", "MANUAL", "AUTOMATIC"}:
            raise ValueError(
                f"Invalid shape3_metadata_cache_mode: {self.shape3_metadata_cache_mode!r}"
            )
        if self.shape3_iceberg_metadata_uri.strip():
            _require_match(
                self.shape3_iceberg_metadata_uri,
                _ICEBERG_METADATA_URI_RE,
                "shape3_iceberg_metadata_uri",
            )
        for tbl in self.lakehouse_catalog_tables:
            _require_match(tbl, _FOUR_PART_TABLE_RE, "lakehouse_catalog_tables")
        if (
            self.outcome_lookback_days is not None
            and self.outcome_lookback_days * 24 < self.gold_lookback_hours
        ):
            raise ValueError(
                f"outcome_lookback_days ({self.outcome_lookback_days}d = "
                f"{self.outcome_lookback_days * 24}h) must be >= gold_lookback_hours "
                f"({self.gold_lookback_hours}h)."
            )

    @model_validator(mode="before")
    @classmethod
    def _default_connection_id_by_location(cls, data: object) -> object:
        if isinstance(data, Mapping) and (
            "connection_id" not in data or data.get("connection_id") is None
        ):
            raw_loc = data.get("location")
            loc = raw_loc if isinstance(raw_loc, str) and raw_loc.strip() else "US"
            return {**data, "connection_id": default_connection_id_for_location(loc)}
        return data

    @model_validator(mode="after")
    def _validate_identifiers(self) -> DeploySettings:
        _require_match(self.project_id, _PROJECT_RE, "project_id")
        _require_match(self.dataset_id, _IDENT_RE, "dataset_id")
        _require_match(self.location, _LOCATION_RE, "location")
        _require_match(self.source_region, _LOCATION_RE, "source_region")
        _require_match(self.connection_id, _CONNECTION_RE, "connection_id")
        _require_match(self.effective_payload_bucket, _BUCKET_RE, "payload_bucket")
        _require_match(self.seed_dataset_id, _IDENT_RE, "seed_dataset_id")
        _require_match(self.flash_judge_endpoint, _ENDPOINT_RE, "flash_judge_endpoint")
        _require_match(self.argon_judge_endpoint, _ENDPOINT_RE, "argon_judge_endpoint")
        _require_match(self.rap_grantee, _RAP_GRANTEE_RE, "rap_grantee")
        if self.rap_admin_grantee.strip():
            _require_match(self.rap_admin_grantee, _RAP_GRANTEE_RE, "rap_admin_grantee")
        self._validate_dataset_fields()
        self._validate_shape3_and_lookback()
        return self

    @property
    def effective_hub_mode(self) -> bool:
        """Return whether Hub-only view variants are active (`hub_mode` if set, else `mode == 'gold-hub'`)."""
        return self.hub_mode if self.hub_mode is not None else (self.mode == "gold-hub")

    @property
    def effective_payload_bucket(self) -> str:
        """Return stripped GCS bucket for Shape-3 payloads (`payload_bucket` or `project_id`)."""
        return (self.payload_bucket or self.project_id).strip()

    @property
    def effective_outcome_lookback_days(self) -> int:
        """Return outcome look-back days (`outcome_lookback_days` if set, else `ceil(gold_lookback_hours / 24)`)."""
        if self.outcome_lookback_days is not None:
            return self.outcome_lookback_days
        return max(1, math.ceil(self.gold_lookback_hours / 24))

    @property
    def normalized_payload_prefix(self) -> str:
        """Return `payload_prefix` stripped of leading slashes with a single trailing `/` when non-empty."""
        cleaned = self.payload_prefix.strip().lstrip("/")
        return f"{cleaned}/" if cleaned and not cleaned.endswith("/") else cleaned

    @property
    def normalized_shape3_prefix(self) -> str:
        """Return `shape3_prefix` stripped of leading slashes with a single trailing `/` when non-empty."""
        cleaned = self.shape3_prefix.strip().lstrip("/")
        return f"{cleaned}/" if cleaned and not cleaned.endswith("/") else cleaned

    @property
    def effective_shape3_format(self) -> str:
        """Return uppercase Shape-3 external table format (`PARQUET`, `JSON`, or `ICEBERG`)."""
        return self.shape3_format.strip().upper()

    @property
    def effective_shape3_cache_mode(self) -> str:
        """Return uppercase BigLake metadata cache mode (defaults to `'MANUAL'` for Parquet, else `''`)."""
        return self.shape3_metadata_cache_mode.strip().upper() or (
            "MANUAL" if self.effective_shape3_format == "PARQUET" else ""
        )

    @property
    def effective_shape3_iceberg_uri(self) -> str:
        """Return Iceberg metadata URI (`shape3_iceberg_metadata_uri` if set, else default GCS metadata path)."""
        cleaned = self.shape3_iceberg_metadata_uri.strip()
        if cleaned:
            return cleaned
        return (
            f"gs://{self.effective_payload_bucket}/"
            f"{self.normalized_shape3_prefix}metadata/v1.metadata.json"
        )

    @property
    def effective_workflow_events_sor_dataset(self) -> str:
        """Return landing dataset for authoritative `workflow_events_sor` (defaults to `silver_internal_dataset`)."""
        return (self.workflow_events_sor_dataset or self.silver_internal_dataset).strip()

    @property
    def effective_workflow_events_platform_dataset(self) -> str:
        """Return landing dataset for platform-control `workflow_events_platform` (defaults to `silver_internal_dataset`)."""
        return (self.workflow_events_platform_dataset or self.silver_internal_dataset).strip()

    @property
    def effective_workflow_events_app_dataset(self) -> str:
        """Return landing dataset for application `workflow_events_app` (defaults to `silver_internal_dataset`)."""
        return (self.workflow_events_app_dataset or self.silver_internal_dataset).strip()

    @property
    def normalized_hub_expected_regions(self) -> tuple[str, ...]:
        """Return deduplicated, stripped expected region IDs rendered into `v_hub_handoff_health`."""
        return tuple(dict.fromkeys(r.strip() for r in self.hub_expected_regions))

    @property
    def payload_uri_pattern(self) -> str:
        """Return GCS wildcard URI pattern (`gs://<bucket>/<shape3_prefix>*`) for Shape-3 BigLake reads."""
        return f"gs://{self.effective_payload_bucket}/{self.normalized_shape3_prefix}*"
