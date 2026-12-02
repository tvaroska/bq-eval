"""Typed `DeploySettings`, bootstrap mode, and offline validation report contracts."""

from __future__ import annotations

import math
import re
from typing import Literal, TypedDict

from pydantic import BaseModel, ConfigDict, Field, model_validator

from bq_eval.core.contract.sql_manifest import BootstrapMode as BootstrapMode

_PROJECT_RE = re.compile(r"^[a-zA-Z0-9_-]{2,64}$")
_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_DATASET_PATH_RE = re.compile(r"^[a-zA-Z0-9_-]{1,128}(?:\.[a-zA-Z_][a-zA-Z0-9_]{0,127})?$")
_LOCATION_RE = re.compile(r"^[a-zA-Z0-9_-]{2,32}$")
_CONNECTION_RE = re.compile(r"^[a-zA-Z0-9_.-]{3,128}$")
_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_PREFIX_RE = re.compile(r"^[a-zA-Z0-9_./-]*$")
_ENDPOINT_RE = re.compile(r"^[a-zA-Z0-9_./:-]{2,256}$")
_GCS_METADATA_URI_RE = re.compile(
    r"^gs://[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]/[a-zA-Z0-9_./-]+\.json$"
)
_RAP_GRANTEE_RE = re.compile(
    r"^(?:allAuthenticatedUsers|(?:user|group|serviceAccount|domain):[a-zA-Z0-9_.@+-]+)$"
)

Shape3Format = Literal["JSON", "PARQUET", "NEWLINE_DELIMITED_JSON", "ICEBERG"]
Shape3CacheMode = Literal["", "MANUAL", "AUTOMATIC"]


class DeploySettingsBodyOverrides(TypedDict, total=False):
    """Typed keyword overrides excluding `project_id` (for functions taking explicit `project_id`)."""

    mode: BootstrapMode
    dataset_id: str
    location: str
    connection_id: str
    payload_bucket: str | None
    payload_prefix: str
    traces_dataset_id: str
    platform_traces_dataset_id: str
    platform_traces_table_id: str
    logs_dataset_id: str
    platform_logs_dataset_id: str
    platform_logs_table_id: str
    seed_dataset_id: str
    silver_internal_dataset: str
    silver_ref_dataset: str
    silver_open_dataset: str
    silver_restricted_dataset: str
    gold_internal_dataset: str
    gold_handoff_dataset: str
    source_region: str
    hub_mode: bool
    read_margin_minutes: int
    settle_minutes: int
    outcome_lookback_days: int | None
    gold_lookback_hours: int
    shape3_prefix: str
    shape3_format: str
    shape3_metadata_cache_mode: str
    shape3_max_staleness_minutes: int
    shape3_iceberg_metadata_uri: str
    flash_judge_endpoint: str
    argon_judge_endpoint: str
    rap_grantee: str
    rap_admin_grantee: str


class DeploySettingsOverrides(DeploySettingsBodyOverrides, total=False):
    """Typed keyword overrides accepted alongside `DeploySettings`."""

    project_id: str


def _require_match(value: str, pattern: re.Pattern[str], name: str) -> str:
    cleaned = value.strip()
    if not cleaned or not pattern.fullmatch(cleaned) or ".." in cleaned:
        raise ValueError(f"Invalid {name} {value!r}: must match {pattern.pattern}")
    return cleaned


class DeploySettings(BaseModel):
    """Single validated deployment configuration threaded across Silver, Gold, and CLI layers."""

    model_config = ConfigDict(frozen=True, extra="forbid")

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
    gold_internal_dataset: str = "agent_eval_internal"
    gold_handoff_dataset: str = "agent_eval_handoff"
    source_region: str = "local"
    hub_mode: bool | None = None
    read_margin_minutes: int = Field(default=60, gt=0)
    settle_minutes: int = Field(default=5, gt=0)
    gold_lookback_hours: int = Field(default=720, gt=0)
    outcome_lookback_days: int | None = Field(default=None, gt=0)
    shape3_prefix: str = "bq-eval/shape3/"
    shape3_format: str = "JSON"
    shape3_metadata_cache_mode: str = ""
    shape3_max_staleness_minutes: int = Field(default=30, gt=0)
    shape3_iceberg_metadata_uri: str = ""
    flash_judge_endpoint: str = "gemini-3.8-flash"
    argon_judge_endpoint: str = "gemini-4-argon"
    rap_grantee: str = "allAuthenticatedUsers"
    rap_admin_grantee: str = ""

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

        for field_name in (
            "silver_internal_dataset",
            "silver_restricted_dataset",
            "gold_internal_dataset",
            "gold_handoff_dataset",
            "platform_traces_table_id",
            "platform_logs_table_id",
        ):
            _require_match(getattr(self, field_name), _IDENT_RE, field_name)
        for field_name in (
            "silver_ref_dataset",
            "silver_open_dataset",
            "traces_dataset_id",
            "platform_traces_dataset_id",
            "logs_dataset_id",
            "platform_logs_dataset_id",
        ):
            raw = getattr(self, field_name).strip()
            pat = _DATASET_PATH_RE if "." in raw else _IDENT_RE
            _require_match(raw, pat, field_name)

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
                _GCS_METADATA_URI_RE,
                "shape3_iceberg_metadata_uri",
            )
        if (
            self.outcome_lookback_days is not None
            and self.outcome_lookback_days * 24 < self.gold_lookback_hours
        ):
            raise ValueError(
                f"outcome_lookback_days ({self.outcome_lookback_days}d = "
                f"{self.outcome_lookback_days * 24}h) must be >= gold_lookback_hours "
                f"({self.gold_lookback_hours}h)."
            )
        return self

    @property
    def effective_hub_mode(self) -> bool:
        return self.hub_mode if self.hub_mode is not None else (self.mode == "gold-hub")

    @property
    def effective_payload_bucket(self) -> str:
        return (self.payload_bucket or self.project_id).strip()

    @property
    def effective_outcome_lookback_days(self) -> int:
        """Single look-back source of truth derived from `gold_lookback_hours` unless explicitly widened."""
        if self.outcome_lookback_days is not None:
            return self.outcome_lookback_days
        return max(1, math.ceil(self.gold_lookback_hours / 24))

    @property
    def normalized_payload_prefix(self) -> str:
        cleaned = self.payload_prefix.strip().lstrip("/")
        return f"{cleaned}/" if cleaned and not cleaned.endswith("/") else cleaned

    @property
    def normalized_shape3_prefix(self) -> str:
        cleaned = self.shape3_prefix.strip().lstrip("/")
        return f"{cleaned}/" if cleaned and not cleaned.endswith("/") else cleaned

    @property
    def effective_shape3_format(self) -> str:
        return self.shape3_format.strip().upper()

    @property
    def effective_shape3_cache_mode(self) -> str:
        return self.shape3_metadata_cache_mode.strip().upper() or (
            "MANUAL" if self.effective_shape3_format == "PARQUET" else ""
        )

    @property
    def effective_shape3_iceberg_uri(self) -> str:
        cleaned = self.shape3_iceberg_metadata_uri.strip()
        if cleaned:
            return cleaned
        return (
            f"gs://{self.effective_payload_bucket}/"
            f"{self.normalized_shape3_prefix}metadata/v1.metadata.json"
        )

    @property
    def payload_uri_pattern(self) -> str:
        return f"gs://{self.effective_payload_bucket}/{self.normalized_shape3_prefix}*"


class BootstrapValidationReport(BaseModel):
    """Deterministic result of `bq-eval bootstrap` offline validation and optional GCP `--dry-run`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    mode: BootstrapMode
    project_id: str
    dataset_id: str
    connection_id: str
    payload_uri_pattern: str
    statement_count: int = Field(..., ge=0)
    checked_count: int = Field(..., ge=0)
    skipped_count: int = Field(..., ge=0)
    schema_column_count: int = Field(..., ge=0)
    unresolved_placeholders: tuple[str, ...] = ()
    errors: tuple[str, ...] = ()
    live_dry_run_executed: bool = False
    live_apply_executed: bool = False

    @property
    def passed(self) -> bool:
        return not self.errors and not self.unresolved_placeholders
