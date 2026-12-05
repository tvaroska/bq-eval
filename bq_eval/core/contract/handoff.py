"""Contracts for the region-to-hub Gold hand-off schema and Hub Transfer Port (`ADR-055`, `ADR-056`)."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

HandoffTransportMode = Literal["bq_same_location", "gcs_bridge", "offline"]

# Every table here is written by regional staging and read by the transfer from the regional hand-off
# dataset only. The order is the order of the row counts inside the transfer manifest digest.
TRANSFERRED_HANDOFF_TABLES: tuple[str, ...] = (
    "gold_handoff_trace_eval",
    "gold_handoff_outcomes",
    "gold_handoff_outcome_traces",
    "gold_handoff_eval_verdicts",
    "gold_handoff_sme_labels",
    "gold_handoff_bq_query_jobs",
    "gold_handoff_tombstones",
    "gold_handoff_staging_runs",
    "gold_handoff_open_waterfall",
    "gold_handoff_open_kpi",
    "gold_handoff_request_reconciliation",
    "gold_handoff_nudge_events",
    "gold_handoff_burst_metrics_1m",
    "gold_handoff_app_registry",
    "gold_handoff_capacity_pools",
    "gold_handoff_capacity_allocations",
    "gold_handoff_allowed_models",
    "gold_handoff_workload_thresholds",
)

HANDOFF_SCHEMA_TABLES: tuple[str, ...] = (
    *TRANSFERRED_HANDOFF_TABLES,
    "gold_handoff_batches",
)

# Authoritative writer split rendered into `gold_hub_transfer.sql.tpl`: five tables written by
# `refresh_gold_restricted_staging` and the other thirteen by `refresh_gold_open_staging`.
RESTRICTED_HANDOFF_TABLES: tuple[str, ...] = (
    "gold_handoff_trace_eval",
    "gold_handoff_outcomes",
    "gold_handoff_outcome_traces",
    "gold_handoff_tombstones",
    "gold_handoff_staging_runs",
)

OPEN_HANDOFF_TABLES: tuple[str, ...] = tuple(
    t for t in TRANSFERRED_HANDOFF_TABLES if t not in RESTRICTED_HANDOFF_TABLES
)

HANDOFF_PROVENANCE_COLUMNS: tuple[str, ...] = (
    "source_region",
    "window_from_time",
    "window_to_time",
)

# Last column of every transferred table: the regional publish time the Hub watermark advances over.
HANDOFF_WATERMARK_COLUMN = "staged_at"

FORBIDDEN_HANDOFF_COLUMNS: frozenset[str] = frozenset(
    {
        "tenant_id",
        "user_id",
        "platform_user_id",
        "actor_id",
        "act_chain",
        "reasoning_trace",
        "turn_prompt",
        "turn_context",
        "turn_output",
        "step_outputs",
        "prior_history",
        "arguments",
        "results",
        "action_args",
        "payload_json",
        "outcome_subject",
        "app_failure_reason",
    }
)


class HandoffColumnSpec(BaseModel):
    """Single BigQuery column definition in `sql/gold/schema/gold_handoff_*.json`."""

    model_config = ConfigDict(frozen=True)

    name: str
    type: str
    mode: Literal["REQUIRED", "NULLABLE"]
    description: str


HandoffStringKind = Literal[
    "region", "identifier", "code", "code_list", "name", "operator_text", "message"
]
HandoffStringOrigin = Literal["application", "operator", "pipeline"]


class HandoffStringClass(BaseModel):
    """What one `STRING` column of a hand-off table holds and who wrote the value.

    One entry of `sql/gold/schema/string_classes.json`. Regional staging checks every column
    whose origin is `application`; `operator` and `pipeline` columns cross unchanged.
    """

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    string_class: HandoffStringKind = Field(alias="class")
    origin: HandoffStringOrigin


class HandoffTransferSpec(BaseModel):
    """Validated transfer parameters for one regional window into a Gold Hub.

    `source_handoff_dataset` is the only regional dataset a transfer can name.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str
    from_time: str
    to_time: str
    source_project: str
    hub_project: str
    source_handoff_dataset: str = "agent_eval_handoff"
    hub_handoff_dataset: str = "agent_eval_handoff"
    active_window_hours: int = Field(default=720, ge=1)
    transport: HandoffTransportMode = "bq_same_location"
    staging_gcs_uri: str = ""
    batch_id: str = ""


class HandoffTransferReceipt(BaseModel):
    """Deterministic receipt produced after transferring one regional window to a Hub."""

    model_config = ConfigDict(frozen=True)

    source_region: str
    batch_id: str
    window_from_time: str
    window_to_time: str
    watermark_from_time: str = ""
    watermark_to_time: str = ""
    transport_mode: HandoffTransportMode
    trace_eval_count: int = Field(default=0, ge=0)
    outcome_count: int = Field(default=0, ge=0)
    outcome_trace_count: int = Field(default=0, ge=0)
    eval_verdict_count: int = Field(default=0, ge=0)
    sme_label_count: int = Field(default=0, ge=0)
    bq_query_job_count: int = Field(default=0, ge=0)
    tombstone_count: int = Field(default=0, ge=0)
    staging_run_count: int = Field(default=0, ge=0)
    open_waterfall_count: int = Field(default=0, ge=0)
    open_kpi_count: int = Field(default=0, ge=0)
    manifest_sha256: str = Field(min_length=64, max_length=64)
    transferred_at: str
