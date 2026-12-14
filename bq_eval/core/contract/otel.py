"""OpenTelemetry GenAI span and payload contracts with serving-physics burndown."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from bq_eval.core.contract.types import NonNegFloat

UNCACHED_INPUT_BURNDOWN_WEIGHT: float = 1.0
CACHED_INPUT_BURNDOWN_WEIGHT: float = 0.1
CACHE_WRITE_5M_BURNDOWN_WEIGHT_1P: float = 1.0
CACHE_WRITE_1H_BURNDOWN_WEIGHT_1P: float = 1.0
OUTPUT_THINKING_BURNDOWN_WEIGHT: float = 4.0

LONG_CONTEXT_THRESHOLD_TOKENS: int = 200_000
LONG_CONTEXT_UNCACHED_BURNDOWN_WEIGHT: float = 2.0
LONG_CONTEXT_CACHED_BURNDOWN_WEIGHT: float = 0.2
LONG_CONTEXT_OUTPUT_BURNDOWN_WEIGHT: float = 7.5

TokenSemantics = Literal["inclusive", "otel"]


class GenAISpanKind(StrEnum):
    """Canonical OpenTelemetry GenAI operation kinds."""

    INVOKE_AGENT = "invoke_agent"
    EXECUTE_TOOL = "execute_tool"
    CHAT = "chat"
    EMBEDDINGS = "embeddings"
    RETRIEVAL = "retrieval"


class FinOpsTrafficType(StrEnum):
    """6-Bucket FinOps cost attribution taxonomy (`prod`, `eval`, `optimize`, `unclassified`)."""

    PRODUCTION_INFERENCE = "production_inference"
    CONFLICT_ESCALATION = "conflict_escalation"
    AGENT_GYM_EVAL = "agent_gym_eval"
    AUTORATER_JUDGE = "autorater_judge"
    OPTIMIZE = "optimize"
    UNCLASSIFIED = "unclassified"


class ServingTrafficType(StrEnum):
    """Serving capacity fulfillment tier returned in `usage_metadata.traffic_type` or native `trafficType`."""

    PROVISIONED_THROUGHPUT = "PROVISIONED_THROUGHPUT"
    PRIORITY = "PRIORITY"
    STANDARD = "STANDARD"
    DEFERRED = "DEFERRED"
    OFFPEAK = "OFFPEAK"
    FLEX = "FLEX"


_SERVING_TRAFFIC_TYPE_ALIASES: dict[str, ServingTrafficType] = {
    "PROVISIONED_THROUGHPUT": ServingTrafficType.PROVISIONED_THROUGHPUT,
    "PRIORITY": ServingTrafficType.PRIORITY,
    "ON_DEMAND_PRIORITY": ServingTrafficType.PRIORITY,
    "STANDARD": ServingTrafficType.STANDARD,
    "ON_DEMAND": ServingTrafficType.STANDARD,
    "DEFERRED": ServingTrafficType.DEFERRED,
    "ON_DEMAND_DEFERRED": ServingTrafficType.DEFERRED,
    "OFFPEAK": ServingTrafficType.OFFPEAK,
    "ON_DEMAND_OFFPEAK": ServingTrafficType.OFFPEAK,
    "FLEX": ServingTrafficType.FLEX,
    "ON_DEMAND_FLEX": ServingTrafficType.FLEX,
}


def normalize_serving_traffic_type(
    value: ServingTrafficType | str | None,
) -> ServingTrafficType:
    """Normalize provider serving-tier aliases (`ON_DEMAND*`, `DEFERRED`, `OFFPEAK`, legacy `FLEX`)."""
    if isinstance(value, ServingTrafficType):
        return value
    if value is None:
        return ServingTrafficType.STANDARD
    cleaned = value.strip().upper()
    resolved = _SERVING_TRAFFIC_TYPE_ALIASES.get(cleaned)
    if resolved is None:
        raise ValueError(
            f"Unsupported serving_traffic_type {value!r}: expected one of "
            f"{sorted(_SERVING_TRAFFIC_TYPE_ALIASES)}."
        )
    return resolved


def _resolve_application_id(
    gcp_apphub_application_id: str | None = None,
    attributes: Mapping[str, Any] | None = None,
) -> str:
    """Resolve portable application ID matching SQL COALESCE precedence."""
    if gcp_apphub_application_id and gcp_apphub_application_id.strip():
        return gcp_apphub_application_id.strip()
    attrs = attributes or {}
    for key in ("gcp.apphub.application.id", "apphub.application.id"):
        val = attrs.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return "unregistered_app"


def _as_utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def compute_weighted_burndown_tokens(  # noqa: PLR0913
    input_tokens: int,
    cached_input_tokens: int,
    output_tokens: int,
    thinking_tokens: int = 0,
    long_context_threshold: int | None = LONG_CONTEXT_THRESHOLD_TOKENS,
    *,
    token_semantics: TokenSemantics = "inclusive",  # noqa: S107
    cache_write_5m_tokens: int = 0,
    cache_write_1h_tokens: int = 0,
    uncached_weight: float = UNCACHED_INPUT_BURNDOWN_WEIGHT,
    cached_weight: float = CACHED_INPUT_BURNDOWN_WEIGHT,
    cache_write_5m_weight: float = CACHE_WRITE_5M_BURNDOWN_WEIGHT_1P,
    cache_write_1h_weight: float = CACHE_WRITE_1H_BURNDOWN_WEIGHT_1P,
    output_weight: float = OUTPUT_THINKING_BURNDOWN_WEIGHT,
    long_uncached_weight: float = LONG_CONTEXT_UNCACHED_BURNDOWN_WEIGHT,
    long_cached_weight: float = LONG_CONTEXT_CACHED_BURNDOWN_WEIGHT,
    long_output_weight: float = LONG_CONTEXT_OUTPUT_BURNDOWN_WEIGHT,
) -> float:
    """Compute span-level weighted burndown tokens with `>200K` total-context cliff.

    Inputs: non-negative token counts, `token_semantics` (`'inclusive'` or `'otel'`), optional
    long-context threshold, and per-token burndown weights.
    Returns: weighted burndown token total as `float`.
    Raises: `ValueError` if any token count is negative or cache tokens exceed `input_tokens`
    under `'inclusive'` semantics.
    """
    if (
        input_tokens < 0
        or cached_input_tokens < 0
        or cache_write_5m_tokens < 0
        or cache_write_1h_tokens < 0
        or output_tokens < 0
        or thinking_tokens < 0
    ):
        raise ValueError("Token counts must be non-negative.")

    cache_total = cached_input_tokens + cache_write_5m_tokens + cache_write_1h_tokens
    if token_semantics == "otel":  # noqa: S105
        uncached_input = input_tokens
        prompt_context = input_tokens + cache_total
    else:
        if cache_total > input_tokens:
            raise ValueError(
                "cached_input_tokens + cache_write_5m_tokens + cache_write_1h_tokens cannot exceed input_tokens."
            )
        uncached_input = input_tokens - cache_total
        prompt_context = input_tokens

    if long_context_threshold is not None and prompt_context > long_context_threshold:
        cliff_scale = long_uncached_weight / uncached_weight if uncached_weight > 0 else 1.0
        return (
            long_uncached_weight * uncached_input
            + long_cached_weight * cached_input_tokens
            + (cache_write_5m_weight * cliff_scale) * cache_write_5m_tokens
            + (cache_write_1h_weight * cliff_scale) * cache_write_1h_tokens
            + long_output_weight * (output_tokens + thinking_tokens)
        )
    return (
        uncached_weight * uncached_input
        + cached_weight * cached_input_tokens
        + cache_write_5m_weight * cache_write_5m_tokens
        + cache_write_1h_weight * cache_write_1h_tokens
        + output_weight * (output_tokens + thinking_tokens)
    )


class OTelGenAISpanRecord(BaseModel):
    """In-memory OpenTelemetry GenAI span record bridged onto Bronze/Silver telemetry."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trace_id: str = Field(..., min_length=1)
    span_id: str = Field(..., min_length=1)
    parent_span_id: str | None = None
    span_name: str = Field(default="invoke_agent")
    start_time: datetime
    end_time: datetime
    receive_time: datetime | None = None
    latency_ms: NonNegFloat
    status_code: str = Field(default="OK")
    otel_span_kind: str = Field(default="SPAN_KIND_INTERNAL")
    span_kind: GenAISpanKind = Field(default=GenAISpanKind.INVOKE_AGENT)
    service_name: str = Field(default="agent-service")
    gcp_apphub_application_id: str | None = None
    gcp_apphub_service_id: str | None = None
    gcp_apphub_workload_id: str | None = None
    agent_name: str = Field(default="primary-agent")
    model_name: str = Field(default="gemini-3.8-flash")
    input_tokens: int = Field(default=0, ge=0)
    cached_input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    thinking_tokens: int = Field(default=0, ge=0)
    token_semantics: TokenSemantics = Field(default="inclusive")
    tool_name: str | None = None
    tool_call_status: str | None = "SUCCESS"
    rule0_pass: bool = True
    finops_traffic_type: FinOpsTrafficType = Field(default=FinOpsTrafficType.PRODUCTION_INFERENCE)
    outcome_id: str | None = None
    outcome_owner: str | None = None
    source_mode: str | None = None
    skill_id: str | None = None
    skill_version: str | None = None
    entity_id: str | None = None
    serving_traffic_type: ServingTrafficType = Field(default=ServingTrafficType.STANDARD)
    request_type_header: str | None = None
    http_status_code: int | None = Field(default=None, ge=100, le=599)
    cache_write_5m_tokens: int = Field(default=0, ge=0)
    cache_write_1h_tokens: int = Field(default=0, ge=0)
    session_id: str | None = None
    turn_index: int | None = Field(default=None, ge=0)
    attributes: dict[str, Any] = Field(default_factory=dict)

    @field_validator("serving_traffic_type", mode="before")
    @classmethod
    def _normalize_serving_tier(cls, value: object) -> object:
        if isinstance(value, (ServingTrafficType, str)):
            return normalize_serving_traffic_type(value)
        return value

    @model_validator(mode="after")
    def _validate_tokens_and_times(self) -> OTelGenAISpanRecord:
        if _as_utc(self.end_time) < _as_utc(self.start_time):
            raise ValueError("end_time must be >= start_time.")
        if (
            self.token_semantics == "inclusive"  # noqa: S105
            and self.cached_input_tokens + self.cache_write_5m_tokens + self.cache_write_1h_tokens
            > self.input_tokens
        ):
            raise ValueError(
                "cached_input_tokens + cache_write_5m_tokens + cache_write_1h_tokens cannot exceed input_tokens."
            )
        return self

    @property
    def resolved_application_id(self) -> str:
        """Return portable application ID from `gcp_apphub_application_id` or fallback span attributes."""
        return _resolve_application_id(
            self.gcp_apphub_application_id,
            self.attributes,
        )

    @property
    def uncached_input_tokens(self) -> int:
        """Return non-cached input tokens (`input_tokens` for `'otel'`, else `input_tokens` minus cache tokens, floored at 0)."""
        if self.token_semantics == "otel":  # noqa: S105
            return self.input_tokens
        return max(
            0,
            self.input_tokens
            - self.cached_input_tokens
            - self.cache_write_5m_tokens
            - self.cache_write_1h_tokens,
        )

    @property
    def prompt_context_tokens(self) -> int:
        """Return total prompt context tokens (`uncached + cache_read + cache_write`) driving `>200K` cliffs."""
        return (
            self.uncached_input_tokens
            + self.cached_input_tokens
            + self.cache_write_5m_tokens
            + self.cache_write_1h_tokens
        )


class TracePayloadRecord(BaseModel):
    """Prompt, retrieved context, and final response payload row bridged onto Silver payloads."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    trace_id: str = Field(..., min_length=1)
    apphub_application_id: str
    ingested_at: datetime
    user_prompt: str
    retrieved_context: str
    final_response: str
    semantic_rubric_id: str = "groundedness_4pt_v1"
    expected_ordinal_score: int = Field(default=4, ge=1, le=4)
