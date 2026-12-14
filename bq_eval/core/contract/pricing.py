"""Single canonical 1P & 3P effective-dated model pricing SKU catalog and normalizer."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from bq_eval.core.contract.otel import LONG_CONTEXT_THRESHOLD_TOKENS
from bq_eval.core.contract.types import NonNegFloat, PosFloat

_MODEL_VERSION_SUFFIX_RE = re.compile(r"-(?:\d{3}|ga|rc|qcd|preview)$")

CATALOG_EFFECTIVE_START = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
LIST_REFRESH_EFFECTIVE_START = datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)
FLASH_STD_EFFECTIVE_START = datetime(2027, 1, 1, 0, 0, 0, tzinfo=UTC)
GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START = datetime(2027, 1, 12, 0, 0, 0, tzinfo=UTC)
CATALOG_EFFECTIVE_END = datetime(2099, 12, 31, 23, 59, 59, tzinfo=UTC)

ModelProvider = Literal["google", "anthropic", "self_hosted"]
ModelLifecycleTrack = Literal["long_term_ga", "short_term_ga", "preview", "legacy_sunset"]

PRIORITY_PAYGO_MULTIPLIER: float = 1.8
STANDARD_PAYGO_MULTIPLIER: float = 1.0
DEFERRED_PAYGO_MULTIPLIER: float = 0.5
OFFPEAK_PAYGO_MULTIPLIER: float = 0.5
FLEX_PAYGO_MULTIPLIER: float = 0.5


class ModelPricingSKU(BaseModel):
    """Effective-dated 1P/3P model pricing, PayGo multipliers, cache floors, and GSU burndown weights."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    model_name: str
    provider: ModelProvider = "google"
    lifecycle_track: ModelLifecycleTrack = "long_term_ga"
    effective_start: datetime
    effective_end: datetime
    input_usd_per_1m: NonNegFloat
    cached_input_usd_per_1m: NonNegFloat
    cache_write_5m_usd_per_1m: NonNegFloat | None = None
    cache_write_1h_usd_per_1m: NonNegFloat | None = None
    output_usd_per_1m: NonNegFloat
    long_context_threshold_tokens: int | None = LONG_CONTEXT_THRESHOLD_TOKENS
    long_context_input_usd_per_1m: NonNegFloat
    long_context_cached_usd_per_1m: NonNegFloat
    long_context_output_usd_per_1m: NonNegFloat
    burndown_uncached_weight: PosFloat = 1.0
    burndown_cached_weight: NonNegFloat = 0.1
    burndown_cache_write_5m_weight: PosFloat = 1.0
    burndown_cache_write_1h_weight: PosFloat = 1.0
    burndown_output_weight: PosFloat = 4.0
    burndown_long_uncached_weight: PosFloat = 2.0
    burndown_long_cached_weight: NonNegFloat = 0.2
    burndown_long_output_weight: PosFloat = 7.5
    priority_paygo_multiplier: PosFloat = Field(default=PRIORITY_PAYGO_MULTIPLIER)
    flex_paygo_multiplier: PosFloat = Field(default=FLEX_PAYGO_MULTIPLIER)
    min_cache_tokens: int = Field(default=0, ge=0)

    @property
    def effective_cache_write_5m_usd_per_1m(self) -> float:
        """Return 5m cache-write USD/1M rate (explicit field if set, else `input_usd_per_1m * burndown_cache_write_5m_weight`)."""
        return (
            self.cache_write_5m_usd_per_1m
            if self.cache_write_5m_usd_per_1m is not None
            else self.input_usd_per_1m * self.burndown_cache_write_5m_weight
        )

    @property
    def effective_cache_write_1h_usd_per_1m(self) -> float:
        """Return 1h cache-write USD/1M rate (explicit field if set, else `input_usd_per_1m * burndown_cache_write_1h_weight`)."""
        return (
            self.cache_write_1h_usd_per_1m
            if self.cache_write_1h_usd_per_1m is not None
            else self.input_usd_per_1m * self.burndown_cache_write_1h_weight
        )


def _gemini4_sku(  # noqa: PLR0913
    model_name: str,
    *,
    lifecycle_track: ModelLifecycleTrack,
    effective_start: datetime,
    effective_end: datetime,
    input_usd: float,
    cached_usd: float,
    output_usd: float,
    cache_write_mult: float = 1.0,
    long_context_threshold: int | None = None,
    long_input_usd: float | None = None,
    long_cached_usd: float | None = None,
    long_output_usd: float | None = None,
) -> ModelPricingSKU:
    cw_usd = round(input_usd * cache_write_mult, 6)
    has_cliff = long_context_threshold is not None
    return ModelPricingSKU(
        model_name=model_name,
        provider="google",
        lifecycle_track=lifecycle_track,
        effective_start=effective_start,
        effective_end=effective_end,
        input_usd_per_1m=input_usd,
        cached_input_usd_per_1m=cached_usd,
        cache_write_5m_usd_per_1m=cw_usd,
        cache_write_1h_usd_per_1m=cw_usd,
        output_usd_per_1m=output_usd,
        long_context_threshold_tokens=long_context_threshold,
        long_context_input_usd_per_1m=long_input_usd if long_input_usd is not None else input_usd,
        long_context_cached_usd_per_1m=(
            long_cached_usd if long_cached_usd is not None else cached_usd
        ),
        long_context_output_usd_per_1m=(
            long_output_usd if long_output_usd is not None else output_usd
        ),
        burndown_uncached_weight=1.0,
        burndown_cached_weight=0.1,
        burndown_cache_write_5m_weight=cache_write_mult,
        burndown_cache_write_1h_weight=cache_write_mult,
        burndown_output_weight=4.0,
        burndown_long_uncached_weight=2.0 if has_cliff else 1.0,
        burndown_long_cached_weight=0.2 if has_cliff else 0.1,
        burndown_long_output_weight=7.5 if has_cliff else 4.0,
        priority_paygo_multiplier=PRIORITY_PAYGO_MULTIPLIER,
        flex_paygo_multiplier=FLEX_PAYGO_MULTIPLIER,
        min_cache_tokens=4096,
    )


# Effective-dated pricing schedule mirrored 1:1 by `MERGE INTO agent_eval.model_pricing_catalog`
# in `sql/gold/shared/pricing_seed.sql` (`ADR-079`). Historical `2026-01-01..2026-12-01` windows
# preserve recorded `2026-11` receipts while `2026-12-01`, `2027-01-01`, and `2027-01-12` capture
# current public GA Gemini 4/Flash list rates and the `1.25x` Gemini 4 cache-write TTL cutover.
MODEL_PRICING_SCHEDULE: tuple[ModelPricingSKU, ...] = (
    ModelPricingSKU(
        model_name="gemini-3.5-flash-lite",
        provider="google",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=LIST_REFRESH_EFFECTIVE_START,
        input_usd_per_1m=0.075,
        cached_input_usd_per_1m=0.0075,
        cache_write_5m_usd_per_1m=0.075,
        cache_write_1h_usd_per_1m=0.075,
        output_usd_per_1m=0.30,
        long_context_threshold_tokens=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_context_input_usd_per_1m=0.15,
        long_context_cached_usd_per_1m=0.015,
        long_context_output_usd_per_1m=1.125,
        min_cache_tokens=1024,
    ),
    ModelPricingSKU(
        model_name="gemini-3.5-flash-lite",
        provider="google",
        lifecycle_track="long_term_ga",
        effective_start=LIST_REFRESH_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd_per_1m=0.30,
        cached_input_usd_per_1m=0.03,
        cache_write_5m_usd_per_1m=0.30,
        cache_write_1h_usd_per_1m=0.30,
        output_usd_per_1m=2.50,
        long_context_threshold_tokens=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_context_input_usd_per_1m=0.60,
        long_context_cached_usd_per_1m=0.06,
        long_context_output_usd_per_1m=9.375,
        min_cache_tokens=1024,
    ),
    ModelPricingSKU(
        model_name="gemini-3.8-flash",
        provider="google",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=LIST_REFRESH_EFFECTIVE_START,
        input_usd_per_1m=0.15,
        cached_input_usd_per_1m=0.015,
        cache_write_5m_usd_per_1m=0.15,
        cache_write_1h_usd_per_1m=0.15,
        output_usd_per_1m=0.60,
        long_context_threshold_tokens=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_context_input_usd_per_1m=0.30,
        long_context_cached_usd_per_1m=0.030,
        long_context_output_usd_per_1m=2.25,
        min_cache_tokens=1024,
    ),
    ModelPricingSKU(
        model_name="gemini-3.8-flash",
        provider="google",
        lifecycle_track="long_term_ga",
        effective_start=LIST_REFRESH_EFFECTIVE_START,
        effective_end=FLASH_STD_EFFECTIVE_START,
        input_usd_per_1m=0.75,
        cached_input_usd_per_1m=0.075,
        cache_write_5m_usd_per_1m=0.75,
        cache_write_1h_usd_per_1m=0.75,
        output_usd_per_1m=3.75,
        long_context_threshold_tokens=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_context_input_usd_per_1m=1.50,
        long_context_cached_usd_per_1m=0.15,
        long_context_output_usd_per_1m=14.0625,
        min_cache_tokens=1024,
    ),
    ModelPricingSKU(
        model_name="gemini-3.8-flash",
        provider="google",
        lifecycle_track="long_term_ga",
        effective_start=FLASH_STD_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd_per_1m=1.50,
        cached_input_usd_per_1m=0.15,
        cache_write_5m_usd_per_1m=1.50,
        cache_write_1h_usd_per_1m=1.50,
        output_usd_per_1m=7.50,
        long_context_threshold_tokens=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_context_input_usd_per_1m=3.00,
        long_context_cached_usd_per_1m=0.30,
        long_context_output_usd_per_1m=28.125,
        min_cache_tokens=1024,
    ),
    _gemini4_sku(
        "gemini-4-argon",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=LIST_REFRESH_EFFECTIVE_START,
        input_usd=1.25,
        cached_usd=0.125,
        output_usd=5.00,
        cache_write_mult=1.0,
        long_context_threshold=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_input_usd=2.50,
        long_cached_usd=0.250,
        long_output_usd=18.75,
    ),
    _gemini4_sku(
        "gemini-4-argon",
        lifecycle_track="legacy_sunset",
        effective_start=LIST_REFRESH_EFFECTIVE_START,
        effective_end=GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START,
        input_usd=4.00,
        cached_usd=0.20,
        output_usd=20.00,
        cache_write_mult=1.0,
        long_context_threshold=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_input_usd=8.00,
        long_cached_usd=0.40,
        long_output_usd=75.00,
    ),
    _gemini4_sku(
        "gemini-4-argon",
        lifecycle_track="legacy_sunset",
        effective_start=GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd=4.00,
        cached_usd=0.20,
        output_usd=20.00,
        cache_write_mult=1.25,
        long_context_threshold=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_input_usd=8.00,
        long_cached_usd=0.40,
        long_output_usd=75.00,
    ),
    _gemini4_sku(
        "gemini-4-carbon",
        lifecycle_track="short_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=LIST_REFRESH_EFFECTIVE_START,
        input_usd=1.25,
        cached_usd=0.125,
        output_usd=5.00,
        cache_write_mult=1.0,
        long_context_threshold=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_input_usd=2.50,
        long_cached_usd=0.250,
        long_output_usd=18.75,
    ),
    _gemini4_sku(
        "gemini-4-carbon",
        lifecycle_track="short_term_ga",
        effective_start=LIST_REFRESH_EFFECTIVE_START,
        effective_end=GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START,
        input_usd=4.00,
        cached_usd=0.20,
        output_usd=20.00,
        cache_write_mult=1.0,
        long_context_threshold=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_input_usd=8.00,
        long_cached_usd=0.40,
        long_output_usd=75.00,
    ),
    _gemini4_sku(
        "gemini-4-carbon",
        lifecycle_track="short_term_ga",
        effective_start=GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd=4.00,
        cached_usd=0.20,
        output_usd=20.00,
        cache_write_mult=1.25,
        long_context_threshold=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_input_usd=8.00,
        long_cached_usd=0.40,
        long_output_usd=75.00,
    ),
    _gemini4_sku(
        "gemini-4-neon",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START,
        input_usd=3.00,
        cached_usd=0.15,
        output_usd=15.00,
        cache_write_mult=1.0,
        long_context_threshold=None,
    ),
    _gemini4_sku(
        "gemini-4-neon",
        lifecycle_track="long_term_ga",
        effective_start=GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd=3.00,
        cached_usd=0.15,
        output_usd=15.00,
        cache_write_mult=1.25,
        long_context_threshold=None,
    ),
    _gemini4_sku(
        "gemini-4-hydrogen",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START,
        input_usd=1.50,
        cached_usd=0.075,
        output_usd=7.50,
        cache_write_mult=1.0,
        long_context_threshold=None,
    ),
    _gemini4_sku(
        "gemini-4-hydrogen",
        lifecycle_track="long_term_ga",
        effective_start=GEMINI4_CACHE_WRITE_TTL_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd=1.50,
        cached_usd=0.075,
        output_usd=7.50,
        cache_write_mult=1.25,
        long_context_threshold=None,
    ),
    ModelPricingSKU(
        model_name="text-embedding-005",
        provider="google",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd_per_1m=0.025,
        cached_input_usd_per_1m=0.0,
        cache_write_5m_usd_per_1m=0.0,
        cache_write_1h_usd_per_1m=0.0,
        output_usd_per_1m=0.0,
        long_context_threshold_tokens=None,
        long_context_input_usd_per_1m=0.025,
        long_context_cached_usd_per_1m=0.0,
        long_context_output_usd_per_1m=0.0,
        burndown_uncached_weight=1.0,
        burndown_cached_weight=0.0,
        burndown_cache_write_5m_weight=1.0,
        burndown_cache_write_1h_weight=1.0,
        burndown_output_weight=1.0,
        burndown_long_uncached_weight=1.0,
        burndown_long_cached_weight=0.0,
        burndown_long_output_weight=1.0,
        min_cache_tokens=0,
    ),
    ModelPricingSKU(
        model_name="ai_evaluate_agent_managed",
        provider="google",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd_per_1m=0.15,
        cached_input_usd_per_1m=0.015,
        cache_write_5m_usd_per_1m=0.15,
        cache_write_1h_usd_per_1m=0.15,
        output_usd_per_1m=0.60,
        long_context_threshold_tokens=LONG_CONTEXT_THRESHOLD_TOKENS,
        long_context_input_usd_per_1m=0.30,
        long_context_cached_usd_per_1m=0.030,
        long_context_output_usd_per_1m=2.25,
        min_cache_tokens=0,
    ),
    ModelPricingSKU(
        model_name="claude-sonnet-4-6",
        provider="anthropic",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd_per_1m=3.00,
        cached_input_usd_per_1m=0.30,
        cache_write_5m_usd_per_1m=3.75,
        cache_write_1h_usd_per_1m=6.00,
        output_usd_per_1m=15.00,
        long_context_threshold_tokens=None,
        long_context_input_usd_per_1m=3.00,
        long_context_cached_usd_per_1m=0.30,
        long_context_output_usd_per_1m=15.00,
        burndown_uncached_weight=1.0,
        burndown_cached_weight=0.1,
        burndown_cache_write_5m_weight=1.25,
        burndown_cache_write_1h_weight=2.0,
        burndown_output_weight=5.0,
        burndown_long_uncached_weight=1.0,
        burndown_long_cached_weight=0.1,
        burndown_long_output_weight=5.0,
        priority_paygo_multiplier=PRIORITY_PAYGO_MULTIPLIER,
        flex_paygo_multiplier=FLEX_PAYGO_MULTIPLIER,
        min_cache_tokens=1024,
    ),
    ModelPricingSKU(
        model_name="claude-opus-4-6",
        provider="anthropic",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd_per_1m=15.00,
        cached_input_usd_per_1m=1.50,
        cache_write_5m_usd_per_1m=18.75,
        cache_write_1h_usd_per_1m=30.00,
        output_usd_per_1m=75.00,
        long_context_threshold_tokens=None,
        long_context_input_usd_per_1m=15.00,
        long_context_cached_usd_per_1m=1.50,
        long_context_output_usd_per_1m=75.00,
        burndown_uncached_weight=1.0,
        burndown_cached_weight=0.1,
        burndown_cache_write_5m_weight=1.25,
        burndown_cache_write_1h_weight=2.0,
        burndown_output_weight=5.0,
        burndown_long_uncached_weight=1.0,
        burndown_long_cached_weight=0.1,
        burndown_long_output_weight=5.0,
        priority_paygo_multiplier=PRIORITY_PAYGO_MULTIPLIER,
        flex_paygo_multiplier=FLEX_PAYGO_MULTIPLIER,
        min_cache_tokens=2048,
    ),
    ModelPricingSKU(
        model_name="claude-sonnet-5-5",
        provider="anthropic",
        lifecycle_track="long_term_ga",
        effective_start=CATALOG_EFFECTIVE_START,
        effective_end=CATALOG_EFFECTIVE_END,
        input_usd_per_1m=3.00,
        cached_input_usd_per_1m=0.30,
        cache_write_5m_usd_per_1m=3.75,
        cache_write_1h_usd_per_1m=6.00,
        output_usd_per_1m=15.00,
        long_context_threshold_tokens=None,
        long_context_input_usd_per_1m=3.00,
        long_context_cached_usd_per_1m=0.30,
        long_context_output_usd_per_1m=15.00,
        burndown_uncached_weight=1.0,
        burndown_cached_weight=0.1,
        burndown_cache_write_5m_weight=1.25,
        burndown_cache_write_1h_weight=2.0,
        burndown_output_weight=5.0,
        burndown_long_uncached_weight=1.0,
        burndown_long_cached_weight=0.1,
        burndown_long_output_weight=5.0,
        priority_paygo_multiplier=PRIORITY_PAYGO_MULTIPLIER,
        flex_paygo_multiplier=FLEX_PAYGO_MULTIPLIER,
        min_cache_tokens=1024,
    ),
)

# Current-default SKU fallback map (`v_default_model_pricing` mirrors these 11 rows 1:1 when
# `model_pricing_catalog` is empty; reflects the latest scheduled rate per model).
DEFAULT_MODEL_SKUS: dict[str, ModelPricingSKU] = {
    sku.model_name: sku
    for sku in sorted(MODEL_PRICING_SCHEDULE, key=lambda s: (s.model_name, s.effective_start))
}

JUDGE_MODEL_ENDPOINTS: dict[str, str] = {
    "gemini-3.8-flash": "gemini_3_8_flash_judge",
    "gemini-4-argon": "gemini_4_argon_judge",
}

MANAGED_EVALUATE_AGENT_METRICS: tuple[str, ...] = (
    "tool_use_quality_v1",
    "final_response_quality_v1",
    "hallucination_v1",
    "safety_v1",
    "multi_turn_task_success_v1",
    "multi_turn_tool_use_quality_v1",
    "multi_turn_trajectory_quality_v1",
)


def normalize_model_name(model_name: str) -> str:
    """Normalize a raw model identifier for SKU lookup.

    Inputs: `model_name` string (may include publisher path prefix, `@region`, or version suffix).
    Returns: canonical SKU key string; never raises.
    """
    cleaned = model_name.strip()
    if "@" in cleaned:
        cleaned = cleaned.split("@", 1)[0]
    if "/" in cleaned:
        cleaned = cleaned.rsplit("/", 1)[-1]
    if cleaned in DEFAULT_MODEL_SKUS:
        return cleaned
    return _MODEL_VERSION_SUFFIX_RE.sub("", cleaned)


def resolve_model_pricing_sku(
    model_name: str,
    *,
    at_time: datetime | None = None,
) -> ModelPricingSKU | None:
    """Resolve effective-dated `ModelPricingSKU` matching SQL `model_pricing_catalog` precedence.

    When `at_time` is provided, selects the matching `(effective_start <= at_time < effective_end)`
    entry ordered by `effective_start DESC, effective_end ASC, input_usd_per_1m ASC` before falling
    back to `DEFAULT_MODEL_SKUS`.
    """
    normalized = normalize_model_name(model_name)
    if at_time is not None:
        ts = at_time.replace(tzinfo=UTC) if at_time.tzinfo is None else at_time.astimezone(UTC)
        matches = [
            sku
            for sku in MODEL_PRICING_SCHEDULE
            if sku.model_name == normalized and sku.effective_start <= ts < sku.effective_end
        ]
        if matches:
            matches.sort(
                key=lambda s: (-s.effective_start.timestamp(), s.effective_end, s.input_usd_per_1m)
            )
            return matches[0]
    return DEFAULT_MODEL_SKUS.get(normalized)
