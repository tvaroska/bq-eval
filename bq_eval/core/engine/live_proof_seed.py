"""Single shared region seed-corpus builder for live BigQuery proofs and offline tests.

Constructs deterministic OTel spans, query cost rows, catalogue rows, burst metrics,
workflow events (including one application free-text sentinel with a synthetic name
and `.invalid` e-mail), judge verdicts, and SME calibration labels for two applications
(one calibrated, one uncalibrated).
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from bq_eval.core.contract.otel import (
    FinOpsTrafficType,
    GenAISpanKind,
    OTelGenAISpanRecord,
    ServingTrafficType,
)
from bq_eval.core.contract.results import BqQueryCostRow, ConfusionMatrix

PROOF_BASE_TIME = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
PROOF_WINDOW_FROM = "2026-11-25T09:00:00+00:00"
PROOF_WINDOW_TO = "2026-11-25T11:00:00+00:00"

CALIBRATED_APP_ID = "shared-global-app"
UNCALIBRATED_APP_ID = "shared-partner-app"

FREE_TEXT_SENTINEL_NAME = "Jordan Vance"
FREE_TEXT_SENTINEL_EMAIL = "jordan.vance@example.invalid"
FREE_TEXT_SENTINEL_SENTENCE = (
    "Customer Jordan Vance (jordan.vance@example.invalid) "
    "said the mortgage quote of 412,000 USD was wrong"
)


@dataclass(frozen=True)
class RegionProofSeedBundle:
    """Complete deterministic regional seed payload shared by offline rehearsal and live runs."""

    source_region: str
    window_from: str
    window_to: str
    calibrated_app_id: str
    uncalibrated_app_id: str
    free_text_sentinel: str
    free_text_email: str
    spans: tuple[OTelGenAISpanRecord, ...]
    bq_query_jobs: tuple[BqQueryCostRow, ...]
    table_rows: Mapping[str, tuple[dict[str, object], ...]]


@dataclass(frozen=True)
class _SpanSeedSpec:
    trace_id: str
    span_id: str
    app_id: str
    outcome_id: str
    offset_s: int
    input_tokens: int
    output_tokens: int
    latency_ms: float = 400.0
    status_code: str = "OK"
    rule0_pass: bool = True
    http_status_code: int | None = 200
    session_id: str | None = None
    attributes: Mapping[str, object] | None = None


def _make_proof_span(spec: _SpanSeedSpec) -> OTelGenAISpanRecord:
    start = PROOF_BASE_TIME + timedelta(seconds=spec.offset_s)
    return OTelGenAISpanRecord(
        trace_id=spec.trace_id,
        span_id=spec.span_id,
        parent_span_id=None,
        span_name="invoke_agent",
        start_time=start,
        end_time=start + timedelta(milliseconds=spec.latency_ms),
        latency_ms=spec.latency_ms,
        status_code=spec.status_code,
        otel_span_kind="SPAN_KIND_INTERNAL",
        span_kind=GenAISpanKind.INVOKE_AGENT,
        service_name="agent-service",
        gcp_apphub_application_id=spec.app_id,
        agent_name="default-agent",
        model_name="gemini-3.8-flash",
        input_tokens=spec.input_tokens,
        cached_input_tokens=500,
        output_tokens=spec.output_tokens,
        thinking_tokens=50,
        rule0_pass=spec.rule0_pass,
        finops_traffic_type=FinOpsTrafficType.PRODUCTION_INFERENCE,
        outcome_id=spec.outcome_id,
        serving_traffic_type=ServingTrafficType.STANDARD,
        http_status_code=spec.http_status_code,
        session_id=spec.session_id,
        attributes=dict(spec.attributes) if spec.attributes else {},
    )


def _build_sme_label_rows(
    app_id: str,
    matrix: ConfusionMatrix,
    *,
    tag: str,
    sampling_stratum: str,
    rubric_id: str = "groundedness_4pt_v1",
) -> list[dict[str, object]]:
    labeled_at = (PROOF_BASE_TIME + timedelta(minutes=2)).isoformat()
    buckets = (
        ("tp", matrix.tp, True, True),
        ("fn", matrix.fn, False, True),
        ("tn", matrix.tn, False, False),
        ("fp", matrix.fp, True, False),
    )
    rows: list[dict[str, object]] = []
    for bucket_name, count, judge_pass, sme_pass in buckets:
        for idx in range(count):
            rows.append(
                {
                    "label_id": f"sme-{tag}-{sampling_stratum.lower()}-{bucket_name}-{idx:02d}",
                    "trace_id": f"tr-sme-{tag}-{sampling_stratum.lower()}-{bucket_name}-{idx:02d}",
                    "apphub_application_id": app_id,
                    "rubric_id": rubric_id,
                    "rubric_version": "1.0",
                    "rater_id": "sme-reviewer-a+sme-reviewer-b",
                    "rater_a_id": "sme-reviewer-a",
                    "rater_b_id": "sme-reviewer-b",
                    "sampling_stratum": sampling_stratum,
                    "rule0_pass": True,
                    "rater_a_score": 4 if sme_pass else 1,
                    "rater_b_score": 4 if sme_pass else 1,
                    "human_ordinal_score": 4 if sme_pass else 1,
                    "human_pass": sme_pass,
                    "judge_ordinal_score": 4 if judge_pass else 1,
                    "judge_pass": judge_pass,
                    "judge_model_snapshot_id": "gemini-3.8-flash-001",
                    "judge_prompt_sha256": "proof-prompt-sha256-v1",
                    "calibration_snapshot_id": "proof-cal-snap-v1",
                    "validation_expiry_date": "2099-12-31",
                    "labeled_at": labeled_at,
                }
            )
    return rows


def build_region_proof_seed(
    source_region: str = "us-central1",
    *,
    tag: str = "us",
) -> RegionProofSeedBundle:
    """Build the canonical regional proof seed covering two apps, rule passes/fails, outcomes,
    verdicts, calibration for one app only, query jobs, burst metrics, catalogues, and free text.
    """
    pool_id = f"pool-{tag}"
    cal_spans = [
        _make_proof_span(
            _SpanSeedSpec(
                trace_id=f"tr-{tag}-ok-{i:02d}",
                span_id=f"sp-{tag}-ok-{i:02d}",
                app_id=CALIBRATED_APP_ID,
                outcome_id=f"out-shared-{i % 2}",
                offset_s=i,
                input_tokens=4_000,
                output_tokens=200,
                latency_ms=400.0 if i < 4 else 6_200.0,
                status_code="OK",
                rule0_pass=True,
                http_status_code=200 if i > 0 else 429,
                session_id=f"sess-shared-{tag}",
                attributes={
                    "gcp.apphub.business_unit": "retail",
                    "bq_eval.tenant_id": f"tenant-{tag}",
                },
            )
        )
        for i in range(6)
    ]
    rule_fail_span = _make_proof_span(
        _SpanSeedSpec(
            trace_id=f"tr-{tag}-rulefail-00",
            span_id=f"sp-{tag}-rulefail-00",
            app_id=CALIBRATED_APP_ID,
            outcome_id="out-shared-1",
            offset_s=15,
            input_tokens=2_000,
            output_tokens=100,
            latency_ms=900.0,
            status_code="ERROR",
            rule0_pass=False,
            http_status_code=500,
            session_id=f"sess-shared-{tag}",
            attributes={
                "gcp.apphub.business_unit": "retail",
                "bq_eval.tenant_id": f"tenant-{tag}",
            },
        )
    )
    uncal_spans = [
        _make_proof_span(
            _SpanSeedSpec(
                trace_id=f"tr-{tag}-partner-{i:02d}",
                span_id=f"sp-{tag}-partner-{i:02d}",
                app_id=UNCALIBRATED_APP_ID,
                outcome_id=f"out-partner-{i}",
                offset_s=20 + i,
                input_tokens=4_000,
                output_tokens=100,
                session_id=f"sess-partner-{tag}",
                attributes={
                    "gcp.apphub.business_unit": "retail",
                    "apphub.external": "true",
                },
            )
        )
        for i in range(2)
    ]
    all_spans = (*cal_spans, rule_fail_span, *uncal_spans)

    bq_jobs = (
        BqQueryCostRow(
            job_id=f"job-{tag}-shared",
            apphub_application_id=CALIBRATED_APP_ID,
            outcome_id="out-shared-0",
            total_bytes_billed=1024**3,
            total_slot_ms=500,
            pricing_mode="on_demand",
            query_cost_usd=0.03,
        ),
    )

    verdict_rows: list[dict[str, object]] = [
        {
            "eval_id": f"ev-{tag}-{sp.trace_id}",
            "eval_run_id": f"run-{tag}-1",
            "trace_id": sp.trace_id,
            "apphub_application_id": sp.resolved_application_id,
            "rubric_id": "groundedness_4pt_v1",
            "rubric_version": "1.0",
            "judge_model": "gemini-3.8-flash",
            "judge_model_snapshot_id": "gemini-3.8-flash-001",
            "judge_prompt_sha256": "proof-prompt-sha256-v1",
            "seed": 42,
            "sampling_stratum": "ERROR_OR_SLA_TAIL" if sp.latency_ms > 5000 else "CANARY_5PCT",
            "rule0_pass": sp.rule0_pass,
            "reasoning_trace": f"PRIVATE_RATIONALE_{tag.upper()}_{sp.trace_id}",
            "ordinal_score": 4 if sp.rule0_pass else 1,
            "binary_pass": sp.rule0_pass,
            "judge_status": "SCORED",
            "judge_input_tokens": 300,
            "judge_output_tokens": 50,
            "judge_thinking_tokens": 0,
            "evaluated_at": "2026-11-25T10:06:00+00:00",
        }
        for sp in all_spans
        if sp.rule0_pass
    ]

    sme_rows = [
        *_build_sme_label_rows(
            CALIBRATED_APP_ID,
            ConfusionMatrix(tp=12, fn=1, tn=6, fp=1),
            tag=tag,
            sampling_stratum="HEALTHY_POPULATION",
        ),
        *_build_sme_label_rows(
            CALIBRATED_APP_ID,
            ConfusionMatrix(tp=10, fn=1, tn=5, fp=1),
            tag=tag,
            sampling_stratum="ERROR_OR_SLA_TAIL",
        ),
    ]

    table_rows: dict[str, tuple[dict[str, object], ...]] = {
        "silver_ref.capacity_pools": (
            {
                "order_id": f"ord-{tag}",
                "pool_id": pool_id,
                "runtime_pool_id": pool_id,
                "cloud_provider": "gcp",
                "scope_key": f"gcp:{source_region}:gemini-3.8-flash",
                "model": "gemini-3.8-flash",
                "region": source_region,
                "committed_units": 100.0,
                "unit_rate": 1.2,
                "reserved_capacity_tpm": 3_000_000.0,
                "renewal_type": "FIXED_TERM",
                "expiry_date": "2027-01-01",
                "min_cache_tokens": 2048,
                "supports_priority_paygo": True,
                "emits_traffic_type": True,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            },
        ),
        "silver_ref.capacity_allocations": (
            {
                "allocation_id": f"alloc-{tag}",
                "pool_id": pool_id,
                "order_id": f"ord-{tag}",
                "runtime_pool_id": pool_id,
                "app_id": CALIBRATED_APP_ID,
                "business_unit": "retail",
                "cost_center": f"CC-{tag.upper()}",
                "funded_units": 20.0,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            },
        ),
        "silver_ref.allowed_models": (
            {
                "provider": "google",
                "model": "gemini-3.8-flash",
                "region": source_region,
                "environment": "prod",
                "business_unit": "retail",
                "risk_tier": "RL-3b",
                "app_id": CALIBRATED_APP_ID,
                "is_allowed": True,
                "invokable_status": "active",
                "zdr_allowed": True,
                "lifecycle_tier": "long_term_ga",
                "eol_date": "2027-01-15",
                "deprecation_notice_days": 90,
                "migration_target_model": f"gemini-4-{tag}",
                "min_cache_tokens": 2048,
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            },
        ),
        "silver_open.burst_metrics_1m": (
            {
                "minute_utc": "2026-11-25T10:00:00+00:00",
                "runtime_pool_id": pool_id,
                "trace_owner_app_id": CALIBRATED_APP_ID,
                "risk_tier": "RL-3b",
                "window_sec": 60,
                "weighted_burndown_units": 25_000.0,
                "committed_capacity_units": 100.0,
                "peak_burst_ratio": 1.15,
                "pt_requests": 50,
                "priority_spillover_requests": 2,
                "standard_spillover_requests": 0,
                "involuntary_spillover_requests": 1,
                "http_429_count": 1,
                "gateway_failover_count": 0,
                "caller_retry_count": 0,
            },
        ),
        "silver_internal.workflow_events_sor": (
            {
                "event_id": f"ev-close-{tag}-0",
                "event_time": "2026-11-25T10:05:00+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": "out-shared-0",
                "trace_id": f"tr-{tag}-ok-00",
                "payload_json": json.dumps(
                    {
                        "outcome_status": "succeeded",
                        "evaluation_score_label": "verified",
                    }
                ),
            },
            {
                "event_id": f"ev-close-{tag}-1",
                "event_time": "2026-11-25T10:05:10+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": "out-shared-1",
                "trace_id": f"tr-{tag}-ok-01",
                "payload_json": json.dumps(
                    {
                        "outcome_status": "failed",
                        "evaluation_score_label": "unverified",
                    }
                ),
            },
            {
                "event_id": f"ev-close-{tag}-partner-0",
                "event_time": "2026-11-25T10:05:20+00:00",
                "event_type": "outcome.closed",
                "source_system": "core_ledger",
                "outcome_id": "out-partner-0",
                "trace_id": f"tr-{tag}-partner-00",
                "payload_json": json.dumps(
                    {
                        "outcome_status": "succeeded",
                        "evaluation_score_label": "verified",
                    }
                ),
            },
        ),
        "silver_internal.workflow_events_app": (
            {
                "event_id": f"ev-nudge-{tag}-1",
                "event_time": "2026-11-25T10:04:00+00:00",
                "event_type": "feedback.thumbs_up",
                "source_system": "ui",
                "outcome_id": "out-shared-0",
                "trace_id": f"tr-{tag}-ok-00",
                "nudge_id": "nudge-shared-1",
                "payload_json": "{}",
            },
            {
                "event_id": f"ev-nudge-{tag}-freetext-1",
                "event_time": "2026-11-25T10:04:30+00:00",
                "event_type": "feedback.thumbs_down",
                "source_system": "ui",
                "outcome_id": "out-shared-0",
                "trace_id": f"tr-{tag}-ok-00",
                "nudge_id": "nudge-freetext-1",
                "payload_json": json.dumps({"feedback_reason": FREE_TEXT_SENTINEL_SENTENCE}),
            },
        ),
        "agent_eval_internal.eval_results": tuple(verdict_rows),
        "agent_eval.sme_labels": tuple(sme_rows),
    }

    return RegionProofSeedBundle(
        source_region=source_region,
        window_from=PROOF_WINDOW_FROM,
        window_to=PROOF_WINDOW_TO,
        calibrated_app_id=CALIBRATED_APP_ID,
        uncalibrated_app_id=UNCALIBRATED_APP_ID,
        free_text_sentinel=FREE_TEXT_SENTINEL_SENTENCE,
        free_text_email=FREE_TEXT_SENTINEL_EMAIL,
        spans=all_spans,
        bq_query_jobs=bq_jobs,
        table_rows=table_rows,
    )


def build_live_bronze_table_rows(
    seed: RegionProofSeedBundle,
    *,
    landing_place: str = "obs_traces._AllSpans",
) -> dict[str, tuple[dict[str, object], ...]]:
    """Build Bronze `_AllSpans`, `app_registry`, `workload_thresholds`, and `bq_query_jobs` rows
    from `seed` for BigQuery CLI loading without requiring the offline SQL runner.
    """
    span_rows: list[dict[str, object]] = []
    app_rows: dict[str, dict[str, object]] = {}
    threshold_rows: dict[str, dict[str, object]] = {}
    for sp in seed.spans:
        app_id = sp.resolved_application_id
        bu = str(sp.attributes.get("gcp.apphub.business_unit") or "retail")
        attrs: dict[str, object] = {
            **dict(sp.attributes),
            "gen_ai.operation.name": "invoke_agent",
            "gen_ai.agent.name": sp.agent_name,
            "gen_ai.request.model": sp.model_name,
            "gen_ai.response.model": sp.model_name,
            "gen_ai.usage.input_tokens": sp.input_tokens,
            "gen_ai.usage.output_tokens": sp.output_tokens,
            "gen_ai.usage.cache_read.input_tokens": sp.cached_input_tokens,
            "gen_ai.usage.reasoning.output_tokens": sp.thinking_tokens,
            "gen_ai.input.messages": [{"role": "user", "text": "prompt"}],
            "gen_ai.output.messages": [{"role": "assistant", "text": "response"}],
            "bq_eval.traffic_type": sp.finops_traffic_type.value,
            "bq_eval.serving_tier": sp.serving_traffic_type.value,
        }
        if not sp.rule0_pass:
            attrs["bq_eval.app_failed"] = "true"
        if sp.outcome_id:
            attrs["outcome.id"] = sp.outcome_id
        if sp.session_id:
            attrs["gen_ai.conversation.id"] = sp.session_id
        if sp.http_status_code is not None:
            attrs["http.response.status_code"] = sp.http_status_code
        span_rows.append(
            {
                "trace_id": sp.trace_id,
                "span_id": sp.span_id,
                "parent_span_id": sp.parent_span_id,
                "name": sp.span_name,
                "kind": 1,
                "start_time": sp.start_time.astimezone(UTC).isoformat(),
                "end_time": sp.end_time.astimezone(UTC).isoformat(),
                "receive_time": sp.end_time.astimezone(UTC).isoformat(),
                "status": {"code": 2 if sp.status_code == "ERROR" else 1, "message": ""},
                "trace_state": None,
                "attributes": attrs,
                "resource": {
                    "attributes": {
                        "service.name": sp.service_name,
                        "apphub.application.id": app_id,
                    }
                },
                "instrumentation_scope": {"name": "bq-eval-live-proof", "version": "1.0"},
                "events": [],
                "links": [],
            }
        )
        if app_id not in app_rows:
            app_rows[app_id] = {
                "app_id": app_id,
                "apphub_application_id": app_id,
                "service_name": None,
                "allowed_landing_places": [landing_place],
                "owner": "proof-owner",
                "business_unit": bu,
                "risk_tier": "RL-3b",
                "payload_profile": "ephemeral_sample",
                "sampling_mode": "full",
                "runtime_lane": "agent_runtime",
                "effective_from": "2020-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        if app_id not in threshold_rows:
            threshold_rows[app_id] = {
                "apphub_application_id": app_id,
                "display_name": app_id,
                "cost_center": "CC-RETAIL",
                "sla_latency_ms": 5000.0,
                "max_tool_calls": 8,
                "is_external_counterparty": app_id == seed.uncalibrated_app_id,
                "storage_usd_per_outcome": 0.000020,
                "autonomy_tier": "HUMAN_ON_LOOP",
                "lifecycle_track_policy": "long_term_ga_only",
                "funded_gsus": 20.0 if app_id == seed.calibrated_app_id else 0.0,
                "spillover_tier": "standard",
                "updated_at": PROOF_BASE_TIME.isoformat(),
            }

    job_rows: tuple[dict[str, object], ...] = tuple(
        {
            "job_id": job.job_id,
            "apphub_application_id": job.apphub_application_id,
            "outcome_id": job.outcome_id,
            "total_bytes_billed": job.total_bytes_billed,
            "total_slot_ms": job.total_slot_ms,
            "pricing_mode": job.pricing_mode,
            "query_cost_usd": job.query_cost_usd,
            "created_at": PROOF_BASE_TIME.isoformat(),
        }
        for job in seed.bq_query_jobs
    )
    return {
        "obs_traces._AllSpans": tuple(span_rows),
        "silver_ref.app_registry": tuple(app_rows.values()),
        "agent_eval.workload_thresholds": tuple(threshold_rows.values()),
        "agent_eval.bq_query_jobs": job_rows,
    }
