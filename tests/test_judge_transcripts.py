"""Quail-inspired judge gating transcripts, ARCH-011 allow-list fixes, multi-rubric coalescing, and pre-flight explain."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from bq_eval.cli.app import main as cli_main
from bq_eval.core.contract.otel import OTelGenAISpanRecord, TracePayloadRecord
from bq_eval.core.engine.judge_explain import (
    JudgeExplainSpec,
    estimate_judge_batch_cost,
    format_judge_explain_text,
)
from bq_eval.core.engine.sql_eval import (
    MultiRubricJudgeConfig,
    build_ai_generate_table_judge_sql,
    build_ai_generate_table_multi_rubric_judge_sql,
)
from tests.conftest import (
    make_span,
    normalize_ai_tvf_sql,
    open_runner_for_spans,
    parse_bigquery_sql,
)


def _qualify_offline(sql: str) -> str:
    return (
        sql.replace("`test-proj.agent_eval.", "`agent_eval.")
        .replace("`test-proj.silver_restricted.", "`silver_restricted.")
        .replace("`test-proj.silver_ref.", "`silver_ref.")
    )


def _build_transcript_corpus(
    base: datetime,
) -> tuple[list[OTelGenAISpanRecord], list[TracePayloadRecord]]:
    spans = [
        make_span(
            "tr-pass-canary",
            "sp-tr-1",
            app_id="app-a",
            status_code="OK",
            rule0_pass=True,
            offset_s=0,
            attributes={"gen_ai.output.messages": [{"role": "assistant", "text": "read_doc ok"}]},
            base_time=base,
        ),
        make_span(
            "tr-tail-429",
            "sp-tr-2",
            app_id="app-a",
            status_code="OK",
            rule0_pass=True,
            http_status_code=429,
            offset_s=1,
            attributes={"gen_ai.output.messages": [{"role": "assistant", "text": "retry 429 ok"}]},
            base_time=base,
        ),
        make_span(
            "tr-r0-fail",
            "sp-tr-3",
            app_id="app-a",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=2,
            base_time=base,
        ),
        make_span(
            "tr-missing-ctx",
            "sp-tr-4",
            app_id="app-a",
            status_code="OK",
            rule0_pass=True,
            offset_s=3,
            attributes={"gen_ai.request.previous_interaction_id": "missing-prior"},
            base_time=base,
        ),
        make_span(
            "tr-partial-steps",
            "sp-tr-5",
            app_id="app-a",
            status_code="OK",
            rule0_pass=True,
            offset_s=4,
            attributes={"gen_ai.output.messages_ref": "gs://missing-bucket/steps-missing.json"},
            base_time=base,
        ),
        make_span(
            "tr-blocked-app",
            "sp-tr-6",
            app_id="app-blocked",
            status_code="OK",
            rule0_pass=True,
            offset_s=5,
            base_time=base,
        ),
    ]
    payloads = [
        TracePayloadRecord(
            trace_id="tr-pass-canary",
            apphub_application_id="app-a",
            ingested_at=base,
            user_prompt="Summarize policy.",
            retrieved_context="Policy section 1.",
            final_response="Policy summary grounded in section 1.",
        ),
        TracePayloadRecord(
            trace_id="tr-tail-429",
            apphub_application_id="app-a",
            ingested_at=base,
            user_prompt="Check limit.",
            retrieved_context="Limit is 500.",
            final_response="Limit confirmed as 500 after retry.",
        ),
        TracePayloadRecord(
            trace_id="tr-r0-fail",
            apphub_application_id="app-a",
            ingested_at=base,
            user_prompt="Run invalid action.",
            retrieved_context="",
            final_response="Failed action.",
        ),
        TracePayloadRecord(
            trace_id="tr-missing-ctx",
            apphub_application_id="app-a",
            ingested_at=base,
            user_prompt="Follow-up turn.",
            retrieved_context="Extra note.",
            final_response="Continued response.",
        ),
        TracePayloadRecord(
            trace_id="tr-blocked-app",
            apphub_application_id="app-blocked",
            ingested_at=base,
            user_prompt="Verify blocked app.",
            retrieved_context="Blocked app context.",
            final_response="App response.",
        ),
    ]
    return spans, payloads


def _render_judge_transcript(
    *,
    spans: list[OTelGenAISpanRecord],
    payloads: list[TracePayloadRecord],
    allowed_rules: list[dict[str, object]],
    canary_sample_pct: int = 100,
    include_rule0_failures: bool = False,
) -> str:
    """Execute judge candidate SQL on `OfflineSqlRunner` and format a Quail-style transcript."""
    sql = build_ai_generate_table_judge_sql(
        project_id="test-proj",
        canary_sample_pct=canary_sample_pct,
        include_rule0_failures=include_rule0_failures,
        judge_model_snapshot_id="gemini-3.8-flash-001",
    )
    cand_prefix = _qualify_offline(sql.split("SELECT\n  GENERATE_UUID()")[0])
    cand_query = (
        cand_prefix
        + "\nSELECT trace_id, apphub_application_id, sampling_stratum, COALESCE(tail_root_cause, 'NONE') AS tail_root_cause "
        "FROM candidate_traces ORDER BY trace_id"
    )
    with open_runner_for_spans(spans, payloads=payloads) as runner:
        runner.load_rows("silver_ref.allowed_models", allowed_rules, append=False)
        asked_rows = [dict(r) for r in runner.query(cand_query).rows]
    asked_by_id = {str(r["trace_id"]): r for r in asked_rows}
    lines = [
        f"asked {len(asked_rows)} of {len(spans)}",
        *(
            f"  {r['trace_id']} app={r['apphub_application_id']} stratum={r['sampling_stratum']} cause={r['tail_root_cause']}"
            for r in asked_rows
        ),
        "skipped",
        *(
            f"  {sp.trace_id} app={sp.resolved_application_id}"
            for sp in sorted(spans, key=lambda item: item.trace_id)
            if sp.trace_id not in asked_by_id
        ),
    ]
    return "\n".join(lines)


@pytest.mark.sql_runner
def test_judge_selection_transcript_and_allowlist_precedence() -> None:
    """Pin exact traces sent to `AI.GENERATE_TABLE` and verify DENY-wins, app-override, and EOL gates."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans, payloads = _build_transcript_corpus(base)
    rules: list[dict[str, object]] = [
        # Wildcard ALLOW + same-timestamp app-specific DENY for app-blocked -> app-blocked denied.
        {
            "app_id": "*",
            "model": "gemini-3.8-flash",
            "provider": "google",
            "is_allowed": True,
            "zdr_allowed": True,
            "invokable_status": "active",
            "eol_date": "2028-12-31",
            "effective_from": "2026-01-01T00:00:00+00:00",
            "effective_to": None,
        },
        {
            "app_id": "app-blocked",
            "model": "gemini-3.8-flash",
            "provider": "google",
            "is_allowed": False,
            "zdr_allowed": True,
            "invokable_status": "active",
            "eol_date": "2028-12-31",
            "effective_from": "2026-01-01T00:00:00+00:00",
            "effective_to": None,
        },
        # Equal-timestamp ALLOW for app-blocked must NOT beat DENY above.
        {
            "app_id": "app-blocked",
            "model": "gemini-3.8-flash",
            "provider": "google",
            "is_allowed": True,
            "zdr_allowed": True,
            "invokable_status": "active",
            "eol_date": "2028-12-31",
            "effective_from": "2026-01-01T00:00:00+00:00",
            "effective_to": None,
        },
    ]
    transcript = _render_judge_transcript(
        spans=spans,
        payloads=payloads,
        allowed_rules=rules,
        canary_sample_pct=100,
    )
    assert (
        transcript
        == """asked 2 of 6
  tr-pass-canary app=app-a stratum=CANARY_100PCT cause=NONE
  tr-tail-429 app=app-a stratum=ERROR_OR_SLA_TAIL cause=HTTP_429
skipped
  tr-blocked-app app=app-blocked
  tr-missing-ctx app=app-a
  tr-partial-steps app=app-a
  tr-r0-fail app=app-a"""
    )


@pytest.mark.sql_runner
def test_judge_allowlist_blocks_expired_eol_and_same_timestamp_wildcard_deny() -> None:
    """Expired `eol_date` and same-timestamp wildcard DENY both block judge candidates."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans, payloads = _build_transcript_corpus(base)
    expired_eol_rules: list[dict[str, object]] = [
        {
            "app_id": "*",
            "model": "gemini-3.8-flash",
            "provider": "google",
            "is_allowed": True,
            "zdr_allowed": True,
            "invokable_status": "active",
            "eol_date": "2020-01-01",
            "effective_from": "2026-01-01T00:00:00+00:00",
            "effective_to": None,
        }
    ]
    assert _render_judge_transcript(
        spans=spans, payloads=payloads, allowed_rules=expired_eol_rules
    ).startswith("asked 0 of 6")

    tie_deny_rules: list[dict[str, object]] = [
        {
            "app_id": "*",
            "model": "gemini-3.8-flash",
            "provider": "google",
            "is_allowed": True,
            "zdr_allowed": True,
            "invokable_status": "active",
            "eol_date": "2028-12-31",
            "effective_from": "2026-01-01T00:00:00+00:00",
            "effective_to": None,
        },
        {
            "app_id": "*",
            "model": "gemini-3.8-flash",
            "provider": "google",
            "is_allowed": True,
            "zdr_allowed": False,
            "invokable_status": "active",
            "eol_date": "2028-12-31",
            "effective_from": "2026-01-01T00:00:00+00:00",
            "effective_to": None,
        },
    ]
    assert _render_judge_transcript(
        spans=spans, payloads=payloads, allowed_rules=tie_deny_rules
    ).startswith("asked 0 of 6")


@pytest.mark.unit
def test_multi_rubric_coalesced_judge_sql_and_cli_options() -> None:
    """Coalesced multi-rubric SQL parses cleanly, shares one trace CTE, and preserves CLI flags."""
    rubrics = (
        "groundedness_4pt_v1",
        "tool_trajectory_4pt_v1",
        "completeness_4pt_v1",
        "escalation_policy_4pt_v1",
    )
    sql = build_ai_generate_table_multi_rubric_judge_sql(
        MultiRubricJudgeConfig(
            project_id="test-proj",
            rubric_ids=rubrics,
            canary_sample_pct=10,
            judge_model_snapshot_id="gemini-3.8-flash-001",
            run_id="run-multi-1",
        )
    )
    parsed = parse_bigquery_sql(normalize_ai_tvf_sql(sql), "multi_rubric_judge_sql")
    assert len(parsed) == 1
    assert "CROSS JOIN UNNEST([" in sql
    assert "r0_reasoning_trace STRING NOT NULL, r0_ordinal_score INT64 NOT NULL" in sql
    assert "r3_reasoning_trace STRING NOT NULL, r3_ordinal_score INT64 NOT NULL" in sql
    assert "'gemini-3.8-flash-001' AS judge_model_snapshot_id" in sql
    assert "DIV(" in sql and ", 4)" in sql

    assert (
        cli_main(
            [
                "judge-sql",
                "--project-id",
                "test-proj",
                "--rubric-ids",
                "groundedness_4pt_v1,completeness_4pt_v1",
                "--judge-model-snapshot-id",
                "gemini-3.8-flash-001",
            ]
        )
        == 0
    )
    with pytest.raises(ValueError, match="Duplicate rubric_id"):
        build_ai_generate_table_multi_rubric_judge_sql(
            MultiRubricJudgeConfig(
                project_id="test-proj",
                rubric_ids=("groundedness_4pt_v1", "groundedness_4pt_v1"),
            )
        )


@pytest.mark.unit
def test_judge_explain_cost_savings_cliff_and_cli() -> None:
    """Pre-flight `--explain` quantifies multi-rubric input savings, >200K cliffs, and FLEX pricing."""
    plan = estimate_judge_batch_cost(
        JudgeExplainSpec(
            rubric_ids=(
                "groundedness_4pt_v1",
                "tool_trajectory_4pt_v1",
                "completeness_4pt_v1",
                "escalation_policy_4pt_v1",
            ),
            canary_sample_pct=5,
            total_traces=1000,
            tail_traces=50,
            mean_trace_tokens=4000,
        )
    )
    assert plan.estimated_selected_traces == 98
    assert plan.saved_input_tokens > 0
    assert plan.saved_input_pct >= 70.0
    assert plan.coalesced_cost_usd < plan.separate_cost_usd
    assert plan.hits_long_context_cliff is False
    rendered = format_judge_explain_text(plan)
    assert "SNAPSHOT_NOT_PINNED" in rendered

    cliff_plan = estimate_judge_batch_cost(
        JudgeExplainSpec(
            rubric_ids=("groundedness_4pt_v1", "completeness_4pt_v1"),
            total_traces=100,
            tail_traces=10,
            mean_trace_tokens=205_000,
            flex_tier=True,
            judge_model_snapshot_id="gemini-3.8-flash-001",
        )
    )
    assert cliff_plan.hits_long_context_cliff is True
    assert "LONG_CONTEXT_CLIFF" in "\n".join(cliff_plan.notes)

    assert (
        cli_main(
            [
                "judge-sql",
                "--explain",
                "--rubric-ids",
                "groundedness_4pt_v1,tool_trajectory_4pt_v1,completeness_4pt_v1",
                "--est-traces",
                "500",
                "--est-tail-traces",
                "25",
                "--est-trace-tokens",
                "3000",
                "--flex",
            ]
        )
        == 0
    )


@pytest.mark.sql_runner
def test_arch011_generated_judge_sql_matches_scoped_allowlist_dimensions() -> None:
    """`ARCH-011`: CLI judge SQL enforces region, environment, business_unit, and risk_tier rules."""
    base = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-us-ok",
            "sp-us-ok",
            app_id="app-retail",
            attributes={"gen_ai.output.messages": [{"role": "assistant", "text": "ok"}]},
            base_time=base,
        ),
        make_span(
            "tr-eu-deny",
            "sp-eu-deny",
            app_id="app-wealth",
            offset_s=1,
            attributes={"gen_ai.output.messages": [{"role": "assistant", "text": "ok"}]},
            base_time=base,
        ),
    ]
    payloads = [
        TracePayloadRecord(
            trace_id=tid,
            apphub_application_id=app,
            ingested_at=base,
            user_prompt="q",
            retrieved_context="c",
            final_response="a",
        )
        for tid, app in (("tr-us-ok", "app-retail"), ("tr-eu-deny", "app-wealth"))
    ]
    rules = [
        {
            "app_id": "*",
            "model": "gemini-3.8-flash",
            "provider": "google",
            "region": "*",
            "environment": "*",
            "business_unit": "*",
            "risk_tier": "*",
            "is_allowed": True,
            "zdr_allowed": True,
            "invokable_status": "active",
            "effective_from": "2026-01-01T00:00:00+00:00",
        },
        {
            "app_id": "*",
            "model": "gemini-3.8-flash",
            "provider": "google",
            "region": "europe-west1",
            "environment": "prod",
            "business_unit": "wealth",
            "risk_tier": "RL-1",
            "is_allowed": False,
            "zdr_allowed": False,
            "invokable_status": "active",
            "effective_from": "2026-01-01T00:00:00+00:00",
        },
    ]

    def _selected(region: str) -> set[str]:
        sql = build_ai_generate_table_judge_sql(
            project_id="test-proj",
            canary_sample_pct=100,
            judge_model_snapshot_id="gemini-3.8-flash-001",
            source_region=region,
        )
        prefix = _qualify_offline(sql.split("SELECT\n  GENERATE_UUID()")[0])
        with open_runner_for_spans(spans, payloads=payloads) as runner:
            runner.conn.execute(
                "UPDATE silver_ref__app_registry SET environment = 'prod', business_unit = 'wealth', "
                "risk_tier = 'RL-1' WHERE app_id = 'app-wealth'"
            )
            runner.conn.execute(
                "UPDATE silver_ref__app_registry SET environment = 'prod', business_unit = 'retail', "
                "risk_tier = 'RL-3b' WHERE app_id = 'app-retail'"
            )
            runner.conn.commit()
            runner.load_rows(
                "silver_internal.unit_entitlements",
                [
                    {
                        "principal_email": runner.config.session_user,
                        "business_unit": bu,
                        "tenant_id": "*",
                    }
                    for bu in ("retail", "wealth")
                ],
                append=True,
            )
            runner.clear_temp_stages()
            runner.load_rows("silver_ref.allowed_models", rules, append=False)
            return {
                str(r["trace_id"])
                for r in runner.query(prefix + "\nSELECT trace_id FROM candidate_traces").rows
            }

    assert _selected("us-central1") == {"tr-us-ok", "tr-eu-deny"}
    assert _selected("europe-west1") == {"tr-us-ok"}
