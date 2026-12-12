"""Single rater-agreement view parity and reversed-load-order tie-break stability tests."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from typing import Any

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.results import ConfusionMatrix
from bq_eval.core.engine.sql_render import bootstrap_statements
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner, populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import (
    SQL_DIR,
    make_eval_result_row,
    make_span,
    open_runner_for_spans,
    seed_sme_confusion,
)
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)

_ORDER_BY_PICK_RE = re.compile(r"(?:ROW_NUMBER\(\)\s+OVER|ARRAY_AGG)\s*\(", re.IGNORECASE)


def _extract_balanced_call(text: str, start: int, paren_pos: int) -> str:
    depth = 0
    idx = paren_pos
    while idx < len(text):
        if text[idx] == "(":
            depth += 1
        elif text[idx] == ")":
            depth -= 1
            if depth == 0:
                break
        idx += 1
    return " ".join(text[start : idx + 1].split())


@pytest.mark.unit
def test_single_rater_agreement_view_and_zero_inline_copies_or_single_key_picks() -> None:
    """Rater-agreement thresholds live once in `v_risk_tier_agreement_gates`, deployed ahead of all readers, with 0 single-timestamp picks."""
    cal_views_path = SQL_DIR / "gold" / "shared" / "calibration_views.sql"
    cal_views_sql = cal_views_path.read_text(encoding="utf-8")
    assert "CREATE OR REPLACE VIEW `agent_eval.v_risk_tier_agreement_gates` AS" in cal_views_sql

    # Every other Gold SQL file (and the rest of calibration_views.sql) must have zero inline copies.
    inline_patterns = (
        re.compile(r"WHEN\s+'RL-1'\s+THEN\s+0\.85"),
        re.compile(r"WHEN\s+'RL-4'\s+THEN\s+0\.75"),
        re.compile(r"=\s*'RL-1'\s*,\s*100\s*,\s*10"),
        re.compile(r"binary_cutpoint_agreement,\s*0\.0\)\s*>=\s*0\.85"),
        re.compile(r"cm\.bca,\s*0\.0\)\s*>=\s*0\.85"),
    )
    for sql_file in sorted((SQL_DIR / "gold").rglob("*.sql")):
        body = sql_file.read_text(encoding="utf-8")
        if sql_file == cal_views_path:
            body = body.split("CREATE OR REPLACE VIEW `agent_eval.v_eval_verdict_priced`", 1)[1]
        for pat in inline_patterns:
            assert pat.search(body) is None, (
                f"Inline agreement bar found in {sql_file.name}: {pat.pattern}"
            )

    # Verify deployment order across all three Gold modes: gates view precedes every reader.
    for mode in ("regional-eval", "gold-hub", "gold"):
        stmts = bootstrap_statements(DeploySettings(mode=mode, project_id="proj-x"))
        gates_idx = next(
            i
            for i, (_, s) in enumerate(stmts)
            if "v_risk_tier_agreement_gates`" in s and "CREATE" in s
        )
        reader_indices = [
            i
            for i, (_, s) in enumerate(stmts)
            if "v_risk_tier_agreement_gates`" in s and i != gates_idx
        ]
        assert reader_indices, f"No readers of v_risk_tier_agreement_gates in mode={mode}"
        assert all(gates_idx < idx for idx in reader_indices), (mode, gates_idx, reader_indices)

    # Confirm zero newest-row picks end on a timestamp without a deterministic tie-break anywhere in sql/.
    ts_end_picks: list[str] = []
    ts_end_re = re.compile(
        r"(?:effective_from|effective_to|effective_start|effective_end|updated_at|evaluated_at|"
        r"close_time|open_time|start_time|end_time|receive_time|staged_at|transferred_at|"
        r"labeled_at|event_time|request_time)\s+(?:ASC|DESC)\s*(?:LIMIT\s+1)?\s*\)$",
        re.IGNORECASE,
    )
    for sql_file in sorted(SQL_DIR.rglob("*.sql")):
        text = sql_file.read_text(encoding="utf-8")
        for match in _ORDER_BY_PICK_RE.finditer(text):
            call = _extract_balanced_call(text, match.start(), match.end() - 1)
            if "ORDER BY" in call.upper() and ts_end_re.search(call):
                ts_end_picks.append(f"{sql_file.relative_to(SQL_DIR)}: {call[:140]}")
    assert ts_end_picks == [], f"Timestamp-ending picks without tie-break remain: {ts_end_picks}"


@pytest.mark.sql_runner
def test_agreement_bar_matches_summary_for_divergent_missing_and_unknown_tiers() -> None:
    """`v_app_risk_governance.required_ac2_gate` matches the summary bar for divergent, missing, and unknown tiers in region and hub."""
    region_name = "us-central1"
    apps_with_traces = (
        ("divergent-tier-app", "RL-4", ["other-proj.obs_traces._AllSpans"]),
        ("bound-rl4-app", "RL-4", ["test-proj.obs_traces._AllSpans"]),
        ("no-tier-active-app", None, ["test-proj.obs_traces._AllSpans"]),
        ("unknown-tier-app", "RL-CUSTOM", ["test-proj.obs_traces._AllSpans"]),
    )

    with (
        open_regional_runner(source_region=region_name) as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        spans = [
            make_span(
                f"tr-bar-{idx}",
                f"sp-bar-{idx}",
                app_id=app_id,
                offset_s=idx * 5,
                base_time=BASE_TIME,
            )
            for idx, (app_id, _, _) in enumerate(apps_with_traces)
        ]
        populate_runner_from_spans(region, spans)
        registry_rows: list[dict[str, object]] = [
            {
                "app_id": app_id,
                "apphub_application_id": app_id,
                "service_name": f"{app_id}-svc",
                "environment": "prod",
                "allowed_landing_places": landing_places,
                "owner": "gov-owner",
                "business_unit": "retail",
                "risk_tier": tier,
                "payload_profile": "ephemeral_sample",
                "sampling_mode": "full",
                "effective_from": "2026-01-01T00:00:00+00:00",
                "effective_to": None,
            }
            for app_id, tier, landing_places in apps_with_traces
        ]
        registry_rows.append(
            {
                "app_id": "no-tier-idle-app",
                "apphub_application_id": "no-tier-idle-app",
                "service_name": "no-tier-idle-app-svc",
                "environment": "prod",
                "allowed_landing_places": ["test-proj.obs_traces._AllSpans"],
                "owner": "gov-owner",
                "business_unit": "retail",
                "risk_tier": None,
                "payload_profile": "ephemeral_sample",
                "sampling_mode": "full",
                "effective_from": "2026-01-01T00:00:00+00:00",
                "effective_to": None,
            }
        )
        region.load_rows("silver_ref.app_registry", registry_rows, append=False)
        region.load_rows(
            "silver_internal.unit_entitlements",
            [
                {
                    "principal_email": "full-staging-sa@example.invalid",
                    "business_unit": "retail",
                    "tenant_id": "*",
                }
            ],
            append=True,
        )
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region=region_name, from_time=WINDOW_FROM, to_time=WINDOW_TO
        )

        reg_summary = {
            str(r["apphub_application_id"]): dict(r)
            for r in region.query(
                "SELECT apphub_application_id, risk_tier, required_ac2_gate "
                "FROM `agent_eval.v_agent_eval_and_finops_summary`"
            ).rows
        }
        reg_staged_summary = {
            str(r["apphub_application_id"]): dict(r)
            for r in region.query(
                "SELECT apphub_application_id, risk_tier, required_ac2_gate "
                "FROM `agent_eval.v_staged_agent_eval_and_finops_summary`"
            ).rows
        }
        reg_gov = {
            str(r["apphub_application_id"]): dict(r)
            for r in region.query(
                "SELECT apphub_application_id, risk_tier, required_ac2_gate "
                "FROM `agent_eval.v_app_risk_governance`"
            ).rows
        }
        hub_summary = {
            str(r["apphub_application_id"]): dict(r)
            for r in hub.query(
                "SELECT apphub_application_id, risk_tier, required_ac2_gate "
                "FROM `agent_eval.v_agent_eval_and_finops_summary`"
            ).rows
        }
        hub_gov = {
            str(r["apphub_application_id"]): dict(r)
            for r in hub.query(
                "SELECT apphub_application_id, risk_tier, required_ac2_gate "
                "FROM `agent_eval.v_app_risk_governance`"
            ).rows
        }

    expected_bars: dict[str, tuple[str, float]] = {
        "divergent-tier-app": ("RL-1", 0.85),
        "bound-rl4-app": ("RL-4", 0.75),
        "no-tier-active-app": ("RL-1", 0.85),
        "unknown-tier-app": ("RL-1", 0.85),
    }
    for app_id, (exp_tier, exp_bar) in expected_bars.items():
        for label, table in (
            ("reg_summary", reg_summary),
            ("reg_staged_summary", reg_staged_summary),
            ("reg_gov", reg_gov),
            ("hub_summary", hub_summary),
            ("hub_gov", hub_gov),
        ):
            row = table[app_id]
            assert row["risk_tier"] == exp_tier, (label, app_id, row)
            assert float(str(row["required_ac2_gate"])) == pytest.approx(exp_bar), (
                label,
                app_id,
                row,
            )

    for label, gov_table in (("reg_gov", reg_gov), ("hub_gov", hub_gov)):
        idle = gov_table["no-tier-idle-app"]
        assert idle["risk_tier"] == "RL-1", (label, idle)
        assert float(str(idle["required_ac2_gate"])) == pytest.approx(0.85), (label, idle)


@pytest.mark.sql_runner
def test_equal_timestamp_verdict_tie_stable_across_summary_and_rollup() -> None:
    """Two judge verdicts for one trace with equal `evaluated_at` yield identical summary and roll-up rows in either load order."""
    app_id = "verdict-tie-app"
    base = datetime(2026, 11, 22, 14, 0, 0, tzinfo=UTC)
    tie_ts = "2026-11-22T14:05:00+00:00"
    spans = [
        make_span(
            f"tr-vt-{i:02d}",
            f"sp-vt-{i:02d}",
            app_id=app_id,
            outcome_id=f"out-vt-{i:02d}",
            offset_s=i * 2,
            base_time=base,
        )
        for i in range(12)
    ]
    events = [
        {
            "event_id": f"ev-vt-{i:02d}",
            "event_time": "2026-11-22T14:04:00+00:00",
            "event_type": "outcome.closed",
            "source_system": "core_ledger",
            "outcome_id": f"out-vt-{i:02d}",
            "trace_id": f"tr-vt-{i:02d}",
            "payload_json": json.dumps(
                {"outcome_status": "succeeded", "evaluation_score_label": "verified"}
            ),
        }
        for i in range(12)
    ]

    # Trace 00 ties within the same eval_run_id (eval-same-z True beats eval-same-a False).
    # Trace 01 ties across different eval_run_ids (eval-diff-z False beats eval-diff-a True).
    tie_same = [
        make_eval_result_row(
            "eval-same-a", "run-same", "tr-vt-00", app_id, passed=False, evaluated_at=tie_ts
        ),
        make_eval_result_row(
            "eval-same-z", "run-same", "tr-vt-00", app_id, passed=True, evaluated_at=tie_ts
        ),
    ]
    tie_diff = [
        make_eval_result_row(
            "eval-diff-a", "run-diff-1", "tr-vt-01", app_id, passed=True, evaluated_at=tie_ts
        ),
        make_eval_result_row(
            "eval-diff-z", "run-diff-2", "tr-vt-01", app_id, passed=False, evaluated_at=tie_ts
        ),
    ]
    clean_verdicts = [
        make_eval_result_row(
            f"eval-vt-{i:02d}",
            "run-same",
            f"tr-vt-{i:02d}",
            app_id,
            passed=True,
            evaluated_at=tie_ts,
        )
        for i in range(2, 12)
    ]

    snapshots: list[tuple[dict[str, Any], dict[str, bool | None]]] = []
    for order in ((0, 1), (1, 0)):
        with open_runner_for_spans(spans) as runner:
            runner.load_rows("silver_internal.workflow_events_sor", events, append=True)
            verdicts = [
                tie_same[order[0]],
                tie_same[order[1]],
                tie_diff[order[0]],
                tie_diff[order[1]],
                *clean_verdicts,
            ]
            runner.load_rows("agent_eval_internal.eval_results", verdicts, append=False)
            seed_sme_confusion(
                runner,
                app_id,
                ConfusionMatrix(tp=12, fn=1, tn=8, fp=1),
                sampling_stratum="HEALTHY_POPULATION",
            )
            summary_row = dict(
                runner.query(
                    "SELECT calibration_status, judged_samples, raw_judge_pass_rate, "
                    "calibrated_pass_rate, outcome_verified_count "
                    "FROM `agent_eval.v_agent_eval_and_finops_summary` "
                    "WHERE apphub_application_id = 'verdict-tie-app'"
                ).rows[0]
            )
            rollup_flags = {
                str(r["outcome_id"]): None if r["is_verified"] is None else bool(r["is_verified"])
                for r in runner.query(
                    "SELECT outcome_id, is_verified FROM `agent_eval.v_live_outcome_rollup` "
                    "WHERE apphub_application_id = 'verdict-tie-app'"
                ).rows
            }
            snapshots.append((summary_row, rollup_flags))

    assert snapshots[0] == snapshots[1]
    summary_row, rollup_flags = snapshots[0]
    assert summary_row["calibration_status"] == "CALIBRATED"
    assert int(str(summary_row["judged_samples"])) == 12
    assert float(str(summary_row["raw_judge_pass_rate"])) == pytest.approx(11.0 / 12.0)
    assert int(str(summary_row["outcome_verified_count"])) == 11
    assert rollup_flags["out-vt-00"] is True
    assert rollup_flags["out-vt-01"] is False


def _equal_ts_tie_fixtures(
    app_id: str, same_ts: str
) -> tuple[
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
]:
    def _bronze_span(
        span_id: str,
        parent: str | None,
        op: str,
        attrs: dict[str, object],
    ) -> dict[str, object]:
        return {
            "trace_id": "tr-gate-tie",
            "span_id": span_id,
            "parent_span_id": parent,
            "name": op,
            "kind": 1,
            "start_time": "2026-11-21T11:00:00+00:00",
            "end_time": "2026-11-21T11:00:01+00:00",
            "receive_time": "2026-11-21T11:00:02+00:00",
            "status": {"code": 1, "message": ""},
            "trace_state": "",
            "attributes": json.dumps(attrs),
            "resource": {
                "attributes": json.dumps(
                    {
                        "service.name": f"{app_id}-svc",
                        "deployment.environment.name": "prod",
                        "apphub.application.id": app_id,
                    }
                )
            },
            "instrumentation_scope": {"name": "bq_eval.test", "version": "1.0"},
            "events": [],
            "links": [],
        }

    spans = [
        _bronze_span(
            "sp-root",
            None,
            "generate_content",
            {
                "gen_ai.operation.name": "generate_content",
                "gen_ai.request.model": "gemini-3.8-flash",
                "gen_ai.input.messages": [{"role": "user", "text": "q"}],
                "gen_ai.output.messages": [{"role": "assistant", "text": "a"}],
                "gen_ai.usage.input_tokens": 500,
                "gen_ai.usage.output_tokens": 50,
            },
        ),
        _bronze_span(
            "sp-tool-1",
            "sp-root",
            "execute_tool",
            {
                "gen_ai.operation.name": "execute_tool",
                "gen_ai.tool.name": "lookup_item",
                "gen_ai.tool.call.arguments": '{"id":1}',
                "gen_ai.tool.call.result": '{"ok":true}',
            },
        ),
        _bronze_span(
            "sp-tool-2",
            "sp-root",
            "execute_tool",
            {
                "gen_ai.operation.name": "execute_tool",
                "gen_ai.tool.name": "lookup_item",
                "gen_ai.tool.call.arguments": '{"id":2}',
                "gen_ai.tool.call.result": '{"ok":true}',
            },
        ),
    ]
    app_rows: list[dict[str, object]] = [
        {
            "app_id": app_id,
            "apphub_application_id": app_id,
            "service_name": f"{app_id}-svc",
            "environment": "prod",
            "business_unit": "retail",
            "risk_tier": tier,
            "payload_profile": "full",
            "sampling_mode": "full",
            "allowed_landing_places": '["showcase-project.obs_traces._AllSpans"]',
            "effective_from": same_ts,
            "effective_to": None,
        }
        for tier in ("RL-4", "RL-2")
    ]
    wt_rows: list[dict[str, object]] = [
        {
            "apphub_application_id": app_id,
            "cost_center": cc,
            "sla_latency_ms": sla,
            "max_tool_calls": mt,
            "max_repeated_tool_calls": 0,
            "updated_at": same_ts,
        }
        for cc, sla, mt in (("CC-LOW", 4000.0, 1), ("CC-HIGH", 5000.0, 8))
    ]
    allow_rows: list[dict[str, object]] = [
        {
            "provider": "google",
            "model": "gemini-3.8-flash",
            "region": "*",
            "environment": "prod",
            "business_unit": "*",
            "risk_tier": "*",
            "app_id": "*",
            "is_allowed": True,
            "invokable_status": "active",
            "zdr_allowed": True,
            "lifecycle_tier": tier,
            "eol_date": eol,
            "deprecation_notice_days": 90,
            "migration_target_model": None,
            "min_cache_tokens": 1024,
            "effective_from": same_ts,
            "effective_to": None,
        }
        for tier, eol in (("short_term_ga", "2028-01-01"), ("long_term_ga", "2028-06-01"))
    ]
    return spans, app_rows, wt_rows, allow_rows


@pytest.mark.sql_runner
def test_equal_timestamp_eval_gates_picks_stable_under_reversed_load_order() -> None:
    """Equal-timestamp ties in `eval_gates.sql` (`allowed_models`, `app_registry`, `workload_thresholds`) return identical rows in either load order."""
    app_id = "gate-tie-app"
    clock = "2026-11-21T12:10:00+00:00"
    same_ts = "2026-01-01T00:00:00+00:00"
    spans, app_rows, wt_rows, allow_rows = _equal_ts_tie_fixtures(app_id, same_ts)

    results: list[dict[str, object]] = []
    for order in ((0, 1), (1, 0)):
        with open_silver_gold_runner(
            RunnerConfig(
                current_date_utc=clock[:10],
                current_timestamp_utc=clock,
                default_dataset="agent_eval",
            )
        ) as runner:
            runner.load_rows("obs_traces._AllSpans", spans, append=False)
            runner.load_rows(
                "silver_internal.unit_entitlements",
                [
                    {
                        "principal_email": "runner@example.invalid",
                        "business_unit": "retail",
                        "tenant_id": "*",
                    }
                ],
                append=True,
            )
            runner.load_rows(
                "silver_ref.tools",
                [
                    {
                        "app_id": app_id,
                        "tool_name": "lookup_item",
                        "writes_state": False,
                        "modifies_workspace": False,
                        "executes_code": False,
                        "sends_external_reply": False,
                        "returns_pii": False,
                        "creates_ticket": False,
                        "effective_from": same_ts,
                        "effective_to": None,
                    }
                ],
                append=False,
            )
            runner.load_rows("silver_ref.app_registry", [app_rows[i] for i in order], append=False)
            runner.load_rows(
                "agent_eval.workload_thresholds", [wt_rows[i] for i in order], append=False
            )
            runner.load_rows(
                "silver_ref.allowed_models", [allow_rows[i] for i in order], append=False
            )
            row = dict(
                runner.query(
                    "SELECT trace_id, effective_risk_tier, threshold_cost_center, "
                    "threshold_sla_latency_ms, core_rule0_pass, core_rule0_fail_code "
                    "FROM `agent_eval.gold_trace_rule_gate`("
                    "TIMESTAMP '2026-11-21 10:00:00 UTC', TIMESTAMP '2026-11-21 12:00:00 UTC')"
                ).rows[0]
            )
            results.append(row)

    assert results[0] == results[1]
    assert results[0]["threshold_cost_center"] == "CC-HIGH"
    assert bool(results[0]["core_rule0_pass"]) is True
    assert results[0]["core_rule0_fail_code"] is None
