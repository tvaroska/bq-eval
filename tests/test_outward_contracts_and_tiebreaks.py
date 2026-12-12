"""Contracts for outward views, unified burndown timestamps, as-of reference joins, and tie-breaks."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from typing import Any

import pytest

from bq_eval import __version__
from bq_eval.finops.engine.capacity_export import mapping_to_hourly_row
from bq_eval.finops.engine.chargeback_three_pool import parse_utc_hour
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from tests.conftest import SQL_DIR, make_eval_result_row, make_span, open_runner_for_spans
from tests.support import (
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
    seed_region_workload,
)

_RFC3339_Z_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


@pytest.mark.unit
def test_outward_schema_json_removes_unfilled_archiver_and_holdout_columns() -> None:
    """Outward schemas omit archiver-added WORM fields and optimizer calibrated_holdout_pass_rate."""
    worm_cols = {
        str(col["name"])
        for col in json.loads(
            (
                SQL_DIR / "gold" / "schema" / "outward" / "v_gold_worm_snapshot_candidates.json"
            ).read_text(encoding="utf-8")
        )
    }
    assert {
        "silver_sql_version",
        "rubric_version",
        "judge_model_version",
        "calibration_snapshot_id",
    } <= worm_cols
    assert {"sor_signature_ref", "subject_dek_key_ref", "gcs_worm_uri"}.isdisjoint(worm_cols)

    opt_cols = {
        str(col["name"])
        for col in json.loads(
            (SQL_DIR / "gold" / "schema" / "outward" / "v_optimizer_gold_export.json").read_text(
                encoding="utf-8"
            )
        )
    }
    assert "calibrated_holdout_pass_rate" not in opt_cols


@pytest.mark.sql_runner
def test_worm_snapshot_candidates_source_present_and_absent() -> None:
    """WORM candidates fill judge/calibration provenance when present and keep NULL when absent."""
    base = datetime(2026, 11, 22, 14, 0, 0, tzinfo=UTC)
    spans = [
        make_span("tr-worm-scored", "sp-worm-1", app_id="worm-app", offset_s=0, base_time=base),
        make_span("tr-worm-unscored", "sp-worm-2", app_id="worm-app", offset_s=5, base_time=base),
    ]
    with open_runner_for_spans(spans) as runner:
        scored_row = make_eval_result_row(
            "eval-worm-scored",
            "run-worm-1",
            "tr-worm-scored",
            "worm-app",
            rubric_id="groundedness_4pt_v1",
            judge_model="gemini-3.8-flash",
            judge_model_snapshot_id="gemini-3.8-flash-2026-10",
            evaluated_at="2026-11-22T14:05:00+00:00",
        )
        scored_row["rubric_version"] = "1.2"
        scored_row["is_synthetic"] = False
        synthetic_row = make_eval_result_row(
            "eval-worm-synth",
            "run-worm-1",
            "tr-worm-unscored",
            "worm-app",
            rubric_id="groundedness_4pt_v1",
            judge_model="gemini-3.8-flash",
            judge_model_snapshot_id="synth-snap",
            evaluated_at="2026-11-22T14:05:00+00:00",
        )
        synthetic_row["rubric_version"] = "9.9"
        synthetic_row["is_synthetic"] = True
        runner.load_rows(
            "agent_eval_internal.eval_results", [scored_row, synthetic_row], append=False
        )
        runner.load_rows(
            "agent_eval.sme_labels",
            [
                {
                    "label_id": "lbl-worm-1",
                    "trace_id": "tr-worm-scored",
                    "apphub_application_id": "worm-app",
                    "rubric_id": "groundedness_4pt_v1",
                    "rubric_version": "1.2",
                    "rater_id": "sme-1",
                    "rule0_pass": True,
                    "human_ordinal_score": 4,
                    "human_pass": True,
                    "judge_ordinal_score": 4,
                    "judge_pass": True,
                    "calibration_snapshot_id": "cal-snap-worm-01",
                    "labeled_at": "2026-11-22T14:06:00+00:00",
                }
            ],
            append=False,
        )
        rows = {
            str(r["trace_id"]): dict(r)
            for r in runner.query("SELECT * FROM `agent_eval.v_gold_worm_snapshot_candidates`").rows
        }
        opt_rows = runner.query("SELECT * FROM `agent_eval.v_optimizer_gold_export`").rows

    assert set(rows) == {"tr-worm-scored", "tr-worm-unscored"}
    scored = rows["tr-worm-scored"]
    unscored = rows["tr-worm-unscored"]
    for removed in ("sor_signature_ref", "subject_dek_key_ref", "gcs_worm_uri"):
        assert removed not in scored

    assert scored["silver_sql_version"] == __version__
    assert scored["rubric_version"] == "1.2"
    assert scored["judge_model_version"] == "gemini-3.8-flash-2026-10"
    assert scored["calibration_snapshot_id"] == "cal-snap-worm-01"
    scored_verdicts: dict[str, Any] = json.loads(str(scored["policy_verdicts_json"]))
    assert scored_verdicts["judge_rubric_id"] == "groundedness_4pt_v1"
    assert scored_verdicts["judge_status"] == "SCORED"
    assert scored_verdicts["judge_ordinal_score"] == 4
    assert scored_verdicts["judge_binary_pass"] is True

    assert unscored["silver_sql_version"] == __version__
    assert unscored["rubric_version"] is None
    assert unscored["judge_model_version"] is None
    assert unscored["calibration_snapshot_id"] is None
    unscored_verdicts: dict[str, Any] = json.loads(str(unscored["policy_verdicts_json"]))
    assert unscored_verdicts["judge_rubric_id"] is None
    assert unscored_verdicts["judge_status"] is None
    assert unscored_verdicts["judge_ordinal_score"] is None
    assert unscored_verdicts["judge_binary_pass"] is None

    assert opt_rows
    assert "calibrated_holdout_pass_rate" not in opt_rows[0]


@pytest.mark.sql_runner
def test_staged_capacity_burndown_timestamp_unified_rfc3339_z() -> None:
    """Live, regional staged, and Hub staged burndown exports emit identical RFC 3339 Z timestamps."""
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        seed_region_workload(
            region,
            prefix="ts",
            app_id="ts-app",
            business_unit="ops",
            bq_cost_usd=0.05,
        )
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time=WINDOW_FROM,
            to_time=WINDOW_TO,
        )
        live_rows = region.query(
            "SELECT * FROM `agent_eval.v_capacity_hourly_burndown_export`"
        ).rows
        reg_staged_rows = region.query(
            "SELECT * FROM `agent_eval.v_staged_capacity_hourly_burndown_export`"
        ).rows
        hub_staged_rows = hub.query(
            "SELECT * FROM `agent_eval.v_staged_capacity_hourly_burndown_export`"
        ).rows

    assert live_rows and reg_staged_rows and hub_staged_rows
    live_ts = sorted({str(r["timestamp"]) for r in live_rows})
    reg_ts = sorted({str(r["timestamp"]) for r in reg_staged_rows})
    hub_ts = sorted({str(r["timestamp"]) for r in hub_staged_rows})
    assert live_ts == reg_ts == hub_ts
    for ts in hub_ts:
        assert _RFC3339_Z_RE.match(ts), ts
        assert parse_utc_hour(ts).tzinfo == UTC
    for row in hub_staged_rows:
        parsed_row = mapping_to_hourly_row(row)
        assert _RFC3339_Z_RE.match(parsed_row.timestamp)


@pytest.mark.sql_runner
def test_newest_row_tiebreaks_stable_under_reversed_load_order() -> None:
    """Equal-timestamp ties in verdicts, quota config, and nudge feedback pick the same row either way."""
    base = datetime(2026, 11, 22, 14, 0, 0, tzinfo=UTC)
    same_ts = "2026-11-22T14:05:00+00:00"
    spans = [make_span("tr-tie-1", "sp-tie-1", app_id="tie-app", base_time=base)]

    verdict_a = make_eval_result_row(
        "eval-tie-a",
        "run-tie",
        "tr-tie-1",
        "tie-app",
        passed=False,
        evaluated_at=same_ts,
    )
    verdict_z = make_eval_result_row(
        "eval-tie-z",
        "run-tie",
        "tr-tie-1",
        "tie-app",
        passed=True,
        evaluated_at=same_ts,
    )
    quota_a = {
        "quota_name": "cap_a",
        "apphub_application_id": "tie-app",
        "daily_judge_token_cap": 100_000,
        "per_app_default_token_cap": 100_000,
        "max_output_tokens": 2048,
        "thinking_budget_tokens": 1024,
        "updated_at": same_ts,
    }
    quota_z = {
        "quota_name": "cap_z",
        "apphub_application_id": "tie-app",
        "daily_judge_token_cap": 250_000,
        "per_app_default_token_cap": 250_000,
        "max_output_tokens": 2048,
        "thinking_budget_tokens": 1024,
        "updated_at": same_ts,
    }
    nudge_a = {
        "event_id": "ev-nudge-a",
        "event_time": same_ts,
        "event_type": "feedback.thumbs_up",
        "source_system": "app_ui",
        "trace_id": "tr-tie-1",
        "nudge_id": "nudge-tie-1",
        "payload_json": json.dumps({"feedback_reason": "reason_a"}),
    }
    nudge_z = {
        "event_id": "ev-nudge-z",
        "event_time": same_ts,
        "event_type": "feedback.thumbs_up",
        "source_system": "app_ui",
        "trace_id": "tr-tie-1",
        "nudge_id": "nudge-tie-1",
        "payload_json": json.dumps({"feedback_reason": "reason_z"}),
    }

    results: list[tuple[float, int, str]] = []
    for order in ((0, 1), (1, 0)):
        with open_runner_for_spans(spans) as runner:
            verdicts = [verdict_a, verdict_z]
            quotas = [quota_a, quota_z]
            nudges = [nudge_a, nudge_z]
            runner.load_rows(
                "agent_eval_internal.eval_results", [verdicts[i] for i in order], append=False
            )
            runner.load_rows(
                "agent_eval.eval_daily_quota_config", [quotas[i] for i in order], append=True
            )
            runner.load_rows(
                "silver_internal.workflow_events_app", [nudges[i] for i in order], append=True
            )
            run_row = runner.query(
                "SELECT rubric_pass_rate FROM `agent_eval.v_step3_eval_runs` "
                "WHERE eval_run_id = 'run-tie'"
            ).rows[0]
            quota_row = runner.query(
                "SELECT app_daily_token_cap FROM `agent_eval.v_step2_app_daily_quota_status` "
                "WHERE apphub_application_id = 'tie-app'"
            ).rows[0]
            nudge_row = runner.query(
                "SELECT latest_feedback_reason FROM `agent_eval.v_nudge_feedback_summary` "
                "WHERE nudge_id = 'nudge-tie-1'"
            ).rows[0]
            results.append(
                (
                    float(str(run_row["rubric_pass_rate"])),
                    int(str(quota_row["app_daily_token_cap"])),
                    str(nudge_row["latest_feedback_reason"]),
                )
            )

    assert results[0] == results[1] == (1.0, 250_000, "reason_z")


@pytest.mark.sql_runner
def test_as_of_call_reference_joins_preserve_historical_allocations_and_lifecycle() -> None:
    """Re-running an old window keeps the allocation and model-lifecycle row valid at call time."""
    old_ts = datetime(2026, 11, 20, 10, 15, 0, tzinfo=UTC)
    new_ts = datetime(2026, 11, 22, 10, 15, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-asof-old",
            "sp-asof-old",
            app_id="asof-app",
            model_name="gemini-3.8-flash",
            base_time=old_ts,
        ),
        make_span(
            "tr-asof-new",
            "sp-asof-new",
            app_id="asof-app",
            model_name="gemini-3.8-flash",
            base_time=new_ts,
        ),
    ]
    with open_runner_for_spans(spans) as runner:
        runner.load_rows(
            "silver_ref.capacity_allocations",
            [
                {
                    "allocation_id": "al-old",
                    "pool_id": "pool-1",
                    "runtime_pool_id": "rt-pool-asof",
                    "app_id": "asof-app",
                    "cost_center": "CC-OLD",
                    "funded_units": 3.0,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": "2026-11-21T00:00:00+00:00",
                },
                {
                    "allocation_id": "al-new",
                    "pool_id": "pool-1",
                    "runtime_pool_id": "rt-pool-asof",
                    "app_id": "asof-app",
                    "cost_center": "CC-NEW",
                    "funded_units": 9.0,
                    "effective_from": "2026-11-21T00:00:00+00:00",
                    "effective_to": None,
                },
            ],
            append=False,
        )
        runner.load_rows(
            "silver_ref.allowed_models",
            [
                {
                    "provider": "google",
                    "model": "gemini-3.8-flash",
                    "region": "us-central1",
                    "environment": "prod",
                    "business_unit": "*",
                    "risk_tier": "*",
                    "app_id": "*",
                    "is_allowed": True,
                    "invokable_status": "active",
                    "zdr_allowed": True,
                    "lifecycle_tier": "long_term_ga",
                    "eol_date": "2028-01-01",
                    "migration_target_model": "old-target",
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": "2026-11-21T00:00:00+00:00",
                },
                {
                    "provider": "google",
                    "model": "gemini-3.8-flash",
                    "region": "us-central1",
                    "environment": "prod",
                    "business_unit": "*",
                    "risk_tier": "*",
                    "app_id": "*",
                    "is_allowed": True,
                    "invokable_status": "active",
                    "zdr_allowed": True,
                    "lifecycle_tier": "short_term_ga",
                    "eol_date": "2027-06-01",
                    "migration_target_model": "new-target",
                    "effective_from": "2026-11-21T00:00:00+00:00",
                    "effective_to": None,
                },
            ],
            append=False,
        )
        wf_by_trace = {
            str(r["trace_id"]): dict(r)
            for r in runner.query(
                "SELECT trace_id, cost_center FROM `agent_eval.v_trace_waterfall`"
            ).rows
        }
        eval_by_trace = {
            str(r["trace_id"]): dict(r)
            for r in runner.query(
                "SELECT trace_id, cost_center, funded_gsus FROM `agent_eval.v_trace_sql_evaluation`"
            ).rows
        }
        cb_by_day = {
            str(r["usage_hour"])[:10]: dict(r)
            for r in runner.query(
                "SELECT usage_hour, cost_center, funded_gsus "
                "FROM `agent_eval.v_focus_three_pool_hourly_chargeback`"
            ).rows
        }
        lob_by_target = {
            str(r["migration_target_model"]): dict(r)
            for r in runner.query(
                "SELECT lifecycle_track, migration_target_model, call_count "
                "FROM `agent_eval.v_lob_model_lifecycle_export`"
            ).rows
        }

    assert wf_by_trace["tr-asof-old"]["cost_center"] == "CC-OLD"
    assert wf_by_trace["tr-asof-new"]["cost_center"] == "CC-NEW"
    assert eval_by_trace["tr-asof-old"]["cost_center"] == "CC-OLD"
    assert float(str(eval_by_trace["tr-asof-old"]["funded_gsus"])) == pytest.approx(3.0)
    assert eval_by_trace["tr-asof-new"]["cost_center"] == "CC-NEW"
    assert float(str(eval_by_trace["tr-asof-new"]["funded_gsus"])) == pytest.approx(9.0)
    assert cb_by_day["2026-11-20"]["cost_center"] == "CC-OLD"
    assert float(str(cb_by_day["2026-11-20"]["funded_gsus"])) == pytest.approx(3.0)
    assert cb_by_day["2026-11-22"]["cost_center"] == "CC-NEW"
    assert float(str(cb_by_day["2026-11-22"]["funded_gsus"])) == pytest.approx(9.0)
    assert lob_by_target["old-target"]["lifecycle_track"] == "long_term_ga"
    assert int(str(lob_by_target["old-target"]["call_count"])) == 1
    assert lob_by_target["new-target"]["lifecycle_track"] == "short_term_ga"
    assert int(str(lob_by_target["new-target"]["call_count"])) == 1
