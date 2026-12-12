"""Targeted regression tests for outcome rollup verification, cost splits, staging scope, and Hub isolation."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.loader import OfflineSqlRunner
from tests.conftest import make_eval_result_row, make_span, seed_sme_confusion
from tests.support import (
    CALIBRATING_LABELS,
    calibrating_traffic,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)


def _close_ev(
    eid: str,
    oid: str,
    tid: str,
    ts: str,
    *,
    owner: str | None = None,
) -> dict[str, object]:
    payload: dict[str, object] = {
        "outcome_status": "succeeded",
        "evaluation_score_label": "verified",
    }
    if owner is not None:
        payload["outcome_owner"] = owner
    return {
        "event_id": eid,
        "event_time": ts,
        "event_type": "outcome.closed",
        "source_system": "core_ledger",
        "outcome_id": oid,
        "trace_id": tid,
        "payload_json": json.dumps(payload),
    }


def _seed_outcome_rollup_scenarios(silver_gold_runner: OfflineSqlRunner) -> None:
    t0 = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    spans = [
        make_span(
            "tr-eff-fail",
            "sp-eff-fail",
            app_id="m-app",
            outcome_id="out-eff-fail",
            skill_id="sk-1",
            skill_version="2.0.0",
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-shared-link",
            "sp-shared-link",
            app_id="m-app",
            outcome_id="out-primary-split",
            skill_id="sk-1",
            skill_version="2.0.0",
            offset_s=5,
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-unp-judge",
            "sp-unp-judge",
            app_id="unp-app",
            outcome_id="out-unp-judge",
            offset_s=10,
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-owner-prec",
            "sp-owner-prec",
            app_id="worker-app",
            outcome_id="out-owner-prec",
            offset_s=15,
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
        make_span(
            "tr-id-spoof",
            "sp-id-spoof-1",
            app_id="m-app",
            outcome_id="out-id-spoof",
            offset_s=20,
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail", "user.id": "user-a"},
        ),
        make_span(
            "tr-id-spoof",
            "sp-id-spoof-2",
            parent_span_id="sp-id-spoof-1",
            app_id="m-app",
            outcome_id="out-id-spoof",
            offset_s=21,
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail", "user.id": "user-b"},
        ),
        make_span(
            "tr-tool-err",
            "sp-tool-err",
            app_id="m-app",
            outcome_id="out-tool-err",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=25,
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        ),
    ]
    calibrating_spans, calibrating_verdicts = calibrating_traffic(
        "m-app", tag="m", base_time=t0, attributes={"gcp.apphub.business_unit": "retail"}
    )
    spans.extend(calibrating_spans)
    populate_runner_from_spans(silver_gold_runner, spans)
    seed_sme_confusion(silver_gold_runner, "m-app", CALIBRATING_LABELS)
    silver_gold_runner.load_rows(
        "silver_internal.workflow_events_sor",
        [
            _close_ev("ev-c1", "out-eff-fail", "tr-eff-fail", "2026-11-25T10:05:00+00:00"),
            _close_ev("ev-c2", "out-split-a", "tr-shared-link", "2026-11-25T10:05:00+00:00"),
            _close_ev("ev-c3", "out-split-b", "tr-shared-link", "2026-11-25T10:05:00+00:00"),
            {
                "event_id": "ev-link-a",
                "event_time": "2026-11-25T10:03:00+00:00",
                "event_type": "outcome.linked",
                "source_system": "core_ledger",
                "outcome_id": "out-primary-split",
                "trace_id": "tr-shared-link",
                "payload_json": json.dumps({"linked_outcome_id": "out-split-a"}),
            },
            {
                "event_id": "ev-link-b",
                "event_time": "2026-11-25T10:03:01+00:00",
                "event_type": "outcome.linked",
                "source_system": "core_ledger",
                "outcome_id": "out-primary-split",
                "trace_id": "tr-shared-link",
                "payload_json": json.dumps({"linked_outcome_id": "out-split-b"}),
            },
            _close_ev("ev-c4", "out-unp-judge", "tr-unp-judge", "2026-11-25T10:05:00+00:00"),
            _close_ev(
                "ev-c5",
                "out-owner-prec",
                "tr-owner-prec",
                "2026-11-25T10:05:00+00:00",
                owner="billing-owner-app",
            ),
            _close_ev("ev-c6", "out-id-spoof", "tr-id-spoof", "2026-11-25T10:05:00+00:00"),
            _close_ev("ev-c7", "out-tool-err", "tr-tool-err", "2026-11-25T10:05:00+00:00"),
        ],
        append=True,
    )
    silver_gold_runner.load_rows(
        "agent_eval_internal.eval_results",
        [
            make_eval_result_row(
                "ev-j-eff-fail",
                "run-mut",
                "tr-eff-fail",
                "m-app",
                outcome_id="out-eff-fail",
                passed=False,
                evaluated_at="2026-11-25T10:06:00+00:00",
            ),
            make_eval_result_row(
                "ev-j-shared",
                "run-mut",
                "tr-shared-link",
                "m-app",
                passed=True,
                input_tokens=1_000_000,
                output_tokens=0,
                evaluated_at="2026-11-25T10:06:00+00:00",
            ),
            make_eval_result_row(
                "ev-j-unp",
                "run-mut",
                "tr-unp-judge",
                "unp-app",
                judge_model="unpriced-alien-judge-v9",
                passed=True,
                evaluated_at="2026-11-25T10:06:00+00:00",
            ),
            *calibrating_verdicts,
        ],
        append=True,
    )


@pytest.mark.sql_runner
def test_outcome_rollup_effective_verdict_shared_cost_split_and_owner_precedence(
    silver_gold_runner: OfflineSqlRunner,
) -> None:
    """Effective-outcome failing verdict fails verification; shared trace splits judge cost 50/50; owner overrides app."""
    _seed_outcome_rollup_scenarios(silver_gold_runner)
    rollup = {
        str(r["outcome_id"]): r
        for r in silver_gold_runner.query("SELECT * FROM `agent_eval.v_live_outcome_rollup`").rows
    }
    assert rollup["out-eff-fail"]["is_verified"] in (0, False)

    priced_verdict_cost = float(
        str(
            silver_gold_runner.query(
                "SELECT jc FROM `agent_eval.v_eval_verdict_priced` WHERE eval_id = 'ev-j-shared'"
            ).rows[0]["jc"]
        )
    )
    assert priced_verdict_cost > 0.0
    cost_a = float(str(rollup["out-split-a"]["measured_judge_cost_usd"]))
    cost_b = float(str(rollup["out-split-b"]["measured_judge_cost_usd"]))
    assert cost_a == pytest.approx(priced_verdict_cost * 0.5, rel=1e-6)
    assert cost_b == pytest.approx(priced_verdict_cost * 0.5, rel=1e-6)
    assert cost_a + cost_b == pytest.approx(priced_verdict_cost, rel=1e-6)
    assert rollup["out-split-a"]["is_verified"] in (1, True)
    assert rollup["out-split-b"]["is_verified"] in (1, True)
    assert rollup["out-owner-prec"]["apphub_application_id"] == "billing-owner-app"


@pytest.mark.sql_runner
def test_outcome_rollup_unpriced_judge_and_strict_rule_gates_fail_closed(
    silver_gold_runner: OfflineSqlRunner,
) -> None:
    """Unpriced judge blanks outcome costs/CPVO to NULL; identity spoof and tool error fail verification."""
    _seed_outcome_rollup_scenarios(silver_gold_runner)
    rollup = {
        str(r["outcome_id"]): r
        for r in silver_gold_runner.query("SELECT * FROM `agent_eval.v_live_outcome_rollup`").rows
    }
    assert rollup["out-unp-judge"]["has_unpriced"] in (1, True)
    assert rollup["out-unp-judge"]["measured_model_cost_usd"] is None
    assert rollup["out-unp-judge"]["measured_judge_cost_usd"] is None
    cpvo_unp = silver_gold_runner.query(
        "SELECT cost_per_verified_outcome_usd FROM `agent_eval.v_enterprise_cost_per_verified_outcome` "
        "WHERE apphub_application_id = 'unp-app'"
    ).rows[0]
    assert cpvo_unp["cost_per_verified_outcome_usd"] is None
    assert rollup["out-id-spoof"]["is_verified"] in (0, False)
    assert rollup["out-tool-err"]["is_verified"] in (0, False)


@pytest.mark.sql_runner
def test_v_outcomes_and_skill_lineage_roi_match_live_outcome_rollup(
    silver_gold_runner: OfflineSqlRunner,
) -> None:
    """`v_outcomes` and `v_skill_lineage_roi` stay in exact parity with `v_live_outcome_rollup`."""
    _seed_outcome_rollup_scenarios(silver_gold_runner)
    rollup = {
        str(r["outcome_id"]): r
        for r in silver_gold_runner.query("SELECT * FROM `agent_eval.v_live_outcome_rollup`").rows
    }
    v_outs = {
        str(r["outcome_id"]): r
        for r in silver_gold_runner.query("SELECT * FROM `agent_eval.v_outcomes`").rows
    }
    for oid in ("out-eff-fail", "out-split-a", "out-split-b", "out-id-spoof", "out-tool-err"):
        assert rollup[oid]["is_verified"] is not None
        assert bool(v_outs[oid]["is_verified"]) == bool(rollup[oid]["is_verified"])
    assert v_outs["out-owner-prec"]["outcome_owner"] == "billing-owner-app"

    roi_rows = silver_gold_runner.query(
        "SELECT verified_outcomes FROM `agent_eval.v_skill_lineage_roi` "
        "WHERE apphub_application_id = 'm-app' AND skill_id = 'sk-1'"
    ).rows
    assert len(roi_rows) == 1
    assert int(str(roi_rows[0]["verified_outcomes"])) == 0


def _seed_retail_only_entitlements(region: OfflineSqlRunner) -> None:
    region.conn.execute("DELETE FROM silver_internal__unit_entitlements")
    region.load_rows(
        "silver_internal.unit_entitlements",
        [
            {
                "principal_email": "retail-only-sa@example.invalid",
                "business_unit": "retail",
                "tenant_id": "*",
            }
        ],
        append=True,
    )


def _eu_peer_verdict_row() -> dict[str, object]:
    return {
        "source_region": "europe-west1",
        "window_from_time": "2026-11-25T09:00:00+00:00",
        "window_to_time": "2026-11-25T11:00:00+00:00",
        "eval_id": "ev-eu-peer",
        "eval_run_id": "run-eu",
        "trace_id": "tr-eu-1",
        "outcome_id": None,
        "apphub_application_id": "eu-app",
        "rubric_id": "groundedness_4pt_v1",
        "rubric_version": "1.0",
        "judge_model": "gemini-3.8-flash",
        "judge_model_snapshot_id": None,
        "judge_prompt_sha256": None,
        "seed": 42,
        "sampling_stratum": "CANARY_5PCT",
        "rule0_pass": True,
        "ordinal_score": 4,
        "binary_pass": True,
        "judge_status": "SCORED",
        "judge_input_tokens": 500,
        "judge_output_tokens": 50,
        "judge_thinking_tokens": 0,
        "case_id": None,
        "shadow_of_trace_id": None,
        "experiment_id": None,
        "variant_id": None,
        "eval_split": None,
        "policy_sha256": None,
        "amended_clause_ids": None,
        "target_clause_id": None,
        "is_synthetic": False,
        "evaluated_at": "2026-11-25T10:06:00+00:00",
    }


@pytest.mark.slow
def test_restricted_staging_window_stamp_unit_scope_and_hub_region_isolation() -> None:
    """Restricted staging stamps window bounds, excludes unentitled BUs, and Hub deletes isolate regions."""
    with (
        open_regional_runner(
            source_region="us-central1",
            session_user="retail-only-sa@example.invalid",
        ) as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        t0 = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
        spans = [
            make_span(
                "tr-ret-1",
                "sp-ret-1",
                app_id="ret-app",
                outcome_id="out-ret-1",
                base_time=t0,
                attributes={"gcp.apphub.business_unit": "retail"},
            ),
            make_span(
                "tr-wlth-1",
                "sp-wlth-1",
                app_id="wlth-app",
                outcome_id="out-wlth-1",
                offset_s=5,
                base_time=t0,
                attributes={"gcp.apphub.business_unit": "wealth"},
            ),
        ]
        populate_runner_from_spans(region, spans)
        _seed_retail_only_entitlements(region)
        region.load_rows(
            "silver_internal.workflow_events_sor",
            [
                _close_ev("ev-r1", "out-ret-1", "tr-ret-1", "2026-11-25T10:05:00+00:00"),
                _close_ev("ev-w1", "out-wlth-1", "tr-wlth-1", "2026-11-25T10:05:00+00:00"),
            ],
            append=True,
        )
        region.load_rows(
            "agent_eval_internal.eval_results",
            [
                make_eval_result_row(
                    "ev-ver-1",
                    "run-1",
                    "tr-ret-1",
                    "ret-app",
                    evaluated_at="2026-11-25T10:06:00+00:00",
                ),
            ],
            append=True,
        )

        region.set_current_timestamp("2026-11-25T10:30:00+00:00")
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging",
            "2026-11-25T09:00:00+00:00",
            "2026-11-25T11:00:00+00:00",
        )
        staged = region.query(
            "SELECT trace_id, window_from_time, window_to_time FROM `agent_eval_handoff.gold_handoff_trace_eval`"
        ).rows
        assert [str(r["trace_id"]) for r in staged] == ["tr-ret-1"]
        assert str(staged[0]["window_from_time"]).startswith("2026-11-25T09:00:00")
        assert str(staged[0]["window_to_time"]).startswith("2026-11-25T11:00:00")

        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        assert (
            len(hub.query("SELECT * FROM `agent_eval_handoff.gold_handoff_trace_eval`").rows) == 1
        )
        hub.load_rows(
            "agent_eval_handoff.gold_handoff_eval_verdicts", [_eu_peer_verdict_row()], append=True
        )
        region.conn.execute("DELETE FROM agent_eval_handoff__gold_handoff_trace_eval")
        region.conn.execute("DELETE FROM agent_eval_internal__eval_results")
        transfer_region_to_hub_offline(
            region,
            hub,
            source_region="us-central1",
            from_time="2026-11-25T09:00:00+00:00",
            to_time="2026-11-25T11:00:00+00:00",
        )
        assert (
            len(hub.query("SELECT * FROM `agent_eval_handoff.gold_handoff_trace_eval`").rows) == 0
        )
        hub_verdicts = hub.query(
            "SELECT source_region, eval_id FROM `agent_eval_handoff.gold_handoff_eval_verdicts`"
        ).rows
        assert [(str(r["source_region"]), str(r["eval_id"])) for r in hub_verdicts] == [
            ("europe-west1", "ev-eu-peer")
        ]


@pytest.mark.sql_runner
def test_restricted_staging_lookback_cross_bu_trace_refuses_fail_closed() -> None:
    """An unreadable earlier-window trace from another BU sharing an outcome triggers fail-closed refusal."""
    with open_regional_runner(
        source_region="us-central1",
        session_user="retail-only-sa@example.invalid",
    ) as region:
        t0 = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
        old_span_other_bu = make_span(
            "tr-other-old",
            "sp-other-old",
            app_id="wlth-app",
            outcome_id="out-ret-old",
            base_time=t0 - timedelta(days=2),
            attributes={"gcp.apphub.business_unit": "wealth"},
        )
        new_span = make_span(
            "tr-ret-new",
            "sp-ret-new",
            app_id="ret-app",
            outcome_id="out-ret-old",
            base_time=t0,
            attributes={"gcp.apphub.business_unit": "retail"},
        )
        populate_runner_from_spans(region, [old_span_other_bu, new_span])
        _seed_retail_only_entitlements(region)
        region.set_current_timestamp("2026-11-25T10:35:00+00:00")
        with pytest.raises(RuntimeError, match="span business units outside caller entitlements"):
            region.call_procedure(
                "agent_eval_internal.refresh_gold_restricted_staging",
                "2026-11-25T09:00:00+00:00",
                "2026-11-25T11:00:00+00:00",
            )
