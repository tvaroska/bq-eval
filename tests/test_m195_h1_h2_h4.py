"""Regression tests for `M19.5` `H-4` (`SQL-020`, `AC-7`), `H-1` (`SQL-016`), and `H-2` (`AC-4`/`AC-10`/`ARCH-006`/`ARCH-015`/`SQL-017`/WORM/atomic rubrics; `ADR-083`)."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from bq_eval.core.contract.rubrics import OrdinalScaleLevel, RubricSpec
from bq_eval.core.contract.sme import BlindHumanLabelRow
from bq_eval.core.engine.sme_kit import (
    SmeImportDecisionInput,
    _sql_str,
    _validate_iso_date,
    evaluate_blind_sme_import,
    validate_blind_dual_human_labels,
)
from bq_eval.core.engine.sql_eval import build_ai_generate_table_judge_sql
from bq_eval.runner.engine.bronze_bridge import populate_runner_from_spans
from bq_eval.runner.engine.handoff_adapter import transfer_region_to_hub_offline
from bq_eval.runner.engine.silver_udfs import _sqlite_lpad, _sqlite_rpad
from bq_eval.runner.engine.sqlite_udfs import EXACT_SQLITE_FUNCTIONS
from bq_eval.runner.engine.transpiler import OFFLINE_APPROXIMATIONS
from tests.conftest import make_eval_result_row, make_span, open_runner_for_spans
from tests.support import (
    BASE_TIME,
    WINDOW_FROM,
    WINDOW_TO,
    open_isolated_gold_hub_runner,
    open_regional_runner,
)


@pytest.mark.unit
def test_sql020_exact_function_list_reclassifies_five_sqlite_standins() -> None:
    """`SQL-020`: The 5 SQLite edge stand-ins live in `OFFLINE_APPROXIMATIONS`, not `EXACT_SQLITE_FUNCTIONS`."""
    reclassified = {
        "LPAD",
        "RPAD",
        "LIKE",
        "JSON_STRIP_NULLS",
        "BQ_JSON_STRIP_NULLS",
        "JSON_VALUE",
        "BQ_JSON_VALUE",
        "BQ_CAST_INT64",
        "BQ_SAFE_CAST_INT64",
    }
    assert not (reclassified & EXACT_SQLITE_FUNCTIONS)
    expected_approx = {
        "JSON_STRIP_NULLS_ARRAYS",
        "JSON_VALUE_FLOAT_RENDERING",
        "CAST_INT64_WHITESPACE",
        "LPAD_RPAD_EDGES",
        "LIKE_BACKSLASH_ESCAPE",
    }
    assert expected_approx <= {name for name, _, _ in OFFLINE_APPROXIMATIONS}
    with pytest.raises(ValueError, match=">= 0"):
        _sqlite_lpad("abc", -1, "0")
    with pytest.raises(ValueError, match="non-empty"):
        _sqlite_rpad("abc", 5, "")


@pytest.mark.unit
def test_ac7_validation_expiry_date_rejected_when_malformed() -> None:
    """`AC-7`: `sme_kit` rejects malformed `validation_expiry_date` strings before SQL emission."""
    assert _validate_iso_date("2027-06-30", field_name="validation_expiry_date") == "2027-06-30"
    with pytest.raises(ValueError, match="validation_expiry_date"):
        _validate_iso_date("2027-02-30", field_name="validation_expiry_date")
    with pytest.raises(ValueError, match="validation_expiry_date"):
        _validate_iso_date("2027/06/30; DROP TABLE x", field_name="validation_expiry_date")


@pytest.mark.sql_runner
def test_sql016_handoff_app_id_and_ssn_iban_sanitization_parity() -> None:
    """`SQL-016`: `app_id`, `owner`, `rater_*` and SSN/IBAN shapes digest identically across hand-off tables."""
    ssn_app = "123-45-6789"
    iban_owner = "DE89370400440532013000"
    ssn_digest = hashlib.sha256(ssn_app.encode("utf-8")).hexdigest()
    iban_digest = hashlib.sha256(iban_owner.encode("utf-8")).hexdigest()
    spans = [
        make_span(
            "tr-sql016",
            "sp-sql016",
            app_id=ssn_app,
            service_name=f"svc-{ssn_app}",
            agent_name=f"agent-{iban_owner}",
            base_time=BASE_TIME,
            attributes={"gcp.apphub.business_unit": "retail", "bq_eval.tenant_id": "t1"},
        )
    ]
    with (
        open_regional_runner(source_region="us-central1") as region,
        open_isolated_gold_hub_runner() as hub,
    ):
        populate_runner_from_spans(region, spans)
        region.load_rows(
            "silver_ref.app_registry",
            [
                {
                    "app_id": ssn_app,
                    "apphub_application_id": ssn_app,
                    "service_name": "ssn-svc",
                    "environment": "prod",
                    "owner": iban_owner,
                    "business_unit": "retail",
                    "risk_tier": "RL-3b",
                    "payload_profile": "full",
                    "sampling_mode": "full",
                    "allowed_landing_places": '["obs_traces._AllSpans"]',
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
            ],
            append=True,
        )
        region.load_rows(
            "silver_ref.capacity_allocations",
            [
                {
                    "allocation_id": "alloc-sql016",
                    "pool_id": "pool-sql016",
                    "order_id": "ord-sql016",
                    "runtime_pool_id": "rpool-sql016",
                    "app_id": ssn_app,
                    "business_unit": "retail",
                    "cost_center": "cc-16",
                    "funded_units": 2.0,
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
            ],
            append=True,
        )
        region.load_rows(
            "silver_ref.allowed_models",
            [
                {
                    "provider": "google",
                    "model": "gemini-3.8-flash",
                    "region": "us-central1",
                    "environment": "prod",
                    "business_unit": "retail",
                    "risk_tier": "*",
                    "app_id": app_id,
                    "is_allowed": True,
                    "invokable_status": "active",
                    "zdr_allowed": True,
                    "lifecycle_tier": "long_term_ga",
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
                for app_id in ("*", ssn_app)
            ],
            append=True,
        )
        region.load_rows(
            "agent_eval.sme_labels",
            [
                {
                    "label_id": "sme-sql016",
                    "trace_id": "tr-sql016",
                    "outcome_id": "out-sql016",
                    "apphub_application_id": ssn_app,
                    "rubric_id": "groundedness_4pt_v1",
                    "rater_id": ssn_app,
                    "rater_a_id": iban_owner,
                    "rater_b_id": "rater_b_ok",
                    "adjudicator_id": ssn_app,
                    "sampling_stratum": "HEALTHY_POPULATION",
                    "rule0_pass": True,
                    "human_ordinal_score": 4,
                    "human_pass": True,
                    "judge_ordinal_score": 4,
                    "judge_pass": True,
                    "labeled_at": "2026-11-25T10:07:00+00:00",
                }
            ],
            append=True,
        )
        region.call_procedure("agent_eval.refresh_gold_open_staging", WINDOW_FROM, WINDOW_TO)
        region.call_procedure(
            "agent_eval_internal.refresh_gold_restricted_staging", WINDOW_FROM, WINDOW_TO
        )
        transfer_region_to_hub_offline(
            region, hub, source_region="us-central1", from_time=WINDOW_FROM, to_time=WINDOW_TO
        )
        reg_rows = hub.query(
            "SELECT app_id, apphub_application_id, owner FROM `agent_eval_handoff.gold_handoff_app_registry`"
        ).rows
        alloc_apps = {
            r["app_id"]
            for r in hub.query(
                "SELECT app_id FROM `agent_eval_handoff.gold_handoff_capacity_allocations`"
            ).rows
        }
        allow_apps = {
            r["app_id"]
            for r in hub.query(
                "SELECT app_id FROM `agent_eval_handoff.gold_handoff_allowed_models`"
            ).rows
        }
        sme_row = hub.query(
            "SELECT rater_id, rater_a_id, rater_b_id, adjudicator_id "
            "FROM `agent_eval_handoff.gold_handoff_sme_labels` WHERE label_id = 'sme-sql016'"
        ).rows[0]
        wf_row = hub.query(
            "SELECT service_name, agent_name FROM `agent_eval_handoff.gold_handoff_open_waterfall` "
            "WHERE trace_id = 'tr-sql016'"
        ).rows[0]
    assert wf_row["service_name"] is None
    assert wf_row["agent_name"] is None
    assert any(
        r["app_id"] == ssn_digest
        and r["apphub_application_id"] == ssn_digest
        and r["owner"] == iban_digest
        for r in reg_rows
    )
    assert ssn_digest in alloc_apps and ssn_app not in alloc_apps
    assert {"*", ssn_digest} <= allow_apps and ssn_app not in allow_apps
    assert sme_row["rater_id"] == ssn_digest
    assert sme_row["rater_a_id"] == iban_digest
    assert sme_row["rater_b_id"] == "rater_b_ok"
    assert sme_row["adjudicator_id"] == ssn_digest


@pytest.mark.unit
def test_h2_sme_kit_ac4_arch006_arch015_and_atomic_rubrics() -> None:
    """`AC-4`, `ARCH-006`, `ARCH-015`, & atomic `RubricSpec`: reject dup raters, escape newlines, emit failure conjuncts, reject compound rubrics."""
    dup_rows = [
        BlindHumanLabelRow("tr-1", "Alice_SME", 4, 4, blind_to_judge=True),
        BlindHumanLabelRow("tr-1", " alice_sme ", 3, 4, blind_to_judge=True),
        BlindHumanLabelRow("tr-1", "Bob_SME", 4, 4, blind_to_judge=True),
    ]
    with pytest.raises(ValueError, match="duplicate normalized rater IDs"):
        validate_blind_dual_human_labels(dup_rows, min_cases=1)

    assert _sql_str("line1\r\nline2\nline3\rline4") == r"'line1\nline2\nline3\rline4'"

    cases_map = {
        f"tr-{i:02d}": {
            "apphub_application_id": "imbal-app",
            "judge_ordinal_score": 4,
            "rule0_pass": True,
            "sampling_stratum": "HEALTHY_POPULATION",
        }
        for i in range(12)
    }
    scores_all_pass = dict.fromkeys(cases_map, 4)
    receipt = evaluate_blind_sme_import(
        SmeImportDecisionInput(
            rubric_id="groundedness_4pt_v1",
            passing_score=3,
            rater_a_id="alice_sme",
            rater_b_id="bob_sme",
            cases_map=cases_map,
            scores_a=scores_all_pass,
            scores_b=scores_all_pass,
            min_cases=10,
            risk_tier="RL-1",
        )
    )
    assert receipt.calibration_status == "UNCALIBRATED"
    joined_reasons = " | ".join(receipt.failure_reasons)
    assert "n_neg 0 < 5" in joined_reasons
    assert "dual_pairs 12 < 100" in joined_reasons

    levels = (
        OrdinalScaleLevel(score=1, label="Bad", anchor_description="Fails check."),
        OrdinalScaleLevel(score=2, label="Weak", anchor_description="Weak answer."),
        OrdinalScaleLevel(score=3, label="Good", anchor_description="Passes check."),
        OrdinalScaleLevel(score=4, label="Great", anchor_description="Exact answer."),
    )
    with pytest.raises(ValidationError, match="AND/OR"):
        RubricSpec(
            rubric_id="compound_bool_v1",
            title="Groundedness AND Tone",
            dimension="compound",
            levels=levels,
        )
    with pytest.raises(ValidationError, match="questions"):
        RubricSpec(
            rubric_id="compound_q_v1",
            title="Is it grounded? Is it concise?",
            dimension="compound",
            levels=levels,
        )
    waived = RubricSpec(
        rubric_id="compound_waived_v1",
        title="Groundedness AND Tone",
        dimension="compound",
        levels=levels,
        allow_compound_waiver=True,
        compound_waiver_reason="Phased migration",
    )
    assert waived.allow_compound_waiver is True


@pytest.mark.sql_runner
def test_h2_ac10_failure_first_sql017_and_worm_integrity() -> None:
    """`AC-10`, failure-first sampling, `SQL-017` (`>200K` judge pricing + `allowed_models`), & multi-rubric WORM hash integrity."""
    with pytest.raises(ValueError, match="gold_lookback_hours"):
        build_ai_generate_table_judge_sql(project_id="test-proj", gold_lookback_hours=0)
    custom_sql = build_ai_generate_table_judge_sql(project_id="test-proj", gold_lookback_hours=48)
    assert "INTERVAL 48 HOUR" in custom_sql
    assert "INTERVAL 720 HOUR" not in custom_sql
    assert "final_response DESC" in custom_sql

    base = datetime(2026, 11, 25, 10, 0, 0, tzinfo=UTC)
    payload_attrs = {
        "gen_ai.input.messages": json.dumps([{"role": "user", "text": "Hello"}]),
        "gen_ai.output.messages": json.dumps([{"role": "assistant", "text": "World"}]),
    }
    spans = [
        *(
            make_span(
                f"tr-hi-ok-{i}",
                f"sp-hi-ok-{i}",
                app_id="hi-pass-app",
                offset_s=i,
                base_time=base,
                attributes={
                    **payload_attrs,
                    **({"bq_eval.case_id": "case-bi"} if i == 0 else {}),
                },
            )
            for i in range(8)
        ),
        make_span(
            "tr-hi-fail-0",
            "sp-hi-fail-0",
            app_id="hi-pass-app",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=10,
            base_time=base,
            attributes={**payload_attrs, "bq_eval.case_id": "case-bi"},
        ),
        make_span(
            "tr-hi-fail-1",
            "sp-hi-fail-1",
            app_id="hi-pass-app",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=11,
            base_time=base,
            attributes=payload_attrs,
        ),
        make_span(
            "tr-lo-ok-0",
            "sp-lo-ok-0",
            app_id="lo-pass-app",
            offset_s=20,
            base_time=base,
            attributes=payload_attrs,
        ),
        make_span(
            "tr-lo-fail-0",
            "sp-lo-fail-0",
            app_id="lo-pass-app",
            status_code="ERROR",
            rule0_pass=False,
            offset_s=21,
            base_time=base,
            attributes=payload_attrs,
        ),
    ]
    with open_runner_for_spans(spans) as runner:
        ff_prefix = build_ai_generate_table_judge_sql(
            project_id="test-proj",
            canary_sample_pct=1,
            failure_first_sampling=True,
        ).split("SELECT\n  GENERATE_UUID()")[0]
        ff_rows = {
            str(r["trace_id"]): str(r["sampling_stratum"])
            for r in runner.query(
                ff_prefix.replace("`test-proj.agent_eval.", "`agent_eval.")
                .replace("`test-proj.silver_restricted.", "`silver_restricted.")
                .replace("`test-proj.silver_ref.", "`silver_ref.")
                + "\nSELECT trace_id, sampling_stratum FROM candidate_traces"
            ).rows
        }
        assert ff_rows["tr-hi-fail-0"] == "FAILURE_FIRST_RULE0"
        assert ff_rows["tr-hi-fail-1"] == "FAILURE_FIRST_RULE0"
        assert ff_rows["tr-hi-ok-0"] == "BIMODAL_NON_TAIL"
        assert "tr-lo-fail-0" not in ff_rows

        v_short = make_eval_result_row(
            "ev-short",
            "run-lc",
            "tr-hi-ok-0",
            "hi-pass-app",
            rubric_id="groundedness_4pt_v1",
            judge_model="gemini-3.8-flash",
            evaluated_at="2026-11-25T10:10:00+00:00",
        )
        v_short["judge_input_tokens"] = 100_000
        v_short["judge_output_tokens"] = 10_000
        v_short["judge_thinking_tokens"] = 0
        v_long = make_eval_result_row(
            "ev-long",
            "run-lc",
            "tr-hi-ok-0",
            "hi-pass-app",
            rubric_id="tool_trajectory_4pt_v1",
            judge_model="gemini-3.8-flash",
            evaluated_at="2026-11-25T10:10:00+00:00",
        )
        v_long["judge_input_tokens"] = 250_000
        v_long["judge_output_tokens"] = 10_000
        v_long["judge_thinking_tokens"] = 0
        runner.load_rows("agent_eval_internal.eval_results", [v_short, v_long], append=False)
        priced = {
            str(r["eval_id"]): float(str(r["jc"]))
            for r in runner.query("SELECT eval_id, jc FROM `agent_eval.v_eval_verdict_priced`").rows
        }
        assert priced["ev-short"] == pytest.approx(0.015 + 0.006, abs=1e-9)
        assert priced["ev-long"] == pytest.approx(0.075 + 0.0225, abs=1e-9)

        worm_rows = {
            str(r["snapshot_id"]): r
            for r in runner.query(
                "SELECT snapshot_id, snapshot_time, snapshot_sha256 "
                "FROM `agent_eval.v_gold_worm_snapshot_candidates` "
                "WHERE trace_id = 'tr-hi-ok-0'"
            ).rows
        }
        worm_before = {sid: str(r["snapshot_sha256"]) for sid, r in worm_rows.items()}
        assert str(worm_rows["worm:tr-hi-ok-0:groundedness_4pt_v1"]["snapshot_time"]).startswith(
            "2026-11-25T10:10:00"
        )
        assert set(worm_before) == {
            "worm:tr-hi-ok-0:groundedness_4pt_v1",
            "worm:tr-hi-ok-0:tool_trajectory_4pt_v1",
        }
        runner.conn.execute(
            "UPDATE agent_eval_internal__eval_results SET judge_model_snapshot_id = 'gemini-3.8-flash@2026-12' "
            "WHERE eval_id = 'ev-short'"
        )
        worm_after = {
            str(r["snapshot_id"]): str(r["snapshot_sha256"])
            for r in runner.query(
                "SELECT snapshot_id, snapshot_sha256 FROM `agent_eval.v_gold_worm_snapshot_candidates` "
                "WHERE trace_id = 'tr-hi-ok-0'"
            ).rows
        }
        assert (
            worm_after["worm:tr-hi-ok-0:groundedness_4pt_v1"]
            != worm_before["worm:tr-hi-ok-0:groundedness_4pt_v1"]
        )
        assert (
            worm_after["worm:tr-hi-ok-0:tool_trajectory_4pt_v1"]
            == worm_before["worm:tr-hi-ok-0:tool_trajectory_4pt_v1"]
        )

        runner.load_rows(
            "silver_ref.allowed_models",
            [
                {
                    "provider": "google",
                    "model": "gemini-3.8-flash",
                    "region": "*",
                    "environment": "*",
                    "business_unit": "*",
                    "risk_tier": "*",
                    "app_id": "hi-pass-app",
                    "is_allowed": True,
                    "invokable_status": "active",
                    "zdr_allowed": None,
                    "lifecycle_tier": "long_term_ga",
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                },
                {
                    "provider": "google",
                    "model": "gemini-3.8-flash",
                    "region": "*",
                    "environment": "*",
                    "business_unit": "*",
                    "risk_tier": "*",
                    "app_id": "*",
                    "is_allowed": True,
                    "invokable_status": "active",
                    "zdr_allowed": True,
                    "lifecycle_tier": "long_term_ga",
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                },
                {
                    "provider": "google",
                    "model": "gemini-3.8-flash",
                    "region": "*",
                    "environment": "*",
                    "business_unit": "*",
                    "risk_tier": "*",
                    "app_id": "lo-pass-app",
                    "is_allowed": True,
                    "invokable_status": "active",
                    "zdr_allowed": True,
                    "lifecycle_tier": "long_term_ga",
                    "effective_from": "2026-01-01T00:00:00+00:00",
                    "effective_to": None,
                },
            ],
            append=False,
        )
        runner.call_procedure(
            "agent_eval.run_daily_quota_guarded_judge",
            "completeness_4pt_v1",
            100,
            2048,
            "LOW",
            24,
            "run-sql017-allow",
        )
        judged_apps = {
            str(r["apphub_application_id"])
            for r in runner.query(
                "SELECT apphub_application_id FROM `agent_eval_internal.eval_results` "
                "WHERE eval_run_id = 'run-sql017-allow'"
            ).rows
        }
        assert judged_apps == {"lo-pass-app"}
