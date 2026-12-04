"""Gold-over-Silver fixture parity tests pinning Gold views over `tests/fixtures/silver/manifest.json` (`T-24`)."""

from __future__ import annotations

from pathlib import Path

import pytest

from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner

REPO_ROOT = Path(__file__).resolve().parent.parent
SILVER_MANIFEST = REPO_ROOT / "tests" / "fixtures" / "silver" / "manifest.json"
SILVER_SCHEMA_DIR = REPO_ROOT / "sql" / "silver" / "schema"

_EXPECTED_MANIFEST_GOLD_EVAL: dict[str, tuple[str, str, int, str | None, int]] = {
    "003466f09e724c5d5e34b182501c491c": ("kyc-address-verification", "operations", 1, None, 0),
    "081f625ee259df1edad7fb94ec3ecb43": ("bq-eval-adk-v2", "platform", 0, "ROOT_ERR", 1),
    "09587491028bd87b83e9ace4252cdf1a": ("unregistered_app", "unassigned_bu", 0, "UNREG_TOOL", 0),
    "616b8e81296c5f90d74eee04610a695d": ("bq-eval-adk-v2", "platform", 1, None, 0),
    "64080a2b2c98df9f78fa47303c4a2333": ("bq-eval-adk-v1", "platform", 1, None, 0),
    "aaaa0000000000000000000000000001": ("wealth-advisor-uc9", "wealth", 0, "MODEL_DENY", 1),
    "aaaa0000000000000000000000000002": ("wealth-advisor-uc9", "wealth", 0, "IDENTITY_GATE", 0),
    "bbbb0000000000000000000000000001": ("payments-agent", "retail", 1, None, 0),
    "f64f78b63989652ec87d70449dd74663": ("bq-eval-adk-v1", "platform", 0, "ROOT_ERR", 1),
}


@pytest.mark.sql_runner
def test_gold_views_match_silver_manifest_fixtures() -> None:
    """`T-24`: Pin Gold trace evaluation, Rule-0 diagnostics, unpriced propagation, and waterfall over Silver manifest."""
    cfg = RunnerConfig(
        current_date_utc="2026-11-26",
        current_timestamp_utc="2026-11-26T18:00:00+00:00",
        default_dataset="agent_eval",
        session_user="manifest-auditor@example.invalid",
    )
    with open_silver_gold_runner(cfg) as runner:
        runner.load_silver_manifest(SILVER_MANIFEST, schema_dir=SILVER_SCHEMA_DIR)
        runner.load_rows(
            "silver_internal.unit_entitlements",
            [
                {
                    "principal_email": "manifest-auditor@example.invalid",
                    "business_unit": bu,
                    "tenant_id": "*",
                }
                for bu in ("retail", "wealth", "operations", "platform", "__unowned__")
            ],
            append=True,
        )

        # All 10 traces exist in Silver; 9 are settled turns (`S-34` excludes the non-turn trace).
        raw_traces = runner.query(
            "SELECT trace_id, is_turn FROM `showcase-project.silver_restricted.traces`"
            "(TIMESTAMP '2026-11-01 00:00:00 UTC', TIMESTAMP '2026-11-30 00:00:00 UTC')"
        ).rows
        assert len(raw_traces) == 10
        assert sum(int(str(r["is_turn"])) for r in raw_traces) == 9

        eval_rows = {
            str(r["trace_id"]): dict(r)
            for r in runner.query(
                "SELECT trace_id, apphub_application_id, business_unit, rule0_pass, "
                "rule0_fail_reason, unpriced_spans, trace_span_cost_usd "
                "FROM `agent_eval.gold_trace_sql_evaluation`"
                "(TIMESTAMP '2026-11-01 00:00:00 UTC', TIMESTAMP '2026-11-30 00:00:00 UTC')"
            ).rows
        }
        assert set(eval_rows) == set(_EXPECTED_MANIFEST_GOLD_EVAL)
        for tid, (
            exp_app,
            exp_bu,
            exp_r0,
            exp_reason,
            exp_unp,
        ) in _EXPECTED_MANIFEST_GOLD_EVAL.items():
            row = eval_rows[tid]
            assert row["apphub_application_id"] == exp_app
            assert row["business_unit"] == exp_bu
            assert int(str(row["rule0_pass"])) == exp_r0
            assert row["rule0_fail_reason"] == exp_reason
            assert int(str(row["unpriced_spans"])) == exp_unp
            if exp_unp > 0:
                assert row["trace_span_cost_usd"] is None
            else:
                assert float(str(row["trace_span_cost_usd"])) > 0.0

        wf_rows = runner.query(
            "SELECT trace_id, span_call_ok, span_cost_usd "
            "FROM `agent_eval.gold_trace_waterfall`"
            "(TIMESTAMP '2026-11-01 00:00:00 UTC', TIMESTAMP '2026-11-30 00:00:00 UTC')"
        ).rows
        assert len(wf_rows) == 26
        assert sum(1 for r in wf_rows if r["span_cost_usd"] is None) == 3


@pytest.mark.slow
def test_gold_summary_over_silver_manifest_enforces_entitlements() -> None:
    """`T-24`: Unentitled caller gets an empty Gold summary cleanly; BU principals see only their own apps."""
    base_cfg = {
        "current_date_utc": "2026-11-26",
        "current_timestamp_utc": "2026-11-26T18:00:00+00:00",
        "default_dataset": "agent_eval",
    }
    with open_silver_gold_runner(
        RunnerConfig(**base_cfg, session_user="unentitled@example.invalid")
    ) as runner:
        runner.load_silver_manifest(SILVER_MANIFEST, schema_dir=SILVER_SCHEMA_DIR)
        assert runner.query("SELECT * FROM `agent_eval.v_agent_eval_and_finops_summary`").rows == ()

    with open_silver_gold_runner(
        RunnerConfig(**base_cfg, session_user="analyst-ops@example.invalid")
    ) as runner:
        runner.load_silver_manifest(SILVER_MANIFEST, schema_dir=SILVER_SCHEMA_DIR)
        ops_apps = [
            str(r["apphub_application_id"])
            for r in runner.query(
                "SELECT apphub_application_id FROM `agent_eval.v_agent_eval_and_finops_summary`"
            ).rows
        ]
        assert ops_apps == ["kyc-address-verification"]

    with open_silver_gold_runner(
        RunnerConfig(
            **base_cfg,
            session_user="gold-eval-retail@showcase-project.iam.gserviceaccount.com",
        )
    ) as runner:
        runner.load_silver_manifest(SILVER_MANIFEST, schema_dir=SILVER_SCHEMA_DIR)
        retail_apps = [
            str(r["apphub_application_id"])
            for r in runner.query(
                "SELECT apphub_application_id FROM `agent_eval.v_agent_eval_and_finops_summary`"
            ).rows
        ]
        assert retail_apps == ["payments-agent"]
