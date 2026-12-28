"""Offline unit and SQLite Silver+Gold twin tests for M19-C pass^k sweep and delta."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import cast

import pytest

from scripts.m19_pass_hat_k_sweep import (
    DEFAULT_CORPUS,
    DEFAULT_RECEIPT,
    DEFAULT_SUMS,
    TrialOutcome,
    classify_kyc_ground_truth,
    enforce_context_limit,
    evaluate_in_silver_gold,
    load_stratified_cases,
)


@pytest.mark.unit
def test_stratified_cases_and_200k_cliff_blocker() -> None:
    """Corpus selector balances M16 trap strata + clean controls, and cliff guard blocks >200K."""
    cases = load_stratified_cases(DEFAULT_CORPUS, total=20)
    assert len(cases) == 20
    strata = {c.stratum for c in cases}
    assert strata == {"clean", "rule2_stale_date", "rule3_address_mismatch", "rule4_name_mismatch"}
    assert sum(1 for c in cases if c.expected_approve) == 5
    assert sum(1 for c in cases if c.frozen_approve) == 20

    enforce_context_limit(200_000, 0)
    with pytest.raises(ValueError, match=">200K cliff"):
        enforce_context_limit(200_001, 0)
    with pytest.raises(ValueError, match=">200K cliff"):
        enforce_context_limit(150_000, 50_001)


@pytest.mark.unit
def test_classify_kyc_ground_truth_catches_rule1_po_box() -> None:
    """PO Box addresses trip Rule 1 even when date, address match, and name pass."""
    up = (
        "Verify KYC residential street address for applicant 'Ava Stone' "
        "(case=k1). Claimed physical street address: 'PO Box 412, Austin, TX 78704'. "
        "Reference verification date: 2026-11-10."
    )
    rc = (
        '{"extracted_entries":[{"key_fields":{"name":"Ava Stone",'
        '"service_address":"PO Box 412, Austin, TX 78704","statement_date":"2026-10-20"}}]}'
    )
    ok, rules, stratum = classify_kyc_ground_truth(up, rc)
    assert ok is False
    assert rules == (1,)
    assert stratum == "rule1_po_box"


@pytest.mark.sql_runner
def test_silver_gold_pass_hat_k_and_equivalence_clusters_twin() -> None:
    """Silver -> `v_pass_hat_k` + `v_step2_trace_equivalence_clusters` computes pass^k, dedup, and SQL cost."""
    cases = load_stratified_cases(DEFAULT_CORPUS, total=20)
    trials: list[TrialOutcome] = []
    for c in cases:
        for k in range(10):
            flip = c.case_id == cases[0].case_id and k == 9
            passed = not flip
            dec = (
                ("REJECT" if c.expected_approve else "APPROVE")
                if flip
                else ("APPROVE" if c.expected_approve else "REJECT")
            )
            trials.append(
                TrialOutcome(
                    c,
                    "m19-live-sweep-n10",
                    "live-gemini-3.8-flash-n10",
                    k,
                    dec,
                    () if dec == "APPROVE" else (2,),
                    passed,
                    True,
                    (1250, 32, 180),
                    1200.0,
                )
            )
        for k in range(2):
            trials.append(
                TrialOutcome(
                    c,
                    "m19-live-n2",
                    "live-gemini-3.8-flash-n2",
                    k,
                    "APPROVE" if c.expected_approve else "REJECT",
                    () if c.expected_approve else (2,),
                    True,
                    True,
                    (1250, 30, 160),
                    1100.0,
                )
            )
            trials.append(
                TrialOutcome(
                    c,
                    "m19-frozen-n2",
                    "frozen-m16-baseline",
                    k,
                    "APPROVE" if c.frozen_approve else "REJECT",
                    (),
                    c.frozen_approve is c.expected_approve,
                    True,
                    (0, 0, 0),
                    10.0,
                )
            )

    res = evaluate_in_silver_gold(
        trials,
        model="gemini-3.8-flash",
        clock_utc=datetime(2026, 12, 15, 12, 0, 0, tzinfo=UTC),
    )
    assert res["cliff_blocked"] is True
    assert float(str(res["python_cost_usd"])) == pytest.approx(
        float(str(res["sql_cost_usd"])), abs=1e-6
    )

    pk_rows = cast("list[dict[str, object]]", res["v_pass_hat_k"])
    pk_by_run = {str(r["eval_run_id"]): r for r in pk_rows}
    assert int(str(pk_by_run["m19-frozen-n2"]["distinct_tasks"])) == 20
    assert pk_by_run["m19-frozen-n2"]["pass_hat_1"] is None
    assert pk_by_run["m19-live-n2"]["pass_hat_1"] is None
    assert float(str(pk_by_run["m19-frozen-n2"]["raw_pass_hat_1"])) == pytest.approx(0.25)
    assert float(str(pk_by_run["m19-live-n2"]["raw_pass_hat_1"])) == pytest.approx(1.0)
    sweep_pk = pk_by_run["m19-live-sweep-n10"]
    assert int(str(sweep_pk["total_trials"])) == 200
    assert sweep_pk["pass_hat_1"] is None
    assert float(str(sweep_pk["raw_pass_hat_1"])) >= float(str(sweep_pk["raw_pass_hat_8"]))

    cl_rows = cast("list[dict[str, object]]", res["v_step2_trace_equivalence_clusters"])
    cl_by_run = {str(r["eval_run_id"]): r for r in cl_rows}
    assert int(str(cl_by_run["m19-frozen-n2"]["trials"])) == 40
    assert int(str(cl_by_run["m19-frozen-n2"]["clusters"])) == 20
    assert float(str(cl_by_run["m19-frozen-n2"]["dedup_savings_ratio"])) == pytest.approx(0.5)
    assert int(str(cl_by_run["m19-live-sweep-n10"]["trials"])) == 200
    assert int(str(cl_by_run["m19-live-sweep-n10"]["clusters"])) == 21


@pytest.mark.unit
def test_committed_m19_receipt_and_sha256sums_sanitized() -> None:
    """Committed M19-C live receipt matches SHA256SUMS, Silver+Gold parity, and air-gap rules."""
    assert DEFAULT_RECEIPT.is_file()
    raw = DEFAULT_RECEIPT.read_text(encoding="utf-8")
    for forbidden in ("btv-" + "scratch", "tvar" + "oska", "@", "/Users/", "/home/"):
        assert forbidden not in raw
    payload = cast("dict[str, object]", json.loads(raw))
    assert payload["schema_version"] == "m19-pass-hat-k-live-receipt-v1"
    assert payload["project_sanitized"] == "showcase-project"
    assert int(str(payload["cases"])) == 20
    assert int(str(payload["sweep_trials"])) == 200
    assert int(str(payload["live_n2_trials"])) == 40
    assert int(str(payload["frozen_n2_trials"])) == 40
    cliff = cast("dict[str, object]", payload["cliff_guard"])
    assert cliff["blocked"] is True
    assert int(str(cliff["max_prompt_tokens"])) <= 200_000
    cost = cast("dict[str, object]", payload["cost_usd"])
    assert float(str(cost["python"])) == pytest.approx(float(str(cost["sql"])), abs=1e-6)

    digest = hashlib.sha256(DEFAULT_RECEIPT.read_bytes()).hexdigest()
    sums = {
        ln.split(None, 1)[1].strip(): ln.split(None, 1)[0].strip()
        for ln in DEFAULT_SUMS.read_text(encoding="utf-8").splitlines()
        if ln.strip()
    }
    assert sums[DEFAULT_RECEIPT.name] == digest
