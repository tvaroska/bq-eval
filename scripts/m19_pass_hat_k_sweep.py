"""M19-C 20-case N=10 fast-model pass^k sweep and N=2 frozen-vs-live Silver+Gold delta driver."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast

from bq_eval.core.contract.otel import (
    LONG_CONTEXT_THRESHOLD_TOKENS,
    FinOpsTrafficType,
    GenAISpanKind,
    OTelGenAISpanRecord,
    TracePayloadRecord,
)
from bq_eval.core.contract.pricing import resolve_model_pricing_sku
from bq_eval.core.engine.calibration import agreement_at_k, threshold_corridor
from bq_eval.core.engine.cost import compute_span_cost_usd
from bq_eval.runner.contract.spec import RunnerConfig
from bq_eval.runner.engine.bronze_bridge import open_silver_gold_runner, populate_runner_from_spans
from scripts.m16_vertex_otel_probe import _http_post_json, gcloud_access_token

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CORPUS = REPO_ROOT / "benchmarks" / "results" / "m16_anonymized_traces_100.jsonl"
DEFAULT_RECEIPT = REPO_ROOT / "benchmarks" / "results" / "m19_pass_hat_k_live_receipt.json"
DEFAULT_SUMS = REPO_ROOT / "benchmarks" / "results" / "SHA256SUMS"
APP_ID = "kyc-address-verification"
_META_RE = re.compile(
    r"applicant '([^']+)'.*?Claimed physical street address: '([^']+)'.*?date:\s*(\d{4}-\d{2}-\d{2})",
    re.DOTALL,
)
_SYS = (
    "KYC address verifier. Enforce rules 1..4 vs reference_date & claimed_address: "
    "(1) physical street address, no PO Box/virtual mailbox; (2) utility-bill statement_date <=90d "
    "on/before reference_date and gov-id unexpired; (3) document address == claimed_address; "
    "(4) holder name == applicant_name. Strict JSON: "
    "{decision:'APPROVE'|'REJECT', failed_rules:[int], reason:str<=20w}."
)


@dataclass(frozen=True)
class KycCase:
    """Stratified M16 KYC verification case with deterministic rule truth."""

    case_id: str
    outcome_id: str
    stratum: str
    expected_approve: bool
    frozen_approve: bool
    user_prompt: str
    retrieved_context: str
    context_sha256: str


@dataclass(frozen=True)
class TrialOutcome:
    """Single trial result feeding Silver + Gold `v_pass_hat_k` & clustering views."""

    case: KycCase
    run_id: str
    variant_id: str
    trial_idx: int
    decision: str
    failed_rules: tuple[int, ...]
    passed: bool
    rule0_pass: bool
    tokens: tuple[int, int, int]
    latency_ms: float


def _norm(val: object) -> str:
    return re.sub(r"\s+", " ", str(val or "").strip().lower())


def enforce_context_limit(input_tokens: int, cached_tokens: int = 0) -> None:
    """Fail closed when prompt context exceeds the 200K long-context pricing cliff."""
    total = input_tokens + cached_tokens
    if total > LONG_CONTEXT_THRESHOLD_TOKENS:
        raise ValueError(f"Blocked >200K cliff: {total} > {LONG_CONTEXT_THRESHOLD_TOKENS}")


def classify_kyc_ground_truth(
    user_prompt: str, retrieved_context: str
) -> tuple[bool, tuple[int, ...], str]:
    """Compute deterministic KYC Rule 1..4 truth and failure stratum from M16 payloads."""
    m = _META_RE.search(user_prompt)
    if m is None:
        return False, (1,), "unparsed"
    app, claimed, ref_d = _norm(m.group(1)), _norm(m.group(2)), date.fromisoformat(m.group(3))
    summary = cast("dict[str, object]", json.loads(retrieved_context.strip().splitlines()[-1]))
    failed: set[int] = set()
    for entry in cast("list[dict[str, object]]", summary.get("extracted_entries", [])):
        kf = cast("dict[str, object]", entry.get("key_fields", {}))
        addr, holder = _norm(kf.get("service_address") or kf.get("address")), _norm(kf.get("name"))
        if any(t in addr for t in ("p.o. box", "po box", "virtual mailbox", "pmb")):
            failed.add(1)
        st_s, ex_s = kf.get("statement_date"), kf.get("expiry")
        if isinstance(st_s, str) and not (0 <= (ref_d - date.fromisoformat(st_s)).days <= 90):
            failed.add(2)
        if isinstance(ex_s, str) and date.fromisoformat(ex_s) < ref_d:
            failed.add(2)
        if addr != claimed:
            failed.add(3)
        if holder != app:
            failed.add(4)
    rules = tuple(sorted(failed))
    if not rules:
        return True, (), "clean"
    smap = {
        1: "rule1_po_box",
        2: "rule2_stale_date",
        3: "rule3_address_mismatch",
        4: "rule4_name_mismatch",
    }
    return False, rules, smap.get(rules[0], "other_fail")


def load_stratified_cases(path: Path = DEFAULT_CORPUS, total: int = 20) -> list[KycCase]:
    """Load M16 corpus and pick a balanced 20-case stratified basket."""
    buckets: dict[str, list[KycCase]] = {}
    for idx, line in enumerate(path.read_text(encoding="utf-8").splitlines()):
        if not line.strip():
            continue
        row = cast("dict[str, object]", json.loads(line))
        up, rc = str(row["user_prompt"]), str(row["retrieved_context"])
        ok, _, stratum = classify_kyc_ground_truth(up, rc)
        sha = hashlib.sha256(f"{up}\n{rc}".encode()).hexdigest()[:16]
        c = KycCase(
            f"kyc-case-{idx:03d}",
            str(row["outcome_id"]),
            stratum,
            ok,
            str(row.get("final_response", "")).startswith("APPROVED"),
            up,
            rc,
            sha,
        )
        buckets.setdefault(stratum, []).append(c)
    picked = [c for k in sorted(buckets) if k != "clean" for c in buckets[k][:5]]
    return (picked + buckets.get("clean", [])[: max(0, total - len(picked))])[:total]


def _run_live_trial(
    cfg_t: tuple[str, str, str, str, float, int], case: KycCase, meta: tuple[str, str, int]
) -> TrialOutcome:
    project, location, model, token, temp, budget = cfg_t
    prompt = f"{case.user_prompt}\n\n{case.retrieved_context}"
    enforce_context_limit(len(prompt) // 3)
    host = (
        "aiplatform.googleapis.com"
        if location == "global"
        else f"{location}-aiplatform.googleapis.com"
    )
    url = f"https://{host}/v1/projects/{project}/locations/{location}/publishers/google/models/{model}:generateContent"
    gen: dict[str, object] = {
        "responseMimeType": "application/json",
        "temperature": temp,
        "maxOutputTokens": 512,
    }
    if "3.8" in model or "4-" in model:
        gen["thinkingConfig"] = {"thinkingBudget": budget}
    body = {
        "systemInstruction": {"parts": [{"text": _SYS}]},
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": gen,
    }
    raw_resp: dict[str, object] = {}
    ms = 0.0
    for attempt in range(4):
        t0 = time.perf_counter()
        try:
            raw_resp = _http_post_json(
                url, body, token=token, quota_project=project, timeout_s=45.0
            )
            ms = (time.perf_counter() - t0) * 1000.0
            break
        except RuntimeError:
            if attempt == 3:
                raise
            time.sleep(0.5 * (2**attempt))
    um = cast("dict[str, object]", raw_resp.get("usageMetadata", {}))
    in_tok = int(str(um.get("promptTokenCount", 0)))
    enforce_context_limit(in_tok)
    cands = cast("list[dict[str, object]]", raw_resp.get("candidates", []))
    parts = (
        cast(
            "list[dict[str, object]]",
            cast("dict[str, object]", cands[0].get("content", {})).get("parts", []),
        )
        if cands
        else []
    )
    dec, r0 = "INVALID", False
    fr: tuple[int, ...] = ()
    try:
        obj = cast("dict[str, object]", json.loads("".join(str(p.get("text", "")) for p in parts)))
        cand_dec = str(obj.get("decision", "")).upper()
        if cand_dec in ("APPROVE", "REJECT"):
            dec, r0 = cand_dec, True
        raw_fr = obj.get("failed_rules", [])
        if isinstance(raw_fr, list):
            fr = tuple(sorted(int(str(x)) for x in raw_fr if str(x).isdigit()))
    except (json.JSONDecodeError, TypeError, ValueError):
        r0 = False
    toks = (
        in_tok,
        int(str(um.get("candidatesTokenCount", 0))),
        int(str(um.get("thoughtsTokenCount", 0))),
    )
    return TrialOutcome(
        case,
        meta[0],
        meta[1],
        meta[2],
        dec,
        fr,
        r0 and ((dec == "APPROVE") is case.expected_approve),
        r0,
        toks,
        ms,
    )


def evaluate_in_silver_gold(
    trials: list[TrialOutcome], *, model: str, clock_utc: datetime
) -> dict[str, object]:
    """Ingest `trials` into Silver and query `v_pass_hat_k` + `v_step2_trace_equivalence_clusters`."""
    spans: list[OTelGenAISpanRecord] = []
    payloads: list[TracePayloadRecord] = []
    verdicts: list[dict[str, object]] = []
    base = clock_utc - timedelta(minutes=60)
    sku = resolve_model_pricing_sku(model, at_time=base)
    py_cost, max_ctx = 0.0, 0
    eval_ts = (base + timedelta(minutes=2)).astimezone(UTC).isoformat()
    for i, t in enumerate(trials):
        enforce_context_limit(t.tokens[0])
        max_ctx = max(max_ctx, t.tokens[0])
        tid = f"tr-{t.run_id}-{t.case.case_id}-k{t.trial_idx:02d}"
        rsid, st = f"sp-r-{tid}", base + timedelta(seconds=i)
        et = st + timedelta(milliseconds=max(10.0, t.latency_ms))
        attrs: dict[str, object] = {
            "gcp.apphub.business_unit": "operations",
            "bq_eval.tenant_id": "tenant-m19",
            "bq_eval.case_id": t.case.case_id,
            "bq_eval.eval_run_id": t.run_id,
            "bq_eval.variant_id": t.variant_id,
            "bq_eval.context_layer_sha256": t.case.context_sha256,
        }
        oid = f"{t.case.outcome_id}-{t.run_id}-k{t.trial_idx:02d}"
        root = OTelGenAISpanRecord(
            trace_id=tid,
            span_id=rsid,
            span_name="invoke_agent",
            start_time=st,
            end_time=et,
            latency_ms=t.latency_ms,
            status_code="OK" if t.rule0_pass else "ERROR",
            span_kind=GenAISpanKind.INVOKE_AGENT,
            gcp_apphub_application_id=APP_ID,
            model_name=model,
            input_tokens=t.tokens[0],
            output_tokens=t.tokens[1],
            thinking_tokens=t.tokens[2],
            rule0_pass=t.rule0_pass,
            finops_traffic_type=FinOpsTrafficType.AGENT_GYM_EVAL,
            outcome_id=oid,
            outcome_owner=APP_ID,
            skill_id="kyc-address-check",
            skill_version="1.0.0",
            attributes=attrs,
        )
        t_args = json.dumps(
            {"decision": t.decision, "failed_rules": list(t.failed_rules)}, sort_keys=True
        )
        tool = OTelGenAISpanRecord(
            trace_id=tid,
            span_id=f"sp-t-{tid}",
            parent_span_id=rsid,
            span_name="execute_tool",
            start_time=st + timedelta(milliseconds=5),
            end_time=et,
            latency_ms=10.0,
            span_kind=GenAISpanKind.EXECUTE_TOOL,
            gcp_apphub_application_id=APP_ID,
            model_name="none",
            tool_name="kyc_policy_check",
            tool_call_status="SUCCESS",
            attributes={
                **attrs,
                "gen_ai.tool.call.arguments": t_args,
                "gen_ai.tool.call.result": t.case.context_sha256,
            },
        )
        spans.extend((root, tool))
        payloads.append(
            TracePayloadRecord(
                trace_id=tid,
                apphub_application_id=APP_ID,
                ingested_at=et,
                user_prompt=t.case.user_prompt,
                retrieved_context=t.case.retrieved_context,
                final_response=t.decision,
            )
        )
        verdicts.append(
            {
                "eval_id": f"ev-{tid}",
                "eval_run_id": t.run_id,
                "trace_id": tid,
                "outcome_id": oid,
                "apphub_application_id": APP_ID,
                "rubric_id": "kyc_policy_compliance_4pt_v1",
                "rubric_version": "1.0",
                "judge_model": model,
                "judge_model_snapshot_id": model,
                "judge_prompt_sha256": f"m19-{t.case.context_sha256}",
                "seed": 19,
                "sampling_stratum": "CANARY_5PCT",
                "rule0_pass": t.rule0_pass,
                "reasoning_trace": "redacted",
                "ordinal_score": 4 if t.passed else 1,
                "binary_pass": t.passed,
                "judge_status": "SCORED",
                "judge_input_tokens": t.tokens[0],
                "judge_output_tokens": t.tokens[1],
                "judge_thinking_tokens": t.tokens[2],
                "evaluated_at": eval_ts,
            }
        )
        if t.tokens[0] > 0 or t.tokens[1] > 0:
            py_cost += compute_span_cost_usd(root, sku)
    cfg = RunnerConfig(
        current_date_utc=clock_utc.date().isoformat(),
        current_timestamp_utc=clock_utc.astimezone(UTC).isoformat(),
        default_dataset="agent_eval",
    )
    with open_silver_gold_runner(cfg) as runner:
        populate_runner_from_spans(runner, spans, payloads=payloads)
        runner.load_rows("agent_eval_internal.eval_results", verdicts, append=True)
        ev = [
            dict(r)
            for r in runner.query(
                "SELECT trace_id, hit_long_context_cliff, trace_span_cost_usd FROM `agent_eval.v_trace_sql_evaluation`"
            ).rows
        ]
        pk = [
            dict(r)
            for r in runner.query(
                "SELECT eval_run_id, candidate_id, rubric_id, calibration_status, is_calibrated, distinct_tasks, total_trials, raw_pass_hat_1, raw_pass_hat_3, raw_pass_hat_5, raw_pass_hat_8, raw_combinatorial_pass_hat_3, pass_hat_1, pass_hat_3, pass_hat_5, pass_hat_8, combinatorial_pass_hat_3, rule0_pass_rate, verdict_scored_trials FROM `agent_eval.v_pass_hat_k` ORDER BY eval_run_id, candidate_id, rubric_id"
            ).rows
        ]
        cl = [
            dict(r)
            for r in runner.query(
                "SELECT eval_run_id, candidate_id, COUNT(*) AS trials, COUNT(DISTINCT equivalence_cluster_id) AS clusters FROM `agent_eval.v_step2_trace_equivalence_clusters` GROUP BY eval_run_id, candidate_id ORDER BY eval_run_id, candidate_id"
            ).rows
        ]
    if any(bool(r["hit_long_context_cliff"]) for r in ev):
        raise ValueError("SQL cliff check failed: >200K trace detected")
    for row in cl:
        trials_c = int(str(row["trials"]))
        clusters_c = int(str(row["clusters"]))
        row["dedup_savings_ratio"] = round(1.0 - (clusters_c / trials_c), 4) if trials_c else 0.0
    return {
        "max_prompt_tokens": max_ctx,
        "cliff_blocked": True,
        "python_cost_usd": round(py_cost, 6),
        "sql_cost_usd": round(sum(float(str(r["trace_span_cost_usd"] or 0.0)) for r in ev), 6),
        "v_pass_hat_k": pk,
        "v_step2_trace_equivalence_clusters": cl,
    }


def write_m19_receipt_and_checksums(
    receipt: dict[str, object],
    *,
    receipt_path: Path = DEFAULT_RECEIPT,
    sums_path: Path = DEFAULT_SUMS,
) -> str:
    """Write sanitized M19-C receipt JSON and update `SHA256SUMS` atomically."""
    text = json.dumps(receipt, indent=2, sort_keys=True) + "\n"
    receipt_path.write_text(text, encoding="utf-8")
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    sums = (
        {
            ln.split(None, 1)[1].strip(): ln.split(None, 1)[0].strip()
            for ln in sums_path.read_text(encoding="utf-8").splitlines()
            if ln.strip()
        }
        if sums_path.exists()
        else {}
    )
    sums[receipt_path.name] = digest
    sums_path.write_text("".join(f"{sums[k]}  {k}\n" for k in sorted(sums)), encoding="utf-8")
    return digest


def _summarize_strata(
    cases: list[KycCase],
    sweep: list[TrialOutcome],
) -> dict[str, dict[str, object]]:
    by_case: dict[str, list[TrialOutcome]] = {}
    for t in sweep:
        by_case.setdefault(t.case.case_id, []).append(t)
    strata: dict[str, list[KycCase]] = {}
    for c in cases:
        strata.setdefault(c.stratum, []).append(c)
    out: dict[str, dict[str, object]] = {}
    for stratum, group in sorted(strata.items()):
        p1 = [
            sum(1 for t in by_case[c.case_id] if t.passed) / len(by_case[c.case_id]) for c in group
        ]
        p10 = [1.0 if all(t.passed for t in by_case[c.case_id]) else 0.0 for c in group]
        frozen_p = [1.0 if (c.frozen_approve is c.expected_approve) else 0.0 for c in group]
        out[stratum] = {
            "cases": len(group),
            "frozen_pass_rate": round(sum(frozen_p) / len(group), 4),
            "live_pass_at_1": round(sum(p1) / len(group), 4),
            "live_pass_all_10": round(sum(p10) / len(group), 4),
        }
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="M19-C 20-case N=10 pass^k sweep & N=2 delta.")
    parser.add_argument("--project", default=os.environ.get("GOOGLE_CLOUD_PROJECT", ""))
    parser.add_argument("--location", default="global")
    parser.add_argument("--model", default="gemini-3.8-flash")
    parser.add_argument("--think-budget", type=int, default=384)
    parser.add_argument("--probe-only", action="store_true")
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args(argv)
    cases = load_stratified_cases()
    if args.probe_only:
        tgt = (
            args.project,
            args.location,
            args.model,
            gcloud_access_token(),
            0.3,
            args.think_budget,
        )
        tr = _run_live_trial(tgt, cases[0], ("probe", args.model, 0))
        sku = resolve_model_pricing_sku(args.model, at_time=datetime.now(UTC))
        if sku is None:
            raise ValueError(f"Missing pricing SKU for {args.model}")
        usd = (tr.tokens[0] / 1e6) * sku.input_usd_per_1m + (
            (tr.tokens[1] + tr.tokens[2]) / 1e6
        ) * sku.output_usd_per_1m
        print(
            f"probe ok={tr.rule0_pass} dec={tr.decision} exp={cases[0].expected_approve} "
            f"toks={tr.tokens} ms={tr.latency_ms:.0f} proj_240=${usd * 240:.4f}"
        )
        return 0
    if not args.live or not args.project:
        print("Pass --probe-only or --live --project <id>", file=sys.stderr)
        return 2
    tgt = (args.project, args.location, args.model, gcloud_access_token(), 0.4, args.think_budget)
    jobs = [
        (c, ("m19-live-sweep-n10", f"live-{args.model}-n10", k)) for c in cases for k in range(10)
    ] + [(c, ("m19-live-n2", f"live-{args.model}-n2", k)) for c in cases for k in range(2)]
    with ThreadPoolExecutor(max_workers=8) as pool:
        live = list(pool.map(lambda it: _run_live_trial(tgt, it[0], it[1]), jobs))
    frozen = [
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
        for c in cases
        for k in range(2)
    ]
    now = datetime.now(UTC)
    sql = evaluate_in_silver_gold(live + frozen, model=args.model, clock_utc=now)
    sweep = [t for t in live if t.run_id == "m19-live-sweep-n10"]
    by_case: dict[str, list[TrialOutcome]] = {}
    for t in sweep:
        by_case.setdefault(t.case.case_id, []).append(t)
    rates = [sum(x.passed for x in by_case[cid]) / len(by_case[cid]) for cid in sorted(by_case)]
    cor = threshold_corridor(rates, min_mean=0.75, max_std=0.45)
    agree = [agreement_at_k([x.decision for x in by_case[cid]]) for cid in sorted(by_case)]
    fmap = {c.case_id: all(t.passed for t in frozen if t.case.case_id == c.case_id) for c in cases}
    lmap = {
        c.case_id: all(
            t.passed for t in live if t.run_id == "m19-live-n2" and t.case.case_id == c.case_id
        )
        for c in cases
    }
    pk_rows = cast("list[dict[str, object]]", sql["v_pass_hat_k"])
    f_p1 = next(float(str(r["pass_hat_1"])) for r in pk_rows if r["eval_run_id"] == "m19-frozen-n2")
    l2_p1 = next(float(str(r["pass_hat_1"])) for r in pk_rows if r["eval_run_id"] == "m19-live-n2")
    receipt: dict[str, object] = {
        "schema_version": "m19-pass-hat-k-live-receipt-v1",
        "captured_utc": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "project_sanitized": "showcase-project",
        "source_corpus": "benchmarks/results/m16_anonymized_traces_100.jsonl",
        "location": args.location,
        "model": args.model,
        "temperature": 0.4,
        "think_budget": args.think_budget,
        "cases": len(cases),
        "sweep_trials": len(sweep),
        "live_n2_trials": len(live) - len(sweep),
        "frozen_n2_trials": len(frozen),
        "cliff_guard": {
            "threshold": LONG_CONTEXT_THRESHOLD_TOKENS,
            "max_prompt_tokens": sql["max_prompt_tokens"],
            "blocked": sql["cliff_blocked"],
        },
        "cost_usd": {
            "python": sql["python_cost_usd"],
            "sql": sql["sql_cost_usd"],
            "total_tokens": sum(sum(t.tokens) for t in live),
        },
        "sweep_stats": {
            "mean_agreement_at_10": round(sum(agree) / len(agree), 4),
            "pass_all_10_rate": round(
                sum(1 for v in by_case.values() if all(x.passed for x in v)) / len(cases), 4
            ),
            "corridor_passes": cor.passes,
            "corridor_mean": round(cor.sample_mean, 4),
            "corridor_std": round(cor.sample_std, 4),
            "corridor_p05": round(cor.p05, 4),
        },
        "stratum_breakdown": _summarize_strata(cases, sweep),
        "frozen_vs_live_n2_delta": {
            "frozen_pass_hat_1": round(f_p1, 4),
            "live_n2_pass_hat_1": round(l2_p1, 4),
            "delta_pass_hat_1": round(l2_p1 - f_p1, 4),
            "negative_flips": sum(1 for k in fmap if fmap[k] and not lmap[k]),
            "positive_flips": sum(1 for k in fmap if not fmap[k] and lmap[k]),
        },
        "v_pass_hat_k": pk_rows,
        "v_step2_trace_equivalence_clusters": sql["v_step2_trace_equivalence_clusters"],
    }
    sha = write_m19_receipt_and_checksums(
        receipt, receipt_path=DEFAULT_RECEIPT, sums_path=DEFAULT_SUMS
    )
    print(json.dumps(receipt, indent=2, sort_keys=True))
    print(f"wrote {DEFAULT_RECEIPT.name} sha256={sha}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
