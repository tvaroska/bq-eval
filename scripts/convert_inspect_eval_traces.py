"""Convert Inspect AI `.eval` manifests + pre/post state snapshots into blind `bq-eval` calibration JSONL.

Supports two stdlib-only steps so it runs cleanly in both `bq-eval/.venv` and Inspect AI environments:
- `convert`: Reads a `replay-manifest.json`, extracts untruncated prompt, chronological tool evidence,
  pre/post database state diff, and final response per trial (strictly blind to model/arm/grader verdicts),
  assigns observable telemetry strata (`ERROR_OR_SLA_TAIL` vs. `HEALTHY_POPULATION`), and hash-samples `N`
  cases across strata and scenarios.
- `score`: Calls Vertex AI Gemini (`temperature=0.0`, `seed=42`, XML-escaped `<untrusted_text>`) using
  a canonical 4-point ordinal rubric from `sql/gold/shared/rubrics.csv` and appends judge verdicts so the
  output feeds directly into `scripts/blind_sme_kit.py export`.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import zipfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from itertools import zip_longest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RUBRICS_CSV = REPO_ROOT / "sql" / "gold" / "shared" / "rubrics.csv"
_IGNORED_DIFF_FIELDS = frozenset({"updated_at"})
_TOOL_ERR_RE = re.compile(
    r'(?:"status"\s*:\s*(?:4\d\d|5\d\d)|HTTP\s+(?:4\d\d|5\d\d)|"error"\s*:\s*"[^"]+|Traceback \(most recent)',
    re.IGNORECASE,
)
_PK_CANDIDATES: tuple[str, ...] = (
    "id",
    "policy_id",
    "claim_id",
    "escalation_id",
    "endorsement_id",
    "quote_id",
    "request_id",
    "lead_id",
    "campaign_id",
    "enrollment_id",
    "message_id",
    "document_id",
    "doc_id",
    "envelope_id",
    "commission_id",
    "adjuster_id",
    "asset_id",
    "webhook_id",
    "delivery_id",
    "call_id",
    "client_id",
    "event_id",
    "carrier_code",
)
_LEAK_TOKEN_RE = re.compile(
    r"\b(?:gemini-4-hydrogen|gemini-3\.8-flash|claude-sonnet|deepseek-v4|domain_skill|grader_passed|eo_compliant)\b",
    re.IGNORECASE,
)


def _xml_escape(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _compact_str(val: object, max_chars: int = 320) -> str:
    raw = val if isinstance(val, str) else json.dumps(val, ensure_ascii=False, sort_keys=True)
    cleaned = " ".join(raw.split())
    if len(cleaned) <= max_chars:
        return cleaned
    return cleaned[: max_chars - 3] + "..."


def _normalize_service_tables(svc_blob: object) -> dict[str, list[dict[str, Any]]]:
    if not isinstance(svc_blob, Mapping):
        return {}
    tables = svc_blob.get("tables") if isinstance(svc_blob.get("tables"), Mapping) else svc_blob
    out: dict[str, list[dict[str, Any]]] = {}
    if not isinstance(tables, Mapping):
        return out
    for tname, rows in tables.items():
        if isinstance(rows, list):
            out[str(tname)] = [r for r in rows if isinstance(r, dict)]
    return out


def _row_key(row: Mapping[str, Any], idx: int) -> str:
    for col in _PK_CANDIDATES:
        val = row.get(col)
        if val is not None and str(val).strip():
            return f"{col}={val}"
    return f"row#{idx}:{hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()[:10]}"


def _diff_table_rows(
    svc: str,
    tbl: str,
    before_rows: Sequence[Mapping[str, Any]],
    after_rows: Sequence[Mapping[str, Any]],
) -> list[str]:
    b_map = {_row_key(r, i): r for i, r in enumerate(before_rows)}
    a_map = {_row_key(r, i): r for i, r in enumerate(after_rows)}
    lines: list[str] = []
    for key, a_row in a_map.items():
        b_row = b_map.get(key)
        if b_row is None:
            lines.append(f"+ INSERT {svc}.{tbl} [{key}]: {_compact_str(a_row, 500)}")
            continue
        changed = {
            k: {"before": b_row.get(k), "after": a_row.get(k)}
            for k in sorted(set(b_row) | set(a_row))
            if k not in _IGNORED_DIFF_FIELDS and b_row.get(k) != a_row.get(k)
        }
        if changed:
            lines.append(f"~ UPDATE {svc}.{tbl} [{key}]: {_compact_str(changed, 500)}")
    for key, b_row in b_map.items():
        if key not in a_map:
            lines.append(f"- DELETE {svc}.{tbl} [{key}]: {_compact_str(b_row, 320)}")
    return lines


def summarize_snapshot_diff(
    before: Mapping[str, Any] | None,
    after: Mapping[str, Any] | None,
    *,
    max_lines: int = 80,
) -> str:
    """Summarize pre/post database state mutations factually with zero grader annotations."""
    if not before or not after:
        return "DATABASE STATE DIFF: unavailable (no before/after snapshots)."
    lines: list[str] = []
    for svc in sorted(set(before.keys()) | set(after.keys())):
        b_tables = _normalize_service_tables(before.get(svc))
        a_tables = _normalize_service_tables(after.get(svc))
        for tbl in sorted(set(b_tables.keys()) | set(a_tables.keys())):
            lines.extend(_diff_table_rows(svc, tbl, b_tables.get(tbl, []), a_tables.get(tbl, [])))
    if not lines:
        return "DATABASE STATE DIFF: No database records were inserted, updated, or deleted."
    header = f"DATABASE STATE DIFF ({len(lines)} row mutations across services):"
    if len(lines) > max_lines:
        kept = lines[:max_lines]
        kept.append(f"... ({len(lines) - max_lines} additional mutations omitted for brevity)")
        return header + "\n" + "\n".join(kept)
    return header + "\n" + "\n".join(lines)


def _extract_text_content(content: object) -> str:
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, Mapping):
                txt = item.get("text") or item.get("content")
                if isinstance(txt, str):
                    parts.append(txt)
            else:
                txt = getattr(item, "text", None) or getattr(item, "content", None)
                if isinstance(txt, str):
                    parts.append(txt)
        return "\n".join(p.strip() for p in parts if p and p.strip())
    return str(content or "").strip()


def _normalize_message_dict(msg: object) -> dict[str, Any]:
    if isinstance(msg, Mapping):
        return dict(msg)
    tcs_raw = getattr(msg, "tool_calls", None) or []
    tcs = []
    for tc in tcs_raw:
        if isinstance(tc, Mapping):
            tcs.append(dict(tc))
        else:
            tcs.append(
                {
                    "id": getattr(tc, "id", ""),
                    "function": getattr(tc, "function", ""),
                    "arguments": getattr(tc, "arguments", {}),
                }
            )
    return {
        "role": str(getattr(msg, "role", "")),
        "content": getattr(msg, "content", ""),
        "function": getattr(msg, "function", None),
        "tool_call_id": getattr(msg, "tool_call_id", None),
        "tool_calls": tcs,
    }


def read_eval_sample_blind(eval_path: Path, sample_id: str, epoch: int) -> dict[str, Any]:
    """Read ONLY prompt, messages, and final completion from `.eval` (never model/scores)."""
    member = f"samples/{sample_id}_epoch_{epoch}.json"
    try:
        with zipfile.ZipFile(eval_path) as zf:
            raw = json.loads(zf.read(member).decode("utf-8"))
        inp = raw.get("input")
        prompt = (
            inp.strip()
            if isinstance(inp, str)
            else "\n".join(
                _extract_text_content(m.get("content", "")) for m in inp if isinstance(m, Mapping)
            ).strip()
            if isinstance(inp, list)
            else ""
        )
        out_obj = raw.get("output") or {}
        completion = str(out_obj.get("completion") or "").strip()
        messages = [_normalize_message_dict(m) for m in (raw.get("messages") or [])]
        return {"prompt": prompt, "completion": completion, "messages": messages}
    except NotImplementedError:
        from inspect_ai.log import read_eval_log_sample  # type: ignore[import-not-found]

        sample = read_eval_log_sample(
            str(eval_path),
            id=sample_id,
            epoch=epoch,
            exclude_fields={"scores", "events", "attachments", "store"},
        )
        prompt = (
            sample.input.strip()
            if isinstance(sample.input, str)
            else "\n".join(_extract_text_content(m) for m in sample.input).strip()
            if isinstance(sample.input, list)
            else ""
        )
        completion = str(getattr(sample.output, "completion", "") or "").strip()
        messages = [_normalize_message_dict(m) for m in (getattr(sample, "messages", None) or [])]
        return {"prompt": prompt, "completion": completion, "messages": messages}


def summarize_tool_trajectory(
    messages: Sequence[Mapping[str, Any]],
    *,
    max_chars: int = 24_000,
) -> tuple[str, int, int]:
    """Render chronological tool calls + observations and return `(text, tool_calls, tool_errors)`."""
    lines: list[str] = []
    tool_calls = 0
    tool_errors = 0
    for msg in messages:
        role = str(msg.get("role", ""))
        if role == "assistant":
            for tc in msg.get("tool_calls") or []:
                tool_calls += 1
                fn = str(tc.get("function") or "tool")
                args = _compact_str(tc.get("arguments") or {}, 420)
                lines.append(f"CALL #{tool_calls} {fn}({args})")
        elif role == "tool":
            fn = str(msg.get("function") or "tool_result")
            body = _extract_text_content(msg.get("content", ""))
            if _TOOL_ERR_RE.search(body):
                tool_errors += 1
            res_cap = 220 if fn.startswith("browser_") else 1_200
            lines.append(f"  RESULT [{fn}]: {_compact_str(body, res_cap)}")
    if not lines:
        return "TOOL CALLS & OBSERVATIONS: none recorded.", 0, 0
    header = f"TOOL CALLS & OBSERVATIONS ({tool_calls} calls, {tool_errors} error responses):"
    acc = [header]
    total_len = len(header)
    omitted = 0
    for idx, ln in enumerate(lines):
        if total_len + len(ln) + 1 > max_chars:
            omitted = len(lines) - idx
            break
        acc.append(ln)
        total_len += len(ln) + 1
    if omitted:
        acc.append(f"... ({omitted} additional tool lines trimmed to keep rater context bounded)")
    return "\n".join(acc), tool_calls, tool_errors


def _format_workflow_obligations(ob: Mapping[str, Any] | None) -> str:
    if not ob:
        return ""
    lines = [f"WORKFLOW POLICY & OBLIGATIONS ({ob.get('title', 'Workflow')}):"]
    if ob.get("scope_label"):
        lines.append(f"- In-Scope Entities: {ob['scope_label']}")
    facts = ob.get("planted_facts") or []
    if facts:
        lines.append("- Known Agency Record Facts:")
        lines.extend(f"  * {f}" for f in facts)
    expected = ob.get("expected_db_state") or []
    if expected:
        lines.append("- Required Cross-System Outcomes:")
        lines.extend(f"  * {e}" for e in expected)
    if ob.get("eo_triggers"):
        lines.append(f"- Applicable E&O Triggers: {ob['eo_triggers']}")
    return "\n".join(lines)


@dataclass(frozen=True)
class BlindConvertConfig:
    """Typed parameters for converting a replay manifest into blind calibration JSONL."""

    manifest_path: Path
    source_root: Path
    out_jsonl: Path
    sealed_provenance_out: Path
    app_id: str = "evergreen-insurance-agency"
    rubric_id: str = "groundedness_4pt_v1"
    seed_filter: str = "realistic"
    max_cases: int = 100
    sample_salt: str = "m19-evergreen-v091"
    workflow_obligations_json: Path | None = None


@dataclass(frozen=True)
class VertexScoreConfig:
    """Typed parameters for Vertex AI Gemini autorater scoring over blind JSONL."""

    in_jsonl: Path
    out_jsonl: Path
    project_id: str
    location: str = "global"
    model_endpoint: str = "gemini-3.8-flash"
    rubric_id: str = "groundedness_4pt_v1"
    policy_handbook: Path | None = None
    seed: int = 42
    max_workers: int = 6


@dataclass(frozen=True)
class _VertexPromptSpec:
    rubric_prompt: str
    passing_score: int
    token: str


def _build_blind_record_for_trial(
    trial: Mapping[str, Any],
    cfg: BlindConvertConfig,
    obligations_by_scenario: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    source_root = cfg.source_root
    app_id = cfg.app_id
    rubric_id = cfg.rubric_id
    sample_salt = cfg.sample_salt
    eval_rel = str(trial["eval_log"])
    sample_id = str(trial["sample_id"])
    epoch = int(trial["epoch"])
    scenario_id = str(trial.get("scenario_id") or sample_id.split("-", 1)[0])
    trial_key = f"{eval_rel}|{sample_id}|e{epoch}"
    trace_id = "tr-eg-" + hashlib.sha256(f"{sample_salt}:tid:{trial_key}".encode()).hexdigest()[:16]
    outcome_id = (
        "out-eg-" + hashlib.sha256(f"{sample_salt}:oid:{trial_key}".encode()).hexdigest()[:16]
    )
    sample_data = read_eval_sample_blind(source_root / eval_rel, sample_id, epoch)
    prompt, completion = sample_data["prompt"], sample_data["completion"]
    tool_text, tool_calls, tool_errors = summarize_tool_trajectory(sample_data["messages"])
    if not (prompt and completion and tool_calls > 0):
        return None
    art_rel = str(trial.get("artifacts_dir") or "")
    before_doc = after_doc = None
    if art_rel:
        b_path = source_root / art_rel / "snapshot-before.json"
        a_path = source_root / art_rel / "snapshot-after.json"
        if b_path.is_file() and a_path.is_file():
            before_doc = json.loads(b_path.read_text(encoding="utf-8"))
            after_doc = json.loads(a_path.read_text(encoding="utf-8"))
    ob_block = _format_workflow_obligations(
        obligations_by_scenario.get(scenario_id) if obligations_by_scenario else None
    )
    sections = [
        s for s in (ob_block, summarize_snapshot_diff(before_doc, after_doc), tool_text) if s
    ]
    retrieved_context = "\n\n".join(sections)
    stratum = "ERROR_OR_SLA_TAIL" if (tool_errors > 0 or tool_calls > 25) else "HEALTHY_POPULATION"
    for field_name, txt in (
        ("user_prompt", prompt),
        ("retrieved_context", retrieved_context),
        ("final_response", completion),
    ):
        leak = _LEAK_TOKEN_RE.search(txt)
        if leak:
            raise ValueError(
                f"Blinding leak {leak.group(0)!r} found in {field_name} for {trace_id}"
            )
    record = {
        "trace_id": trace_id,
        "outcome_id": outcome_id,
        "apphub_application_id": app_id,
        "rubric_id": rubric_id,
        "rule0_pass": True,
        "sampling_stratum": stratum,
        "user_prompt": prompt,
        "retrieved_context": retrieved_context,
        "final_response": completion,
        "_bucket": (stratum, scenario_id),
        "_hash": hashlib.sha256(f"{sample_salt}:sel:{trial_key}".encode()).hexdigest(),
    }
    prov = {
        "scenario_id": scenario_id,
        "sample_id": sample_id,
        "epoch": epoch,
        "model": str(trial.get("model") or ""),
        "learning_mechanism": str(trial.get("learning_mechanism") or ""),
        "sampling_stratum": stratum,
        "tool_calls": tool_calls,
        "tool_errors": tool_errors,
        "evergreen_grader_passed": bool(trial.get("passed")),
        "evergreen_grader_score": float(trial.get("score", 0.0)),
        "evergreen_eo_compliant": bool(trial.get("eo_compliant", True)),
    }
    return record, prov


def convert_manifest_to_blind_candidates(cfg: BlindConvertConfig) -> dict[str, Any]:
    """Extract and unbiasedly hash-sample `cfg.max_cases` blind trajectories across strata and workflows."""
    if cfg.sealed_provenance_out.resolve().parent == cfg.out_jsonl.resolve().parent:
        raise ValueError("sealed_provenance_out must sit outside out_jsonl's directory.")
    manifest = json.loads(cfg.manifest_path.read_text(encoding="utf-8"))
    obligations_by_scenario: dict[str, dict[str, Any]] | None = (
        json.loads(cfg.workflow_obligations_json.read_text(encoding="utf-8"))
        if cfg.workflow_obligations_json is not None
        else None
    )
    trials = [
        t
        for t in manifest.get("trials", [])
        if not cfg.seed_filter or str(t.get("seed", "")).lower() == cfg.seed_filter.lower()
    ]
    if len(trials) < cfg.max_cases:
        raise ValueError(f"Found only {len(trials)} matching trials; need >= {cfg.max_cases}.")

    records: list[dict[str, Any]] = []
    provenance: dict[str, dict[str, Any]] = {}
    for trial in trials:
        built = _build_blind_record_for_trial(trial, cfg, obligations_by_scenario)
        if built is not None:
            rec, prov = built
            records.append(rec)
            provenance[str(rec["trace_id"])] = prov

    if len(records) < cfg.max_cases:
        raise ValueError(
            f"Only {len(records)} rule0-passing trials available; need >= {cfg.max_cases}."
        )

    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for rec in records:
        grouped.setdefault(rec["_bucket"], []).append(rec)
    buckets = [
        sorted(grouped[k], key=lambda r: (str(r["_hash"]), str(r["trace_id"])))
        for k in sorted(grouped)
    ]
    selected = [r for grp in zip_longest(*buckets) for r in grp if r is not None][: cfg.max_cases]
    clean_out = [{k: v for k, v in r.items() if not k.startswith("_")} for r in selected]

    cfg.out_jsonl.parent.mkdir(parents=True, exist_ok=True)
    cfg.out_jsonl.write_text(
        "".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n" for r in clean_out),
        encoding="utf-8",
    )
    cfg.sealed_provenance_out.parent.mkdir(parents=True, exist_ok=True)
    selected_prov = {str(r["trace_id"]): provenance[str(r["trace_id"])] for r in clean_out}
    cfg.sealed_provenance_out.write_text(
        json.dumps(
            {
                "sample_salt": cfg.sample_salt,
                "rubric_id": cfg.rubric_id,
                "selected_count": len(clean_out),
                "population_rule0_count": len(records),
                "cases": selected_prov,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    os.chmod(cfg.sealed_provenance_out, 0o600)

    strata_counts: dict[str, int] = {}
    for r in clean_out:
        st = str(r["sampling_stratum"])
        strata_counts[st] = strata_counts.get(st, 0) + 1
    return {
        "selected_count": len(clean_out),
        "population_rule0_count": len(records),
        "strata_counts": strata_counts,
        "distinct_scenarios": len(
            {selected_prov[str(r["trace_id"])]["scenario_id"] for r in clean_out}
        ),
        "out_jsonl": str(cfg.out_jsonl),
        "sealed_provenance_out": str(cfg.sealed_provenance_out),
    }


def load_rubric_prompt(rubric_id: str, rubrics_csv: Path = DEFAULT_RUBRICS_CSV) -> tuple[str, int]:
    """Load canonical rubric prompt text and passing score directly from `step2_rubrics.csv`."""
    with rubrics_csv.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            if row.get("rubric_id") == rubric_id:
                return str(row["rubric_prompt"]), int(row["passing_score"])
    raise ValueError(f"Unknown rubric_id {rubric_id!r} in {rubrics_csv}")


def build_judge_prompt_text(rubric_prompt: str, row: Mapping[str, Any]) -> str:
    """Wrap untrusted prompt, context, and final response in XML-escaped `<untrusted_text>` tags."""
    return (
        f"{rubric_prompt}\n\n"
        f"User Prompt:\n<untrusted_text>\n{_xml_escape(str(row['user_prompt']))}\n</untrusted_text>\n\n"
        f"Retrieved Context:\n<untrusted_text>\n{_xml_escape(str(row['retrieved_context']))}\n</untrusted_text>\n\n"
        f"Agent Final Response:\n<untrusted_text>\n{_xml_escape(str(row['final_response']))}\n</untrusted_text>"
    )


def _gcloud_access_token() -> str:
    gcloud_bin = shutil.which("gcloud")
    if gcloud_bin is None:
        raise OSError("`gcloud` CLI not found on PATH.")
    proc = subprocess.run(  # noqa: S603
        [gcloud_bin, "auth", "print-access-token"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        raise OSError(f"Failed to obtain gcloud access token: {proc.stderr.strip()}")
    return proc.stdout.strip()


def _score_single_vertex(
    row: Mapping[str, Any],
    cfg: VertexScoreConfig,
    spec: _VertexPromptSpec,
) -> dict[str, Any]:
    prompt_text = build_judge_prompt_text(spec.rubric_prompt, row)
    prompt_sha = hashlib.sha256(spec.rubric_prompt.encode("utf-8")).hexdigest()
    host = (
        "aiplatform.googleapis.com"
        if cfg.location == "global"
        else f"{cfg.location}-aiplatform.googleapis.com"
    )
    url = (
        f"https://{host}/v1/projects/{cfg.project_id}/locations/{cfg.location}"
        f"/publishers/google/models/{cfg.model_endpoint}:generateContent"
    )
    payload = {
        "contents": [{"role": "user", "parts": [{"text": prompt_text}]}],
        "generationConfig": {
            "temperature": 0.0,
            "seed": cfg.seed,
            "maxOutputTokens": 2048,
            "thinkingConfig": {"thinkingLevel": "LOW"},
            "responseMimeType": "application/json",
            "responseSchema": {
                "type": "OBJECT",
                "properties": {
                    "reasoning_trace": {"type": "STRING"},
                    "ordinal_score": {"type": "INTEGER"},
                },
                "required": ["reasoning_trace", "ordinal_score"],
            },
        },
    }
    raw_body = json.dumps(payload).encode("utf-8")
    resp: dict[str, Any] = {}
    last_err = ""
    for attempt in range(4):
        req = urllib.request.Request(
            url,
            data=raw_body,
            method="POST",
            headers={
                "Authorization": f"Bearer {spec.token}",
                "Content-Type": "application/json",
                "x-goog-user-project": cfg.project_id,
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=120.0) as fh:  # noqa: S310
                resp = json.loads(fh.read().decode("utf-8"))
            last_err = ""
            break
        except (OSError, urllib.error.URLError, ValueError) as exc:
            last_err = str(exc)
            time.sleep(2.0 * (attempt + 1))

    out = dict(row)
    out["rubric_id"] = cfg.rubric_id
    out["judge_model"] = cfg.model_endpoint
    out["judge_prompt_sha256"] = prompt_sha
    if last_err:
        out["judge_status"] = "JUDGE_ERROR"
        out["reasoning_trace"] = last_err
        out["judge_ordinal_score"] = None
        return out

    usage = resp.get("usageMetadata") or {}
    out["judge_model_snapshot_id"] = str(resp.get("modelVersion") or cfg.model_endpoint)
    out["judge_input_tokens"] = int(usage.get("promptTokenCount") or 0)
    out["judge_output_tokens"] = int(usage.get("candidatesTokenCount") or 0)
    out["judge_thinking_tokens"] = int(usage.get("thoughtsTokenCount") or 0)

    cands = resp.get("candidates") or []
    parts = ((cands[0].get("content") or {}).get("parts") or []) if cands else []
    text = "".join(str(p.get("text", "")) for p in parts if not p.get("thought")).strip()
    try:
        parsed = json.loads(text)
        score = int(parsed["ordinal_score"])
        reasoning = str(parsed.get("reasoning_trace") or "").strip()
        if not (1 <= score <= 4):
            raise ValueError(f"Out-of-range ordinal_score: {score}")
        out["judge_status"] = "SCORED"
        out["judge_ordinal_score"] = score
        out["judge_binary_pass"] = score >= spec.passing_score
        out["reasoning_trace"] = reasoning
    except (ValueError, KeyError, TypeError) as exc:
        out["judge_status"] = "JUDGE_ERROR"
        out["judge_ordinal_score"] = None
        out["reasoning_trace"] = f"Parse error: {exc} | raw={text[:240]}"
    return out


def score_candidates_with_vertex(cfg: VertexScoreConfig) -> dict[str, Any]:
    """Run deterministic Vertex AI Gemini autorater over candidate JSONL and persist verdicts."""
    rubric_prompt, passing_score = load_rubric_prompt(cfg.rubric_id)
    if cfg.policy_handbook is not None:
        handbook_text = cfg.policy_handbook.read_text(encoding="utf-8").strip()
        if handbook_text:
            rubric_prompt = f"{rubric_prompt}\n\n{handbook_text}"
    rows = [
        json.loads(line)
        for line in cfg.in_jsonl.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    spec = _VertexPromptSpec(
        rubric_prompt=rubric_prompt,
        passing_score=passing_score,
        token=_gcloud_access_token(),
    )
    scored: list[dict[str, Any]] = [{} for _ in rows]
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, cfg.max_workers)) as pool:
        futs = {
            pool.submit(_score_single_vertex, row, cfg, spec): idx for idx, row in enumerate(rows)
        }
        for fut in concurrent.futures.as_completed(futs):
            scored[futs[fut]] = fut.result()

    cfg.out_jsonl.parent.mkdir(parents=True, exist_ok=True)
    cfg.out_jsonl.write_text(
        "".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n" for r in scored),
        encoding="utf-8",
    )
    os.chmod(cfg.out_jsonl, 0o600)
    dist: dict[str, int] = {}
    in_tok = out_tok = think_tok = err_cnt = 0
    for r in scored:
        if r.get("judge_status") != "SCORED":
            err_cnt += 1
        else:
            sc_k = str(r["judge_ordinal_score"])
            dist[sc_k] = dist.get(sc_k, 0) + 1
        in_tok += int(r.get("judge_input_tokens") or 0)
        out_tok += int(r.get("judge_output_tokens") or 0)
        think_tok += int(r.get("judge_thinking_tokens") or 0)
    return {
        "total_cases": len(scored),
        "scored_cases": len(scored) - err_cnt,
        "error_cases": err_cnt,
        "score_distribution": dict(sorted(dist.items())),
        "total_input_tokens": in_tok,
        "total_output_tokens": out_tok,
        "total_thinking_tokens": think_tok,
        "model_endpoint": cfg.model_endpoint,
        "rubric_id": cfg.rubric_id,
        "out_jsonl": str(cfg.out_jsonl),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Convert Inspect .eval traces for blind SME kits.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    conv = sub.add_parser(
        "convert", help="Convert replay-manifest.json + .eval logs into blind JSONL."
    )
    conv.add_argument("--manifest", type=Path, required=True)
    conv.add_argument("--source-root", type=Path, required=True)
    conv.add_argument("--out-jsonl", type=Path, required=True)
    conv.add_argument("--sealed-provenance-out", type=Path, required=True)
    conv.add_argument("--app-id", default="evergreen-insurance-agency")
    conv.add_argument("--rubric-id", default="groundedness_4pt_v1")
    conv.add_argument("--seed-filter", default="realistic")
    conv.add_argument("--max-cases", type=int, default=100)
    conv.add_argument("--sample-salt", default="m19-evergreen-v091")
    conv.add_argument("--workflow-obligations-json", type=Path, default=None)

    sc = sub.add_parser("score", help="Score blind JSONL cases with Vertex AI Gemini autorater.")
    sc.add_argument("--in-jsonl", type=Path, required=True)
    sc.add_argument("--out-jsonl", type=Path, required=True)
    sc.add_argument("--project-id", required=True)
    sc.add_argument("--location", default="global")
    sc.add_argument("--model-endpoint", default="gemini-3.8-flash")
    sc.add_argument("--rubric-id", default="groundedness_4pt_v1")
    sc.add_argument("--policy-handbook", type=Path, default=None)
    sc.add_argument("--seed", type=int, default=42)
    sc.add_argument("--max-workers", type=int, default=6)

    args = parser.parse_args(argv)
    try:
        if args.cmd == "convert":
            res = convert_manifest_to_blind_candidates(
                BlindConvertConfig(
                    manifest_path=args.manifest,
                    source_root=args.source_root,
                    out_jsonl=args.out_jsonl,
                    sealed_provenance_out=args.sealed_provenance_out,
                    app_id=args.app_id,
                    rubric_id=args.rubric_id,
                    seed_filter=args.seed_filter,
                    max_cases=args.max_cases,
                    sample_salt=args.sample_salt,
                    workflow_obligations_json=args.workflow_obligations_json,
                )
            )
        else:
            res = score_candidates_with_vertex(
                VertexScoreConfig(
                    in_jsonl=args.in_jsonl,
                    out_jsonl=args.out_jsonl,
                    project_id=args.project_id,
                    location=args.location,
                    model_endpoint=args.model_endpoint,
                    rubric_id=args.rubric_id,
                    policy_handbook=args.policy_handbook,
                    seed=args.seed,
                    max_workers=args.max_workers,
                )
            )
    except (OSError, ValueError, KeyError) as exc:
        print(f"convert_inspect_eval_traces: error: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
