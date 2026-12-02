#!/usr/bin/env python3
"""Deterministic writer and offline verifier for `benchmarks/results/m20_silver_gold_live_receipt.json` (`T-22`)."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline  # noqa: E402
from scripts.bq_dry_run import compute_sql_file_sha256  # noqa: E402

RECEIPT_PATH = REPO_ROOT / "benchmarks" / "results" / "m20_silver_gold_live_receipt.json"
SHA256SUMS_PATH = REPO_ROOT / "benchmarks" / "results" / "SHA256SUMS"
SQL_DIR = REPO_ROOT / "sql"

REQUIRED_LIVE_TVFS: tuple[str, ...] = (
    "events_open",
    "model_calls",
    "outcome_links",
    "outcomes_open",
    "spans",
    "tool_calls",
    "tool_calls_open",
    "trace_payloads",
    "traces",
    "traces_open",
)


def compute_offline_bootstrap_counts(project_id: str = "showcase-project") -> dict[str, int]:
    """Recompute deterministic Silver schema column and Gold bootstrap statement counts offline."""
    report, _ = validate_bootstrap_offline(
        mode="gold", project_id=project_id, dataset_id="agent_eval"
    )
    return {
        "silver_schema_columns_verified": report.schema_column_count,
        "statements_checkable": report.checked_count,
        "statements_skipped": report.skipped_count,
        "statements_total": report.statement_count,
    }


def current_git_commit_sha(repo_root: Path = REPO_ROOT) -> str:
    """Return short HEAD commit hash for receipt provenance."""
    git_bin = shutil.which("git")
    if git_bin is None:
        return "unknown"
    proc = subprocess.run(  # noqa: S603
        [git_bin, "rev-parse", "--short", "HEAD"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return "unknown"
    return proc.stdout.strip()


def _validate_bootstrap_section(
    payload: Mapping[str, object],
    project_id: str,
    *,
    require_current_counts: bool = False,
) -> list[str]:
    boot = payload.get("bootstrap_gold_mode")
    if not isinstance(boot, Mapping):
        return ["Missing bootstrap_gold_mode mapping."]
    errors: list[str] = []
    if boot.get("apply_passed") is not True or boot.get("dry_run_passed") is not True:
        errors.append("bootstrap_gold_mode.apply_passed and dry_run_passed must both be true.")
    current = compute_offline_bootstrap_counts(project_id=project_id)
    for key, expected_val in current.items():
        actual = boot.get(key)
        if not isinstance(actual, int) or isinstance(actual, bool) or actual <= 0:
            errors.append(f"bootstrap_gold_mode.{key}: expected positive int, got {actual!r}")
        elif require_current_counts and actual != expected_val:
            errors.append(f"bootstrap_gold_mode.{key}: expected {expected_val}, got {actual!r}")
        elif actual > expected_val:
            errors.append(
                f"bootstrap_gold_mode.{key}: recorded {actual} exceeds offline {expected_val}"
            )
    chk = boot.get("statements_checkable")
    skp = boot.get("statements_skipped")
    tot = boot.get("statements_total")
    if isinstance(chk, int) and isinstance(skp, int) and isinstance(tot, int) and chk + skp != tot:
        errors.append(f"bootstrap_gold_mode totals inconsistent: {chk} + {skp} != {tot}")
    return errors


def _validate_isolation_section(payload: Mapping[str, object]) -> list[str]:
    iso = payload.get("restricted_sa_two_hop_authorized_view_isolation")
    if not isinstance(iso, Mapping):
        return ["Missing restricted_sa_two_hop_authorized_view_isolation mapping."]
    errors: list[str] = []
    for http_key in (
        "direct_bronze_spans_http",
        "direct_gold_internal_http",
        "direct_silver_internal_http",
    ):
        if iso.get(http_key) != 403:
            errors.append(f"{http_key} must be 403, got {iso.get(http_key)!r}")
    if iso.get("wealth_tenant_rows_leaked") != 0:
        errors.append(
            f"wealth_tenant_rows_leaked must be 0, got {iso.get('wealth_tenant_rows_leaked')!r}"
        )
    if (
        iso.get("revoked_entitlement_summary_count") != 0
        or iso.get("revoked_entitlement_trace_eval_count") != 0
    ):
        errors.append("Revoked entitlement counts must both be 0.")
    return errors


def validate_live_receipt_payload(
    payload: Mapping[str, object],
    *,
    project_id: str = "showcase-project",
    require_current_counts: bool = False,
) -> list[str]:
    """Validate recomputable offline counts and structural live-capture invariants on a receipt."""
    errors = _validate_bootstrap_section(
        payload, project_id, require_current_counts=require_current_counts
    )
    errors.extend(_validate_isolation_section(payload))
    tvfs = payload.get("silver_tvf_uncached_live")
    if not isinstance(tvfs, Mapping):
        errors.append("Missing silver_tvf_uncached_live mapping.")
    else:
        missing = [name for name in REQUIRED_LIVE_TVFS if name not in tvfs]
        if missing:
            errors.append(f"Missing live TVF entries: {missing}")
    jcs = payload.get("v8_js_jcs_live_checks")
    jcs_keys = (
        "float_and_neg_zero_parity",
        "over_65532_bytes_fails_null",
        "tool_args_canonical_parity",
    )
    if not isinstance(jcs, Mapping) or not all(jcs.get(k) is True for k in jcs_keys):
        errors.append("v8_js_jcs_live_checks must record all three live parity flags as true.")
    recorded_hashes = payload.get("sql_file_sha256")
    if recorded_hashes is not None:
        if not isinstance(recorded_hashes, Mapping):
            errors.append("sql_file_sha256 must be a mapping of relative SQL paths to SHA-256 hex.")
        else:
            current_hashes = compute_sql_file_sha256(sorted(SQL_DIR.rglob("*.sql")))
            if dict(recorded_hashes) != current_hashes:
                missing_f = sorted(set(current_hashes) - set(recorded_hashes))
                extra_f = sorted(set(recorded_hashes) - set(current_hashes))
                changed_f = sorted(
                    k
                    for k in set(current_hashes) & set(recorded_hashes)
                    if recorded_hashes[k] != current_hashes[k]
                )
                errors.append(
                    "sql_file_sha256 drifted from current sql/**/*.sql "
                    f"(missing={missing_f}, extra={extra_f}, changed={changed_f})"
                )
    elif require_current_counts:
        errors.append("Missing sql_file_sha256 freshness manifest in receipt.")
    return errors


def build_receipt_payload(
    *,
    live_capture: Mapping[str, object],
    project_id: str = "showcase-project",
    commit_sha: str | None = None,
) -> dict[str, object]:
    """Merge live BigQuery measurements with offline-recomputed bootstrap counts, SQL hashes, and git SHA."""
    out = dict(live_capture)
    raw_boot = out.get("bootstrap_gold_mode")
    boot = dict(raw_boot) if isinstance(raw_boot, Mapping) else {}
    boot.update(compute_offline_bootstrap_counts(project_id=project_id))
    out["bootstrap_gold_mode"] = boot
    out["sql_file_sha256"] = compute_sql_file_sha256(sorted(SQL_DIR.rglob("*.sql")))
    out["git_commit_sha"] = commit_sha or current_git_commit_sha()
    return out


def write_receipt_and_checksums(
    payload: Mapping[str, object],
    *,
    receipt_path: Path = RECEIPT_PATH,
    sha256sums_path: Path = SHA256SUMS_PATH,
) -> str:
    """Write canonical JSON receipt and refresh its entry in `SHA256SUMS`, returning SHA-256 hex."""
    errors = validate_live_receipt_payload(payload, require_current_counts=True)
    if errors:
        raise ValueError("Refusing to write invalid receipt: " + "; ".join(errors))
    rendered = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    receipt_path.write_text(rendered, encoding="utf-8")
    digest = hashlib.sha256(rendered.encode("utf-8")).hexdigest()
    if sha256sums_path.is_file():
        lines = sha256sums_path.read_text(encoding="utf-8").splitlines()
        target_name = receipt_path.name
        updated = False
        new_lines: list[str] = []
        for line in lines:
            parts = line.split()
            if len(parts) == 2 and parts[1] == target_name:
                new_lines.append(f"{digest}  {target_name}")
                updated = True
            else:
                new_lines.append(line)
        if not updated:
            new_lines.append(f"{digest}  {target_name}")
        sha256sums_path.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
    return digest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, default=RECEIPT_PATH)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--verify", action="store_true", help="Verify existing receipt offline.")
    mode.add_argument("--live-input", type=Path, default=None)
    parser.add_argument("--commit-sha", type=str, default=None)
    args = parser.parse_args(argv)

    if args.live_input is not None:
        live_raw = json.loads(args.live_input.read_text(encoding="utf-8"))
        merged = build_receipt_payload(live_capture=live_raw, commit_sha=args.commit_sha)
        digest = write_receipt_and_checksums(merged, receipt_path=args.receipt)
        print(json.dumps({"status": "WRITTEN", "path": str(args.receipt), "sha256": digest}))
        return 0

    payload = json.loads(args.receipt.read_text(encoding="utf-8"))
    errors = validate_live_receipt_payload(payload)
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    current_counts = compute_offline_bootstrap_counts()
    raw_boot = payload.get("bootstrap_gold_mode")
    recorded_tot = raw_boot.get("statements_total") if isinstance(raw_boot, Mapping) else None
    summary: dict[str, object] = {
        "status": "PASS",
        "counts": current_counts,
        "live_receipt_counts": raw_boot,
    }
    if isinstance(recorded_tot, int) and recorded_tot < current_counts["statements_total"]:
        summary["pending_live_reprobe_statements"] = (
            current_counts["statements_total"] - recorded_tot
        )
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
