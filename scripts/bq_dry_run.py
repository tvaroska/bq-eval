"""Opt-in live BigQuery dry-run validator and offline statement manifest generator.

Substitutes `agent_eval.`, `agent_eval_seed.`, `obs_traces.`, and `obs_logs.` dataset
prefixes in memory with `--project-id` so repository SQL files remain 100% project-agnostic
while verifying every statement against BigQuery's real SQL parser and schema binder.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from bq_eval.core.contract.sql_manifest import manifest_hub_dry_run_paths
from bq_eval.core.engine.sql_eval import (
    build_ai_evaluate_agent_sql,
    build_ai_generate_table_judge_sql,
)
from bq_eval.deploy.contract.bootstrap import DeploySettings
from bq_eval.deploy.engine.bootstrap import (
    SKIP_DRY_RUN_PREFIXES as SKIP_DRY_RUN_PREFIXES,
)
from bq_eval.deploy.engine.bootstrap import (
    should_skip_dry_run_statement,
    split_sql_statements_stdlib,
    substitute_sql_parameters,
)
from bq_eval.deploy.engine.bootstrap import (
    strip_leading_sql_comments as strip_leading_sql_comments,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = REPO_ROOT / "sql"

_HUB_DRY_RUN_FILES: frozenset[str] = manifest_hub_dry_run_paths()

DATASET_PREFIXES: tuple[str, ...] = (
    "agent_eval",
    "agent_eval_seed",
    "obs_traces",
    "obs_logs",
)


def collect_sql_and_template_files(sql_dir: Path = SQL_DIR) -> list[Path]:
    """Return sorted `.sql` and `.tpl` files under `sql_dir` covered by receipt digests."""
    return sorted([*sql_dir.rglob("*.sql"), *sql_dir.rglob("*.tpl")])


def compute_sql_file_sha256(
    sql_files: Sequence[Path], *, sql_dir: Path = SQL_DIR
) -> dict[str, str]:
    """Return sorted `{relative_sql_path: sha256_hex}` digests binding receipts to current SQL and templates."""
    return {
        sql_file.relative_to(sql_dir).as_posix(): hashlib.sha256(sql_file.read_bytes()).hexdigest()
        for sql_file in sorted(sql_files)
    }


def qualify_project_datasets(  # noqa: PLR0913
    sql: str,
    project_id: str,
    *,
    dataset_id: str = "agent_eval",
    location: str = "US",
    connection_id: str = "us.vertex_ai_connection",
    payload_bucket: str | None = None,
    payload_prefix: str = "bq-eval/",
) -> str:
    """Substitute bootstrap placeholders and prefix bare dataset refs via `substitute_sql_parameters`."""
    return substitute_sql_parameters(
        sql,
        project_id=project_id,
        dataset_id=dataset_id,
        location=location,
        connection_id=connection_id,
        payload_bucket=payload_bucket,
        payload_prefix=payload_prefix,
    )


def should_skip_dry_run(statement: str) -> bool:
    """Return True for empty/comment-only chunks and bootstrap DDL skipped in `--dry_run`."""
    return should_skip_dry_run_statement(statement)


def split_sql_statements(sql: str) -> list[str]:
    """Split a multi-statement BigQuery SQL script via `bootstrap.split_sql_statements_stdlib`."""
    return split_sql_statements_stdlib(sql)


def _generated_sql_cases(
    project_id: str,
    *,
    dataset_id: str = "agent_eval",
    silver_restricted_dataset: str = "silver_restricted",
    silver_ref_dataset: str = "silver_ref",
) -> list[tuple[str, str]]:
    return [
        (
            "build_ai_generate_table_judge_sql",
            build_ai_generate_table_judge_sql(
                project_id=project_id,
                dataset_id=dataset_id,
                silver_restricted_dataset=silver_restricted_dataset,
                silver_ref_dataset=silver_ref_dataset,
                canary_sample_pct=5,
            ),
        ),
        (
            "build_ai_evaluate_agent_sql",
            build_ai_evaluate_agent_sql(
                project_id=project_id,
                dataset_id=dataset_id,
                canary_sample_pct=10,
            ),
        ),
    ]


def collect_dry_run_manifest(
    project_id: str = "showcase-project",
    files: Sequence[str] | None = None,
    *,
    skip_generated: bool = False,
) -> dict[str, Any]:
    """Build a sanitized statement inventory (`checked` vs. `skipped`) across `sql/**/*.sql`."""
    sql_files = [SQL_DIR / name for name in files] if files else sorted(SQL_DIR.rglob("*.sql"))
    per_file: dict[str, dict[str, int]] = {}
    total_checked = 0
    total_skipped = 0

    for sql_file in sql_files:
        raw = sql_file.read_text(encoding="utf-8")
        qualified = qualify_project_datasets(raw, project_id)
        file_checked = 0
        file_skipped = 0
        for stmt in split_sql_statements(qualified):
            if should_skip_dry_run(stmt):
                file_skipped += 1
            else:
                file_checked += 1
        per_file[sql_file.relative_to(SQL_DIR).as_posix()] = {
            "checked": file_checked,
            "skipped": file_skipped,
            "total": file_checked + file_skipped,
        }
        total_checked += file_checked
        total_skipped += file_skipped

    generated_labels: list[str] = []
    if not skip_generated:
        for label, _ in _generated_sql_cases(project_id):
            generated_labels.append(label)
            total_checked += 1

    hash_targets = sql_files if files else collect_sql_and_template_files()
    return {
        "schema_version": "1.1",
        "mode": "offline_sqlglot_manifest",
        "live_bq_dry_run_executed": False,
        "project_id": project_id,
        "skip_prefixes": list(SKIP_DRY_RUN_PREFIXES),
        "checked": total_checked,
        "skipped": total_skipped,
        "generated_statements": generated_labels,
        "per_file": per_file,
        "sql_file_sha256": compute_sql_file_sha256(hash_targets),
    }


def dry_run_statement(
    bq_bin: str,
    project_id: str,
    statement: str,
    *,
    location: str = "US",
) -> tuple[bool, str]:
    """Run `bq query --dry_run --use_legacy_sql=false` on a single BigQuery SQL statement."""
    proc = subprocess.run(  # noqa: S603
        [
            bq_bin,
            "query",
            f"--project_id={project_id}",
            f"--location={location}",
            "--use_legacy_sql=false",
            "--dry_run",
        ],
        input=statement,
        text=True,
        capture_output=True,
        check=False,
    )
    output = (proc.stdout + "\n" + proc.stderr).strip()
    return proc.returncode == 0, output


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run live BigQuery --dry_run validation against sql/**/*.sql and generated SQL.",
    )
    parser.add_argument(
        "--project-id",
        default=None,
        help="Target GCP project ID for live dry-run (defaults to showcase-project in offline manifest mode).",
    )
    parser.add_argument(
        "--location",
        default="US",
        help="BigQuery location for live --dry_run queries (default: US).",
    )
    parser.add_argument(
        "--files",
        nargs="*",
        default=None,
        help="Optional subset of SQL basenames under sql/ to validate.",
    )
    parser.add_argument(
        "--skip-generated",
        action="store_true",
        help="Skip validating Python-generated AI.GENERATE_TABLE / AI.EVALUATE_AGENT queries.",
    )
    parser.add_argument(
        "--offline-manifest",
        type=Path,
        default=None,
        help="Write sanitized offline statement count manifest JSON without invoking `bq`.",
    )
    parser.add_argument(
        "--dataset-id",
        default="agent_eval",
        help="Regional Gold dataset ID for live --dry_run (default: agent_eval).",
    )
    parser.add_argument("--silver-internal-dataset", default="silver_internal")
    parser.add_argument("--silver-ref-dataset", default="silver_ref")
    parser.add_argument("--silver-open-dataset", default="silver_open")
    parser.add_argument("--silver-restricted-dataset", default="silver_restricted")
    parser.add_argument("--platform-traces-dataset-id", default="silver_internal")
    parser.add_argument("--platform-logs-dataset-id", default="silver_internal")
    parser.add_argument("--gold-internal-dataset", default="agent_eval_internal")
    parser.add_argument("--gold-handoff-dataset", default="agent_eval_handoff")
    parser.add_argument(
        "--hub-project-id",
        default=None,
        help="Optional standalone Gold Hub project ID for hub-side SQL files.",
    )
    parser.add_argument("--hub-dataset-id", default="agent_eval")
    parser.add_argument("--hub-handoff-dataset", default="agent_eval_handoff")
    parser.add_argument(
        "--receipt-out",
        type=Path,
        default=None,
        help="Optional path to write JSON dry-run receipt (sanitizing project_id to showcase-project).",
    )
    return parser


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _dry_run_single_file(  # noqa: PLR0913
    *,
    bq_bin: str,
    sql_file: Path,
    project_id: str,
    location: str,
    regional_settings: DeploySettings | None,
    hub_settings: DeploySettings | None,
) -> tuple[str, int, int, list[str]]:
    rel_path = sql_file.relative_to(SQL_DIR).as_posix()
    raw = sql_file.read_text(encoding="utf-8")
    if hub_settings is not None and rel_path in _HUB_DRY_RUN_FILES:
        target_project = hub_settings.project_id
        qualified = substitute_sql_parameters(raw, settings=hub_settings)
    elif regional_settings is not None:
        target_project = regional_settings.project_id
        qualified = substitute_sql_parameters(raw, settings=regional_settings)
    else:
        target_project = project_id
        qualified = qualify_project_datasets(raw, project_id, location=location)
    file_checked = 0
    file_skipped = 0
    file_failures: list[str] = []
    for idx, stmt in enumerate(split_sql_statements(qualified), start=1):
        if should_skip_dry_run(stmt):
            file_skipped += 1
            continue
        ok, output = dry_run_statement(bq_bin, target_project, stmt, location=location)
        file_checked += 1
        if ok:
            print(f"PASS {rel_path}#{idx}")
        else:
            print(f"FAIL {rel_path}#{idx}: {output}", file=sys.stderr)
            file_failures.append(f"{rel_path}#{idx}")
    return rel_path, file_checked, file_skipped, file_failures


def _run_live_dry_run(  # noqa: PLR0913
    *,
    bq_bin: str,
    project_id: str,
    location: str = "US",
    files: Sequence[str] | None,
    skip_generated: bool,
    receipt_out: Path | None,
    regional_settings: DeploySettings | None = None,
    hub_settings: DeploySettings | None = None,
) -> int:
    sql_files = [SQL_DIR / name for name in files] if files else sorted(SQL_DIR.rglob("*.sql"))
    failures: list[str] = []
    per_file: dict[str, dict[str, int]] = {}
    checked = 0
    skipped = 0

    for sql_file in sql_files:
        rel_path, f_chk, f_skp, f_fail = _dry_run_single_file(
            bq_bin=bq_bin,
            sql_file=sql_file,
            project_id=project_id,
            location=location,
            regional_settings=regional_settings,
            hub_settings=hub_settings,
        )
        checked += f_chk
        skipped += f_skp
        failures.extend(f_fail)
        per_file[rel_path] = {"checked": f_chk, "skipped": f_skp, "total": f_chk + f_skp}

    generated_labels: list[str] = []
    preview_tvf_unavailable: list[dict[str, str]] = []
    if not skip_generated:
        gen_dataset = regional_settings.dataset_id if regional_settings else "agent_eval"
        gen_restricted = (
            regional_settings.silver_restricted_dataset
            if regional_settings
            else "silver_restricted"
        )
        gen_ref = regional_settings.silver_ref_dataset if regional_settings else "silver_ref"
        for label, sql in _generated_sql_cases(
            project_id,
            dataset_id=gen_dataset,
            silver_restricted_dataset=gen_restricted,
            silver_ref_dataset=gen_ref,
        ):
            generated_labels.append(label)
            ok, output = dry_run_statement(bq_bin, project_id, sql, location=location)
            checked += 1
            if ok:
                print(f"PASS {label}")
            elif (
                label == "build_ai_evaluate_agent_sql"
                and "Table-valued function not found: AI.EVALUATE_AGENT" in output
            ):
                print(f"PREVIEW_UNAVAILABLE {label}: AI.EVALUATE_AGENT not enabled on project")
                preview_tvf_unavailable.append(
                    {
                        "statement": label,
                        "reason": (
                            "Table-valued function not found: AI.EVALUATE_AGENT "
                            "(BigQuery Preview allowlist not enabled on sandbox project)"
                        ),
                    }
                )
            else:
                print(f"FAIL {label}: {output}", file=sys.stderr)
                failures.append(label)

    if receipt_out is not None:
        hash_targets = sql_files if files else collect_sql_and_template_files()
        _write_json(
            receipt_out,
            {
                "schema_version": "1.1",
                "mode": "live_bq_dry_run",
                "live_bq_dry_run_executed": True,
                "project_id": "showcase-project",
                "skip_prefixes": list(SKIP_DRY_RUN_PREFIXES),
                "checked": checked,
                "ga_statements_passed": checked - len(failures) - len(preview_tvf_unavailable),
                "skipped": skipped,
                "failures": failures,
                "preview_tvf_unavailable": preview_tvf_unavailable,
                "generated_statements": generated_labels,
                "per_file": per_file,
                "sql_file_sha256": compute_sql_file_sha256(hash_targets),
            },
        )

    print(
        f"Checked {checked} BigQuery statements ({skipped} skipped, "
        f"{len(preview_tvf_unavailable)} preview-unavailable, {len(failures)} failures)."
    )
    return 1 if failures else 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.offline_manifest is not None:
        manifest_proj = args.project_id or "showcase-project"
        manifest = collect_dry_run_manifest(
            project_id=manifest_proj,
            files=args.files,
            skip_generated=args.skip_generated,
        )
        _write_json(args.offline_manifest, manifest)
        if args.receipt_out is not None and args.receipt_out != args.offline_manifest:
            _write_json(args.receipt_out, manifest)
        print(
            f"Wrote offline BigQuery dry-run manifest to {args.offline_manifest} "
            f"({manifest['checked']} checked, {manifest['skipped']} skipped)."
        )
        return 0

    if not args.project_id:
        print("ERROR: `--project-id` is required for live `bq --dry_run` mode.", file=sys.stderr)
        return 2

    bq_bin = shutil.which("bq")
    if bq_bin is None:
        print("ERROR: `bq` CLI not found on PATH.", file=sys.stderr)
        return 2

    regional_settings = DeploySettings(
        mode="regional-eval" if args.hub_project_id else "gold",
        project_id=args.project_id,
        dataset_id=args.dataset_id,
        location=args.location,
        silver_internal_dataset=args.silver_internal_dataset,
        silver_ref_dataset=args.silver_ref_dataset,
        silver_open_dataset=args.silver_open_dataset,
        silver_restricted_dataset=args.silver_restricted_dataset,
        platform_traces_dataset_id=args.platform_traces_dataset_id,
        platform_logs_dataset_id=args.platform_logs_dataset_id,
        gold_internal_dataset=args.gold_internal_dataset,
        gold_handoff_dataset=args.gold_handoff_dataset,
    )
    hub_settings = (
        DeploySettings(
            mode="gold-hub",
            project_id=args.hub_project_id,
            dataset_id=args.hub_dataset_id,
            location=args.location,
            gold_handoff_dataset=args.hub_handoff_dataset,
        )
        if args.hub_project_id
        else None
    )

    return _run_live_dry_run(
        bq_bin=bq_bin,
        project_id=args.project_id,
        location=args.location,
        files=args.files,
        skip_generated=args.skip_generated,
        receipt_out=args.receipt_out,
        regional_settings=regional_settings,
        hub_settings=hub_settings,
    )


if __name__ == "__main__":
    raise SystemExit(main())
