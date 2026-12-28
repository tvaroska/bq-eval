"""CLI handler for `bq-eval focus-sync` (Cloud Billing FOCUS 1.2 MERGE sync; `ADR-077`)."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import cast

from bq_eval.deploy.engine.bq_client import format_bq_job_labels
from bq_eval.finops.engine.billing_reconciliation import (
    FocusTagsFormat,
    build_focus_billing_sync_sql,
)

SubprocessRunner = Callable[..., subprocess.CompletedProcess[str]]
WhichFn = Callable[[str], str | None]

_DEFAULT_SERVICES: tuple[str, ...] = ("Vertex AI", "Generative AI on Vertex AI")
_DEFAULT_WORKLOAD_KEYS: tuple[str, ...] = ("apphub_application_id", "workload_id")
_DEFAULT_COST_CENTER_KEYS: tuple[str, ...] = ("cost_center",)


def register_focus_sync_subparser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """Attach the `focus-sync` subcommand to the root `bq-eval` CLI parser."""
    p = sub.add_parser(
        "focus-sync",
        help="Render, dry-run, or execute the Cloud Billing FOCUS 1.2 MERGE into agent_eval.cloud_billing_focus_export.",
    )
    p.add_argument(
        "--billing-project-id", required=True, help="GCP project hosting the FOCUS billing export."
    )
    p.add_argument(
        "--billing-dataset-id",
        required=True,
        help="BigQuery dataset hosting the FOCUS billing export.",
    )
    p.add_argument(
        "--billing-table-id",
        required=True,
        help="BigQuery table/view name of the FOCUS billing export.",
    )
    p.add_argument(
        "--hub-project-id", required=True, help="Target Gold Hub (or co-located) GCP project ID."
    )
    p.add_argument(
        "--hub-dataset-id",
        default="agent_eval",
        help="Target Gold dataset ID (default: agent_eval).",
    )
    p.add_argument(
        "--lookback-days",
        type=int,
        default=3,
        help="Rolling lookback window in days (1..366, default: 3).",
    )
    p.add_argument(
        "--service-name",
        action="append",
        dest="service_names",
        default=None,
        help="Repeatable FOCUS ServiceName filter (default: Vertex AI, Generative AI on Vertex AI).",
    )
    p.add_argument(
        "--all-services",
        action="store_true",
        help="Include all FOCUS ServiceName values instead of filtering to Vertex AI.",
    )
    p.add_argument(
        "--workload-tag-key",
        action="append",
        dest="workload_tag_keys",
        default=None,
        help="Repeatable tag key for workload_id extraction (default: apphub_application_id, workload_id).",
    )
    p.add_argument(
        "--cost-center-tag-key",
        action="append",
        dest="cost_center_tag_keys",
        default=None,
        help="Repeatable tag key for cost_center extraction (default: cost_center).",
    )
    p.add_argument(
        "--tags-format",
        choices=("repeated_kv", "json"),
        default="repeated_kv",
        help="FOCUS Tags column encoding: repeated_kv or json (default: repeated_kv).",
    )
    p.add_argument(
        "--billing-currency",
        default="USD",
        help="Expected ISO-4217 BillingCurrency in source FOCUS rows (default: USD).",
    )
    p.add_argument(
        "--fx-rate-to-usd",
        type=float,
        default=None,
        help="Explicit positive FX multiplier to USD (required when --billing-currency is not USD).",
    )
    p.add_argument(
        "--location",
        default="US",
        help="Hub BigQuery location for --dry-run and --apply (default: US).",
    )
    exec_group = p.add_mutually_exclusive_group()
    exec_group.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate rendered MERGE SQL against BigQuery via `bq query --dry_run`.",
    )
    exec_group.add_argument(
        "--apply",
        action="store_true",
        help="Execute the FOCUS MERGE against live BigQuery.",
    )
    p.add_argument(
        "--sql-out",
        type=Path,
        default=None,
        help="Optional path to write the rendered FOCUS MERGE SQL.",
    )
    p.add_argument(
        "--format",
        dest="output_format",
        choices=("markdown", "json"),
        default="markdown",
        help="Stdout output format: markdown or json (default: markdown).",
    )


def _run_bq_sql(
    bq_bin: str,
    args: argparse.Namespace,
    sql_script: str,
    *,
    dry_run: bool,
    run_cmd: SubprocessRunner,
) -> None:
    cmd = [
        bq_bin,
        "query",
        f"--project_id={args.hub_project_id}",
        f"--location={args.location}",
        "--use_legacy_sql=false",
    ]
    if dry_run:
        cmd.append("--dry_run")
    step = "focus-sync-dry-run" if dry_run else "focus-sync-apply"
    cmd.extend(format_bq_job_labels({"step": step}))
    proc = run_cmd(cmd, input=sql_script, text=True, capture_output=True, check=False)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        mode = "--dry-run" if dry_run else "--apply"
        raise OSError(f"BigQuery FOCUS sync {mode} failed: {detail[:240]}")


def run_focus_sync_command(
    args: argparse.Namespace,
    *,
    which_fn: WhichFn = shutil.which,
    run_cmd: SubprocessRunner = subprocess.run,
) -> int:
    """Execute `bq-eval focus-sync`."""
    services: Sequence[str]
    if getattr(args, "all_services", False):
        services = ()
    elif getattr(args, "service_names", None):
        services = tuple(args.service_names)
    else:
        services = _DEFAULT_SERVICES

    workload_keys = (
        tuple(args.workload_tag_keys)
        if getattr(args, "workload_tag_keys", None)
        else _DEFAULT_WORKLOAD_KEYS
    )
    cc_keys = (
        tuple(args.cost_center_tag_keys)
        if getattr(args, "cost_center_tag_keys", None)
        else _DEFAULT_COST_CENTER_KEYS
    )
    sql = build_focus_billing_sync_sql(
        billing_project_id=str(args.billing_project_id),
        billing_dataset_id=str(args.billing_dataset_id),
        billing_table_id=str(args.billing_table_id),
        hub_project_id=str(args.hub_project_id),
        hub_dataset_id=str(args.hub_dataset_id),
        lookback_days=int(args.lookback_days),
        service_names=services,
        workload_tag_keys=workload_keys,
        cost_center_tag_keys=cc_keys,
        tags_format=cast(FocusTagsFormat, args.tags_format),
        expected_billing_currency=str(getattr(args, "billing_currency", "USD")),
        fx_rate_to_usd=getattr(args, "fx_rate_to_usd", None),
    )

    sql_out: Path | None = getattr(args, "sql_out", None)
    if sql_out is not None:
        sql_out.parent.mkdir(parents=True, exist_ok=True)
        sql_out.write_text(sql, encoding="utf-8")

    dry_run = bool(getattr(args, "dry_run", False))
    apply_mode = bool(getattr(args, "apply", False))
    status = "rendered"
    if dry_run or apply_mode:
        bq_bin = which_fn("bq")
        if bq_bin is None:
            flag = "--dry-run" if dry_run else "--apply"
            raise ValueError(f"`bq` CLI not found on PATH; omit {flag} for offline SQL rendering.")
        _run_bq_sql(
            bq_bin,
            args,
            sql,
            dry_run=dry_run,
            run_cmd=run_cmd,
        )
        status = "dry_run_ok" if dry_run else "applied"

    payload = {
        "status": status,
        "billing_table": f"{args.billing_project_id}.{args.billing_dataset_id}.{args.billing_table_id}",
        "target_table": f"{args.hub_project_id}.{args.hub_dataset_id}.cloud_billing_focus_export",
        "lookback_days": int(args.lookback_days),
        "tags_format": str(args.tags_format),
        "service_names": list(services),
        "sql_sha256": hashlib.sha256(sql.encode("utf-8")).hexdigest(),
        "sql_out": str(sql_out) if sql_out is not None else None,
    }
    if getattr(args, "output_format", "markdown") == "json":
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        lines = [
            "## FOCUS 1.2 Billing Sync",
            f"- **Status:** `{payload['status']}`",
            f"- **Source:** `{payload['billing_table']}`",
            f"- **Target:** `{payload['target_table']}`",
            f"- **Lookback days:** `{payload['lookback_days']}` (`{payload['tags_format']}`)",
            f"- **SQL SHA-256:** `{payload['sql_sha256']}`",
        ]
        if sql_out is not None:
            lines.append(f"- **SQL written:** `{sql_out}`")
        print("\n".join(lines))
    return 0
