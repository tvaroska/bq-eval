"""CLI handler for `bq-eval bootstrap --mode silver|regional-eval|gold-hub|gold [--dry-run|--apply]`."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import cast

from bq_eval.core.contract.deploy_settings import (
    DeploySettings,
    default_connection_id_for_location,
)
from bq_eval.deploy.contract.bootstrap import (
    BootstrapMode,
    BootstrapValidationReport,
)
from bq_eval.deploy.engine.bootstrap import (
    should_skip_dry_run_statement,
    validate_bootstrap_offline,
)
from bq_eval.deploy.engine.bq_client import (
    BootstrapApplyOptions,
    _clean_cli_detail,
    apply_bootstrap_statements,
    batch_bootstrap_statements,
    format_batch_error_label,
    format_bq_job_labels,
)

SubprocessRunner = Callable[..., subprocess.CompletedProcess[str]]
WhichFn = Callable[[str], str | None]


def register_bootstrap_subparser(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Attach the `bootstrap` subcommand to the root `bq-eval` CLI parser."""
    boot_p = sub.add_parser(
        "bootstrap",
        help="Render, validate, or apply BigQuery SQL across Silver, per-region eval, Gold Hub, or all-in-one Gold.",
    )
    boot_p.add_argument(
        "--mode",
        choices=("silver", "regional-eval", "gold-hub", "gold"),
        default="gold",
        help=(
            "Deploy mode: silver (4-dataset Silver core), regional-eval (in-region Silver + local judges/SME), "
            "gold-hub (text-free Regional Gold Hub), or gold (all-in-one Silver + Gold, default: gold)."
        ),
    )
    boot_p.add_argument(
        "--location",
        default=None,
        help="BigQuery / Cloud Observability location (required for --dry-run/--apply; defaults to US offline).",
    )
    boot_p.add_argument(
        "--ensure-observability-link",
        action="store_true",
        help="Opt-in: configure Cloud Observability storage location and `obs_traces` linked dataset during --apply.",
    )
    boot_p.add_argument(
        "--silver-internal-dataset",
        default="silver_internal",
        help="Silver internal dataset ID (default: silver_internal).",
    )
    boot_p.add_argument(
        "--silver-ref-dataset",
        default="silver_ref",
        help="Silver reference dataset ID (default: silver_ref).",
    )
    boot_p.add_argument(
        "--silver-open-dataset",
        default="silver_open",
        help="Silver open dataset ID (default: silver_open).",
    )
    boot_p.add_argument(
        "--silver-restricted-dataset",
        default="silver_restricted",
        help="Silver restricted dataset ID (default: silver_restricted).",
    )
    boot_p.add_argument(
        "--workflow-events-sor-dataset",
        default=None,
        help="Landing dataset ID for authoritative workflow_events_sor (defaults to --silver-internal-dataset).",
    )
    boot_p.add_argument(
        "--workflow-events-platform-dataset",
        default=None,
        help="Landing dataset ID for platform-control workflow_events_platform (defaults to --silver-internal-dataset).",
    )
    boot_p.add_argument(
        "--workflow-events-app-dataset",
        default=None,
        help="Landing dataset ID for application workflow_events_app (defaults to --silver-internal-dataset).",
    )
    boot_p.add_argument(
        "--read-margin-minutes",
        type=int,
        default=60,
        help="Silver read-window margin rendered into TVF bodies (default: 60).",
    )
    boot_p.add_argument(
        "--settle-minutes",
        type=int,
        default=5,
        help="Silver settle time rendered into TVF metadata (default: 5).",
    )
    boot_p.add_argument(
        "--outcome-lookback-days",
        type=int,
        default=None,
        help="Optional override for Silver outcomes lookback window in days (defaults to ceil(gold_lookback_hours / 24)).",
    )
    boot_p.add_argument(
        "--gold-lookback-hours",
        type=int,
        default=720,
        help="Gold fixed-window view lookback over Silver TVFs in hours (default: 720).",
    )
    boot_p.add_argument(
        "--rap-grantee",
        default=None,
        help=(
            "Explicit IAM principal granted the caller Row Access Policy on unit_entitlements "
            "(user:, group:, serviceAccount:, or domain:; required for --dry-run/--apply in Silver modes)."
        ),
    )
    boot_p.add_argument(
        "--rap-admin-grantee",
        default="",
        help="Optional admin principal granted FILTER USING (TRUE) on unit_entitlements for DML seeding under Domain Restricted Sharing.",
    )
    boot_p.add_argument(
        "--traces-dataset-id",
        default="obs_traces",
        help="Linked Cloud Trace dataset ID or BigLake `catalog.namespace` path (default: obs_traces).",
    )
    boot_p.add_argument(
        "--platform-traces-dataset-id",
        default="silver_internal",
        help="Platform gateway trace dataset ID or BigLake `catalog.namespace` path (default: silver_internal single-project stub).",
    )
    boot_p.add_argument(
        "--platform-traces-table-id",
        default="platform_spans",
        help="Platform gateway trace table ID (default: platform_spans).",
    )
    boot_p.add_argument(
        "--logs-dataset-id",
        default="obs_logs",
        help="Linked Cloud Logging dataset ID or BigLake `catalog.namespace` path (default: obs_logs).",
    )
    boot_p.add_argument(
        "--platform-logs-dataset-id",
        default="silver_internal",
        help="Platform gateway log dataset ID or BigLake `catalog.namespace` path (default: silver_internal single-project stub).",
    )
    boot_p.add_argument(
        "--platform-logs-table-id",
        default="platform_logs",
        help="Platform gateway log table ID (default: platform_logs).",
    )
    boot_p.add_argument(
        "--shape3-prefix",
        default="bq-eval/shape3/",
        help="GCS Hive-partitioned prefix for Shape-3 BigLake payloads (default: bq-eval/shape3/).",
    )
    boot_p.add_argument(
        "--shape3-format",
        choices=("JSON", "PARQUET", "ICEBERG"),
        default="JSON",
        help="BigLake format for Shape-3 payloads (default: JSON).",
    )
    boot_p.add_argument(
        "--shape3-metadata-cache-mode",
        choices=("", "MANUAL", "AUTOMATIC"),
        default="",
        help="BigLake metadata cache mode for Shape-3 (defaults to MANUAL when format is PARQUET).",
    )
    boot_p.add_argument(
        "--shape3-max-staleness-minutes",
        type=int,
        default=30,
        help="BigLake max_staleness interval in minutes when metadata_cache_mode is enabled (default: 30).",
    )
    boot_p.add_argument(
        "--shape3-iceberg-metadata-uri",
        default="",
        help="Optional explicit gs://.../*.json Iceberg metadata URI when --shape3-format=ICEBERG.",
    )
    boot_p.add_argument(
        "--gold-internal-dataset",
        default="agent_eval_internal",
        help="Hidden Gold staging dataset ID read only via Authorized Views (default: agent_eval_internal).",
    )
    boot_p.add_argument(
        "--gold-handoff-dataset",
        default="agent_eval_handoff",
        help="Dedicated text-free Gold hand-off dataset ID (default: agent_eval_handoff).",
    )
    boot_p.add_argument(
        "--source-region",
        default="local",
        help="Regional perimeter identifier stamped onto hand-off rows (default: local).",
    )
    boot_p.add_argument(
        "--handoff-staleness-minutes",
        type=int,
        default=120,
        help="Minutes of silence after which hand-off health views report STALLED (default: 120).",
    )
    boot_p.add_argument(
        "--hub-expected-regions",
        default="",
        help="Optional comma-separated region IDs expected by v_hub_handoff_health (default: empty).",
    )
    boot_p.add_argument(
        "--project-id",
        default=None,
        help="Target GCP project ID (required for --dry-run or --apply; defaults to showcase-project offline).",
    )
    boot_p.add_argument(
        "--dataset-id",
        default="agent_eval",
        help="Target Gold BigQuery dataset ID (default: agent_eval).",
    )
    boot_p.add_argument(
        "--connection-id",
        default=None,
        help="BigQuery Cloud Resource / Vertex AI connection ID (default: <location>.vertex_ai_connection).",
    )
    boot_p.add_argument(
        "--payload-bucket",
        default=None,
        help="GCS bucket for Shape-3 BigLake payloads (defaults to <project-id> single-bucket convention).",
    )
    boot_p.add_argument(
        "--payload-prefix",
        default="bq-eval/",
        help="GCS object prefix inside payload bucket (default: bq-eval/).",
    )
    boot_p.add_argument(
        "--flash-judge-endpoint",
        default="gemini-3.8-flash",
        help="Vertex AI endpoint for `gemini_3_8_flash_judge` REMOTE MODEL DDL (default: gemini-3.8-flash).",
    )
    boot_p.add_argument(
        "--argon-judge-endpoint",
        default="gemini-4-argon",
        help="Vertex AI endpoint for `gemini_4_argon_judge` REMOTE MODEL DDL (default: gemini-4-argon).",
    )
    exec_group = boot_p.add_mutually_exclusive_group()
    exec_group.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate checkable statements against live GCP via `bq query --dry_run` (requires --project-id).",
    )
    exec_group.add_argument(
        "--apply",
        action="store_true",
        help="Execute rendered DDL, seeds, procedures, and views on live BigQuery (requires --project-id).",
    )
    boot_p.add_argument(
        "--sql-out",
        type=Path,
        default=None,
        help="Optional file path to write the rendered, parameter-substituted SQL script.",
    )
    boot_p.add_argument(
        "--format",
        dest="output_format",
        choices=("markdown", "json"),
        default="markdown",
        help="Stdout output format: markdown or json (default: markdown).",
    )


def _run_gcp_dry_run(
    settings: DeploySettings,
    stmts: list[tuple[str, str]],
    *,
    which_fn: WhichFn = shutil.which,
    run_cmd: SubprocessRunner = subprocess.run,
) -> list[str]:
    bq_bin = which_fn("bq")
    if bq_bin is None:
        raise ValueError(
            "`bq` CLI not found on PATH; omit --dry-run for credential-free offline validation."
        )
    label_flags = format_bq_job_labels()
    checkable = [(label, stmt) for label, stmt in stmts if not should_skip_dry_run_statement(stmt)]
    errors: list[str] = []
    for batch_name, batch_labels, script_sql in batch_bootstrap_statements(checkable):
        proc = run_cmd(
            [
                bq_bin,
                "query",
                f"--project_id={settings.project_id}",
                f"--location={settings.location}",
                "--use_legacy_sql=false",
                "--dry_run",
                *label_flags,
            ],
            input=script_sql,
            text=True,
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            detail = _clean_cli_detail(proc.stdout, proc.stderr)
            err_label = format_batch_error_label(batch_name, batch_labels)
            errors.append(f"{err_label}: bq --dry_run failed: {detail[:240]}")
    return errors


def _format_bootstrap_markdown(report: BootstrapValidationReport) -> str:
    status = "PASS" if report.passed else "FAIL"
    lines = [
        f"# BQ Eval Bootstrap (`--mode {report.mode}` — `{status}`)",
        "",
        f"- **Project / Dataset:** `{report.project_id}.{report.dataset_id}`",
        f"- **Connection ID:** `{report.connection_id}`",
        f"- **Payload URI Pattern:** `{report.payload_uri_pattern}`",
        f"- **Statements:** `{report.statement_count}` total (`{report.checked_count}` checkable, `{report.skipped_count}` DDL/proc skipped)",
        f"- **Silver Schema Columns Verified:** `{report.schema_column_count}`",
        f"- **Live GCP `--dry_run` Executed:** `{report.live_dry_run_executed}`",
        f"- **Live GCP `--apply` Executed:** `{report.live_apply_executed}`",
    ]
    if report.unresolved_placeholders:
        lines.append(
            f"- **Unresolved Placeholders:** `{', '.join(report.unresolved_placeholders)}`"
        )
    if report.errors:
        lines.append("")
        lines.append("## Errors")
        for err in report.errors:
            lines.append(f"- {err}")
    return "\n".join(lines)


def _deploy_settings_from_args(args: argparse.Namespace) -> DeploySettings:
    """Build one validated `DeploySettings` value from parsed `bootstrap` CLI arguments."""
    effective_project = args.project_id or "showcase-project"
    effective_location = args.location or "US"
    effective_rap_grantee = (
        getattr(args, "rap_grantee", None) or "group:bq-eval-readers@example.com"
    )
    mode = cast(BootstrapMode, args.mode)
    raw_expected_regions = getattr(args, "hub_expected_regions", ())
    expected_regions = (
        tuple(r.strip() for r in raw_expected_regions.split(",") if r.strip())
        if isinstance(raw_expected_regions, str)
        else tuple(raw_expected_regions)
    )
    return DeploySettings(
        mode=mode,
        project_id=effective_project,
        dataset_id=args.dataset_id,
        location=effective_location,
        connection_id=args.connection_id or default_connection_id_for_location(effective_location),
        payload_bucket=args.payload_bucket,
        payload_prefix=args.payload_prefix,
        traces_dataset_id=args.traces_dataset_id,
        platform_traces_dataset_id=args.platform_traces_dataset_id,
        platform_traces_table_id=args.platform_traces_table_id,
        logs_dataset_id=args.logs_dataset_id,
        platform_logs_dataset_id=args.platform_logs_dataset_id,
        platform_logs_table_id=args.platform_logs_table_id,
        silver_internal_dataset=args.silver_internal_dataset,
        silver_ref_dataset=args.silver_ref_dataset,
        silver_open_dataset=args.silver_open_dataset,
        silver_restricted_dataset=args.silver_restricted_dataset,
        workflow_events_sor_dataset=getattr(args, "workflow_events_sor_dataset", None),
        workflow_events_platform_dataset=getattr(args, "workflow_events_platform_dataset", None),
        workflow_events_app_dataset=getattr(args, "workflow_events_app_dataset", None),
        gold_internal_dataset=getattr(args, "gold_internal_dataset", "agent_eval_internal"),
        gold_handoff_dataset=getattr(args, "gold_handoff_dataset", "agent_eval_handoff"),
        source_region=getattr(args, "source_region", "local"),
        handoff_staleness_minutes=getattr(args, "handoff_staleness_minutes", 120),
        hub_expected_regions=expected_regions,
        read_margin_minutes=args.read_margin_minutes,
        settle_minutes=args.settle_minutes,
        outcome_lookback_days=args.outcome_lookback_days,
        gold_lookback_hours=args.gold_lookback_hours,
        shape3_prefix=args.shape3_prefix,
        shape3_format=args.shape3_format,
        shape3_metadata_cache_mode=getattr(args, "shape3_metadata_cache_mode", ""),
        shape3_max_staleness_minutes=getattr(args, "shape3_max_staleness_minutes", 30),
        shape3_iceberg_metadata_uri=getattr(args, "shape3_iceberg_metadata_uri", ""),
        flash_judge_endpoint=getattr(args, "flash_judge_endpoint", "gemini-3.8-flash"),
        argon_judge_endpoint=getattr(args, "argon_judge_endpoint", "gemini-4-argon"),
        rap_grantee=effective_rap_grantee,
        rap_admin_grantee=getattr(args, "rap_admin_grantee", ""),
    )


def _validate_live_bootstrap_args(args: argparse.Namespace) -> None:
    if not (args.dry_run or args.apply):
        return
    flag_name = "--apply" if args.apply else "--dry-run"
    if not args.project_id:
        raise ValueError(f"{flag_name} requires an explicit --project-id.")
    if not args.location:
        raise ValueError(
            f"{flag_name} requires an explicit --location (e.g., US, EU, or us-central1)."
        )
    if args.mode != "gold-hub" and not getattr(args, "rap_grantee", None):
        raise ValueError(
            f"{flag_name} requires an explicit --rap-grantee "
            f"(user:, group:, serviceAccount:, or domain:) for --mode {args.mode}."
        )


def run_bootstrap_command(args: argparse.Namespace) -> int:
    """Execute `bq-eval bootstrap` across offline validation, SQL rendering, `--dry-run`, or `--apply`."""
    _validate_live_bootstrap_args(args)
    cfg = _deploy_settings_from_args(args)
    report, stmts = validate_bootstrap_offline(cfg)

    extra_errors: list[str] = list(report.errors)
    live_dry_run = False
    live_apply = False
    if report.passed and args.dry_run:
        live_dry_run = True
        extra_errors.extend(_run_gcp_dry_run(cfg, stmts))
    elif report.passed and args.apply:
        live_apply = True
        extra_errors.extend(
            apply_bootstrap_statements(
                cfg,
                stmts,
                options=BootstrapApplyOptions(
                    ensure_traces_link=bool(args.ensure_observability_link),
                ),
            )
        )

    final_report = report.model_copy(
        update={
            "errors": tuple(extra_errors),
            "live_dry_run_executed": live_dry_run,
            "live_apply_executed": live_apply,
        }
    )

    if args.sql_out is not None:
        args.sql_out.parent.mkdir(parents=True, exist_ok=True)
        script_body = "\n\n".join(f"-- [{label}]\n{stmt};" for label, stmt in stmts) + "\n"
        args.sql_out.write_text(script_body, encoding="utf-8")

    if args.output_format == "json":
        payload = final_report.model_dump(mode="json")
        payload["passed"] = final_report.passed
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        print(_format_bootstrap_markdown(final_report))
        if args.sql_out is not None:
            print(f"\nRendered SQL written to: {args.sql_out}")

    if not final_report.passed:
        print("bq-eval bootstrap: validation failed.", file=sys.stderr)
        return 1
    return 0
