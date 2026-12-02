"""CLI handler for `bq-eval transfer-handoff` (per-region Hub Transfer Port; `ADR-055`)."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import cast

from bq_eval.core.contract.handoff import HandoffTransferSpec, HandoffTransportMode
from bq_eval.deploy.engine.bq_client import format_bq_job_labels
from bq_eval.deploy.engine.handoff_transfer import (
    execute_bigquery_handoff_transfer,
    render_gcs_bridge_transfer_sql,
    render_same_location_transfer_sql,
    validate_handoff_transfer_spec,
)

SubprocessRunner = Callable[..., subprocess.CompletedProcess[str]]
WhichFn = Callable[[str], str | None]


def register_transfer_handoff_subparser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """Attach the `transfer-handoff` subcommand to the root `bq-eval` CLI parser."""
    p = sub.add_parser(
        "transfer-handoff",
        help="Render, dry-run, or execute one per-region text-free hand-off window transfer into a Gold Hub.",
    )
    p.add_argument(
        "--source-region", required=True, help="Origin regional perimeter ID (e.g., us-central1)."
    )
    p.add_argument(
        "--from-time", required=True, help="Inclusive UTC ISO-8601 window start timestamp."
    )
    p.add_argument("--to-time", required=True, help="Exclusive UTC ISO-8601 window end timestamp.")
    p.add_argument("--source-project", required=True, help="Regional GCP project ID.")
    p.add_argument("--hub-project", required=True, help="Gold Hub GCP project ID.")
    p.add_argument(
        "--source-gold-dataset",
        default="agent_eval",
        help="Regional Gold dataset (default: agent_eval).",
    )
    p.add_argument(
        "--source-handoff-dataset",
        default="agent_eval_handoff",
        help="Regional hand-off dataset (default: agent_eval_handoff).",
    )
    p.add_argument(
        "--source-silver-ref-dataset",
        default="silver_ref",
        help="Regional Silver reference dataset (default: silver_ref).",
    )
    p.add_argument(
        "--source-silver-open-dataset",
        default="silver_open",
        help="Regional Silver open dataset (default: silver_open).",
    )
    p.add_argument(
        "--hub-handoff-dataset",
        default="agent_eval_handoff",
        help="Hub hand-off dataset (default: agent_eval_handoff).",
    )
    p.add_argument(
        "--active-window-hours",
        type=int,
        default=720,
        help="Rolling active-window hours replaced for verdicts, BQ jobs, and burst metrics (default: 720).",
    )
    p.add_argument(
        "--transport",
        choices=("bq_same_location", "gcs_bridge"),
        default="bq_same_location",
        help="BigQuery transfer adapter: bq_same_location or gcs_bridge (default: bq_same_location).",
    )
    p.add_argument(
        "--staging-gcs-uri",
        default="",
        help="GCS staging prefix (gs://<bucket>/<prefix>) required when --transport=gcs_bridge.",
    )
    p.add_argument("--batch-id", default="", help="Optional deterministic transfer batch ID.")
    p.add_argument(
        "--location", default="US", help="BigQuery location for --dry-run (default: US)."
    )
    exec_group = p.add_mutually_exclusive_group()
    exec_group.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate rendered transfer SQL against BigQuery via `bq query --dry_run`.",
    )
    exec_group.add_argument(
        "--apply",
        action="store_true",
        help="Execute the per-region transfer against live BigQuery and print the committed receipt.",
    )
    p.add_argument(
        "--sql-out",
        type=Path,
        default=None,
        help="Optional path to write rendered transfer SQL (writes `.export.sql` and `.load.sql` for gcs_bridge).",
    )
    p.add_argument(
        "--format",
        dest="output_format",
        choices=("markdown", "json"),
        default="markdown",
        help="Stdout output format: markdown or json (default: markdown).",
    )


def _dry_run_sql(
    project_id: str,
    location: str,
    sql_script: str,
    *,
    which_fn: WhichFn = shutil.which,
    run_cmd: SubprocessRunner = subprocess.run,
) -> None:
    bq_bin = which_fn("bq")
    if bq_bin is None:
        raise ValueError("`bq` CLI not found on PATH; omit --dry-run for offline SQL rendering.")
    proc = run_cmd(
        [
            bq_bin,
            "query",
            f"--project_id={project_id}",
            f"--location={location}",
            "--use_legacy_sql=false",
            "--dry_run",
            *format_bq_job_labels({"step": "handoff-dry-run"}),
        ],
        input=sql_script,
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise OSError(f"BigQuery hand-off transfer --dry-run failed: {detail[:240]}")


def _write_rendered_sql(
    sql_out: Path | None,
    transport: HandoffTransportMode,
    rendered_parts: dict[str, str],
) -> list[str]:
    if sql_out is None:
        return []
    sql_out.parent.mkdir(parents=True, exist_ok=True)
    if transport == "gcs_bridge":
        exp_path = sql_out.with_suffix(".export.sql")
        load_path = sql_out.with_suffix(".load.sql")
        exp_path.write_text(rendered_parts["export_sql"], encoding="utf-8")
        load_path.write_text(rendered_parts["load_sql"], encoding="utf-8")
        return [str(exp_path), str(load_path)]
    sql_out.write_text(rendered_parts["transfer_sql"], encoding="utf-8")
    return [str(sql_out)]


def _print_transfer_plan(
    norm: HandoffTransferSpec,
    *,
    dry_run: bool,
    written_paths: list[str],
    output_format: str,
) -> None:
    summary = {
        "batch_id": norm.batch_id,
        "dry_run_executed": dry_run,
        "from_time": norm.from_time,
        "hub_handoff_dataset": norm.hub_handoff_dataset,
        "hub_project": norm.hub_project,
        "source_handoff_dataset": norm.source_handoff_dataset,
        "source_project": norm.source_project,
        "source_region": norm.source_region,
        "sql_files": written_paths,
        "to_time": norm.to_time,
        "transport": norm.transport,
    }
    if output_format == "json":
        print(json.dumps(summary, indent=2, sort_keys=True))
        return
    print(
        f"# BQ Eval Hub Transfer Plan (`{norm.source_region}` — `{norm.transport}`)\n\n"
        f"- **Batch ID:** `{norm.batch_id}`\n"
        f"- **Source -> Hub:** `{norm.source_project}.{norm.source_handoff_dataset}` -> `{norm.hub_project}.{norm.hub_handoff_dataset}`\n"
        f"- **Window:** `{norm.from_time}` -> `{norm.to_time}`\n"
        f"- **Dry Run Executed:** `{dry_run}`"
    )
    if written_paths:
        print(f"- **Rendered SQL:** `{', '.join(written_paths)}`")


def run_transfer_handoff_command(args: argparse.Namespace) -> int:
    """Execute `bq-eval transfer-handoff` across offline rendering, `--dry-run`, or `--apply`."""
    spec = HandoffTransferSpec(
        source_region=args.source_region,
        from_time=args.from_time,
        to_time=args.to_time,
        source_project=args.source_project,
        hub_project=args.hub_project,
        source_gold_dataset=args.source_gold_dataset,
        source_handoff_dataset=args.source_handoff_dataset,
        source_silver_ref_dataset=getattr(args, "source_silver_ref_dataset", "silver_ref"),
        source_silver_open_dataset=getattr(args, "source_silver_open_dataset", "silver_open"),
        hub_handoff_dataset=args.hub_handoff_dataset,
        active_window_hours=getattr(args, "active_window_hours", 720),
        transport=cast(HandoffTransportMode, args.transport),
        staging_gcs_uri=args.staging_gcs_uri,
        batch_id=args.batch_id,
    )
    norm, _, _ = validate_handoff_transfer_spec(spec)
    if norm.transport == "gcs_bridge":
        export_sql, load_sql = render_gcs_bridge_transfer_sql(norm)
        rendered_parts = {"export_sql": export_sql, "load_sql": load_sql}
    else:
        rendered_parts = {"transfer_sql": render_same_location_transfer_sql(norm)}

    written_paths = _write_rendered_sql(args.sql_out, norm.transport, rendered_parts)
    if args.dry_run:
        targets = (
            [
                (norm.source_project, rendered_parts["export_sql"]),
                (norm.hub_project, rendered_parts["load_sql"]),
            ]
            if norm.transport == "gcs_bridge"
            else [(norm.hub_project, rendered_parts["transfer_sql"])]
        )
        for proj, script in targets:
            _dry_run_sql(proj, args.location, script)

    if args.apply:
        receipt = execute_bigquery_handoff_transfer(norm)
        if args.output_format == "json":
            print(json.dumps(receipt.model_dump(mode="json"), indent=2, sort_keys=True))
        else:
            print(
                f"# BQ Eval Hub Transfer (`{receipt.source_region}` — `{receipt.batch_id}`)\n\n"
                f"- **Transport:** `{receipt.transport_mode}`\n"
                f"- **Window:** `{receipt.window_from_time}` -> `{receipt.window_to_time}`\n"
                f"- **Rows:** traces=`{receipt.trace_eval_count}`, outcomes=`{receipt.outcome_count}`, "
                f"bridge=`{receipt.outcome_trace_count}`, verdicts=`{receipt.eval_verdict_count}`, "
                f"sme=`{receipt.sme_label_count}`, bq_jobs=`{receipt.bq_query_job_count}`\n"
                f"- **Manifest SHA-256:** `{receipt.manifest_sha256}`"
            )
        return 0

    _print_transfer_plan(
        norm,
        dry_run=bool(args.dry_run),
        written_paths=written_paths,
        output_format=args.output_format,
    )
    return 0
