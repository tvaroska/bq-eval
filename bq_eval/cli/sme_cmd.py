"""CLI handler for `bq-eval sme-kit` (packaged blind dual-human SME calibration kit)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from bq_eval.core.contract.sme import SmeExportManifest, SmeImportReceipt
from bq_eval.core.engine.sme_kit import (
    export_blind_sme_kit,
    import_blind_sme_annotations,
)


def register_sme_kit_subparser(
    sub: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """Attach the `sme-kit` subcommand (`export` / `import`) to the `bq-eval` parser."""
    sme_p = sub.add_parser(
        "sme-kit",
        help="Export blind dual-human SME annotation packs or import completed CSV sheets.",
    )
    sme_sub = sme_p.add_subparsers(dest="sme_cmd", required=True)

    exp = sme_sub.add_parser("export", help="Export blind Rater A & Rater B CSV + HTML sheets.")
    exp.add_argument("--traces-jsonl", type=Path, required=True)
    exp.add_argument("--out-dir", type=Path, required=True)
    exp.add_argument("--sealed-key-out", type=Path, required=True)
    exp.add_argument("--rubric-id", default="kyc_policy_compliance_4pt_v1")
    exp.add_argument("--min-cases", type=int, default=100)
    exp.add_argument("--max-cases", type=int, default=None)
    exp.add_argument("--policy-handbook", type=Path, default=None)

    imp = sme_sub.add_parser("import", help="Validate completed Rater A & B CSVs vs sealed key.")
    imp.add_argument("--rater-a-csv", type=Path, required=True)
    imp.add_argument("--rater-b-csv", type=Path, required=True)
    imp.add_argument("--rater-a-id", required=True)
    imp.add_argument("--rater-b-id", required=True)
    imp.add_argument("--sealed-key", type=Path, required=True)
    imp.add_argument("--receipt-out", type=Path, required=True)
    imp.add_argument("--bq-sql-out", type=Path, default=None)
    imp.add_argument("--project-id", default="showcase-project")
    imp.add_argument("--dataset-id", default="agent_eval")
    imp.add_argument("--min-cases", type=int, default=100)
    imp.add_argument("--expected-sealed-key-sha256", default=None)
    imp.add_argument("--export-manifest", type=Path, default=None)
    imp.add_argument("--population-pass-rate", type=float, default=None)
    imp.add_argument("--population-sample-size", type=int, default=None)
    imp.add_argument("--risk-tier", default="RL-1")


def run_sme_kit_command(args: argparse.Namespace) -> int:
    """Execute `bq-eval sme-kit {export,import}` and emit typed JSON output."""
    try:
        if args.sme_cmd == "export":
            raw = export_blind_sme_kit(
                traces_jsonl=args.traces_jsonl,
                out_dir=args.out_dir,
                sealed_key_out=args.sealed_key_out,
                rubric_id=args.rubric_id,
                min_cases=args.min_cases,
                max_cases=args.max_cases,
                policy_handbook=args.policy_handbook,
            )
            validated = SmeExportManifest.model_validate(raw).model_dump(mode="json")
        else:
            raw = import_blind_sme_annotations(
                rater_a_csv=args.rater_a_csv,
                rater_b_csv=args.rater_b_csv,
                rater_a_id=args.rater_a_id,
                rater_b_id=args.rater_b_id,
                sealed_key_path=args.sealed_key,
                receipt_out=args.receipt_out,
                bq_sql_out=args.bq_sql_out,
                project_id=args.project_id,
                dataset_id=args.dataset_id,
                min_cases=args.min_cases,
                expected_sealed_key_sha256=args.expected_sealed_key_sha256,
                export_manifest_path=args.export_manifest,
                population_pass_rate=args.population_pass_rate,
                population_sample_size=args.population_sample_size,
                risk_tier=args.risk_tier,
            )
            validated = SmeImportReceipt.model_validate(raw).model_dump(mode="json")
    except (OSError, ValueError, KeyError) as exc:
        print(f"bq-eval sme-kit: error: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(validated, indent=2, sort_keys=True))
    return 0
