"""Thin compatibility CLI shim delegating to packaged `bq_eval.cli.sme_io` and `sme_kit`."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from bq_eval.cli.sme_cmd import register_sme_kit_subparser, run_sme_kit_command
from bq_eval.cli.sme_io import (
    _BLIND_HTML_TEMPLATE_PATH,
    export_blind_sme_kit,
    import_blind_sme_annotations,
)
from bq_eval.core.engine.sme_kit import (
    BLIND_CSV_COLUMNS,
    _parse_strict_ordinal_score,
    _scrub_blind_text,
)

__all__ = [
    "BLIND_CSV_COLUMNS",
    "_BLIND_HTML_TEMPLATE_PATH",
    "_parse_strict_ordinal_score",
    "_scrub_blind_text",
    "export_blind_sme_kit",
    "import_blind_sme_annotations",
    "main",
]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Blind dual-human SME calibration kit.")
    root_sub = parser.add_subparsers(dest="command", required=True)
    register_sme_kit_subparser(root_sub)
    raw_argv = list(argv) if argv is not None else None
    forwarded = ["sme-kit", *raw_argv] if raw_argv is not None else None
    if forwarded is None:
        import sys

        forwarded = ["sme-kit", *sys.argv[1:]]
    args = parser.parse_args(forwarded)
    return run_sme_kit_command(args)


if __name__ == "__main__":
    raise SystemExit(main())
