"""Offline Runner Adapter executing the single production transfer template (`ADR-055`, `ADR-056`, `ADR-057`)."""

from __future__ import annotations

import re
from pathlib import Path

import sqlglot

from bq_eval.core.contract.handoff import (
    FORBIDDEN_HANDOFF_COLUMNS,
    TRANSFERRED_HANDOFF_TABLES,
    HandoffTransferReceipt,
    HandoffTransferSpec,
)
from bq_eval.core.engine.handoff_schema import load_handoff_schemas
from bq_eval.core.engine.handoff_template import (
    receipt_from_batch_row,
    render_transfer_template,
    resolve_sql_dir,
    validate_handoff_transfer_spec,
)
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.runner.engine.loader import OfflineSqlRunner

_SAFE_SQLITE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TEMP_SOURCE_DATASET = "xfer_src_ho_tmp"


def _drop_sqlite_table(runner: OfflineSqlRunner, fqn: str) -> None:
    sqlite_name = runner._resolve_sqlite_table_name(fqn)
    if not _SAFE_SQLITE_IDENT_RE.fullmatch(sqlite_name):
        raise ValueError(f"Unsafe temporary SQLite table name: {sqlite_name!r}")
    drop_sql = sqlglot.parse_one(f"DROP TABLE IF EXISTS {sqlite_name}", read="sqlite").sql(
        dialect="sqlite"
    )
    runner.conn.execute(drop_sql)
    runner._table_columns.pop(sqlite_name, None)


def transfer_region_to_hub_offline(  # noqa: PLR0913
    region_runner: OfflineSqlRunner,
    hub_runner: OfflineSqlRunner,
    *,
    spec: HandoffTransferSpec | None = None,
    source_region: str | None = None,
    from_time: str | None = None,
    to_time: str | None = None,
    batch_id: str = "",
    active_window_hours: int = 720,
    sql_dir: Path | None = None,
) -> HandoffTransferReceipt:
    """Transfer one regional settled window + watermark catch-up by executing `gold_hub_transfer.sql.tpl`.

    Accepts a canonical `HandoffTransferSpec` (preferred) or concise `(source_region, from_time, to_time)`
    overrides for default local dataset layouts.
    """
    if spec is None:
        if source_region is None or from_time is None or to_time is None:
            raise ValueError(
                "Pass either `spec=HandoffTransferSpec(...)` or `source_region`, `from_time`, and `to_time`."
            )
        base_spec = HandoffTransferSpec(
            source_region=source_region,
            from_time=from_time,
            to_time=to_time,
            source_project="offline-region",
            hub_project="offline-hub",
            active_window_hours=active_window_hours,
            transport="offline",
            batch_id=batch_id,
        )
    else:
        base_spec = spec.model_copy(update={"transport": "offline"})

    source_handoff = validate_sql_identifier(
        base_spec.source_handoff_dataset, "source_handoff_dataset"
    )
    exec_spec = base_spec.model_copy(
        update={
            "source_project": "offline-region",
            "hub_project": "offline-hub",
            "source_handoff_dataset": _TEMP_SOURCE_DATASET,
            "transport": "offline",
        }
    )
    norm, bq_from, bq_to = validate_handoff_transfer_spec(exec_spec)
    schemas, schema_errs = load_handoff_schemas(resolve_sql_dir(sql_dir))
    if schema_errs:
        raise ValueError(f"Invalid Gold hand-off schemas: {'; '.join(schema_errs)}")
    rendered_sql = render_transfer_template(
        norm, schemas, bq_from, bq_to, sql_dir=sql_dir, transport_mode="offline"
    )

    staged_tmp_fqns: list[str] = []
    try:
        # Mirror the region's 18 hand-off tables, and nothing else it holds, into a scratch dataset: the Hub
        # runner then executes the exact production template with the one read grant the transfer has.
        for table_name in TRANSFERRED_HANDOFF_TABLES:
            src_fqn = f"{source_handoff}.{table_name}"
            res = region_runner.query(f"SELECT * FROM `{src_fqn}`")  # noqa: S608
            leaked = sorted(set(res.columns) & FORBIDDEN_HANDOFF_COLUMNS)
            if leaked:
                raise ValueError(
                    f"Forbidden restricted columns in source relation {src_fqn}: {leaked}"
                )
            tmp_fqn = f"{_TEMP_SOURCE_DATASET}.{table_name}"
            hub_runner.load_rows(tmp_fqn, res.rows, extra_columns=res.columns, append=False)
            staged_tmp_fqns.append(tmp_fqn)

        hub_runner.execute_script(rendered_sql)
    finally:
        for tmp_fqn in staged_tmp_fqns:
            _drop_sqlite_table(hub_runner, tmp_fqn)
        hub_runner.clear_temp_stages()
        hub_runner.conn.commit()

    verify_sql = (
        f"SELECT * FROM `{norm.hub_handoff_dataset}.gold_handoff_batches` "  # noqa: S608
        f"WHERE source_region = '{norm.source_region}' AND batch_id = '{norm.batch_id}' LIMIT 1"
    )
    batch_rows = hub_runner.query(verify_sql).rows
    if not batch_rows:
        raise RuntimeError(
            f"Offline transfer batch {norm.batch_id!r} missing from gold_handoff_batches after commit."
        )
    return receipt_from_batch_row(batch_rows[0], transport_mode="offline")
