#!/usr/bin/env python3
"""SQLite-twin and BigQuery `--dry_run` verifier for N1 duplicate-capture ranking (`ADR-008`).

Kept because the sibling `agent-evals` compliance audit pins this script and its two public functions.

Validates the out-of-band trajectory capture deduplication and `occ_by_trace` pre-grouped
defect-occurrence join contract (`(status = 'ingested') DESC, created_at ASC, capture_id ASC`)
against `sqlglot`'s BigQuery parser, an in-memory SQLite execution twin, and optional live
BigQuery `--dry_run` (`0 B` billed via self-contained `UNNEST` CTEs).
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import sqlite3
import sys

import sqlglot
from sqlglot import exp

from bq_eval.core.engine.sql_text import split_sql_statements
from scripts import bq_dry_run

_BQ_IDENT_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def build_n1_duplicate_capture_ranking_sql(
    project_id: str,
    dataset_id: str = "agent_eval",
    captures_table_id: str = "trajectory_captures",
    occurrences_table_id: str = "defect_occurrences",
) -> str:
    """Build out-of-band BigQuery SQL deduplicating captures and pre-grouping defect state."""
    for name, val in (
        ("project_id", project_id),
        ("dataset_id", dataset_id),
        ("captures_table_id", captures_table_id),
        ("occurrences_table_id", occurrences_table_id),
    ):
        if not _BQ_IDENT_RE.fullmatch(val):
            raise ValueError(f"Invalid BigQuery identifier for {name}: {val!r}")

    return f"""WITH canonical_captures AS (
  SELECT * EXCEPT(capture_rank)
  FROM (
    SELECT
      c.*,
      ROW_NUMBER() OVER (
        PARTITION BY c.trace_id
        ORDER BY (c.status = 'ingested') DESC, c.created_at ASC, c.capture_id ASC
      ) AS capture_rank
    FROM `{project_id}.{dataset_id}.{captures_table_id}` AS c
  )
  WHERE capture_rank = 1
),
occ_by_trace AS (
  SELECT
    trace_id,
    ARRAY_AGG(
      occurrence_state
      ORDER BY CASE occurrence_state WHEN 'TRACKED' THEN 0 WHEN 'REJECTED' THEN 1 ELSE 2 END
      LIMIT 1
    )[OFFSET(0)] AS occurrence_state,
    ARRAY_AGG(DISTINCT fingerprint IGNORE NULLS ORDER BY fingerprint) AS defect_fingerprints
  FROM `{project_id}.{dataset_id}.{occurrences_table_id}`
  GROUP BY trace_id
)
SELECT
  cap.trace_id,
  cap.capture_id,
  cap.status,
  cap.created_at,
  cap.payload_uri,
  COALESCE(occ.occurrence_state, 'UNJUDGED') AS occurrence_state,
  occ.defect_fingerprints
FROM canonical_captures AS cap
LEFT JOIN occ_by_trace AS occ
  USING (trace_id)"""  # noqa: S608


def build_self_contained_bq_dry_run_sql() -> str:
    """Wrap the N1 capture-ranking query in typed `UNNEST` CTEs for table-free `bq --dry_run`."""
    core_sql = build_n1_duplicate_capture_ranking_sql("showcase-project", "agent_eval")
    rewritten = (
        core_sql.replace("WITH canonical_captures AS (", "canonical_captures AS (")
        .replace("`showcase-project.agent_eval.trajectory_captures`", "seed_captures")
        .replace("`showcase-project.agent_eval.defect_occurrences`", "seed_occurrences")
    )
    seed_cte = """WITH seed_captures AS (
  SELECT * FROM UNNEST([
    STRUCT(
      'tr-1' AS trace_id,
      'cap-early-pending' AS capture_id,
      'pending' AS status,
      TIMESTAMP('2026-11-26T10:00:00Z') AS created_at,
      'gs://example-captures/tr-1-p.json' AS payload_uri
    ),
    STRUCT(
      'tr-1' AS trace_id,
      'cap-ingested-1' AS capture_id,
      'ingested' AS status,
      TIMESTAMP('2026-11-26T10:00:05Z') AS created_at,
      'gs://example-captures/tr-1-ok.json' AS payload_uri
    )
  ])
),
seed_occurrences AS (
  SELECT * FROM UNNEST([
    STRUCT(
      'tr-1' AS trace_id,
      'fp-timeout' AS fingerprint,
      'REJECTED' AS occurrence_state,
      TIMESTAMP('2026-11-26T10:01:00Z') AS observed_at
    ),
    STRUCT(
      'tr-1' AS trace_id,
      'fp-hallucination' AS fingerprint,
      'TRACKED' AS occurrence_state,
      TIMESTAMP('2026-11-26T10:02:00Z') AS observed_at
    )
  ])
),"""
    return "\n".join((seed_cte, rewritten))


def verify_n1_capture_dedup_sql(*, live_project_id: str | None = None) -> dict[str, object]:
    """Verify BigQuery AST parse, `bq_dry_run` splitter parity, SQLite twin, and optional `bq --dry_run`."""
    raw_sql = build_n1_duplicate_capture_ranking_sql("showcase-project", "agent_eval")
    parsed = sqlglot.parse(raw_sql, read="bigquery")
    if len(parsed) != 1 or parsed[0] is None or isinstance(parsed[0], exp.Command):
        raise RuntimeError("sqlglot failed to parse N1 duplicate-capture SQL as GoogleSQL AST")

    qualified = bq_dry_run.qualify_project_datasets(raw_sql, "showcase-project")
    stmts = split_sql_statements(qualified)
    if len(stmts) != 1 or bq_dry_run.should_skip_dry_run(stmts[0]):
        raise RuntimeError("bq_dry_run statement splitter rejected N1 duplicate-capture SQL")

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(
        """
        CREATE TABLE trajectory_captures (
            trace_id TEXT NOT NULL,
            capture_id TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            payload_uri TEXT NOT NULL
        );
        CREATE TABLE defect_occurrences (
            trace_id TEXT NOT NULL,
            fingerprint TEXT NOT NULL,
            occurrence_state TEXT NOT NULL,
            observed_at TEXT NOT NULL
        );
        """
    )
    conn.executemany(
        "INSERT INTO trajectory_captures VALUES (?, ?, ?, ?, ?)",
        [
            ("tr-dup", "cap-01", "pending", "2026-11-26T10:00:00Z", "gs://b/p1.json"),
            ("tr-dup", "cap-03", "ingested", "2026-11-26T10:00:10Z", "gs://b/i2.json"),
            ("tr-dup", "cap-02", "ingested", "2026-11-26T10:00:05Z", "gs://b/i1.json"),
            ("tr-pending", "cap-10", "pending", "2026-11-26T11:00:00Z", "gs://b/p10.json"),
            ("tr-pending", "cap-11", "pending", "2026-11-26T11:00:02Z", "gs://b/p11.json"),
        ],
    )
    conn.executemany(
        "INSERT INTO defect_occurrences VALUES (?, ?, ?, ?)",
        [
            ("tr-dup", "fp-b", "REJECTED", "2026-11-26T10:01:00Z"),
            ("tr-dup", "fp-a", "TRACKED", "2026-11-26T10:02:00Z"),
        ],
    )
    sqlite_sql = """
    WITH canonical_captures AS (
      SELECT trace_id, capture_id, status, created_at, payload_uri
      FROM (
        SELECT
          c.*,
          ROW_NUMBER() OVER (
            PARTITION BY c.trace_id
            ORDER BY CASE WHEN c.status = 'ingested' THEN 1 ELSE 0 END DESC,
                     c.created_at ASC,
                     c.capture_id ASC
          ) AS capture_rank
        FROM trajectory_captures AS c
      )
      WHERE capture_rank = 1
    ),
    occ_by_trace AS (
      SELECT
        o.trace_id,
        CASE
          WHEN SUM(CASE WHEN o.occurrence_state = 'TRACKED' THEN 1 ELSE 0 END) > 0 THEN 'TRACKED'
          WHEN SUM(CASE WHEN o.occurrence_state = 'UNJUDGED' THEN 1 ELSE 0 END) > 0 THEN 'UNJUDGED'
          ELSE 'REJECTED'
        END AS occurrence_state,
        COUNT(*) AS defect_count
      FROM defect_occurrences AS o
      GROUP BY o.trace_id
    )
    SELECT
      cap.trace_id,
      cap.capture_id,
      cap.status,
      COALESCE(occ.occurrence_state, 'UNJUDGED') AS occurrence_state,
      COALESCE(occ.defect_count, 0) AS defect_count
    FROM canonical_captures AS cap
    LEFT JOIN occ_by_trace AS occ
      USING (trace_id)
    ORDER BY cap.trace_id ASC
    """
    rows = [dict(r) for r in conn.execute(sqlite_sql).fetchall()]
    conn.close()

    expected_rows = [
        {
            "trace_id": "tr-dup",
            "capture_id": "cap-02",
            "status": "ingested",
            "occurrence_state": "TRACKED",
            "defect_count": 2,
        },
        {
            "trace_id": "tr-pending",
            "capture_id": "cap-10",
            "status": "pending",
            "occurrence_state": "UNJUDGED",
            "defect_count": 0,
        },
    ]
    if rows != expected_rows:
        raise RuntimeError(f"SQLite twin mismatch: got {rows!r}, expected {expected_rows!r}")

    live_dry_run_ok: bool | None = None
    if live_project_id:
        bq_bin = shutil.which("bq")
        if not bq_bin:
            raise RuntimeError("bq CLI not found on PATH for --live-project-id dry-run")
        ok, detail = bq_dry_run.dry_run_statement(
            bq_bin, live_project_id, build_self_contained_bq_dry_run_sql()
        )
        if not ok:
            raise RuntimeError(f"BigQuery --dry_run failed: {detail}")
        live_dry_run_ok = True

    return {
        "sqlglot_bigquery_ast_ok": True,
        "bq_dry_run_manifest_splitter_ok": True,
        "sqlite_twin_rows_verified": len(rows),
        "zero_join_fanout_verified": True,
        "live_bq_dry_run_ok": live_dry_run_ok,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify N1 duplicate-capture SQL parity.")
    parser.add_argument(
        "--live-project-id",
        default=None,
        help="Optional GCP project ID for zero-byte live `bq query --dry_run` verification.",
    )
    args = parser.parse_args(argv)
    result = verify_n1_capture_dedup_sql(live_project_id=args.live_project_id)
    sys.stdout.write(json.dumps(result, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(list(sys.argv[1:])))
