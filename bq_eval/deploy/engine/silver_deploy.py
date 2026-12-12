"""Silver SQL rendering, stdlib top-level SELECT alias extraction, and routine auth."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.sql_manifest import manifest_paths_for_mode
from bq_eval.core.engine.sql_text import (
    extract_top_level_select_aliases as extract_top_level_select_aliases,
)
from bq_eval.deploy.contract.bootstrap import BootstrapValidationReport

SILVER_SQL_ORDER: tuple[str, ...] = manifest_paths_for_mode("silver", layer="silver")

_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_DATASET_PATH_RE = re.compile(r"^[a-zA-Z0-9_-]{1,128}(?:\.[a-zA-Z_][a-zA-Z0-9_]{0,127})?$")
_LOCATION_RE = re.compile(r"^[a-zA-Z0-9_-]{2,32}$")
_GCS_METADATA_URI_RE = re.compile(
    r"^gs://[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]/[a-zA-Z0-9_./-]+\.json$"
)
_SHAPE3_FMT_ALLOWED = frozenset({"JSON", "PARQUET", "NEWLINE_DELIMITED_JSON", "ICEBERG"})
_SHAPE3_CACHE_MODES = frozenset({"", "MANUAL", "AUTOMATIC"})


_CREATED_OBJ_RE = re.compile(
    r"CREATE\s+OR\s+REPLACE\s+(?:TABLE\s+FUNCTION|VIEW)\s+`?([^`\s(]+)`?",
    re.IGNORECASE,
)
_SILVER_TVF_SCHEMAS: frozenset[str] = frozenset(
    {
        "spans",
        "model_calls",
        "tool_calls",
        "tool_calls_open",
        "events",
        "events_open",
        "trace_payloads",
        "traces",
        "traces_open",
        "outcomes",
        "outcomes_open",
        "outcome_links",
        "requests",
    }
)
_SILVER_INTERNAL_BASES: frozenset[str] = frozenset(
    {
        "spans",
        "tool_calls_base",
        "events_landed",
        "events_base",
        "trace_aux_agg",
        "traces_base",
        "outcomes_base",
    }
)
_FORBIDDEN_OPEN_COLS: frozenset[str] = frozenset(
    {
        "user_id",
        "platform_user_id",
        "tenant_id",
        "actor_id",
        "act_chain",
        "arguments",
        "results",
        "action_args",
        "payload_json",
        "prior_history",
        "turn_prompt",
        "turn_context",
        "turn_output",
        "step_outputs",
        "app_failure_reason",
        "outcome_subject",
        "idempotency_key",
        "memory_id",
        "args_sha256",
        "approved_args_sha256",
        "committed_args_sha256",
        "attachment_sha256",
        "corpus_digest",
        "memory_sha256",
        "memory_source_provenance",
        "devai_diff_stats",
        "devai_test_summary",
        "devai_sast_findings",
    }
)


def _validate_view_columns_ordered(
    view_sql: str,
    expected_columns: Sequence[str],
    *,
    view_name: str,
    exact: bool = False,
) -> list[str]:
    """Verify expected schema columns appear in the outermost SELECT alias list in order."""
    projected = extract_top_level_select_aliases(view_sql)
    if not projected:
        return [f"{view_name}: failed to parse top-level SELECT column aliases"]
    seen: set[str] = set()
    dups = [c for c in projected if c in seen or seen.add(c)]  # type: ignore[func-returns-value]
    if dups:
        return [f"{view_name}: duplicate projected SELECT aliases {sorted(set(dups))}"]
    expected_list = list(expected_columns)
    projected_set = set(projected)
    missing = [c for c in expected_list if c not in projected_set]
    if missing:
        return [f"{view_name}: missing top-level SELECT columns {missing}"]
    if exact:
        extra = [c for c in projected if c not in set(expected_list)]
        if extra:
            return [f"{view_name}: unexpected extra SELECT columns {extra}"]
    positions = {name: i for i, name in enumerate(projected)}
    prev = -1
    for col in expected_list:
        pos = positions[col]
        if pos < prev:
            return [f"{view_name}: column {col!r} out of schema order"]
        prev = pos
    return []


def build_silver_routine_authorizations(
    settings: DeploySettings,
    *,
    gold_dataset_id: str | None = None,
) -> dict[str, tuple[tuple[str, str, str], ...]]:
    """Return `{target_dataset: ((project_id, routine_dataset, routine_id), ...)}` for 2-hop TVF auth."""
    cfg = settings
    project_id = cfg.project_id
    silver_internal_dataset = cfg.silver_internal_dataset
    silver_ref_dataset = cfg.silver_ref_dataset
    silver_open_dataset = cfg.silver_open_dataset
    silver_restricted_dataset = cfg.silver_restricted_dataset
    traces_dataset_id = cfg.traces_dataset_id
    platform_traces_dataset_id = cfg.platform_traces_dataset_id
    logs_dataset_id = cfg.logs_dataset_id
    platform_logs_dataset_id = cfg.platform_logs_dataset_id
    # `events_base` reads Bronze only through `spans` and `events_landed`, so it is listed for the registry alone.
    internal_bronze_tvfs = (
        (project_id, silver_internal_dataset, "spans"),
        (project_id, silver_internal_dataset, "tool_calls_base"),
        (project_id, silver_internal_dataset, "events_landed"),
        (project_id, silver_internal_dataset, "trace_aux_agg"),
        (project_id, silver_internal_dataset, "traces_base"),
    )
    restricted_bronze_tvfs = (
        (project_id, silver_restricted_dataset, "tool_calls"),
        (project_id, silver_restricted_dataset, "trace_payloads"),
    )
    ref_reading_tvfs: list[tuple[str, str, str]] = [
        (project_id, silver_internal_dataset, "spans"),
        (project_id, silver_internal_dataset, "tool_calls_base"),
        (project_id, silver_internal_dataset, "events_base"),
        (project_id, silver_internal_dataset, "traces_base"),
        (project_id, silver_internal_dataset, "outcomes_base"),
        (project_id, silver_open_dataset, "model_calls"),
        (project_id, silver_open_dataset, "requests"),
        (project_id, silver_restricted_dataset, "tool_calls"),
        (project_id, silver_restricted_dataset, "trace_payloads"),
    ]
    outer_open_tvfs = (
        (project_id, silver_open_dataset, "model_calls"),
        (project_id, silver_open_dataset, "tool_calls_open"),
        (project_id, silver_open_dataset, "events_open"),
        (project_id, silver_open_dataset, "outcome_links"),
        (project_id, silver_open_dataset, "traces_open"),
        (project_id, silver_open_dataset, "outcomes_open"),
    )
    outer_restricted_tvfs = (
        (project_id, silver_restricted_dataset, "tool_calls"),
        (project_id, silver_restricted_dataset, "events"),
        (project_id, silver_restricted_dataset, "traces"),
        (project_id, silver_restricted_dataset, "trace_payloads"),
        (project_id, silver_restricted_dataset, "outcomes"),
        (project_id, silver_restricted_dataset, "caller_entitlements"),
    )
    auth_lists: dict[str, list[tuple[str, str, str]]] = {}

    def _add(target_ds: str, routines: Sequence[tuple[str, str, str]]) -> None:
        if "." in target_ds:
            return
        bucket = auth_lists.setdefault(target_ds, [])
        for entry in routines:
            if "." in entry[1] or entry[1] == target_ds:
                continue
            if entry not in bucket:
                bucket.append(entry)

    _add(traces_dataset_id, (*internal_bronze_tvfs, *restricted_bronze_tvfs))
    _add(platform_traces_dataset_id, (*internal_bronze_tvfs, *restricted_bronze_tvfs))
    _add(
        logs_dataset_id,
        ((project_id, silver_internal_dataset, "events_landed"),),
    )
    _add(
        platform_logs_dataset_id,
        ((project_id, silver_open_dataset, "requests"),),
    )
    if gold_dataset_id is not None:
        gold_routines = (
            (project_id, gold_dataset_id, "gold_call_costs"),
            (project_id, gold_dataset_id, "gold_trace_waterfall"),
            (project_id, gold_dataset_id, "gold_inference_request_reconciliation"),
            (project_id, gold_dataset_id, "gold_trace_rule_gate"),
            (project_id, gold_dataset_id, "gold_trace_sql_evaluation"),
            (project_id, gold_dataset_id, "gold_effective_outcome_slices"),
            (project_id, gold_dataset_id, "gold_effective_outcome_traces"),
        )
        ref_reading_tvfs.extend(gold_routines)
        _add(silver_open_dataset, gold_routines)
    _add(silver_ref_dataset, ref_reading_tvfs)
    _add(silver_internal_dataset, (*outer_open_tvfs, *outer_restricted_tvfs))
    event_reading_tvfs = (
        (project_id, silver_internal_dataset, "events_landed"),
        (project_id, silver_internal_dataset, "trace_aux_agg"),
        (project_id, silver_open_dataset, "outcome_links"),
    )
    _add(cfg.effective_workflow_events_sor_dataset, event_reading_tvfs)
    _add(cfg.effective_workflow_events_platform_dataset, event_reading_tvfs)
    _add(cfg.effective_workflow_events_app_dataset, event_reading_tvfs)
    return {ds: tuple(entries) for ds, entries in auth_lists.items() if entries}


def build_gold_view_authorizations(
    settings: DeploySettings,
) -> dict[str, tuple[tuple[str, str, str], ...]]:
    """Return `{target_dataset: ((project_id, view_dataset, view_id), ...)}` for 2-hop Gold views."""
    project_id = settings.project_id
    gold_dataset_id = settings.dataset_id
    gold_internal_dataset = settings.gold_internal_dataset
    silver_internal_dataset = settings.silver_internal_dataset
    staged_views = (
        (project_id, gold_dataset_id, "v_staged_trace_eval"),
        (project_id, gold_dataset_id, "v_staged_outcomes"),
        (project_id, gold_dataset_id, "v_staged_outcome_traces"),
    )
    gold_internal_views = (
        *staged_views,
        (project_id, gold_dataset_id, "v_eval_verdicts_text_free"),
        (project_id, gold_dataset_id, "v_gold_worm_snapshot_candidates"),
    )
    auth_lists: dict[str, list[tuple[str, str, str]]] = {}
    for target_ds, views in (
        (gold_internal_dataset, gold_internal_views),
        (silver_internal_dataset, staged_views),
    ):
        if target_ds == gold_dataset_id:
            continue
        bucket = auth_lists.setdefault(target_ds, [])
        for entry in views:
            if entry not in bucket:
                bucket.append(entry)
    return {ds: tuple(entries) for ds, entries in auth_lists.items() if entries}


@dataclass(frozen=True)
class SilverValidationAccumulator:
    """Shared validation counters and error buffers passed to `validate_silver_statements_offline`."""

    unresolved: set[str]
    errors: list[str]
    checked: int = 0
    skipped: int = 0


def _validate_one_silver_statement(
    label: str,
    stmt: str,
    settings: DeploySettings,
    schema_cols_by_name: Mapping[str, list[str]],
    verified_tvfs: set[str],
) -> list[str]:
    stmt_errors: list[str] = []
    if "omni_spoke_views" in label:
        stmt_errors.append(f"{label}: Silver bootstrap must exclude retired omni spoke SQL")
    upper_stmt = stmt.upper()
    if "CREATE OR REPLACE TABLE FUNCTION" in upper_stmt or (
        "CREATE OR REPLACE FUNCTION" in upper_stmt
    ):
        # BigQuery enforces a hard 32,768-byte limit on routine definition bodies.
        body_bytes = len(stmt.encode("utf-8"))
        if body_bytes > 32_768:
            stmt_errors.append(
                f"{label}: BigQuery routine body {body_bytes} B exceeds 32,768 B limit"
            )
    created = _CREATED_OBJ_RE.search(stmt)
    if created is None:
        return stmt_errors
    parts = created.group(1).split(".")
    obj_dataset = parts[-2] if len(parts) >= 2 else ""
    obj_short = parts[-1]
    body_after_as = stmt[created.end() :]
    is_open_or_base = obj_dataset == settings.silver_open_dataset or (
        obj_dataset == settings.silver_internal_dataset and obj_short in _SILVER_INTERNAL_BASES
    )
    if is_open_or_base and (
        f"{settings.silver_restricted_dataset}." in body_after_as
        or "shape3_payloads" in body_after_as
    ):
        stmt_errors.append(
            f"{label}: {obj_dataset}.{obj_short} must never read restricted/Shape-3 sources"
        )
    if obj_short in _SILVER_TVF_SCHEMAS and "TABLE FUNCTION" in upper_stmt[: created.start() + 40]:
        verified_tvfs.add(obj_short)
        expected = schema_cols_by_name.get(obj_short)
        if expected is not None:
            stmt_errors.extend(
                _validate_view_columns_ordered(
                    stmt, expected, view_name=f"{label} ({obj_short})", exact=True
                )
            )
        if obj_dataset == settings.silver_open_dataset:
            leaked = sorted(set(extract_top_level_select_aliases(stmt)) & _FORBIDDEN_OPEN_COLS)
            if leaked:
                stmt_errors.append(f"{label}: {obj_short} leaks restricted columns {leaked}")
    return stmt_errors


def validate_silver_statements_offline(
    *,
    sql_dir: Path,
    stmts: Sequence[tuple[str, str]],
    settings: DeploySettings,
    acc: SilverValidationAccumulator,
) -> BootstrapValidationReport:
    """Validate Silver SQL statements against schema files, column order, and open isolation."""
    schema_dir = sql_dir / "silver" / "schema"
    schema_cols_by_name: dict[str, list[str]] = {}
    for schema_path in sorted(schema_dir.glob("*.json")):
        if schema_path.name == "labels_registry.json":
            continue
        cols = [str(c["name"]) for c in json.loads(schema_path.read_text(encoding="utf-8"))]
        schema_cols_by_name[schema_path.stem] = cols
    total_cols = sum(len(cols) for cols in schema_cols_by_name.values())
    verified_tvfs: set[str] = set()

    for label, stmt in stmts:
        acc.errors.extend(
            _validate_one_silver_statement(
                label,
                stmt,
                settings,
                schema_cols_by_name,
                verified_tvfs,
            )
        )

    missing_tvfs = sorted(_SILVER_TVF_SCHEMAS - verified_tvfs)
    if missing_tvfs:
        acc.errors.append(f"Silver bootstrap missing expected TVF definitions: {missing_tvfs}")

    return BootstrapValidationReport(
        mode="silver",
        project_id=settings.project_id,
        dataset_id=settings.silver_open_dataset,
        connection_id=settings.connection_id,
        payload_uri_pattern=settings.payload_uri_pattern,
        statement_count=len(stmts),
        checked_count=acc.checked,
        skipped_count=acc.skipped,
        schema_column_count=total_cols,
        unresolved_placeholders=tuple(sorted(acc.unresolved)),
        errors=tuple(acc.errors),
    )
