"""BigQuery CLI subprocess `QueryRunner` and bootstrap applier (isolated inside `deploy/engine`)."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tempfile
import warnings
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import OTelGenAISpanRecord
from bq_eval.core.contract.results import SQLTraceEvalSummary
from bq_eval.core.contract.sql_manifest import BootstrapMode, manifest_stage_for_path
from bq_eval.core.engine.ports import QueryRunner, SummaryKey
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.core.engine.summary_rows import mapping_to_summary
from bq_eval.deploy.engine.silver_deploy import (
    build_gold_view_authorizations,
    build_silver_routine_authorizations,
)

DEFAULT_MAX_BYTES_BILLED: int = 10_737_418_240
_BQ_LABEL_KEY_RE = re.compile(r"^[a-z][a-z0-9_-]{0,62}$")
_BQ_LABEL_VAL_RE = re.compile(r"^[a-z0-9_-]{0,63}$")
_MAX_BATCH_SCRIPT_BYTES: int = 512_000
_BENIGN_NON_JSON_PREFIXES: tuple[str, ...] = (
    "number of affected rows",
    "waiting on bqjob",
    "current status:",
)
_NOISY_WARNING_SUBSTRINGS: tuple[str, ...] = (
    "requestsdependencywarning",
    "warnings.warn(",
    "urllib3 (",
)

SubprocessRunner = Callable[..., subprocess.CompletedProcess[str]]
WhichFn = Callable[[str], str | None]


@dataclass(frozen=True)
class CliProcessHooks:
    """Injectable subprocess and PATH lookup hooks for BigQuery CLI adapters."""

    which_fn: WhichFn = shutil.which
    run_cmd: SubprocessRunner = subprocess.run


_DEFAULT_CLI_HOOKS = CliProcessHooks()


@dataclass(frozen=True)
class BootstrapApplyOptions:
    """Runtime execution options for `apply_bootstrap_statements`."""

    ensure_traces_link: bool = False
    apply_silver_routine_auth: bool = True
    labels: Mapping[str, str] | None = None
    hooks: CliProcessHooks = _DEFAULT_CLI_HOOKS


def obtain_gcp_access_token(
    *,
    timeout_s: float = 15.0,
    hooks: CliProcessHooks = _DEFAULT_CLI_HOOKS,
) -> str:
    """Obtain an OAuth2 access token via `google-auth` ADC first, falling back to timed `gcloud`."""
    try:
        import google.auth  # type: ignore[import-not-found]
        from google.auth.transport.requests import Request  # type: ignore[import-not-found]

        creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
        creds.refresh(Request())
        token = getattr(creds, "token", None)
        if isinstance(token, str) and token.strip():
            return token.strip()
    except (ImportError, OSError, RuntimeError, ValueError):
        pass

    gcloud_bin = hooks.which_fn("gcloud")
    if gcloud_bin is None:
        raise OSError("`gcloud` CLI not found on PATH and google-auth ADC unavailable.")
    try:
        proc = hooks.run_cmd(
            [gcloud_bin, "auth", "print-access-token"],
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout_s,
        )
    except subprocess.TimeoutExpired as exc:
        raise OSError(f"Timed out after {timeout_s:g}s obtaining gcloud access token.") from exc
    if proc.returncode != 0 or not proc.stdout.strip():
        raise OSError(f"Failed to obtain gcloud access token: {proc.stderr.strip()}")
    return proc.stdout.strip()


def _clean_cli_detail(stdout: str, stderr: str) -> str:
    """Strip benign Python/urllib3 warning lines so real BigQuery error text is never truncated."""
    raw = (stdout + "\n" + stderr).strip()
    if not raw:
        return ""
    kept = [
        line
        for line in raw.splitlines()
        if line.strip() and not any(tok in line.lower() for tok in _NOISY_WARNING_SUBSTRINGS)
    ]
    return "\n".join(kept).strip() if kept else raw


def _bootstrap_stage_for_label(label: str) -> str:
    return manifest_stage_for_path(label.split("#", 1)[0])


def format_batch_error_label(batch_name: str, labels: Sequence[str]) -> str:
    """Return single statement label for 1-stmt batches or `<stage> [<first>..<last>]` for multi-stmt batches."""
    if len(labels) == 1:
        return labels[0]
    return f"{batch_name} [{labels[0]}..{labels[-1]}]"


def batch_bootstrap_statements(
    stmts: Sequence[tuple[str, str]],
    *,
    max_script_bytes: int = _MAX_BATCH_SCRIPT_BYTES,
) -> list[tuple[str, tuple[str, ...], str]]:
    """Group ordered statements into `3-5` topological multi-statement BigQuery scripts.

    Preserves exact statement order, isolates `silver/shape3.sql` for Day-0 stand-in fallback,
    and enforces a per-script byte ceiling below BigQuery's 1 MB script query limit.
    """
    if max_script_bytes < 1:
        raise ValueError(f"max_script_bytes must be positive, got {max_script_bytes}")
    batches: list[tuple[str, tuple[str, ...], str]] = []
    cur_stage: str | None = None
    cur_labels: list[str] = []
    cur_chunks: list[str] = []
    cur_bytes = 0

    def _flush() -> None:
        nonlocal cur_stage, cur_labels, cur_chunks, cur_bytes
        if cur_stage is not None and cur_chunks:
            script = "\n;\n\n".join(cur_chunks) + "\n;\n"
            batches.append((cur_stage, tuple(cur_labels), script))
        cur_stage = None
        cur_labels = []
        cur_chunks = []
        cur_bytes = 0

    for label, raw_stmt in stmts:
        cleaned = raw_stmt.strip().rstrip(";").strip()
        if not cleaned:
            continue
        stage = _bootstrap_stage_for_label(label)
        chunk_bytes = len(cleaned.encode("utf-8")) + 4
        if cur_stage is not None and (
            stage != cur_stage or (cur_chunks and cur_bytes + chunk_bytes > max_script_bytes)
        ):
            _flush()
        cur_stage = stage
        cur_labels.append(label)
        cur_chunks.append(cleaned)
        cur_bytes += chunk_bytes

    _flush()
    return batches


def format_bq_job_labels(extra_labels: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """Build validated `--label=k:v` flags always stamping `workload:bq-eval`."""
    merged: dict[str, str] = {"workload": "bq-eval"}
    if extra_labels:
        for raw_k, raw_v in extra_labels.items():
            k = raw_k.strip().lower()
            v = raw_v.strip().lower()
            if not _BQ_LABEL_KEY_RE.fullmatch(k) or not _BQ_LABEL_VAL_RE.fullmatch(v):
                raise ValueError(f"Invalid BigQuery job label {raw_k!r}={raw_v!r}")
            merged[k] = v
    return tuple(f"--label={k}:{v}" for k, v in sorted(merged.items()))


def _resolve_max_bytes_billed(explicit: int | None) -> int:
    if explicit is not None:
        if explicit < 0:
            raise ValueError(f"maximum_bytes_billed must be >= 0, got {explicit}")
        return explicit
    raw_env = os.environ.get("BQ_EVAL_MAX_BYTES_BILLED", "").strip()
    if not raw_env:
        return DEFAULT_MAX_BYTES_BILLED
    parsed = int(raw_env)
    if parsed < 0:
        raise ValueError(f"BQ_EVAL_MAX_BYTES_BILLED must be >= 0, got {parsed}")
    return parsed


def _validate_iso_utc_timestamp(raw: str, field_name: str) -> str:
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must be a non-empty ISO-8601 UTC timestamp.")
    parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"{field_name} must include a timezone offset or 'Z': {raw!r}")
    return parsed.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_bq_json_stdout(raw: str) -> Sequence[Mapping[str, object]]:
    if not raw:
        return []
    if not raw.startswith("["):
        if raw.lower().startswith(_BENIGN_NON_JSON_PREFIXES):
            return []
        raise ValueError(f"Unexpected non-JSON stdout from `bq query`: {raw[:200]!r}")
    parsed = json.loads(raw)
    if not isinstance(parsed, list):
        raise ValueError("Expected JSON list output from `bq query --format=json`.")
    return parsed


def bq_cli_query_runner(  # noqa: PLR0913
    project_id: str,
    *,
    location: str | None = None,
    labels: Mapping[str, str] | None = None,
    max_rows: int = 100_000,
    maximum_bytes_billed: int | None = None,
    hooks: CliProcessHooks | None = None,
) -> QueryRunner:
    """Return a `QueryRunner` executing GoogleSQL via `bq` with `--location`, `--max_rows`, and `--maximum_bytes_billed` guards."""
    valid_project = validate_sql_identifier(project_id, "project_id", allow_hyphen=True)
    location_flags: tuple[str, ...] = (
        (f"--location={validate_sql_identifier(location, 'location', allow_hyphen=True)}",)
        if location is not None and location.strip()
        else ()
    )
    if max_rows < 1:
        raise ValueError(f"max_rows must be >= 1, got {max_rows}")
    eff_bytes_cap = _resolve_max_bytes_billed(maximum_bytes_billed)
    bytes_flags = (f"--maximum_bytes_billed={eff_bytes_cap}",) if eff_bytes_cap > 0 else ()
    label_flags = format_bq_job_labels(labels)
    eff_hooks = hooks or CliProcessHooks()

    def _run(sql: str) -> Sequence[Mapping[str, object]]:
        bq_bin = eff_hooks.which_fn("bq")
        if bq_bin is None:
            raise OSError("`bq` CLI not found on PATH; install Google Cloud SDK or pass a runner.")
        proc = eff_hooks.run_cmd(
            [
                bq_bin,
                "query",
                "--quiet",
                f"--project_id={valid_project}",
                *location_flags,
                "--use_legacy_sql=false",
                "--format=json",
                f"--max_rows={max_rows}",
                *bytes_flags,
                *label_flags,
            ],
            input=sql,
            text=True,
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            detail = _clean_cli_detail("", proc.stderr) or _clean_cli_detail(proc.stdout, "")
            raise OSError(f"BigQuery query failed: {detail}")
        parsed = _parse_bq_json_stdout(proc.stdout.strip())
        if len(parsed) >= max_rows:
            raise RuntimeError(
                f"BigQuery query returned {len(parsed)} rows, hitting --max_rows={max_rows} "
                "(potential silent truncation); narrow the query window or raise max_rows."
            )
        return parsed

    return _run


def _ensure_observability_traces_link(
    project_id: str,
    *,
    location: str = "us",
    which_fn: WhichFn = shutil.which,
    run_cmd: SubprocessRunner = subprocess.run,
) -> list[str]:
    """Idempotently configure `_Trace` storage location and `obs_traces` linked BigQuery dataset."""
    valid_project = validate_sql_identifier(project_id, "project_id", allow_hyphen=True)
    valid_loc = validate_sql_identifier(location.lower(), "location", allow_hyphen=True)
    gcloud_bin = which_fn("gcloud")
    if gcloud_bin is None:
        return ["`gcloud` CLI not found on PATH; cannot ensure `obs_traces` observability link."]

    settings_proc = run_cmd(
        [
            gcloud_bin,
            "observability",
            "settings",
            "update",
            "--location=global",
            "--update-mask=default_storage_location",
            f"--default-storage-location={valid_loc}",
            f"--project={valid_project}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if settings_proc.returncode != 0:
        detail = (settings_proc.stderr or settings_proc.stdout).strip()
        return [f"observability settings update failed: {detail[:240]}"]

    desc = run_cmd(
        [
            gcloud_bin,
            "observability",
            "buckets",
            "datasets",
            "links",
            "describe",
            "obs_traces",
            "--bucket=_Trace",
            "--dataset=Spans",
            f"--location={valid_loc}",
            f"--project={valid_project}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if desc.returncode == 0:
        return []

    created = run_cmd(
        [
            gcloud_bin,
            "observability",
            "buckets",
            "datasets",
            "links",
            "create",
            "obs_traces",
            "--bucket=_Trace",
            "--dataset=Spans",
            f"--location={valid_loc}",
            f"--project={valid_project}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if created.returncode != 0:
        detail = (created.stderr or created.stdout).strip()
        if "already exists" not in detail.lower():
            return [f"obs_traces link creation failed: {detail[:240]}"]
    return []


def _merge_dataset_access_entries(
    access: Sequence[dict[str, object]],
    validated_routines: Sequence[tuple[str, str, str]],
    validated_views: Sequence[tuple[str, str, str]],
) -> list[dict[str, object]]:
    desired_rkeys = set(validated_routines)
    desired_vkeys = set(validated_views)
    filtered: list[dict[str, object]] = []
    for entry in access:
        routine_obj = entry.get("routine")
        if (
            isinstance(routine_obj, dict)
            and (
                routine_obj.get("projectId"),
                routine_obj.get("datasetId"),
                routine_obj.get("routineId"),
            )
            in desired_rkeys
        ):
            continue
        view_obj = entry.get("view")
        if (
            isinstance(view_obj, dict)
            and (
                view_obj.get("projectId"),
                view_obj.get("datasetId"),
                view_obj.get("tableId"),
            )
            in desired_vkeys
        ):
            continue
        filtered.append(entry)
    filtered.extend(
        {"routine": {"projectId": rp, "datasetId": rd, "routineId": rn}}
        for rp, rd, rn in validated_routines
    )
    filtered.extend(
        {"view": {"projectId": vp, "datasetId": vd, "tableId": vt}}
        for vp, vd, vt in validated_views
    )
    return filtered


def _apply_single_dataset_access(
    bq_bin: str,
    target: tuple[str, str],
    routines: Sequence[tuple[str, str, str]],
    views: Sequence[tuple[str, str, str]],
    run_cmd: SubprocessRunner,
) -> str | None:
    valid_project, target_dataset = target
    if "." in target_dataset:
        return (
            f"routine-auth unsupported for dotted BigLake catalog path {target_dataset!r}: "
            "grant BigLake IAM on the catalog/connection directly."
        )
    valid_target = validate_sql_identifier(target_dataset, "target_dataset")
    validated_routines = tuple(
        (
            validate_sql_identifier(rp, "routine_project", allow_hyphen=True),
            validate_sql_identifier(rd, "routine_dataset"),
            validate_sql_identifier(rn, "routine_id"),
        )
        for rp, rd, rn in routines
    )
    validated_views = tuple(
        (
            validate_sql_identifier(vp, "view_project", allow_hyphen=True),
            validate_sql_identifier(vd, "view_dataset"),
            validate_sql_identifier(vt, "table_id"),
        )
        for vp, vd, vt in views
    )
    show = run_cmd(
        [bq_bin, "show", "--format=prettyjson", f"{valid_project}:{valid_target}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if show.returncode != 0:
        detail = _clean_cli_detail(show.stdout, show.stderr)
        return f"routine-auth show {valid_target} failed: {detail[:240]}"
    try:
        meta = json.loads(show.stdout)
    except json.JSONDecodeError as exc:
        return f"routine-auth show {valid_target} returned invalid JSON: {exc}"
    if not isinstance(meta, dict):
        return f"routine-auth show {valid_target} returned non-object JSON payload."
    merged_access = _merge_dataset_access_entries(
        list(meta.get("access", [])), validated_routines, validated_views
    )
    update_payload: dict[str, object] = {"access": merged_access}
    if isinstance(meta.get("etag"), str) and meta["etag"]:
        update_payload["etag"] = meta["etag"]
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", encoding="utf-8", delete=False
    ) as tmp:
        json.dump(update_payload, tmp)
        tmp_path = Path(tmp.name)
    try:
        upd = run_cmd(
            [bq_bin, "update", f"--source={tmp_path}", f"{valid_project}:{valid_target}"],
            capture_output=True,
            text=True,
            check=False,
        )
    finally:
        tmp_path.unlink(missing_ok=True)
    if upd.returncode != 0:
        detail = _clean_cli_detail(upd.stdout, upd.stderr)
        return f"routine-auth update {valid_target} failed: {detail[:240]}"
    return None


def _apply_dataset_routine_authorizations(
    project_id: str,
    authorizations: Mapping[str, Sequence[tuple[str, str, str]]],
    *,
    view_authorizations: Mapping[str, Sequence[tuple[str, str, str]]] | None = None,
    which_fn: WhichFn = shutil.which,
    run_cmd: SubprocessRunner = subprocess.run,
) -> list[str]:
    """Re-apply BigQuery dataset routine & authorized-view ACLs after DDL updates."""
    valid_project = validate_sql_identifier(project_id, "project_id", allow_hyphen=True)
    bq_bin = which_fn("bq")
    if bq_bin is None:
        return ["`bq` CLI not found on PATH; cannot apply dataset routine authorizations."]

    view_map = view_authorizations or {}
    for target_dataset in dict.fromkeys((*authorizations.keys(), *view_map.keys())):
        routines = authorizations.get(target_dataset, ())
        views = view_map.get(target_dataset, ())
        if not routines and not views:
            continue
        err = _apply_single_dataset_access(
            bq_bin, (valid_project, target_dataset), routines, views, run_cmd
        )
        if err is not None:
            return [err]
    return []


def _apply_empty_shape3_standin(
    bq_cmd_base: Sequence[str],
    project_id: str,
    silver_restricted_dataset: str,
    run_cmd: SubprocessRunner,
) -> list[str]:
    """Create a Day-0 native `shape3_payloads` stand-in when the GCS prefix has zero objects."""
    valid_restricted = validate_sql_identifier(
        silver_restricted_dataset, "silver_restricted_dataset"
    )
    standin_ddl = (
        f"CREATE TABLE IF NOT EXISTS `{project_id}.{valid_restricted}.shape3_payloads` ("
        "ref_uri STRING, payload JSON, dt DATE, hr STRING"
        ") PARTITION BY dt CLUSTER BY hr "
        "OPTIONS (description = 'Day-0 stand-in table when Shape-3 GCS prefix has zero files.')"
    )
    fallback = run_cmd(
        list(bq_cmd_base),
        input=standin_ddl,
        text=True,
        capture_output=True,
        check=False,
    )
    if fallback.returncode != 0:
        detail = _clean_cli_detail(fallback.stdout, fallback.stderr)
        return [f"silver/shape3.sql#1 (stand-in): bq apply failed: {detail[:240]}"]
    return []


def _handle_batch_failure(
    batch: tuple[str, tuple[str, ...]],
    detail: str,
    bq_cmd_base: Sequence[str],
    settings: DeploySettings,
    run_cmd: SubprocessRunner,
) -> tuple[bool, list[str]]:
    """Return `(should_continue, errors)` for a failed bootstrap SQL batch."""
    batch_name, batch_labels = batch
    valid_project = settings.project_id
    silver_restricted_dataset = settings.silver_restricted_dataset
    lower_detail = detail.lower()
    if batch_name == "silver_shape3" and "without any associated files" in lower_detail:
        warnings.warn(
            f"Shape-3 GCS prefix has zero files for `{valid_project}.{silver_restricted_dataset}.shape3_payloads`; "
            "creating Day-0 native stand-in table (drop it before switching to BigLake external table).",
            RuntimeWarning,
            stacklevel=3,
        )
        standin_errs = _apply_empty_shape3_standin(
            bq_cmd_base, valid_project, silver_restricted_dataset, run_cmd
        )
        return (not standin_errs), standin_errs
    err_label = format_batch_error_label(batch_name, batch_labels)
    if batch_name == "silver_shape3" and "not an external table" in lower_detail:
        return False, [
            f"{err_label}: native stand-in table blocks BigLake external table; "
            f"drop `{valid_project}.{silver_restricted_dataset}.shape3_payloads` before re-running ({detail[:180]})"
        ]
    return False, [f"{err_label}: bq apply failed: {detail[:240]}"]


def _run_bootstrap_reauth(
    cfg: DeploySettings,
    *,
    include_gold_routines: bool,
    include_gold_views: bool,
    hooks: CliProcessHooks,
) -> list[str]:
    if cfg.mode not in ("silver", "regional-eval", "gold"):
        return []
    has_gold = cfg.mode in ("regional-eval", "gold")
    auth_map = build_silver_routine_authorizations(
        cfg,
        gold_dataset_id=cfg.dataset_id if (has_gold and include_gold_routines) else None,
    )
    view_auth_map = (
        build_gold_view_authorizations(cfg) if (has_gold and include_gold_views) else None
    )
    return _apply_dataset_routine_authorizations(
        cfg.project_id,
        auth_map,
        view_authorizations=view_auth_map,
        which_fn=hooks.which_fn,
        run_cmd=hooks.run_cmd,
    )


def apply_bootstrap_statements(
    settings: DeploySettings,
    stmts: Sequence[tuple[str, str]],
    *,
    options: BootstrapApplyOptions | None = None,
) -> list[str]:
    """Execute rendered bootstrap DDL, functions, and views sequentially, stopping on first failure."""
    cfg = settings
    eff_opts = options or BootstrapApplyOptions()
    hooks = eff_opts.hooks
    bq_bin = hooks.which_fn("bq")
    if bq_bin is None:
        raise ValueError("`bq` CLI not found on PATH; install Google Cloud SDK to use --apply.")

    if eff_opts.ensure_traces_link and cfg.mode in ("silver", "regional-eval", "gold"):
        link_errors = _ensure_observability_traces_link(
            cfg.project_id,
            location=cfg.location,
            which_fn=hooks.which_fn,
            run_cmd=hooks.run_cmd,
        )
        if link_errors:
            return link_errors

    bq_cmd_base = [
        bq_bin,
        "query",
        f"--project_id={cfg.project_id}",
        f"--location={cfg.location}",
        "--use_legacy_sql=false",
        "--format=none",
        *format_bq_job_labels(eff_opts.labels),
    ]

    batch_errors: list[str] = []
    silver_routines_applied = False
    gold_core_applied = False
    for batch_name, batch_labels, script_sql in batch_bootstrap_statements(stmts):
        proc = hooks.run_cmd(
            bq_cmd_base,
            input=script_sql,
            text=True,
            capture_output=True,
            check=False,
        )
        if proc.returncode != 0:
            detail = _clean_cli_detail(proc.stdout, proc.stderr)
            keep_going, errs = _handle_batch_failure(
                (batch_name, batch_labels),
                detail,
                bq_cmd_base,
                cfg,
                hooks.run_cmd,
            )
            if keep_going:
                continue
            batch_errors.extend(errs)
            break
        silver_routines_applied = silver_routines_applied or batch_name == "silver_routines"
        gold_core_applied = gold_core_applied or batch_name == "gold_core"

    # `CREATE OR REPLACE TABLE FUNCTION` revokes dataset routine auth in BigQuery, so re-apply only once routines exist.
    auth_errors = (
        _run_bootstrap_reauth(
            cfg,
            include_gold_routines=gold_core_applied or not batch_errors,
            include_gold_views=not batch_errors,
            hooks=hooks,
        )
        if eff_opts.apply_silver_routine_auth and (not batch_errors or silver_routines_applied)
        else []
    )
    return [*batch_errors, *auth_errors]


class BigQueryEvalBackend:
    """Cloud BigQuery adapter implementing `WarehouseEvalBackend` via an injectable `QueryRunner`."""

    def __init__(
        self,
        *,
        project_id: str,
        dataset_id: str = "agent_eval",
        mode: BootstrapMode | None = None,
        query_runner: QueryRunner | None = None,
    ) -> None:
        self.project_id = validate_sql_identifier(project_id, "project_id", allow_hyphen=True)
        self.dataset_id = validate_sql_identifier(dataset_id, "dataset_id")
        self.mode: BootstrapMode | None = mode
        self._query_runner = query_runner

    def run_query(self, sql: str) -> Sequence[Mapping[str, object]]:
        """Run a read-only query through the configured `QueryRunner`."""
        if self._query_runner is None:
            raise ValueError(
                "BigQueryEvalBackend requires an explicit query_runner callable "
                "(for CLI execution, pass `bq_cli_query_runner(project_id)` from `bq_eval.deploy.engine.bq_client`)."
            )
        return self._query_runner(sql)

    def read_summaries(
        self,
        *,
        rubric_id: str = "groundedness_4pt_v1",
        summary_view: str | None = None,
    ) -> dict[SummaryKey, SQLTraceEvalSummary]:
        """Read `(source_region, app_id)` evaluation & FinOps summaries from BigQuery views.

        Defaults to `v_agent_eval_and_finops_summary` in `gold-hub` mode and
        `v_staged_agent_eval_and_finops_summary` otherwise so BigQuery queries never hit
        unmaterialized view planner limits (`ARCH-017`). Always keys rows by `(source_region, apphub_application_id)`.
        """
        valid_rubric = validate_sql_identifier(rubric_id, "rubric_id")
        resolved_view = (
            summary_view
            if summary_view is not None
            else (
                "v_agent_eval_and_finops_summary"
                if self.mode == "gold-hub"
                else "v_staged_agent_eval_and_finops_summary"
            )
        )
        valid_view = validate_sql_identifier(resolved_view, "summary_view")
        sql = (
            f"SELECT * FROM `{self.project_id}.{self.dataset_id}.{valid_view}` "  # noqa: S608
            f"WHERE rubric_id = '{valid_rubric}' OR calibration_status = 'UNJUDGED' "
            "ORDER BY source_region, apphub_application_id"
        )
        rows = self.run_query(sql)
        selected: dict[SummaryKey, SQLTraceEvalSummary] = {}
        for raw_row in rows:
            summary = mapping_to_summary(raw_row)
            key: SummaryKey = (summary.source_region, summary.apphub_application_id)
            if summary.rubric_id == valid_rubric:
                selected[key] = summary
            elif key not in selected and summary.calibration_status == "UNJUDGED":
                selected[key] = summary.model_copy(update={"rubric_id": valid_rubric})
        return selected

    def read_hourly_burndown(
        self,
        spans: Sequence[OTelGenAISpanRecord] = (),
        *,
        prefer_staged: bool = False,
        from_time: str | None = None,
        to_time: str | None = None,
    ) -> Sequence[Mapping[str, object]]:
        """Read hourly `v_capacity_hourly_burndown_export` (or staged) rows from BigQuery."""
        _ = spans
        view_name = (
            "v_staged_capacity_hourly_burndown_export"
            if prefer_staged
            else "v_capacity_hourly_burndown_export"
        )
        predicates: list[str] = []
        norm_from = (
            _validate_iso_utc_timestamp(from_time, "from_time") if from_time is not None else None
        )
        norm_to = _validate_iso_utc_timestamp(to_time, "to_time") if to_time is not None else None
        if norm_from is not None and norm_to is not None and norm_from >= norm_to:
            raise ValueError(
                f"from_time ({norm_from}) must be strictly before to_time ({norm_to})."
            )
        if norm_from is not None:
            predicates.append(f"usage_hour >= TIMESTAMP '{norm_from}'")
        if norm_to is not None:
            predicates.append(f"usage_hour < TIMESTAMP '{norm_to}'")
        where_sql = f"WHERE {' AND '.join(predicates)} " if predicates else ""
        sql = (
            f"SELECT * FROM `{self.project_id}.{self.dataset_id}.{view_name}` "  # noqa: S608
            f"{where_sql}"
            "ORDER BY source_region, timestamp, tenant, model, finops_traffic_type, serving_traffic_type"
        )
        return self.run_query(sql)
