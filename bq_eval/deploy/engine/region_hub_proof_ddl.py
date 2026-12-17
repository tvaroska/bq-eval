"""Explicit Bronze DDL, dataset-prefix wiring, and BigQuery CLI JSON helpers for region-hub proof."""

from __future__ import annotations

import json
import re
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal

from bq_eval.core.contract.deploy_settings import (
    DeploySettings,
    default_connection_id_for_location,
)
from bq_eval.core.engine.sql_eval import validate_sql_identifier
from bq_eval.deploy.engine.bq_client import format_bq_job_labels
from bq_eval.deploy.engine.region_hub_proof_port import (
    HUB_DATASETS,
    REGION_DATASETS,
    RegionHubProofConfig,
)

_DATASET_PREFIX_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")
_SA_ID_PREFIX = "bq-eval-xfer"
_TOKEN_FLAG_RE = re.compile(r"(--oauth_access_token=)\S+")
_JSON_SEED_COLUMNS: frozenset[str] = frozenset({"payload_json", "allowed_landing_places"})
_TRANSIENT_IAM_TOKENS: tuple[str, ...] = (
    "access denied",
    "permission_denied",
    "permission denied",
    "403",
    "not found",
    "does not have",
)
_IAM_BINDING_RETRY_TOKENS: tuple[str, ...] = (
    "does not exist",
    "not found",
    "concurrent",
    "aborted",
    "404",
    "409",
)
_DEFAULT_IAM_RETRY_DELAYS_S: tuple[float, ...] = (10.0, 15.0, 20.0, 30.0, 45.0)


def is_retryable_cli_error(detail: str, tokens: Sequence[str]) -> bool:
    """Return True when sanitized CLI stderr/stdout matches a retryable propagation token."""
    lower = detail.lower()
    return any(tok in lower for tok in tokens)


def build_bq_query_cmd(  # noqa: PLR0913
    bq_bin: str,
    *,
    project_id: str,
    location: str,
    expect_json: bool,
    labels: Mapping[str, str],
    token_flags: Sequence[str] = (),
    plan_comment: str | None = None,
) -> list[str]:
    """Build deterministic `bq query` argv for live execution or `--plan` preview."""
    cmd = [
        bq_bin,
        *token_flags,
        "query",
        "--quiet",
        f"--project_id={project_id}",
        f"--location={location}",
        "--use_legacy_sql=false",
        "--format=json" if expect_json else "--format=none",
    ]
    if plan_comment is None:
        cmd.append("--max_rows=100000")
    cmd.extend(format_bq_job_labels(labels))
    if plan_comment is not None:
        cmd.append(f"# {plan_comment[:140]}")
    return cmd


def build_bq_load_cmd(
    bq_bin: str,
    *,
    project_id: str,
    location: str,
    target: str,
    source_path: str,
) -> list[str]:
    """Build deterministic `bq load` argv without `--autodetect`."""
    return [
        bq_bin,
        "load",
        "--quiet",
        f"--project_id={project_id}",
        f"--location={location}",
        "--source_format=NEWLINE_DELIMITED_JSON",
        "--noreplace",
        target,
        source_path,
    ]


def has_driver_label(raw_json: str, label_key: str, label_value: str) -> bool:
    """Return True when `gcloud ... --format=json` metadata carries the driver ownership label."""
    meta = json.loads(raw_json or "{}")
    labels = meta.get("labels", {})
    return isinstance(labels, dict) and labels.get(label_key) == label_value


def build_sa_teardown_cmds(
    gcloud_bin: str, hub_project: str, sa_email: str
) -> tuple[list[str], list[str]]:
    """Build `remove-iam-policy-binding` and `service-accounts delete` argvs for ephemeral SA teardown."""
    rm_binding = [
        gcloud_bin,
        "projects",
        "remove-iam-policy-binding",
        hub_project,
        f"--member=serviceAccount:{sa_email}",
        "--role=roles/bigquery.jobUser",
    ]
    rm_sa = [
        gcloud_bin,
        "iam",
        "service-accounts",
        "delete",
        sa_email,
        f"--project={hub_project}",
        "--quiet",
    ]
    return rm_binding, rm_sa


_BENIGN_STDOUT_PREFIXES: tuple[str, ...] = (
    "number of affected rows",
    "waiting on bqjob",
    "current status:",
    "requestsdependencywarning",
    "warnings.warn(",
    "urllib3 (",
)


def validate_dataset_prefix(prefix: str) -> str:
    """Validate an optional dataset prefix (`""` or safe BigQuery identifier prefix)."""
    cleaned = prefix.strip()
    if not cleaned:
        return ""
    if not _DATASET_PREFIX_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid dataset_prefix {prefix!r}: must be empty or match {_DATASET_PREFIX_RE.pattern}"
        )
    return cleaned


def prefixed_dataset(prefix: str, base_dataset: str) -> str:
    """Return `<prefix><base_dataset>` when `prefix` is non-empty, else `base_dataset`."""
    valid_prefix = validate_dataset_prefix(prefix)
    valid_base = validate_sql_identifier(base_dataset, "dataset_id")
    return f"{valid_prefix}{valid_base}" if valid_prefix else valid_base


def region_datasets_for(prefix: str) -> tuple[str, ...]:
    """Return the regional dataset tuple with `prefix` applied."""
    return tuple(prefixed_dataset(prefix, ds) for ds in REGION_DATASETS)


def hub_datasets_for(prefix: str) -> tuple[str, ...]:
    """Return the hub dataset tuple with `prefix` applied."""
    return tuple(prefixed_dataset(prefix, ds) for ds in HUB_DATASETS)


def deploy_settings_for(
    config: RegionHubProofConfig,
    mode: Literal["regional-eval", "gold-hub"],
) -> DeploySettings:
    """Build `DeploySettings` for `mode` with `config.dataset_prefix` wired to every dataset."""
    p = config.dataset_prefix
    if mode == "gold-hub":
        return DeploySettings(
            mode="gold-hub",
            project_id=config.hub_project,
            dataset_id=prefixed_dataset(p, "agent_eval"),
            location=config.location,
            source_region=config.source_region,
            gold_handoff_dataset=prefixed_dataset(p, "agent_eval_handoff"),
            seed_dataset_id=prefixed_dataset(p, "agent_eval_seed"),
        )
    silver_internal = prefixed_dataset(p, "silver_internal")
    loc_lower = config.location.strip().lower()
    use_publisher_path = loc_lower in {"us", "eu"}
    flash_ep = (
        f"projects/{config.region_project}/locations/{loc_lower}/publishers/google/models/gemini-3.8-flash"
        if use_publisher_path
        else "gemini-3.8-flash"
    )
    argon_ep = (
        f"projects/{config.region_project}/locations/{loc_lower}/publishers/google/models/gemini-4-argon"
        if use_publisher_path
        else "gemini-4-argon"
    )
    return DeploySettings(
        mode="regional-eval",
        project_id=config.region_project,
        dataset_id=prefixed_dataset(p, "agent_eval"),
        location=config.location,
        source_region=config.source_region,
        connection_id=default_connection_id_for_location(config.location),
        traces_dataset_id=prefixed_dataset(p, "obs_traces"),
        logs_dataset_id=prefixed_dataset(p, "obs_logs"),
        platform_traces_dataset_id=silver_internal,
        platform_logs_dataset_id=silver_internal,
        silver_internal_dataset=silver_internal,
        silver_ref_dataset=prefixed_dataset(p, "silver_ref"),
        silver_open_dataset=prefixed_dataset(p, "silver_open"),
        silver_restricted_dataset=prefixed_dataset(p, "silver_restricted"),
        gold_internal_dataset=prefixed_dataset(p, "agent_eval_internal"),
        gold_handoff_dataset=prefixed_dataset(p, "agent_eval_handoff"),
        seed_dataset_id=prefixed_dataset(p, "agent_eval_seed"),
        flash_judge_endpoint=flash_ep,
        argon_judge_endpoint=argon_ep,
        rap_grantee=config.rap_grantee,
        rap_admin_grantee=(
            config.rap_grantee if config.rap_grantee != "allAuthenticatedUsers" else ""
        ),
    )


def build_bronze_table_ddl_statements(
    project_id: str,
    settings: DeploySettings,
) -> tuple[tuple[str, str], ...]:
    """Return explicit BigQuery DDL for `_AllSpans` and `_AllLogs` matching `sql/silver/*.sql`."""
    valid_project = validate_sql_identifier(project_id, "project_id", allow_hyphen=True)
    traces_ds = validate_sql_identifier(settings.traces_dataset_id, "traces_dataset_id")
    logs_ds = validate_sql_identifier(settings.logs_dataset_id, "logs_dataset_id")

    all_spans_ddl = (
        f"CREATE TABLE IF NOT EXISTS `{valid_project}.{traces_ds}._AllSpans` (\n"
        "  trace_id STRING,\n"
        "  span_id STRING,\n"
        "  parent_span_id STRING,\n"
        "  trace_state STRING,\n"
        "  name STRING,\n"
        "  kind INT64,\n"
        "  start_time TIMESTAMP,\n"
        "  end_time TIMESTAMP,\n"
        "  duration_nano INT64,\n"
        "  receive_time TIMESTAMP,\n"
        "  attributes JSON,\n"
        "  status STRUCT<code INT64, message STRING>,\n"
        "  events ARRAY<STRUCT<time TIMESTAMP, name STRING, attributes JSON>>,\n"
        "  links ARRAY<STRUCT<trace_id STRING, span_id STRING, trace_state STRING, attributes JSON>>,\n"
        "  resource STRUCT<attributes JSON>,\n"
        "  instrumentation_scope STRUCT<name STRING, version STRING>\n"
        ")\n"
        "PARTITION BY DATE(start_time)\n"
        "CLUSTER BY trace_id, span_id;"
    )
    all_logs_ddl = (
        f"CREATE TABLE IF NOT EXISTS `{valid_project}.{logs_ds}._AllLogs` (\n"
        "  insert_id STRING,\n"
        "  timestamp TIMESTAMP,\n"
        "  receive_timestamp TIMESTAMP,\n"
        "  log_id STRING,\n"
        "  log_name STRING,\n"
        "  trace STRING,\n"
        "  span_id STRING,\n"
        "  labels JSON,\n"
        "  json_payload JSON,\n"
        "  otel JSON\n"
        ")\n"
        "PARTITION BY DATE(timestamp)\n"
        "CLUSTER BY log_id, trace, span_id;"
    )
    return (
        (f"{traces_ds}._AllSpans", all_spans_ddl),
        (f"{logs_ds}._AllLogs", all_logs_ddl),
    )


def normalize_bq_seed_row(row: Mapping[str, object]) -> dict[str, object]:
    """Normalize JSON-typed columns from JSON strings to native Python objects for `bq load`."""
    normalized: dict[str, object] = {}
    for key, val in row.items():
        if key in _JSON_SEED_COLUMNS and isinstance(val, str):
            stripped = val.strip()
            normalized[key] = json.loads(stripped) if stripped else None
        else:
            normalized[key] = val
    return normalized


def parse_bq_json_output(raw_stdout: str) -> list[dict[str, object]]:
    """Parse JSON list output from `bq query --format=json`, ignoring warning prefixes and script chatter."""
    raw = raw_stdout.strip()
    if not raw:
        return []
    kept = [
        line
        for line in raw.splitlines()
        if line.strip() and not any(tok in line.lower() for tok in _BENIGN_STDOUT_PREFIXES)
    ]
    candidate = "\n".join(kept).strip()
    if not candidate:
        return []
    decoder = json.JSONDecoder()
    idx = 0
    last_rows: list[dict[str, object]] = []
    while idx < len(candidate):
        bracket = candidate.find("[", idx)
        if bracket == -1:
            break
        try:
            obj, end = decoder.raw_decode(candidate, bracket)
        except json.JSONDecodeError:
            idx = bracket + 1
            continue
        if isinstance(obj, list):
            rows = [dict(r) for r in obj if isinstance(r, Mapping)]
            if rows or not last_rows:
                last_rows = rows
        idx = end
    return last_rows


def redact_cmd(cmd: Sequence[str], *, secret_values: Sequence[str] = ()) -> str:
    """Render CLI argv as a space-joined string with OAuth tokens and caller accounts redacted."""
    redacted: list[str] = []
    for part in cmd:
        cleaned = _TOKEN_FLAG_RE.sub(r"\1<REDACTED_TOKEN>", part)
        for secret in secret_values:
            if secret and secret in cleaned:
                cleaned = cleaned.replace(secret, "<REDACTED_ACCOUNT>")
        redacted.append(cleaned)
    return " ".join(redacted)


def parse_bq_json_object(raw_stdout: str) -> dict[str, object]:
    """Parse JSON object output from `bq show --format=prettyjson`, ignoring warning prefixes."""
    raw = raw_stdout.strip()
    if not raw:
        return {}
    candidate = raw
    if not candidate.startswith("{"):
        brace_idx = candidate.find("{")
        if brace_idx == -1:
            return {}
        candidate = candidate[brace_idx:]
    parsed = json.loads(candidate)
    return dict(parsed) if isinstance(parsed, dict) else {}


def sanitized_cli_error(proc: subprocess.CompletedProcess[str]) -> str:
    """Return a bounded 300-char CLI error snippet combining stdout and filtered stderr."""
    filtered_stderr = "\n".join(
        line
        for line in (proc.stderr or "").splitlines()
        if line.strip() and not any(tok in line.lower() for tok in _BENIGN_STDOUT_PREFIXES)
    ).strip()
    stdout_text = (proc.stdout or "").strip()
    parts = [p for p in (stdout_text, filtered_stderr) if p]
    text = "\n".join(parts) if parts else (proc.stderr or "").strip()
    return text[:300]


def sa_id_for_run(run_id: str) -> str:
    """Return a valid GCP service-account ID derived from `run_id`."""
    cleaned = re.sub(r"[^a-z0-9-]", "-", run_id.lower()).strip("-")[:12] or "proof"
    return f"{_SA_ID_PREFIX}-{cleaned}"


def bucket_name_for_run(hub_project: str, run_id: str) -> str:
    """Return a deterministic ephemeral GCS bucket name derived from `(hub_project, run_id)`."""
    proj = re.sub(r"[^a-z0-9-]", "-", hub_project.lower()).strip("-")[:32]
    suffix = re.sub(r"[^a-z0-9-]", "-", run_id.lower()).strip("-")[:12] or "proof"
    return f"bq-eval-bridge-{proj}-{suffix}"


def build_dataset_acl_payload(
    meta: Mapping[str, object],
    sa_email: str,
    role: str,
) -> dict[str, object]:
    """Merge `(role, userByEmail=sa_email)` into a BigQuery dataset metadata ACL payload."""
    raw_access = meta.get("access", [])
    access = list(raw_access) if isinstance(raw_access, list) else []
    entry = {"role": role, "userByEmail": sa_email}
    if entry not in access:
        access.append(entry)
    payload: dict[str, object] = {"access": access}
    etag = meta.get("etag")
    if isinstance(etag, str) and etag:
        payload["etag"] = etag
    return payload


def write_temp_json_file(payload: Mapping[str, object]) -> Path:
    """Write a JSON object to a temporary `.json` file and return its path."""
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", encoding="utf-8", delete=False
    ) as tmp:
        json.dump(payload, tmp)
        return Path(tmp.name)


def write_temp_seed_jsonl(rows: Sequence[Mapping[str, object]]) -> Path:
    """Write normalized BigQuery seed rows to a temporary `.jsonl` file and return its path."""
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".jsonl", encoding="utf-8", delete=False
    ) as tmp:
        for row in rows:
            tmp.write(json.dumps(normalize_bq_seed_row(row)) + "\n")
        return Path(tmp.name)


def build_unit_entitlements_seed_sql(project_id: str, dataset_prefix: str) -> str:
    """Return `INSERT` SQL granting the active `SESSION_USER()` full proof-unit entitlements."""
    valid_project = validate_sql_identifier(project_id, "project_id", allow_hyphen=True)
    silver_internal = prefixed_dataset(dataset_prefix, "silver_internal")
    return (
        f"INSERT INTO `{valid_project}.{silver_internal}.unit_entitlements` "  # noqa: S608
        "(principal_email, business_unit, tenant_id) "
        "VALUES (SESSION_USER(), 'retail', '*'), (SESSION_USER(), '__unowned__', '*');"
    )
