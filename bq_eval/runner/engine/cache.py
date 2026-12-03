"""Content-addressed pure-JSON and SQLite disk cache for `OfflineSqlRunner` (`T-23`)."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
from dataclasses import dataclass
from pathlib import Path

import sqlglot

_ENGINE_FP_CACHE: list[str] = []
_DISABLED_ENV_VALUES: frozenset[str] = frozenset({"", "0", "off", "false", "none"})
_CACHE_SCHEMA_VERSION = "v1"

PreparedStage = tuple[str, str, str, frozenset[str]]

TRACE_INTEGER_COLUMNS: frozenset[str] = frozenset(
    {
        "dropped_attributes_count",
        "dropped_events_count",
        "dropped_links_count",
        "duration_nano",
        "end_time_unix_nano",
        "kind",
        "receive_time_unix_nano",
        "severity_number",
        "start_time_unix_nano",
        "storage_bytes",
    }
)
NESTED_INTEGER_PATHS: frozenset[tuple[str, ...]] = frozenset(
    {
        ("status", "code"),
        ("events", "dropped_attributes_count"),
        ("events", "time_unix_nano"),
        ("links", "dropped_attributes_count"),
    }
)
TIMESTAMP_COLUMNS: frozenset[str] = frozenset(
    {
        "approved_expires_at",
        "created_at",
        "effective_end",
        "effective_from",
        "effective_start",
        "effective_to",
        "end_time",
        "evaluated_at",
        "event_time",
        "labeled_at",
        "minute_utc",
        "receive_time",
        "receive_timestamp",
        "request_time",
        "snapshot_time",
        "start_time",
        "timestamp",
        "updated_at",
    }
)
NESTED_TIMESTAMP_PATHS: frozenset[tuple[str, ...]] = frozenset({("events", "time")})


@dataclass(frozen=True)
class DiskTemplateMetadata:
    """Pure-JSON metadata paired with a cached SQLite warehouse template file."""

    db_path: Path
    table_columns: dict[str, tuple[str, ...]]
    ddl_table_columns: dict[str, tuple[str, ...]]
    registry_fingerprint: str


def runner_engine_fingerprint() -> str:
    """Return a deterministic SHA-256 over runner engine modules, the SQL renderer and `sqlglot` version."""
    if _ENGINE_FP_CACHE:
        return _ENGINE_FP_CACHE[0]
    engine_dir = Path(__file__).resolve().parent
    h = hashlib.sha256()
    h.update(_CACHE_SCHEMA_VERSION.encode("utf-8"))
    h.update(b"\0")
    h.update(str(getattr(sqlglot, "__version__", "unknown")).encode("utf-8"))
    # The renderer decides the text the runner registers, so a change there must drop the caches too.
    core_engine_dir = engine_dir.parents[1] / "core" / "engine"
    renderer_sources = [
        core_engine_dir / name for name in ("sql_eval.py", "sql_render.py", "sql_text.py")
    ]
    for py_path in (*sorted(engine_dir.glob("*.py")), *renderer_sources):
        h.update(b"\0")
        h.update(py_path.name.encode("utf-8"))
        h.update(b"\0")
        h.update(py_path.read_bytes())
    fp = h.hexdigest()[:24]
    _ENGINE_FP_CACHE.append(fp)
    return fp


def resolve_cache_dir() -> Path | None:
    """Resolve the writable runner cache directory, or `None` if explicitly disabled."""
    raw = os.environ.get("BQ_EVAL_RUNNER_CACHE_DIR")
    if raw is not None:
        cleaned = raw.strip()
        if cleaned.lower() in _DISABLED_ENV_VALUES:
            return None
        return Path(cleaned)
    uid = str(os.getuid()) if hasattr(os, "getuid") else "default"
    return Path(tempfile.gettempdir()) / f"bq_eval_runner_cache_{uid}"


def _atomic_write_text(target: Path, payload: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    try:
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, target)
    except OSError:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def _stage_cache_path(
    cache_dir: Path,
    registry_fp: str,
    default_dataset: str | None,
    sql: str,
) -> Path:
    key = hashlib.sha256(
        f"{runner_engine_fingerprint()}\0{registry_fp}\0{default_dataset or ''}\0{sql}".encode()
    ).hexdigest()[:32]
    return cache_dir / "stages" / f"{key}.json"


def _parse_staged_payload(data: object) -> tuple[tuple[PreparedStage, ...], str] | None:
    if not isinstance(data, dict):
        return None
    raw_stages = data.get("stages")
    sqlite_sql = data.get("sqlite_sql")
    if not isinstance(raw_stages, list) or not isinstance(sqlite_sql, str):
        return None
    stages: list[PreparedStage] = []
    for item in raw_stages:
        if not isinstance(item, list) or len(item) != 4:
            return None
        stage_name, drop_sql, create_sql, deps = item
        if (
            not isinstance(stage_name, str)
            or not isinstance(drop_sql, str)
            or not isinstance(create_sql, str)
            or not isinstance(deps, list)
            or not all(isinstance(d, str) for d in deps)
        ):
            return None
        stages.append((stage_name, drop_sql, create_sql, frozenset(deps)))
    return tuple(stages), sqlite_sql


def load_staged_query(
    registry_fp: str,
    default_dataset: str | None,
    sql: str,
) -> tuple[tuple[PreparedStage, ...], str] | None:
    """Load transpiled SQLite stages and root query from pure-JSON disk cache."""
    cache_dir = resolve_cache_dir()
    if cache_dir is None:
        return None
    path = _stage_cache_path(cache_dir, registry_fp, default_dataset, sql)
    try:
        if not path.is_file():
            return None
        return _parse_staged_payload(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, ValueError):
        return None


def save_staged_query(
    registry_fp: str,
    default_dataset: str | None,
    sql: str,
    prepared_stages: tuple[PreparedStage, ...],
    sqlite_sql: str,
) -> None:
    """Persist transpiled SQLite stages and root query as atomic pure JSON."""
    cache_dir = resolve_cache_dir()
    if cache_dir is None:
        return
    path = _stage_cache_path(cache_dir, registry_fp, default_dataset, sql)
    payload = json.dumps(
        {
            "stages": [
                [stage_name, drop_sql, create_sql, sorted(deps)]
                for stage_name, drop_sql, create_sql, deps in prepared_stages
            ],
            "sqlite_sql": sqlite_sql,
        },
        separators=(",", ":"),
    )
    _atomic_write_text(path, payload)


def compute_sql_tree_fingerprint(
    sql_dir: Path,
    boot_files: tuple[str, ...],
    params: dict[str, str],
) -> str:
    """Hash engine version, ordered SQL sources, and template parameters."""
    h = hashlib.sha256()
    h.update(runner_engine_fingerprint().encode("utf-8"))
    for k, v in sorted(params.items()):
        h.update(b"\0")
        h.update(f"{k}={v}".encode())
    for rel in boot_files:
        h.update(b"\0")
        h.update(rel.encode("utf-8"))
        h.update(b"\0")
        h.update((sql_dir / rel).read_bytes())
    return h.hexdigest()[:32]


def load_warehouse_template_disk(template_fp: str) -> DiskTemplateMetadata | None:
    """Load pre-seeded SQLite template metadata if both `.sqlite` and `.json` exist."""
    cache_dir = resolve_cache_dir()
    if cache_dir is None:
        return None
    base = cache_dir / "templates" / template_fp
    db_path = base.with_suffix(".sqlite")
    meta_path = base.with_suffix(".json")
    try:
        if not (db_path.is_file() and meta_path.is_file()):
            return None
        raw = json.loads(meta_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        tc_raw = raw.get("table_columns")
        dtc_raw = raw.get("ddl_table_columns")
        reg_fp = raw.get("registry_fingerprint")
        if (
            not isinstance(tc_raw, dict)
            or not isinstance(dtc_raw, dict)
            or not isinstance(reg_fp, str)
        ):
            return None
        table_columns = {str(k): tuple(str(c) for c in v) for k, v in tc_raw.items()}
        ddl_table_columns = {str(k): tuple(str(c) for c in v) for k, v in dtc_raw.items()}
        return DiskTemplateMetadata(
            db_path=db_path,
            table_columns=table_columns,
            ddl_table_columns=ddl_table_columns,
            registry_fingerprint=reg_fp,
        )
    except (OSError, ValueError, TypeError):
        return None


def save_warehouse_template_disk(
    template_fp: str,
    conn: sqlite3.Connection,
    table_columns: dict[str, tuple[str, ...]],
    ddl_table_columns: dict[str, tuple[str, ...]],
    registry_fingerprint: str,
) -> None:
    """Atomically save a pre-seeded SQLite template DB and pure-JSON column metadata."""
    cache_dir = resolve_cache_dir()
    if cache_dir is None:
        return
    base = cache_dir / "templates" / template_fp
    db_path = base.with_suffix(".sqlite")
    meta_path = base.with_suffix(".json")
    tmp_db = db_path.with_name(f".{db_path.name}.{os.getpid()}.tmp")
    try:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        disk_conn = sqlite3.connect(str(tmp_db))
        try:
            conn.backup(disk_conn)
        finally:
            disk_conn.close()
        os.replace(tmp_db, db_path)
    except (OSError, sqlite3.Error):
        try:
            tmp_db.unlink(missing_ok=True)
        except OSError:
            pass
        return
    payload = json.dumps(
        {
            "table_columns": {k: list(v) for k, v in table_columns.items()},
            "ddl_table_columns": {k: list(v) for k, v in ddl_table_columns.items()},
            "registry_fingerprint": registry_fingerprint,
        },
        separators=(",", ":"),
    )
    _atomic_write_text(meta_path, payload)
