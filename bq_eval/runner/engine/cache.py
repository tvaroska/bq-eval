"""Content-addressed pure-JSON and SQLite disk cache for `OfflineSqlRunner`."""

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
class _DiskTemplateMetadata:
    """Pure-JSON metadata paired with a cached SQLite warehouse template file."""

    db_path: Path
    table_columns: dict[str, tuple[str, ...]]
    ddl_table_columns: dict[str, tuple[str, ...]]
    registry_fingerprint: str


def _engine_fingerprint_sources(pkg_root: Path) -> tuple[Path, ...]:
    """Return every source file under `bq_eval/` that affects rendered SQL, order, execution, or validation."""
    core_contract = pkg_root / "core" / "contract"
    core_engine = pkg_root / "core" / "engine"
    runner_engine = pkg_root / "runner" / "engine"
    explicit = (
        pkg_root / "__init__.py",
        core_contract / "deploy_settings.py",
        core_contract / "handoff.py",
        core_contract / "sql_manifest.py",
        core_engine / "handoff_schema.py",
        core_engine / "jcs.py",
        core_engine / "manifest_validator.py",
        core_engine / "resources.py",
        core_engine / "sql_eval.py",
        core_engine / "sql_read_set.py",
        core_engine / "sql_render.py",
        core_engine / "sql_text.py",
        pkg_root / "runner" / "contract" / "spec.py",
    )
    return (*explicit, *sorted(runner_engine.glob("*.py")))


def _compute_runner_engine_fingerprint(pkg_root: Path | None = None) -> str:
    """Compute a 24-char SHA-256 over runner modules, renderer/manifest/settings sources, and `sqlglot`.

    Takes an optional `pkg_root` (defaults to the installed `bq_eval` package root) so tests can
    verify cache invalidation against mutated copies. Raises `OSError` if a required source is missing.
    """
    resolved_root = pkg_root if pkg_root is not None else Path(__file__).resolve().parents[2]
    h = hashlib.sha256()
    h.update(_CACHE_SCHEMA_VERSION.encode("utf-8"))
    h.update(b"\0")
    h.update(str(getattr(sqlglot, "__version__", "unknown")).encode("utf-8"))
    for py_path in _engine_fingerprint_sources(resolved_root):
        h.update(b"\0")
        h.update(py_path.relative_to(resolved_root).as_posix().encode("utf-8"))
        h.update(b"\0")
        h.update(py_path.read_bytes())
    return h.hexdigest()[:24]


def _runner_engine_fingerprint() -> str:
    """Return a cached deterministic SHA-256 over runner, renderer, manifest, settings, and `sqlglot`."""
    if _ENGINE_FP_CACHE:
        return _ENGINE_FP_CACHE[0]
    fp = _compute_runner_engine_fingerprint()
    _ENGINE_FP_CACHE.append(fp)
    return fp


def _resolve_cache_dir() -> Path | None:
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
        f"{_runner_engine_fingerprint()}\0{registry_fp}\0{default_dataset or ''}\0{sql}".encode()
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
    cache_dir = _resolve_cache_dir()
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
    cache_dir = _resolve_cache_dir()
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
    h.update(_runner_engine_fingerprint().encode("utf-8"))
    for k, v in sorted(params.items()):
        h.update(b"\0")
        h.update(f"{k}={v}".encode())
    for rel in boot_files:
        h.update(b"\0")
        h.update(rel.encode("utf-8"))
        h.update(b"\0")
        h.update((sql_dir / rel).read_bytes())
    return h.hexdigest()[:32]


def load_warehouse_template_disk(template_fp: str) -> _DiskTemplateMetadata | None:
    """Load pre-seeded SQLite template metadata if both `.sqlite` and `.json` exist."""
    cache_dir = _resolve_cache_dir()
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
        return _DiskTemplateMetadata(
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
    cache_dir = _resolve_cache_dir()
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


def compute_manifest_validation_fingerprint(sql_dir: Path) -> str:
    """Hash engine/validator sources plus every `.sql`, `.tpl`, and outward schema JSON under `sql_dir`.

    Takes `sql_dir`. Returns a 32-char SHA-256 hex digest covering every input that
    `validate_manifest_invariants` inspects. Raises `OSError` if a discovered file cannot be read.
    """
    h = hashlib.sha256()
    h.update(_runner_engine_fingerprint().encode("utf-8"))
    outward_dir = sql_dir / "gold" / "schema" / "outward"
    files = sorted(
        {
            *sql_dir.rglob("*.sql"),
            *sql_dir.rglob("*.tpl"),
            *(outward_dir.glob("*.json") if outward_dir.is_dir() else ()),
        },
        key=lambda p: p.relative_to(sql_dir).as_posix(),
    )
    for path in files:
        h.update(b"\0")
        h.update(path.relative_to(sql_dir).as_posix().encode("utf-8"))
        h.update(b"\0")
        h.update(path.read_bytes())
    return h.hexdigest()[:32]


def is_manifest_validation_cached(manifest_fp: str) -> bool:
    """Return True if `manifest_fp` has a recorded pass marker in the runner disk cache."""
    cache_dir = _resolve_cache_dir()
    if cache_dir is None:
        return False
    marker = cache_dir / "manifest" / f"{manifest_fp}.json"
    try:
        if not marker.is_file():
            return False
        data = json.loads(marker.read_text(encoding="utf-8"))
        return isinstance(data, dict) and data.get("ok") is True
    except (OSError, ValueError):
        return False


def save_manifest_validation_cached(manifest_fp: str) -> None:
    """Persist a pass marker for `manifest_fp` in the runner disk cache (never called on failure)."""
    cache_dir = _resolve_cache_dir()
    if cache_dir is None:
        return
    marker = cache_dir / "manifest" / f"{manifest_fp}.json"
    _atomic_write_text(marker, '{"ok":true}')
