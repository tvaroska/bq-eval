"""Asynchronous Hive-partitioned Shape-3 upload hook and RFC 8785 tool-args hasher."""

from __future__ import annotations

import json
import logging
import os
import queue
import re
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from bq_eval.core.engine.jcs import jcs_tool_args_sha256
from bq_eval.upload.contract.hook import (
    PayloadProfile,
    ReferenceUploadConfig,
    UploadFormat,
    UploadMetrics,
)

_SAFE_RECORD_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_LOGGER = logging.getLogger(__name__)


class AuditEnqueueError(RuntimeError):
    """Raised when `regulated_worm` enqueue fails closed because the bounded queue is full."""


class AuditWriteError(RuntimeError):
    """Raised when `regulated_worm` storage delivery fails or leaves unwritten audit records."""


class StorageWriter(Protocol):
    """Port for writing one Hive-partitioned Shape-3 record object to storage."""

    supports_parquet: bool

    def write_record(self, ref_uri: str, serialized_line: str) -> None:
        """Persist one serialized BigLake row for `ref_uri`."""


class LocalDirectoryStorageWriter:
    """Adapter writing Hive-partitioned JSONL files under a local root directory."""

    supports_parquet: bool = False

    def __init__(self, root_dir: Path, *, base_path: str) -> None:
        self.root_dir = root_dir
        self.base_prefix = base_path.rstrip("/") + "/"
        self.written_paths: list[Path] = []

    def write_record(self, ref_uri: str, serialized_line: str) -> None:
        if not ref_uri.startswith(self.base_prefix):
            raise ValueError(f"ref_uri {ref_uri!r} does not start with {self.base_prefix!r}")
        rel = ref_uri[len(self.base_prefix) :]
        target = (self.root_dir / rel).resolve()
        root_resolved = self.root_dir.resolve()
        if not target.is_relative_to(root_resolved):
            raise ValueError(f"Escaping target path: {rel!r}")
        target.parent.mkdir(parents=True, exist_ok=True)
        payload_text = serialized_line + "\n"
        try:
            with target.open("x", encoding="utf-8") as fh:
                fh.write(payload_text)
        except FileExistsError:
            if target.is_file() and target.read_text(encoding="utf-8") == payload_text:
                return
            raise
        self.written_paths.append(target)


def compute_execution_args_sha256(tool_name: str, arguments: object) -> str | None:
    """Compute execution-time RFC 8785 JCS SHA-256 of `{\"tool_name\": ..., \"args\": ...}` (`ADR-041`)."""
    return jcs_tool_args_sha256(tool_name, arguments)


def hive_partition_uri(
    base_path: str,
    timestamp_utc: datetime,
    record_id: str,
    *,
    upload_format: UploadFormat = "jsonl",
) -> tuple[str, str, str]:
    """Build `(dt, hr, ref_uri)` under Hive `dt=YYYY-MM-DD/hr=HH/` layout (`specs/shapes.md`)."""
    if not _SAFE_RECORD_ID_RE.fullmatch(record_id):
        raise ValueError(f"Unsafe record_id: {record_id!r}")
    if timestamp_utc.tzinfo is None or timestamp_utc.utcoffset() is None:
        raise ValueError("timestamp_utc must be timezone-aware (UTC or explicit offset).")
    ts = timestamp_utc.astimezone(UTC)
    dt = ts.strftime("%Y-%m-%d")
    hr = ts.strftime("%H")
    ext = "parquet" if upload_format == "parquet" else "jsonl"
    prefix = base_path.rstrip("/")
    ref_uri = f"{prefix}/dt={dt}/hr={hr}/{record_id}.{ext}"
    return dt, hr, ref_uri


@dataclass(frozen=True)
class _QueuedItem:
    ref_uri: str
    serialized_line: str
    is_regulated: bool = False


class AsyncReferenceUploadHook:
    """Bounded async Shape-3 upload hook with Hive partitioning, drop counters, and WORM fail-closed."""

    def __init__(
        self,
        config: ReferenceUploadConfig,
        writer: StorageWriter,
        *,
        start_worker: bool = True,
        on_write_error: Callable[[str, Exception], None] | None = None,
    ) -> None:
        if config.upload_format == "parquet" and not writer.supports_parquet:
            raise ValueError(
                "upload_format='parquet' requires a Parquet-capable StorageWriter adapter "
                "(default JSONL writers cannot emit binary Parquet files)."
            )
        self.config = config
        self._writer = writer
        self._on_write_error = on_write_error
        self._queue: queue.Queue[_QueuedItem] = queue.Queue(maxsize=config.max_queue_size)
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._stop_event = threading.Event()
        self._pending = 0
        self._enqueued = 0
        self._written = 0
        self._dropped_queue_full = 0
        self._write_errors = 0
        self._fail_closed_rejections = 0
        self._regulated_enqueued = 0
        self._regulated_written = 0
        self._regulated_pending = 0
        self._regulated_write_errors = 0
        self._last_write_error: tuple[str, Exception] | None = None
        self._closed = False
        self._worker: threading.Thread | None = None
        if start_worker:
            self._worker = threading.Thread(
                target=self._run_worker,
                name="bq-eval-shape3-uploader",
                daemon=(config.payload_profile != "regulated_worm"),
            )
            self._worker.start()

    def _deliver_item(self, item: _QueuedItem) -> None:
        max_attempts = self.config.max_write_retries + 1
        backoff = self.config.retry_backoff_sec
        last_exc: Exception | None = None
        for attempt in range(max_attempts):
            try:
                self._writer.write_record(item.ref_uri, item.serialized_line)
                last_exc = None
                break
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if attempt + 1 < max_attempts and backoff > 0.0:
                    time.sleep(backoff)
        if last_exc is not None:
            with self._lock:
                self._write_errors += 1
                self._regulated_write_errors += int(item.is_regulated)
                self._last_write_error = (item.ref_uri, last_exc)
            if self._on_write_error is not None:
                try:
                    self._on_write_error(item.ref_uri, last_exc)
                except Exception as cb_exc:  # noqa: BLE001
                    _LOGGER.debug("on_write_error callback failed for %s: %s", item.ref_uri, cb_exc)
        else:
            with self._lock:
                self._written += 1
                self._regulated_written += int(item.is_regulated)

    def _run_worker(self) -> None:
        while not self._stop_event.is_set() or not self._queue.empty():
            try:
                item = self._queue.get(timeout=0.05)
            except queue.Empty:
                continue
            try:
                self._deliver_item(item)
            finally:
                with self._cond:
                    self._pending = max(0, self._pending - 1)
                    self._regulated_pending = max(
                        0, self._regulated_pending - int(item.is_regulated)
                    )
                    if self._pending == 0:
                        self._cond.notify_all()
                self._queue.task_done()

    def enqueue(
        self,
        record_id: str,
        payload: object,
        *,
        timestamp_utc: datetime | None = None,
        payload_profile: PayloadProfile | None = None,
    ) -> str:
        """Enqueue one payload off the hot path and return its Hive `ref_uri`."""
        ts = timestamp_utc or datetime.now(UTC)
        dt, hr, ref_uri = hive_partition_uri(
            self.config.base_path,
            ts,
            record_id,
            upload_format=self.config.upload_format,
        )
        row_obj = {"ref_uri": ref_uri, "payload": payload}
        serialized = json.dumps(
            row_obj,
            separators=(",", ":"),
            sort_keys=True,
            ensure_ascii=False,
            allow_nan=False,
        )
        effective_profile = payload_profile or self.config.payload_profile
        is_regulated = effective_profile == "regulated_worm"
        item = _QueuedItem(ref_uri=ref_uri, serialized_line=serialized, is_regulated=is_regulated)
        with self._lock:
            if self._closed or self._worker is None:
                if is_regulated:
                    self._fail_closed_rejections += 1
                    raise AuditEnqueueError(
                        f"Shape-3 regulated_worm uploader unavailable (closed={self._closed}) "
                        f"for dt={dt}/hr={hr} ref={ref_uri}"
                    )
                if self._closed:
                    self._dropped_queue_full += 1
                    return ref_uri
            try:
                self._queue.put_nowait(item)
            except queue.Full as exc:
                if is_regulated:
                    self._fail_closed_rejections += 1
                    raise AuditEnqueueError(
                        f"Shape-3 regulated_worm audit queue full ({self.config.max_queue_size}) "
                        f"for dt={dt}/hr={hr} ref={ref_uri}"
                    ) from exc
                self._dropped_queue_full += 1
                return ref_uri
            self._enqueued += 1
            self._pending += 1
            if is_regulated:
                self._regulated_enqueued += 1
                self._regulated_pending += 1
        return ref_uri

    def flush(self, *, timeout_sec: float = 5.0) -> bool:
        """Wait for queued writes to drain; fails closed in `regulated_worm` on write errors or timeout."""
        deadline = time.monotonic() + max(0.0, timeout_sec)
        with self._cond:
            while self._pending > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    if (
                        self.config.payload_profile == "regulated_worm"
                        or self._regulated_pending > 0
                    ):
                        raise AuditWriteError(
                            f"Shape-3 regulated_worm flush timed out with {self._pending} pending items."
                        )
                    return False
                self._cond.wait(timeout=remaining)
            if self._write_errors > 0:
                if (
                    self.config.payload_profile == "regulated_worm"
                    or self._regulated_write_errors > 0
                ):
                    detail = (
                        f"{self._last_write_error[0]}: {self._last_write_error[1]}"
                        if self._last_write_error is not None
                        else "storage write error"
                    )
                    raise AuditWriteError(
                        f"Shape-3 regulated_worm delivery failed ({self._write_errors} write error(s); "
                        f"last={detail})."
                    )
                return False
            return True

    def metrics(self) -> UploadMetrics:
        """Return a snapshot of explicit enqueue, write, drop, error, and fail-closed counters."""
        with self._lock:
            return UploadMetrics(
                enqueued=self._enqueued,
                written=self._written,
                dropped_queue_full=self._dropped_queue_full,
                write_errors=self._write_errors,
                fail_closed_rejections=self._fail_closed_rejections,
            )

    def close(self, *, timeout_sec: float = 5.0) -> UploadMetrics:
        """Drain pending items, stop the background worker without deadlocking, and enforce WORM delivery."""
        worker: threading.Thread | None
        with self._lock:
            if self._closed:
                return UploadMetrics(
                    enqueued=self._enqueued,
                    written=self._written,
                    dropped_queue_full=self._dropped_queue_full,
                    write_errors=self._write_errors,
                    fail_closed_rejections=self._fail_closed_rejections,
                )
            self._closed = True
            worker = self._worker
        flush_exc: AuditWriteError | None = None
        if worker is not None:
            try:
                self.flush(timeout_sec=timeout_sec)
            except AuditWriteError as exc:
                flush_exc = exc
            finally:
                self._stop_event.set()
                worker.join(timeout=timeout_sec)
        if flush_exc is not None:
            raise flush_exc
        snap = self.metrics()
        with self._lock:
            reg_incomplete = (
                self._regulated_write_errors > 0
                or self._regulated_written < self._regulated_enqueued
            )
        if (
            self.config.payload_profile == "regulated_worm"
            and (snap.write_errors > 0 or snap.written < snap.enqueued)
        ) or reg_incomplete:
            raise AuditWriteError(
                f"Shape-3 regulated_worm close incomplete "
                f"(enqueued={snap.enqueued}, written={snap.written}, write_errors={snap.write_errors})."
            )
        return snap


def build_completion_hook_from_env(
    writer: StorageWriter,
    env: Mapping[str, str] | None = None,
    *,
    payload_profile: PayloadProfile = "ephemeral_sample",
    max_queue_size: int = 1024,
) -> AsyncReferenceUploadHook:
    """Instantiate the reference hook from the three OTel GenAI upload environment settings."""
    source = os.environ if env is None else env
    base_path = source.get("OTEL_INSTRUMENTATION_GENAI_UPLOAD_BASE_PATH", "").strip()
    raw_fmt = source.get("OTEL_INSTRUMENTATION_GENAI_UPLOAD_FORMAT", "jsonl").strip().lower()
    if raw_fmt == "":
        raw_fmt = "jsonl"
    if raw_fmt not in ("jsonl", "parquet"):
        raise ValueError(
            f"Unsupported OTEL_INSTRUMENTATION_GENAI_UPLOAD_FORMAT: {raw_fmt!r} "
            "(expected 'jsonl' or 'parquet')."
        )
    upload_format: UploadFormat = "parquet" if raw_fmt == "parquet" else "jsonl"
    config = ReferenceUploadConfig(
        base_path=base_path,
        upload_format=upload_format,
        max_queue_size=max_queue_size,
        payload_profile=payload_profile,
    )
    return AsyncReferenceUploadHook(config=config, writer=writer)
