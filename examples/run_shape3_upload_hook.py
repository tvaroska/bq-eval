"""Runnable offline example of the Shape-3 asynchronous reference upload hook (`bq_eval.upload`)."""

from __future__ import annotations

import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from bq_eval.upload.contract.hook import ReferenceUploadConfig
from bq_eval.upload.engine.hook import (
    AsyncReferenceUploadHook,
    AuditEnqueueError,
    AuditWriteError,
    LocalDirectoryStorageWriter,
    StorageWriter,
    build_completion_hook_from_env,
    compute_execution_args_sha256,
    hive_partition_uri,
)


def _run_upload_demo(writer: StorageWriter, base_path: str) -> dict[str, object]:
    ts = datetime(2026, 11, 26, 14, 30, tzinfo=UTC)
    dt, hr, expected_uri = hive_partition_uri(base_path, ts, "turn-001", upload_format="jsonl")
    args_sha = compute_execution_args_sha256("lookup_policy", {"policy_id": "POL-42"})
    hook = build_completion_hook_from_env(
        writer,
        env={
            "OTEL_INSTRUMENTATION_GENAI_UPLOAD_BASE_PATH": base_path,
            "OTEL_INSTRUMENTATION_GENAI_UPLOAD_FORMAT": "jsonl",
        },
        payload_profile="regulated_worm",
    )
    try:
        ref_uri = hook.enqueue(
            "turn-001",
            {
                "role": "assistant",
                "parts": [{"type": "text", "content": "Policy verified."}],
                "args_sha256": args_sha,
            },
            timestamp_utc=ts,
        )
        metrics = hook.close()
    except (AuditEnqueueError, AuditWriteError) as exc:
        raise RuntimeError(f"Regulated WORM upload failed closed: {exc}") from exc

    # Also show direct config construction for ephemeral sampling workloads.
    sample_hook = AsyncReferenceUploadHook(
        ReferenceUploadConfig(base_path=base_path, payload_profile="ephemeral_sample"),
        writer,
    )
    sample_uri = sample_hook.enqueue("turn-002", {"ok": True}, timestamp_utc=ts)
    sample_metrics = sample_hook.close()
    return {
        "dt": dt,
        "hr": hr,
        "expected_uri": expected_uri,
        "ref_uri": ref_uri,
        "args_sha256": args_sha,
        "regulated_written": metrics.written,
        "sample_uri": sample_uri,
        "sample_written": sample_metrics.written,
    }


def main() -> None:
    base_path = "gs://example-eval-payloads/shape3"
    with tempfile.TemporaryDirectory(prefix="bq_eval_upload_example_") as tmp_dir:
        writer = LocalDirectoryStorageWriter(Path(tmp_dir), base_path=base_path)
        summary = _run_upload_demo(writer, base_path)
        print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
