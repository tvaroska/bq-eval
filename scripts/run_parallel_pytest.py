"""Stdlib parallel pytest bucket runner for `scripts/gate.sh` (`TST-02`, zero extra PyPI deps)."""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

_SUMMARY_RE = re.compile(r"(\d+)\s+(passed|failed|skipped|error|errors|xfailed|xpassed)\b")


@dataclass(frozen=True)
class _BucketRunResult:
    bucket_idx: int
    test_files: tuple[Path, ...]
    returncode: int
    elapsed_s: float
    stdout: str
    stderr: str
    counts: dict[str, int]


def _parse_summary_counts(output: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    tail = "\n".join(output.splitlines()[-6:])
    for raw_n, raw_label in _SUMMARY_RE.findall(tail):
        label = "error" if raw_label == "errors" else raw_label
        counts[label] = counts.get(label, 0) + int(raw_n)
    return counts


def _warm_runner_templates() -> None:
    """Prime disk-cached Silver+Gold runner templates and CI_ONLY stage plans before workers start."""
    from bq_eval.runner.engine.bronze_bridge import open_ci_only_runner, open_silver_gold_runner

    with open_silver_gold_runner():
        pass
    ci_runner, _ = open_ci_only_runner()
    with ci_runner:
        ci_runner.query("SELECT * FROM `agent_eval.v_optimizer_gold_export`")
        ci_runner.query(
            "SELECT * FROM `agent_eval.v_step2_trace_equivalence_clusters` "
            "ORDER BY equivalence_cluster_id, cluster_rank"
        )


def _estimate_module_weight(path: Path) -> int:
    """Estimate relative runtime weight so SQL/slow/procedure/corpus tests spread evenly across workers."""
    text = path.read_text(encoding="utf-8", errors="ignore")
    slow_marks = text.count("@pytest.mark.slow") + (
        text.count("def test_") if "pytestmark = pytest.mark.slow" in text else 0
    )
    sql_marks = text.count("@pytest.mark.sql_runner") + (
        text.count("def test_") if "pytestmark = pytest.mark.sql_runner" in text else 0
    )
    heavy_calls = (
        text.count("call_procedure(") * 20
        + text.count("open_isolated_gold_hub_runner(") * 20
        + text.count("open_regional_runner(") * 18
        + text.count("run_showcase_pipeline(") * 35
        + text.count("load_m2_live_bundle(") * 35
        + text.count("run_region_hub_live_proof") * 45
        + text.count("transfer_region_to_hub_offline(") * 15
        + text.count("open_silver_gold_runner(") * 8
        + text.count("open_runner_for_spans(") * 8
    )
    return max(1, slow_marks * 45 + sql_marks * 10 + heavy_calls + path.stat().st_size // 4096)


def _pack_buckets(test_files: list[Path], workers: int) -> list[tuple[Path, ...]]:
    """LPT-pack test modules into `workers` balanced buckets so each worker warms templates once."""
    weighted = [(path, _estimate_module_weight(path)) for path in test_files]
    weighted.sort(key=lambda item: (-item[1], item[0].name))
    loads = [0] * workers
    buckets: list[list[Path]] = [[] for _ in range(workers)]
    for path, weight in weighted:
        idx = min(range(workers), key=lambda i: loads[i])
        buckets[idx].append(path)
        loads[idx] += weight
    return [tuple(b) for b in buckets if b]


def _run_bucket(
    repo_root: Path,
    bucket_idx: int,
    test_files: tuple[Path, ...],
    extra_args: list[str],
) -> _BucketRunResult:
    rels = [p.relative_to(repo_root).as_posix() for p in test_files]
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        "-p",
        "no:cacheprovider",
        "-q",
        "-rs",
        *extra_args,
        *rels,
    ]
    started = time.monotonic()
    proc = subprocess.run(  # noqa: S603
        cmd,
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    elapsed = time.monotonic() - started
    combined = f"{proc.stdout}\n{proc.stderr}"
    return _BucketRunResult(
        bucket_idx=bucket_idx,
        test_files=test_files,
        returncode=proc.returncode,
        elapsed_s=elapsed,
        stdout=proc.stdout,
        stderr=proc.stderr,
        counts=_parse_summary_counts(combined),
    )


def _format_bucket_label(repo_root: Path, files: tuple[Path, ...]) -> str:
    head = files[0].relative_to(repo_root).name
    return head if len(files) == 1 else f"{head} +{len(files) - 1} files"


def main(argv: list[str] | None = None) -> int:
    """Execute discovered `tests/**/test_*.py` modules across LPT-packed parallel pytest workers."""
    parser = argparse.ArgumentParser(description="Run pytest test modules in parallel (stdlib).")
    parser.add_argument(
        "--workers",
        type=int,
        default=min(12, max(2, os.cpu_count() or 4)),
        help="Maximum concurrent pytest worker processes (default: min(12, cpu_count)).",
    )
    parser.add_argument(
        "--no-warm-cache",
        action="store_true",
        help="Skip pre-warming the offline SQLite template cache before fanning out.",
    )
    args, extra_args = parser.parse_known_args(argv)
    if args.workers < 1:
        print("run_parallel_pytest: --workers must be >= 1", file=sys.stderr)
        return 2

    repo_root = Path(__file__).resolve().parents[1]
    test_files = sorted((repo_root / "tests").rglob("test_*.py"))
    if not test_files:
        print("run_parallel_pytest: no test_*.py files found under tests/", file=sys.stderr)
        return 5

    t0 = time.monotonic()
    if not args.no_warm_cache:
        _warm_runner_templates()
        print(
            f"Warmed offline SQLite templates in {time.monotonic() - t0:.1f}s; "
            f"dispatching {len(test_files)} test files...",
            flush=True,
        )

    workers = min(args.workers, len(test_files))
    buckets = _pack_buckets(test_files, workers)
    results: list[_BucketRunResult] = []
    with ThreadPoolExecutor(max_workers=len(buckets)) as pool:
        futures = {
            pool.submit(_run_bucket, repo_root, idx, files, extra_args): idx
            for idx, files in enumerate(buckets, start=1)
        }
        for fut in as_completed(futures):
            res = fut.result()
            results.append(res)
            status = "PASS" if res.returncode == 0 else f"FAIL(rc={res.returncode})"
            passed = res.counts.get("passed", 0)
            skipped = res.counts.get("skipped", 0)
            failed = res.counts.get("failed", 0) + res.counts.get("error", 0)
            label = _format_bucket_label(repo_root, res.test_files)
            print(
                f"[{status}] worker-{res.bucket_idx} ({label}: {passed} passed, "
                f"{skipped} skipped, {failed} failed) in {res.elapsed_s:.1f}s",
                flush=True,
            )

    wall_s = time.monotonic() - t0
    failures = [r for r in results if r.returncode != 0]
    totals: dict[str, int] = {}
    for res in results:
        for k, v in res.counts.items():
            totals[k] = totals.get(k, 0) + v

    for fail in sorted(failures, key=lambda r: r.bucket_idx):
        label = _format_bucket_label(repo_root, fail.test_files)
        print(
            f"\n=== FAILURE: worker-{fail.bucket_idx} ({label}, rc={fail.returncode}) ===",
            file=sys.stderr,
        )
        if fail.stdout.strip():
            print(fail.stdout.rstrip(), file=sys.stderr)
        if fail.stderr.strip():
            print(fail.stderr.rstrip(), file=sys.stderr)

    summary = ", ".join(f"{totals[k]} {k}" for k in sorted(totals)) or "0 collected"
    print(
        f"\nParallel pytest ({len(buckets)} workers, {len(test_files)} files): "
        f"{summary} in {wall_s:.2f}s",
        flush=True,
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
