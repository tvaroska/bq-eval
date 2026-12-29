"""Hatch build hook that bundles a `SHA256SUMS` covering only wheel-included receipts (`PUB-4`)."""

from __future__ import annotations

import shutil
import tempfile
import tomllib
from pathlib import Path
from typing import Any

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

_BUNDLED_PREFIX = "bq_eval/_bundled/benchmarks/results/"


class WheelChecksumsBuildHook(BuildHookInterface[Any]):
    """Emit a filtered `SHA256SUMS` matching the exact receipt files bundled in the wheel."""

    _tmp_dir: Path | None = None

    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        _ = version
        if self.target_name != "wheel":
            return
        root = Path(self.root)
        pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
        force_inc = (
            pyproject.get("tool", {})
            .get("hatch", {})
            .get("build", {})
            .get("targets", {})
            .get("wheel", {})
            .get("force-include", {})
        )
        bundled_names = {
            dst[len(_BUNDLED_PREFIX) :]
            for dst in force_inc.values()
            if isinstance(dst, str) and dst.startswith(_BUNDLED_PREFIX)
        }
        bundled_names.discard("SHA256SUMS")
        src_sums = root / "benchmarks" / "results" / "SHA256SUMS"
        kept_lines: list[str] = []
        seen: set[str] = set()
        for raw_line in src_sums.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split(None, 1)
            if len(parts) < 2:
                continue
            digest = parts[0].strip()
            filename = parts[1].strip().lstrip("*").replace("\\", "/").removeprefix("./")
            if filename in bundled_names:
                if filename in seen:
                    raise RuntimeError(
                        f"benchmarks/results/SHA256SUMS has duplicate entry: {filename}"
                    )
                kept_lines.append(f"{digest}  {filename}")
                seen.add(filename)
        missing = sorted(bundled_names - seen)
        if missing:
            raise RuntimeError(f"benchmarks/results/SHA256SUMS missing bundled receipts: {missing}")
        tmp_dir = Path(tempfile.mkdtemp(prefix="bq_eval_wheel_sums_"))
        try:
            out_sums = tmp_dir / "SHA256SUMS"
            out_sums.write_text(
                "\n".join(sorted(kept_lines, key=lambda s: s.split(None, 1)[1])) + "\n",
                encoding="utf-8",
            )
        except BaseException:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise
        self._tmp_dir = tmp_dir
        build_data.setdefault("force_include", {})[str(out_sums)] = f"{_BUNDLED_PREFIX}SHA256SUMS"

    def finalize(self, version: str, build_data: dict[str, Any], artifact_path: str) -> None:
        _, _, _ = version, build_data, artifact_path
        if self._tmp_dir is not None and self._tmp_dir.exists():
            shutil.rmtree(self._tmp_dir, ignore_errors=True)
            self._tmp_dir = None
