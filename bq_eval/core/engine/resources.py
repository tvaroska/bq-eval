"""Resolve repo-root or wheel-bundled SQL and receipt data files without extra dependencies."""

from __future__ import annotations

import functools
import re
from pathlib import Path

_PACKAGE_ROOT = Path(__file__).resolve().parents[2]
_REPO_ROOT = Path(__file__).resolve().parents[3]
_VERSION_RE = re.compile(r'^__version__\s*=\s*["\']([^"\']+)["\']', re.M)


@functools.lru_cache(maxsize=1)
def package_version() -> str:
    """Return the deployed `bq_eval` package version read from `bq_eval/__init__.py`.

    In: none.
    Out: the version string assigned to `__version__`.
    Fails with `OSError` if `__init__.py` is unreadable or `RuntimeError` if `__version__` is absent.
    """
    init_path = _PACKAGE_ROOT / "__init__.py"
    match = _VERSION_RE.search(init_path.read_text(encoding="utf-8"))
    if match is None:
        raise RuntimeError(f"Missing __version__ assignment in {init_path}")
    return match.group(1)


def resolve_packaged_data(relative_path: str) -> Path:
    """Return path from repo checkout when present, falling back to wheel-bundled `_bundled/` data."""
    repo_candidate = _REPO_ROOT / relative_path
    if repo_candidate.exists():
        return repo_candidate
    bundled_candidate = _PACKAGE_ROOT / "_bundled" / relative_path
    if bundled_candidate.exists():
        return bundled_candidate
    return repo_candidate
