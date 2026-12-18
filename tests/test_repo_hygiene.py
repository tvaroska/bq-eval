"""Repository hygiene & link integrity tests (`CRITICAL.md`).

Verifies that `bq-eval` remains 100% portable and free of:
1. Internal codenames, internal shortlinks, Buganizer IDs, and internal monorepo paths.
2. Customer names or cross-workspace local paths.
3. Hardcoded machine home directory paths or `file:///` links.
4. Sibling-repo relative Markdown links (`../<sibling>/`) or `.github/workflows/` CI files.
5. Broken relative Markdown links across all tracked documentation.
"""

from __future__ import annotations

import ast
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from tests.conftest import tier_problem

REPO_ROOT = Path(__file__).resolve().parent.parent

EXCLUDED_DIRS = {
    "dist",
    "build",
    "__pycache__",
    ".git",
    ".pytest_cache",
    ".ruff_cache",
    ".mypy_cache",
    ".venv",
}
BINARY_SUFFIXES = {
    ".db",
    ".gif",
    ".gz",
    ".ico",
    ".jpeg",
    ".jpg",
    ".pdf",
    ".png",
    ".pyc",
    ".sqlite",
    ".tar",
    ".whl",
    ".woff",
    ".woff2",
    ".zip",
}


def _build_forbidden_patterns() -> list[tuple[str, re.Pattern[str]]]:
    patterns: list[tuple[str, re.Pattern[str]]] = [
        (
            "Hardcoded local home directory path",
            re.compile(r"/usr/local/" + r"google/home|\.c\.googlers\.com"),
        ),
        (
            "Workstation user directory path",
            re.compile(r"(?:^|[\s'\"(\[])/(?:Users|home)/[A-Za-z0-9_.-]+"),
        ),
        ("File URI scheme", re.compile(r"file" + r":///")),
        ("Internal Buganizer ID", re.compile(r"\bb/\d{5,}\b")),
        ("Internal Critique CL link", re.compile(r"\bcl/\d{6,}\b")),
        (
            "Internal shortlink",
            re.compile(
                r"\bgo/(?!mod\b|sum\b|work\b|version\b|test\b|build\b|run\b)[a-zA-Z0-9_-]{3,}"
            ),
        ),
        (
            "Corporate email address",
            re.compile(
                r"[A-Za-z0-9_.+-]+@" + r"(?:[A-Za-z0-9-]+\.)*goo" + r"gle\.com\b", re.IGNORECASE
            ),
        ),
        ("Internal monorepo path", re.compile(r"//depot/" + r"google3|\bgoo" + r"gle3\b")),
        (
            "Internal platform codename",
            re.compile(r"\bagent" + r"space\b|\bgemini-[0-9.-]+-qcd\b", re.IGNORECASE),
        ),
        (
            "Cross-workspace local path",
            re.compile(r"~/" + r"customers|~/notes|~/ideas|~/robotics|~/projects"),
        ),
        (
            "Internal agent conversation URI",
            re.compile(r"\bconversation" + r"://[A-Za-z0-9_-]+", re.IGNORECASE),
        ),
    ]
    terms_file = Path.home() / ".config" / ("agent-" + "guard") / ("customer_" + "terms.txt")
    if terms_file.is_file():
        for raw in terms_file.read_text(encoding="utf-8").splitlines():
            stripped = raw.strip()
            if stripped and not stripped.startswith("#"):
                patterns.append(("Air-gap blocklist pattern", re.compile(stripped, re.IGNORECASE)))
    return patterns


FORBIDDEN_PATTERNS: list[tuple[str, re.Pattern[str]]] = _build_forbidden_patterns()


def _iter_tracked_text_files() -> list[Path]:
    rel_paths: list[Path] = []
    if (REPO_ROOT / ".git").exists():
        proc = subprocess.run(
            ["git", "ls-files", "-z"],  # noqa: S607
            cwd=REPO_ROOT,
            capture_output=True,
            check=True,
        )
        for raw in proc.stdout.decode("utf-8", errors="ignore").split("\x00"):
            if raw:
                rel_paths.append(Path(raw))
    else:
        rel_paths = [p.relative_to(REPO_ROOT) for p in sorted(REPO_ROOT.rglob("*")) if p.is_file()]

    files: list[Path] = []
    for rel in sorted(set(rel_paths)):
        rel_parts = rel.parts
        if any(p.startswith(".") or p in EXCLUDED_DIRS for p in rel_parts):
            continue
        if rel_parts == ("tests", "test_repo_hygiene.py"):
            continue
        if rel.suffix.lower() in BINARY_SUFFIXES:
            continue
        path = REPO_ROOT / rel
        if path.is_file():
            files.append(path)
    return files


@pytest.mark.unit
def test_zero_github_workflows_and_cloudbuild_present() -> None:
    gh_workflows = REPO_ROOT / ".github" / "workflows"
    assert not gh_workflows.exists(), (
        "CI/CD must use cloudbuild.yaml only (zero .github/workflows/)"
    )
    assert (REPO_ROOT / "cloudbuild.yaml").is_file()


@pytest.mark.unit
def test_claude_md_symlink_and_spine_caps() -> None:
    agents_md = REPO_ROOT / "AGENTS.md"
    claude_md = REPO_ROOT / "CLAUDE.md"
    critical_md = REPO_ROOT / "CRITICAL.md"
    decisions_md = REPO_ROOT / "DECISIONS.md"
    gitignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()

    assert agents_md.is_file()
    assert agents_md.stat().st_size < 24_000, (
        "AGENTS.md must stay strictly below 24 KB truncation cap"
    )
    assert critical_md.is_file()
    assert critical_md.stat().st_size <= 5_000, "CRITICAL.md must stay <= 5 KB"
    assert decisions_md.is_file()
    assert decisions_md.stat().st_size <= 25_000, "DECISIONS.md must stay <= 25 KB"
    assert claude_md.is_symlink() and claude_md.readlink().as_posix() == "AGENTS.md"
    assert "AGENTS.md" not in gitignore
    assert "CLAUDE.md" not in gitignore
    assert ".env" in gitignore


def _find_forbidden_matches(text: str) -> list[tuple[str, str]]:
    hits: list[tuple[str, str]] = []
    for label, pattern in FORBIDDEN_PATTERNS:
        match = pattern.search(text)
        if match:
            hits.append((label, match.group(0)))
    return hits


@pytest.mark.sql_runner
def test_zero_internal_customer_or_machine_path_leaks() -> None:
    files = _iter_tracked_text_files()
    assert any(p.suffix == ".jsonl" for p in files), "Expected tracked .jsonl files to be scanned"
    violations: list[str] = []
    for fpath in files:
        try:
            text = fpath.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        rel = fpath.relative_to(REPO_ROOT)
        for label, matched in _find_forbidden_matches(text):
            violations.append(f"{rel}: {label} ({matched!r})")
    assert not violations, "Repository hygiene violations found:\n" + "\n".join(violations)


@pytest.mark.unit
def test_forbidden_patterns_catch_adr005_positive_controls() -> None:
    samples = (
        ("Internal Buganizer ID", "see " + "b/12345"),
        ("Internal Critique CL link", "landed in " + "cl/123456"),
        ("Corporate email address", "owner@" + "goo" + "gle.com"),
        ("Workstation user directory path", " /home/" + "alice/proj"),
        ("Workstation user directory path", " /Users/" + "bob/proj"),
        ("Internal platform codename", "legacy " + "agent" + "space surface"),
        ("Internal agent conversation URI", "see conversation" + "://1234abcd-5678"),
    )
    for expected_label, sample in samples:
        hits = _find_forbidden_matches(sample)
        assert any(label == expected_label for label, _ in hits), (expected_label, sample, hits)


@pytest.mark.unit
def test_all_relative_markdown_links_resolve_within_repo() -> None:
    md_link_re = re.compile(r"\[[^\]\n]+\]\(([^)\s]+)\)")
    broken: list[str] = []
    repo_resolved = REPO_ROOT.resolve()
    for md_file in sorted(REPO_ROOT.rglob("*.md")):
        rel_parts = md_file.relative_to(REPO_ROOT).parts
        if any(p.startswith(".") or p in EXCLUDED_DIRS for p in rel_parts):
            continue
        text = md_file.read_text(encoding="utf-8")
        for match in md_link_re.finditer(text):
            raw_target = match.group(1).split("#", 1)[0]
            if not raw_target or raw_target.startswith(("http://", "https://", "mailto:")):
                continue
            target = (md_file.parent / raw_target.replace("%20", " ")).resolve()
            if not target.is_relative_to(repo_resolved):
                broken.append(
                    f"{md_file.relative_to(REPO_ROOT)}: sibling escape link ({raw_target})"
                )
            elif not target.exists():
                broken.append(f"{md_file.relative_to(REPO_ROOT)}: {raw_target}")
    assert not broken, "Broken or escaping markdown links found:\n" + "\n".join(broken)


@pytest.mark.sql_runner
def test_declarative_ast_rules_and_positive_controls(tmp_path: Path) -> None:
    rules_path = REPO_ROOT / "specs" / "ast.rules.yaml"
    assert rules_path.is_file(), "Missing specs/ast.rules.yaml declarative AST contract"
    raw = rules_path.read_text(encoding="utf-8")
    blocks = [c for c in re.split(r"(?m)^---\s*$", raw) if re.search(r"(?m)^id:\s*\S+", c)]
    assert len(blocks) == 21, f"Expected 21 rules in specs/ast.rules.yaml, got {len(blocks)}"

    venv_ast_grep = REPO_ROOT / ".venv" / "bin" / "ast-grep"
    ast_grep = str(venv_ast_grep) if venv_ast_grep.is_file() else (shutil.which("ast-grep") or "")
    assert ast_grep, "ast-grep binary missing in .venv/bin/ast-grep or PATH"

    live = subprocess.run(  # noqa: S603
        [ast_grep, "scan", "--rule", str(rules_path)],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert live.returncode == 0, f"AST scan failed:\n{live.stdout}\n{live.stderr}"

    for idx, chunk in enumerate(blocks):
        id_m = re.search(r"(?m)^id:\s*(\S+)", chunk)
        sev_m = re.search(r"(?m)^severity:\s*(\S+)", chunk)
        path_m = re.search(r'(?m)^\s+test_path:\s*["\']?([^"\'\r\n]+)["\']?\s*$', chunk)
        assert id_m is not None and sev_m is not None and path_m is not None
        rule_id = id_m.group(1)
        assert sev_m.group(1) == "error", f"{rule_id} must set severity: error"

        case_dir = tmp_path / f"case_{idx}_{rule_id}"
        target_file = case_dir / path_m.group(1)
        target_file.parent.mkdir(parents=True, exist_ok=True)
        single_rule = case_dir / "_rule.yaml"
        single_rule.write_text(chunk.strip() + "\n", encoding="utf-8")

        for key, expected_rc in (("invalid_examples", 1), ("valid_examples", 0)):
            m = re.search(rf"(?m)^\s+{key}:\s*\n((?:\s+-\s+[^\r\n]+\n?)+)", chunk)
            assert m is not None, f"{rule_id} missing metadata.{key}"
            for line in m.group(1).splitlines():
                stripped = line.strip()
                if stripped.startswith("- "):
                    snippet = str(ast.literal_eval(stripped[2:].strip()))
                    target_file.write_text(f"{snippet}\n", encoding="utf-8")
                    res = subprocess.run(  # noqa: S603
                        [ast_grep, "scan", "--rule", str(single_rule), "."],
                        cwd=case_dir,
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    assert res.returncode == expected_rc, (
                        f"{rule_id} ({key}) failed on {snippet!r}:\n{res.stdout}"
                    )


def _test_modules_imported(source: str) -> list[str]:
    """Modules named `test_*` that `source` imports, in any import form."""
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = "." * node.level + (node.module or "")
            joiner = "" if base.endswith(".") else "."
            modules = [base, *(f"{base}{joiner}{alias.name}" for alias in node.names)]
        else:
            continue
        found.extend(m for m in modules if m.rsplit(".", 1)[-1].startswith("test_"))
    return found


@pytest.mark.unit
def test_no_test_file_imports_from_another_test_file() -> None:
    offenders = {
        path.name: found
        for path in sorted((REPO_ROOT / "tests").rglob("*.py"))
        if (found := _test_modules_imported(path.read_text(encoding="utf-8")))
    }
    assert offenders == {}

    assert _test_modules_imported("from tests.test_a import helper\n") == ["tests.test_a"]
    assert _test_modules_imported("import tests.test_a as a\n") == ["tests.test_a"]
    assert _test_modules_imported("from tests import test_a\n") == ["tests.test_a"]
    assert _test_modules_imported("from . import test_a\nfrom .test_b import x\n") == [
        ".test_a",
        ".test_b",
    ]
    shared = "from tests.conftest import make_span\nfrom tests.support import x\nimport unittest\n"
    assert _test_modules_imported(shared) == []


@pytest.mark.unit
def test_tier_guard_names_a_test_with_no_tier_or_with_two() -> None:
    test_id = "tests/test_a.py::test_b"
    assert tier_problem(test_id, {"unit", "parametrize"}) is None
    assert tier_problem(test_id, {"port"}) == f"{test_id}: no tier"
    assert tier_problem(test_id, {"slow", "unit"}) == f"{test_id}: 2 tiers (slow, unit)"
