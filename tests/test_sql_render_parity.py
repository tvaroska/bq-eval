"""Deploy and the offline runner render SQL through one table, one function and one statement list."""

from __future__ import annotations

import ast
import re
from collections.abc import Callable
from pathlib import Path

import pytest

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.engine import sql_render
from bq_eval.core.engine.sql_render import bootstrap_statements, placeholder_values, render_sql
from bq_eval.deploy.engine.bootstrap import render_bootstrap_statements
from bq_eval.runner.contract.spec import OFFLINE_DEPLOY_SETTINGS, RunnerConfig
from bq_eval.runner.engine import bronze_bridge
from bq_eval.runner.engine.loader import OfflineSqlRunner

REPO_ROOT = Path(__file__).resolve().parent.parent
MODES = ("silver", "regional-eval", "gold-hub", "gold")


def _registered_while(
    boot: Callable[[OfflineSqlRunner], object],
    monkeypatch: pytest.MonkeyPatch,
) -> list[str]:
    """Return every SQL text handed to `register_sql` while `boot` runs, before translation."""
    seen: list[str] = []

    def record(_self: OfflineSqlRunner, sql: str) -> list[str]:
        seen.append(sql)
        return []

    monkeypatch.setattr(OfflineSqlRunner, "register_sql", record)
    monkeypatch.setenv("BQ_EVAL_RUNNER_CACHE_DIR", "off")
    with OfflineSqlRunner(RunnerConfig(default_dataset="agent_eval")) as runner:
        boot(runner)
    return seen


@pytest.mark.sql_runner
@pytest.mark.parametrize("mode", MODES)
def test_runner_registers_the_statements_deploy_renders(
    mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = OFFLINE_DEPLOY_SETTINGS.model_copy(update={"mode": mode})
    registered = _registered_while(
        lambda r: bronze_bridge.register_bootstrap(r, settings), monkeypatch
    )

    assert registered == [stmt for _, stmt in bootstrap_statements(settings)]
    assert registered == [stmt for _, stmt in render_bootstrap_statements(settings=settings)]
    assert registered


@pytest.mark.sql_runner
@pytest.mark.parametrize("profile", ["full", "ci_only"])
def test_cached_warehouse_boot_registers_the_shared_list(
    profile: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    gold_files = (
        bronze_bridge.GOLD_BOOT_ORDER
        if profile == "full"
        else bronze_bridge.CI_ONLY_GOLD_BOOT_ORDER
    )
    boot_files = (*bronze_bridge.SILVER_BOOT_ORDER, *gold_files)
    registered = _registered_while(
        lambda _r: bronze_bridge._build_warehouse_template(boot_files), monkeypatch
    )

    shared = bootstrap_statements(OFFLINE_DEPLOY_SETTINGS)
    assert registered == [stmt for label, stmt in shared if label.split("#", 1)[0] in boot_files]
    if profile == "full":
        assert len(registered) == len(shared)


@pytest.mark.sql_runner
def test_single_file_registration_uses_the_shared_renderer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sql_path = REPO_ROOT / "sql" / "gold" / "regional" / "cost_views.sql"
    registered = _registered_while(lambda r: r.register_silver_file(sql_path), monkeypatch)

    assert registered == [render_sql(sql_path.read_text(encoding="utf-8"), OFFLINE_DEPLOY_SETTINGS)]
    assert "${" not in registered[0]


@pytest.mark.sql_runner
def test_parity_check_sees_a_runner_that_renders_one_statement_differently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = OFFLINE_DEPLOY_SETTINGS.model_copy(update={"mode": "silver"})

    def one_statement_changed(cfg: DeploySettings) -> list[tuple[str, str]]:
        stmts = sql_render.bootstrap_statements(cfg)
        label, text = stmts[3]
        stmts[3] = (label, text.replace("showcase-project", "other-project", 1))
        return stmts

    monkeypatch.setattr(bronze_bridge, "bootstrap_statements", one_statement_changed)
    registered = _registered_while(
        lambda r: bronze_bridge.register_bootstrap(r, settings), monkeypatch
    )
    shared = [stmt for _, stmt in bootstrap_statements(settings)]

    assert len(registered) == len(shared)
    assert [i for i, (a, b) in enumerate(zip(registered, shared, strict=True)) if a != b] == [3]


@pytest.mark.unit
def test_offline_settings_differ_from_deploy_defaults_only_where_fixtures_land() -> None:
    explicit = {
        name
        for name, value in OFFLINE_DEPLOY_SETTINGS.model_dump().items()
        if value != DeploySettings.model_fields[name].default
    }
    assert explicit == {
        "platform_traces_dataset_id",
        "platform_traces_table_id",
        "platform_logs_dataset_id",
        "platform_logs_table_id",
    }
    assert OFFLINE_DEPLOY_SETTINGS.gold_lookback_hours == DeploySettings().gold_lookback_hours


def _package_and_script_trees() -> dict[str, ast.Module]:
    paths = [
        *sorted((REPO_ROOT / "bq_eval").rglob("*.py")),
        *sorted((REPO_ROOT / "scripts").glob("*.py")),
    ]
    return {
        p.relative_to(REPO_ROOT).as_posix(): ast.parse(p.read_text(encoding="utf-8")) for p in paths
    }


@pytest.mark.sql_runner
def test_each_placeholder_name_is_defined_in_one_module() -> None:
    names = set(placeholder_values(OFFLINE_DEPLOY_SETTINGS))
    assert len(names) >= 50
    defined_in: dict[str, set[str]] = {name: set() for name in names}
    for rel_path, tree in _package_and_script_trees().items():
        for node in ast.walk(tree):
            if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
                continue
            literal = node.value
            bare = literal[2:-1] if literal.startswith("${") and literal.endswith("}") else literal
            if bare in names:
                defined_in[bare].add(rel_path)

    assert {name: sorted(paths) for name, paths in defined_in.items() if len(paths) != 1} == {}
    assert {path for paths in defined_in.values() for path in paths} == {
        "bq_eval/core/engine/sql_render.py",
        "bq_eval/core/engine/sql_eval.py",
    }


@pytest.mark.sql_runner
def test_each_sql_text_helper_is_defined_once() -> None:
    families = {
        "statement splitter": re.compile(r"^_?split_\w*(statements|script|sql)\w*$"),
        "leading-comment stripper": re.compile(r"^_?strip_(leading_)?(sql_)?comments(_head)?$"),
        "comment-and-literal stripper": re.compile(
            r"^_?strip_(?:sql_)?(?:comments_and_literals|single_quoted_literals)$"
        ),
        "top-level comma splitter": re.compile(r"^_?split_\w*commas$"),
        "hand-off schema loader": re.compile(r"^_?load_handoff_schema\w*$"),
    }
    found: dict[str, list[str]] = {family: [] for family in families}
    for rel_path, tree in _package_and_script_trees().items():
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef):
                for family, pattern in families.items():
                    if pattern.match(node.name):
                        found[family].append(f"{rel_path}:{node.name}")

    assert found == {
        "statement splitter": ["bq_eval/core/engine/sql_text.py:split_sql_statements"],
        "leading-comment stripper": ["bq_eval/core/engine/sql_text.py:strip_leading_sql_comments"],
        "comment-and-literal stripper": [
            "bq_eval/core/engine/sql_text.py:strip_sql_comments_and_literals"
        ],
        "top-level comma splitter": ["bq_eval/core/engine/sql_text.py:split_top_level_commas"],
        "hand-off schema loader": ["bq_eval/core/engine/handoff_schema.py:load_handoff_schemas"],
    }
