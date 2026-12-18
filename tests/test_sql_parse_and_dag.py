"""Silver + Gold SQL pack parses as BigQuery AST, has zero duplicate views, deploys acyclically, and stays in sync."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.engine.sql_eval import (
    build_ai_evaluate_agent_sql,
    build_ai_generate_table_judge_sql,
)
from bq_eval.core.engine.sql_render import bootstrap_statements
from bq_eval.core.engine.sql_text import split_sql_statements
from bq_eval.demo.loadgen import export_time_shifted_jsonl, generate_time_shifted_corpus
from bq_eval.deploy.engine.bootstrap import validate_bootstrap_offline
from tests.conftest import SQL_DIR, parse_bigquery_sql

_VIEW_DEF_RE = re.compile(
    r"CREATE\s+OR\s+REPLACE\s+VIEW\s+`?([a-zA-Z0-9_${}._-]+)`?\s+AS",
    re.IGNORECASE,
)


_SQL_TOKEN_RE = re.compile(
    r"--[^\n]*|#[^\n]*|/\*[\s\S]*?\*/|'''[\s\S]*?'''|\"\"\"[\s\S]*?\"\"\""
    r'|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'',
)


def _find_unescaped_multiline_single_quoted_strings(sql: str) -> list[str]:
    return [
        m.group(0)[1:-1][:80]
        for m in _SQL_TOKEN_RE.finditer(sql)
        if m.group(0).startswith("'") and not m.group(0).startswith("'''") and "\n" in m.group(0)
    ]


def _extract_view_definitions() -> dict[str, list[tuple[str, str]]]:
    defs: dict[str, list[tuple[str, str]]] = {}
    for sql_file in sorted(SQL_DIR.rglob("*.sql")):
        rel = sql_file.relative_to(SQL_DIR).as_posix()
        for stmt in split_sql_statements(sql_file.read_text(encoding="utf-8")):
            m = _VIEW_DEF_RE.search(stmt)
            if m is not None:
                raw_name = m.group(1)
                norm = raw_name.replace("${PROJECT_ID}.", "").replace(
                    "${SILVER_OPEN_DATASET}", "silver_open"
                )
                defs.setdefault(norm, []).append((rel, stmt))
    return defs


def _referenced_views(stmt_sql: str, known_views: set[str]) -> set[str]:
    found: set[str] = set()
    for node in parse_bigquery_sql(stmt_sql, "view_deps"):
        for tbl in node.find_all(exp.Table):
            parts = [p for p in (tbl.db, tbl.name) if p]
            short = ".".join(parts[-2:]) if len(parts) >= 2 else tbl.name
            if short in known_views:
                found.add(short)
    return found


@pytest.mark.sql_runner
def test_all_sql_files_parse_as_bigquery_ast_and_valid_googlesql_strings() -> None:
    """Every `sql/**/*.sql` file parses cleanly as BigQuery AST with valid GoogleSQL strings."""
    sql_files = sorted(SQL_DIR.rglob("*.sql"))
    assert len(sql_files) >= 24
    for sql_file in sql_files:
        text = sql_file.read_text(encoding="utf-8")
        bad_strings = _find_unescaped_multiline_single_quoted_strings(text)
        assert not bad_strings, (
            f"{sql_file.name} has raw newlines in single-quoted SQL: {bad_strings}"
        )
        parse_bigquery_sql(text, sql_file.name)


@pytest.mark.unit
def test_generated_judge_sql_valid_googlesql_and_contract() -> None:
    """`build_ai_generate_table_judge_sql` & `build_ai_evaluate_agent_sql` emit valid GoogleSQL on Silver."""
    for run_id in (None, "m2-live-20261113b"):
        gen_sql = build_ai_generate_table_judge_sql(
            project_id="demo-proj",
            dataset_id="agent_eval",
            rubric_id="groundedness_4pt_v1",
            canary_sample_pct=5,
            run_id=run_id,
        )
        assert not _find_unescaped_multiline_single_quoted_strings(gen_sql)
        parse_bigquery_sql(gen_sql, f"build_ai_generate_table_judge_sql(run_id={run_id})")
        assert (
            "'reasoning_trace STRING NOT NULL, ordinal_score INT64 NOT NULL' AS output_schema"
            in gen_sql
        )
        assert "INNER JOIN deduped_payloads" in gen_sql
        assert "COALESCE(status, '') = ''" in gen_sql
        assert "ordinal_score BETWEEN 1 AND 4" in gen_sql
        for col in (
            "judge_input_tokens",
            "judge_output_tokens",
            "judge_thinking_tokens",
            "judge_model_snapshot_id",
            "judge_prompt_sha256",
            "seed",
        ):
            assert col in gen_sql

    eval_sql = build_ai_evaluate_agent_sql(
        project_id="demo-proj",
        dataset_id="agent_eval",
        canary_sample_pct=10,
        run_id="m2-live-20261113b",
    )
    assert not _find_unescaped_multiline_single_quoted_strings(eval_sql)
    assert "v_eval_agent_turns" in eval_sql
    assert "v_bqaa_" not in eval_sql
    parse_bigquery_sql(eval_sql, "build_ai_evaluate_agent_sql")

    persist_sql = build_ai_evaluate_agent_sql(
        project_id="demo-proj",
        persist_run_id="run-ea-1",
    )
    parse_bigquery_sql(persist_sql, "build_ai_evaluate_agent_sql_persist")
    assert "'1.0' AS rubric_version" in persist_sql
    assert "'ai_evaluate_agent_managed_v1.0' AS judge_model_snapshot_id" in persist_sql
    assert (
        "TO_HEX(SHA256(CONCAT('ai_evaluate_agent_managed:', '1.0', ':', rubric_id)))"
        " AS judge_prompt_sha256" in persist_sql
    )
    pinned_ea_sql = build_ai_evaluate_agent_sql(
        project_id="demo-proj",
        persist_run_id="run-ea-2",
        rubric_version="2.0",
        judge_model_snapshot_id="ea-snap-2026-12",
    )
    parse_bigquery_sql(pinned_ea_sql, "eval_agent_persist_pinned")
    assert "'2.0' AS rubric_version" in pinned_ea_sql
    assert "'ea-snap-2026-12' AS judge_model_snapshot_id" in pinned_ea_sql

    for bad_ident in ("bad; DROP TABLE x--", "proj`x", ""):
        with pytest.raises(ValueError, match="Invalid"):
            build_ai_generate_table_judge_sql(project_id=bad_ident)
        with pytest.raises(ValueError, match="Invalid"):
            build_ai_evaluate_agent_sql(project_id="demo-proj", eval_view=bad_ident)


@pytest.mark.sql_runner
def test_zero_duplicate_view_definitions_and_acyclic_silver_gold_dag() -> None:
    """No two `sql/**/*.sql` files redefine a view, Gold views are acyclic, and `bootstrap --mode gold` validates."""
    views = _extract_view_definitions()
    duplicates = {
        name: [fname for fname, _ in defs] for name, defs in views.items() if len(defs) > 1
    }
    assert not duplicates, f"Duplicate view definitions across sql/**/*.sql: {duplicates}"

    required_views = {
        "agent_eval.v_default_model_pricing",
        "agent_eval.v_trace_waterfall",
        "agent_eval.v_bq_query_cost_attribution",
        "agent_eval.v_infra_cost_estimate",
        "agent_eval.v_attribution_coverage",
        "agent_eval.v_counterparty_spend",
        "agent_eval.v_orphan_committed_actions",
        "agent_eval.v_trace_sql_evaluation",
        "agent_eval.v_step1_trace_eval",
        "agent_eval.v_eval_agent_turns",
        "agent_eval.v_gold_worm_snapshot_candidates",
        "agent_eval.v_optimizer_gold_export",
        "agent_eval.v_pass_hat_k",
        "agent_eval.v_march_of_nines_frontier",
        "agent_eval.v_outcomes",
        "agent_eval.v_step1_cost_per_outcome",
        "agent_eval.v_cost_per_verified_outcome",
        "agent_eval.v_skill_lineage_roi",
        "agent_eval.v_enterprise_cost_per_verified_outcome",
        "agent_eval.v_agent_eval_and_finops_summary",
        "agent_eval.v_capacity_hourly_burndown_export",
        "agent_eval.v_inference_request_reconciliation",
        "agent_eval.v_app_risk_governance",
        "agent_eval.v_focus_three_pool_hourly_chargeback",
        "agent_eval.v_hub_three_pool_cost_per_verified_outcome",
        "agent_eval.v_interaction_session_lineage",
        "agent_eval.v_nudge_feedback_summary",
        "agent_eval.v_live_slo_and_429_breaches",
        "agent_eval.v_lob_model_lifecycle_export",
        "silver_open.v_requests_24h",
    }
    missing = required_views - set(views)
    assert not missing, f"Missing required canonical Silver/Gold views: {sorted(missing)}"

    known = set(views)
    deps = {
        name: {ref for _, stmt in defs for ref in _referenced_views(stmt, known) if ref != name}
        for name, defs in views.items()
    }
    visiting: set[str] = set()
    visited: set[str] = set()

    def _visit(node: str) -> None:
        assert node not in visiting, f"Cycle detected at {node}"
        if node in visited:
            return
        visiting.add(node)
        for nxt in deps.get(node, ()):
            _visit(nxt)
        visiting.remove(node)
        visited.add(node)

    for vname in sorted(deps):
        _visit(vname)

    report, _ = validate_bootstrap_offline(
        DeploySettings(mode="gold", project_id="showcase-project")
    )
    assert report.passed, f"Offline Gold bootstrap validation failed: {report.errors}"


@pytest.mark.unit
def test_demo_loadgen_sql_and_jsonl_emit_bronze_and_wire_columns(tmp_path: Path) -> None:
    """`demo_time_shift_loadgen.sql` & `export_time_shifted_jsonl` emit Bronze `_AllSpans`, `app_registry`, and wire JSONL."""
    loadgen_sql = (SQL_DIR / "demo" / "demo_time_shift_loadgen.sql").read_text(encoding="utf-8")
    loadgen_stmts = parse_bigquery_sql(loadgen_sql, "demo_time_shift_loadgen.sql")
    created_tables = {
        (stmt.this.this if isinstance(stmt.this, exp.Schema) else stmt.this)
        .sql(dialect="bigquery")
        .replace("`", "")
        .removeprefix("showcase-project.")
        .strip()
        for stmt in loadgen_stmts
        if isinstance(stmt, exp.Create) and stmt.this is not None
    }
    assert {
        "agent_eval_seed.app_registry",
        "agent_eval_seed.workflow_events_app",
        "agent_eval_seed._AllSpans",
    }.issubset(created_tables)

    spans, payloads, _ = generate_time_shifted_corpus(
        reference_time=datetime(2026, 11, 14, 12, 0, 0, tzinfo=UTC),
        total_replicas=1,
        last_hour_replicas=1,
    )
    spans_path, payloads_path = export_time_shifted_jsonl(spans, payloads, tmp_path)
    assert spans_path.is_file() and payloads_path.is_file()
    bronze_path = tmp_path / "obs_traces_all_spans.jsonl"
    reg_path = tmp_path / "app_registry.jsonl"
    wf_path = tmp_path / "workflow_events.jsonl"
    assert bronze_path.is_file() and reg_path.is_file() and wf_path.is_file()

    first_bronze = json.loads(bronze_path.read_text(encoding="utf-8").splitlines()[0])
    for required_col in ("trace_id", "span_id", "start_time", "end_time", "attributes", "resource"):
        assert required_col in first_bronze


@pytest.mark.unit
def test_step2_stateless_sql_safe_deploy_and_reachable_error_tail() -> None:
    """`gold/regional/local_judges.sql` has zero uncommented live-billing SELECTs and drops dead example views."""
    step2_text = (SQL_DIR / "gold" / "regional" / "local_judges.sql").read_text(encoding="utf-8")
    stmts = parse_bigquery_sql(step2_text, "gold/regional/local_judges.sql")
    for stmt in stmts:
        if isinstance(stmt, exp.Select):
            raw = stmt.sql(dialect="bigquery", comments=False).upper()
            assert "AI.GENERATE_TABLE" not in raw

    views = _extract_view_definitions()
    for removed in (
        "agent_eval.v_step2_example_single_trace",
        "agent_eval.v_step2_example_5pct_slice",
        "agent_eval.v_step2_5_example_5pct_slice",
        "agent_eval.v_step2_5_example_last_1h_canary_and_errors",
    ):
        assert removed not in views
    assert "agent_eval.v_step2_trace_rubric_prompts" in views
    assert "agent_eval.v_step2_guardrail_fp_fn_candidates" in views
    all_prompts_sql = views["agent_eval.v_step2_all_trace_rubric_prompts"][0][1]
    assert not re.search(r"WHERE\s+.*step1_pass\s*=\s*TRUE", all_prompts_sql, re.IGNORECASE)


@pytest.mark.unit
def test_gold_cost_views_strict_open_isolation_and_splitter() -> None:
    """Open-only Gold cost & capacity views never touch restricted/Bronze tables; splitter handles comments."""
    for rel in (
        "gold/regional/cost_views.sql",
        "gold/regional/trace_waterfall.sql",
        "gold/regional/request_reconciliation.sql",
        "gold/shared/cost_views.sql",
        "gold/hub/finops_monitoring.sql",
        "gold/outward/hub_capacity_and_governance.sql",
    ):
        sql_text = (SQL_DIR / rel).read_text(encoding="utf-8")
        for forbidden in (
            "silver_restricted",
            "silver_internal",
            "shape3_payloads",
            "_AllSpans",
            "_AllLogs",
        ):
            sql_body = "\n".join(
                line for line in sql_text.splitlines() if not line.lstrip().startswith("--")
            )
            assert forbidden not in sql_body, (
                f"{rel} leaked {forbidden!r} across open-only boundary"
            )

    tricky_sql = (
        "/* block comment with ; inside */\n"
        "SELECT \"col;semi\" AS c1, 'single;semi' AS c2 FROM `proj.ds.tbl`;\n"
        "-- line comment with ; inside\n"
        "CREATE OR REPLACE VIEW `proj.ds.v` AS SELECT 1 AS x;\n"
    )
    parts = split_sql_statements(tricky_sql)
    assert len(parts) == 2
    assert '"col;semi"' in parts[0]
    assert "CREATE OR REPLACE VIEW" in parts[1]


def _norm_object_name(node: exp.Expression) -> str:
    target = node
    if isinstance(target, exp.UserDefinedFunction):
        target = target.this
    if isinstance(target, exp.Schema):
        target = target.this
    if isinstance(target, exp.Table):
        if isinstance(target.this, exp.Anonymous):
            inner = target.this.this
            raw = inner.name if isinstance(inner, exp.Identifier) else str(inner)
            parts = [p.strip("`").lower() for p in (target.catalog, target.db, raw) if p]
            return ".".join(parts)
        parts = [p.strip("`").lower() for p in (target.catalog, target.db, target.name) if p]
        return ".".join(parts)
    return target.sql(dialect="bigquery").replace("`", "").strip().lower()


def _load_schema_columns() -> dict[str, list[str]]:
    cols: dict[str, list[str]] = {}
    for folder in (SQL_DIR / "silver" / "schema", SQL_DIR / "gold" / "schema"):
        if not folder.is_dir():
            continue
        for jf in sorted(folder.rglob("*.json")):
            if jf.name in ("labels_registry.json", "string_classes.json"):
                continue
            data = json.loads(jf.read_text(encoding="utf-8"))
            if isinstance(data, list):
                cols[jf.stem.lower()] = [
                    str(item["name"]).lower()
                    for item in data
                    if isinstance(item, dict) and "name" in item
                ]
    return cols


def _register_cols(catalog: dict[str, list[str]], full_name: str, cols: list[str]) -> None:
    full = full_name.lower()
    parts = full.split(".")
    catalog[full] = cols
    if len(parts) >= 2:
        catalog[".".join(parts[-2:])] = cols
    catalog[parts[-1]] = cols


def _lookup_cols(
    catalog: dict[str, list[str]],
    fallback: dict[str, list[str]],
    full_name: str,
) -> list[str]:
    full = full_name.lower()
    if full in catalog:
        return catalog[full]
    parts = full.split(".")
    if len(parts) >= 2 and ".".join(parts[-2:]) in catalog:
        return catalog[".".join(parts[-2:])]
    bare = parts[-1]
    return catalog.get(bare) or fallback.get(bare) or []


def _except_names(star: exp.Star) -> set[str]:
    return {
        e.name.lower()
        for e in (star.args.get("except_") or [])
        if isinstance(e, (exp.Identifier, exp.Column))
    }


def _expand_projection(
    proj: exp.Expression,
    sources: dict[str, list[str]],
    source_order: list[tuple[str, list[str]]],
    using_cols: set[str],
) -> list[tuple[str, str]]:
    if isinstance(proj, exp.Star):
        excluded = _except_names(proj)
        seen_using: set[str] = set()
        out: list[tuple[str, str]] = []
        for alias, cols in source_order:
            for col_name in cols:
                if col_name in excluded or (col_name in using_cols and col_name in seen_using):
                    continue
                if col_name in using_cols:
                    seen_using.add(col_name)
                out.append((col_name, f"*({alias})"))
        return out
    if isinstance(proj, exp.Column) and isinstance(proj.this, exp.Star):
        tbl_alias = proj.table.lower()
        excluded = _except_names(proj.this)
        return [
            (col_name, f"{tbl_alias}.*")
            for col_name in sources.get(tbl_alias, [])
            if col_name not in excluded
        ]
    if isinstance(proj, exp.Alias):
        return [(proj.alias.lower(), "explicit")]
    if isinstance(proj, exp.Column):
        return [(proj.name.lower(), "explicit")]
    return []


class _DuplicateColumnChecker:
    def __init__(self, fallback: dict[str, list[str]]) -> None:
        self.catalog: dict[str, list[str]] = {}
        self.fallback = fallback
        self.dups: list[str] = []

    def _resolve_sources(
        self,
        node: exp.Select,
        ctes: dict[str, list[str]],
        ctx: str,
    ) -> tuple[dict[str, list[str]], list[tuple[str, list[str]]], set[str]]:
        sources: dict[str, list[str]] = {}
        order: list[tuple[str, list[str]]] = []
        using_cols: set[str] = set()
        raw_sources: list[exp.Expression] = []
        from_clause = node.args.get("from_")
        if from_clause is not None:
            raw_sources.append(from_clause.this)
        for join in node.args.get("joins") or []:
            raw_sources.append(join.this)
            using_cols.update(u.name.lower() for u in (join.args.get("using") or []))
        for src in raw_sources:
            alias, cols = self._resolve_one_source(src, ctes, ctx)
            if alias:
                sources[alias] = cols
            order.append((alias, cols))
        return sources, order, using_cols

    def _resolve_one_source(
        self,
        src: exp.Expression,
        ctes: dict[str, list[str]],
        ctx: str,
    ) -> tuple[str, list[str]]:
        if isinstance(src, exp.Subquery):
            alias = (src.alias or "").lower()
            cols = self.collect(src.this, ctes, f"{ctx}.SUB({alias or 'anon'})")
            return alias, cols
        if isinstance(src, exp.Table):
            full = _norm_object_name(src)
            bare = full.split(".")[-1]
            alias = (src.alias or bare).lower()
            cols = ctes.get(bare) or _lookup_cols(self.catalog, self.fallback, full)
            return alias, cols
        return "", []

    def collect(
        self,
        node: exp.Expression,
        outer_ctes: dict[str, list[str]],
        ctx: str,
    ) -> list[str]:
        if isinstance(node, (exp.Paren, exp.Subquery)):
            return self.collect(node.this, outer_ctes, ctx)
        ctes = dict(outer_ctes)
        with_clause = node.args.get("with_")
        if with_clause is not None:
            for cte in with_clause.expressions:
                cte_name = cte.alias.lower()
                ctes[cte_name] = self.collect(cte.this, ctes, f"{ctx}.CTE({cte_name})")
        if isinstance(node, exp.Union):
            left = self.collect(node.this, ctes, f"{ctx}.UNION_L")
            self.collect(node.expression, ctes, f"{ctx}.UNION_R")
            return left
        if not isinstance(node, exp.Select):
            return []
        sources, order, using_cols = self._resolve_sources(node, ctes, ctx)
        out_cols: list[str] = []
        origins: dict[str, list[str]] = {}
        for proj in node.expressions:
            expanded = _expand_projection(proj, sources, order, using_cols)
            if not expanded:
                out_cols.append(f"__anon_{len(out_cols)}")
                continue
            for col_name, origin in expanded:
                out_cols.append(col_name)
                origins.setdefault(col_name, []).append(origin)
        col_dups = {c: src for c, src in origins.items() if len(src) > 1}
        if col_dups:
            self.dups.append(f"{ctx}: duplicate output column(s) {col_dups}")
        return out_cols

    def inspect_create(self, ast: exp.Create, ctx: str) -> None:
        if ast.this is None:
            return
        kind = str(ast.args.get("kind") or "").upper()
        obj_name = _norm_object_name(ast.this)
        if "VIEW" in kind and ast.expression is not None:
            _register_cols(self.catalog, obj_name, self.collect(ast.expression, {}, ctx))
        elif "FUNCTION" in kind and isinstance(
            ast.expression, (exp.Select, exp.Union, exp.Subquery, exp.Paren)
        ):
            _register_cols(self.catalog, obj_name, self.collect(ast.expression, {}, ctx))
        elif "TABLE" in kind and isinstance(ast.this, exp.Schema):
            cols = [c.name.lower() for c in ast.this.expressions if isinstance(c, exp.ColumnDef)]
            _register_cols(self.catalog, obj_name, cols)


@pytest.mark.unit
def test_no_duplicate_output_columns_in_rendered_sql() -> None:
    """Every `SELECT alias.*, ...` subquery/CTE/view/TVF across all 4 modes emits unique column names (BigQuery-strict)."""
    fallback = _load_schema_columns()
    dups: list[str] = []
    for mode in ("silver", "regional-eval", "gold-hub", "gold"):
        settings = DeploySettings(
            mode=mode,
            project_id="audit-proj",
            source_region="us-central1",
            hub_expected_regions=("us-central1", "europe-west4"),
        )
        checker = _DuplicateColumnChecker(fallback)
        for label, stmt in bootstrap_statements(settings, sql_dir=SQL_DIR):
            if re.search(r"\bCREATE\s+(?:OR\s+REPLACE\s+)?PROCEDURE\b", stmt, re.IGNORECASE):
                continue
            for ast in sqlglot.parse(stmt, read="bigquery"):
                if isinstance(ast, exp.Create):
                    checker.inspect_create(ast, f"[{mode}] {label}")
        dups.extend(checker.dups)
    assert not dups, "BigQuery rejects duplicate output columns:\n" + "\n".join(dups)
