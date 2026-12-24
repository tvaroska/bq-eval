"""Bronze-shaped fixture bridge and cached Silver + Gold warehouse template (`bq_eval.runner`)."""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import UTC
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.otel import (
    GenAISpanKind,
    OTelGenAISpanRecord,
    TracePayloadRecord,
)
from bq_eval.core.contract.results import BqQueryCostRow
from bq_eval.core.contract.sql_manifest import (
    manifest_ci_only_paths,
    manifest_paths_for_mode,
)
from bq_eval.core.engine.manifest_validator import validate_manifest_invariants
from bq_eval.core.engine.resources import resolve_packaged_data
from bq_eval.core.engine.sql_render import bootstrap_statements, placeholder_values
from bq_eval.runner.contract.spec import OFFLINE_DEPLOY_SETTINGS, RunnerConfig
from bq_eval.runner.engine.cache import (
    compute_manifest_validation_fingerprint,
    compute_sql_tree_fingerprint,
    is_manifest_validation_cached,
    load_warehouse_template_disk,
    save_manifest_validation_cached,
    save_warehouse_template_disk,
)
from bq_eval.runner.engine.fixtures import (
    BRONZE_LOG_EXTRA_COLS as BRONZE_LOG_EXTRA_COLS,
)
from bq_eval.runner.engine.fixtures import (
    BRONZE_SPAN_EXTRA_COLS as BRONZE_SPAN_EXTRA_COLS,
)
from bq_eval.runner.engine.fixtures import (
    SHAPE3_EXTRA_COLS as SHAPE3_EXTRA_COLS,
)
from bq_eval.runner.engine.loader import OfflineSqlRunner
from bq_eval.runner.engine.procedures import StoredProcedureDef
from bq_eval.runner.engine.tvf import TableFunctionDef

SILVER_BOOT_ORDER: tuple[str, ...] = manifest_paths_for_mode("gold", layer="silver")
GOLD_BOOT_ORDER: tuple[str, ...] = manifest_paths_for_mode("gold", layer="gold")
CI_ONLY_GOLD_BOOT_ORDER: tuple[str, ...] = manifest_ci_only_paths("gold")


@dataclass(frozen=True)
class _CachedWarehouseTemplate:
    boot_files: tuple[str, ...]
    conn: sqlite3.Connection
    defs: dict[tuple[str | None, str], TableFunctionDef]
    views: dict[tuple[str | None, str], TableFunctionDef]
    def_digests: dict[tuple[str | None, str], str]
    view_digests: dict[tuple[str | None, str], str]
    table_columns: dict[str, tuple[str, ...]]
    ddl_table_columns: dict[str, tuple[str, ...]]
    procedures: dict[str, StoredProcedureDef]
    registry_fingerprint: str
    hydrated: list[bool]


_TEMPLATE_CACHE: dict[str, _CachedWarehouseTemplate] = {}
_VALIDATED_SQL_DIRS: set[Path] = set()
_TEMPLATE_LOCK = threading.Lock()


def _ensure_manifest_validated(sql_dir: Path) -> None:
    resolved = sql_dir.resolve()
    if resolved in _VALIDATED_SQL_DIRS:
        return
    manifest_fp = compute_manifest_validation_fingerprint(resolved)
    if not is_manifest_validation_cached(manifest_fp):
        errs = validate_manifest_invariants(resolved)
        if errs:
            raise ValueError(f"Offline runner refused invalid SQL manifest: {'; '.join(errs)}")
        save_manifest_validation_cached(manifest_fp)
    _VALIDATED_SQL_DIRS.add(resolved)


def register_bootstrap(
    runner: OfflineSqlRunner,
    settings: DeploySettings,
    *,
    files: Collection[str] | None = None,
) -> None:
    """Register on `runner` the statements deploy sends for `settings.mode`, in deploy order.

    `files` keeps only the statements of those manifest paths (the CI-only profile boots a
    subset). Raises what `register_sql` raises for a statement the translator cannot run.
    """
    for label, stmt in bootstrap_statements(settings):
        if files is None or label.split("#", 1)[0] in files:
            runner.register_sql(stmt)


def _build_warehouse_template(boot_files: tuple[str, ...]) -> _CachedWarehouseTemplate:
    sql_dir = Path(resolve_packaged_data("sql"))
    _ensure_manifest_validated(sql_dir)
    # Hash both settings fields and derived placeholder values so derived properties invalidate the cache.
    settings_key = {
        **{f"field:{k}": str(v) for k, v in OFFLINE_DEPLOY_SETTINGS.model_dump().items()},
        **{f"ph:{k}": v for k, v in placeholder_values(OFFLINE_DEPLOY_SETTINGS).items()},
    }
    template_fp = compute_sql_tree_fingerprint(sql_dir, boot_files, settings_key)
    disk_meta = load_warehouse_template_disk(template_fp)
    if disk_meta is not None:
        mem_conn = sqlite3.connect(":memory:", check_same_thread=False)
        disk_conn = sqlite3.connect(f"file:{disk_meta.db_path}?mode=ro", uri=True)
        try:
            disk_conn.backup(mem_conn)
        finally:
            disk_conn.close()
        return _CachedWarehouseTemplate(
            boot_files=boot_files,
            conn=mem_conn,
            defs={},
            views={},
            def_digests={},
            view_digests={},
            table_columns=dict(disk_meta.table_columns),
            ddl_table_columns=dict(disk_meta.ddl_table_columns),
            procedures={},
            registry_fingerprint=disk_meta.registry_fingerprint,
            hydrated=[False],
        )

    runner = OfflineSqlRunner(RunnerConfig(default_dataset="agent_eval"))
    bronze_seeds: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("obs_traces._AllSpans", BRONZE_SPAN_EXTRA_COLS),
        ("platform_traces._AllSpans", BRONZE_SPAN_EXTRA_COLS),
        ("obs_logs._AllLogs", BRONZE_LOG_EXTRA_COLS),
        ("platform_logs._AllLogs", BRONZE_LOG_EXTRA_COLS),
        ("silver_restricted.shape3_payloads", SHAPE3_EXTRA_COLS),
    )
    for bronze_table, extra_cols in bronze_seeds:
        runner.load_rows(bronze_table, (), extra_columns=extra_cols)
        sqlite_name = runner._resolve_sqlite_table_name(bronze_table)
        if sqlite_name in runner._table_columns:
            runner._ddl_table_columns[sqlite_name] = runner._table_columns[sqlite_name]
    register_bootstrap(runner, OFFLINE_DEPLOY_SETTINGS, files=boot_files)
    if boot_files == (*SILVER_BOOT_ORDER, *CI_ONLY_GOLD_BOOT_ORDER):
        # Prime disk stage plans for CI_ONLY queries during cold template build so warm/disk-cached
        # CI_ONLY runs never pay cold sqlglot transpilation inside the 5s CPU ceiling.
        if runner.registry.resolve_view("agent_eval", "v_optimizer_gold_export") is not None:
            runner.query("SELECT * FROM `agent_eval.v_optimizer_gold_export`")
        if (
            runner.registry.resolve_view("agent_eval", "v_step2_trace_equivalence_clusters")
            is not None
        ):
            runner.query(
                "SELECT * FROM `agent_eval.v_step2_trace_equivalence_clusters` "
                "ORDER BY equivalence_cluster_id, cluster_rank"
            )
    runner.clear_temp_stages()
    reg_fp = runner.registry.content_fingerprint
    save_warehouse_template_disk(
        template_fp,
        runner.conn,
        runner._table_columns,
        runner._ddl_table_columns,
        reg_fp,
    )
    return _CachedWarehouseTemplate(
        boot_files=boot_files,
        conn=runner.conn,
        defs=dict(runner.registry._defs),
        views=dict(runner.registry._views),
        def_digests=dict(runner.registry._def_digests),
        view_digests=dict(runner.registry._view_digests),
        table_columns=dict(runner._table_columns),
        ddl_table_columns=dict(runner._ddl_table_columns),
        procedures=dict(runner._procedures),
        registry_fingerprint=reg_fp,
        hydrated=[True],
    )


def _get_warehouse_template(profile: str = "full") -> tuple[_CachedWarehouseTemplate, bool]:
    hit = _TEMPLATE_CACHE.get(profile)
    if hit is not None:
        return hit, True
    with _TEMPLATE_LOCK:
        hit = _TEMPLATE_CACHE.get(profile)
        if hit is not None:
            return hit, True
        boot_files = (
            (*SILVER_BOOT_ORDER, *GOLD_BOOT_ORDER)
            if profile == "full"
            else (*SILVER_BOOT_ORDER, *CI_ONLY_GOLD_BOOT_ORDER)
        )
        built = _build_warehouse_template(boot_files)
        _TEMPLATE_CACHE[profile] = built
        return built, False


def _hydrate_runner_from_template(
    runner: OfflineSqlRunner,
    tmpl: _CachedWarehouseTemplate,
) -> None:
    with _TEMPLATE_LOCK:
        if not tmpl.hydrated[0]:
            scratch = OfflineSqlRunner(RunnerConfig(default_dataset="agent_eval"))
            register_bootstrap(scratch, OFFLINE_DEPLOY_SETTINGS, files=tmpl.boot_files)
            tmpl.defs.update(scratch.registry._defs)
            tmpl.views.update(scratch.registry._views)
            tmpl.def_digests.update(scratch.registry._def_digests)
            tmpl.view_digests.update(scratch.registry._view_digests)
            tmpl.procedures.update(scratch._procedures)
            scratch.close()
            tmpl.hydrated[0] = True
        runner.registry._defs = dict(tmpl.defs)
        runner.registry._views = dict(tmpl.views)
        runner.registry._def_digests = dict(tmpl.def_digests)
        runner.registry._view_digests = dict(tmpl.view_digests)
        runner._procedures = dict(tmpl.procedures)
        runner.registry._precomputed_fp = None
        runner.registry._content_fp = None


def _open_runner_from_template(
    tmpl: _CachedWarehouseTemplate,
    config: RunnerConfig | None,
) -> OfflineSqlRunner:
    cfg = config or RunnerConfig(default_dataset="agent_eval")
    if cfg.default_dataset is None:
        cfg = RunnerConfig(
            current_date_utc=cfg.current_date_utc,
            current_timestamp_utc=cfg.current_timestamp_utc,
            session_user=cfg.session_user,
            default_dataset="agent_eval",
        )
    runner = OfflineSqlRunner(cfg)
    with _TEMPLATE_LOCK:
        tmpl.conn.backup(runner.conn)
        is_hydrated = tmpl.hydrated[0]
        if is_hydrated:
            runner.registry._defs = dict(tmpl.defs)
            runner.registry._views = dict(tmpl.views)
            runner.registry._def_digests = dict(tmpl.def_digests)
            runner.registry._view_digests = dict(tmpl.view_digests)
            runner._procedures = dict(tmpl.procedures)
            runner.registry._content_fp = tmpl.registry_fingerprint
        else:
            runner.registry.set_precomputed_fingerprint(tmpl.registry_fingerprint)
            runner._hydrate_registry = lambda: _hydrate_runner_from_template(runner, tmpl)
    runner._table_columns = dict(tmpl.table_columns)
    runner._ddl_table_columns = dict(tmpl.ddl_table_columns)
    return runner


def copy_runner(template: OfflineSqlRunner, config: RunnerConfig) -> OfflineSqlRunner:
    """Return a new runner under `config` with `template`'s tables, rows, views and routines.

    Nothing run on the copy reaches `template`. Cached query stages are not copied; the copy
    builds its own. Raises what `OfflineSqlRunner` raises for an invalid `config`.
    """
    template._ensure_registry_hydrated()
    runner = OfflineSqlRunner(config)
    with _TEMPLATE_LOCK:
        template.conn.backup(runner.conn)
    runner.registry = template.registry.copy(default_dataset=config.default_dataset)
    runner._procedures = dict(template._procedures)
    runner._table_columns = dict(template._table_columns)
    runner._ddl_table_columns = dict(template._ddl_table_columns)
    return runner


def open_silver_gold_runner(config: RunnerConfig | None = None) -> OfflineSqlRunner:
    """Create an in-memory `OfflineSqlRunner` pre-populated with all Silver + Gold schemas & views."""
    tmpl, _ = _get_warehouse_template("full")
    return _open_runner_from_template(tmpl, config)


def open_ci_only_runner(
    config: RunnerConfig | None = None,
) -> tuple[OfflineSqlRunner, str]:
    """Open a Silver + Rule-0/Optimizer runner and report whether template state was warm or cold."""
    if "full" in _TEMPLATE_CACHE:
        return _open_runner_from_template(_TEMPLATE_CACHE["full"], config), "warm"
    tmpl, mem_hit = _get_warehouse_template("ci_only")
    cache_mode = "warm" if mem_hit else ("disk_cached" if not tmpl.hydrated[0] else "cold")
    return _open_runner_from_template(tmpl, config), cache_mode


def _otel_kind_int(raw: str) -> int:
    mapping = {
        "1": 1,
        "INTERNAL": 1,
        "SPAN_KIND_INTERNAL": 1,
        "2": 2,
        "SERVER": 2,
        "SPAN_KIND_SERVER": 2,
        "3": 3,
        "CLIENT": 3,
        "SPAN_KIND_CLIENT": 3,
        "4": 4,
        "PRODUCER": 4,
        "SPAN_KIND_PRODUCER": 4,
        "5": 5,
        "CONSUMER": 5,
        "SPAN_KIND_CONSUMER": 5,
    }
    return mapping.get(raw.strip().upper(), 1)


def _has_positive_tokens(span: OTelGenAISpanRecord) -> bool:
    return (span.prompt_context_tokens + span.output_tokens + span.thinking_tokens) > 0


def _build_gateway_log_row(
    span: OTelGenAISpanRecord,
    eff_span_id: str,
    *,
    is_err: bool,
) -> tuple[str, dict[str, object]]:
    req_id = f"req:{span.trace_id}:{eff_span_id}"
    req_iso = span.start_time.astimezone(UTC).isoformat()
    resolved_app = span.resolved_application_id
    return req_id, {
        "insert_id": f"gw:{req_id}:1",
        "timestamp": req_iso,
        "receive_timestamp": req_iso,
        "log_id": "inference_request",
        "log_name": "projects/showcase-project/logs/inference_request",
        "trace": span.trace_id,
        "span_id": eff_span_id,
        "labels": (
            {"request_type_header": span.request_type_header} if span.request_type_header else {}
        ),
        "json_payload": {
            "client_request_id": req_id,
            "trace_id": span.trace_id,
            "span_id": eff_span_id,
            "attempt_index": 1,
            "caller_app_id": None if resolved_app == "unregistered_app" else resolved_app,
            "request_model": span.model_name,
            "response_model": span.model_name,
            "serving_tier": str(span.serving_traffic_type),
            "server_traffic_type_present": True,
            "http_status_code": span.http_status_code or (500 if is_err else 200),
            "input_tokens": span.prompt_context_tokens,
            "cache_read_tokens": span.cached_input_tokens,
            "cache_write_5m_tokens": span.cache_write_5m_tokens,
            "cache_write_1h_tokens": span.cache_write_1h_tokens,
            "output_tokens": span.output_tokens,
            "reasoning_tokens": span.thinking_tokens,
            "traffic_type": str(span.finops_traffic_type),
        },
        "otel": {"resource": {"attributes": {"service.name": span.service_name}}},
    }


@dataclass(frozen=True)
class _BronzeEnvelopeFields:
    eff_span_id: str
    eff_parent: str | None
    name: str
    kind: int
    is_err: bool
    attrs: dict[str, object]
    res_attrs: dict[str, object]


@dataclass(frozen=True)
class _BronzeRowOptions:
    span_id_override: str | None = None
    parent_override: str | None = None
    keep_parent_override: bool = False
    zero_out_tokens: bool = False
    force_chat_leaf: bool = False
    payload: TracePayloadRecord | None = None


def _build_bronze_envelope(
    span: OTelGenAISpanRecord,
    fields: _BronzeEnvelopeFields,
) -> dict[str, object]:
    return {
        "trace_id": span.trace_id,
        "span_id": fields.eff_span_id,
        "parent_span_id": fields.eff_parent,
        "name": fields.name,
        "kind": fields.kind,
        "start_time": span.start_time.astimezone(UTC).isoformat(),
        "end_time": span.end_time.astimezone(UTC).isoformat(),
        "receive_time": (span.receive_time or span.end_time).astimezone(UTC).isoformat(),
        "status": {"code": 2 if fields.is_err else 1},
        "trace_state": None,
        "attributes": fields.attrs,
        "resource": {"attributes": fields.res_attrs},
        "instrumentation_scope": {"name": "bq_eval.offline"},
        "events": [],
        "links": [],
    }


def _populate_llm_bronze_attrs(
    span: OTelGenAISpanRecord,
    attrs: dict[str, object],
    *,
    eff_span_id: str,
    is_err: bool,
    payload: TracePayloadRecord | None,
) -> dict[str, object] | None:
    attrs["gen_ai.request.model"] = span.model_name
    attrs["gen_ai.response.model"] = span.model_name
    attrs["gen_ai.usage.input_tokens"] = span.uncached_input_tokens
    attrs["gen_ai.usage.cache_read.input_tokens"] = span.cached_input_tokens
    attrs["gen_ai.usage.cache_write.input_tokens"] = (
        span.cache_write_5m_tokens + span.cache_write_1h_tokens
    )
    attrs["gen_ai.usage.output_tokens"] = span.output_tokens
    attrs["gen_ai.usage.reasoning.output_tokens"] = span.thinking_tokens
    if payload is not None:
        attrs.setdefault("gen_ai.input.messages", [{"role": "user", "text": payload.user_prompt}])
        attrs.setdefault(
            "gen_ai.output.messages", [{"role": "assistant", "text": payload.final_response}]
        )
    elif "bq_eval.force_content_missing" not in attrs:
        if "gen_ai.input.messages_ref" not in attrs:
            attrs.setdefault("gen_ai.input.messages", [{"role": "user", "text": "prompt"}])
        if "gen_ai.output.messages_ref" not in attrs:
            attrs.setdefault("gen_ai.output.messages", [{"role": "assistant", "text": "response"}])
    if (
        span.cache_write_5m_tokens > 0
        or span.cache_write_1h_tokens > 0
        or span.request_type_header is not None
    ):
        req_id, gateway_log = _build_gateway_log_row(span, eff_span_id, is_err=is_err)
        attrs["bq_eval.client_request_id"] = req_id
        return gateway_log
    return None


def _populate_standard_span_attrs(
    span: OTelGenAISpanRecord,
    attrs: dict[str, object],
    *,
    force_chat_leaf: bool,
    payload: TracePayloadRecord | None,
) -> bool:
    attrs["gen_ai.operation.name"] = "chat" if force_chat_leaf else str(span.span_kind)
    attrs["gen_ai.agent.name"] = span.agent_name
    optional_pairs = (
        ("outcome.id", span.outcome_id),
        ("outcome.owner", span.outcome_owner),
        ("gen_ai.workflow.name", span.source_mode),
        ("gen_ai.skill.name", span.skill_id),
        ("bq_eval.skill_version", span.skill_version),
        ("gen_ai.conversation.id", span.session_id),
        ("bq_eval.turn_index", span.turn_index),
        ("http.response.status_code", span.http_status_code),
    )
    attrs.update({k: v for k, v in optional_pairs if v is not None and v != ""})
    if span.skill_id and str(attrs.get("bq_eval.omit_skill_sha256", "")).lower() != "true":
        if "bq_eval.skill.sha256" in attrs and "bq_eval.skill_sha256" not in attrs:
            attrs["bq_eval.skill_sha256"] = attrs["bq_eval.skill.sha256"]
        attrs.setdefault("bq_eval.skill_sha256", "0" * 64)
    attrs["bq_eval.traffic_type"] = str(span.finops_traffic_type)
    attrs["bq_eval.serving_tier"] = str(span.serving_traffic_type)
    if "gen_ai.request.previous_interaction_id" in attrs:
        attrs.setdefault(
            "bq_eval.previous_interaction_id",
            attrs["gen_ai.request.previous_interaction_id"],
        )

    tool_failed = (
        span.span_kind == GenAISpanKind.EXECUTE_TOOL
        and (span.tool_call_status or "SUCCESS") != "SUCCESS"
    )
    is_err = span.status_code == "ERROR" or tool_failed
    if not span.rule0_pass or tool_failed:
        attrs["bq_eval.app_failed"] = "true"
    if is_err:
        attrs.setdefault("error.type", span.tool_call_status or "ERROR")
    if (span.span_kind == GenAISpanKind.EXECUTE_TOOL or span.tool_name) and not force_chat_leaf:
        attrs["gen_ai.tool.name"] = span.tool_name or "tool"
        if span.span_kind == GenAISpanKind.EXECUTE_TOOL:
            attrs.setdefault("gen_ai.tool.call.arguments", "{}")
            attrs.setdefault(
                "gen_ai.tool.call.result",
                payload.retrieved_context if payload is not None else '{"status":"ok"}',
            )
    return is_err


def _build_bronze_span_row(
    span: OTelGenAISpanRecord,
    options: _BronzeRowOptions | None = None,
) -> tuple[dict[str, object], dict[str, object] | None]:
    opts = options or _BronzeRowOptions()
    eff_span_id = opts.span_id_override or span.span_id
    eff_parent = opts.parent_override if opts.keep_parent_override else span.parent_span_id
    attrs: dict[str, object] = dict(span.attributes)
    resolved_app = span.resolved_application_id
    res_pairs = (
        ("service.name", span.service_name),
        ("apphub.application.id", None if resolved_app == "unregistered_app" else resolved_app),
        ("apphub.service.id", span.gcp_apphub_service_id),
        ("apphub.workload.id", span.gcp_apphub_workload_id),
    )
    res_attrs: dict[str, object] = {k: v for k, v in res_pairs if v}

    if span.span_name == "outcome.closed":
        if span.outcome_id:
            attrs.setdefault("outcome.id", span.outcome_id)
        if span.outcome_owner:
            attrs.setdefault("outcome.owner", span.outcome_owner)
        if not span.rule0_pass:
            attrs["bq_eval.app_failed"] = "true"
        eval_log: dict[str, object] | None = None
        raw_ver = attrs.get("outcome.verified")
        if raw_ver is not None and str(raw_ver).strip().lower() not in {"true", "verified", "pass"}:
            req_iso = span.start_time.astimezone(UTC).isoformat()
            eval_log = {
                "insert_id": f"ev:{span.trace_id}:{eff_span_id}",
                "timestamp": req_iso,
                "receive_timestamp": req_iso,
                "log_id": "gen_ai.evaluation.result",
                "log_name": "projects/showcase-project/logs/gen_ai.evaluation.result",
                "trace": span.trace_id,
                "span_id": eff_span_id,
                "labels": {
                    "outcome.id": str(attrs.get("outcome.id") or ""),
                    "gen_ai.evaluation.score.label": str(attrs["outcome.verified"]),
                },
                "json_payload": None,
                "otel": {"resource": {"attributes": {"service.name": span.service_name}}},
            }
        return (
            _build_bronze_envelope(
                span,
                _BronzeEnvelopeFields(
                    eff_span_id=eff_span_id,
                    eff_parent=eff_parent,
                    name="outcome.closed",
                    kind=_otel_kind_int(span.otel_span_kind),
                    is_err=span.status_code == "ERROR",
                    attrs=attrs,
                    res_attrs=res_attrs,
                ),
            ),
            eval_log,
        )

    is_err = _populate_standard_span_attrs(
        span,
        attrs,
        force_chat_leaf=opts.force_chat_leaf,
        payload=opts.payload,
    )
    gateway_log: dict[str, object] | None = None
    is_llm = _has_positive_tokens(span) or (
        bool(span.model_name)
        and span.model_name != "none"
        and span.span_kind != GenAISpanKind.EXECUTE_TOOL
    )
    if not opts.zero_out_tokens and is_llm:
        gateway_log = _populate_llm_bronze_attrs(
            span,
            attrs,
            eff_span_id=eff_span_id,
            is_err=is_err,
            payload=opts.payload,
        )

    return (
        _build_bronze_envelope(
            span,
            _BronzeEnvelopeFields(
                eff_span_id=eff_span_id,
                eff_parent=eff_parent,
                name="chat" if opts.force_chat_leaf else span.span_name,
                kind=3 if opts.force_chat_leaf else _otel_kind_int(span.otel_span_kind),
                is_err=is_err,
                attrs=attrs,
                res_attrs=res_attrs,
            ),
        ),
        gateway_log,
    )


def _resolve_app_storage_usd(spans: Sequence[OTelGenAISpanRecord], app_id: str) -> float:
    for s in spans:
        if s.resolved_application_id == app_id and "outcome.storage_usd" in s.attributes:
            try:
                parsed = float(str(s.attributes["outcome.storage_usd"]))
            except ValueError:
                return 0.000020
            return parsed if parsed >= 0.0 else 0.000020
    return 0.000020


def spans_to_bronze_bundle(
    spans: Sequence[OTelGenAISpanRecord],
    *,
    payloads: Sequence[TracePayloadRecord] = (),
    sla_latency_ms: float = 5000.0,
) -> tuple[
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
    list[dict[str, object]],
]:
    """Convert `OTelGenAISpanRecord` inputs into Bronze `_AllSpans`, `_AllLogs`, `app_registry`, and threshold rows."""
    payload_by_trace = {p.trace_id: p for p in payloads}
    by_trace: dict[str, list[OTelGenAISpanRecord]] = {}
    for sp in spans:
        by_trace.setdefault(sp.trace_id, []).append(sp)

    enclosing_tok_parents: set[tuple[str, str]] = set()
    for tid, t_spans in by_trace.items():
        tok_ids = {s.span_id for s in t_spans if _has_positive_tokens(s)}
        for s in t_spans:
            if _has_positive_tokens(s) and s.parent_span_id in tok_ids:
                enclosing_tok_parents.add((tid, s.parent_span_id))

    bronze_spans: list[dict[str, object]] = []
    bronze_logs: list[dict[str, object]] = []
    app_meta: dict[str, tuple[str, str]] = {}

    for sp in spans:
        app_id = sp.resolved_application_id
        if app_id != "unregistered_app" and app_id not in app_meta:
            bu = str(
                sp.attributes.get("gcp.apphub.business_unit")
                or sp.attributes.get("business_unit")
                or "unassigned_bu"
            )
            cc = str(
                sp.attributes.get("gcp.apphub.cost_center")
                or sp.attributes.get("cost_center")
                or "UNASSIGNED"
            )
            app_meta[app_id] = (bu, cc)

        pl = payload_by_trace.get(sp.trace_id)
        if (sp.trace_id, sp.span_id) in enclosing_tok_parents:
            wrap_row, _ = _build_bronze_span_row(
                sp, _BronzeRowOptions(zero_out_tokens=True, payload=pl)
            )
            leaf_row, gw_log = _build_bronze_span_row(
                sp,
                _BronzeRowOptions(
                    span_id_override=f"{sp.span_id}__llm",
                    parent_override=sp.span_id,
                    keep_parent_override=True,
                    force_chat_leaf=True,
                    payload=pl,
                ),
            )
            bronze_spans.extend((wrap_row, leaf_row))
            if gw_log is not None:
                bronze_logs.append(gw_log)
        else:
            row, gw_log = _build_bronze_span_row(sp, _BronzeRowOptions(payload=pl))
            bronze_spans.append(row)
            if gw_log is not None:
                bronze_logs.append(gw_log)

    app_rows: list[dict[str, object]] = [
        {
            "app_id": app_id,
            "agent_id": None,
            "apphub_application_id": app_id,
            "service_name": None,
            "environment": "prod",
            "allowed_landing_places": [
                "test-proj.obs_traces._AllSpans",
                "showcase-project.obs_traces._AllSpans",
            ],
            "owner": "offline-owner",
            "business_unit": bu,
            "risk_tier": "RL-3b",
            "payload_profile": "ephemeral_sample",
            "sampling_mode": "full",
            "barrier_domain": None,
            "runtime_lane": "agent_runtime",
            "mrm_model_id": None,
            "validation_expiry_date": None,
            "effective_from": "2020-01-01T00:00:00+00:00",
            "effective_to": None,
        }
        for app_id, (bu, _) in sorted(app_meta.items())
    ]
    threshold_rows: list[dict[str, object]] = [
        {
            "apphub_application_id": app_id,
            "display_name": app_id,
            "cost_center": cc,
            "sla_latency_ms": float(sla_latency_ms),
            "max_tool_calls": 8,
            "monthly_budget_usd": None,
            "is_external_counterparty": (
                str(
                    next(
                        (
                            s.attributes.get("apphub.external")
                            for s in spans
                            if s.resolved_application_id == app_id
                        ),
                        "false",
                    )
                ).lower()
                == "true"
            ),
            "storage_usd_per_outcome": _resolve_app_storage_usd(spans, app_id),
            "autonomy_tier": "HUMAN_IN_LOOP",
            "lifecycle_track_policy": "long_term_ga_only",
            "funded_gsus": 0.0,
            "spillover_tier": "standard",
            "pt_commitment_months": 0,
            "updated_at": "2026-01-01T00:00:00+00:00",
        }
        for app_id, (_, cc) in sorted(app_meta.items())
    ]
    return bronze_spans, bronze_logs, app_rows, threshold_rows


def _seed_runner_skills_and_tools(
    runner: OfflineSqlRunner,
    spans: Sequence[OTelGenAISpanRecord],
) -> None:
    skill_keys: dict[tuple[str, str], tuple[str, str, str | None]] = {}
    tool_keys: dict[tuple[str, str], tuple[bool, bool, bool]] = {}
    for sp in spans:
        app_id = sp.resolved_application_id
        if app_id == "unregistered_app":
            continue
        if sp.skill_id:
            sha = str(
                sp.attributes.get("bq_eval.skill_sha256")
                or sp.attributes.get("bq_eval.skill.sha256")
                or ("0" * 64)
            )
            raw_prot = sp.attributes.get("bq_eval.skill.protected_block_sha256")
            skill_keys[(app_id, sp.skill_id)] = (
                sp.skill_version or "1.0.0",
                sha,
                str(raw_prot) if raw_prot else None,
            )
        if sp.tool_name and not sp.attributes.get("bq_eval.unregistered_tool"):
            ws = str(sp.attributes.get("bq_eval.writes_state", "false")).lower() == "true"
            mw = str(sp.attributes.get("bq_eval.modifies_workspace", "false")).lower() == "true"
            ec = str(sp.attributes.get("bq_eval.executes_code", "false")).lower() == "true"
            prev = tool_keys.get((app_id, sp.tool_name), (False, False, False))
            tool_keys[(app_id, sp.tool_name)] = (prev[0] or ws, prev[1] or mw, prev[2] or ec)
    if skill_keys:
        runner.load_rows(
            "silver_ref.skill_registry",
            [
                {
                    "app_id": app_id,
                    "skill_name": sk_name,
                    "skill_version": ver,
                    "skill_sha256": sha,
                    "protected_block_sha256": prot,
                    "effective_from": "2020-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
                for (app_id, sk_name), (ver, sha, prot) in sorted(skill_keys.items())
            ],
            append=True,
        )
    if tool_keys:
        runner.load_rows(
            "silver_ref.tools",
            [
                {
                    "app_id": app_id,
                    "tool_name": t_name,
                    "writes_state": ws,
                    "modifies_workspace": mw,
                    "executes_code": ec,
                    "sends_external_reply": False,
                    "returns_pii": False,
                    "creates_ticket": False,
                    "effective_from": "1970-01-01T00:00:00+00:00",
                    "effective_to": None,
                }
                for (app_id, t_name), (ws, mw, ec) in sorted(tool_keys.items())
            ],
            append=True,
        )


def populate_runner_from_spans(
    runner: OfflineSqlRunner,
    spans: Sequence[OTelGenAISpanRecord],
    *,
    payloads: Sequence[TracePayloadRecord] = (),
    sla_latency_ms: float = 5000.0,
    bq_query_jobs: Sequence[BqQueryCostRow] = (),
) -> None:
    """Populate `runner` with Bronze/Silver/Gold rows derived from `spans`."""
    bronze_spans, bronze_logs, app_rows, threshold_rows = spans_to_bronze_bundle(
        spans,
        payloads=payloads,
        sla_latency_ms=sla_latency_ms,
    )
    runner.load_rows("obs_traces._AllSpans", bronze_spans, extra_columns=BRONZE_SPAN_EXTRA_COLS)
    native_log_ids = {"inference_request", "aiplatform.googleapis.com/inference_request"}
    obs_logs = [row for row in bronze_logs if row.get("log_id") not in native_log_ids]
    platform_logs = [row for row in bronze_logs if row.get("log_id") in native_log_ids]
    runner.load_rows("obs_logs._AllLogs", obs_logs, extra_columns=BRONZE_LOG_EXTRA_COLS)
    runner.load_rows("platform_logs._AllLogs", platform_logs, extra_columns=BRONZE_LOG_EXTRA_COLS)
    if app_rows:
        runner.load_rows("silver_ref.app_registry", app_rows, append=True)
    _seed_runner_skills_and_tools(runner, spans)
    if threshold_rows:
        runner.load_rows("agent_eval.workload_thresholds", threshold_rows, append=True)
        owner_rows = [
            {
                "apphub_application_id": row["apphub_application_id"],
                "owner_email": "offline@example.invalid",
                "updated_at": row["updated_at"],
            }
            for row in threshold_rows
        ]
        runner.load_rows("agent_eval_internal.workload_owners", owner_rows, append=True)
    if bq_query_jobs:
        default_job_ts = (
            min(s.start_time.astimezone(UTC) for s in spans).isoformat()
            if spans
            else "2026-01-01T00:00:00+00:00"
        )
        runner.load_rows(
            "agent_eval.bq_query_jobs",
            [
                {
                    "job_id": j.job_id,
                    "apphub_application_id": j.apphub_application_id,
                    "outcome_id": j.outcome_id,
                    "total_bytes_billed": j.total_bytes_billed,
                    "total_slot_ms": j.total_slot_ms,
                    "pricing_mode": j.pricing_mode,
                    "query_cost_usd": j.query_cost_usd,
                    "created_at": default_job_ts,
                }
                for j in bq_query_jobs
            ],
            append=True,
        )

    bus = {"__unowned__", *(str(r["business_unit"]) for r in app_rows)}
    runner.load_rows(
        "silver_internal.unit_entitlements",
        [
            {
                "principal_email": runner.config.session_user,
                "business_unit": bu,
                "tenant_id": "*",
            }
            for bu in sorted(bus)
        ],
        append=True,
    )
