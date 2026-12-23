"""Two-project region-to-hub live proof orchestrator and receipt validator.

Executes the 10-step proof sequence through `RegionHubProofPort` so the live BigQuery CLI
adapter, `--plan` command preview, and offline runner rehearsal share identical step logic,
parity comparison, free-text checks, and air-gapped receipt assembly.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from bq_eval.core.contract.deploy_settings import DeploySettings
from bq_eval.core.contract.handoff import (
    TRANSFERRED_HANDOFF_TABLES,
    HandoffTransferReceipt,
    HandoffTransferSpec,
)
from bq_eval.core.engine.handoff_parity import (
    ViewParityRecord,
    ViewQueryData,
    classify_error_class,
    compare_hub_and_region_view,
    extract_view_names,
)
from bq_eval.core.engine.live_proof_seed import RegionProofSeedBundle, build_region_proof_seed
from bq_eval.core.engine.sql_render import bootstrap_statements
from bq_eval.deploy.engine.region_hub_proof_cli import (
    DRIVER_LABEL_KEY,
    DRIVER_LABEL_VALUE,
    BridgeBucketResult,
    DeployStepResult,
    IdentityProvisionResult,
    RegionHubProofConfig,
    RegionHubProofPort,
    TeardownRequest,
    TeardownResult,
)
from bq_eval.deploy.engine.region_hub_proof_ddl import (
    deploy_settings_for,
    hub_datasets_for,
    prefixed_dataset,
    region_datasets_for,
    validate_dataset_prefix,
)

RECEIPT_SCHEMA_VERSION = "1.0"
DEFAULT_RECEIPT_REL_PATH = Path("benchmarks/results/region_hub_live_receipt.json")
_HEX_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_RECEIPT_LEAK_RE = re.compile(
    r"(?:iam\.gserviceaccount\.com|gs://|/usr/local/" + r"google|/tmp/bqeval)",
    re.IGNORECASE,
)


class RegionHubProofError(RuntimeError):
    """Raised when a proof step fails so the driver stops immediately with a clear message."""

    def __init__(self, step: str, message: str) -> None:
        self.step = step
        super().__init__(f"[{step}] {message}")


@dataclass(frozen=True)
class ProofRunProvenance:
    """Repository state recorded during preflight."""

    sql_file_sha256: Mapping[str, str]
    git_commit_sha: str
    git_dirty: bool


def _receipt_dict(receipt: HandoffTransferReceipt | None, *, status: str) -> dict[str, object]:
    if receipt is None:
        return {"status": status}
    return {
        "status": status,
        "source_region": receipt.source_region,
        "batch_id": receipt.batch_id,
        "window_from_time": receipt.window_from_time,
        "window_to_time": receipt.window_to_time,
        "transport_mode": receipt.transport_mode,
        "trace_eval_count": receipt.trace_eval_count,
        "outcome_count": receipt.outcome_count,
        "outcome_trace_count": receipt.outcome_trace_count,
        "eval_verdict_count": receipt.eval_verdict_count,
        "sme_label_count": receipt.sme_label_count,
        "bq_query_job_count": receipt.bq_query_job_count,
        "staging_run_count": receipt.staging_run_count,
        "open_waterfall_count": receipt.open_waterfall_count,
        "open_kpi_count": receipt.open_kpi_count,
        "manifest_sha256": receipt.manifest_sha256,
    }


def _deploy_dict(res: DeployStepResult) -> dict[str, object]:
    return {
        "mode": res.mode,
        "statements_total": res.statements_total,
        "statements_applied": res.statements_applied,
        "statements_skipped": res.statements_skipped,
        "statements_failed": res.statements_failed,
        "standin_table_count": res.standin_table_count,
    }


def _select_sql(columns: str, relation: str, *, suffix: str = "") -> str:
    tail = f" {suffix}" if suffix else ""
    return f"SELECT {columns} FROM {relation}{tail}"  # noqa: S608


def _probe_query_count(
    port: RegionHubProofPort,
    role: str,
    sql: str,
    *,
    expect_zero: bool = False,
) -> dict[str, object]:
    if port.adapter_kind == "plan":
        port.run_query("region" if role == "region" else "hub", sql)
        return {"ok": True, "status": "planned", "row_count": None, "error_class": None}
    try:
        _, rows = port.run_query("region" if role == "region" else "hub", sql)
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        return {"ok": False, "row_count": None, "error_class": classify_error_class(exc)}
    count_val = int(str(rows[0].get("row_count") or 0)) if rows else 0
    return {
        "ok": (count_val == 0) if expect_zero else True,
        "row_count": count_val,
        "error_class": None,
    }


def _run_negative_access_checks(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
    seed: RegionProofSeedBundle,
    transfer_sa: str | None,
) -> dict[str, object]:
    if port.adapter_kind == "offline_runner" or transfer_sa is None:
        return {
            "status": "not_exercised_offline",
            "region_gold": {"denied": None, "error_class": None},
            "region_restricted_silver": {"denied": None, "error_class": None},
        }
    gold_internal_ds = prefixed_dataset(config.dataset_prefix, "agent_eval_internal")
    silver_restricted_ds = prefixed_dataset(config.dataset_prefix, "silver_restricted")
    gold_sql = _select_sql(
        "1 AS ok", f"`{config.region_project}.{gold_internal_ds}.eval_results`", suffix="LIMIT 1"
    )
    restricted_sql = _select_sql(
        "COUNT(*) AS cnt",
        f"`{config.region_project}.{silver_restricted_ds}.events`"
        f"(TIMESTAMP '{seed.window_from}', TIMESTAMP '{seed.window_to}')",
    )
    if port.adapter_kind == "plan":
        port.run_query("hub", gold_sql, as_identity=transfer_sa)
        port.run_query("hub", restricted_sql, as_identity=transfer_sa)
        return {
            "status": "planned",
            "region_gold": {"denied": None, "error_class": None},
            "region_restricted_silver": {"denied": None, "error_class": None},
        }

    results: dict[str, dict[str, object]] = {}
    for key, sql in (("region_gold", gold_sql), ("region_restricted_silver", restricted_sql)):
        try:
            port.run_query("hub", sql, as_identity=transfer_sa)
        except (OSError, RuntimeError, ValueError) as exc:
            results[key] = {"denied": True, "error_class": classify_error_class(exc)}
        else:
            raise RegionHubProofError(
                "negative_checks",
                f"Transfer service account was unexpectedly allowed to read {key}.",
            )
    return {"status": "verified", **results}


def _compare_all_hub_views(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
    *,
    hub_views: Sequence[str],
    region_views: set[str],
) -> list[dict[str, object]]:
    records: list[ViewParityRecord] = []
    gold_ds = prefixed_dataset(config.dataset_prefix, "agent_eval")
    for view_name in hub_views:
        hub_sql = _select_sql("*", f"`{config.hub_project}.{gold_ds}.{view_name}`")
        reg_sql = _select_sql("*", f"`{config.region_project}.{gold_ds}.{view_name}`")
        if port.adapter_kind == "plan":
            port.run_query("hub", hub_sql)
            if view_name in region_views:
                port.run_query("region", reg_sql)
            records.append(
                ViewParityRecord(
                    view_name=view_name,
                    status="equal" if view_name in region_views else "not_comparable",
                    hub_rows=None,
                    region_rows=None,
                    reason=""
                    if view_name in region_views
                    else "hub_only_view_not_in_regional_eval",
                )
            )
            continue

        try:
            hub_cols, hub_rows = port.run_query("hub", hub_sql)
        except (OSError, RuntimeError, ValueError, KeyError) as exc:
            records.append(
                ViewParityRecord(
                    view_name=view_name,
                    status="plan_error",
                    hub_rows=None,
                    region_rows=None,
                    reason="hub_query_or_plan_error",
                    error_class=classify_error_class(exc),
                )
            )
            continue

        if view_name not in region_views:
            records.append(
                ViewParityRecord(
                    view_name=view_name,
                    status="not_comparable",
                    hub_rows=len(hub_rows),
                    region_rows=None,
                    reason="hub_only_view_not_in_regional_eval",
                )
            )
            continue

        try:
            reg_cols, reg_rows = port.run_query("region", reg_sql)
        except (OSError, RuntimeError, ValueError, KeyError) as exc:
            records.append(
                ViewParityRecord(
                    view_name=view_name,
                    status="plan_error",
                    hub_rows=len(hub_rows),
                    region_rows=None,
                    reason="region_query_or_plan_error",
                    error_class=classify_error_class(exc),
                )
            )
            continue

        records.append(
            compare_hub_and_region_view(
                view_name,
                source_region=config.source_region,
                hub=ViewQueryData(columns=hub_cols, rows=hub_rows),
                region=ViewQueryData(columns=reg_cols, rows=reg_rows),
            )
        )
    return [rec.to_dict() for rec in records]


def _compare_staged_summary_parity(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
) -> dict[str, object]:
    view_name = "v_agent_eval_and_finops_summary__vs__v_staged_agent_eval_and_finops_summary"
    gold_ds = prefixed_dataset(config.dataset_prefix, "agent_eval")
    hub_sql = _select_sql("*", f"`{config.hub_project}.{gold_ds}.v_agent_eval_and_finops_summary`")
    reg_sql = _select_sql(
        "*", f"`{config.region_project}.{gold_ds}.v_staged_agent_eval_and_finops_summary`"
    )
    if port.adapter_kind == "plan":
        port.run_query("hub", hub_sql)
        port.run_query("region", reg_sql)
        return ViewParityRecord(
            view_name=view_name, status="equal", hub_rows=None, region_rows=None, reason=""
        ).to_dict()
    try:
        hub_cols, hub_rows = port.run_query("hub", hub_sql)
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        return ViewParityRecord(
            view_name=view_name,
            status="plan_error",
            hub_rows=None,
            region_rows=None,
            reason="hub_query_or_plan_error",
            error_class=classify_error_class(exc),
        ).to_dict()
    try:
        reg_cols, reg_rows = port.run_query("region", reg_sql)
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        return ViewParityRecord(
            view_name=view_name,
            status="plan_error",
            hub_rows=len(hub_rows),
            region_rows=None,
            reason="region_query_or_plan_error",
            error_class=classify_error_class(exc),
        ).to_dict()
    return compare_hub_and_region_view(
        view_name,
        source_region=config.source_region,
        hub=ViewQueryData(columns=hub_cols, rows=hub_rows),
        region=ViewQueryData(columns=reg_cols, rows=reg_rows),
    ).to_dict()


def _audit_free_text(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
    seed: RegionProofSeedBundle,
) -> dict[str, object]:
    sentinel = seed.free_text_sentinel
    email = seed.free_text_email
    handoff_ds = prefixed_dataset(config.dataset_prefix, "agent_eval_handoff")
    silver_internal_ds = prefixed_dataset(config.dataset_prefix, "silver_internal")
    hub_tables: dict[str, bool] = {}
    for table_name in TRANSFERRED_HANDOFF_TABLES:
        sql = _select_sql("*", f"`{config.hub_project}.{handoff_ds}.{table_name}`")
        if port.adapter_kind == "plan":
            port.run_query("hub", sql)
            hub_tables[table_name] = False
            continue
        _, rows = port.run_query("hub", sql)
        found = any(
            sentinel in str(val) or email in str(val)
            for row in rows
            for val in row.values()
            if val is not None
        )
        hub_tables[table_name] = found

    reg_sql = _select_sql(
        "payload_json", f"`{config.region_project}.{silver_internal_ds}.workflow_events_app`"
    )
    if port.adapter_kind == "plan":
        port.run_query("region", reg_sql)
        region_present = True
    else:
        _, reg_rows = port.run_query("region", reg_sql)
        region_present = any(sentinel in str(row.get("payload_json") or "") for row in reg_rows)
    return {
        "region_restricted_present": region_present,
        "hub_tables": hub_tables,
        "any_hub_leak": any(hub_tables.values()),
    }


def _write_receipt_and_sha256sums(
    payload: Mapping[str, object],
    receipt_path: Path,
) -> str:
    rendered = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    receipt_path.write_text(rendered, encoding="utf-8")
    digest = hashlib.sha256(rendered.encode("utf-8")).hexdigest()
    sums_path = receipt_path.parent / "SHA256SUMS"
    target_name = receipt_path.name
    lines = sums_path.read_text(encoding="utf-8").splitlines() if sums_path.is_file() else []
    updated = False
    new_lines: list[str] = []
    for line in lines:
        parts = line.split()
        if len(parts) == 2 and parts[1] == target_name:
            new_lines.append(f"{digest}  {target_name}")
            updated = True
        else:
            new_lines.append(line)
    if not updated:
        new_lines.append(f"{digest}  {target_name}")
    sums_path.write_text("\n".join(new_lines) + "\n", encoding="utf-8")
    return digest


def _teardown_dict(res: TeardownResult) -> dict[str, object]:
    return {
        "status": res.status,
        "deleted_datasets": list(res.deleted_datasets),
        "refused_unlabelled": list(res.refused_unlabelled),
        "deleted_service_account": res.deleted_service_account,
        "deleted_bucket_objects": res.deleted_bucket_objects,
        "deleted_bucket": res.deleted_bucket,
    }


def _check_preflight(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
) -> None:
    reg_bad = port.preflight_check_datasets(
        "region", config.region_project, region_datasets_for(config.dataset_prefix)
    )
    hub_bad = port.preflight_check_datasets(
        "hub", config.hub_project, hub_datasets_for(config.dataset_prefix)
    )
    if reg_bad or hub_bad:
        raise RegionHubProofError(
            "preflight",
            "Refusing to start because existing datasets lack driver label "
            f"{DRIVER_LABEL_KEY}={DRIVER_LABEL_VALUE}: "
            f"region={reg_bad}, hub={hub_bad}",
        )


def _deploy_both_projects(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
) -> tuple[DeployStepResult, DeployStepResult, list[str], set[str]]:
    reg_settings = deploy_settings_for(config, "regional-eval")
    hub_settings = deploy_settings_for(config, "gold-hub")
    reg_stmts = bootstrap_statements(reg_settings, config.sql_dir)
    hub_stmts = bootstrap_statements(hub_settings, config.sql_dir)

    port.label_datasets("region", config.region_project, region_datasets_for(config.dataset_prefix))
    port.label_datasets("hub", config.hub_project, hub_datasets_for(config.dataset_prefix))
    port.ensure_bronze_tables("region", config.region_project, reg_settings)

    reg_deploy = port.deploy_mode("region", reg_settings, reg_stmts)
    if reg_deploy.statements_failed > 0 or reg_deploy.errors:
        raise RegionHubProofError(
            "deploy_region",
            f"regional-eval deploy failed: {'; '.join(reg_deploy.errors[:3])}",
        )
    hub_deploy = port.deploy_mode("hub", hub_settings, hub_stmts)
    if hub_deploy.statements_failed > 0 or hub_deploy.errors:
        raise RegionHubProofError(
            "deploy_hub",
            f"gold-hub deploy failed: {'; '.join(hub_deploy.errors[:3])}",
        )
    if hub_deploy.standin_table_count != 0:
        raise RegionHubProofError(
            "deploy_hub",
            f"Expected 0 stand-in tables at hub, found {hub_deploy.standin_table_count}.",
        )
    return (
        reg_deploy,
        hub_deploy,
        extract_view_names(hub_stmts),
        set(extract_view_names(reg_stmts)),
    )


def _run_staging_and_probes(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
    seed: RegionProofSeedBundle,
) -> tuple[dict[str, object], list[dict[str, object]]]:
    p = config.dataset_prefix
    silver_open_ds = prefixed_dataset(p, "silver_open")
    gold_ds = prefixed_dataset(p, "agent_eval")
    gold_int_ds = prefixed_dataset(p, "agent_eval_internal")
    handoff_ds = prefixed_dataset(p, "agent_eval_handoff")
    events_probe = _probe_query_count(
        port,
        "region",
        _select_sql(
            "COUNT(*) AS row_count",
            f"`{config.region_project}.{silver_open_ds}.events_open`"
            f"(TIMESTAMP '{seed.window_from}', TIMESTAMP '{seed.window_to}')",
        ),
    )
    rule_gate_probe = _probe_query_count(
        port,
        "region",
        _select_sql(
            "COUNT(*) AS row_count",
            f"`{config.region_project}.{gold_ds}.gold_trace_sql_evaluation`"
            f"(TIMESTAMP '{seed.window_from}', TIMESTAMP '{seed.window_to}')",
        ),
    )
    args = (f"TIMESTAMP '{seed.window_from}'", f"TIMESTAMP '{seed.window_to}'")
    port.call_procedure("region", f"{gold_ds}.refresh_gold_open_staging", args)
    port.call_procedure("region", f"{gold_int_ds}.refresh_gold_restricted_staging", args)
    _, staging_rows = port.run_query(
        "region",
        _select_sql(
            "source_region, run_status",
            f"`{config.region_project}.{handoff_ds}.gold_handoff_staging_runs`",
        ),
    )
    probes: dict[str, object] = {
        "events_open_3level": events_probe,
        "rule_gate_chain": rule_gate_probe,
    }
    return probes, staging_rows


def _run_transfers(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
    seed: RegionProofSeedBundle,
) -> tuple[
    IdentityProvisionResult,
    HandoffTransferReceipt,
    dict[str, object],
    BridgeBucketResult,
    HandoffTransferReceipt | None,
]:
    identity = port.provision_transfer_identity(config)
    handoff_ds = prefixed_dataset(config.dataset_prefix, "agent_eval_handoff")
    same_loc_spec = HandoffTransferSpec(
        source_region=config.source_region,
        from_time=seed.window_from,
        to_time=seed.window_to,
        source_project=config.region_project,
        hub_project=config.hub_project,
        source_handoff_dataset=handoff_ds,
        hub_handoff_dataset=handoff_ds,
        transport="bq_same_location",
        batch_id=f"xfer-{config.source_region}-{config.run_id}-same",
    )
    try:
        same_loc_receipt = port.run_same_location_transfer(
            same_loc_spec, as_identity=identity.service_account_email
        )
    except (OSError, RuntimeError, ValueError) as exc:
        raise RegionHubProofError(
            "same_location_transfer",
            f"Same-location transfer failed ({classify_error_class(exc)}): {exc}",
        ) from exc

    neg_checks = _run_negative_access_checks(config, port, seed, identity.service_account_email)
    bucket_res = port.ensure_bridge_bucket(config, identity.service_account_email)
    gcs_receipt: HandoffTransferReceipt | None = None
    if bucket_res.status != "not_exercised_offline":
        gold_ds = prefixed_dataset(config.dataset_prefix, "agent_eval")
        gold_int_ds = prefixed_dataset(config.dataset_prefix, "agent_eval_internal")
        # Refresh both regional staging writers so `staged_at` advances past Step 5's watermark
        # and Mode-3 GCS bridge exercises real non-empty Parquet export and LOAD DATA paths.
        port.call_procedure(
            "region",
            f"{gold_ds}.refresh_gold_open_staging",
            [f"TIMESTAMP '{seed.window_from}'", f"TIMESTAMP '{seed.window_to}'"],
        )
        port.call_procedure(
            "region",
            f"{gold_int_ds}.refresh_gold_restricted_staging",
            [f"TIMESTAMP '{seed.window_from}'", f"TIMESTAMP '{seed.window_to}'"],
        )
        gcs_spec = HandoffTransferSpec(
            source_region=config.source_region,
            from_time=seed.window_from,
            to_time=seed.window_to,
            source_project=config.region_project,
            hub_project=config.hub_project,
            source_handoff_dataset=handoff_ds,
            hub_handoff_dataset=handoff_ds,
            transport="gcs_bridge",
            staging_gcs_uri=bucket_res.staging_gcs_uri,
            batch_id=f"xfer-{config.source_region}-{config.run_id}-gcs",
        )
        try:
            gcs_receipt = port.run_gcs_bridge_transfer(
                gcs_spec, as_identity=identity.service_account_email
            )
        except (OSError, RuntimeError, ValueError) as exc:
            raise RegionHubProofError(
                "gcs_bridge_transfer",
                f"GCS bridge transfer failed ({classify_error_class(exc)}): {exc}",
            ) from exc
    return identity, same_loc_receipt, neg_checks, bucket_res, gcs_receipt


def run_region_hub_proof(
    config: RegionHubProofConfig,
    port: RegionHubProofPort,
    *,
    provenance: ProofRunProvenance,
) -> dict[str, object]:
    """Run the 10-step region-to-hub proof (or `--teardown-only` / `--plan`) through `port`.

    Stops on the first failure with `RegionHubProofError`. Writes an air-gapped receipt
    to `config.receipt_out` and updates `SHA256SUMS` unless running `--teardown-only` or `--plan`.
    """
    validate_dataset_prefix(config.dataset_prefix)
    reg_datasets = region_datasets_for(config.dataset_prefix)
    hub_datasets = hub_datasets_for(config.dataset_prefix)
    if config.teardown_only:
        td = port.teardown(
            TeardownRequest(
                region_project=config.region_project,
                hub_project=config.hub_project,
                region_datasets=reg_datasets,
                hub_datasets=hub_datasets,
                bridge_bucket=config.bridge_bucket,
                created_bucket=False,
                bridge_prefix=(
                    f"gs://{config.bridge_bucket}/bq-eval-proof/{config.run_id}"
                    if config.bridge_bucket
                    else ""
                ),
            )
        )
        return {"mode": "teardown_only", "teardown": _teardown_dict(td)}

    _check_preflight(config, port)
    reg_deploy, hub_deploy, hub_views, reg_views = _deploy_both_projects(config, port)

    seed = build_region_proof_seed(config.source_region)
    seed_counts = port.seed_region(config.region_project, seed)
    probes, staging_rows = _run_staging_and_probes(config, port, seed)

    identity, same_loc_receipt, neg_checks, bucket_res, gcs_receipt = _run_transfers(
        config, port, seed
    )

    view_parity = _compare_all_hub_views(config, port, hub_views=hub_views, region_views=reg_views)
    staged_summary_parity = _compare_staged_summary_parity(config, port)
    gold_ds = prefixed_dataset(config.dataset_prefix, "agent_eval")
    probes["timestamp_tvf_column"] = _probe_query_count(
        port,
        "hub",
        _select_sql(
            "COUNT(timestamp) AS row_count",
            f"`{config.hub_project}.{gold_ds}.v_capacity_hourly_burndown_export`",
        ),
    )
    for probe_key, reg_view in (
        ("regional_live_outcome_rollup", "v_live_outcome_rollup"),
        ("regional_live_outcomes", "v_outcomes"),
        ("regional_live_skill_lineage_roi", "v_skill_lineage_roi"),
    ):
        probes[probe_key] = _probe_query_count(
            port,
            "region",
            _select_sql("COUNT(*) AS row_count", f"`{config.region_project}.{gold_ds}.{reg_view}`"),
        )
    probes["step3_uncalibrated_null_check"] = _probe_query_count(
        port,
        "hub",
        _select_sql(
            f"COUNTIF(apphub_application_id = '{seed.uncalibrated_app_id}' "
            "AND verified_outcome_rate IS NOT NULL) AS row_count",
            f"`{config.hub_project}.{gold_ds}.v_step3_eval_runs`",
        ),
        expect_zero=True,
    )
    probes["hub_health_sanitization_check"] = _probe_query_count(
        port,
        "hub",
        _select_sql(
            "COUNT(last_sanitized_value_count) AS row_count",
            f"`{config.hub_project}.{gold_ds}.v_hub_handoff_health`",
        ),
    )
    free_text_audit = _audit_free_text(config, port, seed)

    if config.keep:
        teardown_res = TeardownResult(status="skipped_keep")
    else:
        teardown_res = port.teardown(
            TeardownRequest(
                region_project=config.region_project,
                hub_project=config.hub_project,
                region_datasets=reg_datasets,
                hub_datasets=hub_datasets,
                transfer_sa=identity.service_account_email,
                bridge_bucket=bucket_res.bucket_name,
                created_bucket=bucket_res.created_bucket,
                bridge_prefix=bucket_res.staging_gcs_uri,
            )
        )

    receipt: dict[str, object] = {
        "schema_version": RECEIPT_SCHEMA_VERSION,
        "adapter_kind": port.adapter_kind,
        "captured_at_utc": datetime.now(UTC).isoformat(),
        "git_commit_sha": provenance.git_commit_sha,
        "git_dirty": provenance.git_dirty,
        "sql_changed_since_live_capture": False,
        "sql_file_sha256": dict(provenance.sql_file_sha256),
        "topology": {
            "region_role": "region project",
            "hub_role": "hub project",
            "location": config.location,
            "source_region": config.source_region,
        },
        "deploy": {
            "region": _deploy_dict(reg_deploy),
            "hub": _deploy_dict(hub_deploy),
        },
        "seed": {
            "calibrated_app_id": seed.calibrated_app_id,
            "uncalibrated_app_id": seed.uncalibrated_app_id,
            "table_row_counts": seed_counts,
        },
        "staging": {
            "run_log_count": len(staging_rows),
            "statuses": [str(r.get("run_status") or "") for r in staging_rows],
        },
        "probes": probes,
        "transfer_identity": {
            "status": identity.status,
            "grants_applied": list(identity.grants_applied),
        },
        "same_location_transfer": _receipt_dict(same_loc_receipt, status="completed"),
        "negative_checks": neg_checks,
        "gcs_bridge_transfer": _receipt_dict(
            gcs_receipt,
            status=bucket_res.status if gcs_receipt is None else "completed",
        ),
        "view_parity": view_parity,
        "staged_summary_parity": staged_summary_parity,
        "free_text_audit": free_text_audit,
        "teardown": _teardown_dict(teardown_res),
    }
    if not config.plan_only:
        _write_receipt_and_sha256sums(receipt, config.receipt_out)
    return receipt


def _validate_receipt_hashes(
    payload: Mapping[str, object],
    current_sql_hashes: Mapping[str, str],
) -> list[str]:
    recorded = payload.get("sql_file_sha256")
    if not isinstance(recorded, Mapping) or not recorded:
        return ["Missing sql_file_sha256 mapping."]
    bad_digests = [
        str(k)
        for k, v in recorded.items()
        if not isinstance(v, str) or not _HEX_SHA256_RE.fullmatch(v)
    ]
    if bad_digests:
        return [f"Invalid SHA-256 digests in sql_file_sha256: {sorted(bad_digests)}"]
    if payload.get("sql_changed_since_live_capture") is True:
        return []
    if dict(recorded) != dict(current_sql_hashes):
        missing = sorted(set(current_sql_hashes) - set(recorded))
        extra = sorted(set(recorded) - set(current_sql_hashes))
        changed = sorted(
            k
            for k in set(current_sql_hashes) & set(recorded)
            if recorded[k] != current_sql_hashes[k]
        )
        return [
            f"sql_file_sha256 drifted from tree (missing={missing}, extra={extra}, changed={changed})"
        ]
    return []


def _validate_free_text_section(payload: Mapping[str, object]) -> list[str]:
    ft = payload.get("free_text_audit")
    if not isinstance(ft, Mapping):
        return ["Missing free_text_audit mapping."]
    errors: list[str] = []
    if ft.get("region_restricted_present") is not True:
        errors.append("free_text_audit.region_restricted_present must be true.")
    if ft.get("any_hub_leak") is not False:
        errors.append("free_text_audit.any_hub_leak must be false.")
    hub_tbls = ft.get("hub_tables")
    if not isinstance(hub_tbls, Mapping):
        errors.append("free_text_audit.hub_tables must be a mapping.")
        return errors
    missing_tbls = [t for t in TRANSFERRED_HANDOFF_TABLES if t not in hub_tbls]
    leaked_tbls = [t for t in TRANSFERRED_HANDOFF_TABLES if hub_tbls.get(t) is not False]
    if missing_tbls:
        errors.append(f"free_text_audit.hub_tables missing tables: {missing_tbls}")
    if leaked_tbls:
        errors.append(f"free_text_audit.hub_tables recorded non-false values: {leaked_tbls}")
    return errors


def _validate_view_parity_section(
    payload: Mapping[str, object],
    expected_hub_views: Sequence[str] | None,
) -> list[str]:
    parity = payload.get("view_parity")
    if not isinstance(parity, list):
        return ["view_parity must be a list of per-view records."]
    seen_views = {
        str(item.get("view_name"))
        for item in parity
        if isinstance(item, Mapping) and item.get("view_name")
    }
    if not seen_views:
        return ["view_parity must record at least one gold-hub view."]
    if expected_hub_views is None and payload.get("sql_changed_since_live_capture") is True:
        return []
    hub_views_expected = (
        list(expected_hub_views)
        if expected_hub_views is not None
        else extract_view_names(
            bootstrap_statements(DeploySettings(mode="gold-hub", project_id="hub-check"))
        )
    )
    missing_views = sorted(set(hub_views_expected) - seen_views)
    return [f"view_parity missing gold-hub views: {missing_views}"] if missing_views else []


def validate_region_hub_receipt(
    payload: Mapping[str, object],
    *,
    current_sql_hashes: Mapping[str, str],
    expected_hub_views: Sequence[str] | None = None,
) -> list[str]:
    """Validate a region-to-hub proof receipt for freshness, hub view coverage, free-text safety, and air gap."""
    errors: list[str] = []
    if payload.get("schema_version") != RECEIPT_SCHEMA_VERSION:
        errors.append(
            f"schema_version must be {RECEIPT_SCHEMA_VERSION!r}, got {payload.get('schema_version')!r}"
        )
    if (
        not isinstance(payload.get("git_commit_sha"), str)
        or not str(payload["git_commit_sha"]).strip()
    ):
        errors.append("git_commit_sha must be a non-empty string.")
    if not isinstance(payload.get("git_dirty"), bool):
        errors.append("git_dirty must be a boolean.")

    errors.extend(_validate_receipt_hashes(payload, current_sql_hashes))

    deploy = payload.get("deploy")
    hub_dep = deploy.get("hub") if isinstance(deploy, Mapping) else None
    if not isinstance(hub_dep, Mapping) or hub_dep.get("standin_table_count") != 0:
        errors.append("deploy.hub.standin_table_count must be 0.")

    errors.extend(_validate_view_parity_section(payload, expected_hub_views))
    staged_parity = payload.get("staged_summary_parity")
    if staged_parity is not None and (
        not isinstance(staged_parity, Mapping) or not staged_parity.get("status")
    ):
        errors.append("staged_summary_parity must be a mapping with a non-empty status.")
    errors.extend(_validate_free_text_section(payload))

    serialized = json.dumps(payload, sort_keys=True)
    leak_match = _RECEIPT_LEAK_RE.search(serialized)
    if leak_match is not None:
        errors.append(f"Air-gap violation in receipt payload: matched {leak_match.group(0)!r}")
    return errors
