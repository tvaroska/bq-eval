"""Unit tests for BigQuery apply-path `--location`, GCS manifest fail-closed guards, and window slicing (`ARCH-004`, `ARCH-007`, `ARCH-008`)."""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

import pytest

from bq_eval.cli.app import main as cli_main
from bq_eval.cli.capacity_cmd import build_capacity_export_envelope
from bq_eval.core.contract.handoff import HandoffTransferSpec
from bq_eval.deploy.engine.bq_client import (
    BigQueryEvalBackend,
    CliProcessHooks,
    bq_cli_query_runner,
)
from bq_eval.deploy.engine.handoff_transfer import (
    execute_bigquery_handoff_transfer,
    render_gcs_bridge_transfer_sql,
)


def _fake_bq_hooks(
    captured_cmds: list[list[str]],
    stdout_payload: str = "[]",
) -> CliProcessHooks:
    def _which(binary: str) -> str | None:
        return f"/usr/bin/{binary}" if binary == "bq" else None

    def _run(  # noqa: PLR0913
        cmd: list[str],
        *,
        input: str | None = None,
        text: bool = True,
        capture_output: bool = True,
        check: bool = False,
        timeout: int | None = None,
    ) -> subprocess.CompletedProcess[str]:
        del input, text, capture_output, check, timeout
        captured_cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout=stdout_payload, stderr="")

    return CliProcessHooks(which_fn=_which, run_cmd=_run)


@pytest.mark.unit
def test_bq_cli_query_runner_forwards_location_flag() -> None:
    """`bq_cli_query_runner` passes `--location=<loc>` to `bq query` when supplied."""
    cmds: list[list[str]] = []
    runner = bq_cli_query_runner(
        project_id="eu-proj",
        location="europe-west1",
        hooks=_fake_bq_hooks(cmds, stdout_payload='[{"ok": 1}]'),
    )
    rows = runner("SELECT 1 AS ok")
    assert rows == [{"ok": 1}]
    assert len(cmds) == 1
    assert "--location=europe-west1" in cmds[0]
    assert "--project_id=eu-proj" in cmds[0]


@pytest.mark.unit
def test_transfer_apply_passes_distinct_locations_for_same_location_and_gcs_bridge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`execute_bigquery_handoff_transfer` threads `--location` and `--source-location` into `bq_cli_query_runner`."""
    created_runners: list[tuple[str, str | None]] = []

    def _fake_runner_factory(
        project_id: str,
        *,
        max_bytes_billed: int = 10_000_000_000,
        timeout_sec: int = 120,
        labels: object = None,
        location: str | None = None,
    ) -> object:
        del max_bytes_billed, timeout_sec, labels
        created_runners.append((project_id, location))

        def _exec(sql: str) -> list[dict[str, object]]:
            if "SELECT MAX(watermark_to_time)" in sql:
                return [{"wm": None}]
            if "gold_handoff_batches" in sql and "LIMIT 1" in sql:
                return [
                    {
                        "source_region": "europe-west1",
                        "batch_id": "batch-loc-1",
                        "window_from_time": "2026-11-25 10:00:00 UTC",
                        "window_to_time": "2026-11-25 12:00:00 UTC",
                        "watermark_from_time": "1970-01-01 00:00:00 UTC",
                        "watermark_to_time": "2026-11-25 12:00:00 UTC",
                        "trace_eval_count": 1,
                        "outcome_count": 1,
                        "outcome_trace_count": 1,
                        "eval_verdict_count": 0,
                        "sme_label_count": 0,
                        "bq_query_job_count": 0,
                        "tombstone_count": 0,
                        "staging_run_count": 1,
                        "open_waterfall_count": 1,
                        "open_kpi_count": 1,
                        "manifest_sha256": "a" * 64,
                        "transferred_at": "2026-11-25 12:01:00 UTC",
                    }
                ]
            return []

        return _exec

    monkeypatch.setattr(
        "bq_eval.deploy.engine.handoff_transfer.bq_cli_query_runner",
        _fake_runner_factory,
    )

    same_spec = HandoffTransferSpec(
        source_region="europe-west1",
        from_time="2026-11-25T10:00:00Z",
        to_time="2026-11-25T12:00:00Z",
        source_project="reg-eu-proj",
        hub_project="hub-eu-proj",
        batch_id="batch-loc-1",
        transport="bq_same_location",
    )
    receipt_same = execute_bigquery_handoff_transfer(same_spec, location="europe-west1")
    assert receipt_same.batch_id == "batch-loc-1"
    assert created_runners == [("hub-eu-proj", "europe-west1")]

    created_runners.clear()
    bridge_spec = same_spec.model_copy(
        update={
            "hub_project": "hub-us-proj",
            "transport": "gcs_bridge",
            "staging_gcs_uri": "gs://bridge-bucket/handoff",
        }
    )
    receipt_bridge = execute_bigquery_handoff_transfer(
        bridge_spec,
        location="US",
        source_location="europe-west1",
    )
    assert receipt_bridge.batch_id == "batch-loc-1"
    assert created_runners == [("hub-us-proj", "US"), ("reg-eu-proj", "europe-west1")]


@pytest.mark.unit
def test_capacity_export_cli_location_and_window_slicing(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """`capacity-export` threads `--location`, `--from-time`, and `--to-time` into warehouse queries."""
    captured_runner_args: list[tuple[str, str | None]] = []
    seen_sql: list[str] = []

    def _fake_factory(
        project_id: str,
        *,
        max_bytes_billed: int = 10_000_000_000,
        timeout_sec: int = 120,
        labels: object = None,
        location: str | None = None,
    ) -> object:
        del max_bytes_billed, timeout_sec, labels
        captured_runner_args.append((project_id, location))

        def _query(sql: str) -> list[dict[str, object]]:
            seen_sql.append(sql)
            if "v_capacity_hourly_burndown_export" in sql:
                return [
                    {
                        "source_region": "europe-west1",
                        "usage_hour": "2026-11-25 10:00:00 UTC",
                        "timestamp": "2026-11-25T10:00:00Z",
                        "apphub_application_id": "app-eu",
                        "tenant": "app-eu",
                        "model_name": "gemini-3.8-flash",
                        "model": "gemini-3.8-flash",
                        "finops_traffic_type": "production_inference",
                        "serving_traffic_type": "STANDARD",
                        "distinct_traces": 2,
                        "span_count": 2,
                        "ok_span_count": 2,
                        "error_span_count": 0,
                        "http_429_count": 0,
                        "spillover_span_count": 2,
                        "input_tokens": 1000,
                        "cached_input_tokens": 0,
                        "cached_tokens": 0,
                        "cache_write_5m_tokens": 0,
                        "cache_write_1h_tokens": 0,
                        "uncached_input_tokens": 1000,
                        "output_tokens": 100,
                        "thinking_tokens": 0,
                        "thoughts_tokens": 0,
                        "long_context_cliff_spans": 0,
                        "weighted_burndown_tokens": 1400.0,
                        "precomputed_weighted_burndown_tokens": 1400.0,
                        "total_cost_usd": 0.01,
                    }
                ]
            return []

        return _query

    monkeypatch.setattr("bq_eval.cli.capacity_cmd.bq_cli_query_runner", _fake_factory)
    rc = cli_main(
        [
            "capacity-export",
            "--project-id",
            "hub-eu-proj",
            "--location",
            "europe-west1",
            "--from-time",
            "2026-11-25T10:00:00Z",
            "--to-time",
            "2026-11-25T12:00:00Z",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["schema_version"] == "1.3"
    assert captured_runner_args == [("hub-eu-proj", "europe-west1")]
    burndown_sql = next(s for s in seen_sql if "v_capacity_hourly_burndown_export" in s)
    assert "usage_hour >= TIMESTAMP '2026-11-25T10:00:00Z'" in burndown_sql
    assert "usage_hour < TIMESTAMP '2026-11-25T12:00:00Z'" in burndown_sql


@pytest.mark.unit
def test_gcs_bridge_hub_load_sql_refuses_empty_or_null_manifest() -> None:
    """`ARCH-007`: Mode-3 GCS bridge checks `v_manifest_rows != 1` and `IS DISTINCT FROM v_expected_sha`."""
    spec = HandoffTransferSpec(
        source_region="europe-west1",
        from_time="2026-11-25T10:00:00Z",
        to_time="2026-11-25T12:00:00Z",
        source_project="reg-eu-proj",
        hub_project="hub-us-proj",
        transport="gcs_bridge",
        staging_gcs_uri="gs://bridge-bucket/handoff",
        batch_id="batch-arch-007",
    )
    _, hub_load_sql = render_gcs_bridge_transfer_sql(spec)
    assert "IF v_manifest_rows != 1 THEN" in hub_load_sql
    assert "v_expected_sha IS NULL OR" in hub_load_sql
    assert "IS DISTINCT FROM v_expected_sha" in hub_load_sql


@pytest.mark.unit
def test_bigquery_backend_window_validation_rejects_inverted_window() -> None:
    """`ARCH-004`: `read_hourly_burndown` rejects `from_time >= to_time` cleanly."""
    backend = BigQueryEvalBackend(
        project_id="hub-proj",
        query_runner=lambda _sql: [],
    )
    with pytest.raises(ValueError, match="must be strictly before to_time"):
        backend.read_hourly_burndown(
            from_time="2026-11-25T12:00:00Z",
            to_time="2026-11-25T10:00:00Z",
        )


@pytest.mark.sql_runner
def test_capacity_export_offline_window_slicing_filters_hours(tmp_path: Path) -> None:
    """`ARCH-004`: Offline `build_capacity_export_envelope` respects `--from-time` / `--to-time`."""
    from bq_eval.demo.capacity_offline import load_offline_capacity_rows

    del tmp_path
    base_kwargs: dict[str, object] = {
        "corpus": "retail-2app",
        "scenario_file": None,
        "model": "gemini-3.8-flash",
        "provisioned_gsus": 10,
        "reserved_fixed_cost_usd": None,
        "reserved_pt_capacity_tokens": None,
        "safety_headroom": 0.20,
        "max_hours": 168,
        "project_id": None,
        "dataset_id": "agent_eval",
        "silver_open_dataset": "silver_open",
        "gold_handoff_dataset": "agent_eval_handoff",
        "location": None,
        "prefer_staged": False,
    }
    in_window = argparse.Namespace(
        **base_kwargs,
        from_time="2026-11-05T00:00:00Z",
        to_time="2026-11-06T00:00:00Z",
    )
    envelope = build_capacity_export_envelope(
        in_window,
        offline_loader=load_offline_capacity_rows,
    )
    assert envelope.schema_version == "1.3"
    assert envelope.hours
    assert all("2026-11-05" <= h < "2026-11-06" for h in envelope.hours)

    out_of_window = argparse.Namespace(
        **base_kwargs,
        from_time="2026-11-07T00:00:00Z",
        to_time="2026-11-08T00:00:00Z",
    )
    with pytest.raises(ValueError, match=r"hourly|burndown|empty|No"):
        build_capacity_export_envelope(
            out_of_window,
            offline_loader=load_offline_capacity_rows,
        )
