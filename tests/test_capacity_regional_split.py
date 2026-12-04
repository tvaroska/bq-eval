"""Capacity export: one reservation split between regions adds up for any set of regions."""

from __future__ import annotations

import math
import random
from collections.abc import Sequence
from fractions import Fraction

import pytest

from bq_eval.finops.contract.capacity_export import (
    AppRiskGovernanceRow,
    BurstMetric1mRow,
    CapacityExportEnvelope,
    CapacityExportInputs,
    CostCenterAssignment,
    ReservationInput,
)
from bq_eval.finops.contract.chargeback import ThreePoolChargebackSummary
from bq_eval.finops.contract.results import HourlyBurndownExportRow
from bq_eval.finops.engine.chargeback_three_pool import (
    allocate_focus_three_pool_hourly_chargeback,
)
from bq_eval.finops.engine.regional_capacity_export import (
    build_capacity_export,
    combine_regional_chargebacks,
    reservation_shares,
    split_reservation_by_region,
)

pytestmark = pytest.mark.unit


H0 = "2026-12-01T00:00:00Z"
H1 = "2026-12-01T01:00:00Z"
FLASH = "gemini-3.8-flash"
ARGON = "gemini-4-argon"
PROVISIONED = 100
FIXED_USD = 1000.0
CAPACITY_TOKENS = 6_000_000.0


def _hourly(
    region: str, app_id: str, tokens: float, *, model: str = FLASH, hour: str = H0
) -> HourlyBurndownExportRow:
    return HourlyBurndownExportRow(
        source_region=region,
        usage_hour=hour,
        timestamp=hour,
        apphub_application_id=app_id,
        tenant=app_id,
        model_name=model,
        model=model,
        finops_traffic_type="production_inference",
        distinct_traces=1,
        span_count=1,
        input_tokens=1,
        cached_input_tokens=0,
        cached_tokens=0,
        uncached_input_tokens=1,
        output_tokens=1,
        thinking_tokens=0,
        thoughts_tokens=0,
        long_context_cliff_spans=0,
        weighted_burndown_tokens=tokens,
        precomputed_weighted_burndown_tokens=tokens,
        total_cost_usd=0.0,
    )


def _governance(region: str, app_id: str, funded_gsus: float) -> AppRiskGovernanceRow:
    return AppRiskGovernanceRow(
        source_region=region,
        apphub_application_id=app_id,
        risk_tier="RL-3b",
        autonomy_tier="HUMAN_IN_LOOP",
        lifecycle_track_policy="long_term_ga_only",
        funded_gsus=funded_gsus,
        pt_commitment_months=1,
        spillover_tier="standard",
        model_lifecycle_track="long_term_ga",
        required_ac2_gate=0.8,
        pt_commitment_allowed=True,
    )


def _burst(region: str | None) -> BurstMetric1mRow:
    return BurstMetric1mRow(
        source_region=region,
        minute_utc="2026-12-01T00:01:00Z",
        runtime_pool_id="pool-1",
        window_sec=60,
        weighted_burndown_units=10.0,
        committed_capacity_units=100.0,
        peak_burst_ratio=0.1,
        pt_requests=1,
        priority_spillover_requests=0,
        standard_spillover_requests=0,
        involuntary_spillover_requests=0,
        http_429_count=0,
        gateway_failover_count=0,
        caller_retry_count=0,
    )


def _export(
    rows: Sequence[HourlyBurndownExportRow],
    governance: Sequence[AppRiskGovernanceRow] = (),
    *,
    provisioned_gsus: int = PROVISIONED,
    cost_centers: Sequence[CostCenterAssignment] = (),
    burst: Sequence[BurstMetric1mRow] = (),
) -> CapacityExportEnvelope:
    return build_capacity_export(
        CapacityExportInputs(
            corpus_id="synthetic",
            hourly_rows=tuple(rows),
            burst_rows=tuple(burst),
            governance_rows=tuple(governance),
            cost_centers=tuple(cost_centers),
            reservation=ReservationInput(
                provisioned_gsus=provisioned_gsus,
                reserved_pt_fixed_cost_usd=FIXED_USD,
                reserved_pt_capacity_tokens=CAPACITY_TOKENS,
            ),
        )
    )


def _fixed_usd_by_region(envelope: CapacityExportEnvelope) -> dict[str, float]:
    charged: dict[str, float] = {}
    for row in envelope.three_pool_chargeback.rows:
        charged[row.source_region] = charged.get(row.source_region, 0.0) + (
            row.pool1_active_pt_usd + row.pool2_waterfill_pt_usd + row.pool2_unutilized_idle_usd
        )
    return charged


def _units_by_region(envelope: CapacityExportEnvelope) -> dict[str, int]:
    units = {r: req.provisioned_gsus for r, req in envelope.residual_schedule_requests.items()}
    for marker in envelope.regions_without_schedule_request:
        assert marker.source_region not in units
        units[marker.source_region] = marker.provisioned_gsus
    return units


Case = tuple[tuple[HourlyBurndownExportRow, ...], tuple[AppRiskGovernanceRow, ...]]

_NAMED_CASES: dict[str, Case] = {
    "one_region_without_funded_weight": (
        (_hourly("us", "app", 60_000.0), _hourly("eu", "unregistered_app", 6_000.0)),
        (_governance("us", "app", 30.0),),
    ),
    "no_region_funded": (
        (_hourly("us", "app", 60_000.0), _hourly("eu", "app-2", 6_000.0)),
        (_governance("us", "app", 0.0),),
    ),
    "application_without_governance_row": (
        (_hourly("us", "app", 60_000.0), _hourly("eu", "app-2", 6_000.0)),
        (_governance("us", "app", 30.0),),
    ),
    "regions_on_different_models": (
        (_hourly("us", "app", 60_000.0), _hourly("eu", "app", 6_000.0, model=ARGON)),
        (_governance("us", "app", 30.0), _governance("eu", "app", 10.0)),
    ),
    "single_region": ((_hourly("us", "app", 60_000.0),), (_governance("us", "app", 30.0),)),
    "more_funded_regions_than_units": (
        tuple(_hourly(region, "app", 1_000.0) for region in ("a", "b", "c", "d", "e", "f")),
        tuple(_governance(region, "app", 5.0) for region in ("a", "b", "c", "d", "e", "f")),
    ),
}


def _generated_case(seed: int) -> Case:
    rng = random.Random(seed)  # noqa: S311
    rows: list[HourlyBurndownExportRow] = []
    governance: list[AppRiskGovernanceRow] = []
    for region in rng.sample(["asia", "au", "eu", "sa", "us"], rng.randint(1, 5)):
        model = rng.choice([FLASH, ARGON])
        for app_id in rng.sample(["app-a", "app-b", "unregistered_app"], rng.randint(1, 3)):
            for hour in rng.sample([H0, H1], rng.randint(1, 2)):
                rows.append(
                    _hourly(
                        region, app_id, float(rng.randint(0, 9_000_000)), model=model, hour=hour
                    )
                )
            funded = rng.choice([None, 0.0, 7.5, 30.0])
            if funded is not None and app_id != "unregistered_app":
                governance.append(_governance(region, app_id, funded))
    return tuple(rows), tuple(governance)


_CASES = [pytest.param(case, id=name) for name, case in _NAMED_CASES.items()] + [
    pytest.param(_generated_case(seed), id=f"generated_{seed}") for seed in range(60)
]


@pytest.mark.parametrize("case", _CASES)
@pytest.mark.parametrize("provisioned_gsus", [4, PROVISIONED])
def test_regional_parts_add_up_to_the_reservation(case: Case, provisioned_gsus: int) -> None:
    rows, governance = case
    envelope = _export(rows, governance, provisioned_gsus=provisioned_gsus)
    chargeback = envelope.three_pool_chargeback
    fixed_by_region = _fixed_usd_by_region(envelope)
    demand_regions = {row.source_region for row in rows}

    assert chargeback.reserved_pt_fixed_cost_usd == FIXED_USD
    assert math.fsum(fixed_by_region.values()) == pytest.approx(FIXED_USD, rel=1e-12)
    assert chargeback.reconciliation_drift_usd < 1e-9
    assert chargeback.total_allocated_usd == pytest.approx(
        FIXED_USD + chargeback.total_paygo_spillover_usd, rel=1e-12
    )
    units = _units_by_region(envelope)
    assert sum(units.values()) == provisioned_gsus
    assert set(units) == set(fixed_by_region) == demand_regions
    for region, request in envelope.residual_schedule_requests.items():
        assert request.source_region == region
        assert request.model == envelope.model


def test_shares_add_up_to_exactly_one() -> None:
    rng = random.Random(7)  # noqa: S311
    for _ in range(200):
        regions = [f"r{i}" for i in range(rng.randint(1, 7))]
        funded = {region: rng.choice([0.0, 0.1, 0.3, 7.5, 1e-9, 1e9]) for region in regions}
        demand = {region: rng.choice([0.0, 1.0, 3.3e7]) for region in regions}
        shares = reservation_shares(funded, demand)
        assert sum(shares.values()) == 1
        if any(funded.values()):
            assert all((shares[r] == 0) == (funded[r] == 0.0) for r in regions)
    with pytest.raises(ValueError, match="at least one region"):
        reservation_shares({}, {})


def test_region_without_funded_weight_gets_no_share_when_another_is_funded() -> None:
    rows, governance = _NAMED_CASES["one_region_without_funded_weight"]
    envelope = _export(rows, governance)
    assert _fixed_usd_by_region(envelope) == {"us": pytest.approx(FIXED_USD), "eu": 0.0}
    assert envelope.three_pool_chargeback.reserved_pt_fixed_cost_usd == FIXED_USD
    eu_rows = [r for r in envelope.three_pool_chargeback.rows if r.source_region == "eu"]
    assert [r.apphub_application_id for r in eu_rows] == ["unregistered_app"]
    assert eu_rows[0].pool3_tenant_burst_spillover_usd == pytest.approx(6_000.0 / 1e6 * 0.15)
    assert eu_rows[0].total_allocated_usd == eu_rows[0].pool3_tenant_burst_spillover_usd


def test_reservation_follows_demand_when_no_region_is_funded() -> None:
    assert reservation_shares({"us": 0.0, "eu": 0.0}, {"us": 60_000.0, "eu": 6_000.0}) == {
        "us": Fraction(10, 11),
        "eu": Fraction(1, 11),
    }
    assert reservation_shares({"us": 0.0, "eu": 0.0}, {}) == {
        "us": Fraction(1, 2),
        "eu": Fraction(1, 2),
    }
    rows, governance = _NAMED_CASES["no_region_funded"]
    fixed = _fixed_usd_by_region(_export(rows, governance))
    assert fixed["us"] == pytest.approx(FIXED_USD * 10 / 11)
    assert fixed["eu"] == pytest.approx(FIXED_USD / 11)


def test_application_without_governance_row_does_not_weigh_the_provisioned_figure() -> None:
    rows, governance = _NAMED_CASES["application_without_governance_row"]
    envelope = _export(rows, governance)
    assert _fixed_usd_by_region(envelope) == {"us": pytest.approx(FIXED_USD), "eu": 0.0}
    assert _units_by_region(envelope) == {"us": PROVISIONED, "eu": 0}


def test_provisioned_units_are_split_by_the_cost_shares() -> None:
    rows = (_hourly("us", "app", 60_000.0), _hourly("eu", "app", 6_000.0))
    governance = (_governance("us", "app", 30.0), _governance("eu", "app", 10.0))
    envelope = _export(rows, governance)
    assert _fixed_usd_by_region(envelope) == {
        "us": pytest.approx(750.0),
        "eu": pytest.approx(250.0),
    }
    assert _units_by_region(envelope) == {"us": 75, "eu": 25}

    thirds = split_reservation_by_region(
        {"a": 1.0, "b": 1.0, "c": 1.0},
        {},
        provisioned_gsus=4,
        reserved_pt_fixed_cost_usd=FIXED_USD,
        reserved_pt_capacity_tokens=CAPACITY_TOKENS,
    )
    assert [(part.source_region, part.provisioned_gsus) for part in thirds] == [
        ("a", 2),
        ("b", 1),
        ("c", 1),
    ]
    assert math.fsum(part.reserved_pt_fixed_cost_usd for part in thirds) == pytest.approx(FIXED_USD)
    assert math.fsum(part.reserved_pt_capacity_tokens for part in thirds) == pytest.approx(
        CAPACITY_TOKENS
    )


def test_region_on_another_model_is_marked_not_dropped() -> None:
    rows, governance = _NAMED_CASES["regions_on_different_models"]
    envelope = _export(rows, governance)
    assert envelope.model == FLASH
    assert set(envelope.residual_schedule_requests) == {"us"}
    (marker,) = envelope.regions_without_schedule_request
    assert marker.model_dump() == {
        "source_region": "eu",
        "reason": "OTHER_MODEL",
        "provisioned_gsus": 25,
        "highest_burndown_model": ARGON,
    }
    assert envelope.residual_schedule_requests["us"].provisioned_gsus == 75
    dumped = envelope.model_dump(mode="json")
    assert dumped["regions_without_schedule_request"][0]["reason"] == "OTHER_MODEL"
    assert CapacityExportEnvelope.model_validate(dumped) == envelope

    without_marker = dict(dumped)
    del without_marker["regions_without_schedule_request"]
    with pytest.raises(ValueError, match="neither a schedule request nor a marker"):
        CapacityExportEnvelope.model_validate(without_marker)

    with pytest.raises(ValueError, match="No hourly burndown rows matched model"):
        build_capacity_export(
            CapacityExportInputs(
                corpus_id="synthetic",
                hourly_rows=rows,
                governance_rows=governance,
                reservation=ReservationInput(provisioned_gsus=PROVISIONED),
                model="gemini-3.5-flash-lite",
            )
        )


def test_region_with_less_than_one_unit_is_marked() -> None:
    rows, governance = _NAMED_CASES["more_funded_regions_than_units"]
    envelope = _export(rows, governance, provisioned_gsus=4)
    assert set(envelope.residual_schedule_requests) == {"a", "b", "c", "d"}
    assert [
        (m.source_region, m.reason, m.provisioned_gsus)
        for m in envelope.regions_without_schedule_request
    ] == [("e", "NO_PROVISIONED_UNITS", 0), ("f", "NO_PROVISIONED_UNITS", 0)]
    assert _fixed_usd_by_region(envelope)["f"] == pytest.approx(FIXED_USD / 6)


def test_single_region_export_equals_the_one_region_chargeback() -> None:
    rows = (
        _hourly("local", "app-a", 4_000_000.0),
        _hourly("local", "app-b", 3_000_000.0),
        _hourly("local", "app-a", 500_000.0, hour=H1),
        _hourly("local", "unregistered_app", 2_000.0, hour=H1),
    )
    governance = (_governance("local", "app-a", 30.0),)
    envelope = _export(rows, governance, cost_centers=[_declared("app-a", "CC-A")])
    direct = allocate_focus_three_pool_hourly_chargeback(
        hourly_demand_by_app_lane={
            ("app-a", "prod"): [4_000_000.0, 500_000.0],
            ("app-b", "prod"): [3_000_000.0, 0.0],
            ("unregistered_app", "prod"): [0.0, 2_000.0],
        },
        app_cost_centers={"app-a": "CC-A"},
        funded_gsus_by_app={"app-a": 30.0, "app-b": PROVISIONED / 2},
        hourly_reserved_pt_capacity_tokens=CAPACITY_TOKENS / 2,
        reserved_pt_fixed_cost_usd=FIXED_USD,
        source_region="local",
    )
    assert envelope.three_pool_chargeback == direct
    assert envelope.residual_schedule_requests["local"].provisioned_gsus == PROVISIONED
    dumped = envelope.model_dump(mode="json")
    assert dumped["schema_version"] == "1.3"
    assert "regions_without_schedule_request" not in dumped


def test_burst_rows_carry_the_exports_region() -> None:
    one_region = _export([_hourly("europe-west1", "app", 1_000.0)], burst=[_burst(None)])
    assert [row.source_region for row in one_region.burst_metrics_1m] == ["europe-west1"]
    assert {row.source_region for row in one_region.three_pool_chargeback.rows} == {"europe-west1"}

    two_regions = [_hourly("us", "app", 1_000.0), _hourly("eu", "app", 1_000.0)]
    labelled = _export(two_regions, burst=[_burst("us"), _burst("eu")])
    assert [row.source_region for row in labelled.burst_metrics_1m] == ["us", "eu"]
    with pytest.raises(ValueError, match="Burst rows without a region"):
        _export(two_regions, burst=[_burst("us"), _burst(None)])


def _declared(app_id: str, cost_center: str, region: str | None = None) -> CostCenterAssignment:
    return CostCenterAssignment(
        source_region=region, apphub_application_id=app_id, cost_center=cost_center
    )


def _business_unit(app_id: str, unit: str, region: str | None) -> CostCenterAssignment:
    return CostCenterAssignment(
        source_region=region,
        apphub_application_id=app_id,
        cost_center=unit,
        origin="business_unit",
    )


def _cost_centers(envelope: CapacityExportEnvelope) -> dict[tuple[str, str], str]:
    return {
        (row.source_region, row.apphub_application_id): row.cost_center
        for row in envelope.three_pool_chargeback.rows
        if row.traffic_lane == "prod"
    }


def test_cost_centre_precedence_is_the_same_for_hub_and_region() -> None:
    region_export = _export(
        [_hourly("us", "app", 1_000.0), _hourly("us", "app-bu", 1_000.0)],
        cost_centers=[
            _business_unit("app", "RETAIL", "us"),
            _business_unit("app-bu", "WEALTH", "us"),
            _declared("app", "CC-DECLARED"),
        ],
    )
    assert _cost_centers(region_export) == {
        ("us", "app"): "CC-DECLARED",
        ("us", "app-bu"): "WEALTH",
    }

    hub_rows = [
        _hourly("us", "app", 1_000.0),
        _hourly("eu", "app", 1_000.0),
        _hourly("eu", "app-bu", 1_000.0),
        _hourly("eu", "app-none", 1_000.0),
    ]
    hub_export = _export(
        hub_rows,
        cost_centers=[
            _business_unit("app", "RETAIL", "us"),
            _business_unit("app", "EMEA", "eu"),
            _business_unit("app-bu", "WEALTH", "eu"),
            _declared("app", "CC-US", "us"),
            _declared("app-none", "CC-OTHER-REGION", "us"),
        ],
    )
    assert _cost_centers(hub_export) == {
        ("us", "app"): "CC-US",
        ("eu", "app"): "EMEA",
        ("eu", "app-bu"): "WEALTH",
        ("eu", "app-none"): "UNASSIGNED",
    }


def test_reported_reservation_is_the_input_and_drift_sees_an_over_charge() -> None:
    def _region(region: str, fixed_usd: float) -> ThreePoolChargebackSummary:
        return allocate_focus_three_pool_hourly_chargeback(
            hourly_demand_by_app_lane={("app", "prod"): [1_000.0]},
            app_cost_centers={},
            funded_gsus_by_app={"app": 1.0},
            hourly_reserved_pt_capacity_tokens=10_000.0,
            reserved_pt_fixed_cost_usd=fixed_usd,
            source_region=region,
        )

    over_charged = combine_regional_chargebacks(
        [_region("us", 1000.0), _region("eu", 500.0)], reserved_pt_fixed_cost_usd=FIXED_USD
    )
    assert over_charged.reserved_pt_fixed_cost_usd == FIXED_USD
    assert over_charged.total_allocated_usd == pytest.approx(1500.0)
    assert over_charged.reconciliation_drift_usd == pytest.approx(500.0)


def test_reservation_without_capacity_bills_all_demand_as_overflow() -> None:
    summary = allocate_focus_three_pool_hourly_chargeback(
        hourly_demand_by_app_lane={("app", "prod"): [2_000_000.0], ("app", "eval"): [1_000_000.0]},
        app_cost_centers={},
        funded_gsus_by_app={},
        hourly_reserved_pt_capacity_tokens=0.0,
        reserved_pt_fixed_cost_usd=0.0,
    )
    assert summary.total_paygo_spillover_usd == pytest.approx(3.0 * 0.15)
    assert summary.total_allocated_usd == summary.total_paygo_spillover_usd
    assert summary.platform_idle_usd == 0.0
    assert all(row.pool3_tenant_burst_spillover_usd > 0.0 for row in summary.rows)
    with pytest.raises(ValueError, match="no capacity cannot carry a fixed cost"):
        allocate_focus_three_pool_hourly_chargeback(
            hourly_demand_by_app_lane={("app", "prod"): [1.0]},
            app_cost_centers={},
            funded_gsus_by_app={},
            hourly_reserved_pt_capacity_tokens=0.0,
            reserved_pt_fixed_cost_usd=1.0,
        )
