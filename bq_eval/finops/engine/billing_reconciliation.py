"""Cloud Billing FOCUS 1.2 ingestion MERGE builder and invoice reconciliation evaluator (G-03 / ADR-077)."""

from __future__ import annotations

import math
import re
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Literal

from bq_eval.finops.contract.billing import (
    BillingReconciliationStatus,
    FocusBillingExportRow,
    FocusBillingReconciliationRow,
    FocusBillingRegionSummaryRow,
    ModeledDailySpendRow,
)

FOCUS_RECONCILIATION_TOLERANCE_PCT: float = 2.0
UNMAPPED_SUBSCRIPTION_APP_ID: str = "__unmapped_subscription__"
FocusTagsFormat = Literal["repeated_kv", "json"]

_PROJECT_ID_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
_BQ_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,127}$")
_TAG_KEY_RE = re.compile(r"^[a-zA-Z0-9_.:/-]{1,64}$")
_SERVICE_NAME_RE = re.compile(r"^[a-zA-Z0-9 ._()/-]{1,128}$")
_CURRENCY_RE = re.compile(r"^[A-Z]{3}$")
_EPS = 1e-9


def _validate_identifier(value: str, pattern: re.Pattern[str], label: str) -> str:
    if not pattern.fullmatch(value):
        raise ValueError(f"Invalid {label}: {value!r}")
    return value


def _sql_literal(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _build_tag_extract_expr(keys: Sequence[str], tags_format: FocusTagsFormat) -> str:
    if not keys:
        return "CAST(NULL AS STRING)"
    if tags_format == "json":
        branches = [f"NULLIF(TRIM(JSON_VALUE(src.Tags, '$.\"{k}\"')), '')" for k in keys]
        return f"COALESCE({', '.join(branches)})" if len(branches) > 1 else branches[0]
    tag_in = ", ".join(_sql_literal(k) for k in keys)
    order_cases = " ".join(
        f"WHEN t.key = {_sql_literal(k)} THEN {idx}" for idx, k in enumerate(keys)
    )
    return (
        "(\n"  # noqa: S608
        "        SELECT NULLIF(TRIM(t.value), '')\n"
        "        FROM UNNEST(src.Tags) AS t\n"
        f"        WHERE t.key IN ({tag_in})\n"
        "          AND NULLIF(TRIM(t.value), '') IS NOT NULL\n"
        f"        ORDER BY CASE {order_cases} ELSE 999 END\n"
        "        LIMIT 1\n"
        "      )"
    )


def _validate_currency_and_fx(
    expected_billing_currency: str, fx_rate_to_usd: float | None
) -> tuple[str, float]:
    clean_currency = expected_billing_currency.strip().upper()
    if not _CURRENCY_RE.fullmatch(clean_currency):
        raise ValueError(
            f"Invalid expected_billing_currency {expected_billing_currency!r}: expected 3-letter ISO-4217 code."
        )
    if clean_currency == "USD":
        if fx_rate_to_usd is not None:
            if isinstance(fx_rate_to_usd, bool) or not math.isclose(
                float(fx_rate_to_usd), 1.0, rel_tol=0.0, abs_tol=1e-12
            ):
                raise ValueError("fx_rate_to_usd must be None or 1.0 when currency is USD.")
        return "USD", 1.0
    if (
        fx_rate_to_usd is None
        or isinstance(fx_rate_to_usd, bool)
        or not math.isfinite(float(fx_rate_to_usd))
        or float(fx_rate_to_usd) <= 0.0
    ):
        raise ValueError(
            f"Non-USD expected_billing_currency {clean_currency!r} requires a finite positive fx_rate_to_usd."
        )
    return clean_currency, float(fx_rate_to_usd)


def _currency_cost_expr(column: str, currency: str, rate_mult: float) -> str:
    scaled = (
        f"CAST(src.{column} AS FLOAT64)"
        if rate_mult == 1.0
        else f"CAST(src.{column} AS FLOAT64) * {rate_mult!r}"
    )
    return (
        f"IF(UPPER(TRIM(COALESCE(src.BillingCurrency, ''))) != '{currency}', "
        f"CAST(ERROR(CONCAT('FOCUS sync expected BillingCurrency={currency}, got ', "
        f"COALESCE(src.BillingCurrency, '<NULL>'))) AS FLOAT64), {scaled})"
    )


def build_focus_billing_sync_sql(  # noqa: PLR0913
    *,
    billing_project_id: str,
    billing_dataset_id: str,
    billing_table_id: str,
    hub_project_id: str,
    hub_dataset_id: str = "agent_eval",
    lookback_days: int = 3,
    service_names: Sequence[str] = ("Vertex AI", "Generative AI on Vertex AI"),
    workload_tag_keys: Sequence[str] = ("apphub_application_id", "workload_id"),
    cost_center_tag_keys: Sequence[str] = ("cost_center",),
    tags_format: FocusTagsFormat = "repeated_kv",
    expected_billing_currency: str = "USD",
    fx_rate_to_usd: float | None = None,
) -> str:
    """Build an idempotent BigQuery `MERGE` syncing Google Cloud's FOCUS 1.2 export into `agent_eval.cloud_billing_focus_export`."""
    b_proj = _validate_identifier(billing_project_id, _PROJECT_ID_RE, "billing_project_id")
    b_ds = _validate_identifier(billing_dataset_id, _BQ_IDENT_RE, "billing_dataset_id")
    b_tbl = _validate_identifier(billing_table_id, _BQ_IDENT_RE, "billing_table_id")
    h_proj = _validate_identifier(hub_project_id, _PROJECT_ID_RE, "hub_project_id")
    h_ds = _validate_identifier(hub_dataset_id, _BQ_IDENT_RE, "hub_dataset_id")
    if isinstance(lookback_days, bool) or not (1 <= lookback_days <= 366):
        raise ValueError(
            f"lookback_days must be an integer between 1 and 366, got {lookback_days!r}"
        )
    if not workload_tag_keys:
        raise ValueError("workload_tag_keys must be non-empty.")
    if tags_format not in ("repeated_kv", "json"):
        raise ValueError(f"Invalid tags_format: {tags_format!r}")

    clean_workload_keys = [
        _validate_identifier(k, _TAG_KEY_RE, "workload_tag_key") for k in workload_tag_keys
    ]
    clean_cc_keys = [
        _validate_identifier(k, _TAG_KEY_RE, "cost_center_tag_key") for k in cost_center_tag_keys
    ]
    clean_services = [
        _validate_identifier(s, _SERVICE_NAME_RE, "service_name") for s in service_names
    ]

    clean_currency, rate_mult = _validate_currency_and_fx(expected_billing_currency, fx_rate_to_usd)
    workload_expr = _build_tag_extract_expr(clean_workload_keys, tags_format)
    cc_expr = _build_tag_extract_expr(clean_cc_keys, tags_format)
    service_filter = (
        f"\n      AND src.ServiceName IN ({', '.join(_sql_literal(s) for s in clean_services)})"
        if clean_services
        else ""
    )

    return f"""MERGE INTO `{h_proj}.{h_ds}.cloud_billing_focus_export` AS target
USING (
  WITH normalized AS (
    SELECT
      src.BillingAccountId AS billing_account_id,
      src.SubAccountId AS sub_account_id,
      src.ChargePeriodStart AS charge_period_start,
      src.ChargePeriodEnd AS charge_period_end,
      src.BillingPeriodStart AS billing_period_start,
      COALESCE(NULLIF(TRIM(src.RegionId), ''), 'global') AS source_region,
      src.RegionId AS region_id,
      src.ServiceName AS service_name,
      src.SkuId AS sku_id,
      src.SkuDescription AS sku_description,
      src.ChargeCategory AS charge_category,
      src.PricingCategory AS pricing_category,
      src.CommitmentDiscountId AS commitment_discount_id,
      src.CommitmentDiscountStatus AS commitment_discount_status,
      -- Keep NULL when no application/workload tag exists so unmapped subscription/PT rows stay visible.
      {workload_expr} AS workload_id,
      {cc_expr} AS cost_center,
      {_currency_cost_expr("ListCost", clean_currency, rate_mult)} AS list_cost_usd,
      {_currency_cost_expr("ContractedCost", clean_currency, rate_mult)} AS contracted_cost_usd,
      {_currency_cost_expr("EffectiveCost", clean_currency, rate_mult)} AS effective_cost_usd,
      {_currency_cost_expr("BilledCost", clean_currency, rate_mult)} AS billed_cost_usd,
      CAST(src.ConsumedQuantity AS FLOAT64) AS consumed_quantity,
      src.ConsumedUnit AS consumed_unit,
      TO_JSON_STRING(src.Tags) AS tags_json
    FROM `{b_proj}.{b_ds}.{b_tbl}` AS src
    WHERE DATE(src.ChargePeriodStart) >= DATE_SUB(CURRENT_DATE(), INTERVAL {lookback_days} DAY){service_filter}
  )
  -- Aggregate to unique natural grain before hashing so BigQuery MERGE never fails on duplicate billing rows.
  SELECT
    TO_HEX(SHA256(CONCAT(
      COALESCE(billing_account_id, ''), '|',
      COALESCE(sub_account_id, ''), '|',
      COALESCE(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', charge_period_start), ''), '|',
      COALESCE(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', charge_period_end), ''), '|',
      COALESCE(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', billing_period_start), ''), '|',
      COALESCE(source_region, 'global'), '|',
      COALESCE(region_id, ''), '|',
      COALESCE(service_name, ''), '|',
      COALESCE(sku_id, ''), '|',
      COALESCE(sku_description, ''), '|',
      COALESCE(charge_category, ''), '|',
      COALESCE(pricing_category, ''), '|',
      COALESCE(commitment_discount_id, ''), '|',
      COALESCE(commitment_discount_status, ''), '|',
      COALESCE(workload_id, ''), '|',
      COALESCE(cost_center, ''), '|',
      COALESCE(consumed_unit, ''), '|',
      COALESCE(tags_json, '')
    ))) AS billing_row_id,
    billing_account_id,
    sub_account_id,
    charge_period_start,
    charge_period_end,
    billing_period_start,
    source_region,
    region_id,
    service_name,
    sku_id,
    sku_description,
    charge_category,
    pricing_category,
    commitment_discount_id,
    commitment_discount_status,
    workload_id,
    cost_center,
    SUM(COALESCE(list_cost_usd, 0.0)) AS list_cost_usd,
    SUM(COALESCE(contracted_cost_usd, 0.0)) AS contracted_cost_usd,
    SUM(COALESCE(effective_cost_usd, 0.0)) AS effective_cost_usd,
    SUM(COALESCE(billed_cost_usd, 0.0)) AS billed_cost_usd,
    SUM(COALESCE(consumed_quantity, 0.0)) AS consumed_quantity,
    consumed_unit,
    tags_json,
    CURRENT_TIMESTAMP() AS ingested_at
  FROM normalized
  GROUP BY 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 23, 24
) AS incoming
ON target.billing_row_id = incoming.billing_row_id
  AND DATE(target.charge_period_start) >= DATE_SUB(CURRENT_DATE(), INTERVAL {lookback_days} DAY)
WHEN MATCHED THEN UPDATE SET
  billing_account_id = incoming.billing_account_id,
  sub_account_id = incoming.sub_account_id,
  charge_period_end = incoming.charge_period_end,
  billing_period_start = incoming.billing_period_start,
  source_region = incoming.source_region,
  region_id = incoming.region_id,
  service_name = incoming.service_name,
  sku_id = incoming.sku_id,
  sku_description = incoming.sku_description,
  charge_category = incoming.charge_category,
  pricing_category = incoming.pricing_category,
  commitment_discount_id = incoming.commitment_discount_id,
  commitment_discount_status = incoming.commitment_discount_status,
  workload_id = incoming.workload_id,
  cost_center = incoming.cost_center,
  list_cost_usd = incoming.list_cost_usd,
  contracted_cost_usd = incoming.contracted_cost_usd,
  effective_cost_usd = incoming.effective_cost_usd,
  billed_cost_usd = incoming.billed_cost_usd,
  consumed_quantity = incoming.consumed_quantity,
  consumed_unit = incoming.consumed_unit,
  tags_json = incoming.tags_json,
  ingested_at = incoming.ingested_at
WHEN NOT MATCHED THEN INSERT (
  billing_row_id,
  billing_account_id,
  sub_account_id,
  charge_period_start,
  charge_period_end,
  billing_period_start,
  source_region,
  region_id,
  service_name,
  sku_id,
  sku_description,
  charge_category,
  pricing_category,
  commitment_discount_id,
  commitment_discount_status,
  workload_id,
  cost_center,
  list_cost_usd,
  contracted_cost_usd,
  effective_cost_usd,
  billed_cost_usd,
  consumed_quantity,
  consumed_unit,
  tags_json,
  ingested_at
) VALUES (
  incoming.billing_row_id,
  incoming.billing_account_id,
  incoming.sub_account_id,
  incoming.charge_period_start,
  incoming.charge_period_end,
  incoming.billing_period_start,
  incoming.source_region,
  incoming.region_id,
  incoming.service_name,
  incoming.sku_id,
  incoming.sku_description,
  incoming.charge_category,
  incoming.pricing_category,
  incoming.commitment_discount_id,
  incoming.commitment_discount_status,
  incoming.workload_id,
  incoming.cost_center,
  incoming.list_cost_usd,
  incoming.contracted_cost_usd,
  incoming.effective_cost_usd,
  incoming.billed_cost_usd,
  incoming.consumed_quantity,
  incoming.consumed_unit,
  incoming.tags_json,
  incoming.ingested_at
);"""  # noqa: S608


def _compute_pct_delta(delta_usd: float, baseline_usd: float, modeled_usd: float) -> float | None:
    if abs(baseline_usd) <= _EPS and abs(modeled_usd) <= _EPS:
        return 0.0
    if abs(baseline_usd) <= _EPS:
        return None
    return 100.0 * delta_usd / baseline_usd


def _classify_status(  # noqa: PLR0913
    *,
    has_unpriced_modeled: bool,
    is_unmapped_subscription: bool,
    modeled_row_count: int,
    focus_row_count: int,
    modeled_total_usd: float | None,
    focus_effective_usd: float,
    eff_delta_pct: float | None,
    tolerance_pct: float,
) -> BillingReconciliationStatus:
    both_zero = (
        modeled_total_usd is not None
        and abs(focus_effective_usd) <= _EPS
        and abs(modeled_total_usd) <= _EPS
    )
    status: BillingReconciliationStatus = "DRIFT_ALERT"
    if has_unpriced_modeled:
        status = "UNPRICED_MODELED_SPEND"
    elif is_unmapped_subscription and focus_row_count > 0:
        status = "UNMAPPED_SUBSCRIPTION_SPEND"
    elif focus_row_count == 0:
        status = "NO_BILLING_DATA"
    elif modeled_row_count == 0 and abs(focus_effective_usd) > _EPS:
        status = "UNMODELED_BILLING_SPEND"
    elif both_zero or (
        abs(focus_effective_usd) > _EPS
        and eff_delta_pct is not None
        and abs(eff_delta_pct) <= tolerance_pct
    ):
        status = "RECONCILED"
    return status


def _compute_delta_and_status(  # noqa: PLR0913
    *,
    has_unpriced_modeled: bool,
    is_unmapped_subscription: bool,
    modeled_row_count: int,
    focus_row_count: int,
    modeled_total_usd: float | None,
    focus_effective_usd: float,
    focus_billed_usd: float,
    tolerance_pct: float,
) -> tuple[float | None, float | None, float | None, float | None, BillingReconciliationStatus]:
    eff_delta_usd: float | None = None
    eff_delta_pct: float | None = None
    billed_delta_usd: float | None = None
    billed_delta_pct: float | None = None

    if not has_unpriced_modeled and focus_row_count > 0 and modeled_total_usd is not None:
        eff_delta_usd = modeled_total_usd - focus_effective_usd
        billed_delta_usd = modeled_total_usd - focus_billed_usd
        eff_delta_pct = _compute_pct_delta(eff_delta_usd, focus_effective_usd, modeled_total_usd)
        billed_delta_pct = _compute_pct_delta(billed_delta_usd, focus_billed_usd, modeled_total_usd)

    status = _classify_status(
        has_unpriced_modeled=has_unpriced_modeled,
        is_unmapped_subscription=is_unmapped_subscription,
        modeled_row_count=modeled_row_count,
        focus_row_count=focus_row_count,
        modeled_total_usd=modeled_total_usd,
        focus_effective_usd=focus_effective_usd,
        eff_delta_pct=eff_delta_pct,
        tolerance_pct=tolerance_pct,
    )
    return eff_delta_usd, eff_delta_pct, billed_delta_usd, billed_delta_pct, status


def _reconcile_app_key(
    key: tuple[str, str, str],
    m_items: Sequence[ModeledDailySpendRow],
    f_items: Sequence[FocusBillingExportRow],
    tolerance_pct: float,
) -> FocusBillingReconciliationRow:
    region, bdate, app_id = key
    is_unmapped = app_id == UNMAPPED_SUBSCRIPTION_APP_ID
    m_count = len(m_items)
    f_count = len(f_items)

    has_unpriced = any(r.modeled_paygo_usd is None for r in m_items)
    has_unpriced_list = any(r.modeled_list_equivalent_usd is None for r in m_items)
    pt_usd = sum(r.modeled_pt_committed_usd for r in m_items)
    paygo_usd: float | None = (
        0.0
        if m_count == 0
        else (None if has_unpriced else sum(r.modeled_paygo_usd or 0.0 for r in m_items))
    )
    three_pool_usd: float | None = (
        0.0 if m_count == 0 else (None if paygo_usd is None else pt_usd + paygo_usd)
    )
    list_eq_usd: float | None = (
        0.0
        if m_count == 0
        else (
            None
            if has_unpriced_list
            else sum(r.modeled_list_equivalent_usd or 0.0 for r in m_items)
        )
    )

    non_tax = [r for r in f_items if r.charge_category.upper() != "TAX"]
    f_eff = sum(r.effective_cost_usd for r in non_tax)
    f_billed = sum(r.billed_cost_usd for r in non_tax)
    f_list = sum((r.list_cost_usd or 0.0) for r in non_tax)
    f_contracted = sum((r.contracted_cost_usd or 0.0) for r in non_tax)
    f_committed = sum(
        r.effective_cost_usd
        for r in non_tax
        if (r.pricing_category or "").upper() == "COMMITTED"
        or bool((r.commitment_discount_id or "").strip())
    )
    f_unused = sum(
        r.effective_cost_usd
        for r in non_tax
        if (r.commitment_discount_status or "").upper() == "UNUSED"
    )
    f_tax = sum(r.billed_cost_usd for r in f_items if r.charge_category.upper() == "TAX")

    eff_d, eff_pct, billed_d, billed_pct, status = _compute_delta_and_status(
        has_unpriced_modeled=has_unpriced,
        is_unmapped_subscription=is_unmapped,
        modeled_row_count=m_count,
        focus_row_count=f_count,
        modeled_total_usd=three_pool_usd,
        focus_effective_usd=f_eff,
        focus_billed_usd=f_billed,
        tolerance_pct=tolerance_pct,
    )
    return FocusBillingReconciliationRow(
        source_region=region,
        billing_date=bdate,
        apphub_application_id=app_id,
        is_unmapped_subscription=is_unmapped,
        modeled_row_count=m_count,
        focus_row_count=f_count,
        modeled_pt_committed_usd=pt_usd,
        modeled_paygo_usd=paygo_usd,
        modeled_three_pool_usd=three_pool_usd,
        modeled_list_equivalent_usd=list_eq_usd,
        focus_effective_cost_usd=f_eff,
        focus_billed_cost_usd=f_billed,
        focus_list_cost_usd=f_list,
        focus_contracted_cost_usd=f_contracted,
        focus_committed_effective_usd=f_committed,
        focus_unused_commitment_usd=f_unused,
        focus_tax_usd=f_tax,
        effective_reconciliation_delta_usd=eff_d,
        effective_reconciliation_delta_pct=eff_pct,
        billed_reconciliation_delta_usd=billed_d,
        billed_reconciliation_delta_pct=billed_pct,
        reconciliation_status=status,
    )


def _summarize_region(
    region: str,
    bdate: str,
    items: Sequence[FocusBillingReconciliationRow],
    tolerance_pct: float,
) -> FocusBillingRegionSummaryRow:
    m_count = sum(r.modeled_row_count for r in items)
    f_count = sum(r.focus_row_count for r in items)
    has_unpriced = any(r.modeled_row_count > 0 and r.modeled_three_pool_usd is None for r in items)
    has_unpriced_list = any(
        r.modeled_row_count > 0 and r.modeled_list_equivalent_usd is None for r in items
    )
    pt_usd = sum(r.modeled_pt_committed_usd for r in items)
    paygo_usd = None if has_unpriced else sum(r.modeled_paygo_usd or 0.0 for r in items)
    three_pool_usd = None if has_unpriced else sum(r.modeled_three_pool_usd or 0.0 for r in items)
    list_eq_usd = (
        None if has_unpriced_list else sum(r.modeled_list_equivalent_usd or 0.0 for r in items)
    )
    f_eff = sum(r.focus_effective_cost_usd for r in items)
    f_billed = sum(r.focus_billed_cost_usd for r in items)
    f_list = sum(r.focus_list_cost_usd for r in items)
    f_unused = sum(r.focus_unused_commitment_usd for r in items)
    f_tax = sum(r.focus_tax_usd for r in items)

    eff_d, eff_pct, _, billed_pct, status = _compute_delta_and_status(
        has_unpriced_modeled=has_unpriced,
        is_unmapped_subscription=False,
        modeled_row_count=m_count,
        focus_row_count=f_count,
        modeled_total_usd=three_pool_usd,
        focus_effective_usd=f_eff,
        focus_billed_usd=f_billed,
        tolerance_pct=tolerance_pct,
    )
    return FocusBillingRegionSummaryRow(
        source_region=region,
        billing_date=bdate,
        mapped_app_count=sum(
            1 for r in items if not r.is_unmapped_subscription and r.modeled_row_count > 0
        ),
        unmapped_subscription_row_count=sum(
            r.focus_row_count for r in items if r.is_unmapped_subscription
        ),
        unmapped_subscription_effective_usd=sum(
            r.focus_effective_cost_usd for r in items if r.is_unmapped_subscription
        ),
        modeled_pt_committed_usd=pt_usd,
        modeled_paygo_usd=paygo_usd,
        modeled_three_pool_usd=three_pool_usd,
        modeled_list_equivalent_usd=list_eq_usd,
        focus_effective_cost_usd=f_eff,
        focus_billed_cost_usd=f_billed,
        focus_list_cost_usd=f_list,
        focus_unused_commitment_usd=f_unused,
        focus_tax_usd=f_tax,
        effective_reconciliation_delta_usd=eff_d,
        effective_reconciliation_delta_pct=eff_pct,
        billed_reconciliation_delta_pct=billed_pct,
        reconciliation_status=status,
    )


def _to_utc_billing_date(raw_ts: str) -> str:
    trimmed = raw_ts.strip()
    if len(trimmed) == 10:
        return trimmed
    parsed = datetime.fromisoformat(trimmed.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC).date().isoformat()


def reconcile_focus_billing(
    modeled_rows: Sequence[ModeledDailySpendRow],
    focus_rows: Sequence[FocusBillingExportRow],
    *,
    tolerance_pct: float = FOCUS_RECONCILIATION_TOLERANCE_PCT,
) -> tuple[list[FocusBillingReconciliationRow], list[FocusBillingRegionSummaryRow]]:
    """Python parity evaluator mirroring `v_focus_billing_reconciliation` and `v_focus_billing_region_summary`."""
    if tolerance_pct < 0.0:
        raise ValueError(f"tolerance_pct must be non-negative, got {tolerance_pct!r}")

    modeled_by_key: dict[tuple[str, str, str], list[ModeledDailySpendRow]] = defaultdict(list)
    for mrow in modeled_rows:
        modeled_by_key[(mrow.source_region, mrow.billing_date, mrow.apphub_application_id)].append(
            mrow
        )

    focus_by_key: dict[tuple[str, str, str], list[FocusBillingExportRow]] = defaultdict(list)
    for frow in focus_rows:
        if frow.billing_currency.strip().upper() != "USD":
            raise ValueError(
                f"FocusBillingExportRow {frow.billing_row_id!r} has non-USD billing_currency "
                f"{frow.billing_currency!r}; convert to USD with an explicit FX rate before reconciliation."
            )
        bdate = _to_utc_billing_date(frow.charge_period_start)
        raw_wid = (frow.workload_id or "").strip()
        app_id = raw_wid if raw_wid else UNMAPPED_SUBSCRIPTION_APP_ID
        focus_by_key[(frow.source_region, bdate, app_id)].append(frow)

    app_results = [
        _reconcile_app_key(
            key, modeled_by_key.get(key, ()), focus_by_key.get(key, ()), tolerance_pct
        )
        for key in sorted(set(modeled_by_key) | set(focus_by_key))
    ]
    by_reg_day: dict[tuple[str, str], list[FocusBillingReconciliationRow]] = defaultdict(list)
    for row in app_results:
        by_reg_day[(row.source_region, row.billing_date)].append(row)
    region_results = [
        _summarize_region(region, bdate, items, tolerance_pct)
        for (region, bdate), items in sorted(by_reg_day.items())
    ]
    return app_results, region_results
