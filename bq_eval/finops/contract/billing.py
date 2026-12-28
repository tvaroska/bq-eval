"""Cloud Billing FOCUS 1.2 export and invoice reconciliation contracts (G-03 / ADR-077)."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from bq_eval.core.contract.types import FiniteFloat, NonNegFloat

BillingReconciliationStatus = Literal[
    "RECONCILED",
    "DRIFT_ALERT",
    "NO_BILLING_DATA",
    "UNMAPPED_SUBSCRIPTION_SPEND",
    "UNMODELED_BILLING_SPEND",
    "UNPRICED_MODELED_SPEND",
]

FocusChargeCategory = Literal["Usage", "Purchase", "Credit", "Tax", "Adjustment"]


class FocusBillingExportRow(BaseModel):
    """Normalized Cloud Billing FOCUS 1.2 row matching `agent_eval.cloud_billing_focus_export`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    billing_row_id: str = Field(..., min_length=1)
    billing_account_id: str = Field(..., min_length=1)
    sub_account_id: str | None = None
    charge_period_start: str = Field(..., min_length=10)
    charge_period_end: str = Field(..., min_length=10)
    billing_period_start: str | None = None
    source_region: str = Field(..., min_length=1)
    region_id: str | None = None
    service_name: str = Field(..., min_length=1)
    sku_id: str | None = None
    sku_description: str | None = None
    charge_category: FocusChargeCategory = "Usage"
    pricing_category: str | None = None
    commitment_discount_id: str | None = None
    commitment_discount_status: str | None = None
    workload_id: str | None = None
    cost_center: str | None = None
    list_cost_usd: FiniteFloat | None = None
    contracted_cost_usd: FiniteFloat | None = None
    effective_cost_usd: FiniteFloat
    billed_cost_usd: FiniteFloat
    consumed_quantity: FiniteFloat | None = None
    consumed_unit: str | None = None
    billing_currency: str = Field(default="USD", pattern=r"^[A-Za-z]{3}$")
    tags_json: str | None = None
    ingested_at: str = Field(..., min_length=10)


class ModeledDailySpendRow(BaseModel):
    """Daily modeled 3-pool Gold spend input for parity reconciliation against FOCUS 1.2 rows."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str = Field(..., min_length=1)
    billing_date: str = Field(..., min_length=10, max_length=10)
    apphub_application_id: str = Field(..., min_length=1)
    modeled_pt_committed_usd: NonNegFloat = 0.0
    modeled_paygo_usd: NonNegFloat | None = 0.0
    modeled_list_equivalent_usd: NonNegFloat | None = 0.0


class FocusBillingReconciliationRow(BaseModel):
    """Application-grain daily FOCUS 1.2 reconciliation result (`v_focus_billing_reconciliation`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str
    billing_date: str
    apphub_application_id: str
    is_unmapped_subscription: bool
    modeled_row_count: int = Field(..., ge=0)
    focus_row_count: int = Field(..., ge=0)
    modeled_pt_committed_usd: NonNegFloat
    modeled_paygo_usd: NonNegFloat | None
    modeled_three_pool_usd: NonNegFloat | None
    modeled_list_equivalent_usd: NonNegFloat | None
    focus_effective_cost_usd: FiniteFloat
    focus_billed_cost_usd: FiniteFloat
    focus_list_cost_usd: FiniteFloat
    focus_contracted_cost_usd: FiniteFloat
    focus_committed_effective_usd: FiniteFloat
    focus_unused_commitment_usd: FiniteFloat
    focus_tax_usd: FiniteFloat
    effective_reconciliation_delta_usd: FiniteFloat | None
    effective_reconciliation_delta_pct: FiniteFloat | None
    billed_reconciliation_delta_usd: FiniteFloat | None
    billed_reconciliation_delta_pct: FiniteFloat | None
    reconciliation_status: BillingReconciliationStatus


class FocusBillingRegionSummaryRow(BaseModel):
    """Region-grain daily FOCUS 1.2 reconciliation rollup (`v_focus_billing_region_summary`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source_region: str
    billing_date: str
    mapped_app_count: int = Field(..., ge=0)
    unmapped_subscription_row_count: int = Field(..., ge=0)
    unmapped_subscription_effective_usd: FiniteFloat
    modeled_pt_committed_usd: NonNegFloat
    modeled_paygo_usd: NonNegFloat | None
    modeled_three_pool_usd: NonNegFloat | None
    modeled_list_equivalent_usd: NonNegFloat | None
    focus_effective_cost_usd: FiniteFloat
    focus_billed_cost_usd: FiniteFloat
    focus_list_cost_usd: FiniteFloat
    focus_unused_commitment_usd: FiniteFloat
    focus_tax_usd: FiniteFloat
    effective_reconciliation_delta_usd: FiniteFloat | None
    effective_reconciliation_delta_pct: FiniteFloat | None
    billed_reconciliation_delta_pct: FiniteFloat | None
    reconciliation_status: BillingReconciliationStatus
