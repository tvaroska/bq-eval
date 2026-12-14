-- Hub Cloud Billing FOCUS 1.2 Export Table & Invoice Reconciliation Views (G-03 / ADR-077).
-- Deployed in `gold-hub` and colocated `gold` modes; every view carries `source_region` so multi-region rows never pool.
-- Reconciles modeled 3-pool Gold spend (`v_focus_three_pool_hourly_chargeback`) against Cloud Billing FOCUS 1.2
-- `EffectiveCost` (amortized net cost) and `BilledCost` (cash invoice) with `<= 2.0%` tolerance (`specs/thresholds.md`),
-- explicitly surfacing unmapped `workload_id IS NULL` subscription/PT rows (`specs/capacity.md`) without silent drops.

CREATE TABLE IF NOT EXISTS `agent_eval.cloud_billing_focus_export` (
  billing_row_id STRING NOT NULL OPTIONS (description = 'Deterministic row key for idempotent MERGE from Cloud Billing FOCUS 1.2 export.'),
  billing_account_id STRING NOT NULL OPTIONS (description = 'FOCUS 1.2 BillingAccountId.'),
  sub_account_id STRING OPTIONS (description = 'FOCUS 1.2 SubAccountId (GCP project ID).'),
  charge_period_start TIMESTAMP NOT NULL OPTIONS (description = 'FOCUS 1.2 ChargePeriodStart (UTC).'),
  charge_period_end TIMESTAMP NOT NULL OPTIONS (description = 'FOCUS 1.2 ChargePeriodEnd (UTC).'),
  billing_period_start TIMESTAMP OPTIONS (description = 'FOCUS 1.2 BillingPeriodStart (invoice month start UTC).'),
  source_region STRING NOT NULL OPTIONS (description = 'Normalized regional perimeter identifier derived from FOCUS RegionId (matches hand-off source_region).'),
  region_id STRING OPTIONS (description = 'Raw FOCUS 1.2 RegionId.'),
  service_name STRING NOT NULL OPTIONS (description = 'FOCUS 1.2 ServiceName (e.g., Vertex AI).'),
  sku_id STRING OPTIONS (description = 'FOCUS 1.2 SkuId.'),
  sku_description STRING OPTIONS (description = 'FOCUS 1.2 SkuDescription.'),
  charge_category STRING NOT NULL OPTIONS (description = 'FOCUS 1.2 ChargeCategory (Usage, Purchase, Credit, Tax, Adjustment).'),
  pricing_category STRING OPTIONS (description = 'FOCUS 1.2 PricingCategory (Standard, Committed, Dynamic).'),
  commitment_discount_id STRING OPTIONS (description = 'FOCUS 1.2 CommitmentDiscountId (nullable for PayGo rows).'),
  commitment_discount_status STRING OPTIONS (description = 'FOCUS 1.2 CommitmentDiscountStatus (Used or Unused; nullable when uncommitted).'),
  workload_id STRING OPTIONS (description = 'AppHub application / workload tag extracted from FOCUS Tags; stays NULL on unmapped subscription or shared PT rows.'),
  cost_center STRING OPTIONS (description = 'Optional cost-center tag extracted from FOCUS Tags.'),
  list_cost_usd FLOAT64 OPTIONS (description = 'FOCUS 1.2 ListCost in USD.'),
  contracted_cost_usd FLOAT64 OPTIONS (description = 'FOCUS 1.2 ContractedCost in USD.'),
  effective_cost_usd FLOAT64 NOT NULL OPTIONS (description = 'FOCUS 1.2 EffectiveCost in USD (amortized net-realized cost; primary reconciliation basis).'),
  billed_cost_usd FLOAT64 NOT NULL OPTIONS (description = 'FOCUS 1.2 BilledCost in USD (cash invoice basis).'),
  consumed_quantity FLOAT64 OPTIONS (description = 'FOCUS 1.2 ConsumedQuantity.'),
  consumed_unit STRING OPTIONS (description = 'FOCUS 1.2 ConsumedUnit.'),
  tags_json STRING OPTIONS (description = 'Serialized FOCUS 1.2 Tags JSON for audit lineage.'),
  ingested_at TIMESTAMP NOT NULL OPTIONS (description = 'UTC timestamp when this FOCUS row was synced into agent_eval.')
)
PARTITION BY DATE(charge_period_start)
CLUSTER BY source_region, service_name, charge_category, commitment_discount_id
OPTIONS (
  description = 'Normalized Cloud Billing FOCUS 1.2 export landing table on the Gold Hub for invoice and net-realized cost reconciliation.'
);

CREATE OR REPLACE VIEW `agent_eval.v_focus_billing_reconciliation` AS
WITH modeled_daily AS (
  SELECT
    source_region,
    DATE(usage_hour) AS billing_date,
    COALESCE(NULLIF(TRIM(apphub_application_id), ''), '__unmapped_subscription__') AS apphub_application_id,
    COUNT(*) AS modeled_row_count,
    SUM(
      COALESCE(pool1_active_pt_usd, 0.0)
      + COALESCE(pool2_waterfill_pt_usd, 0.0)
      + COALESCE(pool2_unutilized_idle_usd, 0.0)
    ) AS modeled_pt_committed_usd,
    IF(
      COUNTIF(pool3_tenant_burst_spillover_usd IS NULL OR pool3_involuntary_spillover_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(pool3_tenant_burst_spillover_usd + pool3_involuntary_spillover_usd)
    ) AS modeled_paygo_usd,
    IF(
      COUNTIF(pool3_tenant_burst_spillover_usd IS NULL OR pool3_involuntary_spillover_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(
        COALESCE(pool1_active_pt_usd, 0.0)
        + COALESCE(pool2_waterfill_pt_usd, 0.0)
        + COALESCE(pool2_unutilized_idle_usd, 0.0)
        + pool3_tenant_burst_spillover_usd
        + pool3_involuntary_spillover_usd
      )
    ) AS modeled_three_pool_usd,
    IF(
      COUNTIF(list_equivalent_cost_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(list_equivalent_cost_usd)
    ) AS modeled_list_equivalent_usd,
    COUNTIF(pool3_tenant_burst_spillover_usd IS NULL OR pool3_involuntary_spillover_usd IS NULL) > 0 AS has_unpriced_modeled
  FROM `agent_eval.v_focus_three_pool_hourly_chargeback`
  GROUP BY 1, 2, 3
),
focus_daily AS (
  SELECT
    source_region,
    DATE(charge_period_start) AS billing_date,
    COALESCE(NULLIF(TRIM(workload_id), ''), '__unmapped_subscription__') AS apphub_application_id,
    (NULLIF(TRIM(COALESCE(workload_id, '')), '') IS NULL) AS is_unmapped_subscription,
    COUNT(*) AS focus_row_count,
    SUM(IF(UPPER(charge_category) = 'TAX', 0.0, effective_cost_usd)) AS focus_effective_cost_usd,
    SUM(IF(UPPER(charge_category) = 'TAX', 0.0, billed_cost_usd)) AS focus_billed_cost_usd,
    SUM(IF(UPPER(charge_category) = 'TAX', 0.0, COALESCE(list_cost_usd, 0.0))) AS focus_list_cost_usd,
    SUM(IF(UPPER(charge_category) = 'TAX', 0.0, COALESCE(contracted_cost_usd, 0.0))) AS focus_contracted_cost_usd,
    SUM(
      IF(
        UPPER(charge_category) != 'TAX'
          AND (UPPER(COALESCE(pricing_category, '')) = 'COMMITTED' OR NULLIF(TRIM(COALESCE(commitment_discount_id, '')), '') IS NOT NULL),
        effective_cost_usd,
        0.0
      )
    ) AS focus_committed_effective_usd,
    SUM(
      IF(
        UPPER(charge_category) != 'TAX' AND UPPER(COALESCE(commitment_discount_status, '')) = 'UNUSED',
        effective_cost_usd,
        0.0
      )
    ) AS focus_unused_commitment_usd,
    SUM(IF(UPPER(charge_category) = 'TAX', billed_cost_usd, 0.0)) AS focus_tax_usd
  FROM `agent_eval.cloud_billing_focus_export`
  GROUP BY 1, 2, 3, 4
),
all_keys AS (
  SELECT source_region, billing_date, apphub_application_id FROM modeled_daily
  UNION DISTINCT
  SELECT source_region, billing_date, apphub_application_id FROM focus_daily
),
joined AS (
  SELECT
    k.source_region,
    k.billing_date,
    k.apphub_application_id,
    COALESCE(f.is_unmapped_subscription, k.apphub_application_id = '__unmapped_subscription__') AS is_unmapped_subscription,
    COALESCE(m.modeled_row_count, 0) AS modeled_row_count,
    COALESCE(f.focus_row_count, 0) AS focus_row_count,
    COALESCE(m.has_unpriced_modeled, FALSE) AS has_unpriced_modeled,
    COALESCE(m.modeled_pt_committed_usd, 0.0) AS modeled_pt_committed_usd,
    IF(COALESCE(m.modeled_row_count, 0) = 0, 0.0, m.modeled_paygo_usd) AS modeled_paygo_usd,
    IF(COALESCE(m.modeled_row_count, 0) = 0, 0.0, m.modeled_three_pool_usd) AS modeled_three_pool_usd,
    IF(COALESCE(m.modeled_row_count, 0) = 0, 0.0, m.modeled_list_equivalent_usd) AS modeled_list_equivalent_usd,
    COALESCE(f.focus_effective_cost_usd, 0.0) AS focus_effective_cost_usd,
    COALESCE(f.focus_billed_cost_usd, 0.0) AS focus_billed_cost_usd,
    COALESCE(f.focus_list_cost_usd, 0.0) AS focus_list_cost_usd,
    COALESCE(f.focus_contracted_cost_usd, 0.0) AS focus_contracted_cost_usd,
    COALESCE(f.focus_committed_effective_usd, 0.0) AS focus_committed_effective_usd,
    COALESCE(f.focus_unused_commitment_usd, 0.0) AS focus_unused_commitment_usd,
    COALESCE(f.focus_tax_usd, 0.0) AS focus_tax_usd
  FROM all_keys AS k
  LEFT JOIN modeled_daily AS m
    ON k.source_region = m.source_region
    AND k.billing_date = m.billing_date
    AND k.apphub_application_id = m.apphub_application_id
  LEFT JOIN focus_daily AS f
    ON k.source_region = f.source_region
    AND k.billing_date = f.billing_date
    AND k.apphub_application_id = f.apphub_application_id
)
SELECT
  source_region,
  billing_date,
  apphub_application_id,
  is_unmapped_subscription,
  modeled_row_count,
  focus_row_count,
  modeled_pt_committed_usd,
  modeled_paygo_usd,
  modeled_three_pool_usd,
  modeled_list_equivalent_usd,
  focus_effective_cost_usd,
  focus_billed_cost_usd,
  focus_list_cost_usd,
  focus_contracted_cost_usd,
  focus_committed_effective_usd,
  focus_unused_commitment_usd,
  focus_tax_usd,
  IF(
    has_unpriced_modeled OR focus_row_count = 0,
    CAST(NULL AS FLOAT64),
    modeled_three_pool_usd - focus_effective_cost_usd
  ) AS effective_reconciliation_delta_usd,
  CASE
    WHEN has_unpriced_modeled OR focus_row_count = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(focus_effective_cost_usd) <= 1e-9 AND ABS(modeled_three_pool_usd) <= 1e-9 THEN 0.0
    WHEN ABS(focus_effective_cost_usd) <= 1e-9 THEN CAST(NULL AS FLOAT64)
    ELSE 100.0 * SAFE_DIVIDE(modeled_three_pool_usd - focus_effective_cost_usd, focus_effective_cost_usd)
  END AS effective_reconciliation_delta_pct,
  IF(
    has_unpriced_modeled OR focus_row_count = 0,
    CAST(NULL AS FLOAT64),
    modeled_three_pool_usd - focus_billed_cost_usd
  ) AS billed_reconciliation_delta_usd,
  CASE
    WHEN has_unpriced_modeled OR focus_row_count = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(focus_billed_cost_usd) <= 1e-9 AND ABS(modeled_three_pool_usd) <= 1e-9 THEN 0.0
    WHEN ABS(focus_billed_cost_usd) <= 1e-9 THEN CAST(NULL AS FLOAT64)
    ELSE 100.0 * SAFE_DIVIDE(modeled_three_pool_usd - focus_billed_cost_usd, focus_billed_cost_usd)
  END AS billed_reconciliation_delta_pct,
  CASE
    WHEN has_unpriced_modeled THEN 'UNPRICED_MODELED_SPEND'
    WHEN is_unmapped_subscription AND focus_row_count > 0 THEN 'UNMAPPED_SUBSCRIPTION_SPEND'
    WHEN focus_row_count = 0 THEN 'NO_BILLING_DATA'
    WHEN modeled_row_count = 0 AND ABS(focus_effective_cost_usd) > 1e-9 THEN 'UNMODELED_BILLING_SPEND'
    WHEN ABS(focus_effective_cost_usd) <= 1e-9 AND ABS(modeled_three_pool_usd) <= 1e-9 THEN 'RECONCILED'
    WHEN ABS(focus_effective_cost_usd) <= 1e-9 THEN 'DRIFT_ALERT'
    WHEN ABS(100.0 * SAFE_DIVIDE(modeled_three_pool_usd - focus_effective_cost_usd, focus_effective_cost_usd)) <= 2.0
      THEN 'RECONCILED'
    ELSE 'DRIFT_ALERT'
  END AS reconciliation_status
FROM joined;

CREATE OR REPLACE VIEW `agent_eval.v_focus_billing_region_summary` AS
WITH regional AS (
  SELECT
    source_region,
    billing_date,
    COUNTIF(NOT is_unmapped_subscription AND modeled_row_count > 0) AS mapped_app_count,
    SUM(IF(is_unmapped_subscription, focus_row_count, 0)) AS unmapped_subscription_row_count,
    SUM(IF(is_unmapped_subscription, focus_effective_cost_usd, 0.0)) AS unmapped_subscription_effective_usd,
    SUM(modeled_row_count) AS modeled_row_count,
    SUM(focus_row_count) AS focus_row_count,
    COUNTIF(modeled_row_count > 0 AND modeled_three_pool_usd IS NULL) > 0 AS has_unpriced_modeled,
    SUM(modeled_pt_committed_usd) AS modeled_pt_committed_usd,
    IF(
      COUNTIF(modeled_row_count > 0 AND modeled_paygo_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(COALESCE(modeled_paygo_usd, 0.0))
    ) AS modeled_paygo_usd,
    IF(
      COUNTIF(modeled_row_count > 0 AND modeled_three_pool_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(COALESCE(modeled_three_pool_usd, 0.0))
    ) AS modeled_three_pool_usd,
    IF(
      COUNTIF(modeled_row_count > 0 AND modeled_list_equivalent_usd IS NULL) > 0,
      CAST(NULL AS FLOAT64),
      SUM(COALESCE(modeled_list_equivalent_usd, 0.0))
    ) AS modeled_list_equivalent_usd,
    SUM(focus_effective_cost_usd) AS focus_effective_cost_usd,
    SUM(focus_billed_cost_usd) AS focus_billed_cost_usd,
    SUM(focus_list_cost_usd) AS focus_list_cost_usd,
    SUM(focus_unused_commitment_usd) AS focus_unused_commitment_usd,
    SUM(focus_tax_usd) AS focus_tax_usd
  FROM `agent_eval.v_focus_billing_reconciliation`
  GROUP BY 1, 2
)
SELECT
  source_region,
  billing_date,
  mapped_app_count,
  unmapped_subscription_row_count,
  unmapped_subscription_effective_usd,
  modeled_pt_committed_usd,
  modeled_paygo_usd,
  modeled_three_pool_usd,
  modeled_list_equivalent_usd,
  focus_effective_cost_usd,
  focus_billed_cost_usd,
  focus_list_cost_usd,
  focus_unused_commitment_usd,
  focus_tax_usd,
  IF(
    has_unpriced_modeled OR focus_row_count = 0,
    CAST(NULL AS FLOAT64),
    modeled_three_pool_usd - focus_effective_cost_usd
  ) AS effective_reconciliation_delta_usd,
  CASE
    WHEN has_unpriced_modeled OR focus_row_count = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(focus_effective_cost_usd) <= 1e-9 AND ABS(modeled_three_pool_usd) <= 1e-9 THEN 0.0
    WHEN ABS(focus_effective_cost_usd) <= 1e-9 THEN CAST(NULL AS FLOAT64)
    ELSE 100.0 * SAFE_DIVIDE(modeled_three_pool_usd - focus_effective_cost_usd, focus_effective_cost_usd)
  END AS effective_reconciliation_delta_pct,
  CASE
    WHEN has_unpriced_modeled OR focus_row_count = 0 THEN CAST(NULL AS FLOAT64)
    WHEN ABS(focus_billed_cost_usd) <= 1e-9 AND ABS(modeled_three_pool_usd) <= 1e-9 THEN 0.0
    WHEN ABS(focus_billed_cost_usd) <= 1e-9 THEN CAST(NULL AS FLOAT64)
    ELSE 100.0 * SAFE_DIVIDE(modeled_three_pool_usd - focus_billed_cost_usd, focus_billed_cost_usd)
  END AS billed_reconciliation_delta_pct,
  CASE
    WHEN has_unpriced_modeled THEN 'UNPRICED_MODELED_SPEND'
    WHEN focus_row_count = 0 THEN 'NO_BILLING_DATA'
    WHEN modeled_row_count = 0 AND ABS(focus_effective_cost_usd) > 1e-9 THEN 'UNMODELED_BILLING_SPEND'
    WHEN ABS(focus_effective_cost_usd) <= 1e-9 AND ABS(modeled_three_pool_usd) <= 1e-9 THEN 'RECONCILED'
    WHEN ABS(focus_effective_cost_usd) <= 1e-9 THEN 'DRIFT_ALERT'
    WHEN ABS(100.0 * SAFE_DIVIDE(modeled_three_pool_usd - focus_effective_cost_usd, focus_effective_cost_usd)) <= 2.0
      THEN 'RECONCILED'
    ELSE 'DRIFT_ALERT'
  END AS reconciliation_status
FROM regional;
