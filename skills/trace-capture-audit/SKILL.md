---
name: trace-capture-audit
description: Audits canonical BigQuery trace capture deduplication and stratified judge readiness before computing Rogan-Gladen calibrated pass rates and Cost per Verified Outcome.
license: Apache-2.0
---

# Trace Capture Audit (`trace-capture-audit`)

Verifies that duplicate out-of-band trajectory captures rank `status = 'ingested'` ahead of partial `pending` flushes (`created_at ASC, capture_id ASC` tie-break) and pre-group `defect_occurrences` by `trace_id` before left-joining canonical captures so multi-defect traces never inflate capture counts.
