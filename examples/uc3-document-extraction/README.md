# Example: Use Case 3 — High-Volume Document Extraction

> End-to-end documentation blueprint composing [Use Case 3](../../specs/use-cases/document-extraction.md) across batch/gateway-ingested PDF pipelines (`up to 250 pages`), two-model escalation cascades, `> 200K` long-context cliff tracking, `FLEX`-vs-off-peak PT cost arbitrage, and confidence calibration. **Status:** documentation walkthrough only (no runnable extraction pipeline ships inside this folder).

## 1. Topology & Flow

- **Workload pattern:** High-volume structured extraction (`RL-3` / `RL-4`) where total cost (`primary + escalation + eval`) is the primary constraint; primary cheap model handles the volume and escalates to a stronger model on failure or low confidence.
- **Scale rules:** Large attachments stay in object storage (`media_uris` or pre-signed Gateway Inline-Artifact URLs); heavy Shape-3 runs mandate BigLake Connections + Hive date/hour partitions + micro-batched Parquet/Iceberg (`open-questions.md` rejects unpruned `_FILE_NAME` joins).

```mermaid
flowchart LR
  PDF["PDFs (2–250p via media_uris / Gateway Port)"] --> Prim["Primary Extractor (FLEX / Off-Peak PT)"]
  Prim -->|"Failure / low_confidence"| Esc["Stronger Escalation Model"]
  Prim --> Bronze["Bronze (OTel Shape 3 + Batch Adapter Port)"]
  Esc --> Bronze
  Bronze --> SilverGold["Silver (traces, model_calls, outcomes) -> Local Judges & Gold (>200K cliff, CPVO)"]
```

## 2. Bronze Configuration (`presets/` & Open Ports)

| Surface | Target Reference | Required Configuration & Attributes |
|---|---|---|
| Agent & Batch adapters | [`adk-2.14`](../../presets/agents/README.md), [`langgraph`](../../presets/agents/README.md), or Batch API Bronze Adapter ([use-cases/document-extraction.md](../../specs/use-cases/document-extraction.md)) | Emit `bq_eval.document.page_count`, `bq_eval.document.bytes`, `bq_eval.attachment_sha256`, `bq_eval.serving_tier` (`FLEX` or off-peak PT), `bq_eval.model_confidence`, `bq_eval.cascade_tier` (`primary \| escalation`), `bq_eval.escalation_reason` (`failure \| low_confidence`), and optional `outcome.parent_id` for downstream track chaining. |
| Large payloads | [`bq_eval/upload/engine/hook.py`](../../bq_eval/upload/engine/hook.py) & Shape 3 ([shapes.md](../../specs/shapes.md)) | Persist prompts, schemas, and extracted JSON outputs in Hive-partitioned (`dt=YYYY-MM-DD/hr=HH/`) BigLake storage without copying PDFs; reference input files via `media_uris`. |
| Model catalog & tiers | [`sql/gold/shared/pricing_seed.sql`](../../sql/gold/shared/pricing_seed.sql) | Include long-context SKU thresholds (`200,000` tokens on `input + cache_read`) and `0.5x` `flex_paygo_multiplier` pricing. |

## 3. Silver Tables Read

- [`sql/silver/model_calls.sql`](../../sql/silver/model_calls.sql): per-attempt `model_confidence`, `cascade_tier`, `escalation_reason`, `serving_tier`, and input/cached/output/thinking tokens for `> 200K` cliff classification.
- [`sql/silver/traces.sql`](../../sql/silver/traces.sql) & [`sql/silver/outcomes.sql`](../../sql/silver/outcomes.sql): rolls up `page_count`, `document_bytes`, `final_model_confidence`, worst-chunk **`min_model_confidence`**, and `outcome.parent_id` linkage.

## 4. Gold Add-On Pipeline & Key Checks

- **`> 200K` cliff & `FLEX` pricing ([`cost_views.sql`](../../sql/gold/regional/cost_views.sql)):** `gold_call_costs` triggers long-context multipliers (`2.0x` input / `7.5x` burndown output above `200,000` on `input_tokens + cache_read_tokens`) per attempt and applies the `0.5x` `FLEX` factor; `m16_live_cloud_proof.json` verified a `200.58x` unconfounded cliff jump live on BigQuery (`gemini-3.8-flash`).
- **Domain rubrics & paired trials ([`rubrics.csv`](../../sql/gold/shared/rubrics.csv), [`outcome_adapters.sql`](../../sql/gold/regional/outcome_adapters.sql)):** Includes `kyc_policy_compliance_4pt_v1`, `rfp_quote_completeness_4pt_v1`, `contradiction_grounding_4pt_v1`, and `escalation_policy_4pt_v1`, plus `case_id` pairing for cheaper-model trials.

## 5. Current Implementation Status vs. Target Walkthrough

| Layer | Implemented in `bq-eval` Today | Missing / Pending Before End-to-End Execution |
|---|---|---|
| **Bronze / Fixtures** | `recorded_shape3/` raw OTLP 3-span probe; `m16_live_cloud_proof.json` cliff proof; `m2_live_receipt.json` KYC/RFP cohort replay | Production Parquet `StorageWriter` (`hook.py:213-217` raises `ValueError` on `upload_format='parquet'`); Vertex Batch API recorded trace adapter; live 250-page noisy PDF traces |
| **Silver / Gold** | `> 200K` cliff pricing, `0.5x` `FLEX` SKU math, Silver `min_model_confidence` & `cascade_tier`, KYC/RFP rubrics | Gold SQL for ECE confidence calibration, confidence-gated human review escalation queues, `FLEX`-vs-idle-PT arbitrage views, `outcome.parent_id` cascade rollups, and page-band `CPVO` breakdowns |
| **Live Calibration** | Offline `m2-live` demo (`examples/run_showcase_demo.py`) | Blind dual-human SME sheets (`0` collected) and live confidence-threshold sweep results |
