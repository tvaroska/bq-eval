---
type: reference
related:
  - "gold.md"
  - "capacity.md"
  - "silver.md"
  - "open-questions.md"
tags: [bq-eval, calibration, finops, thresholds]
---

# Thresholds and Operational Constants

> Rationale and derivation for hardcoded calibration, sampling, windowing, and FinOps constants across `bq-eval`. Remaining unrecorded SQL-only defaults and SCD-2 validity windows for `workload_thresholds` stay tracked in [open-questions.md](open-questions.md).

## 1. Human Calibration Sample Floors (`n = 100` vs. `n = 10`)

Defined in `bq_eval/core/engine/calibration.py` (`MIN_RL1_CALIBRATED_SAMPLES = 100` for regulated `RL-1`/`RL-2` and unknown apps per `ADR-078`, `MIN_CALIBRATED_JUDGED_SAMPLES = 10` for `RL-3`..`RL-5`, `MIN_CALIBRATED_REF_PER_CLASS = 5`) and enforced in [gold.md](gold.md):

1. **Minority-class floor (`>= 5` positive and `>= 5` negative human labels):** Estimating judge sensitivity ($Se$) and specificity ($Sp$) without degenerate variance requires at least `5` human-labeled positives and `5` human-labeled negatives. At a `95%` pass rate (`5%` failures), `n = 100` is the exact minimum random sample yielding an expected `5` negative cases; smaller random samples (for example `n = 50`, expected `2.5` negatives) fail closed.
2. **$1/\sqrt{n}$ confidence-interval knee:** Even at `100,000` production traces, Rogan-Gladen + Lang-Reiczigel 95% confidence interval width is bottlenecked by the human calibration sample size rather than production volume. Measured via `rogan_gladen_calibrate` at $Se = Sp = 0.90$, $p_{\text{obs}} = 0.85$:

| Human pairs (`n`) | 50/50 split CI width | 80/20 split CI width | 90/10 split CI width | 95/5 split CI width |
|---|---|---|---|---|
| `10` | `55.7 pp` (`[44.3%, 100%]`) | Fails (`< 5` neg) | Fails (`< 5` neg) | Fails (`< 5` neg) |
| `30` | `19.1 pp` | `22.1 pp` | Fails (`< 5` neg) | Fails (`< 5` neg) |
| `50` | `15.7 pp` | `16.1 pp` | `18.7 pp` | Fails (`< 5` neg) |
| **`100`** | **`13.9 pp`** | **`13.3 pp`** | **`13.9 pp`** | **`18.8 pp`** |
| `200` | `12.0 pp` | `11.3 pp` | `11.2 pp` | `11.7 pp` |
| `400` | `10.0 pp` | `8.0 pp` | `7.7 pp` | `7.9 pp` |

3. **Cost vs. precision knee and stratification requirement:** Raising `n` from `10` to `100` cuts uncertainty by roughly `4x` (~1–2 SME person-days per rubric). Doubling from `100` to `200` doubles human review labor for roughly `2 pp` tighter CIs at an 80/20 split. Under `95/5` class imbalance, even `n = 100` widens to `18.8 pp` (and wider if $Sp$ drops), making stratified oversampling of suspected failures essential alongside `n = 100`.
4. **Tiered application (`ADR-040`, `ADR-078`):** Regulated `RL-1` and `RL-2` (plus any unknown or unregistered application, failing closed per `ADR-040`) enforce `n >= 100` paired SME cases and judged traces across SQL, Python calibration, and summary contracts. Lower non-regulated tiers (`RL-3`..`RL-5`) keep a code floor of `n >= 10` so non-regulated workflows can run smoke calibration, noting that `n = 10` produces `23–100 pp` intervals and fails the minority-class check whenever pass rates exceed `50%`.

## 2. Calibration Agreement and Numerical Guards

| Constant | Default | Source | Rationale |
|---|---|---|---|
| Ordinal `AC2` floor (`RL-1`, `RL-2`, unknown) | `>= 0.85` | `calibration.py` | High-consequence and regulated tiers require strong quadratic-weighted agreement across both `SME-vs-SME` and `judge-vs-SME`. |
| Ordinal `AC2` floor (`RL-3`, `RL-3a`, `RL-3b`) | `>= 0.80` | `calibration.py` | Moderate-risk operational workloads balance calibration rigor with rubric subjectivity. |
| Ordinal `AC2` floor (`RL-4`, `RL-5`) | `>= 0.75` | `calibration.py` | Lower-risk / internal workloads allow broader ordinal variance while still rejecting uncalibrated judges. |
| Binary cut-point agreement (`score >= 3`) | `>= 0.85` | `calibration.py` | Quadratic-weighted `AC2` grants partial credit to adjacent scores (`2` vs. `3`); a separate binary cut-point gate prevents threshold-flipping judges from passing calibration. |
| Youden's $J$ / Wilson $J'$ guard | `> 1e-6` | `calibration.py` | Guards Rogan-Gladen prevalence division against zero-signal or inverted autoraters ($Se + Sp \le 1$) where $(p_{\text{obs}} + Sp - 1) / J$ diverges. |

## 3. Sampling and Judge ROI Constants

| Constant | Default | Source | Rationale |
|---|---|---|---|
| Error / SLA tail sample rate | `3%` (`100%` judged) | `bq_eval/finops/engine/spend.py` | Audits every failing, slow, throttled, escalated, or `thumbs_down` trace so tail regressions are never missed by uniform sampling. |
| Passing baseline canary rate | `5%` of remaining `97%` | `bq_eval/finops/engine/spend.py` | Combined `7.85%` (`0.03 + 0.05 * 0.97`) total judge rate detects silent quality drift on passing traffic while cutting gross judge tokens by `21.5%` vs. a `10%` baseline (and `92.2%` vs. `100%` naive judging). |
| Illustrative judge cost per trace | `$0.0025` (`$2.50 / 1K`) | `bq_eval/finops/engine/spend.py` | Standardized unit benchmark for relative funnel comparisons; excludes BigQuery scan compute and human SME labor. |
| Target prefix-cache hit ratio | `0.75` | `bq_eval/finops/engine/spend.py` | Operational threshold for stable shared system-prompt prefixes before flagging `1/N` cache dilution. |

## 4. Operational Windows and Staleness Limits

| Constant | Default | Source | Rationale |
|---|---|---|---|
| Settle time / batch cadence | `>= 5m` | `specs/gold.md`, `open-questions.md` | Clears measured Cloud Trace OTLP arrival skew (`13.8s–21.6s`) and `p99` multi-turn trace duration (`54.1s`; max observed `406s`) while preserving the post-hoc detective boundary. |
| Query read margin | `60m` | `specs/open-questions.md` (`ADR-035`) | Captures multi-turn traces spanning window boundaries without breaking BigQuery partition pruning (`37x` scan reduction vs. unpruned filters). |
| Gold rolling lookback | `720h` (`30d`) | `specs/gold.md` | Bounds warehouse-cost (`INFORMATION_SCHEMA.JOBS`) joins and SLA rollups to one monthly billing and governance cycle. |
| Hand-off staleness threshold | `120m` | `specs/gold.md` (`ADR-068`) | Marks regional hand-off `STALLED` after two missed hourly staging/transfer cycles, avoiding false alarms from routine batch jitter. |
| Capacity export contiguous grid cap | `8,784h` (`720h` / `30d` default) | `chargeback.py` (`ADR-082`) | Supports multi-week and annual capacity residual-schedule exports across `bq-eval` and sibling `capacity` while failing loudly above `8,784h` rather than silently truncating. |

## 5. FinOps, Capacity, and Pricing Constants

| Constant | Default | Source | Rationale |
|---|---|---|---|
| Off-peak PT safety headroom | `0.85` (`15%` reserve) | `chargeback_three_pool.py` | Caps off-peak backfill scavenging at `85%` of idle Provisioned Throughput so unexpected revenue traffic spikes retain `15%` burst headroom. |
| Long-context pricing cliff | `> 200,000` tokens (`input + cache_read`) | `sql/gold/shared/pricing_seed.sql` | Matches provider list-rate and burndown step-functions: `2x` input / `3.75x` output USD, and `2x` input / `7.5x` output PT burndown (vs. `4.0x` standard output, a `1.875x` output burndown jump). |
| Priority / Deferred / Off-Peak / legacy Flex PayGo multipliers | `1.8x` / `0.5x` | `sql/gold/shared/pricing_seed.sql` | Mirrors provider Priority PayGo spillover premium (`1.8x`) and Deferred/Off-Peak/legacy Flex discount (`0.5x`) in SKU seed defaults (`ADR-079`). |
| Gemini 4 cache-write TTL surcharge | `1.25x` input (effective `2027-01-12`) | `pricing.py`, `pricing_seed.sql` | Matches effective-dated Gemini 4 (`gemini-4-argon`, `gemini-4-carbon`, `gemini-4-neon`, `gemini-4-hydrogen`) 5m TTL cache-write pricing (`1.0x` pre-cutover -> `1.25x` from `2027-01-12`; `ADR-079`). |
| Minimum prompt-cache prefix | `1,024` (Flash / Sonnet) · `2,048` (Opus) · `4,096` (Gemini 4 family) | `sql/gold/shared/pricing_seed.sql` | Provider-enforced minimum token counts below which implicit/explicit prompt caching does not activate. |
| Operational alert fallbacks (`max_tool_calls = 8`, `>= 1.0%` HTTP 429, `<= 2.0%` billing drift) | Per-workload override recommended | `sql/gold/`, `open-questions.md` | Conservative default circuit-breakers when `workload_thresholds` has no app-specific row; calibrate per workload after collecting live baseline distributions. |
