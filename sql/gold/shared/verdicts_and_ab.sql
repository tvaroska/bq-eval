-- Gold Step 3: Text-Free Verdict Adapter, Paired A/B & Case-ID Comparisons, and Clause-Scoped Policy NFR Gate (`ADR-048`, `ADR-049`, `ADR-055`, `ADR-056`, `ADR-057`).
-- In-region `eval_results` table DDL lives in `sql/gold/regional/ddl.sql`.

CREATE OR REPLACE VIEW `agent_eval.v_eval_verdicts_text_free` AS
SELECT
  ${VERDICTS_SOURCE_REGION_EXPR} AS source_region,
  eval_id,
  eval_run_id,
  trace_id,
  outcome_id,
  apphub_application_id,
  rubric_id,
  rubric_version,
  judge_model,
  judge_model_snapshot_id,
  judge_prompt_sha256,
  seed,
  sampling_stratum,
  rule0_pass,
  ordinal_score,
  binary_pass,
  judge_status,
  judge_input_tokens,
  judge_output_tokens,
  judge_thinking_tokens,
  case_id,
  shadow_of_trace_id,
  experiment_id,
  variant_id,
  eval_split,
  policy_sha256,
  amended_clause_ids,
  target_clause_id,
  is_synthetic,
  evaluated_at
FROM `${VERDICTS_SOURCE_RELATION}`;

CREATE OR REPLACE VIEW `agent_eval.v_step3_eval_runs` AS
WITH normalized_results AS (
  SELECT
    e.source_region,
    e.eval_id,
    COALESCE(e.eval_run_id, FORMAT_TIMESTAMP('%Y-%m-%d', e.evaluated_at)) AS eval_run_id,
    e.trace_id,
    e.apphub_application_id,
    e.rubric_id,
    e.judge_model,
    e.sampling_stratum,
    e.rule0_pass,
    e.binary_pass,
    COALESCE(e.judge_status, IF(e.binary_pass IS NULL, 'REJECTED', 'SCORED')) AS judge_status,
    COALESCE(e.is_synthetic, FALSE) AS is_synthetic,
    e.evaluated_at
  FROM `agent_eval.v_eval_verdicts_text_free` AS e
),
deduped_results AS (
  SELECT *
  FROM normalized_results
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_region, eval_run_id, trace_id, rubric_id
    ORDER BY IF(judge_status = 'SCORED', 0, 1) ASC, evaluated_at DESC, eval_id DESC
  ) = 1
)
SELECT
  e.source_region,
  e.eval_run_id,
  e.apphub_application_id,
  e.rubric_id,
  e.judge_model,
  e.sampling_stratum,
  COUNTIF(e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL) AS evaluated_traces,
  COUNTIF(e.judge_status != 'SCORED' OR e.binary_pass IS NULL) AS rejected_traces,
  COUNTIF(e.is_synthetic) AS synthetic_traces,
  AVG(CASE WHEN e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL THEN IF(e.rule0_pass, 1.0, 0.0) END) AS step1_pass_rate,
  AVG(CASE WHEN e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL THEN IF(e.binary_pass, 1.0, 0.0) END) AS rubric_pass_rate,
  AVG(CASE WHEN e.judge_status = 'SCORED' AND e.binary_pass IS NOT NULL THEN IF(e.rule0_pass AND e.binary_pass, 1.0, 0.0) END) AS verified_outcome_rate,
  MIN(e.evaluated_at) AS started_at,
  MAX(e.evaluated_at) AS completed_at
FROM deduped_results AS e
GROUP BY
  e.source_region,
  e.eval_run_id,
  e.apphub_application_id,
  e.rubric_id,
  e.judge_model,
  e.sampling_stratum;

CREATE OR REPLACE VIEW `agent_eval.v_step3_paired_run_comparison` AS
WITH normalized_results AS (
  SELECT
    e.source_region,
    e.eval_id,
    COALESCE(e.eval_run_id, FORMAT_TIMESTAMP('%Y-%m-%d', e.evaluated_at)) AS eval_run_id,
    e.apphub_application_id,
    e.rubric_id,
    e.trace_id,
    COALESCE(e.shadow_of_trace_id, e.case_id, e.trace_id) AS pair_key,
    e.experiment_id,
    e.variant_id,
    e.eval_split,
    e.ordinal_score,
    e.binary_pass,
    COALESCE(e.judge_status, 'SCORED') AS judge_status,
    (COALESCE(e.judge_status, 'SCORED') = 'SCORED' AND e.binary_pass IS NOT NULL) AS is_scored,
    e.policy_sha256,
    e.amended_clause_ids,
    e.target_clause_id,
    e.evaluated_at
  FROM `agent_eval.v_eval_verdicts_text_free` AS e
  WHERE NOT COALESCE(e.is_synthetic, FALSE)
),
deduped_results AS (
  SELECT *
  FROM normalized_results
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY source_region, apphub_application_id, eval_run_id, pair_key, rubric_id
    ORDER BY evaluated_at DESC, eval_id DESC
  ) = 1
),
run_starts AS (
  SELECT
    source_region,
    apphub_application_id,
    rubric_id,
    eval_run_id,
    MIN(evaluated_at) AS run_started_at
  FROM deduped_results
  GROUP BY source_region, apphub_application_id, rubric_id, eval_run_id
),
run_pairs AS (
  SELECT DISTINCT
    b.source_region,
    b.apphub_application_id,
    b.rubric_id,
    b.eval_run_id AS baseline_run_id,
    c.eval_run_id AS candidate_run_id
  FROM deduped_results AS b
  INNER JOIN run_starts AS bs
    ON b.source_region = bs.source_region
    AND b.apphub_application_id = bs.apphub_application_id
    AND b.rubric_id = bs.rubric_id
    AND b.eval_run_id = bs.eval_run_id
  INNER JOIN deduped_results AS c
    ON b.source_region = c.source_region
    AND b.apphub_application_id = c.apphub_application_id
    AND b.rubric_id = c.rubric_id
    AND b.eval_run_id != c.eval_run_id
    AND (
      b.pair_key = c.pair_key
      OR (b.experiment_id IS NOT NULL AND b.experiment_id = c.experiment_id)
    )
  INNER JOIN run_starts AS cs
    ON c.source_region = cs.source_region
    AND c.apphub_application_id = cs.apphub_application_id
    AND c.rubric_id = cs.rubric_id
    AND c.eval_run_id = cs.eval_run_id
  WHERE b.is_scored
    AND (
      bs.run_started_at < cs.run_started_at
      OR (
        bs.run_started_at = cs.run_started_at
        AND b.eval_run_id < c.eval_run_id
      )
    )
)
SELECT
  base.source_region,
  base.apphub_application_id,
  base.rubric_id,
  rp.baseline_run_id,
  rp.candidate_run_id,
  base.trace_id,
  cand.trace_id AS candidate_trace_id,
  base.pair_key,
  COALESCE(cand.experiment_id, base.experiment_id) AS experiment_id,
  cand.variant_id AS candidate_variant_id,
  COALESCE(cand.eval_split, base.eval_split) AS eval_split,
  COALESCE(cand.target_clause_id, base.target_clause_id) AS target_clause_id,
  base.policy_sha256 AS baseline_policy_sha256,
  cand.policy_sha256 AS candidate_policy_sha256,
  (cand.trace_id IS NOT NULL AND base.policy_sha256 IS DISTINCT FROM cand.policy_sha256) AS policy_changed,
  cand.amended_clause_ids,
  (
    cand.trace_id IS NOT NULL
    AND (base.policy_sha256 IS DISTINCT FROM cand.policy_sha256)
    AND COALESCE(cand.target_clause_id, base.target_clause_id) IS NOT NULL
    AND STRPOS(
      CONCAT(',', REPLACE(COALESCE(cand.amended_clause_ids, ''), ' ', ''), ','),
      CONCAT(',', COALESCE(cand.target_clause_id, base.target_clause_id), ',')
    ) > 0
  ) AS is_clause_amended,
  base.ordinal_score AS baseline_score,
  IF(COALESCE(cand.is_scored, FALSE), cand.ordinal_score, CAST(NULL AS INT64)) AS candidate_score,
  base.binary_pass AS baseline_pass,
  IF(COALESCE(cand.is_scored, FALSE), cand.binary_pass, CAST(NULL AS BOOL)) AS candidate_pass,
  cand.judge_status AS candidate_judge_status,
  (cand.trace_id IS NULL OR NOT COALESCE(cand.is_scored, FALSE)) AS candidate_missing_or_unscored,
  (base.binary_pass AND COALESCE(cand.is_scored, FALSE) AND NOT cand.binary_pass) AS is_negative_flip,
  (
    base.binary_pass
    AND COALESCE(cand.is_scored, FALSE)
    AND NOT cand.binary_pass
    AND NOT (
      (base.policy_sha256 IS DISTINCT FROM cand.policy_sha256)
      AND COALESCE(cand.target_clause_id, base.target_clause_id) IS NOT NULL
      AND STRPOS(
        CONCAT(',', REPLACE(COALESCE(cand.amended_clause_ids, ''), ' ', ''), ','),
        CONCAT(',', COALESCE(cand.target_clause_id, base.target_clause_id), ',')
      ) > 0
    )
  ) AS is_unamended_negative_flip,
  (NOT base.binary_pass AND COALESCE(cand.is_scored, FALSE) AND cand.binary_pass) AS is_positive_flip
FROM run_pairs AS rp
INNER JOIN deduped_results AS base
  ON base.source_region = rp.source_region
  AND base.apphub_application_id = rp.apphub_application_id
  AND base.rubric_id = rp.rubric_id
  AND base.eval_run_id = rp.baseline_run_id
  AND base.is_scored
LEFT JOIN deduped_results AS cand
  ON cand.source_region = rp.source_region
  AND cand.apphub_application_id = rp.apphub_application_id
  AND cand.rubric_id = rp.rubric_id
  AND cand.eval_run_id = rp.candidate_run_id
  AND cand.pair_key = base.pair_key;

CREATE OR REPLACE VIEW `agent_eval.v_step3_policy_nfr_gate` AS
SELECT
  source_region,
  apphub_application_id,
  rubric_id,
  baseline_run_id,
  candidate_run_id,
  COUNTIF(NOT candidate_missing_or_unscored) AS paired_traces,
  COUNT(*) AS baseline_total_traces,
  COUNTIF(candidate_missing_or_unscored) AS missing_or_unscored_candidates,
  COUNTIF(baseline_pass) AS baseline_passing_traces,
  COUNTIF(is_negative_flip) AS total_negative_flips,
  COUNTIF(is_unamended_negative_flip) AS unamended_negative_flips,
  COUNTIF(is_negative_flip AND is_clause_amended) AS amended_clause_flips,
  COUNTIF(is_positive_flip) AS positive_flips,
  COALESCE(
    SAFE_DIVIDE(
      COUNTIF(is_unamended_negative_flip),
      NULLIF(COUNTIF(baseline_pass AND NOT is_clause_amended AND NOT candidate_missing_or_unscored), 0)
    ),
    0.0
  ) AS unamended_nfr,
  (
    COUNTIF(is_unamended_negative_flip) = 0
    AND COUNTIF(candidate_missing_or_unscored) = 0
  ) AS passes_nfr_gate
FROM `agent_eval.v_step3_paired_run_comparison`
GROUP BY
  source_region,
  apphub_application_id,
  rubric_id,
  baseline_run_id,
  candidate_run_id;
