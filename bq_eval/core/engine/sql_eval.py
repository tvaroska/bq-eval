"""Gold BigQuery SQL Evaluation Builders (`AI.GENERATE_TABLE` & Preview `AI.EVALUATE_AGENT`) on Silver."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass

from bq_eval.core.contract.pricing import MANAGED_EVALUATE_AGENT_METRICS
from bq_eval.core.contract.rubrics import CANONICAL_RUBRICS, build_autorater_system_prompt
from bq_eval.core.engine.judge_multi import (
    MultiRubricJudgeConfig,
    build_ai_generate_table_multi_rubric_judge_sql,
    build_candidate_traces_with_sql,
    build_combined_autorater_system_prompt,
    escape_googlesql_string_literal,
    escape_sql_xml_expr,
    validate_canary_pct,
    validate_common_judge_args,
    validate_run_id,
    validate_sql_identifier,
)
from bq_eval.core.engine.sql_text import split_sql_statements

__all__ = [
    "OUTCOME_BINDING_HUB",
    "OUTCOME_BINDING_LIVE",
    "OUTCOME_BINDING_STAGED",
    "SUMMARY_BINDING_HUB",
    "SUMMARY_BINDING_HUB_ALIAS",
    "SUMMARY_BINDING_LIVE",
    "SUMMARY_BINDING_STAGED",
    "MultiRubricJudgeConfig",
    "OutcomeRollupBinding",
    "SummaryViewBinding",
    "build_ai_evaluate_agent_sql",
    "build_ai_generate_table_judge_sql",
    "build_ai_generate_table_multi_rubric_judge_sql",
    "build_combined_autorater_system_prompt",
    "outcome_rollup_placeholders",
    "render_calibrated_summary_sql",
    "render_outcome_rollup_sql_variants",
    "summary_bindings_for_mode",
    "summary_placeholders",
    "validate_sql_identifier",
]

_escape_sql_xml_expr = escape_sql_xml_expr


def build_ai_generate_table_judge_sql(  # noqa: PLR0913
    project_id: str,
    dataset_id: str = "agent_eval",
    rubric_id: str = "groundedness_4pt_v1",
    canary_sample_pct: int = 5,
    run_id: str | None = None,
    judge_model: str | None = None,
    include_rule0_failures: bool = False,
    policy_sha256: str | None = None,
    amended_clause_ids: Sequence[str] | None = None,
    *,
    silver_restricted_dataset: str = "silver_restricted",
    silver_ref_dataset: str = "silver_ref",
    seed: int = 42,
    canary_salt: str | None = None,
    judge_model_snapshot_id: str | None = None,
    rubric_version: str = "1.0",
    include_healthy_slow_in_tail: bool = True,
    dedup_equivalence_clusters: bool = False,
    gold_lookback_hours: int = 720,
    failure_first_sampling: bool = False,
    source_region: str | None = None,
) -> str:
    """Build deterministic Gold `AI.GENERATE_TABLE` SQL query over Silver `trace_payloads`."""
    common = validate_common_judge_args(
        MultiRubricJudgeConfig(
            project_id=project_id,
            rubric_ids=(rubric_id,),
            dataset_id=dataset_id,
            canary_sample_pct=canary_sample_pct,
            run_id=run_id,
            judge_model=judge_model,
            include_rule0_failures=include_rule0_failures,
            policy_sha256=policy_sha256,
            amended_clause_ids=amended_clause_ids,
            silver_restricted_dataset=silver_restricted_dataset,
            silver_ref_dataset=silver_ref_dataset,
            seed=seed,
            canary_salt=canary_salt,
            judge_model_snapshot_id=judge_model_snapshot_id,
            rubric_version=rubric_version,
            include_healthy_slow_in_tail=include_healthy_slow_in_tail,
            dedup_equivalence_clusters=dedup_equivalence_clusters,
            gold_lookback_hours=gold_lookback_hours,
            failure_first_sampling=failure_first_sampling,
            source_region=source_region,
        )
    )
    rubric = CANONICAL_RUBRICS[rubric_id]
    effective_rubric = (
        rubric
        if common.selected_model == rubric.judge_model
        else rubric.model_copy(update={"judge_model": common.selected_model})
    )
    raw_system_prompt = build_autorater_system_prompt(effective_rubric)
    prompt_sha256 = hashlib.sha256(raw_system_prompt.encode("utf-8")).hexdigest()
    system_prompt = escape_googlesql_string_literal(raw_system_prompt)

    eval_run_col = f"  '{common.valid_run_id}' AS eval_run_id,\n" if common.valid_run_id else ""
    policy_sha_expr = (
        f"'{common.valid_policy_sha256}'" if common.valid_policy_sha256 else "CAST(NULL AS STRING)"
    )
    amended_expr = (
        f"'{common.valid_clauses_csv}'" if common.valid_clauses_csv else "CAST(NULL AS STRING)"
    )
    with_cte = build_candidate_traces_with_sql(
        common,
        system_prompt=system_prompt,
        canary_sample_pct=canary_sample_pct,
        include_rule0_failures=include_rule0_failures,
        include_healthy_slow_in_tail=include_healthy_slow_in_tail,
    )
    return f"""-- Gold Stratified AI.GENERATE_TABLE Judge Execution ({rubric.rubric_id})
{with_cte}
SELECT
  GENERATE_UUID() AS eval_id,
{eval_run_col}  trace_id,
  outcome_id,
  apphub_application_id,
  '{rubric.rubric_id}' AS rubric_id,
  '{common.valid_rubric_ver}' AS rubric_version,
  '{common.selected_model}' AS judge_model,
  {common.snapshot_id_expr} AS judge_model_snapshot_id,
  '{prompt_sha256}' AS judge_prompt_sha256,
  {seed} AS seed,
  sampling_stratum,
  rule0_pass,
  IF(
    COALESCE(status, '') = '' AND ordinal_score BETWEEN 1 AND 4,
    reasoning_trace,
    COALESCE(NULLIF(status, ''), 'INVALID_ORDINAL_SCORE')
  ) AS reasoning_trace,
  IF(
    COALESCE(status, '') = '' AND ordinal_score BETWEEN 1 AND 4,
    ordinal_score,
    CAST(NULL AS INT64)
  ) AS ordinal_score,
  IF(
    COALESCE(status, '') = '' AND ordinal_score BETWEEN 1 AND 4,
    (ordinal_score >= {rubric.passing_score}),
    CAST(NULL AS BOOL)
  ) AS binary_pass,
  IF(
    COALESCE(status, '') = '' AND ordinal_score BETWEEN 1 AND 4,
    'SCORED',
    'REJECTED'
  ) AS judge_status,
  COALESCE(
    SAFE_CAST(JSON_VALUE(full_response, '$.usageMetadata.promptTokenCount') AS INT64),
    DIV(LENGTH(prompt), 4)
  ) AS judge_input_tokens,
  COALESCE(
    SAFE_CAST(JSON_VALUE(full_response, '$.usageMetadata.candidatesTokenCount') AS INT64),
    DIV(LENGTH(COALESCE(reasoning_trace, '')), 4) + 12
  ) AS judge_output_tokens,
  COALESCE(
    SAFE_CAST(JSON_VALUE(full_response, '$.usageMetadata.thoughtsTokenCount') AS INT64),
    0
  ) AS judge_thinking_tokens,
  {policy_sha_expr} AS policy_sha256,
  {amended_expr} AS amended_clause_ids,
  FALSE AS is_synthetic,
  CURRENT_TIMESTAMP() AS evaluated_at
FROM AI.GENERATE_TABLE(
  MODEL `{common.valid_project}.{common.valid_dataset}.{common.remote_model}`,
  TABLE candidate_traces,
  STRUCT(
    'reasoning_trace STRING NOT NULL, ordinal_score INT64 NOT NULL' AS output_schema,
    '{{"generation_config": {{"temperature": 0.0, "seed": {seed}, "max_output_tokens": 2048, "thinking_config": {{"thinking_level": "LOW"}}}}}}' AS model_params
  )
);
"""  # noqa: S608


def build_ai_evaluate_agent_sql(  # noqa: PLR0913
    project_id: str,
    dataset_id: str = "agent_eval",
    eval_view: str = "v_eval_agent_turns",
    managed_metrics: Sequence[str] = (
        "tool_use_quality_v1",
        "final_response_quality_v1",
        "hallucination_v1",
        "safety_v1",
    ),
    canary_sample_pct: int = 10,
    run_id: str | None = None,
    persist_run_id: str | None = None,
    canary_salt: str | None = None,
    *,
    gold_internal_dataset: str = "agent_eval_internal",
    rubric_version: str = "1.0",
    judge_model_snapshot_id: str | None = None,
) -> str:
    """Build Preview `AI.EVALUATE_AGENT` SQL query over Silver-backed `v_eval_agent_turns`."""
    valid_project = validate_sql_identifier(project_id, "project_id", allow_hyphen=True)
    valid_dataset = validate_sql_identifier(dataset_id, "dataset_id")
    valid_internal = validate_sql_identifier(gold_internal_dataset, "gold_internal_dataset")
    valid_view = validate_sql_identifier(eval_view, "eval_view")
    if not managed_metrics:
        raise ValueError("At least one managed metric is required.")
    unknown = [m for m in managed_metrics if m not in MANAGED_EVALUATE_AGENT_METRICS]
    if unknown:
        raise ValueError(f"Unknown AI.EVALUATE_AGENT managed metric(s): {unknown}")
    validate_canary_pct(canary_sample_pct)
    valid_run_id = validate_run_id(run_id)
    valid_persist_run_id = validate_run_id(persist_run_id)
    valid_rubric_ver = validate_run_id(rubric_version) or "1.0"
    valid_snapshot_id = (
        validate_run_id(judge_model_snapshot_id) or f"ai_evaluate_agent_managed_v{valid_rubric_ver}"
    )
    valid_canary_salt = (
        validate_run_id(canary_salt) or valid_persist_run_id or valid_run_id or "default"
    )

    metrics_sql = ",\n      ".join(f"'{m}'" for m in managed_metrics)

    def _build_predicates(trace_col: str) -> list[str]:
        preds: list[str] = []
        if canary_sample_pct < 100:
            preds.append(
                f"ABS(MOD(FARM_FINGERPRINT(CONCAT('{valid_canary_salt}:', {trace_col})), 100)) < "
                f"{canary_sample_pct}"
            )
        if valid_run_id:
            preds.append(
                f"{trace_col} IN ("  # noqa: S608
                f"SELECT trace_id FROM `{valid_project}.{valid_dataset}.fleet_case_outcomes` "
                f"WHERE run_id = '{valid_run_id}' AND trace_id IS NOT NULL)"
            )
        return preds

    predicates = _build_predicates("trace_id")
    sample_clause = f"\n    WHERE {' AND '.join(predicates)}" if predicates else ""

    if valid_persist_run_id is not None:
        cand_preds = _build_predicates("cand.trace_id")
        cand_where = f"WHERE {' AND '.join(cand_preds)} AND " if cand_preds else "WHERE "
        return f"""-- Preview AI.EVALUATE_AGENT Persistence over Silver `v_eval_agent_turns` ({canary_sample_pct}% Sample)
INSERT INTO `{valid_project}.{valid_internal}.eval_results` (
  eval_id, eval_run_id, trace_id, outcome_id, apphub_application_id, rubric_id, rubric_version,
  judge_model, judge_model_snapshot_id, judge_prompt_sha256,
  sampling_stratum, rule0_pass, reasoning_trace, ordinal_score, binary_pass, judge_status,
  judge_input_tokens, judge_output_tokens, judge_thinking_tokens, is_synthetic, evaluated_at
)
WITH evaluated AS (
  SELECT
    eval_out.trace_id,
    eval_out.outcome_id,
    eval_out.apphub_application_id,
    metric_row.metric_name AS rubric_id,
    eval_out.step1_pass AS rule0_pass,
    COALESCE(metric_row.explanation, 'Managed AI.EVALUATE_AGENT preview verdict') AS reasoning_trace,
    CAST(ROUND(LEAST(4.0, GREATEST(1.0, metric_row.score * 3.0 + 1.0))) AS INT64) AS ordinal_score,
    DIV(CHAR_LENGTH(TO_JSON_STRING(eval_out.trace)), 4) AS judge_input_tokens,
    DIV(CHAR_LENGTH(COALESCE(metric_row.explanation, '')), 4) AS judge_output_tokens
  FROM AI.EVALUATE_AGENT(
    TABLE (
      SELECT cand.*
      FROM `{valid_project}.{valid_dataset}.{valid_view}` AS cand
      LEFT JOIN (
        SELECT trace_id, COUNT(DISTINCT rubric_id) AS scored_metrics
        FROM `{valid_project}.{valid_internal}.eval_results`
        WHERE eval_run_id = '{valid_persist_run_id}'
          AND rubric_id IN ({metrics_sql})
        GROUP BY trace_id
      ) AS completed
        ON cand.trace_id = completed.trace_id
      {cand_where}COALESCE(completed.scored_metrics, 0) < {len(managed_metrics)}
    ),
    trace_col => 'trace',
    managed_metrics => [
      {metrics_sql}
    ]
  ) AS eval_out,
  UNNEST(eval_out.evaluation_results) AS metric_row
  LEFT JOIN `{valid_project}.{valid_internal}.eval_results` AS existing
    ON eval_out.trace_id = existing.trace_id
    AND metric_row.metric_name = existing.rubric_id
    AND existing.eval_run_id = '{valid_persist_run_id}'
  WHERE metric_row.score IS NOT NULL
    AND existing.eval_id IS NULL
)
SELECT
  GENERATE_UUID() AS eval_id,
  '{valid_persist_run_id}' AS eval_run_id,
  trace_id,
  outcome_id,
  apphub_application_id,
  rubric_id,
  '{valid_rubric_ver}' AS rubric_version,
  'ai_evaluate_agent_managed' AS judge_model,
  '{valid_snapshot_id}' AS judge_model_snapshot_id,
  TO_HEX(SHA256(CONCAT('ai_evaluate_agent_managed:', '{valid_rubric_ver}', ':', rubric_id))) AS judge_prompt_sha256,
  'SAMPLE_{canary_sample_pct}PCT' AS sampling_stratum,
  rule0_pass,
  reasoning_trace,
  ordinal_score,
  (ordinal_score >= 3) AS binary_pass,
  'SCORED' AS judge_status,
  judge_input_tokens,
  judge_output_tokens,
  0 AS judge_thinking_tokens,
  FALSE AS is_synthetic,
  CURRENT_TIMESTAMP() AS evaluated_at
FROM evaluated;
"""  # noqa: S608

    return f"""-- Preview AI.EVALUATE_AGENT Execution over Silver `v_eval_agent_turns` ({canary_sample_pct}% Sample)
WITH candidate_turns AS (
  SELECT *
  FROM `{valid_project}.{valid_dataset}.{valid_view}`{sample_clause}
)
SELECT *
FROM AI.EVALUATE_AGENT(
  TABLE candidate_turns,
  trace_col => 'trace',
  managed_metrics => [
      {metrics_sql}
  ]
);
"""  # noqa: S608


@dataclass(frozen=True)
class OutcomeRollupBinding:
    """Target view names and relation bindings for `gold/shared/outcome_rollup.sql`.

    `calibration_status_relation` is the status view of the same variant: the roll-up reads it to
    leave "verified" unknown where the application's judge scored without being calibrated.
    """

    rollup_view_name: str
    app_outcomes_view_name: str
    slices_relation: str
    traces_relation: str
    verdicts_relation: str
    calibration_status_relation: str


OUTCOME_BINDING_HUB = OutcomeRollupBinding(
    rollup_view_name="agent_eval.v_hub_outcome_rollup",
    app_outcomes_view_name="agent_eval.v_hub_app_outcomes",
    slices_relation="${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcomes",
    traces_relation="${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_outcome_traces",
    verdicts_relation="agent_eval.v_eval_verdict_priced",
    calibration_status_relation="agent_eval.v_hub_judge_calibration_status",
)
OUTCOME_BINDING_LIVE = OutcomeRollupBinding(
    rollup_view_name="agent_eval.v_live_outcome_rollup",
    app_outcomes_view_name="agent_eval.v_live_summary_app_outcomes",
    slices_relation="agent_eval.v_live_outcome_slices",
    traces_relation="agent_eval.v_live_outcome_traces",
    verdicts_relation="agent_eval.v_eval_verdict_priced",
    calibration_status_relation="agent_eval.v_live_judge_calibration_status",
)
OUTCOME_BINDING_STAGED = OutcomeRollupBinding(
    rollup_view_name="agent_eval.v_staged_outcome_rollup",
    app_outcomes_view_name="agent_eval.v_staged_app_outcomes",
    slices_relation="agent_eval.v_staged_outcomes",
    traces_relation="agent_eval.v_staged_outcome_traces",
    verdicts_relation="agent_eval.v_staged_eval_verdict_priced",
    calibration_status_relation="agent_eval.v_staged_judge_calibration_status",
)


def _outcome_rollup_bindings_for_mode(mode: str) -> tuple[OutcomeRollupBinding, ...]:
    """Return ordered outcome-rollup bindings rendered from the single outcome roll-up SQL file."""
    if mode == "gold-hub":
        return (OUTCOME_BINDING_HUB,)
    if mode == "regional-eval":
        return (OUTCOME_BINDING_LIVE, OUTCOME_BINDING_STAGED)
    if mode == "gold":
        return (OUTCOME_BINDING_LIVE, OUTCOME_BINDING_STAGED, OUTCOME_BINDING_HUB)
    return ()


_NAMED_VIEW_RE = re.compile(
    r"CREATE\s+OR\s+REPLACE\s+VIEW\s+`([a-zA-Z0-9_.-]+)`\s+AS\b",
    re.IGNORECASE,
)


def _extract_named_view_templates(raw_sql: str) -> dict[str, str]:
    """Index top-level `CREATE OR REPLACE VIEW` statements in `raw_sql` by qualified view name."""
    by_name: dict[str, str] = {}
    for stmt in split_sql_statements(raw_sql):
        match = _NAMED_VIEW_RE.search(stmt)
        if match is not None:
            by_name[match.group(1)] = stmt
    return by_name


def outcome_rollup_placeholders(binding: OutcomeRollupBinding) -> dict[str, str]:
    """Return the value of each `${NAME}` placeholder of `gold/shared/outcome_rollup.sql` under `binding`."""
    return {
        "OUTCOME_SLICES_RELATION": binding.slices_relation,
        "OUTCOME_TRACES_RELATION": binding.traces_relation,
        "OUTCOME_VERDICTS_RELATION": binding.verdicts_relation,
        "OUTCOME_CALIBRATION_STATUS_RELATION": binding.calibration_status_relation,
        "OUTCOME_ROLLUP_RELATION": binding.rollup_view_name,
    }


def render_outcome_rollup_sql_variants(raw_sql: str, mode: str) -> list[str]:
    """Render shared outcome roll-up and app-outcome views from named templates in `gold/shared/outcome_rollup.sql`."""
    templates = _extract_named_view_templates(raw_sql)
    rollup_tpl = templates.get("agent_eval.v_hub_outcome_rollup")
    app_tpl = templates.get("agent_eval.v_hub_app_outcomes")
    if rollup_tpl is None or app_tpl is None:
        raise ValueError(
            "gold/shared/outcome_rollup.sql must define named template views "
            "`agent_eval.v_hub_outcome_rollup` and `agent_eval.v_hub_app_outcomes` "
            f"(found {sorted(templates)})."
        )
    variants: list[str] = []
    for binding in _outcome_rollup_bindings_for_mode(mode):
        bound_rollup = rollup_tpl.replace(
            "CREATE OR REPLACE VIEW `agent_eval.v_hub_outcome_rollup`",
            f"CREATE OR REPLACE VIEW `{binding.rollup_view_name}`",
            1,
        )
        bound_app = app_tpl.replace(
            "CREATE OR REPLACE VIEW `agent_eval.v_hub_app_outcomes`",
            f"CREATE OR REPLACE VIEW `{binding.app_outcomes_view_name}`",
            1,
        )
        for name, value in outcome_rollup_placeholders(binding).items():
            bound_rollup = bound_rollup.replace(f"${{{name}}}", value)
            bound_app = bound_app.replace(f"${{{name}}}", value)
        variants.append(f"{bound_rollup};\n\n{bound_app};\n")
    return variants


@dataclass(frozen=True)
class SummaryViewBinding:
    """Target view names and open-schema relation bindings of one summary variant.

    Binds `gold/shared/calibration_status.sql` and `gold/shared/calibrated_summary.sql`.
    """

    view_name: str
    calibration_status_view_name: str
    traces_relation: str
    outcomes_relation: str
    verdicts_relation: str


SUMMARY_BINDING_HUB = SummaryViewBinding(
    view_name="agent_eval.v_agent_eval_and_finops_summary",
    calibration_status_view_name="agent_eval.v_hub_judge_calibration_status",
    traces_relation="${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval",
    outcomes_relation="agent_eval.v_hub_app_outcomes",
    verdicts_relation="agent_eval.v_eval_verdict_priced",
)
SUMMARY_BINDING_HUB_ALIAS = SummaryViewBinding(
    view_name="agent_eval.v_hub_agent_eval_and_finops_summary",
    calibration_status_view_name="agent_eval.v_hub_judge_calibration_status",
    traces_relation="${PROJECT_ID}.${GOLD_HANDOFF_DATASET}.gold_handoff_trace_eval",
    outcomes_relation="agent_eval.v_hub_app_outcomes",
    verdicts_relation="agent_eval.v_eval_verdict_priced",
)
SUMMARY_BINDING_LIVE = SummaryViewBinding(
    view_name="agent_eval.v_agent_eval_and_finops_summary",
    calibration_status_view_name="agent_eval.v_live_judge_calibration_status",
    traces_relation="agent_eval.v_live_summary_trace_eval",
    outcomes_relation="agent_eval.v_live_summary_app_outcomes",
    verdicts_relation="agent_eval.v_eval_verdict_priced",
)
SUMMARY_BINDING_STAGED = SummaryViewBinding(
    view_name="agent_eval.v_staged_agent_eval_and_finops_summary",
    calibration_status_view_name="agent_eval.v_staged_judge_calibration_status",
    traces_relation="agent_eval.v_staged_trace_eval",
    outcomes_relation="agent_eval.v_staged_app_outcomes",
    verdicts_relation="agent_eval.v_staged_eval_verdict_priced",
)


def summary_bindings_for_mode(mode: str) -> tuple[SummaryViewBinding, ...]:
    """Return the ordered bindings of `mode`; each renders one status view and one summary."""
    if mode == "gold-hub":
        return (SUMMARY_BINDING_HUB,)
    if mode == "regional-eval":
        return (SUMMARY_BINDING_LIVE, SUMMARY_BINDING_STAGED)
    if mode == "gold":
        return (SUMMARY_BINDING_LIVE, SUMMARY_BINDING_STAGED, SUMMARY_BINDING_HUB_ALIAS)
    return ()


def summary_placeholders(binding: SummaryViewBinding) -> dict[str, str]:
    """Return the value of each `${NAME}` placeholder of the summary templates under `binding`.

    The templates are `gold/shared/calibration_status.sql` and
    `gold/shared/calibrated_summary.sql`.
    """
    return {
        "SUMMARY_TRACES_RELATION": binding.traces_relation,
        "SUMMARY_CALIBRATION_STATUS_RELATION": binding.calibration_status_view_name,
        "SUMMARY_OUTCOMES_RELATION": binding.outcomes_relation,
        "SUMMARY_VERDICTS_RELATION": binding.verdicts_relation,
    }


def render_calibrated_summary_sql(raw_sql: str, binding: SummaryViewBinding) -> str:
    """Bind view names and input relations onto one of the two summary templates.

    Takes the text of `gold/shared/calibration_status.sql` or of
    `gold/shared/calibrated_summary.sql`. Returns it with the created view named after
    `binding` and every summary placeholder filled; text that carries neither comes back
    unchanged. Never raises.
    """
    rendered = raw_sql.replace(
        "CREATE OR REPLACE VIEW `agent_eval.v_hub_judge_calibration_status`",
        f"CREATE OR REPLACE VIEW `{binding.calibration_status_view_name}`",
        1,
    ).replace(
        "CREATE OR REPLACE VIEW `agent_eval.v_agent_eval_and_finops_summary`",
        f"CREATE OR REPLACE VIEW `{binding.view_name}`",
        1,
    )
    for name, value in summary_placeholders(binding).items():
        rendered = rendered.replace(f"${{{name}}}", value)
    return rendered
