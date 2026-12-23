#!/usr/bin/env bash
# Canonical verification gate for bq-eval.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_ROOT}"

export PATH="${HOME}/.local/bin:${PATH}"
export PYTHONDONTWRITEBYTECODE=1

if [[ "${1:-}" == "cli" ]]; then
  shift
  if [[ ! -x ".venv/bin/python" ]]; then
    uv sync --frozen --extra dev --offline --no-config
  fi
  exec uv run --no-sync python -m bq_eval.cli "$@"
fi

uv lock --check --offline --no-config
if [[ "${BQ_EVAL_ONLINE_SYNC:-0}" == "1" ]]; then
  uv sync --frozen --extra dev --no-config
else
  uv sync --frozen --extra dev --offline --no-config
fi

if [[ ! -x ".venv/bin/ast-grep" ]]; then
  echo "ERROR: .venv/bin/ast-grep missing (run uv sync --frozen --extra dev)." >&2
  exit 1
fi
.venv/bin/ast-grep scan --rule specs/ast.rules.yaml

uv run --no-sync ruff format --check --no-cache bq_eval tests examples scripts
uv run --no-sync ruff check --no-cache bq_eval tests examples scripts
uv run --no-sync mypy --strict --cache-dir=.mypy_cache bq_eval tests examples scripts
if [[ $# -eq 0 && "${BQ_EVAL_GATE_SERIAL:-0}" != "1" ]]; then
  uv run --no-sync python scripts/run_parallel_pytest.py
else
  uv run --no-sync pytest -p no:cacheprovider -v -rs "$@"
fi

if [[ $# -eq 0 ]]; then
  IS_CI=0
  if [[ "${CI:-}" == "true" || "${CI:-}" == "1" ]] && [[ "${BQ_EVAL_SKIP_EXTERNAL_TOOLS:-0}" != "1" ]]; then
    IS_CI=1
  fi
  if command -v node >/dev/null 2>&1; then
    node scripts/verify_jcs_js_parity.mjs | grep -q '"PASS"'
  elif [[ "${IS_CI}" == "1" ]]; then
    echo "ERROR: node is required under CI to run scripts/verify_jcs_js_parity.mjs." >&2
    exit 1
  else
    echo "NOTE: node not found on PATH; skipping scripts/verify_jcs_js_parity.mjs (covered by Cloud Build jcs-js-v8-parity)."
  fi
  if command -v terraform >/dev/null 2>&1; then
    if [[ ! -d terraform/.terraform/providers ]]; then
      terraform -chdir=terraform init -backend=false -input=false >/dev/null
    fi
    terraform -chdir=terraform validate >/dev/null
    terraform -chdir=terraform test
  elif [[ "${IS_CI}" == "1" ]]; then
    echo "ERROR: terraform is required under CI to run terraform validate/test." >&2
    exit 1
  else
    echo "NOTE: terraform not found on PATH; skipping terraform validate/test (covered by Cloud Build terraform-test)."
  fi
  RUN_TMP="$(mktemp -d /tmp/bq_eval_gate.XXXXXX)"
  trap 'rm -rf "${RUN_TMP}"' EXIT
  uv run --no-sync bq-eval demo --html-out "${RUN_TMP}/scorecard.html" > "${RUN_TMP}/demo.md"
  grep -q "Calibration Status" "${RUN_TMP}/demo.md" && test -s "${RUN_TMP}/scorecard.html"
  uv run --no-sync bq-eval loadgen --replicas 5 --last-hour-replicas 2 --jsonl-out "${RUN_TMP}/loadgen_jsonl" > "${RUN_TMP}/loadgen.md"
  grep -q "Exported time-shifted JSONL files" "${RUN_TMP}/loadgen.md"
  uv run --no-sync bq-eval judge-sql --project-id demo-proj > "${RUN_TMP}/judge_gen.sql"
  grep -q "AI.GENERATE_TABLE" "${RUN_TMP}/judge_gen.sql"
  uv run --no-sync bq-eval judge-sql --engine evaluate-agent --project-id demo-proj > "${RUN_TMP}/judge_ea.sql"
  grep -q "AI.EVALUATE_AGENT" "${RUN_TMP}/judge_ea.sql"
  uv run --no-sync bq-eval bootstrap --mode silver --project-id demo-proj > "${RUN_TMP}/boot_silver.md"
  grep -q "PASS" "${RUN_TMP}/boot_silver.md"
  uv run --no-sync bq-eval bootstrap --mode regional-eval --project-id demo-proj > "${RUN_TMP}/boot_regional_eval.md"
  grep -q "PASS" "${RUN_TMP}/boot_regional_eval.md"
  uv run --no-sync bq-eval bootstrap --mode gold-hub --project-id demo-proj > "${RUN_TMP}/boot_gold_hub.md"
  grep -q "PASS" "${RUN_TMP}/boot_gold_hub.md"
  uv run --no-sync bq-eval bootstrap --mode gold --project-id demo-proj > "${RUN_TMP}/boot_gold.md"
  grep -q "PASS" "${RUN_TMP}/boot_gold.md"
  uv run --no-sync bq-eval transfer-handoff --source-region us-central1 --from-time 2026-11-25T09:00:00Z --to-time 2026-11-25T11:00:00Z --source-project demo-region --hub-project demo-hub --sql-out "${RUN_TMP}/handoff_xfer.sql" > "${RUN_TMP}/handoff_xfer.md"
  grep -q "BQ Eval Hub Transfer Plan" "${RUN_TMP}/handoff_xfer.md" && test -s "${RUN_TMP}/handoff_xfer.sql"
  uv run --no-sync bq-eval capacity-export --corpus m2-live > "${RUN_TMP}/capacity.json"
  grep -q '"three_pool_chargeback"' "${RUN_TMP}/capacity.json"
  uv run --no-sync python -m bq_eval.runner.engine.loader --manifest tests/fixtures/silver/manifest.json --max-seconds 5.0 > "${RUN_TMP}/loader.json"
  grep -q '"span_count"' "${RUN_TMP}/loader.json"
  printf '{"apphub_application_id":"kyc-app","final_response":"ok","judge_ordinal_score":4,"retrieved_context":"ctx","trace_id":"tr-1","user_prompt":"verify"}\n' > "${RUN_TMP}/sme_seed.jsonl"
  uv run --no-sync bq-eval sme-kit export --traces-jsonl "${RUN_TMP}/sme_seed.jsonl" --out-dir "${RUN_TMP}/sme_pkg_pack" --sealed-key-out "${RUN_TMP}/sme_pkg_key.json" --min-cases 1 > "${RUN_TMP}/sme_pkg_export.json"
  grep -q '"sealed_key_sha256"' "${RUN_TMP}/sme_pkg_export.json" && test -s "${RUN_TMP}/sme_pkg_key.json"
  uv run --no-sync python scripts/blind_sme_kit.py export --traces-jsonl "${RUN_TMP}/sme_seed.jsonl" --out-dir "${RUN_TMP}/blind_pack" --sealed-key-out "${RUN_TMP}/sealed_key.json" --min-cases 1 > "${RUN_TMP}/blind_export.json"
  grep -q '"sealed_key_sha256"' "${RUN_TMP}/blind_export.json" && test -s "${RUN_TMP}/sealed_key.json"
  uv run --no-sync python examples/run_showcase_demo.py > "${RUN_TMP}/showcase.out"
  grep -q "Generated self-contained HTML scorecard" "${RUN_TMP}/showcase.out"
fi
