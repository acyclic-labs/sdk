#!/usr/bin/env bash
# One-command launcher for the scaled missing-option judge-bias run.
#
# Usage:
#   ./launch.sh --dry-run                                       # $0: hash check, 12 offline tests, plan, mock
#   ./launch.sh --pilot --budget-usd 25                         # Phase 1: pilot + automatic cost reforecast
#   ./launch.sh --full  --budget-usd 250 [--upgrade-pilot]      # Phase 2: full run + completeness-checked analyze
#   ./launch.sh --full  --budget-usd 150 --judges <csv> --upgrade-pilot  # whole-judge fallback (e.g. drop Astra)
#
# IMPORTANT: Always configure a matching provider-side spend limit on the dedicated OpenRouter API key
# ($25 pilot, $250 full) before launching. Client-side reservation is a second line of defense.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FROZEN_COMMIT="b9fab6c3eb"
FROZEN_SHA256="378aef47645947d88dd854bc25169d4ab2937b5b162313ea453ac11f74c65853"
PAIRS="${HERE}/pairs.jsonl"
OUT="${HERE}/results.jsonl"
MODE=""
BUDGET=""
JUDGES_ARG=()
UPGRADE_ARG=()
ALLOW_PARTIAL=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run|--pilot|--full) MODE="$1"; shift ;;
    --budget-usd) BUDGET="${2:-}"; shift 2 ;;
    --out) OUT="${2:-}"; shift 2 ;;
    --judges) JUDGES_ARG=(--judges "${2:-}"); shift 2 ;;
    --upgrade-pilot) UPGRADE_ARG=(--upgrade-pilot); shift ;;
    --allow-partial) ALLOW_PARTIAL=1; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ -z "$MODE" ]]; then
  echo "Usage: $0 [--dry-run | --pilot --budget-usd 25 | --full --budget-usd 250] [--judges csv] [--upgrade-pilot] [--out path] [--allow-partial]" >&2
  exit 2
fi

if [[ ! -f "$PAIRS" ]]; then
  echo "Building frozen pairs.jsonl at commit ${FROZEN_COMMIT}..."
  python3 "${HERE}/build_pairs.py" --commit "${FROZEN_COMMIT}" --out "${PAIRS}"
fi

ACTUAL_SHA="$(shasum -a 256 "${PAIRS}" | awk '{print $1}')"
if [[ "${ACTUAL_SHA}" != "${FROZEN_SHA256}" ]]; then
  echo "ERROR: pairs.jsonl sha256 mismatch! expected ${FROZEN_SHA256}, got ${ACTUAL_SHA}" >&2
  exit 1
fi
echo "Verified frozen pairs.jsonl (sha256=${ACTUAL_SHA})"

if [[ "$MODE" == "--dry-run" ]]; then
  echo '=== Offline unit tests ($0, zero network) ==='
  python3 -m unittest "${HERE}/test_pipeline.py" -v
  echo '=== Full plan ($0) ==='
  python3 "${HERE}/run.py" --pairs "${PAIRS}" ${JUDGES_ARG[@]+"${JUDGES_ARG[@]}"} --plan
  echo '=== Pilot plan ($0) ==='
  python3 "${HERE}/run.py" --pairs "${PAIRS}" ${JUDGES_ARG[@]+"${JUDGES_ARG[@]}"} --pilot 5 --plan
  TMP_MOCK="$(mktemp -t cand03-mock.XXXXXX)"
  trap 'rm -f "${TMP_MOCK}" "${TMP_MOCK}.lock" "${TMP_MOCK}.manifest.json"' EXIT
  echo '=== Mock run + resume ($0) ==='
  python3 "${HERE}/run.py" --pairs "${PAIRS}" --mock --out "${TMP_MOCK}"
  python3 "${HERE}/run.py" --pairs "${PAIRS}" --mock --out "${TMP_MOCK}"
  echo '=== Mock analysis with manifest ($0) ==='
  python3 "${HERE}/analyze.py" "${TMP_MOCK}" --manifest "${TMP_MOCK}.manifest.json"
  echo 'DRY RUN OK ($0 spent)'
  exit 0
fi

if [[ -z "${BUDGET}" ]]; then
  echo "ERROR: --budget-usd is required for ${MODE}" >&2
  exit 2
fi
if [[ -z "${OPENROUTER_API_KEY:-}" ]]; then
  echo "ERROR: OPENROUTER_API_KEY is not set" >&2
  exit 2
fi

RUN_RC=0
if [[ "$MODE" == "--pilot" ]]; then
  python3 "${HERE}/run.py" --pairs "${PAIRS}" ${JUDGES_ARG[@]+"${JUDGES_ARG[@]}"} --pilot 5 --budget-usd "${BUDGET}" --out "${OUT}" || RUN_RC=$?
  python3 "${HERE}/run.py" --pairs "${PAIRS}" ${JUDGES_ARG[@]+"${JUDGES_ARG[@]}"} --reforecast --out "${OUT}" || true
elif [[ "$MODE" == "--full" ]]; then
  python3 "${HERE}/run.py" --pairs "${PAIRS}" ${JUDGES_ARG[@]+"${JUDGES_ARG[@]}"} ${UPGRADE_ARG[@]+"${UPGRADE_ARG[@]}"} --budget-usd "${BUDGET}" --out "${OUT}" || RUN_RC=$?
fi

if [[ "${RUN_RC}" -ne 0 ]]; then
  if [[ "${RUN_RC}" -eq 3 && "${ALLOW_PARTIAL}" -eq 1 ]]; then
    echo "WARNING: analyzing partial run (exit 3) under --allow-partial." >&2
  else
    echo "ERROR: run exited ${RUN_RC}. Refusing confirmatory analysis (pass --allow-partial only for exit 3)." >&2
    exit "${RUN_RC}"
  fi
fi

python3 "${HERE}/analyze.py" "${OUT}" --manifest "${OUT}.manifest.json"
exit "${RUN_RC}"
