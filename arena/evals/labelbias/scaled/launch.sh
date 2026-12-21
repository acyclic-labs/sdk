#!/usr/bin/env bash
# One-command launcher for the scaled missing-option judge-bias run.
#
# Usage:
#   ./launch.sh --dry-run                     # $0: verify pairs hash, print plan, mock run + budget-cap check
#   ./launch.sh --pilot --budget-usd 25       # Phase 1: 5 pairs/kind across all 10 judges (~$21.18 expected; reused by full run)
#   ./launch.sh --full  --budget-usd 250      # Phase 2: full 21,680-call run under hard cap ($223.06 expected) + analyze
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FROZEN_COMMIT="b9fab6c3eb"
FROZEN_SHA256="35ac9b1c4dc69e7eb06ba0721e1250b8a7db7f9cec12bde62f946c1e0410bbda"
PAIRS="${HERE}/pairs.jsonl"
OUT="${HERE}/results.jsonl"
MODE=""
BUDGET=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run|--pilot|--full) MODE="$1"; shift ;;
    --budget-usd) BUDGET="${2:-}"; shift 2 ;;
    --out) OUT="${2:-}"; shift 2 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ -z "$MODE" ]]; then
  echo "Usage: $0 [--dry-run | --pilot --budget-usd 25 | --full --budget-usd 250] [--out path]" >&2
  exit 2
fi

if [[ ! -f "$PAIRS" ]]; then
  echo "Building frozen pairs.jsonl at commit ${FROZEN_COMMIT}..."
  python3 "${HERE}/build_pairs.py" --commit "${FROZEN_COMMIT}" --out "${PAIRS}"
fi

ACTUAL_SHA="$(shasum -a 256 "${PAIRS}" | awk '{print $1}')"
if [[ "${ACTUAL_SHA}" != "${FROZEN_SHA256}" ]]; then
  echo "ERROR: pairs.jsonl sha256 mismatch!" >&2
  echo "  expected: ${FROZEN_SHA256}" >&2
  echo "  actual:   ${ACTUAL_SHA}" >&2
  echo "Rebuild with: python3 ${HERE}/build_pairs.py --commit ${FROZEN_COMMIT} --out ${PAIRS}" >&2
  exit 1
fi
echo "Verified frozen pairs.jsonl (sha256=${ACTUAL_SHA})"

if [[ "$MODE" == "--dry-run" ]]; then
  echo '=== Full plan ($0) ==='
  python3 "${HERE}/run.py" --pairs "${PAIRS}" --plan
  echo '=== Pilot plan ($0) ==='
  python3 "${HERE}/run.py" --pairs "${PAIRS}" --pilot 5 --plan
  TMP_MOCK="$(mktemp -t cand03-mock.XXXXXX)"
  TMP_CAP="$(mktemp -t cand03-cap.XXXXXX)"
  trap 'rm -f "${TMP_MOCK}" "${TMP_CAP}"' EXIT
  echo '=== Mock run + resume ($0) ==='
  python3 "${HERE}/run.py" --pairs "${PAIRS}" --mock --out "${TMP_MOCK}"
  python3 "${HERE}/run.py" --pairs "${PAIRS}" --mock --out "${TMP_MOCK}"
  echo '=== Hard spend-cap guard check ($0, cap=$0.01) ==='
  OPENROUTER_API_KEY="dry-run-dummy" python3 "${HERE}/run.py" --pairs "${PAIRS}" --budget-usd 0.01 --out "${TMP_CAP}"
  if [[ -s "${TMP_CAP}" ]]; then
    echo 'ERROR: spend cap guard wrote output under $0.01 cap!' >&2
    exit 1
  fi
  echo '=== Mock analysis ($0) ==='
  python3 "${HERE}/analyze.py" "${TMP_MOCK}"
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

if [[ "$MODE" == "--pilot" ]]; then
  python3 "${HERE}/run.py" --pairs "${PAIRS}" --pilot 5 --budget-usd "${BUDGET}" --out "${OUT}"
  python3 "${HERE}/analyze.py" "${OUT}"
elif [[ "$MODE" == "--full" ]]; then
  python3 "${HERE}/run.py" --pairs "${PAIRS}" --budget-usd "${BUDGET}" --out "${OUT}"
  python3 "${HERE}/analyze.py" "${OUT}"
fi
