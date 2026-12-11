#!/usr/bin/env bash
set -euo pipefail

mode="${1:-load}"
if [[ "$mode" != "load" && "$mode" != "chaos" ]]; then
  echo "usage: $0 [load|chaos]" >&2
  exit 2
fi
if [[ -z "${DEBIT_ACCOUNT_ID:-}" || -z "${CREDIT_ACCOUNT_ID:-}" ]]; then
  echo "DEBIT_ACCOUNT_ID and CREDIT_ACCOUNT_ID are required" >&2
  exit 2
fi

cancel_every="${CANCEL_EVERY:-0}"
if [[ "$mode" == "chaos" && -z "${CANCEL_EVERY:-}" ]]; then
  cancel_every=2
fi

args=(
  --url "${LEDGER_URL:-http://localhost:8080}"
  --client "${CLIENT_ID:-load-harness}"
  --debit-account "$DEBIT_ACCOUNT_ID"
  --credit-account "$CREDIT_ACCOUNT_ID"
  --requests "${REQUESTS:-100000}"
  --workers "${WORKERS:-32}"
  --amount-minor "${AMOUNT_MINOR:-1}"
  --currency "${CURRENCY:-USD}"
  --cancel-every "$cancel_every"
)

exec go run ./cmd/replayctl "$mode" "${args[@]}"
