#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export MIX_ENV=prod
export CH_HOST="${CH_HOST:-127.0.0.1}"
out=$(mktemp -d ./run.XXXXXXXX)
echo "Writing new results to $out"
run_case() {
  local log=$1
  shift
  mix run --no-compile compare.exs "$@" | tee "$out/$log.log"
}
export SYNC=0
run_case select select 1000000
for n in 10000 100000 1000000; do run_case "insert-$n" insert "$n"; done
export SYNC=1
for n in 10000 100000; do run_case "sync-$n" insert "$n"; done
export SYNC=0
run_case maps maps 1000000
python3 summarize.py "$out"
