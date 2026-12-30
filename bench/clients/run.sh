#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export MIX_ENV=prod
export CH_HOST="${CH_HOST:-127.0.0.1}"
export BENCH_SUITE="${1:-full}"
case "$BENCH_SUITE" in
  full|original) sizes=(10000 100000 1000000); read_size=1000000 ;;
  smoke) sizes=(10000); read_size=10000 ;;
  *) echo "Usage: bash run.sh [smoke|full|original]" >&2; exit 2 ;;
esac
out=$(mktemp -d ./run.XXXXXXXX)
echo "Writing new results to $out"
echo "$BENCH_SUITE" > "$out/suite"
run_case() {
  local log=$1
  shift
  mix run --no-compile compare.exs "$@" | tee "$out/$log.log"
}
export SYNC=0
if [[ "$BENCH_SUITE" == original ]]; then
  run_case select select "$read_size"
  for n in "${sizes[@]}"; do run_case "insert-$n" insert "$n"; done
  export SYNC=1
  for n in 10000 100000; do run_case "sync-$n" insert "$n"; done
  export SYNC=0
else
  for n in "${sizes[@]}"; do run_case "sync-$n" insert "$n"; done
  run_case select select "$read_size"
fi
run_case maps maps "$read_size"
python3 summarize.py "$out"
