#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export MIX_ENV=prod
: "${CH_HOST:?Set CH_HOST to the local test ClickHouse address}"
out=$(mktemp -d "$PWD/run.XXXXXXXX")
echo "$out"
run() {
  local link=$1 enc=$2 rows=$3 count=$4
  shift 4
  local cmd=(mix run --no-compile probes/zstd.exs "$link" "$enc" "$rows" "$count" "$@")
  if [[ "$link" != direct ]]; then cmd=(python3 probes/link.py "$link" 20 "${cmd[@]}"); fi
  echo "$link $enc $rows"
  "${cmd[@]}" >> "$out/times.csv" 2>> "$out/checks.log" || { tail -25 "$out/checks.log" >&2; exit 1; }
}
if [[ "${1:-full}" == sweep ]]; then
  for link in 100 1000 direct; do
    run "$link" ch 10000 9 plain plain:2048 batch:1 batch:3 stream:2048:1 stream:2048:3
    run "$link" ch 150000 5 stream:512:3 stream:512:1 stream:2048:3 stream:2048:1 plain:512 plain:2048 batch:3
    run "$link" packed 150000 5 stream:512:3 stream:512:1 stream:2048:3 stream:2048:1 plain:512 batch:3
  done
  exit 0
fi
common=(plain batch:3 batch:1 batch:-1 plain:2048 stream:2048:1 frames:2048:1 stream:2048:3 stream:2048:-1)
run direct packed 10000 9 "${common[@]}" stream:1:1 row:1
run direct packed 150000 5 "${common[@]}" stream:512:1 stream:8192:1 stream:1:1
run direct ch 150000 5 plain batch:3 batch:1 plain:2048 stream:2048:1 stream:8192:1 frames:2048:1
for link in 1000 100; do
  run "$link" packed 10000 9 plain batch:3 batch:1 stream:2048:1 frames:2048:1 stream:2048:3
  run "$link" packed 150000 5 "${common[@]}" stream:512:1 stream:8192:1
  run "$link" ch 150000 5 plain batch:1 plain:2048 stream:2048:1 frames:2048:1
done
