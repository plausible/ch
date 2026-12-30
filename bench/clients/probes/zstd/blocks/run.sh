#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
export MIX_ENV=prod MIX_DEPS_PATH="$PWD/deps"
: "${CH_HOST:?Set CH_HOST to a local test server}"
out=$(mktemp -d run.XXXXXXXX)
echo "$out"
measure() {
  local link=$1 fixture=$2
  local file="$out/${link}_$fixture"
  local cmd=(mix run --no-compile probes/zstd/blocks.exs "$@")
  if [[ $link == 100 ]]; then cmd=(python3 probes/link.py 100 20 "${cmd[@]}"); fi
  "${cmd[@]}" > "$file.log" 2> "$file.stderr" || {
    tail -10 "$file.log"
    tail -12 "$file.stderr" >&2
    exit 1
  }
  grep -E '^(run|verified|dropped),' "$file.log"
}
sweep=(list-512 vec-512 bin-512 bin-64 auto16 auto32 auto64 auto128 auto256)
case ${1:-smoke} in
  smoke) measure direct large 1200 1 list-512 bin-512 vec-512 auto64 ;;
  full)
    measure cpu pages 150000 9 "${sweep[@]}"
    measure cpu logs 10000 9 "${sweep[@]}"
    measure cpu large 3000 9 "${sweep[@]}" list-16 bin-16
    measure cpu packed 150000 9 bin-512 auto32 auto64 auto128 auto256
    for link in direct 100; do
      measure "$link" pages 150000 7 list-512 bin-512 auto32 auto64 auto128
      measure "$link" logs 10000 7 list-512 bin-512 auto32 auto64 auto128
      measure "$link" large 3000 7 list-512 bin-512 auto32 auto64 auto128 bin-16
    done
    mix run --no-compile probes/zstd/blocks/fragments.exs > "$out/fragments.csv"
    python3 probes/zstd/blocks/summarize.py "$out" > "$out/summary.csv"
    ;;
  *) echo 'Use smoke or full' >&2; exit 1 ;;
esac
