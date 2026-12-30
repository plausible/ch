#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export MIX_ENV=prod MIX_DEPS_PATH="$PWD/deps"
: "${CH_HOST:?set CH_HOST to the test server IP}"
dir=$(mktemp -d run.XXXXXXXX)
echo "$dir"
measure() {
  local mode=$1 n=$2 rounds=$3
  local file="$dir/${mode}_${n}"
  local cmd=(mix run --no-compile logs/compare.exs "$mode" "$n" "$rounds")
  if [[ $mode == *link ]]; then
    cmd=(python3 probes/link.py 100 20 "${cmd[@]}")
  fi
  "${cmd[@]}" > "$file.log" 2> "$file.stderr" || {
    tail "$file.log"
    tail "$file.stderr" >&2
    exit 1
  }
  grep -E '^(run|scratch|bytes|ch_bytes|reference|dropped),' "$file.log"
}
case ${1:-smoke} in
  smoke) measure direct 1200 1 ;;
  full)
    measure direct 1000 15
    measure direct 10000 9
    measure direct 60000 7
    measure link 10000 7
    measure ids_direct 10000 9
    measure ids_link 10000 7
    mix run --no-compile logs/compare.exs prefix > "$dir/prefix.log" 2> "$dir/prefix.stderr"
    ;;
  *) echo 'Use smoke or full' >&2; exit 1 ;;
esac
