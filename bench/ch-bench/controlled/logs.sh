#!/usr/bin/env bash
set -euo pipefail
suite=$(cd "$(dirname "$0")" && pwd)
cd "$suite/../../clients"
export MIX_ENV=prod MIX_DEPS_PATH="$PWD/deps"
: "${CH_HOST:?Set CH_HOST to the test server}"
out=$(mktemp -d run.XXXXXXXX)
echo "$out"
run() {
  mix run --no-compile logs/compare.exs codecs "$1" "$2" > "$out/$1.log" 2> "$out/$1.stderr" ||
    { tail "$out/$1.log"; tail "$out/$1.stderr" >&2; exit 1; }
  grep -E '^(run|scratch|reference|dropped),' "$out/$1.log"
}
case ${1:-smoke} in
  smoke) run 1200 1 ;;
  full) run 10000 9; run 60000 7 ;;
  *) exit 2 ;;
esac
python3 -B "$suite/logs.py" "$out" --audit > "$out/summary.csv"
