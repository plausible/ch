#!/usr/bin/env bash
set -euo pipefail
suite=$(cd "$(dirname "$0")" && pwd)
export CH_CLIENTS=$(cd "$suite/../../clients" && pwd)
: "${CH_HOST:?Set CH_HOST to the dedicated test server}"
cd "${1:?Give the patched ch-bench checkout}"
case ${2:-smoke} in smoke|full) ;; *) exit 2 ;; esac
test -f ch-bench-elixir/controlled.exs
out=$(mktemp -d "$PWD/bin/ch-local/controlled.XXXXXXXX")
echo "$out"
python3 - <<'PY' | tee "$out/version.txt"
import os
import urllib.request

query = b"SELECT version(), timezone(), toUInt8(getSetting('async_insert')), toUInt8(getSetting('use_query_cache'))"
with urllib.request.urlopen(f"http://{os.environ['CH_HOST']}:8123/", data=query, timeout=10) as r:
    settings = r.read().decode().strip()
print(settings)
if settings.split()[1:] != ["UTC", "0", "0"]:
    raise SystemExit("Use a dedicated UTC server with async_insert=0 and use_query_cache=0")
PY
plain=(ch-go clickhouse-go chconn uptrace mailru clickhouse-rs clickhouse-driver-rust clickhouse-rust-http clickhouse-cpp java jdbc clickhouse-driver ch ch-next ch-bulk req_ch natch pillar)
compressed=(clickhouse-cpp ch-go clickhouse-driver ch ch-next ch-bulk req_ch req-parquet ch-l1 ch-next-l1)
run_pass() {
  local codec=$1 n=$2 trials=$3 direction=$4
  local file="$out/${codec}_${n}_${direction}"
  local clients=("${plain[@]}")
  if [[ $codec == zstd ]]; then clients=("${compressed[@]}"); fi
  if [[ $direction == reverse ]]; then
    local reverse=()
    for c in "${clients[@]}"; do reverse=("$c" "${reverse[@]}"); done
    clients=("${reverse[@]}")
  fi
  echo "$codec $n $trials $direction"
  CH_CODEC="$codec" python3 cross.py events-write "$n" "$trials" "${clients[@]}" --merge-tree > "$file.csv" 2> "$file.log" ||
    { tail -n 25 "$file.log" >&2; exit 1; }
}
if [[ ${2:-smoke} == smoke ]]; then
  run_pass none 10000 1 smoke
  run_pass zstd 10000 1 smoke
else
  run_pass none 150000 5 forward
  run_pass zstd 150000 5 forward
  run_pass zstd 150000 5 reverse
  run_pass none 150000 5 reverse
  run_pass none 10000 9 forward
  run_pass zstd 10000 9 forward
  run_pass zstd 10000 9 reverse
  run_pass none 10000 9 reverse
fi
python3 "$suite/report.py" "$out" --audit > "$out/summary.csv"
