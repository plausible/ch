#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
export CH_CLIENTS="$here/../clients"
: "${CH_HOST:?Set CH_HOST to the local test server address}"
: "${CH_CONTAINER:?Set CH_CONTAINER to the container that serves CH_HOST}"
cd "${1:?Pass the path of the patched ch-bench checkout}"
out=$(mktemp -d "$PWD/bin/ch-local/run.XXXXXXXX")
echo "Output in $out"
clients=(ch ch-go chconn clickhouse-go uptrace mailru clickhouse-rs clickhouse-driver-rust clickhouse-rust-http clickhouse-cpp clickhouse-driver java jdbc ch-next ch-zstd natch pillar req_ch logflare ch-next-zstd ch-prepared ch-flat ch-query curl clickhouse-client)
reverse=()
for c in "${clients[@]}"; do reverse=("$c" "${reverse[@]}"); done
events() {
  local name=$1
  shift
  echo "Running $name"
  python3 cross.py "$@" --merge-tree > "$out/$name.csv" 2> "$out/$name.log" ||
    { tail -40 "$out/$name.log" >&2; return 1; }
}
verify_reads() {
  local sql
  sql=$(python3 -c 'from cross import SELECT; print(SELECT.format(rows=150000))')
  (cd "$CH_CLIENTS" && MIX_ENV=prod mix run --no-compile "$here/verify.exs" "$sql") | tee "$out/reads.log"
}
case "${2:-smoke}" in
  smoke)
    verify_reads
    events smoke events 10000 1 "${clients[@]}"
    events filter site-read 150000 1 "${clients[@]}"
    python3 cross.py read 1200000 1 > "$out/numbers.csv"
    bin/ch-go-insert int64 10000 1
    for mode in int64 small big stream batch stream-zstd batch-zstd; do
      n=120000
      if [[ "$mode" == big ]]; then n=10000; fi
      bin/ch-bench-elixir "$mode" "$n" 1
    done
    exit 0 ;;
  pageviews|full)
    verify_reads
    events events events 150000 5 "${clients[@]}"
    events reverse events 150000 5 "${reverse[@]}"
    events site site-read 150000 11 "${clients[@]}"
    events small events-write 10000 9 "${clients[@]}"
    events sustained events-write 150000 21 ch ch-next ch-go ch-prepared ch-zstd ch-next-zstd natch
    python3 "$here/audit.py" "$out" > "$out/checks.csv"
    if [[ "$2" == pageviews ]]; then
      python3 "$here/summary.py" "$out" --pageviews > "$out/summary.csv"
      exit 0
    fi ;;
  *) echo "Use smoke, pageviews or full" >&2; exit 2 ;;
esac

python3 cross.py read 12000000 5 > "$out/numbers.csv"
python3 cross.py read 12000000 5 curl clickhouse-client >> "$out/numbers.csv"
{
  for mode in int64 small big; do
    for n in 10000 100000 1000000; do
      if [[ "$mode" == big && $n == 1000000 ]]; then continue; fi
      bin/ch-go-insert "$mode" "$n" 5
      bin/ch-bench-elixir "$mode" "$n" 5
    done
  done
} > "$out/typed.csv"
{
  bin/ch-local/local-go ch-go stream 300000000 3
  bin/ch-bench-elixir stream 300000000 3
  bin/ch-bench-elixir stream-zstd 300000000 3
} > "$out/stream.csv"
{
  python3 cross.py read 500000000 3 ch-go chconn clickhouse-cpp clickhouse-rs \
    clickhouse-driver-rust clickhouse-rust-http ch
  bin/ch-bench-elixir raw 500000000 3
  python3 cross.py read 500000000 3 clickhouse-go uptrace java jdbc curl clickhouse-client
} > "$out/full.csv"
{
  for c in ch-go clickhouse-go; do bin/ch-local/local-go "$c" batch 300000000 1; done
  bin/ch-bench-elixir batch 300000000 1
  bin/ch-bench-elixir batch-zstd 300000000 1
} > "$out/batches.csv"
python3 "$here/summary.py" "$out" > "$out/summary.csv"
