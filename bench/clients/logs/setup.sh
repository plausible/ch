#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Use the same source revision as the seven standalone Ingester modules.
ref=$(sed -n 's/^  ref=//p' setup.sh)
test "${#ref}" = 40
src="_build/logsrc"
if [[ ! -e "$src/revision" ]] || [[ "$(cat "$src/revision")" != "$ref" ]]; then
  temp=$(mktemp -d _build/mapper.XXXXXXXX)
  gh api "repos/Logflare/logflare/tarball/$ref" > "$temp/logflare.tar.gz"
  root=$(tar -tzf "$temp/logflare.tar.gz" | sed -n '1s:/$::p')
  tar -xzf "$temp/logflare.tar.gz" -C "$temp" --strip-components 1 \
    "$root/native/mapper_ex" "$root/lib/logflare/mapper" "$root/lib/logflare/mapper.ex" \
    "$root/bench/support/clickhouse_pipeline_bench_data.exs" "$root/bench/clickhouse_processor_rowbinary.exs"
  mkdir -p "$src"
  cp -R "$temp"/{native,lib,bench} "$src/"
  echo "$ref" > "$src/revision"
fi

crate="$src/native/mapper_ex"
cp logs/Cargo.lock "$crate/"
case $(uname -s) in
  Darwin) export RUSTFLAGS="-C link-arg=-undefined -C link-arg=dynamic_lookup"; ext=dylib ;;
  Linux) ext=so ;;
  *) echo "Use macOS or Linux" >&2; exit 1 ;;
esac
cargo build --locked --release --manifest-path "$crate/Cargo.toml" --target-dir "$crate/target"
cp "$crate/target/release/libmapper_ex.$ext" "$src/mapper_ex.so"
