#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p _build
if [[ ! -e natch ]]; then
  src=$(mktemp -d _build/natch.XXXXXXXX)
  gh api repos/Intellection/natch/tarball/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b | tar -xz -C "$src" --strip-components 1
  mkdir -p "$src/native/clickhouse-cpp"
  gh api repos/ClickHouse/clickhouse-cpp/tarball/69195246a3b39542c397ef27df9f46ec4a4bf206 | tar -xz -C "$src/native/clickhouse-cpp" --strip-components 1
  mv "$src" natch
fi
if [[ ! -e logflare ]]; then
  src=$(mktemp -d _build/logflare.XXXXXXXX)
  ref=125ba811aa7fbcaee136fd7458d4c04389c61b90
  for mod in utils/guards backends/adaptor/clickhouse_adaptor/{encoding_utils,endpoint_utils,finch_pool_timeout_normalizer,query_templates,row_binary_encoder,ingester}; do
    gh api -H 'Accept: application/vnd.github.raw+json' \
      "repos/Logflare/logflare/contents/lib/logflare/$mod.ex?ref=$ref" > "$src/${mod##*/}.ex"
  done
  mv "$src" logflare
fi
export MIX_ENV=prod MIX_DEPS_PATH="$PWD/deps"
export CMAKE_BUILD_TYPE=Release CMAKE_POLICY_VERSION_MINIMUM=3.5 CMAKE_BUILD_PARALLEL_LEVEL=4
mix deps.get --check-locked
mix compile
