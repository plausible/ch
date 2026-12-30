#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
if [[ ! -e natch ]]; then
  mkdir -p _build
  src=$(mktemp -d _build/natch.XXXXXXXX)
  gh api repos/Intellection/natch/tarball/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b | tar -xz -C "$src" --strip-components 1
  mkdir -p "$src/native/clickhouse-cpp"
  gh api repos/ClickHouse/clickhouse-cpp/tarball/69195246a3b39542c397ef27df9f46ec4a4bf206 | tar -xz -C "$src/native/clickhouse-cpp" --strip-components 1
  mv "$src" natch
fi
export MIX_ENV=prod MIX_DEPS_PATH="$PWD/deps"
export CMAKE_BUILD_TYPE=Release CMAKE_POLICY_VERSION_MINIMUM=3.5 CMAKE_BUILD_PARALLEL_LEVEL=4
mix deps.get --check-locked
mix compile
