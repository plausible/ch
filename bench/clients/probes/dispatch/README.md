# Checked packing and integer guards

**Packing had the largest effect on pageviews.** For 150k pageviews, streaming the current Ch encoder took 79.84 ms, packing with the same range checks took 63.71 ms and packing with shifts took 60.34 ms. With large user and session IDs, the shift alone saved about 1% in the existing encoder. Keep both input distributions when testing changes.

## Synchronous inserts

Median milliseconds from prepared ordered rows through ClickHouse acknowledgement. Each column pools two shuffled runs of 11 trials after warmup. The [summary](raw/summary.csv) includes both pass medians and ranges. Every case uses the same [adaptive 128 KiB blocks](../zstd/insert.exs) and one HTTP request. Zstd uses one OTP compression context at level 1.

| Input and encoding | Current | Shifts only | Checked packing | Packing + shifts |
|---|---:|---:|---:|---:|
| 150k pageviews, plain | 79.84 | 77.01 | 63.71 | 60.34 |
| 150k pageviews, Zstd | 96.86 | 93.64 | 80.04 | 76.71 |
| 150k pageviews with wide IDs, plain | 82.01 | 81.16 | 65.37 | 64.00 |
| 150k pageviews with wide IDs, Zstd | 97.79 | 95.87 | 79.79 | 78.56 |
| 10k mapped logs, plain | 89.01 | 89.46 | 89.42 | 90.48 |
| 10k mapped logs, Zstd | 98.32 | 96.99 | 96.20 | 98.47 |

[CheckedBlocks](checked.exs) walks the row and normalized types together, with no schema-specific code generation. It appends binary strings shorter than 128 bytes and checked UInt32 and UInt64 directly to the block. Other values go through Ch’s encoder. The separate `maps` case also packs small Map(String, String) fields in Ch’s traversal order. It took **78.24 ms plain and 86.01 ms with Zstd** for logs. Individual log timings varied widely. The `sized` case creating an exact-size binary for each string under 64 bytes gave no consistent benefit.

The [pageview fixture](../pageviews.exs) normally uses small IDs. `wide_ids` multiplies the two IDs by odd constants modulo 2^64. The [log fixture](../../logs/README.md) uses the Rust mapper and projects 21 fields **before timing**. The timed work includes encoding, optional compression, upload and synchronous MergeTree insertion. It excludes generating rows, mapping, projecting, normalizing types and starting the runtime. We force collection before every timed insert. Use the [controlled client comparison](../../../ch-bench/controlled/README.md) for timings that include projection or raw log mapping. Use sustained runs for stalls.

## What the shift tests

For an N-bit unsigned value the bits above the field must all be zero. For a signed value the bits from the sign position upwards must be all zero or all one. An arithmetic shift checks all of them, including overflow by more than one bit. Keep the check before constructing the bitstring, which could otherwise truncate the value.

```elixir
defguardp uint64(x) when is_integer(x) and :erlang.bsr(x, 64) == 0
defguardp int64(x) when is_integer(x) and :erlang.bsr(x, 63) in [0, -1]
```

The [offline experiment](range.exs) uses the same guard pattern as `sqlite_nif` for signed integers. It compares the two bounds with arithmetic shifts in Ch’s 16–256 bit integer clauses. The 8-bit paths stay unchanged. Offline medians over 30 trials, in ms, on one scheduler are shown below.

| Work | Ranges | Shifts |
|---|---:|---:|
| 1,048,576 UInt64 checks, small | 10.88 | 3.29 |
| 1,048,576 UInt64 checks, high bit set | 11.32 | 13.19 |
| 1,048,576 Int64 checks, small | 19.71 | 3.19 |
| 1,048,576 Int64 checks, Unix nanoseconds | 18.51 | 14.12 |
| Encode and flatten 150k pageviews | 70.12 | 63.33 |
| Encode and flatten 150k four-integer rows, small | 39.74 | 32.86 |
| Encode and flatten 150k four-integer rows, large | 29.00 | 29.15 |

Compare within each row. The guard benchmark includes list traversal. The wire benchmark uses blocks of 1,536 rows. The UInt64 shift was slower for high values in isolation. A blanket change needs measurements on other OTP versions and production ID distributions.

## Reproduce

Use the benchmark branch at the recorded commit, Ch b252bbc, the [Elixir setup](../../README.md#reproduce-a-run), [log dependencies](../../logs/README.md#rerun) and the [disposable server](../../../ch-bench/controlled/README.md#rerun). Only HTTP port 8123 is needed. The recorded machine was an 8 GB Apple M2 running Elixir 1.20.5, OTP 29 and ClickHouse 26.7.1.1315 in OrbStack. Set `CH_HOST` to the dedicated server before starting. Run from the Ch checkout.

```bash
set -e
cd bench/clients
bash setup.sh
bash logs/setup.sh
export MIX_ENV=prod MIX_DEPS_PATH="$PWD/deps"
p=probes/dispatch
out=$(mktemp -d run.XXXXXXXX)
echo "$out"
for pass in 1 2; do
  ERL_FLAGS="+S 1:1" mix run --no-compile "$p/range.exs" > "$out/shift$pass.csv"
done
mix run --no-compile "$p/insert.exs" smoke
for seed in 97 131; do
  CH_SEED="$seed" mix run --no-compile "$p/insert.exs" full > "$out/$seed.csv"
done
python3 -B "$p/report.py" "$out" --audit > "$out/summary.csv"
```

Each VM compiles local variants of the pinned RowBinary source in memory. The offline checks compare 20,170 inputs with Ch including limits, invalid types, nil and very large integers. The insert script compares complete fixture bytes and 297 mixed rows, including nulls, iodata, Unicode, length boundaries and fallback paths. It checks UInt32 and UInt64 underflow and overflow. Every insert checks the stored count and checksum before truncation. Each test drops its own randomly named table. The [query log](raw/server.csv) confirms 726 synchronous inserts including warmups and references.

Keep `--audit` for a fresh run while the server is running. To verify the saved samples offline, run `python3 -B probes/dispatch/report.py probes/dispatch/raw | diff -u probes/dispatch/raw/summary.csv -` from `bench/clients`.
