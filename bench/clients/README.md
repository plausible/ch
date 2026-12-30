# Ch, Natch and Pillar on one ClickHouse server

These are the median times in milliseconds for one million rows in [the Natch thread](https://github.com/Intellection/natch/commit/ba632034ef280e0db1ef75daf20f77b622ad4572#commitcomment-217938731). Each cell uses five timed calls. Lower is better.

| Workload | Ch | Natch | Pillar |
|---|---:|---:|---:|
| Insert prepared input | 967 | 1,318 | 5,405 |
| Read all rows | 1,414 | 629 | 6,392 |
| Insert identical row maps | 1,041 | 2,644 | 5,405 |
| Read identical UTC row maps | 1,826 | 1,318 | 5,696 |

The first two rows use different representations. The insert used Ch lists with DateTime values, Natch columns with Unix seconds and Pillar maps with DateTime values. The read returned Ch lists, Natch columns and Pillar maps. The last two rows include the work to accept or return the same values and shapes. The UTC read was a separate run, including a fresh set of Pillar timings.

See [results by workload](results.md) and [all medians and ranges](raw/summary.csv). In that CSV the first two rows above correspond to `default/insert_1000000` with `ch`, `natch_unix`, `pillar` and `default/all` with `ch`, `natch_cols`, `pillar`. The log files contain the individual samples in microseconds. Index 0 is the warmup.

## Reproduce the run

Use a local test instance of ClickHouse with the default database, UTC time zone and passwordless access for the default user. Both HTTP (8123) and native TCP (9000) must be reachable at the same address. This repository’s Compose file only publishes port 8123. Use the container IP if your host can reach both ports directly. Otherwise, also bind port 9000 to the loopback interface. The scripts create, truncate and drop only their own randomly named MergeTree tables. They leave server configuration alone.

The local run used an Apple M2 with 8 GB, Elixir 1.20.5, Erlang/OTP 29 (ERTS 17.1.4), ClickHouse 26.7.1.1315 in OrbStack, and the same container address for both ports. It used HTTP without TLS and Natch's default LZ4 compression. ClickHouse's query cache was off. Each test used one caller at a time. Allow several minutes and enough memory to decode a million JSON rows.

You need Elixir with Hex and Rebar, an authenticated GitHub CLI, CMake, OpenSSL development headers, a C++17 compiler and Python 3. Start in the root of this checkout. Set `CH_HOST` to your local test server address.

```sh
cd bench/clients
bash setup.sh
CH_HOST=127.0.0.1 bash run.sh
```

The Mix project uses Ch from this checkout. The recorded run used [Ch b252bbc](https://github.com/plausible/ch/tree/b252bbc213e72d28053286324a70640e044a8c47). The setup script fetches [Natch 28ed868](https://github.com/Intellection/natch/tree/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b), its pinned [clickhouse-cpp](https://github.com/ClickHouse/clickhouse-cpp/tree/69195246a3b39542c397ef27df9f46ec4a4bf206) and Hex dependencies including [Pillar 0.40.0](https://hex.pm/packages/pillar/0.40.0). Natch's project labels that revision 0.3.0. The test built the C++ library in Release mode with CMake and ran Mix in prod.

The run script writes to a new directory. To check a smaller insert after setup, run `CH_HOST=127.0.0.1 SYNC=1 MIX_ENV=prod mix run --no-compile compare.exs insert 10000`.

The [batching counts](raw/batching.csv) came from a separate check of `system.query_log` for the five insert tables in the logs. The column `batched` is `ProfileEvents['AsyncInsertQuery']`. Counts include warmups. The script needs no access to the query log. To recompute the included summary without a database or network access, run `python3 summarize.py raw`. The CSV reports milliseconds. Its final column divides Pillar's median by the client median for each workload.

## How the comparison works

- [Natch's seven columns and data generators](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/bench/helpers.ex#L44-L161) supply the test data. The table uses MergeTree ordered by id. All insert variants write the same logical values for a given size. Each insert includes encoding, sending and waiting for ClickHouse. Data generation, garbage collection requested before the call, DDL and validation are outside the timer.
- Each round shuffles the clients. A fresh Elixir task calls the driver with existing connection handles. Ch uses a single pooled connection. Natch uses its connection process. Pillar uses the standard Tesla/Mint adapter. The insert loop collects the Natch process before each trial to release previous input. Each case has one warmup and 5 to 31 measured trials. Use the ranges to judge close results.
- Every insert checks the count and a summed ClickHouse hash over all seven fields, then empties the scratch table. Every SELECT checks the result count. Warmups also compare order-independent checksums across all decoded fields after normalizing timestamps to seconds. SELECT timings include full decoding and any indicated output conversion.
- [The upstream script](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/bench/natch_vs_pillar_bench.exs#L44-L207) includes creating and dropping tables in INSERT timings, generates data in one timed variant, and uses different random draw orders in separate SELECT tables. This comparison keeps the SQL and schema, uses one shared table per read test and times client calls separately. It is an independent comparison.

## Which variants to compare

| Case | Ch | Natch | Pillar |
|---|---|---|---|
| Prepared input with DateTime values | `ch` lists | `natch_cols` columns | `pillar` maps |
| Identical input maps with DateTime values | `ch_maps` includes conversion to lists | `natch_rows` includes conversion to columns | `pillar` |
| Prepared Unix seconds | `ch_unix` lists | `natch_unix` columns | No equivalent tested |
| Standard reads | `ch` lists | `natch_cols` columns or `natch_rows` maps | `pillar` maps |
| Atom-keyed maps with Unix seconds | `ch_unix_maps` | `natch_rows` | No equivalent tested |
| String-keyed maps with UTC DateTime | `ch_utc` | `natch_utc` | `pillar` in the utc_maps run |

[Ch uses binary rows over HTTP](https://github.com/plausible/ch/blob/b252bbc213e72d28053286324a70640e044a8c47/lib/ch/query.ex#L254-L277). The standard read decodes an unzoned DateTime as a NaiveDateTime. Ch's Unix cases explicitly declare the known wire types and read or write the four timestamp bytes as UInt32. This applies to this DateTime column only. [Natch returns Unix seconds](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/native/natch_fine/src/select.cpp#L467-L470). [Pillar parses JSON and converts values](https://github.com/balance-platform/pillar/blob/3edbedc54ed284a2629f654dbecb666794a73fbc/lib/pillar/response_parser.ex#L11-L18). The UTC map case uses explicit UTC decoding for Ch and converts Natch's timestamps and keys inside the timed operation.

These measurements cover local elapsed time at concurrency one. They do not isolate the cost of a protocol or measure production throughput under load, peak memory, or the effect of remote networks.
