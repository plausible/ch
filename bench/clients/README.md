# Rerun the ClickHouse client benchmarks

For **plain and Zstd inserts from rows**, use the [controlled suite](../ch-bench/controlled/README.md). It also compares the Logflare Rust pipeline with Ch on raw logs.

[Expanded results](expanded.md) compare Ch, Ch next, Zstandard, Logflare, ReqCH with Explorer, Natch and Pillar. The [original comparison](results.md) backs the three-client numbers in the [Natch discussion](https://github.com/Intellection/natch/commit/ba632034ef280e0db1ef75daf20f77b622ad4572#commitcomment-217938731). No changes to the driver are required.

For Logflare, use the [21-column log comparison](logs/README.md). It runs their synthetic events, Rust mapper and HTTP writer against ClickHouse.

For the cross-language pageview, ch-go and ch-bench workloads, see the [separate setup](../ch-bench/README.md) and [results](../ch-bench/results.md).

For the follow-up measurements, see [RowBinary allocation and process handoff](probes/README.md) and [streamed Zstandard on limited links](probes/zstd/README.md).

## Reproduce a run

Use a fresh checkout of this branch. Record the commit, OS, CPU, memory, Elixir and Erlang versions, and ClickHouse version. The project needs Bash, Python 3, an authenticated GitHub CLI, Elixir with Hex and Rebar, OTP 28 or later for `:zstd`, CMake, OpenSSL headers and a C++17 compiler. Use a platform supported by Explorer's prebuilt library. Allow several minutes. The largest cases hold a million decoded rows in memory.

The reference runs used an Apple M2 with 8 GB, Elixir 1.20.5, OTP 29 (ERTS 17.1.4), ClickHouse 26.7.1.1315 in OrbStack and the same container address for HTTP and native TCP. The server used UTC, the default database, no TLS and no query cache.

### Start a local test server

Skip this step if you can already connect to a local test server as the default user without a password on **both** 8123 and 9000. The root Compose file publishes only 8123. On OrbStack, use the container IP for both ports if available. Otherwise, the following command publishes both ports on loopback. Check that both ports are free before starting it.

```sh
container=$(docker run --rm -d \
  -p 127.0.0.1:8123:8123 -p 127.0.0.1:9000:9000 \
  -e CLICKHOUSE_SKIP_USER_SETUP=1 \
  --ulimit nofile=262144:262144 \
  --tmpfs /var/lib/clickhouse:size=1G --tmpfs /var/log/clickhouse-server:size=100M \
  clickhouse/clickhouse-server@sha256:d7556a3841027651307b5aa08d72b5c467d0241d3db5b67d9e158ef3975626f5)
```

### Build and measure

Run from the root of the checkout. Replace `127.0.0.1` with the local server address if needed. Wait for the version query to succeed. Keep the machine idle and run one suite at a time.

```sh
git rev-parse HEAD
elixir --version
cd bench/clients
export CH_HOST=127.0.0.1
curl -fsSG "http://$CH_HOST:8123/" --data-urlencode "query=SELECT version(), timezone(), getSetting('use_query_cache')"
bash setup.sh
bash run.sh smoke
bash run.sh full
```

- **smoke** checks every expanded variant on 10,000 rows with one warmup and one measured call. Use it for validation only.
- **full** uses identical Elixir input maps with DateTime values. It runs 10k, 100k and 1M inserts with 15, 9 and 5 timed trials. All inserts use synchronous writes. It reads from a million-row table, with 31 grouped, 15 filtered and 5 full scans per variant. The separate UTC map run also uses 5 trials.
- **original** runs the three-client comparison. Use `bash run.sh original` for the workloads and variants in [the original results](results.md). For the exact historical scripts and dependency lock, check out [ccd2da1](https://github.com/plausible/ch/tree/ccd2da19fb910fe1a8aac0f3b953f39c21589953/bench/clients) separately and follow its README.

Each run creates an ignored `run.XXXXXXXX/` folder with logs and `summary.csv`. Recompute the tables from the saved observations with `python3 summarize.py expanded` and `python3 summarize.py raw`. The scripts exclude warmup 0 and check trial counts and table cleanup. To report a rerun, compare median milliseconds and ranges for the same operation and representation. Preserve the recorded logs and attach the new folder separately.

Each invocation creates a randomly named MergeTree table in `default`. It truncates only that table between inserts and drops it on completion. If a process is killed, check its last `scratch` line against the `dropped` lines and remove only the table it created. If you started the disposable container above, run `docker stop "$container"` when finished.

### Sources and adapter choices

The isolated Mix project reads Ch from the checkout. Both recorded runs used [b252bbc](https://github.com/plausible/ch/tree/b252bbc213e72d28053286324a70640e044a8c47). Setup fetches [Natch 28ed868](https://github.com/Intellection/natch/tree/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b), its pinned [clickhouse-cpp](https://github.com/ClickHouse/clickhouse-cpp/tree/69195246a3b39542c397ef27df9f46ec4a4bf206) and seven [Logflare modules](https://github.com/Logflare/logflare/tree/125ba811aa7fbcaee136fd7458d4c04389c61b90/lib/logflare/backends/adaptor/clickhouse_adaptor). Mix runs in prod and builds Natch from source in CMake Release mode. Versions are pinned in [mix.lock](mix.lock) and [setup.sh](setup.sh).

| Variant | Work included in the timer |
|---|---|
| `ch_maps` | Project maps onto ordered lists, encode with Ch and insert via HTTP. |
| `ch_next` | Pack the seven known fields directly into a binary and use precomputed UTC month offsets for 2000–2030, following [#187](https://github.com/plausible/ch/pull/187). This benchmark-only encoder assumes valid numeric ranges and strings shorter than 128 bytes. |
| `ch_zstd`, `ch_next_zstd` | Also compress the SQL and RowBinary with OTP's `:zstd.compress/1` and set Content-Encoding, following [the pre-revert API](https://github.com/plausible/ch/blob/eafa0973aac3455c000f7938694eb8d3a27da808/pages/compression.md#L45-L69). On reads, request Zstandard, verify the header, decompress and decode with Ch. |
| `req_ch` | Elixir maps → Explorer DataFrame → uncompressed Parquet → ReqCH query. Reads use ReqCH's `:explorer` format and return a DataFrame. Only `req_ch_utc` includes conversion back to maps with UTC timestamps. |
| `logflare` | Apply Logflare's actual primitive RowBinary encoders to the seven fields, gzip the rows and use its [HTTP writer](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/lib/logflare/backends/adaptor/clickhouse_adaptor/ingester.ex#L207-L233) through Tesla and Finch. This adapter replaces the application-specific SQL, omits the ingestion pipeline and has no read path. |
| `natch_rows` | Transpose maps and insert via Natch's native protocol with default LZ4 compression. |
| `pillar` | Encode JSONEachRow for writes. Parse JSON and convert field types on reads. |

See [extra.exs](extra.exs) for the adapters. The smaller [encoder experiment](encoder/README.md) separates packing from timestamp conversion. Two minimal struct definitions let the unchanged Logflare module compile without the rest of its application. Its unused backend fallback can produce a compiler warning at ingester.ex:446. The writer receives connection options directly.

## How the comparison works

- [Natch's seven columns and data generators](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/bench/helpers.ex#L44-L161) supply the test data. The table uses MergeTree ordered by id. All insert variants write the same logical values for a given size. Each insert includes encoding, sending and waiting for ClickHouse. Data generation, garbage collection requested before the call, DDL and validation are outside the timer.
- Each round shuffles the clients. A fresh Elixir task calls the driver with existing connection handles. Ch uses a single pooled connection. Natch uses its connection process. Pillar uses the standard Tesla/Mint adapter. The insert loop collects the Natch process before each trial to release previous input. Each case has one warmup and 5 to 31 measured trials. Use the ranges to judge close results.
- Every insert checks the count and a summed ClickHouse hash over all seven fields, then empties the scratch table. Every SELECT checks the result count. Warmups also compare order-independent checksums across all decoded fields after normalizing timestamps to seconds. SELECT timings include full decoding and any indicated output conversion.
- [The upstream script](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/bench/natch_vs_pillar_bench.exs#L44-L207) includes creating and dropping tables in INSERT timings, generates data in one timed variant, and uses different random draw orders in separate SELECT tables. This comparison keeps the SQL and schema, uses one shared table per read test and times client calls separately. It is an independent comparison.

Warmups verify Ch next and Logflare bytes against Ch. The `bytes` line reports the uncompressed and compressed sizes of a reconstructed SQL plus RowBinary request body, excluding HTTP headers. The read checksum materializes Explorer values outside the timer for the DataFrame case. Only the UTC map comparison times the conversion for every client.

These are single-caller local latencies. They do not measure peak memory, concurrent throughput or performance across remote networks.

## Original three-client comparison

These are the median times in milliseconds for one million rows in [the Natch thread](https://github.com/Intellection/natch/commit/ba632034ef280e0db1ef75daf20f77b622ad4572#commitcomment-217938731). Each cell uses five timed calls. Lower is better.

| Workload | Ch | Natch | Pillar |
|---|---:|---:|---:|
| Insert prepared input | 967 | 1,318 | 5,405 |
| Read all rows | 1,414 | 629 | 6,392 |
| Insert identical row maps | 1,041 | 2,644 | 5,405 |
| Read identical UTC row maps | 1,826 | 1,318 | 5,696 |

The first two rows use different representations. The insert used Ch lists with DateTime values, Natch columns with Unix seconds and Pillar maps with DateTime values. The read returned Ch lists, Natch columns and Pillar maps. The last two rows include the work to accept or return the same values and shapes. The UTC read was a separate run, including a fresh set of Pillar timings.

See [results by workload](results.md) and [all medians and ranges](raw/summary.csv). In that CSV the first two rows of this table correspond to `default/insert_1000000` with `ch`, `natch_unix`, `pillar` and `default/all` with `ch`, `natch_cols`, `pillar`. The log files contain the individual samples in microseconds. Index 0 is the warmup.

The [batching counts](raw/batching.csv) came from a separate check of `system.query_log` for the five insert tables in the logs. The column `batched` is `ProfileEvents['AsyncInsertQuery']`. Counts include warmups. The script needs no access to the query log. To recompute the included summary without a database or network access, run `python3 summarize.py raw`. The CSV reports milliseconds. Its final column divides Pillar's median by the client median for each workload.

### Original variant names

| Case | Ch | Natch | Pillar |
|---|---|---|---|
| Prepared input with DateTime values | `ch` lists | `natch_cols` columns | `pillar` maps |
| Identical input maps with DateTime values | `ch_maps` includes conversion to lists | `natch_rows` includes conversion to columns | `pillar` |
| Prepared Unix seconds | `ch_unix` lists | `natch_unix` columns | No equivalent tested |
| Standard reads | `ch` lists | `natch_cols` columns or `natch_rows` maps | `pillar` maps |
| Atom-keyed maps with Unix seconds | `ch_unix_maps` | `natch_rows` | No equivalent tested |
| String-keyed maps with UTC DateTime | `ch_utc` | `natch_utc` | `pillar` in the utc_maps run |

[Ch uses binary rows over HTTP](https://github.com/plausible/ch/blob/b252bbc213e72d28053286324a70640e044a8c47/lib/ch/query.ex#L254-L277). The standard read decodes an unzoned DateTime as a NaiveDateTime. Ch's Unix cases explicitly declare the known wire types and read or write the four timestamp bytes as UInt32. This applies to this DateTime column only. [Natch returns Unix seconds](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/native/natch_fine/src/select.cpp#L467-L470). [Pillar parses JSON and converts values](https://github.com/balance-platform/pillar/blob/3edbedc54ed284a2629f654dbecb666794a73fbc/lib/pillar/response_parser.ex#L11-L18). The UTC map case uses explicit UTC decoding for Ch and converts Natch's timestamps and keys inside the timed operation.
