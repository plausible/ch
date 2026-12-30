# Ch and Logflare on OpenTelemetry logs

For the [matched plain, Zstd and gzip results](../../ch-bench/controlled/README.md#logflare-logs), start with the controlled suite. It runs the Rust mapper on every path. The earlier experiments below also separate the cost of mapping, encoding, compression and upload.

**Starting at raw events, the two gzip paths were close.** For 60,000 logs, Logflare took 968 ms and Ch took 983 ms. At that size, changing from gzip to Zstd on the Ch path saved 304 ms. For already mapped events Ch beat the separate Elixir encoder. Logflare normally skips that intermediate representation.

## From raw events to a ClickHouse acknowledgement

Median milliseconds per synchronous insert on a local server. All rows come from Logflare's own synthetic log generator. Each writer starts with the same ETS records. Lower is faster.

| Logs | Trials | Logflare, gzip | Ch, gzip | Ch, plain | Ch, Zstd 1 | Logflare Rust encoder + Ch, Zstd 1 |
|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 15 | 26.4 | 30.6 | 23.8 | 25.6 | 20.2 |
| 10,000 | 9 | 168.5 | 175.2 | 104.1 | 115.8 | 108.1 |
| 60,000 | 7 | 967.6 | 982.6 | 573.0 | 678.7 | 592.2 |

The 60,000-row gzip ranges overlap at 922–1,132 ms for Logflare and 938–1,234 ms for Ch. For 60,000 logs the fastest local median used the fused Rust encoder with Ch and no compression, at 544 ms. See [all ranges](raw/summary.csv) before interpreting small differences.

### What costs time at 60,000 logs?

- **Mapping and encoding** took 249 ms with Logflare's Rust mapper writing directly to RowBinary. The same mapper returning Elixir maps followed by Ch took 273 ms.
- **Compression alone** on the same 95.08 MB of RowBinary took 404 ms with Logflare's row-fed gzip stream, 393 ms with whole-batch gzip and 70 ms with whole-batch OTP Zstd level 1. Gzip produced 4.28 MB. Zstd produced 3.34 MB.
- **HTTP and ClickHouse** took 264 ms for Logflare and 268 ms for Ch to post the exact same gzip bytes. That leaves little evidence of a material HTTP client advantage here.

## With less upload bandwidth

Median milliseconds for 10,000 raw logs. The simulated link limits upload to 100 Mbit/s and adds 20 ms of response delay. The second fixture changes only the IDs.

| Input and link | Trials | Logflare, gzip | Ch, gzip | Ch, plain | Ch, Zstd 1 | Logflare Rust encoder + Ch, Zstd 1 |
|---|---:|---:|---:|---:|---:|---:|
| Upstream, local | 9 | 168.5 | 175.2 | 104.1 | 115.8 | 108.1 |
| Upstream, simulated | 7 | 242.3 | 254.3 | 1,419.2 | 213.0 | 164.8 |
| Random IDs, local | 9 | 199.9 | 217.9 | 110.8 | 124.5 | 128.0 |
| Random IDs, simulated | 7 | 451.8 | 437.3 | 1,465.4 | 338.4 | 295.4 |

The randomized IDs raised the Logflare gzip size from 0.71 to 1.42 MB. Plain Ch was faster locally and much slower with limited bandwidth. Zstd had the lowest median on the simulated link, but results varied. For example, Ch with Zstd ranged from 248 to 945 ms on randomized IDs. Test the intended link and payload before choosing a default.

## Why the Elixir encoder comparison looks different

Starting with **10,000 mapped logs**, Ch took 105 ms to project fields, encode and materialize one binary. Logflare's standalone Elixir `Ingester.encode_batch/2` took 231 ms. Including whole-batch gzip, HTTP and ClickHouse, the medians were 262 ms and 402 ms respectively. At 1,000 logs the encoder timings were much closer at 6.0 and 7.2 ms.

The log attributes include many short keys and values. For lengths below 128, [Ch](../../../lib/ch/row_binary.ex#L180-L194) puts an integer byte into iodata. [Logflare's Elixir encoder](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/lib/logflare/backends/adaptor/clickhouse_adaptor/row_binary_encoder.ex#L48-L52) creates a one-byte binary. Our [controlled experiment](raw/prefix.log) changed only the length prefixes in a temporary copy of that encoder. The output stayed byte-identical at 15,815,462 bytes. The flat size of the iodata fell from 10.82 to 8.37 million BEAM words, and the median time over nine trials fell from 348 to 171 ms. This separate run had more timing variation than the encoder comparison. Compare the two variants within each run. Flat size describes the output term. We did not measure peak memory. The Rust encoder already writes directly to a binary.

## What this measures

The [earlier seven-field comparison](../expanded.md) used Logflare's Elixir primitives and gzip. It skipped the mapping step and sent Ch's rows uncompressed. Logflare's [original switch from Ch](https://github.com/Logflare/logflare/pull/2893) cited simpler connection handling with Finch for a fixed schema. Their [later work](https://github.com/Logflare/logflare/pull/3759) combined field mapping and encoding in Rust. They then [moved encoding to parallel processors](https://github.com/Logflare/logflare/pull/3837).

We used Ch [b252bbc](https://github.com/plausible/ch/tree/b252bbc213e72d28053286324a70640e044a8c47) and Logflare [125ba81](https://github.com/Logflare/logflare/tree/125ba811aa7fbcaee136fd7458d4c04389c61b90). The default input is their [realistic log generator](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/bench/support/clickhouse_pipeline_bench_data.exs#L561-L581). It creates synthetic checkout logs with request metadata, resource attributes, JSON messages and error stacks. The `ids_*` cases replace only the sequential event, trace, span and request IDs with independent pseudorandom values. Both use the same [21 inserted columns](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/lib/logflare/backends/adaptor/clickhouse_adaptor/query_templates.ex#L159-L202), MergeTree ordering, codecs and indexes. TTL is off because the fixture dates to 2023.

| Stage in [summary.csv](raw/summary.csv) | Input and work inside the clock |
|---|---|
| `insert` | Raw events in ETS through mapping, RowBinary, optional compression, HTTP upload and synchronous ClickHouse reply. |
| `map_encode` | Same ETS reads and parallel processing, ending at one binary per log. |
| `compress` | Already encoded Logflare rows. One gzip stream fed row by row, whole-batch gzip or whole-batch OTP Zstd level 1. |
| `post` | Same prebuilt Logflare rows or identical gzip bytes. Includes the server's decompression, parsing, indexing and write. |
| `encode` | Already mapped LogEvent structs, one caller. Ch includes projection to ordered lists. Both materialize one binary for the batch. |
| `mapped_insert` | Same prepared events. Logflare uses its public Elixir `Ingester.insert/5`. Ch encodes all rows and sends them plain or with the same `:zlib.gzip/1`. |
| `prefix` | [Offline experiment](prefix.exs) on the prepared events. Checks exact byte equality before comparing iodata representations. |

### Implementation details

- `lf_gzip` in the raw-event comparison runs Logflare's [own processor benchmark module](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/bench/clickhouse_processor_rowbinary.exs#L23-L88) with its production Rust mapper in release mode. It feeds each binary into one gzip stream, then calls [Ingester.insert_compressed/5](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/lib/logflare/backends/adaptor/clickhouse_adaptor/ingester.ex#L207-L233) over Tesla and Finch. The [pipeline](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/lib/logflare/backends/adaptor/clickhouse_adaptor/pipeline.ex#L46-L88) defaults to 60,000 events or five seconds. This test starts with a full batch and omits Broadway, queue replacement, batch wait, concurrent uploads and retries under load.
- `ch_*` uses the same mapper with map output and the same six-worker limit and 1,000-row chunks. Each worker projects fields and calls the public `Ch.RowBinary.encode_row/2`. This processes the types and configuration UUID on each call. Logflare prepares the configuration UUID once. The Ch adapter writes the mapper's nanoseconds as Int64 to preserve the full DateTime64(9) precision. `fused_ch_*` keeps Logflare's Rust encoder and changes the compression or HTTP client. These variants use Ch's existing pre-encoded insert support. No production driver changes.
- [load.exs](load.exs) loads the original mapper library directly, the original schema and the upstream benchmark helper. [extra.exs](../extra.exs) defines the fields of the two application structs used here. The queue lookup is the successful ETS operation from Logflare. The upstream schema uses `typed_ecto_schema`, which brings in Ecto. No application or external services are required beyond local ClickHouse.
- One persistent HTTP connection per writer. Each randomized round runs each case once in a fresh caller. Setup, explicit pre-call garbage collection, fixture generation, validation and DDL are untimed. Round 0 warms up. Timings in the logs are microseconds. Medians for different stages come from independent calls and need not add up.
- SQL goes in the URL. Both clients use `async_insert=0`, `max_execution_time=10` and `low_cardinality_allow_in_native_format=0`. The test server defaults to asynchronous inserts, so the explicit override matters. Every insert checks the count and sum of ClickHouse hashes over all input columns against the first Logflare write. It sorts map keys before hashing because the encoders write entries in different orders. The two byte counts in each log show the raw, gzip and Zstd body sizes for Logflare and Ch, excluding HTTP framing.

The [server query log totals](raw/query_log.csv) match all 554 inserts in the recorded full suite, including reference writes and warmups. ClickHouse wrote 7,709,000 rows across six temporary tables. No inserts used the asynchronous queue. All six tables were dropped.

## Rerun

Follow the [parent setup](../README.md) for dependencies and a disposable local ClickHouse server. This suite uses only port 8123, with the default database, no password, UTC and no TLS. Also install Rust with Cargo. We used Rust 1.98.0, macOS on an Apple M2 with 8 GB, Elixir 1.20.5, OTP 29.2.1 and ClickHouse 26.7.1.1315 in OrbStack. Run from the repository root and replace the host if needed.

```sh
cd bench/clients
export CH_HOST=127.0.0.1
bash setup.sh
bash logs/setup.sh
bash logs/run.sh smoke
bash logs/run.sh full
python3 logs/summarize.py run.XXXXXXXX
```

If Rust is managed by mise without a default version, run `mise x rust@1.98.0 -- bash logs/setup.sh` for the second setup step. Use the directory printed by the full run for the last command. Without an argument it checks [the recorded logs](raw/) and reproduces the summary. Keep reruns separate. Use one suite at a time. The smoke check exercises 1,200 rows, including a partial processor chunk. Check each log's `scratch` and `dropped` lines. If interrupted, remove only the named scratch table. Check the matching stderr file on failure. Warnings about unused backend clauses and Jason protocol consolidation are expected when loading the standalone modules.

The [local relay](../probes/link.py) caps upload at 100 Mbit/s and delays the first response bytes by 20 ms. This simulates one network condition. It does not model packet loss, TLS, or real production throughput.
