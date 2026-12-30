# Ch and the ch-bench clients

**For insert comparisons, use the [controlled results](controlled/README.md).** The older tables below mix compression settings and include prefilled columns or blocks. The Logflare entry here adapts Elixir primitives to pageviews. The [log comparison](controlled/README.md#logflare-logs) exercises its Rust mapper.

**Packing each pageview directly into RowBinary cut Ch’s median insert time from 167 ms to 61 ms.** On this machine that put the prototype close to ch-go at 68 ms. On a single-site read Ch took 5.8 ms, compared with 3.8 ms for ch-go and 5.4 ms for Natch.

These are measurements from one Apple M2 with 8 GB and ClickHouse 26.7.1.1315 in OrbStack. [Rerun the benchmarks](README.md) or inspect the [sample counts, ranges, medians and means](raw/summary.csv). The clients use different interfaces, data structures and compression. Small differences can change with client order, garbage collection or background merges.

A [fresh build and repeat run](repeat/summary.csv) changed the order. Ch took 189 ms, Ch next 68 ms and ch-go 61 ms. Both runs support a large improvement over Ch for this fixed schema. The small difference between Ch next and ch-go changed direction.

## Plausible-style pageviews

Medians in **milliseconds**. Smaller is better. All clients use the same synthetic values and the same MergeTree sort key. The 10k inserts have nine trials. The 150k inserts and scans have two passes of five trials, with the second in reverse order. Filtering for one site returns 1,500 of 150,000 rows and has eleven trials. A dash marks a path we did not measure.

| Client | Insert 10k | Insert 150k | Read one site | Read all 150k |
|---|---:|---:|---:|---:|
| Ch | 11.94 | 167.27 | 5.79 | 144.76 |
| Ch next | 6.35 | 61.28 | — | — |
| Ch + Zstd | 12.71 | 455.80 | 6.48 | 390.75 |
| Ch next + Zstd | 9.82 | 106.46 | — | — |
| Natch columns | 12.90 | 246.93 | 5.39 | 318.06 |
| ReqCH + Explorer | 16.21 | 475.13 | 6.50 | 46.36 |
| Logflare Elixir primitives (adapted) | 24.89 | 362.70 | — | — |
| Pillar | 37.46 | 1165.67 | 13.02 | 974.24 |
| ch-go | 5.92 | 68.06 | 3.81 | 26.62 |
| clickhouse-go | 6.16 | 57.15 | 3.65 | 47.69 |
| chconn | 6.06 | 52.58 | 3.55 | 20.77 |
| Uptrace | 7.53 | 63.98 | 3.36 | 42.86 |
| Mailru | 20.80 | 282.81 | 7.12 | 312.62 |
| clickhouse-cpp | 5.40 | 51.51 | 3.31 | 17.20 |
| Rust clickhouse-rs | 11.06 | 61.76 | 3.13 | 13.78 |
| Rust clickhouse-driver | 5.71 | 45.10 | 3.72 | 37.34 |
| Rust clickhouse (HTTP) | 75.04 † | 55.85 | 3.88 | 35.84 |
| ClickHouse Java | 8.34 | 58.87 | 6.06 | 60.93 |
| ClickHouse JDBC | 12.10 | 89.55 | 7.38 | 64.33 |
| Python clickhouse-driver | 11.59 | 168.35 | 3.87 | 74.97 |

† The pinned Rust HTTP library discards insert URL settings. ClickHouse queued its ten small requests including warmup. The time includes that wait. All other entries in the table had zero async insert events. The two native Rust clients now set `async_insert=0` on the connection. Their [earlier queued trials](raw/queued.csv) are excluded. No server defaults were changed.

**What work is included?** Inputs are prepared in each API’s preferred shape. Ch encodes ordered lists, Natch starts with columns, ReqCH converts Elixir maps through Explorer and Parquet, and Pillar starts with maps. The adapter applies Logflare’s Elixir RowBinary primitives, gzip and HTTP writer to this schema. The C++ client starts with a populated block. Several native clients count rows in typed column blocks. Ch streams decoded lists, Natch returns columns, and ReqCH leaves the result in a DataFrame. See the [same-map Elixir comparison](../clients/expanded.md) for another workload that charges each client for transforming the same input.

### What to optimize in Ch

1. **Pack by schema.** The prototype uses a fixed layout and known short strings. It writes one growing binary. Here the timestamp is already an integer, so the speedup does not depend on converting dates. Test a reusable encoder with normal type and range checks, lengths of 127 and 128 bytes, Unicode, nested values, nulls and timestamp precision before considering driver changes. See [#187](https://github.com/plausible/ch/pull/187) and the [earlier encoder experiment](../clients/encoder/README.md).
2. **Profile allocation during repeated writes.** In both five-trial passes Ch slowed sharply in trials four and five. In a [separate 21-trial run](raw/sustained.csv) the fifth Ch call took 682 ms. ClickHouse [logged 73 ms](raw/server.csv) for it. The client timer includes encoding, transfer and waiting. The gap merits profiling before attributing it to garbage collection or a specific function.
3. **Use bounded reads for large results.** On the same 150k rows streaming decoded Ch chunks took 145 ms. Materializing the whole result with `Ch.query!` took 361 ms. The two paths give the caller different memory lifetimes. For a single site, the gap was under a millisecond. Preserve decode and boundary checks when optimizing.

| Diagnostic or transfer control | Insert 10k | Insert 150k | Read one site | Read all 150k |
|---|---:|---:|---:|---:|
| Ch flattened | 12.31 | 392.21 | — | — |
| Ch pre-encoded | 5.29 | 46.81 | — | — |
| Ch buffered query | — | — | 6.53 | 360.56 |
| curl | 9.00 | 38.21 | 9.71 | 16.29 |
| clickhouse-client | 6.00 | 74.50 | 3.00 | 12.50 |

Flattening the normal encoder’s output inside the timer did not reproduce the packing gain. Pre-encoding outside the timer measures how far the remaining transport and server work can go. Both CLI controls upload a prepared RowBinary file. curl discards downloaded bytes. clickhouse-client runs in the server container with Null output and receives inserts over Docker stdin. Its timing resolution is coarse.

### Repeated 150k inserts

One warmup and 21 serial writes per client. Times in ms. Throughput divides 3.15 million rows by total measured time and includes slow calls.

| Writer | Min | Median | Max | Mean | Million rows/s |
|---|---:|---:|---:|---:|---:|
| Ch | 110.9 | 179.1 | 682.0 | 288.9 | 0.52 |
| Ch next | 59.9 | 67.9 | 99.2 | 71.4 | 2.10 |
| ch-go | 61.1 | 75.8 | 234.8 | 90.6 | 1.66 |
| Natch columns | 242.5 | 273.4 | 585.6 | 348.0 | 0.43 |
| Ch + Zstd | 151.1 | 422.2 | 644.5 | 377.9 | 0.40 |
| Ch next + Zstd | 91.8 | 101.2 | 156.5 | 109.1 | 1.37 |
| Ch pre-encoded | 44.1 | 47.2 | 67.3 | 48.6 | 3.09 |

The packed variant reached about four times Ch’s throughput here. Erlang’s native `:zstd` increased elapsed time for both encoders on this local link. The [upload experiment](../clients/probes/zstd/README.md) measures the effect of streaming and limiting bandwidth.

## Synthetic inserts

The [ch-go insert cases](https://github.com/ClickHouse/ch-go/blob/b0103443cff0a3e84b00f6c98a113753d89abf00/insert_bench_test.go) use a Null table. Medians in ms across five trials, no compression. The Go driver receives a prebuilt typed column. Ch receives row lists. These cases isolate different costs from the MergeTree pageviews above.

| Client | Int64 10k | 100k | 1M | 16-byte string 10k | 100k | 1M | 4 KiB string 10k | 100k |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Ch | 1.64 | 8.29 | 124.75 | 1.32 | 8.09 | 94.16 | 14.59 | 129.44 |
| ch-go b010344 | 0.94 | 4.57 | 5.98 | 1.23 | 2.45 | 17.23 | 26.19 | 363.98 |

The large string case repeats one 4 KiB binary in Ch, while Go holds a contiguous string column. Avoid extrapolating these results to unique log messages. The largest input is 409.6 MB before length prefixes.

For [ch-bench’s original write shape](https://github.com/ClickHouse/ch-bench/tree/1c9e8e92fb9684a40a5ff4ac36acce0d2662511f/ch-write-bench-faster) the data is 5,000 copies of a block of 60,000 UInt64 ones. A single streaming INSERT and 5,000 separately acknowledged INSERTs are different tests. The data compresses exceptionally well.

| Writer | One INSERT, median of 3 (s) | 5,000 INSERTs, one run (s) |
|---|---:|---:|
| Ch | 3.186 | 7.454 |
| Ch + Zstd | 3.109 | 7.961 |
| ch-go + LZ4 | 0.737 | 5.625 |
| clickhouse-go + LZ4 | — | 6.056 |

Ch packs one block per trial and reuses it. Go starts with a populated UInt64 slice. Each driver pays for any compression. The pinned clickhouse-go version lacks batch flush support.

## Synthetic reads

`SELECT number FROM system.numbers_mt LIMIT n`. The 12M case has five trials for every library in the cross-language suite. The original 500M case transfers 4 GB before any compression. It has three trials per measured client. We kept Python and Mailru at 12M to prioritize inserts. These are warm, same-machine measurements. Upstream reports best times from different hardware.

| Client | 12M (ms) | 500M (s) |
|---|---:|---:|
| Ch | 287.72 | 11.485 |
| ch-go | 24.91 | 1.192 |
| clickhouse-go | 264.28 | 12.202 |
| chconn | 24.74 | 1.076 |
| Uptrace | 283.35 | 13.296 |
| Mailru | 2477.98 | — |
| clickhouse-cpp | 25.19 | 1.068 |
| Rust clickhouse-rs | 23.98 | 1.202 |
| Rust clickhouse-driver | 22.48 | 1.084 |
| Rust clickhouse (HTTP) | 124.75 | 5.034 |
| ClickHouse Java | 252.37 | 10.319 |
| ClickHouse JDBC | 294.77 | 11.829 |
| Python clickhouse-driver | 1001.83 | — |

| Transfer or discard control | 12M (ms) | 500M (s) |
|---|---:|---:|
| Ch raw RowBinary | 39.22 | 1.917 |
| curl | 63.95 | 1.847 |
| clickhouse-client | 33.00 | 0.396 |

Ch raw verifies the byte count with decoding disabled. The difference from typed Ch includes allocating row lists and decoding. Native block readers can consume a column with much less per-row work.

## Verification

In a [separate check](verify.exs), both Ch.query! and Ch.stream matched all fields in 150,000 ordered pageviews. Both also [passed](raw/reads.log) 10,000 rows with nulls and UTF-8 strings of 127 and 128 bytes, where the RowBinary length prefix grows from one byte to two. These cases used a maximum block size of 4,093.

The [audit](raw/checks.csv) accounts for 682 pageview inserts including warmups, totaling 68.7 million rows. Each writer’s destination matched the expected count and sum of all-column row hashes after the series. The server logged the expected row count for every INSERT. The checksum is order-independent. It can detect many data errors but cannot prove field-level correctness of every returned row. Timed readers verify counts. Some also check user IDs. CLI controls check bytes or successful execution. Null tables cannot validate stored values.
