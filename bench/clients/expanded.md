# Client comparison with identical insert input

**For rankings with compression held constant, see the [pageview and log runs](../ch-bench/controlled/README.md).** This earlier seven-field test includes different compression defaults. Its adapted Logflare entry skips the Rust mapper.

Ch next was the fastest writer for this seven-column fixture. A million Elixir maps took 491 ms, compared with 1,032 ms for Ch. The [encoder experiment](encoder/README.md) separates direct packing from timestamp conversion.

The [rerun guide](README.md) explains the setup and each adapter. These are medians in milliseconds on an Apple M2 with ClickHouse 26.7.1.1315. Lower is better. See the [ranges and sample counts](expanded/summary.csv) and [raw logs](expanded/).

## Synchronous inserts

All variants start with the same atom-keyed Elixir maps, including DateTime values. Each call includes adapting the maps, encoding, any compression, transmission and the server response. The three batch sizes have 15, 9 and 5 trials per variant.

| Writer | 10,000 rows | 100,000 rows | 1,000,000 rows |
|---|---:|---:|---:|
| Ch | 11.45 | 125.83 | 1,031.65 |
| Ch next | 5.78 | 65.87 | 490.86 |
| Ch with Zstandard | 13.64 | 125.88 | 1,147.18 |
| Ch next with Zstandard | 8.78 | 82.94 | 663.66 |
| ReqCH via Explorer | 13.02 | 138.12 | 1,698.36 |
| Logflare Elixir primitives (adapted) | 27.08 | 249.28 | 2,458.90 |
| Natch row maps | 14.39 | 193.60 | 2,426.35 |
| Pillar | 49.40 | 504.37 | 5,790.17 |

ReqCH includes building an Explorer DataFrame from the maps and serializing Parquet. The Logflare adapter uses Elixir RowBinary functions and the gzip HTTP writer with this schema. The [log comparison](logs/README.md) tests Logflare’s 21-column schema and Rust mapper with matching gzip settings. Ch next is specific to the generated values. The [earlier comparison](results.md) also tested prepared lists and columns.

### Zstandard request size

The following figures use the SQL plus RowBinary body, excluding HTTP headers. The warmup reconstructs that body and checks that it decompresses to the same bytes. The timed writes include compression using Erlang’s default level.

| Rows | Plain bytes | Zstandard bytes | Reduction |
|---:|---:|---:|---:|
| 10,000 | 507,654 | 222,216 | 56.2% |
| 100,000 | 5,072,981 | 2,219,167 | 56.3% |
| 1,000,000 | 50,718,729 | 22,209,336 | 56.2% |

At one million rows the smaller request cost 116 ms on Ch and 173 ms on Ch next compared with plain local inserts. Remote links may change this trade-off.

## Reads from one million rows

The grouped query returns five rows and the filter returns 9,918. These workloads have 31 and 15 trials. Both full scans have 5. The first three columns stop at each driver’s result. The last column times a separate run where every driver returns string-keyed maps with UTC timestamps.

| Reader and usual result | Grouped | Filtered | Full scan | Full scan to UTC maps |
|---|---:|---:|---:|---:|
| Ch lists | 7.33 | 34.11 | 1,439.73 | 1,974.36 |
| Ch lists with Zstandard | 7.50 | 34.10 | 1,569.27 | — |
| ReqCH Explorer DataFrame | 7.64 | 28.31 | 224.54 | 3,486.64 |
| Natch columns | 8.53 | 30.36 | 636.75 | — |
| Natch row maps | 7.01 | 28.91 | 660.27 | 1,316.89 |
| Pillar row maps | 8.35 | 71.76 | 6,263.29 | 5,943.12 |

A dash means the combination was not timed. ReqCH keeps the Parquet result in a DataFrame until the caller requests Elixir rows. Natch returns integer timestamps. Ch next and Logflare are write-only experiments.

All stored counts and checksums matched. Warmup checks covered decoded reads, byte parity for both custom encoders, and Zstandard round trips. The samples measure one caller on a local server.
