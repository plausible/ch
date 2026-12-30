# Zstandard over a limited upload link

**For large inserts, start with one Zstd stream per request and a [128 KiB binary target](blocks/README.md).** The original fixed-row experiment below uses 512–2,048 rows per block. At 100 Mbit/s, level 3 cut the median time for 150k pageviews from 1,082 ms uncompressed to 273 ms. At 1 Gbit/s, level 1 took 118 ms. Whole-batch compression is a simpler option for small inserts.

These measurements used a **simulated link** and a real local ClickHouse 26.7.1.1315 server. The relay limited the upload and added 20 ms of response delay. The clients ran on an M2 with 8 GB, Elixir 1.20.5 and OTP 29.2.1. Test the actual deployment before extrapolating.

## Same rows, different ways to send them

Stock Ch encoder, 150,000 [synthetic pageviews](../pageviews.exs), one synchronous MergeTree insert per trial. The table shows [five-trial medians](sweep/summary.csv) in ms. Sizes are decimal MB for the SQL and RowBinary body before HTTP framing.

| Request | Body | 100 Mbit/s | 1 Gbit/s |
|---|---:|---:|---:|
| Plain, 512 rows per block | 12.43 MB | 1,082 | 157 |
| Plain, 2,048 rows per block | 12.43 MB | 1,082 | 153 |
| Whole batch, level 3 | 2.46 MB | 651 | 450 |
| Single stream, 512 rows, level 1 | 2.72 MB | 287 | 118 |
| Single stream, 512 rows, level 3 | 2.46 MB | 273 | 132 |
| Single stream, 2,048 rows, level 1 | 2.72 MB | 297 | 128 |
| Single stream, 2,048 rows, level 3 | 2.46 MB | 277 | 152 |

The [old API test](https://github.com/plausible/ch/blob/eafa0973aac3455c000f7938694eb8d3a27da808/test/ch/compression_test.exs#L125-L149) compresses the final request. That path must build and compress the body before starting the upload. Streaming lets encoding, compression, transfer and server work overlap. It also avoids constructing a full batch of RowBinary iodata. The [GC probe](../README.md) shows why this distinction can matter. We did not trace GC inside these requests. Whole-batch results varied widely, e.g. 409–787 ms at 100 Mbit/s.

At 100 Mbit/s the extra 257 KB for level 1 takes about 21 ms to send. At 1 Gbit/s it costs about 2 ms. The smaller request helps more on the slower link. The best block count depends on the bytes per row. These blocks averaged about 42–170 KB before compression.

For 10,000 pageviews the stock encoder took 102 ms plain, 72 ms for the whole batch and 49 ms streaming at level 3 with 2,048-row blocks at 100 Mbit/s. At 1 Gbit/s the equivalent medians were 44, 44 and 43 ms. The ranges overlap there. Local timing varied as well. For example, plain 2,048-row blocks on 150k rows took 87 ms in the [first pass](first/summary.csv) and 179 ms in the [second](sweep/summary.csv).

## Isolate compression with the packed prototype

With the fixture-specific packed encoder, whole-batch level 3 at 100 Mbit/s took 341 and 353 ms in the two passes. A continuous level 3 stream with 2,048-row blocks took 282 and 279 ms. At 1 Gbit/s the continuous level 1 stream with 512-row blocks took 79 and 97 ms. The packed encoder assumes known short strings and valid numbers. It is only a control.

For the two per-row variants, the first pass used 10k packed rows, a direct local connection and level 1. Every case used **one HTTP request**. These are nine-trial medians.

| Input to Zstd | Body bytes | Time |
|---|---:|---:|
| Plain, one body | 828,970 | 8.7 ms |
| Separate frame per row, reused context | 918,894 | 56.1 ms |
| One continuous stream fed one row at a time | 181,050 | 70.5 ms |
| One whole batch | 181,054 | 7.3 ms |
| One continuous stream fed 2,048 rows at a time | 181,050 | 5.4 ms |

Per-row frames lose compression history and repeat frame headers. Feeding one row at a time retains history but incurs many calls and small encodes. Independent **block** frames worked on this server. For 150k packed rows at 100 Mbit/s and level 1 they took 295 ms versus 286 ms for a single stream. The difference was small. A single frame avoids requiring concatenated-frame support.

In the CSVs, `plain` and `batch:LEVEL` build one body. `plain:N` streams N rows at a time. `row:LEVEL` compresses each row separately. `stream:N:LEVEL` retains one context and one frame. `frames:N:LEVEL` starts a new frame per block. The endpoint uses HTTP Content-Encoding, independent of ClickHouse's native compression format or storage codecs.

Across both passes the query log confirmed 968 synchronous inserts and 86,960,000 rows including warmups and reference inserts. The [readback test](test.exs) also covered nulls, length-prefix boundaries, an incompressible 300 KB value, UTF-8 and a final short block.

## Try the example

[insert.exs](insert.exs) is a standalone example for the Ch revision in this branch. With an existing Ch pool and a list of rows, pass the **SQL without a trailing newline**. The example appends it before RowBinary data. Only use a trusted statement with a matching schema.

```elixir
Code.require_file("bench/clients/probes/zstd/insert.exs")
ZstdBody.insert!(pool, "INSERT INTO events FORMAT RowBinary", rows, types, 1, {:bytes, 128 * 1024})
```

The last two arguments default to compression level 1 and a 128 KiB target for each binary block. Pass a positive integer instead of the tuple to use the original fixed row count and iodata blocks. The example holds the connection with `Ch.run`, uses `command: :insert` and sets HTTP `Content-Encoding: zstd`. It uses a single OTP context per request. The SQL goes through the same compressor as the data. It drains any remainder from [`:zstd.stream/2`](https://www.erlang.org/doc/apps/stdlib/zstd.html#stream/2), sends nonempty output, finishes once and closes the context. It does not flush per row. The block size controls input to the compressor. Its output can be buffered, so HTTP chunks can have different sizes.

The example accepts a list already in memory. It bounds encoding work per block. It does not bound the memory occupied by the input list. It uses infinite timeouts for benchmarking. Choose timeouts appropriate to your application.

## Reproduce

Follow [the Elixir setup](../../README.md) through `bash setup.sh`. Use OTP 28+ with `:zstd`, Python 3 and a local test server, then run these from `bench/clients`. Keep the machine idle and run the suites serially. Each prints its own ignored output directory.

```bash
export CH_HOST=127.0.0.1 MIX_ENV=prod
mix run --no-compile probes/zstd/test.exs
bash probes/run-zstd.sh
bash probes/run-zstd.sh sweep
```

Set `run` to each printed output path in turn. Wait for the query log to flush before auditing. If your test server lacks query logging, the byte and stored data checks still run.

```bash
python3 probes/zstd_summary.py "$run" > "$run/summary.csv"
python3 probes/zstd_audit.py "$run" > "$run/server.csv"
```

A single comparison can also run from the same shell.

```bash
python3 probes/link.py 100 20 mix run --no-compile probes/zstd.exs \
  100 ch 150000 5 plain:2048 batch:3 stream:512:3 stream:2048:1
```

[First pass](first) · [Follow-up](sweep) · [Runner](../zstd.exs) · [Link simulator](../link.py). CSV timing rows are `link,encoder,rows,mode,trial,raw_bytes,sent_bytes,elapsed_us`. The first call (trial zero) warms up each case. Each mode gets a fresh caller that reuses its rows and connection. Times include encoding, compression, sending, server work and the acknowledgement. The two passes use different case orders and cover overlapping settings. They are reported separately.

The runner compares a decompressed request with the full reference body before timing. It checks the acknowledged row count per insert and the count and all-column sum of row hashes per series. It creates random `ch_zbench_*` tables, truncates only its table between modes and drops it afterward. Match scratch and dropped log entries if interrupted. In the server files the extra reference insert seeds the expected checksum.

Both shaped cases use a loopback TCP relay to the same local ClickHouse. It paces uploads and adds 20 ms before the response, once per serial exchange. It leaves downloads unthrottled. This does not measure a remote deployment, TLS, congestion, packet loss, jitter or concurrent writers. The test uses short, repetitive pageviews. Check the results with real payloads and the intended link before selecting a production default.
