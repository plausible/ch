# Insert times from rows to acknowledgement

With compression off, **150,000 pageviews took 187 ms with ordinary Ch, 119 ms with the same encoder streaming blocks, and 77 ms with Ch next**. All three started from the same Elixir maps. The prototype trailed ch-go at 67 ms. At Zstd level 1 the prototype took 81 ms and C++ took 69 ms. The [log comparison](#logflare-logs) starts further upstream and uses Logflare’s Rust mapper.

## Pageviews

Median elapsed milliseconds for one synchronous MergeTree insert, sorted by the larger batch. The clients use the [same ten fields](../../clients/probes/pageviews.exs). Input generation happens before the timer. **Each timed call builds its own columns, blocks or request body.** See the [samples](raw/) and [summary by pass](raw/summary.csv).

### Uncompressed

| Writer | 150,000 rows | 10,000 rows |
|---|---:|---:|
| chconn | 57.18 | 5.76 |
| clickhouse-go | 57.86 | 6.66 |
| Rust clickhouse-driver | 63.83 | 5.14 |
| ch-go | 67.04 | 7.88 |
| clickhouse-cpp | 70.70 | 6.28 |
| Rust clickhouse (HTTP) | 71.75 | 5.13 |
| Ch next, packed streaming | 76.62 | 6.43 |
| ClickHouse Java | 83.31 | 9.45 |
| Uptrace | 85.93 | 6.88 |
| Rust clickhouse-rs | 87.92 | 6.53 |
| Ch streaming | 119.48 | 12.45 |
| ClickHouse JDBC | 125.11 | 13.62 |
| Python clickhouse-driver | 176.64 | 13.86 |
| Ch bulk | 186.95 | 12.67 |
| Natch rows | 296.61 | 27.73 |
| Mailru | 302.05 | 20.70 |
| ReqCH + Explorer | 543.34 | 22.19 |
| Pillar | 1,314.93 | 46.49 |

The plain Ch bulk row measures `Ch.query!` after projecting maps to ordered lists. Its median was lower than the other released Elixir libraries here. The streaming Ch row uses the same public encoder and a benchmark helper. Its 150k median changed from 99 to 238 ms between passes, so the apparent gain over bulk needs another run. Ch next beat bulk and streaming Ch in both passes.

### Zstd

| Writer | Where compression happens | 150,000 rows | 10,000 rows |
|---|---|---:|---:|
| clickhouse-cpp | Native, level 1 | 69.25 | 8.52 |
| Ch next, packed streaming | HTTP, level 1 | 81.39 | 51.06 |
| ch-go | Native, default speed | 81.63 | 8.95 |
| Ch next, packed streaming | HTTP, level 3 | 110.97 | 14.55 |
| Ch streaming | HTTP, level 1 | 122.91 | 14.38 |
| Ch streaming | HTTP, level 3 | 155.90 | 16.88 |
| Python clickhouse-driver | Native, default (3) | 178.80 | 14.82 |
| Ch bulk | HTTP, whole batch, level 3 | 301.17 | 16.83 |
| ReqCH + Explorer | Parquet, level 3 | 558.45 | 25.17 |
| ReqCH + Explorer | HTTP, level 3 | 582.64 | 29.63 |

The native drivers choose their own level. C++ uses level 1, ch-go uses the Go encoder’s default speed, and Python uses the default of `zstd` 1.5.7.2. Ch ran at levels 1 and 3 to show how much this matters. **Ch next at level 1 and ch-go changed places between passes** (78.7 vs 79.3 ms, then 85.4 vs 82.5 ms). They use different protocols and settings.

The 10k Zstd results were especially noisy. Ch next at level 1 went from 55 to 14 ms between passes, while level 3 went from 8 to 51 ms. Use the larger batches to compare implementations. These measurements cover a local connection. See the [limited-bandwidth tests](../../clients/probes/zstd/README.md) for network effects.

### What each write includes

- All clients start with scalar rows in their language, including integer timestamps. Elixir uses atom-keyed maps. Go and C++ build columns or blocks inside the timer. The Rust native drivers consume owned rows, so the harness generates those rows again before each call. JDBC prepares its statement outside the timer and fills its batch inside. Clients can reuse connections and internal buffers. Data generation, VM startup, DDL and verification are outside the timer.
- **Ch streaming** projects rows, calls `Ch.RowBinary.encode_rows/2` and builds binary blocks. **Ch next** packs maps directly into a growing binary. It assumes valid integers and strings shorter than 128 bytes. It does no general type or range checking. This fixture uses Unix seconds, so it does not exercise the [UTC offset optimization](../../clients/encoder/README.md).
- Both streaming writers use the [same helper](../../clients/probes/zstd/insert.exs) for plain and compressed bodies. Start with 64 rows, then estimate the next count from the last block’s size to target 128 KiB, bounded to 1–2,048 rows. Send one chunked HTTP request. For Zstd, feed the SQL and blocks to **one** OTP `:zstd` context and finish once. The separate bulk Zstd case compresses the full SQL and encoded batch before sending.
- **ReqCH** builds an Explorer DataFrame and dumps Parquet inside the timer. The plain case explicitly disables Parquet compression. HTTP Zstd wraps the same uncompressed format using OTP. The separate Parquet Zstd case compresses inside the file and sends plain HTTP. These are different operations.
- **Natch** transposes maps with `insert_rows!` and disables LZ4. Pillar uses JSONEachRow. The [pinned versions](../README.md#versions) of Natch, Pillar, clickhouse-go, chconn, Uptrace, Mailru, the three Rust clients, Java and JDBC have no working Zstd insert option in these paths. Java’s jar lists Zstd but its output stream cannot write it. We skipped unsupported combinations. The older [prepared-input measurements](../results.md) include protocols with mixed defaults and controls that send prebuilt bytes.

## Logflare logs

The [ClickHouse pipeline](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/lib/logflare/backends/adaptor/clickhouse_adaptor/pipeline.ex#L219-L241) asks the [Rust mapper](https://github.com/Logflare/logflare/blob/125ba811aa7fbcaee136fd7458d4c04389c61b90/native/mapper_ex/src/lib.rs#L123-L143) for RowBinary directly. The Elixir primitives adapted to pageviews in the older test skip that path. The Rust mapper expects its own schema, so we use Logflare’s 21-column OpenTelemetry logs here.

**At 60,000 logs, the three Zstd medians fell within 21 ms of each other.** Zstd beat gzip in all seven rounds for both writers. With Logflare’s Rust encoder and Finch, that cut the median by 27%. With map output and Ch it cut the median by 35%. The [ranges overlap](logs/summary.csv) across writers, so these samples give little reason to prefer one HTTP client.

| Input path and HTTP client | Logs | Plain, ms | Zstd 3, ms | Gzip, ms |
|---|---:|---:|---:|---:|
| Rust RowBinary → Finch | 60,000 | 804.82 | 776.70 | 1,065.20 |
| Rust maps → Ch | 60,000 | 874.81 | 767.41 | 1,189.20 |
| Rust RowBinary → Ch | 60,000 | 698.32 | 788.17 | — |
| Rust RowBinary → Finch | 10,000 | 135.05 | 127.35 | 237.23 |
| Rust maps → Ch | 10,000 | 128.50 | 130.30 | 195.75 |
| Rust RowBinary → Ch | 10,000 | 106.06 | 126.08 | — |

A dash marks an unmeasured combination. Only **Rust RowBinary → Finch with gzip** uses Logflare’s original compression and sender unchanged. For plain and Zstd, the [test adapter](../../clients/logs/controlled_ingester.exs) changes the fixed Content-Encoding header. The Rust RowBinary → Ch cases isolate the choice of sender. The Rust maps → Ch cases include Elixir projection and RowBinary encoding. All three start with the same raw synthetic events in ETS, use six workers in chunks of 1,000, and assemble a complete body before the POST. Zstd uses the same adaptive blocks on all three paths. The test excludes queue wait, retries under load and parallel uploads. See the [log harness](../../clients/logs/compare.exs) and [other log workloads](../../clients/logs/README.md).

## Checks and limits

- Apple M2, 8 GB, OrbStack, ClickHouse 26.7.1.1315, Elixir 1.20.5, OTP 29. The [Ch driver](https://github.com/plausible/ch/tree/b252bbc213e72d28053286324a70640e044a8c47) is unchanged. One caller per run. Each pageview pass has a full-size warmup, then five trials at 150k or nine at 10k. Each size ran in both orders. The table pools the timed samples. Logs use one warmup and seven or nine rounds in shuffled order.
- Pageviews use a new MergeTree ordered by `(site_id, ts, user_id)` per writer and pass. The harness compares the complete row count and sum of `cityHash64(*)` to independent SQL-generated data, including the warmup. It checks each log insert against the original gzip path, sorting map fields before hashing, then truncates the table.
- ClickHouse recorded [896 pageview inserts](raw/server.csv) and [146 log inserts](logs/server.csv), including warmups and log references. Every request wrote its expected row count with zero asynchronous insert events. The pageview count excludes SQL reference inserts. The native compressed block counter checks compression on or off. Codec identity and HTTP headers come from the client code. We did not capture network packets.
- Raw pageview timings are `client,operation,rows,trial,elapsed_us`. The accompanying logs keep table names, reference hashes, verification and cleanup lines. Raw log samples include warmup round zero. Server times overlap client times.

## Rerun

Start at the root of the `bench-natch-pillar` checkout. Use the [host prerequisites](../README.md#machine-and-server), an authenticated GitHub CLI and Rust with Cargo on PATH. Record the machine, runtime versions and commit. Apply all three patches in order before building. The last one adds the timed row conversions, explicit codec switches and Python Zstd dependency.

```bash
set -e
git rev-parse HEAD
export CH_CLIENTS="$PWD/bench/clients"
suite="$PWD/bench/ch-bench/controlled"
upstream=$(mktemp -d)
git clone https://github.com/ClickHouse/ch-bench.git "$upstream"
git -C "$upstream" switch --detach 1c9e8e92fb9684a40a5ff4ac36acce0d2662511f
for patch in 01-ch.patch 02-comparison.patch 03-controlled.patch; do
  git -C "$upstream" apply --check "$suite/../$patch"
  git -C "$upstream" apply "$suite/../$patch"
done
bash "$CH_CLIENTS/setup.sh"
bash "$CH_CLIENTS/logs/setup.sh"
bash "$upstream/build-local.sh"
```

Use a disposable local server. The pinned Rust HTTP client drops URL settings, so [sync.xml](sync.xml) disables async inserts and query caching at the server. Both ports must reach that server. It needs the default user, UTC, DDL privileges on scratch tables and readable `system.query_log`. With both loopback ports free, run the following in the same shell. On OrbStack we omitted the two port mappings and set `CH_HOST` to the container IP instead.

```bash
container=$(docker run --rm -d \
  -p 127.0.0.1:8123:8123 -p 127.0.0.1:9000:9000 \
  -e CLICKHOUSE_SKIP_USER_SETUP=1 --ulimit nofile=262144:262144 \
  --mount "type=bind,source=$suite/sync.xml,target=/etc/clickhouse-server/users.d/controlled-bench.xml,readonly" \
  clickhouse/clickhouse-server@sha256:d7556a3841027651307b5aa08d72b5c467d0241d3db5b67d9e158ef3975626f5)
export CH_HOST=127.0.0.1
curl -fsS --retry 20 --retry-connrefused --retry-delay 1 "http://$CH_HOST:8123/ping"
```

Run serially. Stop on a failed check. Each script prints a fresh output directory and writes `summary.csv` after checking the server log. Pageview outputs live under `$upstream/bin/ch-local`. Log outputs are relative to `$CH_CLIENTS`. Preserve the outputs before removing any temporary checkout. The scripts drop their random tables. Stop only the container you started.

```bash
bash "$suite/run.sh" "$upstream" smoke
bash "$suite/logs.sh" smoke
bash "$suite/run.sh" "$upstream" full
bash "$suite/logs.sh" full
docker stop "$container"
```

To recheck the published results offline, run these from the Ch checkout. To check a new run, substitute its output directory. Use `--audit` only on a fresh run while its server is available. It refreshes `server.csv` from the server query log.

```bash
cd bench/ch-bench/controlled
python3 report.py raw | diff -u raw/summary.csv -
python3 -B logs.py logs | diff -u logs/summary.csv -
```
