# Rerun the cross-language comparison

**For insert rankings, start with the [controlled pageview and log runs](controlled/README.md).** They add [a third patch](03-controlled.patch) before building. The two-patch instructions below reproduce the earlier mixed-compression runs and reads.

See the [earlier pageview results](results.md). The scripts compare Ch with the clients in [ClickHouse/ch-bench](https://github.com/ClickHouse/ch-bench/tree/1c9e8e92fb9684a40a5ff4ac36acce0d2662511f) and the other [Elixir adapters](../clients/README.md). Everything here is benchmark code. The Ch driver is unchanged.

## Apply the patches

Work from the root of a fresh checkout of `plausible/ch` on `bench-natch-pillar`. Use a separate directory for the pinned upstream snapshot. Neither patch requires publishing anything to ClickHouse.

```bash
git rev-parse HEAD
export CH_CLIENTS="$PWD/bench/clients"
suite="$PWD/bench/ch-bench"
upstream=$(mktemp -d)
base=1c9e8e92fb9684a40a5ff4ac36acce0d2662511f
git clone https://github.com/ClickHouse/ch-bench.git "$upstream"
git -C "$upstream" switch --detach "$base"
git -C "$upstream" apply --check "$suite/01-ch.patch"
git -C "$upstream" apply "$suite/01-ch.patch"
```

[01-ch.patch](01-ch.patch) adds the pinned Elixir escript, a Make target and usage notes. **To run Ch alone**, set `CH_HOST` as described below and run these commands. They only need the HTTP port.

```bash
make -C "$upstream" ch-bench-elixir
"$upstream/bin/ch-bench-elixir" read 12000000 5
"$upstream/bin/ch-bench-elixir" stream 300000000 3
```

For the full comparison, apply [02-comparison.patch](02-comparison.patch) next. It adds warmed runners and a deterministic generator. It leaves the upstream hyperfine targets alone.

```bash
git -C "$upstream" apply --check "$suite/02-comparison.patch"
git -C "$upstream" apply "$suite/02-comparison.patch"
bash "$CH_CLIENTS/setup.sh"
bash "$upstream/build-local.sh"
```

## Machine and server

The reference run used an 8 GB Apple M2, macOS 27.3.1, OrbStack, Elixir 1.20.5, OTP 29, Go 1.27.1, Rust 1.98.0, Apple Clang 17, Python 3.13.18 for the driver and Temurin JDK 21. Install the compilers, Python 3.13 with venv, Bash, make, curl, shasum, Docker and the [Elixir build prerequisites](../clients/README.md#reproduce-a-run). The C++ build reuses Natch’s compiled libraries. Set `OPENSSL_PREFIX` if your OpenSSL include and lib directories are outside `/opt/homebrew`.

Use a disposable local ClickHouse server, UTC, default user and database, no password or TLS. Both 8123 and 9000 must reach the same server. The queries need CREATE, INSERT, SELECT and DROP on their own scratch tables and views. The audit reads `system.query_log` and needs query logging enabled. Use [the pinned Docker command](../clients/README.md#start-a-local-test-server) if needed. The recorded version was 26.7.1.1315. We used its container address on both ports. The CLI control uses Docker exec, so point `CH_CONTAINER` to that same container.

```bash
export CH_HOST=127.0.0.1
export CH_CONTAINER="$container"  # or the name of the running local container
curl -fsSG "http://$CH_HOST:8123/" --data-urlencode \
  "query=SELECT version(), timezone(), getSetting('use_query_cache'), getSetting('async_insert'), getSetting('wait_for_async_insert'), getSetting('async_insert_max_data_size')"
docker exec "$CH_CONTAINER" clickhouse-client --query "SELECT version(), timezone()"
```

The reference HTTP query returned `26.7.1.1315 UTC 0 1 1 10485760`. Drivers request synchronous inserts wherever supported. The Rust HTTP library uses server defaults. Check `async_queries` in the audit before comparing. If the server uses different defaults, report them. Do not change a shared server for this run.

## Run serially

From the same shell, keep the machine idle and run smoke first. Full includes the pageviews suite. For a pageview-only request, replace `full` with `pageviews`.

```bash
bash "$suite/run.sh" "$upstream" smoke
bash "$suite/run.sh" "$upstream" full
```

- **smoke** exercises all pageview adapters and runs short numeric checks. Use it for validation only.
- **pageviews** measures ten-column inserts, full scans, one-site reads and longer insert series. It takes several minutes. Single-client debugging works from the patched directory with `python3 cross.py events 150000 5 ch ch-go --merge-tree`.
- **full** adds the synthetic cases. Allow several more minutes. The largest read streams 4 GB per call. The large string case allocates hundreds of MB.

All three modes first run [verify.exs](verify.exs) on the reference pageviews and a nullable string fixture. The values and order must match through both Ch read APIs. This check runs outside the timers.

Each run prints its own `bin/ch-local/run.XXXXXXXX` output directory. Keep it separate from [raw](raw) and [repeat](repeat). If interrupted, compare the `scratch` and `dropped` entries in its logs before cleaning up only the leftover objects created by the run. The scripts create random `ch_cross_*` names and drop them on normal exit. Stop the disposable server only if you started it.

## Verify and report

Use [summary.py](summary.py) on any full run, or add `--pageviews` for that subset. It rejects missing, duplicate and nonpositive samples. [audit.py](audit.py) runs automatically while query logs are fresh. It checks the series checksum, the number of successful inserts, the rows written on each call and whether ClickHouse queued inserts. A delayed or disabled query log can make the audit fail. Inspect its error and the server log settings before trusting results.

```bash
python3 "$suite/summary.py" "$suite/raw" | diff -u "$suite/raw/summary.csv" -
# To retry a delayed audit on your own output, set run to its printed path.
# python3 "$suite/audit.py" "$run" > "$run/checks.csv"
```

Report the Ch revision, host and server versions, setup differences, sample counts, medians, ranges, sustained rows per second and failed checks. Keep transfer controls apart from decoded results. Archive the new CSVs and logs without overwriting recorded observations.

A second pageview run from a clean patched source tree is in [repeat](repeat). Its CSVs use the same format. Validate its summary with the following command.

```bash
python3 "$suite/summary.py" "$suite/repeat" --pageviews | diff -u "$suite/repeat/summary.csv" -
```

## Methods and files

Each library process connects and warms up before recording its own elapsed time. Timing excludes compilation, VM launch, data generation, DDL, validation queries and teardown. It includes driver work through the response or consumption of the result. Library clients run one at a time, with one caller. The two CLI controls use their own internal timers in a fresh process for each trial. They have different connection costs. The original ch-bench uses process timing and reports best-case numbers. Avoid comparing across those methods or machines.

- [events.csv](raw/events.csv) and [reverse.csv](raw/reverse.csv) contain the two 150k passes. Each client gets one untimed full-size warmup per operation and five measured calls. The first pass was collected in groups as adapters became available. The reverse pass ran the matrix in reverse order. JDBC needed a 32 MiB client queue to hold a batch. Its initial timeout before sending any rows was excluded.
- [small.csv](raw/small.csv) measures 10k inserts. [site.csv](raw/site.csv) reads from a view with `WHERE site_id = 1`. [sustained.csv](raw/sustained.csv) contains separate 21-trial insert series. Their corresponding logs retain scratch IDs and validation records. [checks.csv](raw/checks.csv) and [server.csv](raw/server.csv) include warmups as well. Trial zero is the warmup in the server file.
- Each pageview has site, user and session IDs, event name, hostname, path, Unix seconds as UInt32, referrer, country and browser. The fixture cycles through 100 sites and 10,000 paths. The SQL generator in `cross.py` defines the expected data independently of the clients. Reads use the seeded table. Each writer uses a fresh destination. Both use MergeTree ordered by `(site_id, ts, user_id)`. The fixture deliberately omits production identifiers, nullable fields, real timestamp conversion and unbounded strings.
- [numbers.csv](raw/numbers.csv) and [full.csv](raw/full.csv) count UInt64 results. Their warmup is at most 1.2M rows. [stream.csv](raw/stream.csv) and [batches.csv](raw/batches.csv) warm up with two blocks. [typed.csv](raw/typed.csv) uses a full-size warmup. The latter three target Null tables.
- Raw timing rows are headerless `client,operation,rows,trial,elapsed_us`. Trial numbers restart in each file. The summary pools the two 150k passes and keeps sustained writes separate. Timers are client wall time. Server query durations overlap the client measurement.

## Versions

The escript pins [Ch b252bbc](https://github.com/plausible/ch/tree/b252bbc213e72d28053286324a70640e044a8c47). Additional Elixir clients load the [comparison project](../clients/mix.exs) and use the Ch checkout. Keep the checkout on this benchmark branch when reproducing. Ch next here is a pageview-specific port of the [packing experiment](../clients/encoder/README.md) for short strings and unsigned integers. The earlier seven-column fixture exercises UTC conversion.

Go uses upstream’s pinned module versions including ch-go v0.44.1 and clickhouse-go v2.1.0. The separate typed-insert module pins [ch-go b010344](https://github.com/ClickHouse/ch-go/tree/b0103443cff0a3e84b00f6c98a113753d89abf00). Rust uses the upstream lockfiles with lz4 1.24.0 in the native runners for compatibility with lz4-sys. Python uses clickhouse-driver 0.2.11 on Python 3.13. C++ uses the [same clickhouse-cpp revision as Natch](https://github.com/ClickHouse/clickhouse-cpp/tree/69195246a3b39542c397ef27df9f46ec4a4bf206). Java and JDBC use the upstream 0.3.2-patch10 jar. The build script checks its digest.
