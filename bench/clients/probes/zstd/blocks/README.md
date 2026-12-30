# Feeding binary blocks to OTP Zstandard

**Compact each block before calling `:zstd.stream/2` if a row can contain long strings.** With wide log events the same 512-row blocks took 331 ms as iodata and 73 ms as binaries. An adaptive 128 KiB target brought that to 51 ms. Short pageviews showed little difference.

The [insert example](../insert.exs) starts with 64 rows, encodes a block with stock Ch and calls `IO.iodata_to_binary/1` once. It estimates the next row count from the block's actual byte size. One continuous Zstd frame covers the SQL and all rows. The compressor controls when bytes become available to send.

```elixir
next = div(target_bytes * rows_in_block, max(1, byte_size(block))) |> max(1) |> min(2048)
```

This avoids measuring every row or scanning the accumulated iodata for length. The target is soft. A sudden change in row width can overshoot it, as can a single oversized value. For example, the initial 64 wide logs took 397 KB. A short final block needs no special handling.

## Synchronous inserts

Median milliseconds over seven measured trials. All variants use compression level 1, the same RowBinary encoder, one request and one frame. The simulated link caps upload at 100 Mbit/s and delays the first response by 20 ms.

| Input | Link | 512 rows, iodata | 512 rows, binary | 32 KiB target | 64 KiB target | 128 KiB target |
|---|---|---:|---:|---:|---:|---:|
| 150k pageviews | Local | 119 | 113 | 115 | 116 | 125 |
| 10k logs | Local | 125 | 118 | 117 | 93 | 94 |
| 3k wide logs | Local | 331 | 73 | 45 | 66 | 51 |
| 150k pageviews | Simulated | 311 | 292 | 291 | 298 | 279 |
| 10k logs | Simulated | 143 | 146 | 149 | 141 | 116 |
| 3k wide logs | Simulated | 363 | 90 | 73 | 85 | 66 |

128 KiB had the lowest simulated-link median across these inputs. Several [timing ranges](raw/summary.csv) overlap, especially on pageviews. Keep fixed blocks if tuning a stable workload. All modes sent the same compressed byte count within each run.

The [pageviews](../../pageviews.exs) and [mapped Logflare rows](../../../logs/README.md) start as ordered lists. The logs use Logflare's upstream `:realistic` and `:large` synthetic generators. Large events include long JSON messages, padded attributes and stack traces. Their repeated text compresses unusually well. Mapping, fixture generation and validation are outside the timer. Inserts include Ch encoding, compression, upload and the MergeTree acknowledgement. The `cpu` trials stop after compression and collect the output in memory.

## Why fragmentation matters

OTP 29.2.1 [combines small iodata items](https://github.com/erlang/otp/blob/OTP-29.2.1/erts/emulator/beam/erl_iolist.c#L37-L40) up to [512 bytes per fragment](https://github.com/erlang/otp/blob/OTP-29.2.1/erts/emulator/beam/erl_bits.h#L166-L168) in the general list path. Aligned larger binaries can stay separate. The resulting combined binary can be much larger than 512 bytes. This is an implementation detail. The 1,024 in [the Zstd NIF](https://github.com/erlang/otp/blob/OTP-29.2.1/erts/emulator/nifs/common/zstd_nif.c#L642-L644) accounts for scheduler time.

[stream/2](https://github.com/erlang/otp/blob/OTP-29.2.1/lib/stdlib/src/zstd.erl#L485-L505) converts list input to an iovec and feeds its first binary to the native compressor. Passing back the remaining list can repeat that traversal. [compress/2](https://github.com/erlang/otp/blob/OTP-29.2.1/lib/stdlib/src/zstd.erl#L678-L687) converts once. A 512-row pageview or regular log block here yielded a single entry. A wide log block yielded up to **2,049 entries**.

The [fragmentation probe](fragments.exs) takes the same 8 MiB of pre-encoded pageviews and holds each logical block at 256 KiB. It varies only the size of the pieces inside each block. Median milliseconds over nine trials include conversion when applicable.

| Fragment size | Entries per block | Feed list and retry tail | Traverse iovec once | Compact each block | Already contiguous |
|---:|---:|---:|---:|---:|---:|
| 512 B | 1 | 13.2 | 12.8 | 13.4 | 12.2 |
| 513 B | 512 | 50.4 | 17.6 | 14.0 | 12.3 |
| 1 KiB | 256 | 21.6 | 13.9 | 13.0 | 12.1 |
| 4 KiB | 64 | 13.3 | 12.7 | 13.1 | 12.1 |
| 64 KiB | 4 | 12.1 | 12.1 | 12.8 | 12.1 |

Directly generating binary blocks can also save encoding work. On 150k pageviews with 512-row binary blocks, the fixture-specific packed encoder plus Zstd took 49 ms, compared to 87 ms for stock Ch plus compaction. The packed encoder assumes short strings and valid numeric ranges, so this is a control for future encoder work.

## Reproduce

Use the [log setup](../../../logs/README.md#rerun) through `bash logs/setup.sh`. Reference environment was Apple M2, 8 GB, Elixir 1.20.5, OTP 29.2.1 and ClickHouse 26.7.1.1315 in OrbStack. Run from `bench/clients` with a local test server and keep the machine idle.

```sh
export CH_HOST=127.0.0.1 MIX_ENV=prod
mix run --no-compile probes/zstd/test.exs
bash probes/zstd/blocks/run.sh smoke
bash probes/zstd/blocks/run.sh full
python3 probes/zstd/blocks/summarize.py
```

The last command rechecks the saved [raw samples](raw/). Pass the printed `run.XXXXXXXX` directory to check a rerun. Each process shuffles the modes within each round and requests GC before timing. Round zero warms up. In [the runner](../blocks.exs), `list-N` feeds Ch iodata directly, `vec-N` walks its iovec once, `bin-N` flattens each N-row block, and `autoK` targets K KiB. Every mode is decompressed and compared to the uncompressed body before timing.

Each log's `shape` line gives mode, raw and compressed bytes, input count, maximum input bytes, total iovec entries and maximum entries per input. The `time` lines give mode, trial and microseconds. [fragments.csv](raw/fragments.csv) records fragment bytes, first block's entry count, mode, trial, compressed bytes and microseconds.

Each server run creates a unique `ch_blocks_*` table, checks every acknowledgement and verifies aggregate count and all-column checksum against a reference insert. The [server totals](raw/server.csv) confirm 262 synchronous inserts and 13,414,000 rows including warmups and references. If interrupted, compare `scratch` with `dropped` and remove only a table created by that run.
