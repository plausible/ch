# Where the client spends time

See the [checked packing and shift comparison](dispatch/README.md) for insert timings with both small and full-width IDs, plus Map(String, String) log fields.

These are offline diagnostics for [#524](https://github.com/plausible/ch/issues/524) and [#525](https://github.com/plausible/ch/issues/525). They use the [pageview fixture](pageviews.exs) on the [original machine](../../ch-bench/README.md). Neither probe uses a network connection. Neither measures allocated bytes or peak memory.

## RowBinary encoding

After verifying that both encoders produce the same 12,433,350 bytes for 150,000 ten-field rows, the probe runs packed, stock and packed again. Each run uses a fresh process, one warmup and 12 trials. The table gives separate medians in ms. GC is time inside garbage collection intervals during encoding. It is included in encode time. Conversion to an iovec is timed separately.

| Path | Encode | GC within encode | Collections | Convert to iovec |
|---|---:|---:|---:|---:|
| Packed | 30.24 | 15.42 | 3 | 0.00 |
| Ch | 334.15 | 237.64 | 46 | 21.69 |
| Packed | 35.22 | 17.55 | 3 | 0.00 |
| Ch on repeat | 342.89 | 243.76 | 46 | 20.47 |

The stock encoder spent 70.2% of total traced encoding time in GC, then 68.7% on repeat. In one 469 ms sample 371 ms overlapped 46 minor collections. The packed encoder also changes field dispatch and assumes valid numbers and strings shorter than 128 bytes. The comparison does not isolate a single cause or predict the speedup over HTTP. Trace overhead and heap history can change these times.

[First run](gc.csv) · [Repeat](gc-repeat.csv). Each section starts with the mode, then `trial,bytes,encode_ms,iovec_ms,gc_ms,other_encode_ms,collections,major_collections`. Exclude trial zero. The rerun script waits for delivery of trace events before reporting. The initial probe used the same calculation without the delivery barrier.

## Handoff to a connection process

The [Natch API](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/lib/natch.ex#L575-L578) sends prebuilt column lists to a GenServer. A test receiver either acknowledges immediately or calls the actual `Natch.Block.build_block/2`. These numbers include process messaging, scheduling and any GC. The receiver sends a small timing message too.

| 150k rows, 11 timed calls | Median ms | Repeat ms |
|---|---:|---:|
| Immediate reply | 90.77 | 90.65 |
| Build in receiver and reply | 124.15 | 133.43 |
| Build in caller | 122.28 | 86.69 |

Moving the work changes heap behavior and data layout. An immediate reply taking 91 ms does not establish that moving the block builder saves 91 ms. No native insert or HTTP send is timed.

[First run](handoff.csv) · [Repeat](handoff-repeat.csv). Rows are `mode,rows,trial,first_us,second_us,total_us` after warmup. For empty and build, the first interval ends at handler entry and the second covers handler work. For local, only the second interval measures construction. The additional Ch control reports encoding and iovec conversion. It runs without tracing.

## Rerun

Follow [the setup instructions](../README.md) through `bash setup.sh`. From `bench/clients` run the commands separately on an idle machine.

```sh
export MIX_ENV=prod
mix run --no-compile probes/prepare.exs handoff
mix run --no-compile probes/prepare.exs gc
```
