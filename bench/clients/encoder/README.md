# Which part of Ch next helped?

Median time per HTTP insert from the same generated maps. Times include encoding and the server response. The experiment ran separately from the [expanded client comparison](../expanded.md).

| Encoding strategy | [100k, 9 trials](probe-100000.log) | [1M, 5 trials](probe-1000000.log) |
|---|---:|---:|
| Current Ch including map projection | 132.3 ms | 971.5 ms |
| Project and flatten batches of 4,096 in one request | 121.2 ms | 1,422.7 ms |
| Invoke Ch's field encoders directly on each map | 100.5 ms | 896.4 ms |
| Pack the fixed schema with DateTime.to_unix | 74.3 ms | 611.6 ms |
| Also use precomputed UTC month offsets | 65.3 ms | 490.5 ms |

The last two cases assume the generator's types, ranges and short strings. They illustrate [#187](https://github.com/plausible/ch/pull/187) with matching wire bytes. The prototype in that PR used different field widths and byte order. Warmups here compare all bytes with Ch. Each trial checks the stored row count and all-column checksum before truncation.

## Rerun

Follow the [setup guide](../README.md), then run these commands from `bench/clients` with `CH_HOST` set. Index 0 is the warmup. Take the median of the remaining microsecond readings per variant and divide by 1,000 for milliseconds.

```sh
export MIX_ENV=prod
mix run --no-compile encoder/probe.exs 100000 9
mix run --no-compile encoder/probe.exs 1000000 5
```

The saved run preceded the expanded suite. The replay uses the same Ch next implementation shared with that suite. No encoder is installed in the Ch library.

## Related work

- [#507](https://github.com/plausible/ch/issues/507) connects [#374](https://github.com/plausible/ch/pull/374), [#406](https://github.com/plausible/ch/pull/406) and [#407](https://github.com/plausible/ch/pull/407). Reusing a schema can save repeated work on small batches. Ch already normalizes types once per call.
- [#316](https://github.com/plausible/ch/issues/316) covers DateTime64 precision and offsets. The benchmark column is DateTime in whole seconds.
- [#368](https://github.com/plausible/ch/issues/368) and [#400](https://github.com/plausible/ch/pull/400) address costly exceptions during Variant encoding. This fixture has no Variant columns.
