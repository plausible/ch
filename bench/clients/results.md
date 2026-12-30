# Ch led on large inserts. Natch led on large reads.

On this M2, Ch inserted a million row maps in 1.04 seconds, including conversion to lists. Natch took 2.64 seconds for the same maps. Pillar took 5.40 seconds. For a million-row SELECT, the standard APIs took 1.41 seconds for Ch, 0.63 for Natch and 6.39 for Pillar.

## Inserts

Median milliseconds per insert. Lower is better. The first three client columns use DateTime values. The last two use the equivalent Unix seconds. These numbers include encoding. All clients wrote the same seven columns.

| Rows | Ch lists | Natch columns | Pillar maps | Ch lists, Unix | Natch columns, Unix |
|---|---:|---:|---:|---:|---:|
| 10,000 | 9.96 | 10.21 | 47.12 | 8.22 | 7.08 |
| 100,000 | 96.67 | 159.74 | 497.34 | 70.97 | 86.26 |
| 1,000,000 | 967 | 2,358 | 5,405 | 532 | 1,318 |

Starting with the **same row maps and DateTime values** includes converting maps to Ch's lists and Natch's columns. This is the comparison to use if an application already has rows.

| Rows | Ch | Natch | Pillar | Trials per client |
|---|---:|---:|---:|---:|
| 10,000 | 10.87 | 14.74 | 47.12 | 15 |
| 100,000 | 124.43 | 192.69 | 497.34 | 9 |
| 1,000,000 | 1,041 | 2,644 | 5,405 | 5 |

**Server batching changes the small-batch result.** With the server defaults, 10,000 rows took 74.28 ms for Ch lists, 77.70 ms for Natch columns and 68.22 ms for Pillar maps. The [ClickHouse query log counts](raw/batching.csv) show all three used the async insert queue at 10,000 rows. At 100,000, only Ch and Natch used it. The tables above use separate, synchronous runs for both sizes. At one million, every insert bypassed the queue under the defaults. No server configuration was changed.

## Reads

Each request scanned the same table with a million rows. The grouped query returned five event types. The filter was `user_id < 1000`. Ch returned lists, Natch returned columns or row maps, and Pillar returned parsed maps. All times are median milliseconds.

| Result | Ch | Natch columns | Natch rows | Pillar | Trials per client |
|---|---:|---:|---:|---:|---:|
| 5 groups | 7.39 | 7.09 | 7.05 | 8.22 | 31 |
| 9,918 rows | 28.28 | 25.12 | 25.58 | 63.90 | 15 |
| 1,000,000 rows | 1,414 | 629 | 626 | 6,392 | 5 |

When Ch used explicit types and Unix seconds, the full read took 980 ms. Building the same atom-keyed maps with Unix seconds that Natch returns took 1,077 ms including the read, against Natch's 626 ms.

With **identical string-keyed maps and UTC DateTime values** as the final result, the million-row scan took 1,826 ms for Ch, 1,318 ms for Natch and 5,696 ms for Pillar. Natch's lead over Ch narrowed from 2.25× to 1.39×. This was a separate five-trial run for all three drivers, so Pillar's median also varies between runs.

## How the published claims held up

[Natch's published numbers](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/README.md#L154-L185) are relative to Pillar. The numbers below divide Pillar's median by the comparison client's median. The local Natch insert column uses DateTime for 10,000 and 100,000 rows and optimized Unix input for one million, following the available [upstream variants](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/bench/natch_vs_pillar_bench.exs#L44-L116). Ch uses DateTime for all inserts and its default decoding for reads. The [method](README.md) and hardware differ from the published run.

| Operation | Published Natch vs Pillar | Local Natch vs Pillar | Local Ch vs Pillar |
|---|---:|---:|---:|
| Insert 10,000 | 4.8× | 4.61× | 4.73× |
| Insert 100,000 | 4.0× | 3.11× | 5.14× |
| Insert 1,000,000 | 3.8× | 4.10× | 5.59× |
| Group by event type | 1.4× | 1.16× | 1.11× |
| Filter | 4.7× | 2.54× | 2.26× |
| Full scan | 6.2× | 10.16× | 4.52× |

The [separate 10–100× columnar claim](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/README.md#L208-L216) did not hold here. At a million rows with DateTime values the measured ratio was 1.12×. [Natch transposes rows and calls its column insert function](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/lib/natch.ex#L497-L501). The [optimized generator](https://github.com/Intellection/natch/blob/28ed86827a2aff6f6d3c25f7c21f4f27f598b85b/bench/helpers.ex#L94-L142) changes both allocation order and timestamp representation, so it cannot establish how much improvement came from memory locality alone.
