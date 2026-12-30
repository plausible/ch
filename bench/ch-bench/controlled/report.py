"""Validate the row-input suite, including server evidence on a fresh --audit."""
import csv
import os
import re
import statistics
import sys
import time
import urllib.request
from collections import defaultdict
from pathlib import Path

if not __debug__:
    raise RuntimeError("Run the validation scripts without -O")

PLAIN = set("ch-go clickhouse-go chconn uptrace mailru clickhouse-rs clickhouse-driver-rust clickhouse-rust-http clickhouse-cpp java jdbc clickhouse-driver ch ch-next ch-bulk req_ch natch pillar".split())
ZSTD = set("clickhouse-cpp ch-go clickhouse-driver ch ch-next ch-bulk req_ch req-parquet ch-l1 ch-next-l1".split())
NATIVE = set("ch-go clickhouse-go chconn uptrace clickhouse-rs clickhouse-driver-rust clickhouse-cpp clickhouse-driver natch".split())


def query_log(tables, prefix="ch_cross_"):
    names = ",".join(f"'{t}'" for t in tables)
    sql = f"""SELECT extract(query,'{prefix}[0-9a-f]{{16}}') as tbl,
        toUInt8(interface), written_rows, ProfileEvents['AsyncInsertQuery'],
        ProfileEvents['CompressedReadBufferBlocks'], query_duration_ms
        FROM system.query_log
        WHERE type='QueryFinish' AND query_kind='Insert' AND tbl IN ({names})
        ORDER BY query_start_time_microseconds FORMAT TSV"""
    with urllib.request.urlopen(f"http://{os.environ['CH_HOST']}:8123/", data=sql.encode(), timeout=60) as r:
        return list(csv.reader(r.read().decode().splitlines(), delimiter="\t"))


def load(root, codec, size, order, trials, tables, times):
    name = f"{codec}_{size}_{order}"
    active, verified = set(), {}
    for line in (root / f"{name}.log").read_text().splitlines():
        fields = line.split()
        if not fields:
            continue
        if fields[0] == "scratch":
            assert re.fullmatch("ch_cross_[0-9a-f]{16}", fields[1])
            active.add(fields[1])
        if fields[0] == "dropped":
            active.remove(fields[1])
        if fields[0] == "reference":
            assert int(fields[2]) == size and fields[1] in active
            digest = int(fields[3]) * (trials + 1) % (1 << 64)
        if fields[0] == "verified":
            _, client, table, count, value = fields
            assert table in active and client not in verified and table not in tables
            assert int(count) == size * (trials + 1) and int(value) == digest
            verified[client] = table
            tables[table] = (codec, size, client, trials + 1)
    assert not active and verified.keys() == (PLAIN if codec == 'none' else ZSTD), (name, verified)
    seen = defaultdict(int)
    with (root / f"{name}.csv").open() as f:
        for client, op, n, trial, us in csv.reader(f):
            seen[client] += 1
            assert client in verified and op == "events-write" and int(n) == size
            assert int(trial) == seen[client] and int(us) > 0
            times[codec, size, client][order].append(int(us) / 1000)
    assert seen == dict.fromkeys(verified, trials)
    assert list(seen) == list(verified)
    return list(seen)


def main(root, audit):
    tables = {}
    times = defaultdict(lambda: defaultdict(list))
    smoke = (root / "none_10000_smoke.csv").exists()
    passes = [(10000, "smoke", 1)] if smoke else [
        (150000, "forward", 5), (150000, "reverse", 5), (10000, "forward", 9), (10000, "reverse", 9)]
    for codec in ["none", "zstd"]:
        forward = {}
        for args in passes:
            order = load(root, codec, *args, tables, times)
            if args[1] == "reverse":
                assert order == forward[args[0]][::-1], (codec, args)
            else:
                forward[args[0]] = order
    file = root / "server.csv"
    if audit:
        for _ in range(15):
            entries = query_log(tables)
            if len(entries) >= sum(t[3] for t in tables.values()):
                break
            time.sleep(1)
        with file.open("w") as f:
            server = csv.writer(f, lineterminator="\n")
            server.writerow(["table", "interface", "written_rows", "async", "compressed_native_blocks", "server_ms"])
            server.writerows(entries)
    counts = defaultdict(int)
    with file.open() as f:
        for t, interface, rows, queued, blocks, ms in list(csv.reader(f))[1:]:
            codec, size, client, _ = tables[t]
            counts[t] += 1
            assert int(rows) == size and int(queued) == 0, (t, client, rows, queued)
            assert int(interface) == (1 if client in NATIVE else 2), (client, interface)
            if client in NATIVE:
                assert (int(blocks) > 0) == (codec == "zstd"), (t, codec, client, blocks)
    assert counts == {t: spec[3] for t, spec in tables.items()}, "Check server query log and retry --audit"
    result = csv.writer(sys.stdout, lineterminator="\n")
    result.writerow(["codec","rows","client","trials","median_ms","mean_ms","min_ms","max_ms","first_ms","reverse_ms"])
    for key, groups in sorted(times.items()):
        values = sum(groups.values(), [])
        med = statistics.median
        result.writerow([*key, len(values), round(med(values), 4), round(statistics.mean(values), 4),
                         min(values), max(values), med(next(iter(groups.values()))),
                         med(groups['reverse']) if 'reverse' in groups else ""])


if __name__ == "__main__":
    main(Path(sys.argv[1]), "--audit" in sys.argv[2:])
