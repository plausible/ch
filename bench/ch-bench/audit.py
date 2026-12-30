"""Cross-check pageview inserts against ClickHouse's query log, including warmups."""
import csv
import os
import re
import sys
import time
import urllib.request
from pathlib import Path


def query_log(names):
    # Only look up the generated table IDs recorded in these runs.
    tables = ", ".join(f"'{name}'" for name in names)
    sql = f"""SELECT extract(query, 'ch_cross_[0-9a-f]{{16}}') AS tbl,
        count(), min(written_rows), max(written_rows), sum(written_rows),
        sum(ProfileEvents['AsyncInsertQuery']),
        arrayStringConcat(arrayMap(x -> toString(x.2),
          arraySort(groupArray((query_start_time_microseconds, query_duration_ms)))), ',')
        FROM system.query_log
        WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND tbl IN ({tables})
        GROUP BY tbl FORMAT TSV"""
    with urllib.request.urlopen(f"http://{os.environ['CH_HOST']}:8123/",
                                data=sql.encode(), timeout=60) as reply:
        return {key: list(map(int, fields[:-1] + fields[-1].split(","))) for key, *fields in csv.reader(
            reply.read().decode().splitlines(), delimiter="\t")}


def main(root):
    expected = {}
    for name, rows, calls in [("events", 150000, 6), ("reverse", 150000, 6), ("small", 10000, 10),
                              ("sustained", 150000, 22)]:
        active = set()
        records = {}
        for line in (root / (name + ".log")).read_text().splitlines():
            parts = line.split()
            if not parts:
                continue
            if parts[0] == "scratch":
                active.add(parts[1])
            if parts[0] == "dropped":
                active.remove(parts[1])
            if parts[0] == "reference":
                if int(parts[2]) != rows:
                    raise ValueError(line)
                digest = int(parts[3]) * calls % (1 << 64)
            if parts[0] == "verified":
                _, client, key, count, value = parts
                if not (re.fullmatch("ch_cross_[0-9a-f]{16}", key) and key in active
                        and int(count) == calls * rows and int(value) == digest):
                    raise ValueError(line)
                if client in records or key in expected:
                    raise ValueError("Duplicate " + line)
                records[client] = key
                expected[key] = (name, client, calls, rows, digest)
        with (root / (name + ".csv")).open() as f:
            writers = {r[0] for r in csv.reader(f) if r[1] == "events-write"}
        if active or writers != records.keys():
            raise ValueError(f"Check scratch cleanup and validation records in {name}.log")

    for _ in range(12):
        observed = query_log(expected)
        if all(k in observed and observed[k][0] >= v[2] for k, v in expected.items()):
            break
        time.sleep(2)

    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["pass", "client", "table", "inserts", "rows_per_insert", "stored_rows",
                  "sum_cityHash64", "async_queries"])
    for key, (name, client, calls, rows, digest) in expected.items():
        fields = observed.get(key)
        if not fields or fields[:4] != [calls, rows, rows, calls * rows]:
            raise ValueError(f"Check system.query_log for {key} ({client}): {fields}")
        if fields[4]:
            print("Async inserts detected", name, client, fields[4], file=sys.stderr)
        out.writerow([name, client, key, calls, rows, calls * rows, digest, fields[4]])

    # Each client has a unique destination table and writes serially.
    with (root / "server.csv").open("w") as f:
        server = csv.writer(f, lineterminator="\n")
        server.writerow(["pass", "client", "trial", "query_duration_ms"])
        for key, (name, client, calls, _, _) in expected.items():
            durations = observed[key][5:]
            if len(durations) != calls:
                raise ValueError(key)
            for i, ms in enumerate(durations):
                server.writerow([name, client, i, ms])


if __name__ == "__main__":
    main(Path(sys.argv[1]))
