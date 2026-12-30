"""Check the server's view of all uploads, including warmups and the reference insert."""
import csv
import os
import re
import sys
from collections import defaultdict
from pathlib import Path
from urllib.request import urlopen


def audit(root):
    tables = [s.split()[1] for s in (root / "checks.log").read_text().splitlines()
              if s.startswith("scratch ")]
    groups = defaultdict(list)
    for link, encoder, n, case, i, *_ in csv.reader((root / "times.csv").read_text().splitlines()):
        groups[(link, encoder, int(n))].append((case, int(i)))
    if len(groups) != len(tables) or not all(re.fullmatch("ch_zbench_[0-9a-f]{16}", t) for t in tables):
        raise ValueError("Invalid scratch tables")
    ids = ",".join(f"'{t}'" for t in tables)
    query = f"""SELECT extract(query,'ch_zbench_[0-9a-f]{{16}}') AS t, written_rows,
        ProfileEvents['AsyncInsertQuery'], query_duration_ms FROM system.query_log
        WHERE type='QueryFinish' AND query_kind='Insert' AND t IN ({ids})
        ORDER BY query_start_time_microseconds FORMAT TSV"""
    with urlopen(f"http://{os.environ['CH_HOST']}:8123/", data=query.encode(), timeout=60) as r:
        data = defaultdict(list)
        for table, rows, queued, duration in csv.reader(r.read().decode().splitlines(), delimiter="\t"):
            data[table].append((int(rows), int(queued), int(duration)))
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["link", "encoder", "rows", "case", "trial", "query_ms", "async"])
    for name, (key, samples) in zip(tables, groups.items()):
        expected = [("reference", 0)] + samples
        if len(data[name]) != len(expected):
            raise ValueError(f"Missing INSERTs for {name}. Wait for query_log to flush and retry.")
        for label, (rows, queued, duration) in zip(expected, data[name]):
            if rows != key[2] or queued:
                raise ValueError((name, label, rows, queued))
            out.writerow([*key, *label, duration, queued])


if __name__ == "__main__":
    audit(Path(sys.argv[1]))
