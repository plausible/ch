"""Verify a completed run and summarize post-warmup samples."""
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path


def summarize(root):
    times = defaultdict(list)
    tables = []
    checks = []
    for line in (root / "checks.log").read_text().splitlines():
        if line.startswith("scratch "):
            tables.append(line.split()[1])
        elif line.startswith("dropped "):
            if line.split()[1] != tables.pop():
                raise ValueError(line)
        elif line.startswith("verified "):
            checks.append(line.split()[1])
    if tables:
        raise ValueError("Unmatched scratch tables " + str(tables))

    with (root / "times.csv").open() as f:
        for link, encoder, rows, case, trial, raw, size, us in csv.reader(f):
            key = (link, encoder, int(rows), case, int(raw), int(size))
            if int(trial) != len(times[key]) or int(us) <= 0:
                raise ValueError((key, trial))
            times[key].append(int(us))

    if not times or checks != [key[3] for key in times]:
        raise ValueError("Check log and timing groups do not match")
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["link", "encoder", "rows", "mode", "raw_bytes", "sent_bytes",
                  "trials", "min_ms", "median_ms", "max_ms"])
    for key, series in times.items():
        group = series[1:]
        if len(group) != {10000: 9, 150000: 5}[key[2]]:
            raise ValueError(key)
        out.writerow([*key, len(group), min(group)/1000, statistics.median(group)/1000,
                      max(group)/1000])


if __name__ == "__main__":
    summarize(Path(sys.argv[1]))
