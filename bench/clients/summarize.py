"""Rebuild the results CSV from the benchmark's raw microsecond samples."""
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

root = Path(sys.argv[1] if len(sys.argv) > 1 else "raw")
runs = defaultdict(list)
for name in ["select", "insert-10000", "insert-100000", "insert-1000000",
             "sync-10000", "sync-100000", "maps"]:
    lines = (root / (name + ".log")).read_text().splitlines()
    table = next(line.split()[1] for line in lines if line.startswith("scratch "))
    assert "dropped " + table in lines, (name, "missing cleanup")
    for line in lines:
        if line.startswith("sample,"):
            _, operation, client, index, microseconds = line.split(",")
            if int(index):
                mode = "sync" if name.startswith("sync") else "default"
                runs[mode, operation, client].append(int(microseconds))

expected = {"grouped": 31, "filtered": 15, "all": 5, "utc_maps": 5,
            "insert_10000": 15, "insert_100000": 9, "insert_1000000": 5}
assert len(runs) == 54, len(runs)
with (root / "summary.csv").open("w", newline="") as stream:
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(["server_settings", "operation", "client", "samples", "median_ms",
                     "min_ms", "max_ms", "pillar_ms/median_ms"])
    for (mode, operation, client), times in sorted(runs.items()):
        assert len(times) == expected[operation]
        median = statistics.median(times)
        pivot = statistics.median(runs[mode, operation, "pillar"])
        writer.writerow([mode, operation, client, len(times), median / 1000,
                         min(times) / 1000, max(times) / 1000, round(pivot / median, 3)])
print(root / "summary.csv")
