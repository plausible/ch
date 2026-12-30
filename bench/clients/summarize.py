"""Rebuild the results CSV from the benchmark's raw microsecond samples."""
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

root = Path(sys.argv[1] if len(sys.argv) > 1 else "raw")
suite = (root / "suite").read_text().strip() if (root / "suite").exists() else "original"
logs = ["select", "maps", "sync-10000"]
if suite != "smoke":
    logs.append("sync-100000")
if suite == "original":
    logs.extend(["insert-10000", "insert-100000", "insert-1000000"])
elif suite == "full":
    logs.append("sync-1000000")

runs = defaultdict(list)
for name in logs:
    lines = (root / (name + ".log")).read_text().splitlines()
    table = next(line.split()[1] for line in lines if line.startswith("scratch "))
    assert "dropped " + table in lines, (name, "missing cleanup")
    for line in lines:
        if line.startswith("sample,"):
            _, operation, client, index, microseconds = line.split(",")
            mode = "sync" if name.startswith("sync") else "default"
            samples = runs[mode, operation, client]
            assert int(index) == len(samples), (name, client, "missing or duplicate sample")
            samples.append(int(microseconds))

expected = {"grouped": 31, "filtered": 15, "all": 5, "utc_maps": 5,
            "insert_10000": 15, "insert_100000": 9, "insert_1000000": 5}
assert len(runs) == {"original": 54, "full": 50, "smoke": 34}[suite], len(runs)
for (_, operation, client), times in runs.items():
    times.pop(0)  # warmup
    count = 1 if suite == "smoke" else expected[operation]
    assert len(times) == count, (operation, client, len(times), count)

with (root / "summary.csv").open("w", newline="") as stream:
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(["server_settings", "operation", "client", "samples", "median_ms",
                     "min_ms", "max_ms", "pillar_ms/median_ms"])
    for (mode, operation, client), times in sorted(runs.items()):
        median = statistics.median(times)
        pivot = statistics.median(runs[mode, operation, "pillar"])
        writer.writerow([mode, operation, client, len(times), median / 1000,
                         min(times) / 1000, max(times) / 1000, round(pivot / median, 3)])
print(root / "summary.csv")
