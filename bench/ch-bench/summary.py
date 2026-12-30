"""Validate the expected client matrix and summarize time in milliseconds."""
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

BASE = set("ch ch-go chconn clickhouse-go uptrace mailru clickhouse-rs clickhouse-driver-rust "
           "clickhouse-rust-http clickhouse-cpp clickhouse-driver java jdbc curl clickhouse-client".split())
READERS = BASE | {"ch-query", "ch-zstd", "req_ch", "natch", "pillar"}
WRITERS = (READERS - {"ch-query"}) | {"logflare", "ch-next", "ch-next-zstd", "ch-prepared", "ch-flat"}


def matrix():
    both = [("events-write", 150000, WRITERS), ("events-read", 150000, READERS)]
    yield "events", 5, both
    yield "reverse", 5, both
    yield "small", 9, [("events-write", 10000, WRITERS)]
    yield "site", 11, [("site-read", 1500, READERS)]
    yield "sustained", 21, [("events-write", 150000, {"ch", "ch-next", "ch-go", "ch-prepared",
                                                       "ch-zstd", "ch-next-zstd", "natch"})]
    if "--pageviews" in sys.argv:
        return
    yield "numbers", 5, [("read", 12000000, BASE), ("raw", 12000000, {"ch"})]
    yield "full", 3, [("read", 500000000, BASE - {"mailru", "clickhouse-driver"}),
                      ("raw", 500000000, {"ch"})]
    yield "typed", 5, [(mode, n, {"ch", "ch-go-latest"})
                       for mode in ("int64", "small", "big")
                       for n in (10000, 100000, 1000000) if mode != "big" or n <= 100000]
    yield "stream", 3, [("stream", 300000000, {"ch-go", "ch"}), ("stream-zstd", 300000000, {"ch"})]
    yield "batches", 1, [("batch", 300000000, {"ch-go", "clickhouse-go", "ch"}),
                         ("batch-zstd", 300000000, {"ch"})]


def summarize(root):
    samples = defaultdict(list)
    for name, runs, cases in matrix():
        remaining = {(client, mode, n, i) for mode, n, clients in cases
                     for client in clients for i in range(1, runs + 1)}
        with (root / (name + ".csv")).open() as f:
            for client, mode, rows, trial, us in csv.reader(f):
                remaining.remove((client, mode, int(rows), int(trial)))
                if int(us) <= 0:
                    raise ValueError(f"Nonpositive time in {name}.csv")
                name_in_report = "sustained-write" if name == "sustained" else mode
                samples[name_in_report, int(rows), client].append(int(us))
        if remaining:
            raise ValueError(f"Missing in {name}.csv: {remaining}")
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["operation", "rows", "client", "samples", "min_ms", "median_ms", "max_ms", "mean_ms"])
    for key, times in sorted(samples.items()):
        out.writerow([*key, len(times), min(times)/1000, statistics.median(times)/1000, max(times)/1000,
                      round(statistics.mean(times)/1000, 4)])


if __name__ == "__main__":
    summarize(Path(sys.argv[1]))
