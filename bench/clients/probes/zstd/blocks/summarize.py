"""Check raw trial logs and reproduce summary.csv from the blocks directory."""
from collections import defaultdict
import csv
from pathlib import Path
from statistics import median
import sys


def report(test, name, mode, samples, trials, parts, max_bytes="", wire=""):
    assert sorted(samples) == list(range(trials + 1)), (name, mode)
    times = [us / 1000 for i, us in samples.items() if i > 0]
    out.writerow([test, name, mode, trials, parts, max_bytes, wire,
                  *(f"{f(times):.2f}" for f in (min, median, max))])


def summarize(folder):
    server = {}
    files = [f"{link}_{case}.log" for link in ("cpu", "direct", "100")
             for case in ("pages", "logs", "large")] + ["cpu_packed.log"]
    for filename in files:
        with (folder / filename).open() as f:
            rows = list(csv.reader(f))
        tag, link, name, count, rounds, level = rows.pop(0)
        assert tag == "run" and filename == f"{link}_{name}.log" and level == "1"
        rounds = int(rounds)
        if link != "cpu":
            scratch, table = rows.pop(0)
            assert scratch == "scratch" and rows.pop() == ["dropped", table]
            verified, copies, written, digest = rows.pop()
            assert verified == "verified" and int(written) == int(count) * int(copies)
            assert int(digest) >= 0
            server[table] = [int(copies), int(written), 0, 0]
        shapes, times = {}, defaultdict(dict)
        for tag, mode, *data in rows:
            if tag == "shape":
                shapes[mode] = list(map(int, data))
            else:
                trial, us = map(int, data)
                assert tag == "time" and trial not in times[mode] and us > 0
                times[mode][trial] = us
        assert shapes.keys() == times.keys() and len({x[0] for x in shapes.values()}) == 1
        if link != "cpu":
            assert int(copies) == len(times) * (rounds + 1) + 1
        for mode, (_, wire, blocks, maximum, _, _) in shapes.items():
            report(link, name, mode, times[mode], rounds, blocks, maximum, wire)
    if (folder / "server.csv").exists():
        with (folder / "server.csv").open() as f:
            actual = {name: list(map(int, values)) for name, *values in list(csv.reader(f))[1:]}
        assert actual == server

    times = defaultdict(dict)
    with (folder / "fragments.csv").open() as f:
        for size, entries, mode, trial, wire, us in csv.reader(f):
            key = (size, entries, mode, wire)
            assert int(trial) not in times[key]
            times[key][int(trial)] = int(us)
    assert len(times) == 30
    for (size, entries, mode, wire), samples in sorted(times.items()):
        report("fragments", size, mode, samples, 9, entries, wire=wire)


out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["test", "input", "mode", "trials", "blocks_or_entries", "max_input_bytes",
              "compressed_bytes", "min_ms", "median_ms", "max_ms"])
summarize(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("raw"))
