"""Run from bench/clients with python3 logs/summarize.py run.XXXXXXXX."""
from collections import defaultdict
import csv
from pathlib import Path
from statistics import median
import sys


def read(path):
    with path.open() as file:
        return list(csv.reader(file))


def report(key, samples, rounds):
    assert sorted(samples) == list(range(rounds + 1)), key
    ms = [value / 1000 for i, value in samples.items() if i > 0]
    out.writerow([*key, rounds, *(f"{f(ms):.2f}" for f in (median, min, max))])


def summarize(folder):
    hashes = {}
    writes = {}
    for mode, size, rounds in [
        ("direct", 1000, 15),
        ("direct", 10000, 9),
        ("direct", 60000, 7),
        ("link", 10000, 7),
        ("ids_direct", 10000, 9),
        ("ids_link", 10000, 7),
    ]:
        rows = read(folder / f"{mode}_{size}.log")
        start, scratch, lf, ch, reference, *samples, dropped = rows
        assert start[:4] == ["run", mode, str(size), str(rounds)]
        assert scratch[0] == "scratch" and dropped == ["dropped", scratch[1]]
        assert lf[0] == "bytes" and ch[0] == "ch_bytes" and lf[1:3] == ch[1:3]
        assert reference[:2] == ["reference", str(size)]
        key = (mode.startswith("ids_"), size)
        assert hashes.setdefault(key, reference) == reference
        grouped = defaultdict(dict)
        for tag, n, stage, client, index, us in samples:
            assert tag == "sample" and n == str(size)
            timings = grouped[stage, client]
            assert int(index) not in timings and int(us) > 0
            timings[int(index)] = int(us)
        inserts = 1 + sum(
            len(timings) for (stage, _), timings in grouped.items()
            if stage in {"post", "insert", "mapped_insert"}
        )
        writes[scratch[1]] = [inserts, inserts * size, 0, 0]
        expected = 5 if mode != "direct" else (15 if size > 10000 else 20)
        assert len(grouped) == expected, (mode, size, grouped.keys())
        for (stage, client), timings in sorted(grouped.items()):
            report((mode, size, stage, client), timings, rounds)

    grouped = defaultdict(dict)
    server_log = folder / "query_log.csv"
    if server_log.exists():
        totals = {table: list(map(int, counts)) for table, *counts in read(server_log)[1:]}
        assert writes == totals, (writes, totals)

    sizes = {}
    for tag, client, index, us, words, length in read(folder / "prefix.log"):
        assert tag == "prefix" and int(index) not in grouped[client]
        assert sizes.setdefault(client, (words, length)) == (words, length)
        grouped[client][int(index)] = int(us)
    assert sizes["integers"][1] == sizes["original"][1]
    for client, timings in sorted(grouped.items()):
        report(("offline", 10000, "prefix", client), timings, 9)


out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["mode", "rows", "stage", "variant", "trials", "median_ms", "min_ms", "max_ms"])
summarize(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("raw"))
