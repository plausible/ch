"""Check the matched log writers from raw ETS events through insert acknowledgement."""
import csv
from collections import defaultdict
from pathlib import Path
import re
from statistics import median
import sys
import time
from report import query_log


def summarize(root, audit):
    tables = {}
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["rows","writer","trials","min_ms","median_ms","max_ms"])
    sizes = [(1200,1)] if (root / "1200.log").exists() else [(10000,9),(60000,7)]
    for n, trials in sizes:
        with (root / f"{n}.log").open() as f:
            start, scratch, ref, *rows, dropped = csv.reader(f)
        assert start[:4] == ["run","codecs",str(n),str(trials)] and ref[:2] == ["reference",str(n)]
        table = scratch[1]
        assert scratch[0] == "scratch" and re.fullmatch("ch_logbench_[0-9a-f]{16}",table)
        assert dropped == ["dropped",table]
        samples = defaultdict(list)
        for tag, size, stage, mode, i, us in rows:
            assert tag == "sample" and int(size) == n and stage == "insert"
            assert int(i) == len(samples[mode]) and int(us) > 0
            samples[mode].append(int(us) / 1000)
        assert set(samples) == set("lf_rust_plain lf_rust_zstd lf_rust_gzip ch_plain ch_zstd ch_gzip lf_rust_ch_plain lf_rust_ch_zstd".split())
        for writer, values in sorted(samples.items()):
            assert len(values) == trials + 1
            out.writerow([n, writer, trials, min(values[1:]), median(values[1:]), max(values[1:])])
        tables[table] = (n, len(rows)+1)

    file = root / "server.csv"
    if audit:
        for _ in range(15):
            entries = query_log(tables, "ch_logbench_")
            if len(entries) >= sum(v[1] for v in tables.values()):
                break
            time.sleep(1)
        with file.open("w") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(["table","interface","written_rows","async","compressed_native_blocks","server_ms"])
            writer.writerows(entries)
    counts = defaultdict(int)
    with file.open() as f:
        for table, interface, rows, queued, blocks, ms in list(csv.reader(f))[1:]:
            assert int(rows) == tables[table][0] and queued == "0" and interface == "2"
            counts[table] += 1
    assert counts == {t: v[1] for t, v in tables.items()}


if __name__ == "__main__":
    summarize(Path(sys.argv[1]), "--audit" in sys.argv[2:])
