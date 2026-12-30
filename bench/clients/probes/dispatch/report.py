"""Check the two insert runs and the two offline guard runs, then pool timed samples."""
import csv
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

if not __debug__:
    raise RuntimeError("Use Python without -O")
root = Path(sys.argv[1])
out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["fixture","input","variant","trials","first_ms","second_ms","median_ms","min_ms","max_ms"])
tables = {}
for group in ("shift", "insert"):
    results = defaultdict(lambda: [[], []])
    for pass_no, name in enumerate(("shift1","shift2") if group == "shift" else ("97","131")):
        samples = defaultdict(dict)
        scratch = {}
        sizes = {}
        with (root / (name+".csv")).open() as f:
            for tag, *fields in csv.reader(f):
                if tag == "scratch":
                    shape, table = fields
                    assert re.fullmatch("ch_dispatch_[a-f0-9]{16}", table)
                    scratch[shape] = table
                elif tag == "reference":
                    shape, n, digest = fields
                    sizes[shape] = int(n)
                elif tag == "dropped":
                    shape, table = fields
                    assert scratch.pop(shape) == table
                    tables[table] = (sizes[shape], 1+sum(len(v) for k,v in samples.items() if k[0]==shape))
                elif tag == "sample":
                    shape, kind, r, variant, us = fields
                    values = samples[shape,kind,variant]
                    assert int(r)==len(values) and int(us)>0
                    values[int(r)] = int(us)/1000
        assert not scratch and len(samples) == (22 if group=="shift" else 30)
        for key, values in samples.items():
            assert len(values) == (16 if group=="shift" else 12)
            results[key][pass_no] = list(values.values())[1:]
    for key,(a,b) in sorted(results.items()):
        assert len(a)==len(b)
        v=a+b
        out.writerow([*key,len(v),median(a),median(b),round(median(v),4),min(v),max(v)])

file = root / "server.csv"
if "--audit" in sys.argv[2:]:
    sys.path.insert(0,str(Path(__file__).resolve().parents[3] / "ch-bench/controlled"))
    from report import query_log
    with file.open("w") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["table","interface","rows","async","native_blocks","server_ms"])
        w.writerows(query_log(tables,"ch_dispatch_"))

seen = Counter()
with file.open() as f:
    for entry in csv.DictReader(f):
        t = entry["table"]
        assert int(entry["rows"]) == tables[t][0] and entry["async"]=="0" and entry["interface"]=="2"
        seen[t]+=1
assert len(tables)==6 and seen=={t:n for t,(_,n) in tables.items()}
