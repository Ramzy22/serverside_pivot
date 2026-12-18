"""How does one warm read (scroll) cost grow with the visible tree on the level tier?"""
import statistics
import sys
import time
from dataclasses import replace

import ibis
import numpy as np
import pyarrow as pa
from pivot_engine.core import exec as core
from pivot_engine.core.ir import DerivedMeasure, MeasureRef, PivotQuery, SortKey, Window

N = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
rng = np.random.default_rng(7)
R, S, T = 5000, 20, 10
facts = pa.table({
    "r": pa.array([f"r{i:05d}" for i in rng.integers(0, R, N)]),
    "s": pa.array([f"s{i:02d}" for i in rng.integers(0, S, N)]),
    "t": pa.array([f"t{i:02d}" for i in rng.integers(0, T, N)]),
    "v": pa.array(rng.integers(0, 1000, N)),
})
con = ibis.duckdb.connect()
con.create_table("f", facts)
regions = sorted(set(facts.column("r").to_pylist()))

base = PivotQuery(dataset="f", rows=("r", "s", "t"), measures=(MeasureRef("m", "sum", "v"),))


def timed(q, runs=5):
    core.execute(q, con.table, grand_total=True)  # fill blocks, compile view
    out = []
    for i in range(runs):
        w = replace(q, window=Window(offset=(q.window.offset + 37 * i), limit=100))
        t0 = time.perf_counter()
        f = core.execute(w, con.table, grand_total=True)
        out.append((time.perf_counter() - t0) * 1000)
    return statistics.median(out), f.total


variants = {
    "plain": lambda q: q,
    "measure sort": lambda q: replace(q, sort=(SortKey("m", desc=True),)),
    "rank derived": lambda q: replace(q, derived=(DerivedMeasure("rk", "rank", "m"),)),
}
print(f"N={N}")
for k in (10, 100, 1000, 5000):
    expanded = frozenset((r,) for r in regions[:k])
    for name, f in variants.items():
        q = f(replace(base, expanded=expanded, window=Window(offset=k * 5, limit=100)))
        ms, total = timed(q)
        print(f"expanded {k:>5} regions  visible {total:>7}  {name:<13} {ms:7.1f} ms")
# Everything expanded: no parent list at all.
for name, f in variants.items():
    q = f(replace(base, rows=("r", "s"), expanded=None, window=Window(offset=50_000, limit=100)))
    ms, total = timed(q)
    print(f"all expanded (r,s)      visible {total:>7}  {name:<13} {ms:7.1f} ms")
for name, f in variants.items():
    q = f(replace(base, expanded=None, window=Window(offset=500_000, limit=100)))
    ms, total = timed(q, runs=3)
    print(f"all expanded (r,s,t)    visible {total:>7}  {name:<13} {ms:7.1f} ms")
