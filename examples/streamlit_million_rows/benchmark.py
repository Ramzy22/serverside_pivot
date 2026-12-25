"""Time two pivot layouts in fresh processes. Verify all cells after timing."""
import argparse
import json
import subprocess
import sys
from pathlib import Path
from statistics import median
from time import perf_counter

import duckdb
from pivot_engine.runtime import PivotRuntimeService, PivotViewState
from sales import COLUMNS, EXPANDED, ROWS, VALUES, make_adapter, sales_data
from verify import check, query, reference


def once(count):
    start = perf_counter()
    orders = sales_data(count)
    assert orders.num_rows == count
    generated = perf_counter()
    adapter = make_adapter(orders)
    try:
        service = PivotRuntimeService(adapter_getter=lambda: adapter)
        loaded = perf_counter()
        result = {"generate_ms": (generated-start)*1000, "load_ms": (loaded-generated)*1000}
        responses = []
        for epoch, cols in enumerate((COLUMNS, COLUMNS + ["channel"]), 1):
            state = PivotViewState(row_fields=ROWS, col_fields=cols, val_configs=VALUES,
                                   expanded=EXPANDED, show_row_totals=True, show_col_totals=True)
            runs = [query(service, state, (epoch-1)*6 + i, epoch) for i in range(1, 7)]
            label = "quarter" if epoch == 1 else "channel"
            result[label + "_ms"] = [t for _, t in runs]
            responses.append(runs)
        with duckdb.connect() as db:
            db.register("orders", orders)
            total = db.execute("SELECT SUM(revenue) FROM orders").fetchone()[0]
            for idx, runs in enumerate(responses):
                expected = reference(db, idx == 1)
                assert sum(map(len, expected.values())) == (85, 153)[idx]
                for rows, _ in runs:
                    assert check(rows, expected) == total
        result["total"] = total
        return result
    finally:
        adapter.controller.close()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Enable assertions for SQL verification.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=10_000_000)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.rows < 96 or args.runs < 1:
        parser.error("Use at least 96 rows and one run.")
    if args.child:
        print(json.dumps(once(args.rows)))
    else:
        samples = []
        for i in range(args.runs):
            cmd = [sys.executable, str(Path(__file__).resolve()), "--child", "--rows", str(args.rows)]
            sample = json.loads(subprocess.check_output(cmd, text=True))
            samples.append(sample)
            print(json.dumps(sample), flush=True)
        assert len({s["total"] for s in samples}) == 1
        for label in ("quarter_ms", "channel_ms"):
            first = median(s[label][0] for s in samples)
            repeat = median(t for s in samples for t in s[label][1:])
            print(f"{label} first median {first:.1f} ms, repeat median {repeat:.1f} ms")
