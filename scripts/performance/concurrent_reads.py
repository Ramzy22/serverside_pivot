"""Exercise concurrent controller reads against a local DuckDB database.

Run from the repository root with Python scripts/performance/concurrent_reads.py.
Every request skips the result cache. Warm runs reuse levels. Cold runs also
expire the catalog between waves to repeat the first-lookup race.
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "serverside_pivot" / "pivot_engine"))

from pivot_engine import create_tanstack_adapter  # noqa: E402
from pivot_engine.types.pivot_spec import Measure, PivotSpec  # noqa: E402


def filter_cutoff(rows, groups, ordinal):
    # Move through visible groups only. A simple increment can leave the
    # entire first page unchanged across thousands of distinct filters.
    cycle, group = divmod(ordinal, min(100, groups))
    return (rows // (2 * groups) + cycle) * groups + group


def measure(controller, specs, users, waves, cold, changing=None):
    barrier = threading.Barrier(users, timeout=60)
    samples = []
    failures = Counter()

    def read(index, wave):
        spec, expected = specs[index % len(specs)]
        if changing is not None:
            rows, groups, first = changing
            # A unique fact predicate forces a new aggregate, even with warm levels.
            cutoff = filter_cutoff(rows, groups, first + wave * users + index)
            spec = replace(spec, filters=[{"field": "id", "op": ">=", "value": cutoff}])
            expected = [(index % len(specs) + 1) * ((rows - j - 1) // groups - (cutoff - j - 1) // groups)
                        for j in range(min(100, groups))]
        barrier.wait()
        start = time.perf_counter()
        result = controller.run_pivot(spec, force_refresh=True)
        elapsed = time.perf_counter() - start
        if (result["grp"].to_pylist() != list(range(len(expected)))
                or result["amount"].to_pylist() != expected):
            raise AssertionError(f"Wrong result for {spec.table}")
        return elapsed

    duration = 0.0
    with ThreadPoolExecutor(max_workers=users) as pool:
        for wave in range(waves):
            if cold:
                controller.catalog.invalidate()
            start = time.perf_counter()
            futures = [pool.submit(read, i, wave) for i in range(users)]
            for future in futures:
                try:
                    samples.append(future.result(timeout=120))
                except Exception as exc:
                    failures[type(exc).__name__] += 1
            duration += time.perf_counter() - start
    print(json.dumps({
        "users": users, "tables": len(specs), "cold_catalog": cold,
        "changing_filters": changing is not None,
        "reads": users * waves, "errors": dict(failures),
        "reads_per_second": round(len(samples) / duration, 2),
        "median_ms": round(statistics.median(samples) * 1000, 2) if samples else None,
        "p95_ms": round(sorted(samples)[(95 * len(samples) - 1) // 100] * 1000, 2) if samples else None,
    }), flush=True)
    return sum(failures.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--users", nargs="+", type=int, default=[1, 2, 4, 8])
    parser.add_argument("--waves", type=int, default=12)
    parser.add_argument("--groups", type=int, default=4096)
    parser.add_argument("--changing-filters", action="store_true",
                        help="Vary a fact column on every read instead of paging warm levels")
    args = parser.parse_args()
    if min(args.rows, args.waves, args.groups, *args.users) < 1:
        parser.error("rows, waves, groups and user counts must be positive")
    first = 1
    reads = sum(n if n == 1 else 2 * n for n in args.users) * args.waves
    if args.changing_filters and filter_cutoff(args.rows, args.groups, reads) + args.groups > args.rows:
        parser.error("increase --rows to leave at least one full group cycle after filtering")
    c = create_tanstack_adapter(backend_uri="duckdb://:memory:").controller
    errors = 0
    try:
        specs = []
        for i in range(max(args.users)):
            name = f"sales_{i}"
            c.con.raw_sql(
                f"CREATE TABLE {name} AS SELECT i AS id, i % {args.groups} AS grp, {i + 1}::BIGINT AS v "
                f"FROM range({args.rows}) t(i)"
            )
            spec = PivotSpec(table=name, rows=["grp"], limit=100,
                             measures=[Measure(field="v", agg="sum", alias="amount")])
            expected = [(i + 1) * (1 + (args.rows - j - 1) // args.groups)
                        for j in range(min(100, args.rows, args.groups))]
            specs.append((spec, expected))
            c.run_pivot(spec, force_refresh=True)
        for users in args.users:
            if args.changing_filters:
                for count in sorted({1, users}):
                    errors += measure(c, specs[:count], users, args.waves, False, (args.rows, args.groups, first))
                    first += args.waves * users
                continue
            errors += measure(c, specs[:1], users, args.waves, False)
            if users > 1:
                errors += measure(c, specs[:users], users, args.waves, False)
                errors += measure(c, specs[:users], users, args.waves, True)
    finally:
        c.close()
    return int(bool(errors))


if __name__ == "__main__":
    raise SystemExit(main())
