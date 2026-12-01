# Analytical correctness report

The [analytical contract](SEMANTICS.md) defines calculation order and
aggregation semantics. The independent Python reference evaluates records
without importing the engine or invoking SQL.

In the reference fixture, Equity earns 200 on revenue of 1,000 and Bonds
earns 900 on 9,000. The tested grand-total margin is **11%**. The same fixture
checks each parent's denominator through native level tables, mergeable
partials, per-level aggregation, and the client SQL emitter.

## Release evidence

Run `python scripts/certify_analytical_correctness.py --profile release --output-dir artifacts/analytical-correctness`
or dispatch the **Analytical correctness** workflow. The output includes
JUnit evidence, machine-readable counts and a Markdown report. The smoke
profile runs the same suites with a smaller generation budget. Both profiles
fail on a skipped required test, an unexpected result or a missing report.

| Area | Acceptance evidence |
|---|---|
| Generated analytical configurations | At least 10,000 passing generated examples across the reference and cross-engine suites in the release profile. Runs of the same configuration on different execution paths count as separate observations. |
| Cross-engine | Every selected test passes. Ibis on DuckDB, SQLite and Polars, and the TypeScript client's emitted SQL on DuckDB. Typed refusals for unsupported operations are checked separately from values. |
| Viewport and caching | Pages reconstruct the unpaged result. Expansion, warm level tables, compile-cache eviction, source order and the physical strategy preserve the analytical result. |
| Live and history | Committed mutations and duplicate deliveries match independent recomputation. Additional cases exercise revision races, group moves, rebootstrap and frozen exports. |
| Export | The workbook and CSV validators compare values, column order and types against independent expected results. |

Exact values such as integers, decimals and categories are compared by value.
Server-generated XLSX files write values beyond Excel's 15-digit numeric
precision as text to preserve every digit.
Floating results use relative and absolute tolerances of `1e-9` in the core
and emitter suites. This profile measures execution of client SQL on DuckDB.
Browser transport, hosted databases and chart presentation need their own
qualification evidence. Coverage for non-finite values, timezone buckets,
and custom collations varies by backend. The JavaScript core refuses unsafe
BigInt conversions. Plain JavaScript numbers already rounded by the caller
cannot be reconstructed.

These gates are empirical evidence for the cases run. Certification requires
the report for the exact commit, with the profile and observed counts shown.

## Local smoke results

The smoke profile passed on `839737b` with 65 passing tests, zero failures,
and zero skips. The 10,000-example release profile remains unverified.

| Suite | Passing tests | Passing generated examples |
|---|---:|---:|
| Independent reference | 5 | 22 |
| Cross-engine | 7 | 30 |
| Viewport and cache | 4 | 5 |
| Live data and history | 11 | 40 |
| Export | 38 | 0 |
