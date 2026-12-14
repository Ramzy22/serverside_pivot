# Analytical correctness report

The [analytical contract](SEMANTICS.md) defines calculation order and
aggregation semantics. The independent Python reference evaluates records
without importing the engine or invoking SQL.

In the reference fixture, Equity earns 200 on revenue of 1,000 and Bonds
earns 900 on 9,000. The tested grand-total margin is **11%**. The same fixture
checks each parent's denominator through native level tables, mergeable
partials, per-level aggregation, and the client SQL emitter.

## Release evidence

Dispatch the **Analytical correctness** workflow to certify the local engines
and a live Oracle Free database in one run. With `PIVOT_TEST_ORACLE_URI` set,
the same command can use an existing Oracle test database locally.

```sh
python scripts/certify_analytical_correctness.py --oracle --profile release --output-dir artifacts/analytical-correctness
```

Use `--profile smoke` for a smaller generation budget. Omitting `--oracle`
runs the local engines and records that live Oracle was omitted. Both profiles
emit JUnit XML, JSON counts and a Markdown report. A skipped required test,
an unexpected result or missing evidence fails the run.

| Area | Acceptance evidence |
|---|---|
| Generated analytical configurations | At least 10,000 passing generated examples across the reference and cross-engine suites in the release profile. Runs of the same configuration on different execution paths count as separate observations. |
| Cross-engine | Generated cases and conformance vectors on Ibis DuckDB, SQLite and Polars, conformance of TypeScript-emitted SQL on DuckDB, and client request and transport parity. |
| Measure contract | Every registered aggregation, every derived measure, formula and measure-axis values, empty cells, visible and all-data totals, and derived values on paged and filtered views. The shared cases run on the local Ibis backends, the TypeScript SQL emitter, and live Oracle when required. The matrix allows only named, case-specific capability refusals and JUnit records them separately from numerical comparisons. |
| Oracle | Live Oracle Free executes the shared cases and a decimal precision regression, plus its ledger, bound-statement and cancellation suites. Oracle 19c evidence covers SQL compilation and an offline dependency audit. [Oracle test runner](../../tests/oracle_db/README.md#oracle-19c-compatibility-evidence) |
| Viewport and caching | Pages reconstruct the unpaged result. Expansion, warm level tables, compile-cache eviction, source order and the physical strategy preserve the analytical result. |
| Live and history | Committed mutations and duplicate deliveries match independent recomputation. Additional cases exercise revision races, group moves, rebootstrap and frozen exports. |
| Export | The workbook and CSV validators compare values, column order and types against independent expected results. |

Exact values such as integers, decimals and categories are compared by value.
XLSX files preserve values beyond Excel's 15-digit numeric precision as text by
default. With `xlsxLargeNumbers: 'number'`, the export writes numeric cells
rounded to 15 significant digits so worksheet formulas can use them.
Floating results use relative and absolute tolerances of `1e-9` in the core
and emitter suites. The automated client transport check executes its SQL on
native DuckDB. Browser WASM, hosted warehouses beyond the live Oracle job,
and chart presentation require their own qualification evidence. Coverage for
non-finite values, timezone buckets, and custom collations varies by backend.
The JavaScript core refuses unsafe BigInt conversions. Plain JavaScript numbers
already rounded by the caller cannot be reconstructed.

These gates are empirical evidence for the cases run. Certification requires
the report for the exact commit, with the profile and observed counts shown.

## v0.2.0 local smoke results

The local smoke profile passed on the `v0.2.0` tag (`28ec2d7`) with 65 passing
tests, zero failures and zero skips. It recorded 52 generated examples across
the reference and cross-engine suites. The earlier `839737b` run recorded the
same counts. Live Oracle and the 10,000-example release profile were outside
this run.

| Suite | Passing tests | Passing generated examples |
|---|---:|---:|
| Independent reference | 5 | 22 |
| Cross-engine | 7 | 30 |
| Viewport and cache | 4 | 5 |
| Live data and history | 11 | 40 |
| Export | 38 | 0 |
