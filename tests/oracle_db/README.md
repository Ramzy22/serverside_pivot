# Run the pivot engine on Oracle Free

From the repository root, with Docker running Linux containers and Docker Compose 2.17 or later, run

```sh
docker compose -f tests/oracle_db/compose.yaml run --build --rm verify
```

Compose starts Oracle Free, waits for its database health check, and runs pytest in a Python container using the checkout and its declared runtime dependencies. The first run downloads the database image and Python packages. Oracle listens on the Compose network. The application user and password in the Compose file are local test credentials.

The level-cache test repeats the direct queries with a fixed random seed and compares
records, identities, totals and additional page windows. The [separate timing run](../../docs/BENCHMARK.md#oracle-level-cache)
measures Arrow fetch, a cold page and a cached scroll without competing pytest workers.

The live numeric test compares the driver's explicit Arrow schema and cursor
results to exact values for unconstrained `NUMBER`, `NUMBER(38,8)`, integers
above 2^53 and NULLs. The test requires a driver with `requested_schema`
support. The parent tests send over 65,535 key values through one CLOB and
verify inclusion and exclusion of compound paths with NULLs.
The 25,000-row fixture also checks values equal to the NULL replacements.
The typed table tests compare Arrow and cursor results for both Oracle
zoned timestamp types, two times on the same `DATE`, and 19- and 38-digit
integers. They exercise filters, row keys, expansion and cached pages.
For unconstrained `NUMBER`, two dataset registrations use different scales
on the same table. See [Oracle column types](../../docs/OPERATIONS.md#oracle-column-types).

Each pytest worker connects to `FREEPDB1` through the engine's `IbisBackend` Oracle URI connector, creates a uniquely named ledger table, and commits 192 sales and refunds. The seed includes repeated buyers, missing prices, case variants, blank channels, and fixed-point amounts. The fixture checks the inserted row and non-NULL channel counts before running the pivot core and drops its own table at teardown.

The suite compares ordered row paths, measures, subtotals, pivot cells, page sizes, total row counts, and grand totals against the repository's independent Python reference. The cases include case-insensitive and aggregate filters, Oracle empty-string handling, a page past the end, and a filter matching zero records. Monetary sums must match exactly. Decimal averages are compared at the declared widened scale. A separate precision case checks adjacent cent values beyond JavaScript's exact integer range, a fractional-cent average, and a filter that depends on that fraction.

The scenarios also cover minimum and maximum, leaf partials, ragged paths, pivot cell sorting, all-data totals, collapsed hierarchy nodes, NULL membership filters, zero-size pages, and subtotals after their children. Mixed-case quoted identifiers and a NOT NULL source dimension exercise metadata handling and the nullable dimensions introduced by totals. Additional cases verify that bound queries over registered SQL run on pooled Oracle connections and that cancelling one lease leaves another usable.

The registered COB date cases submit the default date, a second date, and the
original date through one runtime and viewport. They compare the returned sums
and distinct counts with the seed records for each date under all three CTE
policies. The JUnit output records the Oracle server version for these cases.

The shared measure suite covers every registered aggregation and derived measure, formulas, per-member measures, and filters before and after derived calculations. Oracle's Ibis compiler currently issues typed capability refusals for `first`, `last`, and `array_agg`. Every other shared Oracle case must return the reference values.

The pinned image uses Oracle 23.26.4 (26ai). The runner uses four pytest workers at most, with a separate committed table per worker. The command also runs the Oracle 19c SQL compilation checks. The analytical certification workflow provisions Oracle Free and includes these tests in its evidence.

The [analytical workflow](../../.github/workflows/analytical-correctness.yml)
runs the smoke profile for relevant pull requests and pushes to master. Manual
runs can also select the larger release profile. Both profiles exclude the
[opt-in benchmarks](../../docs/BENCHMARK.md#oracle-level-cache) and require
every selected test to run without skips.

The live suite covers cancellation on separate leases (#4) and switches
regions in a partially expanded hierarchy using identical SQL with different
bind values (#5). It checks restricted leaf aggregation against reference
rows and totals, including a NULL parent (#6). These checks establish result
correctness on Oracle Free. Measuring cursor reuse and In-Memory performance on
Oracle 19c still requires a representative deployment and execution plans.

The test command returns pytest's exit code. Connection, SQL, capability, and parity errors fail the live suite. Ordinary repository test runs skip these cases unless `PIVOT_TEST_ORACLE_URI` is set.

The database stays running for repeated tests. To release this simulation's database, network, and volumes, run

```sh
docker compose -f tests/oracle_db/compose.yaml down -v
```

## Oracle 19c compatibility evidence

The CI image supplies the database startup, health check and `FREEPDB1` service
name. The test fixtures connect through `PIVOT_TEST_ORACLE_URI`, so a 19c test
instance can use its own service name and test schema. The fixtures use
`VARCHAR2` and fixed-point `NUMBER(p,s)` columns. They check that zero-length
strings become NULL and that fixed-point sums and widened averages preserve the
expected precision. [Oracle 19c data types](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Data-Types.html) · [Oracle 19c NULL behavior](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Nulls.html)

An offline Oracle compiler audit covered 56 ledger, shared-measure and
fixed-point query shapes. Of these, 51 generated Oracle SQL. The other five
hit the known Ibis compilation limits for `first`, `last` or `array_agg`.
The generated queries contained no SQL Boolean literals, `QUALIFY`,
`IS NOT DISTINCT FROM`, or `SELECT` without `FROM`. The paged reads use
ordered windows over common table expressions. The bound-statement test uses
named bind variables, and the cancellation test uses two pooled connections
and `python-oracledb` cancellation. [Oracle 19c SELECT reference](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/SELECT.html) · [Driver cancellation API](https://python-oracledb.readthedocs.io/en/latest/api_manual/connection.html#oracledb.Connection.cancel)

Live 19c result parity, cancellation and optimizer plans still need a run
against a 19c database. With `PIVOT_TEST_ORACLE_URI` set to a 19c test schema,
the certification harness runs the same Oracle test selection.

```sh
python scripts/certify_analytical_correctness.py --oracle --profile release --output-dir artifacts/oracle-19c
```

### Record actual plans for the registered date reads

Use a partition-capable Oracle test schema with the same `PIVOT_TEST_ORACLE_URI`.
For this diagnostic, the schema needs read access to `V$SQL`, `V$SQL_PLAN`,
`V$SESSION`, and `V$SQL_PLAN_STATISTICS_ALL` for `DBMS_XPLAN.DISPLAY_CURSOR`.
[Oracle DBMS_XPLAN reference](https://docs.oracle.com/en/database/oracle/oracle-database/19/arpls/DBMS_XPLAN.html)

```sh
PIVOT_TEST_ORACLE_PLANS=1 python -m pytest -q tests/core/test_oracle_database.py \
  -k registered_cob_date -o junit_family=xunit1 --junitxml=artifacts/oracle-cob-plans.xml
```

With this option the ledger uses three range partitions on the date column.
The tests capture the plan from the session that just executed the bound pivot
query and check that the date filter reads a single partition. The XML includes
the server version, partition bounds, and hint report for each policy. Look
for `TEMP TABLE TRANSFORMATION` and `LOAD AS SELECT` in the captured plans to
compare how Oracle handled the shared CTE. [Oracle partition pruning reference](https://docs.oracle.com/en/database/oracle/oracle-database/19/vldbg/partition-pruning.html) · [Oracle optimizer hint reports](https://docs.oracle.com/en/database/oracle/oracle-database/19/tgsql/influencing-the-optimizer.html)

## The React flagship on Oracle

The `runtime` service (Compose profile `react`) serves the flagship runtime on Oracle: `react_runtime.py` seeds the 12,000-row `revenue_operations` demo table with Oracle types (`NUMBER(14,2)` money, `NUMBER(10)` units) and publishes the Pivot Runtime Protocol V1 on `127.0.0.1:8765`. Backend errors are logged in full in the container output; clients only see a stable code.

```sh
docker compose -f tests/oracle_db/compose.yaml --profile react up --build -d runtime
cd examples/flagship_react && npm run preview    # http://127.0.0.1:5174
docker compose -f tests/oracle_db/compose.yaml --profile react logs -f runtime
```

Stop it with `docker compose -f tests/oracle_db/compose.yaml --profile react stop runtime`.
