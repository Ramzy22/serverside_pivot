# Pivot runtime vs AG Grid SSRM — server benchmark

## Oracle level cache

Run the live suite from [the Oracle test instructions](../tests/oracle_db/README.md).
For a separate timing run on an idle machine, use

```bash
docker compose -f tests/oracle_db/compose.yaml run --build --rm -v "$PWD/artifacts:/results" -e PIVOT_TEST_ORACLE_BENCHMARK=1 verify python -m pytest -q tests/core/test_oracle_database.py -k oracle_level_timings -o junit_family=xunit1 --junitxml=/results/oracle-timings.xml
```

The timing test discards one warm-up and checks medians over five runs.
It measures a 42,000-row two-column fetch (under 150 ms), cold first page
(at most 110% of direct latency) and a loaded page (at most 10 ms).
The same command exercises inclusion and exclusion of 1,024, 4,096 and
8,192 two-column parents against 25,000 rows, with and without NULL keys.
Every case checks the exact returned IDs. The one-second median limit
guards against repeated JSON scans. The JUnit properties in
`artifacts/oracle-timings.xml` include query construction, compilation and fetch time.
The page tests use the 192-record integration fixture. Repeat with representative
data before using these timings for capacity planning.

## Concurrent DuckDB reads

Run a single controller with one million rows per table and synchronized readers.

```bash
python scripts/performance/concurrent_reads.py --users 1 2 4 8 --waves 48
python scripts/performance/concurrent_reads.py --changing-filters --users 1 2 4 8 --waves 48
```

Both runs bypass the response cache and compare concurrent reads on one table
with reads on separate tables. The first command times 100-row pages from
prebuilt levels. Its cold catalog case invalidates metadata before each wave
to repeat the first-lookup race without rebuilding the aggregate levels.

The second command changes a lower bound on the fact row ID for every request.
Each filter selects roughly half the records and forces a new aggregation.
The bounds advance through the visible groups so each new filter changes
at least one sum on the page. The harness verifies group IDs and sums. Distinct filters
can build their first level concurrently. Requests for the same scoped level
normally wait for the first build and reuse its result when it fits the cache.
A caller that already holds the table lock builds independently so it cannot
block the first builder from publishing. Throughput can plateau after the
first few readers. Compare latency as well as total throughput at each load.

Long runs can cross the eviction threshold. The DuckDB level cache estimates
the space used by each column as well as the row payload. Compare runs with
the same `PIVOT_CACHE_MAX_BYTES`, user counts and wave count. All cases in
one command share a controller, so later cases include the effects of prior
cache pressure.

Each JSON line reports successful reads per second, median and p95 latency in
milliseconds, and errors by type. A query error or incorrect result makes the
run fail. Use `--rows` and `--groups` to change the dataset. Compare runs on the
same idle host. Neither command measures HTTP overhead.

## DuckDB and AG Grid

**Script:** `scripts/benchmark_core_vs_aggrid.py` (the M6 gate harness; see
[`docs/architecture/M6_PERFORMANCE_PLAN.md`](architecture/M6_PERFORMANCE_PLAN.md) and [`docs/gates/M6.md`](gates/M6.md)).

```bash
python scripts/benchmark_core_vs_aggrid.py --sizes 200000,1000000 --runs 5 --max-ratio 1.0
PIVOT_WORKER_MEMORY_HARD_LIMIT_BYTES=13000000000 \
  python scripts/benchmark_core_vs_aggrid.py --sizes 10000000 --runs 5 --max-ratio 1.0 --json-out m6-10m.json
```

On Windows PowerShell for the 10M run:

```powershell
$env:PIVOT_WORKER_MEMORY_HARD_LIMIT_BYTES="13000000000"
python scripts/benchmark_core_vs_aggrid.py --sizes 10000000 --runs 5 --max-ratio 1.0 --json-out m6-10m.json
```

## Prewarming a server view

Call `PivotRuntimeService.prewarm` before serving a known pivot view on writable
in-process DuckDB. It uses the normal viewport path with a small window to
prepare the level tables for the supplied expansion state. Later windows can
reuse those tables until the cache evicts them or the dataset changes.

```python
view = PivotViewState(
    row_fields=["region", "account"],
    val_configs=[{"field": "sales_cents", "agg": "sum"}],
    expanded={"Region0001": True},
)
await service.prewarm("benchmark_facts", view)
```

To warm while startup continues, schedule `asyncio.create_task(service.prewarm(...))`
in the worker's event loop. Use the same total setting and server-issued row
grant as the first viewport read. A protected dataset must be warmed under a
grant for that dataset. Each worker maintains its own cache.

A local check of the 1M-row hierarchy fixture took 89.2 ms cold and 25.9 ms
after prewarming for rows 2000–2199. The warm-up itself took 81.0 ms. These
are medians of three runs per condition. All 201 returned rows, including the
grand total, matched across the runs.

## What it measures

- **AG Grid:** the native AG Grid Enterprise SSRM DuckDB datasource of the million-row browser comparison
  (`scripts/performance/million_queries.query_ag_grid`), plus its grand-total request. Each `getRows`
  aggregates exactly the next group level, pages it, counts it, and pivots the page in long form.
- **Product:** `PivotRuntimeService` with the same workspace (region > account > product, period pivot,
  sum of `sales_cents` and `units`, row and column totals) and the client's default column window.
- **Data:** the comparison's deterministic Arrow facts (`scripts/performance/million_dataset.py`), loaded
  into both engines in the same process:
  - `hierarchy`: 5,000 regions × 5 accounts × 5 products, 4 periods;
  - `wide`: 8 regions × 16 accounts × 8 products, 256 periods (512 pivoted measure columns).
- **Scenarios:**
  - initial collapsed view;
  - vertical scroll (`rows 2000-2199` for `hierarchy`, `rows 2-3` for `wide`);
  - expanding the first region, expanding a new node, repeated expand, collapse/re-expand;
  - horizontal scroll (`columns 2..3` for `hierarchy`, `columns 48..71` for `wide`);
  - a region filter (`Region0001`);
  - a sort by the `P000|units` pivot cell descending;
  - 256-period full-width read (`wide`);
  - expanding after the collapsed view is cached (`expand after a cached view`).
- **Timing:** in-process, server side only, with no HTTP and no browser. The median of `--runs` (`5`).
  - **Uncached interaction (`productMs` vs `agMs`):** response, result, and viewport caches are cleared
    before every timed run on both sides (`product.clear_views()`). For `initial (collapsed)`, the compile
    cache and level tables are cleared too; for subsequent interactions after a view, reusable DuckDB
    level tables and compiled statements persist across cleared view caches, while AG Grid's uncached
    SSRM datasource re-queries the facts table.
  - **Cold first (`first`):** the product's first request of a scenario with every cache tier — including
    the compile cache and level tables — cleared before the run.
  - **Cache hit (`hit`):** an identical repeat (`same_epoch=True` on product, `cached=True` on AG Grid).
- **Correctness:** every timed scenario is checked cell by cell. Each AG Grid page row and the grand total
  must equal the product row with the same path, read in an untimed all-columns pass. Any mismatch fails
  the run.

## Current results (`v0.1.0`, 2026-11-29)

Measured on `v0.1.0` (`master`), Intel Core i7-11800H (16 logical cores), 16 GB RAM, Windows 11,
Python 3.12.6, DuckDB 1.4.3, PyArrow 22.0.0, Ibis 12.0.0. Median of 5 runs (`--runs 5`).

**Summary:** `serverside-pivot` beats AG Grid SSRM on **63 / 63** evaluated scenarios across `200k`, `1M`,
and `10M` rows (every ratio `< 1.00×`), with **192,978 / 192,978 cells verified identical** (`0` mismatches).

### Ratio overview (`Product ÷ AG Grid`, lower is better; `< 1.00×` = faster than AG Grid)

| Scenario | 200k | 1M | 10M | 10M Speedup |
|---|---:|---:|---:|---:|
| `hierarchy` — initial (collapsed) | `0.75×` | `0.94×` | `0.98×` | **1.02×** |
| `hierarchy` — vertical scroll (rows 2000–2199) | `0.42×` | `0.29×` | `0.08×` | **13.0×** |
| `hierarchy` — expand first region | `0.77×` | `0.79×` | `0.41×` | **2.4×** |
| `hierarchy` — expand a new node | `0.81×` | `0.86×` | `0.43×` | **2.3×** |
| `hierarchy` — expand repeated | `0.65×` | `0.58×` | `0.14×` | **7.1×** |
| `hierarchy` — collapse/re-expand | `0.63×` | `0.51×` | `0.14×` | **7.2×** |
| `hierarchy` — horizontal scroll | `0.31×` | `0.26×` | `0.08×` | **13.0×** |
| `hierarchy` — filter region | `0.98×` | `0.83×` | `0.24×` | **4.2×** |
| `hierarchy` — sort `P000\|units` desc | `0.50×` | `0.42×` | `0.10×` | **10.2×** |
| `hierarchy` — expand after a cached view | `0.74×` | `0.88×` | `0.48×` | **2.1×** |
| `wide` — initial (collapsed) | `0.47×` | `0.65×` | `0.56×` | **1.8×** |
| `wide` — vertical scroll (rows 2–3) | `0.36×` | `0.28×` | `0.07×` | **15.2×** |
| `wide` — expand first region | `0.51×` | `0.46×` | `0.59×` | **1.7×** |
| `wide` — expand a new node | `0.58×` | `0.41×` | `0.64×` | **1.6×** |
| `wide` — expand repeated | `0.32×` | `0.25×` | `0.06×` | **16.0×** |
| `wide` — collapse/re-expand | `0.28×` | `0.25×` | `0.06×` | **16.7×** |
| `wide` — horizontal scroll | `0.26×` | `0.16×` | `0.05×` | **18.6×** |
| `wide` — filter region | `0.63×` | `0.54×` | `0.16×` | **6.4×** |
| `wide` — sort `P000\|units` desc | `0.27×` | `0.22×` | `0.03×` | **29.4×** |
| `wide` — 256-period full width | `0.40×` | `0.37×` | `0.07×` | **13.7×** |
| `wide` — expand after a cached view | `0.61×` | `0.42×` | `0.37×` | **2.7×** |

### Detailed latencies (`ms`, median of 5 runs)

#### `hierarchy` (5,000 regions × 5 accounts × 5 products, 4 periods)

| Scenario | 200k (AG vs Prod) | 1M (AG vs Prod) | 10M (AG vs Prod) | 10M Cold First | Cells Verified |
|---|---:|---:|---:|---:|---:|
| initial (collapsed) | `63.3` vs **`47.5`** | `68.5` vs **`64.6`** | `366.6` vs **`359.8`** | `460.3` | 2,010 |
| vertical scroll rows 2000–2199 | `54.0` vs **`22.6`** | `64.3` vs **`18.5`** | `280.7` vs **`21.7`** | `1,630.5` | 2,010 |
| expand first region | `29.9` vs **`23.0`** | `31.9` vs **`25.2`** | `134.7` vs **`55.3`** | `337.2` | 60 |
| expand a new node | `28.8` vs **`23.2`** | `27.3` vs **`23.4`** | `139.0` vs **`59.4`** | `294.7` | 60 |
| expand repeated | `25.0` vs **`16.2`** | `34.2` vs **`19.7`** | `151.8` vs **`21.3`** | `339.6` | 60 |
| collapse/re-expand | `25.2` vs **`15.9`** | `36.0` vs **`18.5`** | `151.2` vs **`20.9`** | `321.9` | 60 |
| horizontal scroll | `48.4` vs **`15.1`** | `62.9` vs **`16.1`** | `281.0` vs **`21.6`** | `284.9` | 2,010 |
| filter region | `19.0` vs **`18.7`** | `23.9` vs **`19.8`** | `102.0` vs **`24.4`** | `61.1` | 20 |
| sort `P000\|units` desc | `53.6` vs **`26.8`** | `74.6` vs **`31.5`** | `322.0` vs **`31.5`** | `266.8` | 2,010 |
| expand after a cached view | `29.9` vs **`22.1`** | `31.9` vs **`28.2`** | `134.7` vs **`65.2`** | — | — |

#### `wide` (8 regions × 16 accounts × 8 products, 256 periods)

| Scenario | 200k (AG vs Prod) | 1M (AG vs Prod) | 10M (AG vs Prod) | 10M Cold First | Cells Verified |
|---|---:|---:|---:|---:|---:|
| initial (collapsed) | `75.9` vs **`36.0`** | `84.2` vs **`54.4`** | `397.5` vs **`223.8`** | `278.9` | 4,626 |
| vertical scroll rows 2–3 | `48.3` vs **`17.2`** | `65.5` vs **`18.4`** | `280.9` vs **`18.5`** | `232.9` | 1,542 |
| expand first region | `53.4` vs **`27.3`** | `77.9` vs **`36.1`** | `293.7` vs **`174.4`** | `448.9` | 8,738 |
| expand a new node | `58.0` vs **`33.9`** | `95.2` vs **`39.3`** | `276.1` vs **`177.4`** | `398.3` | 8,738 |
| expand repeated | `61.2` vs **`19.6`** | `80.9` vs **`19.8`** | `262.8` vs **`16.4`** | `443.7` | 8,738 |
| collapse/re-expand | `70.5` vs **`19.9`** | `78.4` vs **`19.3`** | `282.1` vs **`16.9`** | `457.3` | 8,738 |
| horizontal scroll | `57.5` vs **`15.2`** | `83.6` vs **`13.2`** | `402.2` vs **`21.7`** | `220.0` | 4,626 |
| filter region | `32.9` vs **`20.9`** | `41.6` vs **`22.6`** | `193.6` vs **`30.4`** | `109.8` | 1,028 |
| sort `P000\|units` desc | `62.8` vs **`17.0`** | `88.2` vs **`19.0`** | `502.6` vs **`17.1`** | `198.9` | 4,626 |
| 256-period full width | `66.5` vs **`26.6`** | `81.3` vs **`30.1`** | `409.3` vs **`29.9`** | `206.2` | 4,626 |
| expand after a cached view | `53.4` vs **`32.8`** | `77.9` vs **`32.7`** | `293.7` vs **`108.5`** | — | — |

- **Cache hits (exact repeat):** AG Grid `~0.07–0.11 ms` (in-process dict lookup); `serverside-pivot` `~0.9–1.4 ms` across standard windowed views (`~2.1–2.5 ms` on 256-period full width), including full runtime envelope handling and session gate validation.
- **One-time table load (`loadMs`):**
  - `200k`: `hierarchy` AG `195 ms` vs product `487 ms`; `wide` AG `154 ms` vs product `126 ms`.
  - `1M`: `hierarchy` AG `426 ms` vs product `457 ms`; `wide` AG `431 ms` vs product `467 ms`.
  - `10M`: `hierarchy` AG `2,339 ms` vs product `5,735 ms`; `wide` AG `2,246 ms` vs product `4,357 ms`.

## Historical baseline (2026-11-25, before M6)

Recorded before the M6 golden-core read-path and level-table architecture landed (`v0.0.97`–`v0.1.0`),
on the same i7-11800H host. Product ÷ AG Grid, uncached; lower is better.

| Scenario | Pre-M6 (200k / 1M / 10M) | `v0.1.0` (200k / 1M / 10M) | 10M Relative Improvement |
|---|---:|---:|---:|
| hierarchy initial | `7.3×` / `7.8×` / `5.0×` | `0.75×` / `0.94×` / `0.98×` | **5.1×** |
| hierarchy vertical scroll | `8.7×` / `8.4×` / `6.5×` | `0.42×` / `0.29×` / `0.08×` | **84×** |
| hierarchy expand | `15.6×` / `22.2×` / `36.2×` | `0.77×` / `0.79×` / `0.41×` | **88×** |
| hierarchy filter | `4.3×` / `4.8×` / `14.1×` | `0.98×` / `0.83×` / `0.24×` | **59×** |
| hierarchy sort by pivot cell | `10.5×` / `10.5×` / `22.0×` | `0.50×` / `0.42×` / `0.10×` | **224×** |
| wide initial | `3.1×` / `3.6×` / `4.3×` | `0.47×` / `0.65×` / `0.56×` | **7.6×** |
| wide expand | `6.3×` / `5.0×` / `7.8×` | `0.51×` / `0.46×` / `0.59×` | **13.1×** |
| wide filter | `6.5×` / `7.4×` / `14.0×` | `0.63×` / `0.54×` / `0.16×` | **89×** |
| wide sort | `6.0×` / `6.0×` / `10.7×` | `0.27×` / `0.22×` / `0.03×` | **315×** |

## Retired

`scripts/benchmark_vs_aggrid.py` and the results it produced (the "20–967× faster" tables) are withdrawn.
Its warmup filled the product cache, so every product figure it reported was a cache hit, compared against
an uncached pandas simulation of a datasource that is not AG Grid's.
