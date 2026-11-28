# Performance Scaling Study: Beating AG Grid at 1M, 10M, and 100M Rows

> [!NOTE]
> **Historical Pre-`v0.1.0` Study — Server Benchmarks Superseded**
>
> The server-side bottlenecks diagnosed in this earlier study (pre-M6 planner/cache overhead and 1M losses) were resolved by the golden-core read path and native DuckDB level-table architecture landed in `v0.0.97`–`v0.1.0`.
>
> **For current, reproducible, cell-verified server benchmarks against AG Grid Enterprise SSRM (`200k`, `1M`, and `10M` rows — `63 / 63` scenarios faster than AG Grid, `192,978 / 192,978` cells verified identical), see [`docs/BENCHMARK.md`](BENCHMARK.md) and [`docs/gates/M6.md`](gates/M6.md).**
>
> | Tier (`v0.1.0`, `scripts/benchmark_core_vs_aggrid.py`, `--runs 5`) | Wins vs AG Grid | `Product ÷ AG Grid` Range | Speedup Range |
> | :--- | :---: | :---: | :---: |
> | **200k rows** (`hierarchy` + `wide`) | **21 / 21** | `0.26×` – `0.98×` | `1.02×` – `3.8×` |
> | **1M rows** (`hierarchy` + `wide`) | **21 / 21** | `0.16×` – `0.94×` | `1.06×` – `6.3×` |
> | **10M rows** (`hierarchy` + `wide`) | **21 / 21** | `0.03×` – `0.98×` | `1.02×` – `29.4×` |

---

## Historical Pre-M6 Diagnostic Archive (2026-11-13)

> **Historical Scope Note**
> The sections below preserve the original pre-M6 profiling study across `1M`, `10M`, and `100M` server workloads, Python `cProfile` / phase timings, DuckDB SQL query-shape ablations, and Playwright/CDP browser E2E telemetry (`1M`, Run 14) that informed the M6 optimization plan ([`docs/architecture/M6_PERFORMANCE_PLAN.md`](architecture/M6_PERFORMANCE_PLAN.md)).

### 1. Pre-M6 Executive Summary

Before M6 (`v0.0.97`–`v0.1.0`), `serverside-pivot` overtook AG Grid on large server workloads (10M–100M rows) where DuckDB query execution dominated, lost at 1M on the server due to fixed Python/planning/caching overhead, and lagged 1.4×–28.8× in browser E2E latency due to frontend React rendering, debounced viewport/column state synchronization, and network round-trips on horizontal scrolling.

| Dimension (Pre-M6 Baseline) | 1M (Server) | 10M (Server) | 100M (Server) | 1M Browser (Run 14 E2E) |
| :--- | :--- | :--- | :--- | :--- |
| **Non-cache-hit wins** | **2 / 11** (`1.67s` vs `0.71s`) | **8 / 11** (`2.15s` vs `2.84s`; `9/14` total) | **11 / 11** (`30.89s` vs `63.27s`) | **0 / 8** reported scenarios faster |
| **Memory footprint (RSS)** | `179.8 MB` | — | `191.9 MB` | `396.1 MB` server / `556.5 MB` browser peak (cold hierarchy) |
| **Primary bottleneck** | Fixed Python overhead (`~70–150 ms` warm, `~960–2000 ms` cold) | Remaining dual/multi-scan SQL + serialization/planning overhead | Multi-scan DuckDB SQL & large expanded cache materialization (`cacheStoreMs`) | React cell wrapper overhead, 67-dep `useColumnDefs` rebuilds, `96 ms` horizontal fetch + JSON round-trips |

#### Key Strategic Takeaways (Pre-M6)

1. **Why 100M won (`11/11`, ~2.05× faster) while 1M lost (`2/11`) before M6**: At `100M` rows, DuckDB query execution time (`~0.7s–4.4s` product vs `~0.8s–9.3s` AG Grid) dwarfed Python orchestration cost (`~70–150 ms`). At `1M` rows, DuckDB took `<100 ms`, so `85–140 ms` of legacy Python planning, multi-compile cache hashing, envelope validation, and extra count/total queries decided the race.
2. **Naive Single-Scan Wide `GROUPING SETS` is a trap — Narrow Long-Form Aggregation wins cleanly**: Replacing multi-scan queries with wide `FILTER (WHERE period = ...)` `GROUPING SETS` regressed `1M` SQL time (`214.87 ms` vs `122.24 ms` AG Grid) due to wide hash payloads across all 5,000 groups. Conversely, narrow long-form `GROUPING SETS` (`76.19 ms` at 1M; `492.63 ms` at 10M) and two-stage additive rollups (`73.02 ms` at 1M; `348.58 ms` at 10M) beat AG Grid cleanly — the foundation of the M6 level-table executor now shipped in `v0.1.0`.
3. **Browser E2E performance requires zero-network horizontal pan & slim React cells**: In Run 14 (`1M`), horizontal scrolling took `1262.3 ms` vs `43.8 ms` (`28.82×` slower) due to debounced column metrics (`96 ms`), extra network round-trips (`26,357` bytes vs `0` bytes), and JS re-commit cost; cached vertical scrolling (`205.2 ms` vs `65.2 ms`) rendered `10,509` DOM nodes vs AG Grid's leaner viewport.

---

### 2. Pre-M6 Measured Baselines & Ablations

#### 2.1 Pre-M6 Server Paired Benchmarks (`1M` vs `10M` vs `100M`, archived)

*(Superseded for `200k` / `1M` / `10M` by the current `v0.1.0` results in [`docs/BENCHMARK.md`](BENCHMARK.md).)*

| Case (Pre-M6) | 1M (`Product vs AG`, ms) | 10M (`Product vs AG`, ms) | 100M (`Product vs AG`, ms) |
| :--- | :---: | :---: | :---: |
| `hierarchy / initial / cold` | `962.9` vs `61.1` | `369.7` vs `321.3` | **`5692.0` vs `6046.2`** |
| `hierarchy / initial / warm` *(cache hit)* | `34.8` vs `0.0` | `45.4` vs `0.0` | `92.1` vs `0.0` |
| `hierarchy / expand-collapse / warm` | `50.7` vs `31.3` | **`130.2` vs `158.0`** | **`1956.8` vs `4442.0`** |
| `hierarchy / filter / warm` | `51.2` vs `30.7` | **`100.9` vs `105.3`** | **`1393.8` vs `3648.1`** |
| `hierarchy / sort / warm` | `69.2` vs `66.4` | **`377.9` vs `398.7`** | **`4176.8` vs `7892.4`** |
| `hierarchy / vertical-uncached / warm` | `62.5` vs `54.0` | `395.7` vs `355.2` | **`3820.7` vs `6360.4`** |
| `hierarchy / vertical-cached / warm` *(cache hit)* | `64.2` vs `0.0` | `361.4` vs `0.0` | `4638.8` vs `0.0` |
| `hierarchy / combination / warm` | `59.7` vs `39.4` | **`122.7` vs `143.3`** | **`1531.2` vs `4554.1`** |
| `wide / initial / cold` | **`107.6` vs `149.5`** | **`209.8` vs `420.9`** | **`4433.8` vs `8848.2`** |
| `wide / initial / warm` *(cache hit at 1M/100M)* | `53.1` vs `0.0` | **`174.7` vs `430.7`** | `43.4` vs `0.0` |
| `wide / filter / warm` | `99.3` vs `64.8` | **`115.3` vs `204.9`** | **`1737.1` vs `5629.7`** |
| `wide / sort / warm` | **`76.1` vs `127.8`** | **`169.7` vs `477.5`** | **`3816.8` vs `9283.3`** |
| `wide / horizontal / warm` | `67.9` vs `24.4` | `73.3` vs `41.5` | **`721.6` vs `769.8`** |
| `wide / combination / warm` | `63.7` vs `56.1` | **`89.4` vs `214.5`** | **`1612.1` vs `5798.3`** |
| **Non-cache-hit Wins & Totals** | **2/11** (`1.67s` vs `0.71s`, RSS `179.8 MB`) | **8/11** (`2.15s` vs `2.84s`; `9/14` total) | **11/11** (`30.89s` vs `63.27s`, RSS `191.9 MB`) |

---

#### 2.2 Pre-M6 SQL Strategy Ablation (`1M` & `10M` DuckDB)

| SQL Strategy | 1M (`min` of 3, ms) | 10M (`min` of 3, ms) | Behavior & Engine Notes |
| :--- | :--- | :--- | :--- |
| **Naive Single-Scan Wide `GROUPING SETS`** (8 `FILTER` aggregates) | `214.87 ms` (`rows=101`) | — | Wide hash-table aggregate states across all 5,000 groups inflate hash payload; slower than AG Grid. |
| **`AG Grid (multi-scan)`** *(Baseline)* | **`98.85 ms`** | **`611.12 ms`** | Runs separate viewport query + count query + grand-total query. |
| **`1-Pass Narrow GROUPING`** *(Long format)* | **`76.19 ms`** | **`492.63 ms`** | Narrow long `GROUPING SETS` avoids wide `FILTER` accumulators; exact for non-additive measures. `-23%` at 1M, `-19%` at 10M. |
| **`2-Pass Window + IN Pivot`** *(Two-stage additive)* | **`73.02 ms`** | **`348.58 ms`** | Narrow root aggregation + targeted pivot over visible keys; `-26%` at 1M, `-43%` at 10M. |

---

#### 2.3 Browser E2E Paired Metrics (`1M`, Run 14 — Pre-`PivotRuntimeService` Port)

| Scenario (1M Browser) | `Product` vs `AG Grid` (ms) | Slowdown | Bytes Transferred | CDP DOM / Layout / Script / Memory Telemetry |
| :--- | :---: | :---: | :---: | :--- |
| `hierarchy / initial / cold` | `1180.9` vs `688.5` | `1.72×` | `79,956` vs `50,388` | `serverPeakRss`: `396.1 MB` vs `386.7 MB`; `browserPeakRss`: `556.5 MB` vs `526.6 MB` |
| `hierarchy / initial / warm` | `418.4` vs — | — | `79,955` | — |
| `hierarchy / expand-collapse / warm` | `2112.7` vs `1037.2` | `2.04×` | — | Product `Layout`: `17 -> 41`, `Script`: `0.56s -> 2.00s` vs AG `Script`: `0.15s -> 0.81s` |
| `hierarchy / vertical-cached / warm` | `205.2` vs `65.2` | `3.15×` | — | Product `Nodes`: `5828 -> 10509`, `LO`: `13408` vs AG `LO`: `5818` |
| `wide / initial / warm` | `490.2` vs `347.9` | `1.41×` | `31,249` vs `129,403` | Product sends fewer bytes on wide initial load |
| `wide / horizontal / warm` | `1262.3` vs `43.8` | `28.82×` | `26,357` vs `0` | Product `Script`: `+1.14s`, `Heap`: `17.2 -> 41.9 MB` vs AG `Script`: `+0.04s` |
| `wide / filter / warm` | `1260.4` vs `429.1` | `2.94×` | `8,372` vs `33,001` | Dominated by pre-M6 server + client execution |
| `wide / combination / warm` | `2674.8` vs `904.8` | `2.96×` | — | Compounds filter/sort/layout recomputation |

---

### 3. Resolution Status in `v0.1.0`

| Area from Original Roadmap | Status in `v0.1.0` | Where Implemented |
| :--- | :--- | :--- |
| Pre-plan response caching & warm-hit overhead (`~85 ms` → `~1 ms`) | **Shipped** | `pivot_engine/core/exec.py`, `pivot_engine/tanstack_adapter.py`, `pivot_engine/runtime/` |
| Native DuckDB long-form level tables & two-stage additive rollups | **Shipped** | `pivot_engine/core/physical/level_tables.py`, `long_form.py`, `native_view.py`, `parameters.py` |
| Single-parent depth-2 filters, CTAS filtered blocks & Top-N view reads | **Shipped** | `pivot_engine/core/physical/level_tables.py`, `native_view.py` |
| Arrow-native edge widening & reduced response dict copies | **Shipped** | `pivot_engine/core/frame.py`, `pivot_engine/tanstack_adapter.py` |
| Server parity vs AG Grid at `200k`, `1M`, `10M` (`63 / 63` wins) | **Verified** | [`docs/BENCHMARK.md`](BENCHMARK.md), [`docs/gates/M6.md`](gates/M6.md) |
| Browser E2E paired benchmark refresh on `PivotRuntimeService` | **Tracked separately** | See [`docs/architecture/M6_PERFORMANCE_PLAN.md`](architecture/M6_PERFORMANCE_PLAN.md) |
