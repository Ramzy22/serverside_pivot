# Streamlit pivot table with 1 million rows

Explore synthetic order revenue by region, product and quarter, then add a sales channel to the columns. The example generates data locally with DuckDB and uses the published [ServerSide Pivot 0.4.8 package](https://pypi.org/project/serverside-pivot/0.4.8/). No credentials or external dataset are required.

## Benchmark a 10-million-row server-side pivot

After installing the requirements below, use the same Python environment to run

```bash
python benchmark.py --rows 10000000 --runs 5
```

Each child process generates synthetic orders and loads a fresh in-memory adapter. The report separates these two setup times from the duration of `PivotRuntimeService.process`. The first view groups by region and product with quarters across the top. The next view splits each quarter into Direct and Partner. Both views include subtotals and a grand total.

The script prints five JSON records. In each timing array the first entry measures the structural request. The next five entries request the same viewport and can reuse cached work. The summary gives the median of five first requests and the median of 25 repeats for each layout. The second layout reuses the loaded adapter. After timing, each response must match a separate DuckDB SQL ROLLUP over the original orders, including all 85 and 153 numeric cells respectively.

This is a single-user runtime measurement. It excludes HTTP, the browser, data preparation and reference SQL. The in-memory source needs more RAM at larger sizes. Use `--rows 1000000` for a smaller trial. The interactive examples still use one million rows by default.

### Results on 10 million synthetic orders

The [five recorded runs](benchmark-10m.json) used a Windows laptop with an Intel Core i7-11800H, 16 GB of RAM, Python 3.12.6, DuckDB 1.5.6 and ServerSide Pivot 0.4.8. The median setup times were 3.82 seconds to generate the orders and 0.57 seconds to load the adapter.

| Layout | First request, median of 5 | Same viewport, median of 25 | Numeric values verified per response |
| --- | ---: | ---: | ---: |
| Quarter | 338.3 ms | 1.5 ms | 85 |
| Quarter and channel | 449.7 ms | 1.4 ms | 153 |

The five first requests for the initial layout ranged from 328.8 to 373.1 ms. The two layouts each returned 17 rows with totals. All 60 responses agreed with SQL, including the grand total of 5,049,929,129. These results apply to the small number of output groups in this example. Measure your own grouping cardinality, filters and concurrency before planning capacity.

## Compare with Streamlit Pivot

After the quick start, install the optional component with `python -m pip install streamlit-pivot==0.6.0` in the same environment. Keep the first app running and open a second terminal in this folder.

```bash
python -m streamlit run official.py --server.address 127.0.0.1 --server.port 8502
```

In both apps, expand a region and add Channel after Quarter. Revenue should remain $504,361,176. The Streamlit Pivot example groups the same orders into 96 rows in DuckDB. These rows support both layouts. To pivot by account, include Account in the input or query the original orders again. See the [comparison and test limits](https://serversidepivot.github.io/compare/streamlit-pivot/).

## Quick start

From this folder, create a clean Python 3.12 environment. Run in PowerShell on Windows.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt -c requirements-win-py312.lock
.\.venv\Scripts\python.exe verify.py
.\.venv\Scripts\python.exe -m streamlit run app.py --server.address 127.0.0.1
```

For macOS and Linux, install the direct dependencies in a new environment. The full reference lock is Windows-specific.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python verify.py
.venv/bin/python -m streamlit run app.py --server.address 127.0.0.1
```

Start with `app.py` so Streamlit registers the pivot routes. The [Streamlit integration guide](https://serversidepivot.github.io/streamlit/) explains the configuration. The [hosted dashboard](https://serverside-pivot.streamlit.app/?view=revenue) uses a separate dataset.

## Try three views

1. Expand a region. The initial layout shows product revenue for Q1 through Q4. The four regions have three products each.
2. Drag `channel` after `quarter` in Columns. Direct and Partner now split each quarter. Their sum must equal the original amount.
3. Remove both column fields and replace the row fields with `account`. Scroll through 5,000 accounts.

The synthetic data is generated in DuckDB and materialized as Arrow on the server. The cached adapter is shared, and every user of this example can access the same data. Use only synthetic or public data here. For a private deployment, design access controls for the data each user is permitted to see.

## Verify results

The script runs the pivot runtime with the same starting dimensions and measure as the Streamlit component. It sends a second request with Channel in Columns. A separate SQL query with ROLLUP supplies the expected rows.

| Layout | Product cells | Region subtotal cells | Bottom totals | Row totals including grand total | Values checked |
| --- | ---: | ---: | ---: | ---: | ---: |
| Quarter | 48 | 16 | 4 | 17 | 85 |
| Quarter × Channel | 96 | 32 | 8 | 17 | 153 |

Both views must reconcile to the same grand total. The account test checks every account exactly once in 25 non-overlapping windows of 200 rows. The reference environment uses Python 3.12.6, Streamlit 1.69.0 and DuckDB 1.5.6. The pinned versions are a reproducible baseline.

**Timing scope.** Start a fresh Python process for each run. Cold means the first runtime request after generating and loading the data. The second layout reuses the process. Warm is the median of five additional requests per layout. Timings exclude data generation, SQL verification, transport and browser rendering. These checks cover the numeric response before display. They do not exercise pointer gestures, browser latency or concurrent sessions.
