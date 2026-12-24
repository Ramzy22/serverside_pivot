<div align="center">

<h1><a href="https://serversidepivot.github.io/"><picture>
  <source media="(max-width: 600px)" srcset="docs/assets/readme/banner-narrow.svg">
  <img src="docs/assets/banner.svg" width="100%" alt="ServerSide Pivot: millions of rows, real-time analytics, one open-source engine. 63 of 63 benchmark scenarios won against an AG Grid SSRM datasource, up to 29.4× faster at 10M rows, 192,978 result cells checked with no mismatch, 207 browser test cases.">
</picture></a></h1>

### Turnkey Server-Side Pivot Table & Analytical Engine for Python, Dash, Streamlit, React & AG Grid SSRM

**Connect any SQL database or cloud warehouse • Handle high-concurrency multi-user workloads • [Up to 29.4× faster than AG Grid SSRM](#faster-than-ag-grid-ssrm) • Real-time live updates (SSE / WebSockets / CDC) • 23 chart types, sparklines, formulas & exports**

<a href="https://serversidepivot.github.io/"><img src="docs/assets/readme/button-website.svg" height="40" alt="Website"></a>
<a href="https://serverside-pivot.streamlit.app"><img src="docs/assets/readme/button-demo.svg" height="40" alt="Live demo"></a>
<a href="#quickstart"><img src="docs/assets/readme/button-quickstart.svg" height="40" alt="Quickstart"></a>

[**AG Grid adapter**](#drop-in-ag-grid-enterprise-ssrm-adapter) •
[**Databases**](#connect-to-any-database) •
[**Benchmark**](#faster-than-ag-grid-ssrm) •
[**Operations guide**](docs/OPERATIONS.md) •
[**Public API**](docs/PUBLIC_API.md)

**[serversidepivot.github.io](https://serversidepivot.github.io/)**: interactive benchmark, connection code for each database and quickstarts for every host

[![Website: serversidepivot.github.io](https://img.shields.io/badge/Website-serversidepivot.github.io-e4002b?style=flat-square&logo=googlechrome&logoColor=white&labelColor=161617)](https://serversidepivot.github.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-3d3d3d?style=flat-square&labelColor=161617)](LICENSE)
[![Python Version](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12-3d3d3d?style=flat-square&labelColor=161617)](https://www.python.org/)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.8-3d3d3d?style=flat-square&labelColor=161617)](https://www.typescriptlang.org/)
[![DuckDB](https://img.shields.io/badge/Engine-DuckDB%20%7C%20PyArrow-3d3d3d?style=flat-square&labelColor=161617)](https://duckdb.org/)
[![Ibis Project](https://img.shields.io/badge/Federation-Ibis-3d3d3d?style=flat-square&labelColor=161617)](https://ibis-project.org/)
[![Speed vs AG Grid SSRM](https://img.shields.io/badge/vs%20AG%20Grid%20SSRM-63%2F63%20Wins%20%28Up%20to%2029.4%C3%97%20Faster%29-e4002b?style=flat-square&labelColor=161617)](docs/BENCHMARK.md)
[![Real-Time](https://img.shields.io/badge/Real--Time-SSE%20%7C%20WebSocket%20%7C%20CDC-3d3d3d?style=flat-square&labelColor=161617)](#real-time-live-updates-and-cdc)
[![Multi-User](https://img.shields.io/badge/Multi--User-Pooled%20%2B%20Redis%20%2B%20RLS-3d3d3d?style=flat-square&labelColor=161617)](#built-for-many-users)
[![AG Grid Parity](https://img.shields.io/badge/Certified%20Parity-AG%20Grid%2036.2%20SSRM-3d3d3d?style=flat-square&labelColor=161617)](docs/flagship-functionality-certification.md)
[![Tested Cases](https://img.shields.io/badge/Browser%20Cases-207%20%2F%20207%20Mapped-3d3d3d?style=flat-square&labelColor=161617)](tests/flagship_requirements.json)

</div>

<table>
<tr><td width="50%" valign="top"><img src="docs/assets/readme/icon-database.svg" width="32" height="32" alt=""><br><b>Connect any database</b><br>DuckDB, Snowflake, BigQuery, Oracle, PostgreSQL, ClickHouse, Databricks, Trino, MotherDuck, MySQL and SQL Server. Also loads Parquet, CSV, SQLite, pandas, Polars and PyArrow data.</td>
<td width="50%" valign="top"><img src="docs/assets/readme/icon-users.svg" width="32" height="32" alt=""><br><b>Built for many users</b><br>Pooled DuckDB and Oracle connections, memory and query limits per tenant (<code>ResourceGovernor</code>), multiple workers through Redis, and Row-Level Security (RLS).</td></tr>
<tr><td width="50%" valign="top"><img src="docs/assets/readme/icon-speed.svg" width="32" height="32" alt=""><br><b>Faster than AG Grid SSRM</b><br>Wins 63 of 63 server benchmark scenarios at 200k, 1M and 10M rows. All 192,978 compared cells are identical.</td>
<td width="50%" valign="top"><img src="docs/assets/readme/icon-adapter.svg" width="32" height="32" alt=""><br><b>Drop-in AG Grid SSRM adapter</b><br>Keep your AG Grid Enterprise 36.2 frontend. <code>register_ssrm_api</code> gives it a complete backend for grouping, pivoting, sorting, filtering and paging.</td></tr>
<tr><td width="50%" valign="top"><img src="docs/assets/readme/icon-live.svg" width="32" height="32" alt=""><br><b>Real-time live updates</b><br>Snapshot-to-live handoff with no missed changes (<code>SubscriptionBroker</code>), SSE, WebSockets, push or poll CDC, plus Pause Live and Freeze Snapshot.</td>
<td width="50%" valign="top"><img src="docs/assets/readme/icon-charts.svg" width="32" height="32" alt=""><br><b>Complete BI suite</b><br>Pivot, tree, table and report views, 2D virtualization, 23 chart types, sparklines, Excel-like formulas, a DuckDB-WASM browser mode, 11 themes, and cancellable CSV/XLSX exports.</td></tr>
</table>

## See it in action

**Stream live changes into an open pivot and see what drives them** (50,000 positions, compared with an end-of-day baseline, [demo_trader.py](examples/demo_trader.py))

![Live profit and loss updates flowing into a trading pivot, with the Fields panel on the left and a live PnL Explain panel for Equities on the right](docs/assets/demo_live_updates.gif)

<details>
<summary><b>Expand and collapse a hierarchy, with data bars</b></summary>

(Bloomberg Black theme, [demo_trader.py](examples/demo_trader.py))

![Expanding and collapsing a hierarchy with column data bars](docs/assets/demo_expand_collapse.gif)

</details>

<details>
<summary><b>Build a chart and dock it next to the pivot</b></summary>

(dark theme, [demo_saas.py](examples/demo_saas.py))

![Creating a chart from the toolbar and docking it](docs/assets/demo_graph_creation.gif)

</details>

<details>
<summary><b>Put sparklines in cells and open the detail graph</b></summary>

(light theme, [demo_hr.py](examples/demo_hr.py))

![Inline cell charts and the sparkline detail graph](docs/assets/demo_inline_cell_chart.gif)

</details>

## Choose your integration path

| You want | Use | Start here |
| :--- | :--- | :--- |
| A ready-made pivot in Dash, Streamlit or React | `DashTanstackPivot`, `st_serverside_pivot` or `PivotWorkspace` | [Quickstart](#quickstart) |
| A backend for the AG Grid Enterprise grid you already have | `register_ssrm_api` | [SSRM adapter](#drop-in-ag-grid-enterprise-ssrm-adapter) |
| Pivots on small datasets without server queries | `configure_pivot_execution` | [Browser mode](#hybrid-client-mode-duckdb-wasm) |
| A pivot that updates as data changes | `push_stream_changes`, `PivotCDCManager` | [Live updates](#real-time-live-updates-and-cdc) |

With a Dash layout in place, three lines of Python connect it to a database:

```python
from pivot_engine import create_tanstack_adapter, register_pivot_app
adapter = create_tanstack_adapter("duckdb://analytics.db")  # or snowflake://, oracle:// ...
register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="pivot", dev_unauthenticated=True)
```

`dev_unauthenticated=True` is for local development. Without it, reads are denied until you supply a [dataset policy](#built-for-many-users).

## Quickstart

> **The package names differ:** PyPI uses a hyphen (`serverside-pivot`) and npm uses an underscore (`serverside_pivot`).

| Host | Install | Import |
| :--- | :--- | :--- |
| **Dash** | `pip install "serverside-pivot[dash]"` | `from serverside_pivot import DashTanstackPivot` |
| **Streamlit** | `pip install "serverside-pivot[streamlit]"` | `from streamlit_serverside_pivot import st_serverside_pivot` |
| **React** | `npm install serverside_pivot` | `import { PivotWorkspace } from 'serverside_pivot/react'` |
| **HTTP API for React and AG Grid** | `pip install "serverside-pivot[api]"` | `from pivot_engine import register_runtime_http_transport` |
| **Engine only** | `pip install serverside-pivot` | `from pivot_engine import create_tanstack_adapter` |

Add the `redis` extra when you run more than one worker.

<details open>
<summary><b>Dash</b></summary>

```python
import pandas as pd
from dash import Dash, html
from pivot_engine import create_tanstack_adapter, register_pivot_app
from serverside_pivot import DashTanstackPivot

adapter = create_tanstack_adapter(":memory:")
adapter.load_data(pd.DataFrame({
    "region": ["Americas", "Americas", "Europe", "Europe"], "country": ["USA", "Canada", "Germany", "France"],
    "year": ["2024", "2025", "2024", "2025"], "revenue": [150000, 90000, 130000, 110000],
}), "sales")

app = Dash(__name__)
app.layout = html.Div(DashTanstackPivot(
    id="pivot", table="sales", serverSide=True,
    rowFields=["region", "country"], colFields=["year"],
    valConfigs=[{"field": "revenue", "agg": "sum", "format": "currency", "label": "Revenue"}],
    style={"height": "700px"},
))

# Local development only: use runtime_dataset_authorizer in production
register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="pivot", dev_unauthenticated=True)

if __name__ == "__main__":
    app.run(debug=True)
```

</details>

<details>
<summary><b>React</b></summary>

```tsx
import { HttpPivotTransport, LatestViewportScheduler, PivotWorkspace } from 'serverside_pivot/react';

const transport = new LatestViewportScheduler(
  new HttpPivotTransport({ endpoint: 'http://localhost:8765/v1/runtime' })
);

export const Sales = () => (
  <div style={{ height: '700px' }}>
    <PivotWorkspace
      table="sales" serverSide transport={transport} defaultTheme="bloomberg"
      rowFields={['region', 'country']} colFields={['year']}
      valConfigs={[{ field: 'revenue', agg: 'sum', label: 'Revenue' }]}
    />
  </div>
);
```

The endpoint is a FastAPI app with `register_runtime_http_transport`. [flagship_runtime_server.py](examples/flagship_runtime_server.py) is a complete example.

</details>

<details>
<summary><b>Streamlit</b> (scrolling and expanding do not rerun your script)</summary>

Create two files. `app.py` adds the pivot's API to the Streamlit server, so there is no second server to run:

```python
# app.py (start it with: streamlit run app.py)
import streamlit as st
from streamlit_serverside_pivot import pivot_routes

app = st.App("dashboard.py", routes=pivot_routes())
```

```python
# dashboard.py
import pandas as pd
import streamlit as st
from pivot_engine import create_tanstack_adapter
from streamlit_serverside_pivot import st_serverside_pivot

st.set_page_config(layout="wide")

@st.cache_resource
def get_adapter():
    adapter = create_tanstack_adapter(":memory:")
    adapter.load_data(pd.DataFrame({
        "region": ["Americas", "Americas", "Europe", "Europe"], "country": ["USA", "Canada", "Germany", "France"],
        "year": ["2024", "2025", "2024", "2025"], "revenue": [150000, 90000, 130000, 110000],
    }), "sales")
    return adapter

st_serverside_pivot(
    adapter=get_adapter(), table="sales",
    row_fields=["region", "country"], col_fields=["year"],
    val_configs=[{"field": "revenue", "agg": "sum", "label": "Revenue"}],
    key="sales-pivot",
)
```

- **Version:** needs Streamlit 1.57 or later. Streamlit marks `st.App` as experimental.
- **Access:** each browser session can read and export only the tables its script rendered, while it is connected. Everyone who can open the page sees the whole table. To show users different rows, give them different tables or databases.
- **Separate databases:** `":memory:"` adapters all share one database, so name them apart, for example `":memory:team_a"`.
- **Revocation:** replacing a pivot's table or adapter revokes the old access at once. Removing a pivot revokes it about 5 to 10 seconds after the run completes. A run that ends in an error or `st.stop()` does not count as completed, so call `st.session_state.clear()` when logging a user out.
- **Session state:** with `runner.enforceSerializableSessionState = true`, the pivot exposes a plain dictionary. Use `on_view_state_change` to receive updates.
- **Existing API:** if you already run the HTTP API, use `pivot_workspace(table=..., runtime_endpoint="https://...")`.

</details>

### Demos

Try the [hosted Streamlit demo](https://serverside-pivot.streamlit.app), or clone the repository and run one locally:

| Command | Shows | Port |
| :--- | :--- | :---: |
| `python examples/demo_trader.py` | Trading risk with live ticks and a baseline comparison | 8051 |
| `python examples/demo_showcase_hub.py` | Trading, HR and SaaS dashboards in one tabbed app | 8054 |
| `python examples/demo_cloud_warehouse.py` | Warehouse pushdown and dialect inspector | 8055 |
| `python examples/demo_clientside_version.py` | Browser mode against server mode | 8056 |

Smaller Dash examples to copy from: [basic](examples/example_dash_basic.py), [hierarchical](examples/example_dash_hierarchical.py) and [several pivots in one app](examples/example_dash_sql_multi_instance.py). Set `PIVOT_DEV_UNAUTHENTICATED=1` to run these three locally. To run the same workspace in Dash, React and Streamlit, see the [flagship demos](examples/FLAGSHIP_DEMOS.md).

## Faster than AG Grid SSRM

AG Grid's Server-Side Row Model defines a protocol, and you write the backend. The benchmark compares this engine with an SSRM datasource running on the same DuckDB data, and checks every result cell by cell.

| Rows | Scenarios won | Speedup range |
| ---: | :---: | :---: |
| 200k | **21 / 21** | 1.02× to 3.8× |
| 1M | **21 / 21** | 1.06× to 6.3× |
| 10M | **21 / 21** | 1.02× to 29.4× |

<p><picture>
  <source media="(max-width: 600px)" srcset="docs/assets/readme/benchmark-narrow.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/benchmark-dark.svg">
  <img alt="At 10M rows, median server time: first collapsed view 366.6 ms with AG Grid SSRM vs 359.8 ms (1.02×); expand a new region 139.0 vs 59.4 ms (2.3×); filter to one region 102.0 vs 24.4 ms (4.2×); scroll down 280.7 vs 21.7 ms (13.0×); scroll across 256 periods 402.2 vs 21.7 ms (18.6×); sort 256 periods by one pivot cell 502.6 vs 17.1 ms (29.4×)" src="docs/assets/benchmark-light.svg" width="100%">
</picture></p>

**Why it is faster:** SSRM asks for each open group separately, so N open groups mean N queries. This engine loads all open groups at the same depth together, which takes $O(D)$ queries for a hierarchy of depth $D$. It then reuses those aggregates when you scroll, sort or reopen a group.

**How it was measured:** medians of 5 runs on v0.1.0, server time only, with response caches cleared. Aggregates built by the first view are kept, as in normal use. A scenario that starts with nothing built can be slower than AG Grid. [The benchmark report](docs/BENCHMARK.md) has every timing, the cold-start figures and the commands to rerun it. The [correctness report](docs/semantics/CORRECTNESS_REPORT.md) covers the release checks on totals, precision and exports.

| | AG Grid Enterprise SSRM alone | With `serverside-pivot` |
| :--- | :--- | :--- |
| **Query backend** | You write it | Included |
| **Database connections** | You write them | DuckDB, Oracle and any Ibis backend |
| **License** | Commercial | MIT (the AG Grid license still applies if you keep its frontend) |

## Drop-in AG Grid Enterprise SSRM adapter

Keep your AG Grid Enterprise 36.2 frontend and register its backend on a FastAPI app (`pip install "serverside-pivot[api]"`):

```python
from pivot_engine import PivotRuntimeService
from pivot_engine import SsrmOptions, register_ssrm_api

service = PivotRuntimeService(adapter_getter=lambda: adapter)

register_ssrm_api(
    app,
    lambda: service,
    current_user_dependency=current_user,  # your FastAPI auth dependency; its user needs id, role and attributes
    dataset_authorizer=authorizer,         # see "Built for many users"
    options=SsrmOptions(record_keys={"sales": ("order_id",)}),
)
```

Then point the grid at it:

```js
const gridOptions = {
  rowModelType: 'serverSide',
  getRowId: p => p.data.__ssrmId,
  columnDefs: [
    { field: 'region', rowGroup: true, hide: true,
      valueFormatter: p => (p.data?.__ssrmLabels ? p.data.__ssrmLabels.region ?? '(Blank)' : p.value) },
    { field: 'amount', aggFunc: 'sum' },
  ],
  serverSideDatasource: {
    getRows: params => fetch('/v1/ssrm/sales/rows', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(params.request),
    })
      .then(r => (r.ok ? r.json() : Promise.reject(r)))
      .then(params.success, params.fail),
  },
}
```

The [SSRM guide](docs/architecture/AG_GRID_SSRM.md) covers Set Filters, pivot mode, custom column IDs and paging.

## Connect to any database

Aggregation, filtering and sorting run inside your database through [Ibis](https://ibis-project.org/). Only the visible rows and columns travel to the browser.

<p><picture>
  <source media="(max-width: 600px)" srcset="docs/assets/readme/connect-narrow.svg">
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/connect-dark.svg">
  <img alt="DuckDB, MotherDuck, Snowflake, BigQuery, PostgreSQL, Oracle, ClickHouse, Databricks, Trino, MySQL, SQL Server, Athena, SQLite, Parquet, CSV, pandas, Polars and Arrow feed the serverside-pivot query engine and runtime, which serve Dash, Streamlit, React, AG Grid Enterprise and any HTTP client" src="docs/assets/connect-light.svg" width="100%">
</picture></p>

| Database | Connection URI | Concurrent reads |
| :--- | :--- | :--- |
| **DuckDB, MotherDuck** | `duckdb://file.db`, `duckdb:///absolute/path.db`, `:memory:`, `md:database` | Pooled cursors. Writes and DDL take turns. |
| **Oracle** | `oracle://user:pass@host:1521/service` | Managed session pool |
| **Snowflake** | `snowflake://user:pass@account/db/schema` | Ibis driver |
| **BigQuery** | `bigquery://project/dataset` | Ibis driver |
| **PostgreSQL** | `postgresql://user:pass@host:5432/db` | Ibis driver |
| **ClickHouse** | `clickhouse://user:pass@host:8123/db` | Ibis driver |
| **Databricks** | `databricks://host`, with `DATABRICKS_HTTP_PATH` and `DATABRICKS_TOKEN` set | Ibis driver |
| **Trino** | `trino://user@host:8080/catalog/schema` | Ibis driver |
| **MySQL, SQL Server, Athena and others** | `mysql://...`, `mssql://...`, or any URI that `ibis.connect` accepts | Ibis driver |

Install the driver for your database with its Ibis extra, for example `pip install "ibis-framework[snowflake]"`.

`load_data` accepts DataFrames, Arrow tables and lazy Ibis tables. A lazy table is registered without copying its rows:

```python
import ibis
import pandas as pd

# Files and DataFrames are copied into DuckDB
local = create_tanstack_adapter(":memory:")
local.load_data(pd.read_parquet("sales.parquet"), "sales")  # or pandas.read_csv, Polars, PyArrow

# Warehouse tables stay in the warehouse
con = ibis.snowflake.connect(user="...", password="...", account="...", database="FINOPS/PUBLIC", warehouse="COMPUTE_WH")
warehouse = create_tanstack_adapter()
warehouse.load_data(con.table("CLOUD_COSTS"), "cloud_costs")
```

Copy SQLite tables into DuckDB with `load_data({"connection_string": "sqlite://app.sqlite", "table": "sales", "materialize": True}, "sales")`. On Oracle you can also register a parameterized query, and each request binds its own values:

```python
oracle = create_tanstack_adapter("oracle://user:pass@host:1521/service")
oracle.controller.register_sql_dataset(
    "positions",
    "SELECT desk, cob_date, pnl FROM position_history WHERE cob_date = :cob_date",
    schema={"desk": "string", "cob_date": "date", "pnl": "decimal(20, 4)"},
    parameters={"cob_date": {"type": "date", "default": "2026-12-01"}},
)
```

The operations guide covers [warehouse settings](docs/OPERATIONS.md#cloud-warehouses) and [Oracle tuning](docs/OPERATIONS.md#oracle-pivot-configuration).

## Built for many users

- **Pooled reads.** `PIVOT_MAX_CONCURRENT_QUERIES` (default 10) sets how many queries a worker runs at once. The DuckDB cursor pool and the Oracle session pool grow with it.
- **Fair sharing.** `ResourceGovernor` gives each tenant its own budget in every worker. The defaults are 256 MiB, 4 queries and 1 export.
- **More workers.** Set `PIVOT_DISTRIBUTED_RUNTIME=1` and a Redis URL to share responses, request ordering and cache invalidation.
- **Cancelled work stops.** When a newer view replaces a request, the running DuckDB or Oracle statement is interrupted.
- **Row-Level Security.** The server adds each user's row filter to queries, exports and live updates. The browser cannot change it.

```python
from pivot_engine import RuntimeDatasetAuthorizer

authorizer = RuntimeDatasetAuthorizer({
    "sales": {
        "roles": {"analyst"},
        "operations": {"read", "export"},
        # A user with attributes={"regions": ["EMEA"]} only sees rows where region is EMEA
        "rowSecurity": {"mode": "claims", "claims": {"regions": "region"}},
    },
})
```

Pass it as `dataset_authorizer` to the HTTP and SSRM routes, or as `runtime_dataset_authorizer` together with `runtime_principal_getter` to `register_pivot_app`.

To measure throughput on your own hardware, run [`concurrent_reads.py`](scripts/performance/concurrent_reads.py). Before a public launch, follow the [memory and tenant limits](docs/OPERATIONS.md#worker-memory-envelope), [Redis setup](docs/operations/distributed-runtime.md) and [security runbook](docs/operations/production-security-runbook.md).

## Real-time live updates and CDC

Turn on streaming in the component, then push row changes from your feed. Open pivots receive only the cells that changed:

```python
DashTanstackPivot(
    id="pivot", table="orders", serverSide=True,
    rowFields=["region"], valConfigs=[{"field": "amount", "agg": "sum"}],
    streamingConfig={"enabled": True, "transport": "dash", "cadenceMs": 250},
)

# Call this from your Kafka consumer, database trigger or CDC job
adapter.push_stream_changes("orders", [{"order_id": 1, "amount": 99.0}], mode="update", key_fields=["order_id"])
```

| Piece | What it does |
| :--- | :--- |
| **SSE** `/v1/runtime/stream` | Streams a snapshot, then patches, to React and other HTTP clients. Dash uses its own endpoint. |
| **WebSocket** `/ws/pivot/{connection_id}` | Sends row change events from the packaged API (`create_realtime_api`). |
| **`SubscriptionBroker`** | Moves each client from snapshot to live through six states, so no change is lost or applied twice. |
| **`PivotCDCManager`** | Takes pushed change events, or polls tables for changes. See [exact CDC](docs/operations/exact-cdc.md). |
| **Pause Live, Freeze Snapshot** | Pause holds the screen still while changes queue. Freeze pins a copy of the data so you can keep exploring it. |
| **`BaselineComparisonService`** | Compares live values with a saved baseline (`adapter.capture_baseline`) and shows the change and its main drivers. |

Cell-level patches need a DuckDB table that the adapter owns. Run `python examples/demo_trader.py` to see live ticks against an end-of-day baseline.

## Hybrid client mode (DuckDB-WASM)

Small datasets can run entirely in the browser. `execution_mode="auto"` picks the engine:

```python
from pivot_engine import configure_pivot_execution

execution = configure_pivot_execution(data=df, execution_mode="auto")
DashTanstackPivot(
    id="pivot", rowFields=["region", "country"], valConfigs=[{"field": "revenue", "agg": "sum"}],
    **{key: execution[key] for key in ("data", "table", "serverSide", "performanceConfig")},
)
```

- Data passed on its own runs in the browser. If you also pass `table` or `adapter`, datasets over 50,000 rows run on the server.
- From 1,000 rows the browser uses DuckDB-WASM. Smaller datasets use a lighter in-memory engine.
- Hierarchies, pivot columns, totals, formulas, charts and exports work without server requests.
- Force a mode with `"client"` or `"server"`, or move the limit with `client_row_threshold`.

Run `python examples/demo_clientside_version.py` to compare both modes, or see the [React package guide](serverside_pivot/README.md) for use without Python.

## And a lot more

| Area | Included |
| :--- | :--- |
| **Views** | Pivot, parent-child tree (balanced or ragged), flat table, and report mode with custom period axes |
| **Large grids** | Row and column virtualization, prefetching, and cancellation of outdated requests |
| **Charts** | 23 types in 11 families, from bar, waterfall and Sankey to 3D. Dock or float them beside the grid. |
| **In cells** | Sparklines (line, area, column), data bars and color scales |
| **Formulas** | Calculated measures such as `[revenue] - [cost]`, plus percent of row, column, parent and grand total |
| **Sort and layout** | Multi-column, absolute and tenor sorting (`1M`, `3M`, `1Y`), row and column pinning, drag and drop fields |
| **Filter and drill** | Date, numeric and multi-select filters, and drill-through to source rows in a modal, drawer, side panel or inline |
| **Themes** | 11 built in, with `--sp-*` CSS variables for your own |
| **Saved views** | Layouts and reports persist across reloads |
| **Exports** | **CSV and XLSX** downloads with progress and cancel. The clipboard carries **TSV and HTML**. [Export limits](docs/OPERATIONS.md#export-contract-and-release-qualification) |
| **Code quality** | Strict TypeScript across the frontend, with `checkJs` on every JavaScript file, and [207 browser cases](docs/flagship-functionality-certification.md) |

## Who makes it

Built and maintained by [ServerSide Pivot Labs](https://github.com/serversidepivot). Contact: serversidepivot@gmail.com.

## License

[MIT](LICENSE). Release notes are in the [changelog](CHANGELOG.md), and security reports go through [SECURITY.md](SECURITY.md).
