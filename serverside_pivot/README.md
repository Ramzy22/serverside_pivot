# ⚡ serverside_pivot

### **Turnkey Analytical Pivot Table & Virtualized Data Grid for React**
#### *Dual-Engine Architecture: Zero-Network In-Browser Analytics (DuckDB-WASM & In-Memory) + Scalable Server-Side Pushdown.*

[![npm version](https://img.shields.io/npm/v/serverside_pivot.svg?color=cb3837)](https://www.npmjs.com/package/serverside_pivot)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![TypeScript](https://img.shields.io/badge/TypeScript-5.8-blue)](https://www.typescriptlang.org/)
[![React](https://img.shields.io/badge/React-18%20%7C%2019-61dafb)](https://react.dev/)
[![DuckDB-WASM](https://img.shields.io/badge/Engine-DuckDB--WASM%20%7C%20In--Memory-yellow)](https://duckdb.org/docs/api/wasm/overview)
[![ECharts](https://img.shields.io/badge/Charts-ECharts%206%20%2B%20GL%203D-red)](https://echarts.apache.org/)

`serverside_pivot` is an enterprise-grade, low-code analytical pivot table and 2D virtualized grid for **React**. Built on **TanStack Table v8**, **DuckDB-WASM**, and **Apache ECharts 6**, it bridges the gap between lightweight client tables and heavy server-side BI tools.

---

## 🚀 Why `serverside_pivot`?

Unlike traditional grid components that either crash browser memory with large datasets or force you to spend months building custom SQL backends:

1. **Dual Execution Engine (Hybrid)**:
   - **Client-Side Mode (`DuckDB-WASM` & In-Memory)**: Run complete multi-dimensional pivots, $\mathcal{O}(D)$ level-based hierarchy expansions, multi-column sorting, Excel formulas, window functions, and ECharts visualizations **100% inside the browser with ZERO server roundtrips and zero latency**.
   - **Server-Side Pushdown Mode**: Connect seamlessly to Python backend services (`serverside-pivot`) backed by **Snowflake, BigQuery, PostgreSQL, ClickHouse, MotherDuck, or DuckDB** to query hundreds of millions of rows with bounded 50-row virtual slices.
2. **2D Virtualization (Row + Column)**: Smoothly virtualizes both vertical rows (millions of records) and horizontal pivoted columns (1,000+ columns) with a **constant < 80 MB client RAM footprint**.
3. **Turnkey BI Analytics**: Built-in 23+ chart families (ECharts 2D/3D), inline cell sparklines, heatmaps, Excel-like calculated formulas (`[revenue] - [cost]`), window functions (`percent_of_grand_total`), 11 enterprise themes, and client-side SheetJS XLSX/CSV export.

---

## 📦 Installation

```bash
npm install serverside_pivot
# or
yarn add serverside_pivot
# or
pnpm add serverside_pivot
```

### Peer Dependencies
```bash
npm install react react-dom
```

---

## ⚡ Quickstart

### 1. Zero-Backend Client-Side Pivot (DuckDB-WASM / In-Memory)

Feed your JSON records or CSV/Parquet data directly into `PivotWorkspace`. The internal `ClientPivotTransport` executes all groupings, multi-column aggregations, and expansions in browser WebAssembly:

```tsx
import React from 'react';
import { PivotWorkspace, ClientPivotTransport } from 'serverside_pivot/react';

const salesData = [
  { region: 'North America', country: 'USA', rep: 'Alice', year: '2024', revenue: 150000, cost: 95000 },
  { region: 'North America', country: 'USA', rep: 'Bob', year: '2025', revenue: 180000, cost: 110000 },
  { region: 'North America', country: 'Canada', rep: 'Charlie', year: '2024', revenue: 90000, cost: 60000 },
  { region: 'Europe', country: 'Germany', rep: 'David', year: '2024', revenue: 130000, cost: 85000 },
  { region: 'Europe', country: 'France', rep: 'Emma', year: '2025', revenue: 140000, cost: 90000 },
  // ... up to 50,000+ rows
];

// Initialize client transport (runs 100% in-browser)
const clientTransport = new ClientPivotTransport({
  tableName: 'sales',
  data: salesData,
  clientEngine: 'auto', // 'auto' (>= 1000 rows activates DuckDB-Wasm), 'duckdb-wasm', or 'memory'
});

export function App() {
  return (
    <div style={{ height: '800px', width: '100%' }}>
      <PivotWorkspace
        table="sales"
        transport={clientTransport}
        rowFields={['region', 'country', 'rep']}
        colFields={['year']}
        valConfigs={[
          { field: 'revenue', agg: 'sum', format: 'currency', label: 'Revenue ($)' },
          { field: 'cost', agg: 'sum', format: 'currency', label: 'Cost ($)' },
          {
            field: 'profit',
            label: 'Gross Profit',
            formula: '[revenue] - [cost]',
            format: 'currency',
          },
          {
            field: 'rev_pct',
            label: '% Total Revenue',
            agg: 'sum',
            windowFn: 'percent_of_grand_total',
            format: 'percent',
          },
        ]}
        showRowTotals={true}
        showColTotals={true}
        defaultTheme="flash" // 'dark' | 'light' | 'bloomberg_black' | 'flash' | 'material' | ...
      />
    </div>
  );
}
```

---

### 2. Scalable Server-Side Pushdown Mode

For datasets with millions or billions of rows, connect to any backend implementing the standard V1 runtime protocol:

```tsx
import React from 'react';
import {
  PivotWorkspace,
  HttpPivotTransport,
  LatestViewportScheduler,
} from 'serverside_pivot/react';
 
// Wraps HTTP requests with auto-cancellation (latest-viewport-wins)
const transport = new LatestViewportScheduler(
  new HttpPivotTransport({
    endpoint: '/v1/runtime',
  })
);

export function EnterpriseAnalytics() {
  return (
    <div style={{ height: '100vh', width: '100%' }}>
      <PivotWorkspace
        table="warehouse_orders"
        transport={transport}
        rowFields={['department', 'category', 'product']}
        colFields={['quarter']}
        valConfigs={[
          { field: 'sales_amount', agg: 'sum', format: 'currency' },
          { field: 'order_count', agg: 'count' },
        ]}
        showRowTotals={true}
        showColTotals={true}
        defaultTheme="dark"
      />
    </div>
  );
}
```

---

## ✨ Key Enterprise Capabilities

| Feature | Description |
| :--- | :--- |
| **Dual Execution Engine** | Seamlessly toggle between 100% in-browser WebAssembly execution (`ClientPivotTransport`) and server-side warehouse pushdown (`HttpPivotTransport`). |
| **2D Virtualization** | Constant < 80 MB browser memory whether scrolling through 10,000 rows or 1,000,000,000+ rows with 1,000+ dynamic pivoted columns. |
| **$\mathcal{O}(D)$ Level-Based Hierarchy** | Multi-level tree group expansions execute one single batched query per hierarchy depth level ($D$) rather than sequential $N$-query waterfalls. |
| **Visual Analytics & Charting** | Integrated **ECharts 6** & **ECharts-GL 3D**: 23+ chart types across 11 families (Bar, Line, Area, Pie, Radar, Scatter, Waterfall, 3D Bar/Surface) linked to live pivot state. |
| **In-Cell Sparklines & Data Bars** | High-performance inline SVG sparklines (Line, Area, Bar) and proportional cell data bars rendered directly inside grid cells with zero DOM bloat. |
| **Excel AST Formulas & Window Functions** | Excel-like calculated measures using `[Field]` syntax and built-in pivot window functions (`percent_of_row`, `percent_of_col`, `percent_of_grand_total`). |
| **4 Layout Modes** | Multidimensional Pivot (`pivot`), Parent-Child Tree (`tree`), Flat Record Grid (`table`), and Financial P&L Report Mode (`report`). |
| **Client SheetJS & Clipboard** | Instant client-side Excel XLSX and CSV streaming export with merged headers and formatting preserved. RFC-compliant HTML/TSV clipboard copy. |
| **11 Enterprise Themes** | Complete theme system: `light`, `dark`, `flash`, `material`, `balham`, `bloomberg`, `bloomberg_black`, `strata`, `crystal`, `alabaster`, `satin` with full `--sp-*` CSS variables. |

---

## React row events and grid API

Pass a `PivotApi` ref to `PivotWorkspace` and use `PivotRowNode` in row and cell callbacks.

```tsx
import { useRef } from 'react';
import { PivotWorkspace, type PivotApi } from 'serverside_pivot/react';

function Positions({ data }: { data: { desk: string; hedge: string; pnl: number }[] }) {
  const api = useRef<PivotApi>(null);
  return (
    <PivotWorkspace
      ref={api}
      data={data}
      rowFields={['desk', 'hedge']}
      valConfigs={[{ field: 'pnl', agg: 'sum' }]}
      onRowClicked={({ node }) => {
        if (node.group) api.current?.setRowExpanded(node.id, !node.expanded);
      }}
      onCellClicked={({ node, colId, value }) => console.log(node.path, colId, value)}
    />
  );
}
```

`node.id` equals the grid cell's `data-rowid`. For pivot hierarchy rows, the
grid joins ordinary path members with `|||`. Paths with null or empty members,
reserved members, or delimiter collisions use `@pivot-path:` followed by the
URI-encoded JSON path. Grand totals use `__grand_total__`. Prefer the node ID
from callbacks or pass the path directly to `setRowExpanded` and
`ensureRowVisible`. The runtime also supplies IDs for synthetic layout rows.
Use `node.path`, `node.field`, and `node.key` to read the hierarchy. `path`
preserves null members and skipped fields inside an unbalanced path.
`aggData` contains the loaded aggregate values before `valueScale` is applied.
Pivot leaves expose `data` when exactly one source record backs the leaf.
For SQL-backed workspaces, set `includeSourceRows={true}` to fetch those records.
Each matching record includes all fields exposed by the authorized dataset.
The default skips the additional source queries, including when renderers or
row callbacks are installed.

The ref exposes `getRowNode`, `forEachNode`, `getSelectedRows`, `selectRows`,
`setRowExpanded`, `expandAll`, `collapseAll`, `ensureRowVisible`, and `refreshCells`.
Row lookup and iteration use the loaded row model, including cached viewport
blocks in virtualized mode. `parent` is `null` when the parent is outside those
blocks. `setRowExpanded(path, true)` opens the ancestors. `ensureRowVisible`
opens a target's ancestors and scrolls to it. When the target is outside the
loaded blocks, the workspace sends one analysis request with `locatePath`.
The runtime returns a zero-based `_rowIndex` in the current ordered view or
`null` for a missing row. Custom transports must support this lookup to
navigate outside the loaded blocks. SQL lookup requires window functions.

Clicking a cell selects its row when the row API or events are in use. Use Ctrl
or Command to toggle individual rows. Pass `selectedRowIds` to control selection
and `onSelectionChanged` to receive the proposed loaded rows. Use
`themeOverrides.selectedRowBg` and `themeOverrides.selectedRowBorder` to style
selected rows. `onRowGroupOpened` fires when a loaded group's expanded state changes.

## React expansion, renderers, and styling

Use `groupDefaultExpanded` to open the first _n_ group levels. Pass `-1` to
open all levels. `isGroupOpenByDefault` takes precedence when both are set
and evaluates each group as it loads. This works in client and server mode.
Manual expansion and collapse take precedence over the defaults.

```tsx
<PivotWorkspace
  data={positions}
  rowFields={['desk', 'hedge']}
  valConfigs={[{
    field: 'pnl',
    agg: 'sum',
    cellRenderer: ({ formatted }) => <strong>{formatted}</strong>,
  }]}
  isGroupOpenByDefault={({ level, key }) => level === 0 && key === 'Rates'}
  hierarchyInnerRenderer={({ node, label }) => <span title={node.id}>{label}</span>}
  headerRenderer={({ label }) => <span title={label}>{label}</span>}
  getRowClass={({ total }) => total ? 'portfolio-total' : undefined}
  getRowAttributes={({ key }) => key === null ? undefined : { 'data-position-key': key }}
  getCellClass={({ colId, row }) => row[colId] < 0 ? 'negative-pnl' : undefined}
/>
```

Measure renderers receive the row `node`, the unscaled `value`, and `formatted`
text that includes display scaling and formatting. The `row` passed to
`getCellClass` contains the loaded numeric aggregates before display scaling,
keyed by column ID. These callbacks run in React, including in server mode.

## React side panels and row detail

Use `openSidePanel` to choose a panel by ID. Set it to `null` to close the
panel. The panel receives the grid API and the loaded selected rows. The
responsive breakpoint uses the workspace width in pixels.

```tsx
const [openPanel, setOpenPanel] = useState<string | null>(null);
return (
  <PivotWorkspace
    data={positions}
    rowFields={['desk', 'hedge']}
    valConfigs={[{ field: 'pnl', agg: 'sum' }]}
    onRowClicked={() => setOpenPanel('explanation')}
    openSidePanel={openPanel}
    sidePanelResponsive={{ below: 900, mode: 'bottom' }}
    sidePanels={[{
      id: 'explanation', label: 'Explanation', width: 320,
      render: ({ selected }) => <>
        <button onClick={() => setOpenPanel(null)}>Close</button>
        <p>{selected[0]?.path.join(' / ')}</p>
      </>,
    }]}
    detailRenderer={node => <PositionBreakdown path={node.path} />}
  />
);
```

Panels default to the right. Set `position: 'bottom'` to dock a panel below the
grid, or set the responsive mode to `'drawer'` to overlay it at narrow widths.
Use `themeOverrides` to set `panelBg`, `panelBorder`, `panelText`,
`panelHeaderBg`, `panelPadding`, and `panelShadow`.

`detailRenderer` opens beneath the first selected non-total row when it is in
the scrollable grid body. Use `detailConfig.inlineHeight` to size the detail surface.
Server transports can include `payload.rowMeta`, a map from grid row IDs to
JSON objects for rows in the viewport response. The workspace exposes each
object as `node.meta` on the corresponding row.

## React time slices and aggregate queries

Set `timeField` to a date, timestamp, or numeric field. The workspace shows
the latest value in the authorized dataset by default. Pass `asOf` to select
a value explicitly. Remove `asOf` to return to the latest slice. Use ISO
dates or timestamps for textual time fields so sorting follows chronology.
Concurrent requests share a latest-time lookup. Local datasets reuse the result
until their data revision changes. Custom transports can implement
`getDataRevision()` if they can reliably advance it on each dataset change.
Other transports recheck the latest time on each subsequent read.

```tsx
<PivotWorkspace
  ref={api}
  table="positions"
  serverSide
  transport={transport}
  rowFields={['desk', 'hedge']}
  valConfigs={[{ field: 'pnl', agg: 'sum' }]}
  timeField="cob"
  asOf={selectedDate}
  onCellClicked={async ({ node, colId }) => {
    setSeries(await api.current!.cellHistory(node.id, colId));
  }}
/>
```

`aggregate({ rowId, measures, groupBy, filters })` uses the active slice and
filters. `path` can identify the row scope directly. Use configured measure
IDs such as `pnl_sum`. `groupBy` is optional, and additional conditions are
combined with the active filters using AND.

`cellHistory(rowId, colId, { from, to })` returns ordered timestamps from the
authorized dataset and values computed with the grid's filters. Bounds are
inclusive. The series uses `null` where the cell has no value. Values use
the measure's original units. Ordinary histories query the row grouped by
time. Views with window measures or filters evaluate each requested snapshot
separately to preserve the original aggregation grain.

Each `aggregate` or `cellHistory` call has a budget of 64 pivot pages and
10,000 input rows across all its reads. Pages request up to 256 rows.
Identical `from` and `to` bounds restrict discovery to that timestamp.
For wider ranges, discovery counts all timestamps toward the budget,
including those outside the requested interval. For example, after one page of timestamps, at most 63
single-page snapshots fit. The API rejects excessive work with a
`RangeError` before returning any results. Narrow the history interval to
reduce snapshot reads, reduce grouping cardinality, or use an export for
bulk retrieval. These client limits do not cap database scan size.

## Parameters for registered Oracle SQL

Pass `datasetParameters` to update a server-side Oracle dataset declared
with `register_sql_dataset`. The workspace refreshes the view when a
parameter changes and uses the same bindings for exports and aggregate
queries. Omit a parameter to use its registered default.

```tsx
<PivotWorkspace
  table="positions"
  transport={transport}
  serverSide
  datasetParameters={{ cob_date: selectedDate }}
/>
```

The server validates values against the registered types and sends them to
Oracle as driver binds. [Python registration](../docs/OPERATIONS.md#oracle-pivot-configuration)

## Large numbers in XLSX

XLSX exports use exact text by default for integers with 16 or more digits and
fixed-point decimals with more than 15 significant digits. Choose numeric cells
to include these values in Excel formulas such as `SUM`. Numeric mode rounds
to 15 significant digits, with ties rounded away from zero.

```tsx
<PivotWorkspace export={{ xlsxLargeNumbers: 'number' }} />
```

Use `'text'` to keep every digit. For direct runtime XLSX requests, set
`payload.xlsxLargeNumbers` to the same value.

---

## 🌐 Multi-Framework Ecosystem

`serverside_pivot` is part of the `serverside-pivot` ecosystem:
- **Standalone React**: `npm install serverside_pivot` (`import { PivotWorkspace } from 'serverside_pivot/react'`)
- **Core Python Engine**: `pip install serverside-pivot` (`import pivot_engine`)
- **Python Plotly Dash**: `pip install "serverside-pivot[dash]"` (`from serverside_pivot import DashTanstackPivot`)
- **Streamlit**: `pip install "serverside-pivot[streamlit]"` (`from streamlit_serverside_pivot import st_serverside_pivot`)
- **Backend Pushdown**: Powered by **DuckDB**, **PyArrow**, and **Ibis** (Snowflake, BigQuery, Postgres, ClickHouse, MotherDuck, Databricks, Trino)

For comprehensive documentation, live Python/Dash showcases, and interactive examples, visit the **[GitHub Repository](https://github.com/Ramzy22/serverside_pivot)**.

> Cell editing and edit transactions are not a supported public capability in this release. Legacy edit-related Dash inputs are accepted as no-ops only for layout compatibility.

---

## 📄 License

Distributed under the **MIT License**.
