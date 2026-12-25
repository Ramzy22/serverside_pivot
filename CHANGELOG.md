# Changelog

All notable changes to `serverside-pivot` (PyPI) and `serverside_pivot` (npm) are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.10] - 2026-12-25

### Fixed

- Excel and CSV exports of a grouped pivot with no field in columns work in Streamlit and other apps that use the HTTP runtime. The export stopped with "failed" and no file arrived. The file has every group, whether it is open or closed on screen, with its totals.

### Changed

- When an export is refused, the export dialog says why and what to do, for example that formulas cannot be exported yet. It only said "Failed". `/v1/runtime` returns the reason as a stable code, listed in `docs/OPERATIONS.md`.

## [0.4.9] - 2026-12-24

### Fixed

- On PostgreSQL, the `first` and `last` aggregations and `round()` in formulas work. They failed with a database error, because the server has no such functions for these types.

## [0.4.8] - 2026-12-24

### Security

- With row rules in `claims` mode, a user attribute that is blank, or a list with a blank item, is refused with status 403, as a missing attribute already was. This applies to every route, export, live view and edit. Upgrade if some of your users can have a blank attribute. If you give an adapter users without a dataset policy, their blank attributes are refused too.

### Fixed

- A user attribute that does not fit its column, such as text for a number column, is refused with status 403 and the code `authorization_denied`. It was a server error, and repeated ones could make the server refuse other users for a while.
- On PostgreSQL, a pivot with a filter works. It was refused with `ssrm_ambiguous_pivot_member`, and a filter's list of values could repeat a value.
- On PostgreSQL, the average of integer and decimal columns works, and sums and averages keep every digit. Averages failed with a server error or lost digits.
- On PostgreSQL, a new pivot value becomes a column on the next AG Grid request. The totals included it, but its column never appeared.
- On PostgreSQL, an adapter created with `backend_uri` works again after the server closes its connection. The new connection has the same settings, and an edit is never sent twice. The engine does not replace a connection that you supplied, or one whose settings were changed with SQL: requests fail with the code `backend_unavailable` until you provide a new one. `docs/OPERATIONS.md` explains this.
- On PostgreSQL, a query stopped by `statement_timeout` is a timeout: status 504 with the code `query_timeout` on the AG Grid routes. It was a server error.
- The sum of an integer column can exceed 64 bits. DuckDB answered with a server error. The AG Grid routes send large sums as exact text, as they already did for large integers.
- On DuckDB, the average of a decimal column is much faster, with the same exact result. A pivot of 1,000 rows took several seconds and now takes about a tenth of a second.
- On SQLite, sorting by a pivot column works when the value fields are on rows and some groups are closed. It failed with a database error.
- An AG Grid request for a dataset that the policy allows but the server has not loaded gets status 422 with the code `ssrm_unknown_dataset`. It was a server error.
- An error in your own service or adapter getter is a server error on the AG Grid routes and `/v1/runtime`. It was reported as `invalid_dataset_parameters`, a fault of the request, and `/v1/runtime` could show its text.

### Changed

- On PostgreSQL, a `numeric` column without a declared scale shows the digits it has, such as `35.1`. It always had nine decimals, such as `35.100000000`. The average of a decimal column has up to 12 more decimals than the column, as on DuckDB.
- With `return_format="arrow"`, an integer sum that exceeds 64 bits is a `decimal256(39, 0)` column. Sums that fit keep their type.
- On PostgreSQL and other remote databases except Oracle, the list of pivot columns is read on every request and no longer kept, which adds one small query per pivot request.

## [0.4.7] - 2026-12-23

### Security

- The Dash drill-through route `/api/drill-through` applies `runtime_dataset_authorizer` and its row scope, as the other Dash callbacks do. It checked only the table allowlist and `drill_authorizer`, so it could return rows outside a user's row scope. When two pivots of one app allow the same table with different policies, the route refuses the request.

### Fixed

- A measure keeps the decimals written in its format, such as `fixed:2` or `compact:1`, when `decimalPlaces` is not set. They were replaced by 0, so an average of 1,214.58 showed as 1,215. Copy and Excel export follow the same rule. An explicit `decimalPlaces`, 0 included, still applies to every measure.
- In client-side mode, `rank`, `dense_rank`, `cumulative`, `running_avg` and `moving_avg` work without DuckDB-Wasm and with column fields. They showed the plain measure instead.
- A measure with an `id` and no `alias` shows its values in server-side mode when there are no column fields. Its column was empty.

### Changed

- DuckDB keeps its own memory limit and thread count by default. The engine set 512 MB, and could lower the thread count. Pass `memory_limit` or `threads` to `create_tanstack_adapter` or `ScalablePivotController`, or set `PIVOT_DUCKDB_MEMORY_LIMIT`, to choose them. A worker with a fixed memory budget should set the limit.
- The packages name ServerSide Pivot Labs as their author, with serversidepivot@gmail.com as the contact address. The license and the repository stay the same.

## [0.4.6] - 2026-12-23

Version 0.4.5 was not published. Its changes are part of this version.

### Added

- `docs/PUBLIC_API.md` lists what you can rely on when you upgrade: the Python names, Dash props, Streamlit functions, React exports, HTTP routes, protocol V1 and the AG Grid adapter. It also says what patch, minor and major releases may change. Everything else is private.
- `register_ssrm_api` and `SsrmOptions` can be imported from `pivot_engine`. The older paths still work.
- `/api/drill-through` accepts `row_key`, the typed key of a row.

### Fixed

- A Streamlit pivot that compares with a baseline stays live after its visitors leave. About two minutes after the last one left, the baseline was deleted, and everyone who came later saw the pivot Offline. A baseline that the app captures now lives as long as its adapter. A live stream that asks for an expired baseline gets status 410 with the code `snapshot_expired`, not a server error.
- In client-side mode, detail and `drill` requests use the row's typed key. They returned other rows' records when several rows shared a display label, such as NULL and an empty string. A key that is malformed or does not match the row fields is now an error with the code `invalid_row_key`, and a path that cannot name one row is an error with the code `ambiguous_row_path`.
- In client-side mode, row keys compare decimals and large integers exactly. `9007199254740992.00` and `9007199254740993.00` no longer match the same request.
- Exporting all rows of a flat table works when the adapter is wrapped in another object that forwards to it. It failed before.
- Filters and row-security rules on floating-point columns compare the exact number. DuckDB read some long decimals as a neighbouring value, so "less than 0.1" could include 0.1 and "equals -0.0016643773624362074" found nothing.
- "Percent of parent" is empty when subtotals are hidden, because the parent rows are not shown. Some views gave a share of the hidden parent.
- Dash apps run with `debug=True` show the grid. The generated prop types described every true/false prop, `rowFields` and `colFields` as objects, so Dash's debug checks rejected `serverSide=True` and left the grid blank. The Python docstrings now name these types correctly too.
- The Dash examples show values, the React demo starts from a fresh clone after its package is built, and `dash_presentation/app_sensi.py` no longer names its measure axis after existing columns.
- The quickstarts run as written. The React examples with a server lacked `serverSide` and showed no values, the PyPI Dash example lacked its access setting, and the AG Grid example showed a raw key for blank groups.
- `/api/drill-through` no longer returns a parent's rows when `row_path` has an empty part, has more parts than `row_fields`, or uses a field name it does not accept. An ambiguous or invalid request now gets status 400 with a `code`. Send `row_key` for NULL and empty labels. Field names with spaces now work.
- Numbers on colour-scale cells are readable in every theme. Their text colour depended on the palette colour alone, not on the cell surface under the tint. Mid-tone cells in dark themes therefore got near-black text on dark green or red, and light themes kept grey text on strong tints. The pivot now judges the colour the cell actually shows. It keeps the theme's text where that meets WCAG AA (4.5:1). Otherwise it uses near-black or white, or black on the few mid-tones where neither does.
- Decimal measures reach the browser as numbers. A SQL `DECIMAL` column arrived as text, so its format was ignored, charts showed "No visible numeric columns", and colour scales skipped it. Row and column labels, filter options and source records keep the exact decimal text, such as `10.50`.
- Two measures on the same field and aggregation each keep their own column, such as `revenue_sum` and `revenue_sum_2`. In client-side mode they overwrote each other without a message, and a server answered with an error. The first keeps its name, so saved sorts, views and formulas still work. A formula that names the field uses the first one.
- In client-side mode, `streamUpdates` changes the figures. The updates were ignored. New groups and pivot columns now appear too, and rendering the page again with the same `data` no longer undoes the updates.
- In client-side mode, live figures match the grid with filters, formulas, percentages, custom categories, row totals and every aggregation. The live engine had its own arithmetic, which ignored filters and showed sums for several aggregations.
- In client-side mode, the PnL Explain panel lists its top drivers for the grand total and every group, and updates them as the data changes.
- The in-memory engine of client-side mode computes `count_distinct`, `median`, `stddev` and `var`, which returned the sum. `count` no longer counts blanks, `min` and `max` work on text and dates, and the sum of a group with only blanks is blank instead of 0, as on a server.
- In client-side mode, `p95` and similar aggregations return that percentile. They returned the median.
- In client-side mode, a `streamUpdates` batch that updates or deletes rows needs `keyFields`, or rows with an `id`, as on a server. Without them it is refused with a console error. It used to add the rows again.
- In client-side mode, percentages are right when row totals or the grand total are hidden. They showed 0, blanks or plain sums.
- A drill-through request that fails returns an error instead of an empty list.
- A fast mouse drag selects every cell it covers. When the pointer jumped straight to the last cell, only the first one was sometimes selected.
- The hosted Streamlit demo reloads its views when their file is updated. Streamlit Cloud updates files without restarting the app, so new code could run with old views and stop with an error.

### Changed

- Automated tests now cover Streamlit live updates: requests use the pivot's own route and carry the session's access grant. The 0.4.3 fix was only checked by hand.
- The GitHub README has the look of the website. Its text, links and code are the same.

## [0.4.4] - 2026-12-21

### Fixed

- Header and sidebar filters now load independently. A failed search or page can be retried, and late replies no longer replace newer results.
- Partial row windows keep their positions across block boundaries. Changing tables, layouts or block sizes clears incompatible cached rows.
- Drill-through and live updates distinguish rows that share a display label. Closing or changing a detail panel prevents older replies from reopening it.
- Superseded requests can no longer replace pinned totals or trigger a layout retry for an older view.

### Changed

- The hosted Streamlit demo is now the library's landing page. It shows revenue, people and trading workspaces instead of taxi trips. Trades arrive live in the trading one, beside a panel that explains its total P&L as it changes.
- The grid loads live-cell rendering with the live panel, reducing the initial download.
- The Python package includes the shared TanStack request and response types. Existing transport imports still work.
- Grid hooks now use TypeScript. The database mutation executor uses a separate controller interface. Public cell editing remains disabled.

## [0.4.3] - 2026-12-21

### Added

- `diffConfig.explainCell` opens the PnL Explain panel on a cell when the pivot loads, such as `{"row": "__grand_total__", "column": "pnl_sum"}`, and `diffConfig.explainPosition: "left"` docks the panel on the left of the table instead of the right.

### Fixed

- Opening a group no longer leaves it empty under "Loading breakdown" when the server has no record of the column layout, as happens after five idle minutes or on a page whose first rows came from the cache. The pivot now sends the same request again with its layout.
- A docked chart now draws every pivot column, with the grid's column names. It could draw only the first one and label it with the column's id.
- A docked chart now takes the width set by `tableCanvasSize` and the pane's `size`. It always stayed at its 320-pixel minimum.
- A chart narrower than 760 pixels now fills its pane with labels at their normal size. It was drawn at 760 pixels and scaled down.
- Live updates (`streamingConfig`) now reach a pivot in Streamlit. They were requested from the root of the page's server, without the session's access grant, and never arrived. They work on Streamlit 1.68. On Streamlit 1.57 with Starlette 1.11, Streamlit's own compression middleware fails on every streamed response, its favicon included, so the pivot shows them as offline.
- The PnL Explain panel of a grand total now follows its top drivers as trades arrive. Its live updates carried the new value without the drivers, so the panel kept the first ones it showed.

## [0.4.2] - 2026-12-20

### Fixed

- `st_serverside_pivot` now loads its data on Streamlit Community Cloud. The proxy there dropped the request header that carried the pivot's access grant, so every data request failed. The grant now travels in `X-Xsrftoken`, the header Streamlit's own file uploads use.
- A hosted Streamlit pivot no longer loses access when a rerun interrupts its rendering and the next run is slow to reach it.

## [0.4.1] - 2026-12-20

### Upgrade notes

- **Breaking:** the Streamlit module is now `streamlit_serverside_pivot`. Change `from streamlit_pivot import ...` to `from streamlit_serverside_pivot import ...`. The old name belongs to Streamlit's own `streamlit-pivot` package, and installing both broke each of them. If you use that package too, run `pip install --force-reinstall --no-deps streamlit-pivot` after upgrading.
- The `streamlit` extra now requires Streamlit 1.57 or later and installs FastAPI.

### Added

- Added `st_serverside_pivot(adapter=..., table=..., key=...)`, which the documentation described but no release contained. Start the app through `st.App("dashboard.py", routes=pivot_routes())` and it needs no separate API server.
- Added `payload_url_prefix` to `register_runtime_http_transport` for hosts whose public path differs from the registered route.
- Added a Streamlit demo in `examples/streamlit_app`.

### Fixed

- Loading a DuckDB table while another request looked one up could freeze the whole process. Edits that ran beside other edits or lookups could be lost, and could leave every later request failing with "Current transaction is aborted". Loads and edit transactions now take turns on the controller's connection, and reads and lookups use their own cursors. Code that calls `controller.con` directly from several threads still needs its own cursor (`controller.con.con.cursor()`).
- DuckDB cancellation and timeouts now survive the gap between cursor checkout and statement startup. The backend drains pending interrupts before returning a cursor to the pool.
- The DuckDB cursor pool and the managed Oracle session pool now follow `PIVOT_MAX_CONCURRENT_QUERIES` (or `ResourceLimits.max_queries`). Both stopped at 10, so raising the query limit had no effect on running statements.
- Filters on negative decimals with more than 28 digits keep every digit. With sqlglot 29 the value was rounded, so the filter could return the wrong rows or fail.
- DuckDB Arrow reloads now replace a table in one transaction. Concurrent readers see the previous table until commit, and a failed replacement leaves it intact.
- Concurrent first reads of DuckDB tables no longer fail. Readers can build the first level for different filters in parallel and share a build for the same filter. A reader already holding the table lock builds its own copy to avoid a deadlock. Invalidation discards stale builds and waits for active readers of cached levels.
- The DuckDB level cache accounts for a second column allocation above 16,384 rows with the default vector size. This reduces undercounting for larger filtered aggregates.
- DuckDB batch exports can read temporary tables and see writes made by their own transaction. Raw SQL reads with `return_arrow=False` return rows before releasing the connection.
- The analytical workflow runs live Oracle smoke checks on relevant pull requests and pushes to master. It excludes opt-in timing tests and still fails on unexpected skips.
- The hosted Streamlit pivot releases access when another widget takes its key. A failed session lookup no longer interrupts cleanup for other views.
- Streamlit pivots support strict session-state serialization for both keyed and unkeyed mounts.
- Installing the package no longer makes Streamlit abandon its scan for installed components, which could leave other components unregistered.
- The Streamlit component no longer turns on debug tracing in every browser. Set `localStorage["pivot-debug"] = "1"` to enable runtime traces.
- The PyPI Dash quickstart passes the required `pivot_id`.

## [0.4.0] - 2026-12-18

### Added

- AG Grid Server-Side Row Model (SSRM) support for grouping, pivoting, sorting, filtering and paging. Use `register_ssrm_api` from `pivot_engine.runtime` to enable the rows and Set Filter endpoints.
- A sibling index for paging through the immediate children of a group, with support for cached DuckDB and Oracle levels.
- Browser tests against AG Grid Enterprise 36.2 for grouped rows, pivot results and filter values.

### Fixed

- Group and detail rows now use consistent ordering for absolute sorts and ties across pages.
- Numeric filters and group keys preserve large integers and decimals. NaN values behave as blanks, and positive and negative infinity remain distinct.
- Invalid SSRM requests return validation errors without opening the circuit breaker for other callers.
- Pivot column discovery respects the configured limits and prevents stale results from repopulating the cache after invalidation.

## [0.3.0] - 2026-12-14

### Upgrade notes

- Oracle `DATE` dimensions now retain the time of day. Recreate saved expansion keys that lost time or offset information in earlier versions.
- Declare a decimal precision and scale for unconstrained Oracle `NUMBER` columns. See [Oracle column types](docs/OPERATIONS.md#oracle-column-types) for a registration example.

### Added

- Added `export.xlsxLargeNumbers` to choose between exact text and rounded numeric XLSX cells.
- Added `PivotRuntimeService.prewarm()` to prepare DuckDB level tables for a pivot view before its first viewport read.
- Added per-dataset Oracle CTE hints for registered SQL, including an inline default for declared partition-key filters.
- Added React pivot row nodes, click and selection events, and a ref API for row lookup, expansion, selection, scrolling, and cell refresh.
- Added React group expansion defaults, custom hierarchy, measure and header renderers, and row and cell styling callbacks.
- Added controlled React side panels, responsive docking, inline detail for the selected row, and viewport row metadata.
- Added React time slices, scoped aggregate queries, and cell history on the workspace ref.
- Added typed request parameters for registered Oracle SQL datasets, `PivotWorkspace.datasetParameters`, and the Dash `datasetParameters` prop.
- Added opt-in `includeSourceRows` for single-record SQL pivot leaves and direct position lookup for unloaded rows through `ensureRowVisible`.

### Fixed

- Oracle forced refresh invalidates dependent caches before synchronous and asynchronous reads. Level loads match columns by name.
- Use one JSON bind and equality comparisons for Oracle parent filters, including paths with NULLs, to avoid repeated scans.
- Preserve Oracle `DATE` times, zoned timestamp instants and wide integers. Unconstrained `NUMBER` columns require explicit decimal types via `register_oracle_table` or a registered SQL schema.
- Handle non-finite Decimal values in live addition, subtraction and multiplication, and use the core SQL double-precision arithmetic for live percentage measures.
- Preserve native DuckDB Top-N page order when assigning row numbers to the selected page.
- Use the client semantic core for exports with `percent_of_parent`, including CSV and XLSX.
- Keep hover and focus header controls out of the resting layout, and include rendered header lettering and the sort arrow in fit-to-width sizing.
- Apply individual collapse overrides after Expand All while preserving the collapsed groups' aggregates.
- Key client-mode measures by `alias`, then `id`, then `field_agg`, as the grid does, so aliased measures show their values.
- Bind dataset parameters for every read route, including Dash requests, filter options and export jobs. Invalid values return `payload.code` `invalid_dataset_parameters` on every route, including Dash exports; edits to a parameterized dataset return `dataset_parameters_read_only`; a grant is never bound twice.
- Parse dates and timestamps the same way on every supported Python, including a `Z` suffix and offsets without a colon, and reject out-of-range offsets such as `+01:60`.
- Give client-mode timestamp members the server's text, so `_rowKey`, `_path` and expansion match for fractional seconds and zoned timestamps.
- Attach `_sourceRow` in client mode only when `includeSourceRows` is set, as on the server.
- Treat a NULL in `unbalancedValues` as the missing value it already is instead of ending every ragged path at the root.
- End client-mode ragged paths where the server does: NULL is always missing, an explicit `unbalancedValues` list replaces `""`, and blank text is not trimmed.
- Return HTTP 422 runtime contract errors with their `payload.code`.
- Include `groupAllowUnbalanced` and `unbalancedValues` in the viewport response cache key, so changing them no longer returns the previous rows.

### Changed

- Cache scoped Oracle sibling groups in a private DuckDB per controller. Configure freshness with `oracle_level_ttl` and call `invalidate_dataset()` after upstream changes. Client mode retains its own bounded tree.
- Fetch Oracle results with explicit Arrow types where supported. Preserve the cursor path for older drivers.
- Keep Top-N paging active when closing groups and reuse the same SQL for different closed paths at the same depths.
- Merge identical compacted paths in client ragged groups. Records with no path contribute only to totals, and groups with multiple records omit `_sourceRow`.

## [0.2.1] - 2026-12-03

### Added

- Shared cross-engine measure contract suite (`tests/core/test_measure_contract.py`) certifying every registered aggregation, every derived measure, formula and measure-axis values, empty cells, zero denominators, string inputs, cell-grain measure filters, and fixed-point decimal precision across DuckDB, SQLite, Polars, the TypeScript SQL emitter, and live Oracle Free.
- Live Oracle Free service container integration in `.github/workflows/analytical-correctness.yml` and `--oracle` certification support in `scripts/certify_analytical_correctness.py` with JUnit capability-refusal accounting.

### Fixed

- Preserved exact fixed-point decimal `AVG` precision across Oracle, DuckDB (`lowering.py` and `long_form.py`), and the TypeScript DuckDB SQL emitter (`duckdbSqlEmitter.ts`) at precision 38 with up to 12 added fractional digits rounded half away from zero.
- Typed untyped finite `Decimal` literals at precision 38 in `core/physical/oracle_parameters.py` and in `duckdbSqlEmitter.ts` measure filters so large fixed-point thresholds do not overflow DuckDB's default `DECIMAL(18, 3)` inference.
- Lowered filtered `count(*)` via `table.count(where=condition)` for native dialect compilation across backends.

## [0.2.0] - 2026-12-02

This release updates package versions and carries forward the changes in 0.1.2.

## [0.1.2] - 2026-12-02

### Added

- Analytical correctness contract, independent Python reference oracle, and reproducible correctness certification harness (`docs/semantics/SEMANTICS.md`, `docs/semantics/CORRECTNESS_REPORT.md`, `scripts/certify_analytical_correctness.py`, `.github/workflows/analytical-correctness.yml`).
- Support for `percent_of_parent` derived measures and post-derivation `resultFilters` across core SQL execution, client DuckDB emitter, streaming live queries, and baseline comparisons.
- Deferred orphan-table cleanup in `LevelTableStore` so DuckDB level tables created or filled during cancelled or failed requests are dropped on the next healthy operation or invalidation.

### Fixed

- Enforced analytical calculation semantics across level tables, long-form/union-all/native-view SQL, the client SQL emitter, streaming and baseline comparisons.
- Preserved exact numeric values in core/reference equivalence checks, streaming `Decimal` arithmetic and large-integer diffs, client DuckDB-WASM safe-integer guards, and XLSX exports beyond Excel's 15-digit numeric precision.
- Made `LevelTableStore` schema initialization, block retirement on cancelled fills, and cache eviction resilient to mid-statement cancellation.
- Fixed live hierarchy sibling sorting to place nulls last.
- Initialized frontend `layoutMode` directly from `viewState.layoutMode` on first render to avoid a redundant initial viewport request and abort cycle on mount.

## [0.1.1] - 2026-12-01

### Fixed

- Generate Oracle 19c-compatible SQL for ragged hierarchies and pivot cells.
- Cancel Oracle pivot statements on their own pooled connections and return stale responses for superseded requests.
- Require explicit dataset registration by default after the first Oracle dataset is registered.

### Changed

- Bind engine-owned Oracle path, filter, column-member, and window values while preserving the registered SQL's literals.
- Reuse repeated registered base queries through a shared CTE and add an opt-in path-restricted leaf aggregation strategy.

## [0.1.0] - 2026-11-28

### Changed
- Improved pivot query performance across hierarchy and wide layouts: memoized DuckDB type resolution, materialized two-stage depth-1 rollups, single-parent depth-2 filters, CTAS filtered level-block population, streamlined Top-N view reads, and memory-aware DuckDB thread sizing.
- Streamlined response mapping, column layout resolution, and viewport caching to avoid redundant row conversions and dictionary copies.
- Added DuckDB 1.4/1.5 Arrow fetch compatibility for bound statements.

## [0.0.99] - 2026-11-27

### Added
- Native DuckDB direct-aggregate level-table tier (`core/physical/level_tables.py`, `long_form.py`, `native_view.py`, `parameters.py`, `core/catalog.py`) with bound interaction parameters, long-form pivot storage, and per-grant scope binding (`core/authority/level_binding.py`).

### Changed
- Optimized level-table query compilation and execution: direct DuckDB `GROUPING SETS` with two-stage additive rollups, Top-N pre-order paging with `list_contains`, equi-key Hash Joins for hierarchical sorts, filtered depth-1 reuse, Arrow widening/window slicing, and leaner response edge mapping.
- Updated workspace UI controls, toolbar menus, filter popovers, charts, and Dash/React/Streamlit frontend bundles.

## [0.0.98] - 2026-11-26

0.0.97 was tagged but never published (its release qualification failed); 0.0.98 supersedes it.

### Removed
- The partial-cube cache tier and its pivot-column merges (`core/cube_cache.py`, `core.cube` namespace): measured 1.5–2.0x slower than per-level aggregation at 1M rows, scenario for scenario, against the AG Grid SSRM harness (`docs/architecture/M6_PERFORMANCE_PLAN.md` §3.1).

### Changed
- The physical planner chooses `leaf_partials` only with two or more visible levels and no pivot columns, where it measured faster (10M fully expanded: 304 vs 468 ms); `union_all` serves every other query.

### Fixed
- A pinned pivot column no longer makes the grid re-request its viewport endlessly once scrolled away from it: the delivered column window is the leading index run of the schema reply, not its last entry (the server appends pinned columns, so `[57..74, 0]` read as `57..57`). The loop starved later work, such as "Copy Current Table", on slower machines.

## [0.0.97] - 2026-11-26

### Changed
- Golden core read path (M6.1–M6.3): one statement per view returns the window, its total and the grand total; dead formula-source rows, the separate count statement and per-row JSON keys are removed; column members are resolved once per request.
- Child levels are aggregated only over their visible parents' records (parent restriction), in every strategy and in sort-key lookups.
- Partial-cube strategy: mergeable measures (sum, count, min, max, avg), including pivot cells and member-key sorts, are merged from one long-form scan, with a cube cache tier bound to the data epoch, scope and cache budget. A forced refresh bypasses it.
- Upgraded the React toolchain to React 18 and removed the `styled-components` peer dependency; the workspace shell gains a compact layout under 720 px.
- Added the server benchmark harness against AG Grid's SSRM datasource (`scripts/benchmark_core_vs_aggrid.py`).

### Fixed
- SQLite: deep core trees no longer hit "parser stack overflow" (derived tables are flattened into CTEs); `starts_with`/`ends_with` filters no longer treat `%`/`_` as wildcards.
- Polars: percentile pivot cells over the measure axis are refused with a typed capability error instead of failing mid-request.

## [0.0.96] - 2026-11-18

### Changed
- Added a dedicated Python/Dash/Streamlit README (`serverside_pivot/README_PYPI.md`) for PyPI while keeping `serverside_pivot/README.md` focused on the React/npm package.
- Updated workspace components, client-side runtime, and frontend bundles.

### Fixed
- Allowed explicit viewport error recovery retries during pending structural transitions in `useServerSideRowModel.js`.

## [0.0.95] - 2026-11-14

### Fixed
- Isolated wheel import checks in `scripts/flagship_artifacts.py` (`-I` / stripped `PYTHONPATH`) and removed global `PYTHONPATH` export from `.github/workflows/release.yml` so installed release qualification verifies wheel `site-packages` cleanly.

## [0.0.94] - 2026-11-14

### Fixed
- Updated `scripts/flagship_artifacts.py` to bind the copied `examples/flagship_react/package-lock.json` tarball integrity to the freshly packed `serverside_pivot` tarball during release qualification.

## [0.0.93] - 2026-11-14

### Changed
- Aligned Python and npm package layout under `serverside_pivot`.
- Added single-source versioning (`VERSION` + `scripts/sync_version.py`) across Python, Dash, Streamlit, React, and example manifests.
- Enforced atomic dual-registry publishing (PyPI and npm), post-publish clean-room verification, and automated GitHub Release notes in `.github/workflows/release.yml`.

## [0.0.91] - 2026-11-09

### Added
- Dual-engine client-side pivot execution (`DuckDB-WASM` and in-memory JavaScript execution) alongside hybrid mode (`clientPivotTransport`, `clientSqlPlanner`, `duckdbWasmExecutor`, `modeResolver`, `clientResponsePostProcessor`).
- Standalone React package entry (`serverside_pivot` / `serverside_pivot/react`) with TypeScript declarations and runtime transport exports.
- Cloud data warehouse Ibis compatibility tests and backend capabilities catalog (`capabilities.py`, `table_catalog.py`, `client_mode.py`).
- Edit propagation and mutation executor (`mutation_executor.py`) for hierarchical pivot cell updates.

### Changed
- Updated Dash, React, and Streamlit component builds and manifests to `0.0.91`.

## [0.0.90] - 2026-11-07

### Changed
- Aligned Dash, React, and Streamlit package manifests to `0.0.90`.

## [0.0.88] - 2026-08-26

### Released
- Published `serverside-pivot==0.0.88` to PyPI.
