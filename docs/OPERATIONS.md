# Operations guide

## Database cancellation and deadlines

The packaged DuckDB backend (direct and Ibis-backed) owns one physical cursor
per statement. Cancelling a browser request, superseding a request, or
reaching a deadline interrupts that exact cursor. DuckDB can clear an interrupt
during statement startup, so the backend retries the interrupt every 10 ms
while the driver is executing or fetching. Retries stop before cursor cleanup
and count as one cancellation request. The worker health-checks or discards
the lease before reporting cancellation.

Set `QUERY_TIMEOUT` to a positive number of seconds to apply a database
statement deadline to new `DuckDBBackend` and `IbisBackend` instances. This is
not an asyncio-only timeout: the backend interrupts the active DuckDB cursor.
Invalid, zero, or negative values fail construction. A backend without an
exact cancellation capability rejects a configured `QUERY_TIMEOUT` with
`cancellation_unavailable` rather than claiming a deadline it cannot enforce.

`PIVOT_REQUEST_TIMEOUT_SECONDS` is the outer runtime request deadline. It
cancels the backend coroutine, which then completes the same native statement
cleanup path. When both values are configured, the first deadline to expire
wins and clients receive `query_timeout` only after lease cleanup completes.

The backend exposes process-local counters through `execution_metrics()`:
`running`, `cancellation_attempts`, `cancellation_successes`,
`cancellation_failures`, `timeouts`, `healthy_checkins`, and
`discarded_leases`. Export these through the host application's metrics layer;
do not attach SQL text, parameter values, or database error messages to labels.

Client responses use only these database outcomes:

- `query_cancelled`
- `query_timeout`
- `cancellation_unavailable`
- `database_execution_failed`

Raw driver exception text remains server-side for structured logging and must
not be returned in Dash, REST, WebSocket, React, or Streamlit responses.

## Supported backends

DuckDB cancellation covers direct SQL and Ibis expressions. Oracle pivot-core
reads use a dedicated python-oracledb pooled connection per statement when Ibis
was opened with a username and password. Applications can also supply a
configured driver pool with `IbisBackend(oracle_pool=pool)`. Use
`oracle_cancellation=False` for connections whose reads rely on session-local
objects or session settings that pooled connections cannot reproduce. Other
Ibis adapters advertise `cancellation_unavailable` when a physical statement
cannot be interrupted.

Hard deadlines set by the engine are not available on PostgreSQL. They need an
adapter that targets the exact driver connection, issues native `cancel()` when
available, and proves the connection is usable or discarded after a timeout. Do
not enable them based only on an application-level `asyncio.wait_for` wrapper.
Use the server's own `statement_timeout`, as described below.

## PostgreSQL

An adapter uses one connection, so its queries run one after the other. Run
several workers to serve many users at once.

Put session settings in the connection string, not in SQL sent later:

```python
create_tanstack_adapter(
    backend_uri="postgresql://reader:password@host/db?options=-c%20statement_timeout%3D30s",
)
```

- **Timeouts.** A query stopped by `statement_timeout` is reported as
  `query_timeout`, with status 504 on the AG Grid routes. The connection stays
  usable.
- **Lost connections.** If the server closes a connection that the engine opened
  from `backend_uri`, the next read opens a new one from the same URI, with the
  same settings. Only a single read, or the start of an edit, is sent again. An
  edit that had started fails and is never repeated.
- **When it does not reconnect.** The engine does not replace a connection that
  you supplied, or one whose session SQL has changed (`SET`, `set_config`, a
  temporary table), because the new one could lose a setting such as read-only.
  Requests fail with the code `backend_unavailable`, status 503 on the AG Grid
  routes, and the log says why. Create a new adapter, or supply a new connection. The engine cannot see a
  setting changed inside a stored function that a query calls.
- **New values.** The AG Grid routes read the pivot columns from the database on
  each request, so a value inserted by another program appears with the totals.
  Dash and React pages keep a view for up to `PIVOT_VIEWPORT_CACHE_TTL_SECONDS`
  (300), figures and columns together.
- **Text order.** PostgreSQL sorts text by the collation of the database, so
  upper and lower case can come in another order than on DuckDB. Totals and
  groups are the same. For the same order, add `COLLATE "C"` to the column in
  your view.

## Cloud warehouses

Remote databases are protected by default. The engine rejects SQL mutations
on them and does not create indexes there unless you allow it.
Lazy Ibis tables stay in the warehouse, and pivot queries aggregate there.

| Environment variable | Default | Purpose |
| :--- | :--- | :--- |
| `BACKEND_URI` | `:memory:` | Connection URI for the packaged REST API. `create_tanstack_adapter` takes `backend_uri` instead. |
| `BACKEND_DATABASE` | none | Default database or catalog for table names without one. |
| `BACKEND_SCHEMA` | none | Default schema, for example `PUBLIC`. |
| `BACKEND_READ_ONLY` | `0` | Set `1` to block SQL mutations and index creation on every backend, including DuckDB. |
| `PIVOT_ALLOW_REMOTE_DDL` | `0` | Set `1` to allow the engine to create indexes on remote databases. |
| `PIVOT_ALLOW_REMOTE_MUTATIONS` | `0` | Set `1` to allow server-side SQL mutations on remote databases. Cell editing in the grid is not a supported public feature. |
| `PIVOT_SCHEMA_CACHE_TTL_SECONDS` | `300` | How long column names and types are cached. Set `0` to read them on every lookup. |

Pass `warehouse`, `role` and other driver options through the Ibis connection,
or through `connect_args` when you register with a connection string:

```python
adapter.load_data({
    "connection_string": "snowflake://user:password@account/FINOPS/PUBLIC",
    "table": "CLOUD_COSTS",
    "connect_args": {"warehouse": "COMPUTE_WH"},
}, "cloud_costs")
```

Remote connection strings register lazily. Local `duckdb://` files are copied
into the adapter's database so the file lock is released, unless you set
`"lazy": True`. Set `"materialize": True` to copy any source. SQLite tables
need it, because their connection cannot be shared between worker threads.

When a driver cannot stream Arrow batches, exports read the result in pages
and do not load the whole table at once.

## Oracle pivot configuration

Oracle pivot reads bind engine-owned path, filter, member, and window values
where supported. Oracle DATE, TIMESTAMP, and INTERVAL literals retain their
native syntax. The registered base SQL keeps its original literals. If bind
peeking produces a worse plan for your workload, set `bind_values=False` on
`ScalablePivotController` or `IbisBackend`.

Set `oracle_restrict_leaf_partials=True` to try separate coarse and
path-restricted leaf aggregates for partially expanded row-only hierarchies
with mergeable measures. Compare result parity, scan statistics, and elapsed
time against the default strategy on the production data distribution.

Use explicit dataset permissions for a request-facing controller. An Oracle
catalog requires registration after its first `register_ibis_table` call.
Set `registered_only=True` to require registration from startup on any
backend. Set `registered_only=False` only if the controller deliberately
serves both named registrations and individually authorized physical tables.

When a registered Oracle query is repeated in the pivot statement, use
`oracle_cte='inline'` to emit an `INLINE` hint on its shared CTE, or
`oracle_cte='materialize'` to request a temporary result. Use `'auto'` to let
Oracle choose. A set operation or an existing hint stays inside a wrapper
query, which carries the pivot hint. [Oracle CTE hint behavior](https://oracle-base.com/articles/misc/with-clause)

If you omit `oracle_cte`, the controller uses `INLINE` for registered SQL whose
`WHERE` clause references a declared partition key. Declare the keys during
registration, including when the source is a view over a partitioned table.

```python
controller.register_ibis_table(
    "positions", oracle_view, oracle_partition_keys=("cob_date",)
)
```

For an Oracle dataset whose bind values change at runtime, register the
query with a result schema and a declaration for each named placeholder.
Use the same logical table name when the values change.

```python
controller.register_sql_dataset(
    "positions",
    "SELECT desk, cob_date, pnl FROM position_history WHERE cob_date = :cob_date",
    schema={"desk": "string", "cob_date": "date", "pnl": "decimal(20, 4)"},
    parameters={"cob_date": {"type": "date", "default": "2026-12-01"}},
    oracle_partition_keys=("cob_date",),
)
```

Set `datasetParameters` on the React workspace or `payload.datasetParameters`
on an HTTP runtime request. The registered types are `date`, `timestamp`,
`string`, `integer`, `number`, and `decimal`. Use ISO text for dates and
timestamps. A declaration without a default requires a value on each read.
These read-only datasets keep parameter values in Oracle driver binds. The
typed binding values contribute to the scope fingerprint used by the caches
alongside the server-issued row grant. [React example](../serverside_pivot/README.md#parameters-for-registered-oracle-sql)

Oracle viewport reads load sibling groups into a private DuckDB per controller.
The first page loads the first level and any requested descendants. Opening a
group fetches its missing children. Scrolling, sorting and reopening loaded
groups reuse the same blocks until expiry or eviction. Column discovery and
source-row lookups may still query Oracle. Unbounded reads and sorts by a
separate member key use direct SQL. Controllers with less than 16 MiB of
`cache_bytes` also use direct SQL. The private DuckDB uses `cache_bytes` as
its memory limit. Allow additional memory for the driver and Arrow buffers.

Each dataset inherits the controller's `cache_ttl` in seconds (default 300).
Set `oracle_level_ttl` on `register_ibis_table` or `register_sql_dataset` to
override it. Zero disables level reuse and expires cached viewport responses
on each request. Rows can be stale for the configured interval. An expansion
can fetch newer facts than its cached parent, so this cache does not provide
a transactional snapshot. For an immediate refresh, pass `force_refresh=True`
to `run_pivot` or `run_pivot_async`. This invalidates the Oracle dataset's
column catalog, viewport pages and level blocks before recomputing the result.

Workers store their own blocks and track their own expiry deadlines. Blocks
are scoped by dataset, grant including bound parameters, query and revision.
After an upstream load, call `controller.invalidate_dataset("positions")` on
each independent worker. With the Redis distributed runtime, an invalidation
advances the shared generation. Other workers clear local caches on receiving
the notification or observing the new generation on a subsequent read.
The shared generation can also evict entries for unrelated datasets.

For every nonempty parent restriction the loader passes one JSON CLOB to Oracle's
[`JSON_TABLE`](https://docs.oracle.com/en/database/oracle/oracle-database/19/adjsn/function-JSON_TABLE.html).
Each key uses equality. If a parent key contains NULL, the join compares both
a NULL flag and a value with a typed default. The flag distinguishes NULLs
from real values equal to the default. Completing a partially loaded level
uses the same match under `NOT EXISTS`.

The driver uses `fetch_df_all` for supported schemas when explicit Arrow
type mapping is available. Older drivers and unsupported types use the
batched cursor. See the
[driver data frame mappings](https://python-oracledb.readthedocs.io/en/stable/user_guide/dataframes.html).

### Oracle column types

Oracle table discovery preserves the time of day in `DATE` as `timestamp(0)`.
An equality filter on a bare date matches midnight. To select a whole day,
use a range from midnight inclusive to the next midnight exclusive.
Zoned timestamp results pass through `SYS_EXTRACT_UTC` before the driver
reads them. Both Arrow and cursor results carry the UTC instant.
Saved expansion keys that previously lost time or offset information may
need to be recreated.

The engine maps `NUMBER(p,0)` to `int64` through 18 digits and to an exact
decimal above 18 digits. Scaled numbers use decimal precision and scale
that preserve their declared range up to 38 digits.
For an unconstrained `NUMBER`, specify a decimal type for each such column
when registering the table or view. Use the exact Oracle column names.

```python
controller.register_oracle_table(
    "positions",
    "POSITIONS",
    number_types={"AMOUNT": "decimal(38, 6)", "ACCOUNT_ID": "decimal(38, 0)"},
)
```

Choose a precision and scale covering every value in the column. A missing
mapping fails discovery. A value outside the chosen decimal range or scale
can fail a read. Each registration owns its mapping. For registered SQL,
declare the corresponding types in the existing `schema` argument.

## DuckDB memory and threads

By default the pivot engine leaves DuckDB's memory limit and thread count
unchanged. An existing connection keeps its settings. Set either option
independently on `create_tanstack_adapter` or `ScalablePivotController`.

```python
from pivot_engine import create_tanstack_adapter

adapter = create_tanstack_adapter(memory_limit="512MB", threads=4)
```

Omit either argument or pass `None` to use the host configuration. For memory,
an explicit argument takes precedence over `PIVOT_DUCKDB_MEMORY_LIMIT`, which
accepts a size such as `512MB` or a positive byte count. Setting a memory limit
alone leaves the thread count unchanged. The thread count applies to DuckDB
queries and does not cap the CPU usage of the whole process.

## Worker memory envelope

The worker owns one declared memory envelope. `PIVOT_WORKER_MEMORY_HARD_LIMIT_BYTES`
is the container/process hard ceiling; `PIVOT_RESOURCE_MAX_BYTES` is the
application-accounted budget; `PIVOT_NATIVE_HEADROOM_BYTES` reserves space for
Arrow, DuckDB, Python, and extension allocations; and
`PIVOT_DUCKDB_MEMORY_LIMIT` optionally configures DuckDB's native allocator.
When an explicit DuckDB memory limit is configured, startup requires
the following condition.

```text
DuckDB limit + application budget + native headroom <= worker hard limit
```

The direct and Ibis-backed DuckDB constructors apply the configured setting.
Without an explicit limit, the worker budget check covers the application
budget and native headroom only. Set a DuckDB limit explicitly when its
memory use must fit a fixed worker budget.
Memory errors remain behind the existing stable backend error boundary. The
admin health endpoint is authenticated and reports only aggregate current RSS,
RSS high-water, reservations, admissions, and rejection counts. Accounted
bytes are an admission-control estimate; they are not the process's native
total memory and must not be treated as one.

All default runtime services, controllers, hierarchy caches, and local payload
and CDC stores in a Python worker use one process-local governor. Each request
is charged to one server-resolved accounting account, separate from its row
security tenants. Hosts may set the authenticated principal's
`attributes.accounting_tenant`; a query reading several authorized data tenants
is still charged entirely to that one account. Browser envelopes and filters
cannot select the account. Missing accounting identity uses the smaller capped
`system` bucket. An application with service principals should provision a
trusted account claim or size the system budget for its intended workload.

Admission requires both worker and local-account capacity. Defaults are 256 MiB
per account, 64 MiB for `system`, with account query/export/download slot caps
of 4/1/2 and system caps of 2/1/1. A worker admits 10 queries at once; raise it
with `PIVOT_MAX_CONCURRENT_QUERIES`. The DuckDB cursor pool and the managed Oracle
session pool grow to the same number and never go below 10, so check the Oracle
user's session limit before raising it. Override the account values with `PIVOT_TENANT_MAX_BYTES`,
`PIVOT_SYSTEM_MAX_BYTES`, `PIVOT_TENANT_MAX_CONCURRENT_QUERIES`,
`PIVOT_TENANT_MAX_CONCURRENT_EXPORTS`,
`PIVOT_TENANT_MAX_CONCURRENT_DOWNLOADS`, and the corresponding
`PIVOT_SYSTEM_MAX_CONCURRENT_*` variables. Invalid tenant/system settings fail
startup. These limits provide **per-worker fairness**, not a deployment-wide
query concurrency quota. Health metrics include aggregate account counts and
high-water usage, never account identifiers.

Local exact CDC jobs retain worker `CDC` reservations until replacement,
deletion, or configured expiry; loading and cloning use additional short-lived
worker reservations. Redis exact CDC state has a separate atomic durable
namespace budget (`PIVOT_CDC_MAX_BYTES`, 128 MiB by default) and per-account
budget (`PIVOT_CDC_TENANT_MAX_BYTES`, 64 MiB by default). Redis state, owner/size
index, and both totals change together. Reopened stores reconcile counters
from indexed jobs; unindexed state fails closed. Durable jobs do not have an
independent Redis key TTL. `PIVOT_CDC_JOB_TTL_SECONDS` optionally enables
indexed cleanup; without it, jobs persist until explicitly deleted. Redis
storage limits do not replace local worker reservations for loading or
serializing state. A rejected CDC update remains unpublished and requires
authoritative recomputation. CDC job IDs distinguish accounting owners even
when their aggregate specs match. After a restart, register a tenant-owned job
under the same trusted account before replaying its events.

Example environment for a worker with a fixed memory budget

```env
PIVOT_WORKER_MEMORY_HARD_LIMIT_BYTES=2147483648
PIVOT_RESOURCE_MAX_BYTES=1073741824
PIVOT_NATIVE_HEADROOM_BYTES=268435456
PIVOT_DUCKDB_MEMORY_LIMIT=512MB
PIVOT_WORKER_RSS_SOFT_LIMIT_BYTES=1811939328
```

Container and service limits must agree with the application envelope. For
Docker, set a hard limit and pass the same values to the process:

```bash
docker run --memory=2g --env-file=.env your-image
```

For Kubernetes, set both requests and limits on every worker pod and keep the
DuckDB limit below the pod limit after application budget and native headroom:

```yaml
resources:
  requests: {memory: 2Gi}
  limits: {memory: 2Gi}
```

For systemd, use `MemoryMax=2G` in the service unit and the equivalent
`PIVOT_WORKER_MEMORY_HARD_LIMIT_BYTES` value in its environment file. Do not
use an unlimited DuckDB setting to bypass the worker envelope.

## Release evidence

The ordinary benchmark remains small. Run the opt-in deterministic pressure
workload in the target worker/container profile and retain its JSON output:

```bash
python scripts/benchmark_pivot_runtime.py --memory-workload \
  --rows 500000 --concurrent-requests 4 --json > memory-500k.json
python scripts/benchmark_pivot_runtime.py --memory-workload \
  --rows 1000000 --concurrent-requests 4 --max-rss-bytes 2147483648 --json > memory-1m.json
```

The report includes latency, admitted/rejected work (including local account
rejections), throughput, current RSS, and peak RSS. A non-zero exit means the
requested RSS ceiling was exceeded or the workload failed to demonstrate an
admission rejection; it does not claim that application-accounted bytes equal
total native process memory. Keep the
JSON alongside the exact image/tag, deployment limits, and admin health
snapshot for release review.

## JavaScript type-checking coverage

`npm run typecheck` runs the TypeScript project and the strict `checkJs`
project across the entire `serverside_pivot/src/lib` tree. All 142 JavaScript
source files and 29 TypeScript/declaration files under
`serverside_pivot/src/lib` are strictly checked (`allowJs: true`,
`checkJs: true`, `strict: true`, `noEmit: true`), leaving **0 unchecked
JavaScript files**.

Run `npm run typecheck:js` from `serverside_pivot` to verify full-tree
JavaScript coverage. `scripts/verify_checked_js_gate.mjs` confirms that every
`.js` file under `src/lib` is included in the compiler program, rejects any
`@ts-nocheck` suppression, and executes an in-memory negative probe that must
be rejected with TS2322. Both CI and release run `npm run build`, whose first
step is `typecheck`.

## Export contract and release qualification

The public host contract is deliberately narrower than the runtime protocol:

- Dash, React, and Streamlit host downloads are **CSV and XLSX**. XLSX is the
  default when an existing export command omits a format.
- Clipboard delivery is **TSV and HTML**. Copy-current-table preserves the
  active filter, sorting, expansion, layout, and visible column order; copy-all
  records includes the complete matching hierarchy. Both include headers.
- The runtime/API export service supports CSV, TSV, HTML, and XLSX (with the
  legacy `xls` request treated as XLSX). The host menu does not advertise TSV
  or HTML as file downloads.

Every host uses the server-owned row and byte limits. `PIVOT_EXPORT_MAX_ROWS`
rejects a request before materialization when its row count is too large, and
`PIVOT_EXPORT_MAX_BYTES` rejects an encoded document that exceeds the byte
budget. A rejected export returns the stable `Export limit exceeded` error and
must leave no completed or partial download behind.

A whole-table export is also refused for the reasons below. The export dialog
says why, and `/v1/runtime` answers with status `error` and the code in
`payload.code`:

- `export_unsupported_calculation`: the pivot has a formula, or a calculated
  value such as a percentage of the total.
- `export_unsupported_layout`: the value fields are on rows, the view is a
  report without a field in columns, or the backend cannot page the export.
- `export_too_many_columns`: the pivot has more than 256 columns.
- `export_layout_changed`: the pivot changed during the export. Export again.

Run the release-equivalent browser qualification from a clean build with:

```bash
python scripts/certify_flagship.py --export-qualification
```

The command runs isolated `normal` and `constrained` phases for Dash, React,
and Streamlit. It fails closed on unavailable browser tooling, skipped or
failed cases, missing host evidence, a limit bypass, or any completed/partial
file after rejection. The publication directory contains the sanitized
`export-qualification.json` manifest, phase JUnit summaries, host screenshots,
browser/network evidence, parsed document summaries, and downloads. Evidence
contains no cell values, credentials, tokens, or backend exception text. Keep
the manifest with the exact wheel, frontend build, image/tag, and deployment
record used for the release; this browser qualification does not replace
operator-owned TLS, identity, recovery, or penetration-test evidence.
