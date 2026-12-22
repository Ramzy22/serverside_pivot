# Public API

This page lists what you can rely on when you upgrade ServerSide Pivot. Anything not listed is private and may change in any release, even if Python lets you import it.

`tests/contract` records this contract. CI and the release workflow compare the built packages with the latest published release and refuse a change that this policy does not allow.

## Versioning policy

| Release | What may change |
| :-- | :-- |
| Patch: 0.4.4 → 0.4.5 | Bug fixes, performance and internal changes. Nothing on this page is removed, renamed or made stricter. |
| Minor: 0.4.x → 0.5.0 | New APIs, optional parameters, props and response fields. Deprecations. |
| Major: 1.x → 2.0 | Removal of deprecated APIs and intentional breaking changes. |

**Breaking changes before 1.0.** A 0.x release may break this contract only when the minor number changes, never in a patch. The API must have been deprecated in an earlier minor release, and the changelog must have a **Breaking** upgrade note saying what to change. A security or wrong-result fix may skip the deprecation period, but not the upgrade note.

| Change | Counts as |
| :-- | :-- |
| New export, optional parameter, optional prop or response field | Compatible |
| New optional request field | Compatible |
| Different default value or prop type, or a new parameter beside `**kwargs` | Reviewed case by case |
| Removed or renamed export, parameter, prop, field or route | Breaking |
| New required parameter or request field | Breaking |
| An ordinary parameter in place of `*args` or `**kwargs` | Breaking |
| Different type, value or order in an answer to the same request | Breaking, unless the old answer was wrong |

An addition may ship in a patch when it is part of a fix. It then needs a written reason in `tests/contract/accepted_changes.json`, like every change that is reviewed or breaking.

Write clients that ignore response fields they do not know, because new ones can appear in a minor release.

## Python

Public names are those in `__all__` of these modules, with their parameters, defaults, constructors, dataclass fields and enum values:

- `pivot_engine`
- `pivot_engine.runtime`
- `pivot_engine.complete_rest_api`: `create_complete_api`, `create_realtime_api` and their classes

Only these methods of public classes are part of the contract:

- `TanStackPivotAdapter.load_data`, `TanStackPivotAdapter.push_stream_changes`
- `ScalablePivotController.load_data_from_arrow`, `ScalablePivotController.register_ibis_table`, `ScalablePivotController.register_oracle_table`, `ScalablePivotController.register_sql_dataset`, `ScalablePivotController.close`
- `PivotRuntimeService.process`, `PivotRuntimeService.process_async`
- `CompletePivotAPI.get_app`, `RealTimePivotAPI.get_app`

**Older import paths** still resolve to the same objects. Use the modules above in new code.

- `pivot_engine.transport` and `pivot_engine.transport.contracts`: the TanStack request, response and operation types
- `pivot_engine.tanstack_adapter`: the same types, `TanStackPivotAdapter` and `create_tanstack_adapter`
- `pivot_engine.transport.ssrm`: `SsrmOptions` and `SsrmRequestError`

**Deprecated:** `safe_int`, `RuntimeRequestCoordinator` and `RuntimeRequestLifecycle` in `pivot_engine.runtime` are internal helpers that were exported by mistake. They may leave `__all__` in a later minor release.

## Dash

`DashTanstackPivot` from `serverside_pivot`, with its prop names and types. `cellUpdate` and `cellUpdates` are deprecated and ignored.

## Streamlit

`streamlit_serverside_pivot` exports:

| Function | Returns |
| :-- | :-- |
| `st_serverside_pivot(adapter, table, *, key, ...)` | The Streamlit component result. With `on_view_state_change`, it carries `view_state`. |
| `pivot_workspace(table, *, runtime_endpoint, ...)` | The same, for a runtime API hosted elsewhere |
| `pivot_routes()` | The list of routes for `st.App(..., routes=...)` |

Extra keyword arguments are the React workspace's props.

## React

The exports and types of `serverside_pivot` and `serverside_pivot/react` on npm. CI compiles and runs [a small TypeScript application](../tests/contract/react_consumer/src/consumer.tsx) against the packed package.

## HTTP

| Route | Purpose |
| :-- | :-- |
| `POST /v1/runtime` | Pivot Runtime Protocol V1 |
| `GET /v1/runtime/payload/{token}` | Large results and finished exports |
| `POST /v1/runtime/subscription` | Live-update commands |
| `POST /v1/runtime/stream` | Live updates over SSE |
| `POST /v1/ssrm/{table}/rows` | AG Grid rows |
| `POST /v1/ssrm/{table}/filter-values` | AG Grid Set Filter values |
| `GET /health` | Health check |
| `WS /ws/pivot/{connection_id}` | Row change events |
| `GET /api/drill-through` | Source rows, on a Dash server |

You can change the `/v1/runtime` and `/v1/ssrm` prefixes when you register the routes.

**Protocol V1** is defined by [the request schema](../serverside_pivot/pivot_engine/pivot_engine/runtime/runtime-contract.schema.json) and [the response schema](../serverside_pivot/pivot_engine/pivot_engine/runtime/runtime-response.schema.json).

**Not stable yet:** the contents of live-update frames, which have no schema, and the packaged API's `/pivot/*`, `/admin/*`, `/metrics` and `/_serverside_pivot/*` routes. They work, but may change in any release.

## AG Grid SSRM adapter

The adapter answers AG Grid Enterprise 36.2 requests. [Its guide](architecture/AG_GRID_SSRM.md) covers setup. The contract covers behavior as well as the routes:

- **Request:** AG Grid's `IServerSideGetRowsRequest`, plus the optional `datasetParameters`.
- **Response:** `rowData`, `rowCount`, `grandTotalData` and `pivotResultFields`. Each row has `__ssrmId`, and group rows have `__ssrmLabels`.
- **Semantics:** text, number, date, set and multi filters, sorting, grouping, the `sum`, `min`, `max`, `count` and `avg` aggregations, and paging. `rowCount` is the exact number of rows at the requested level.
- **Values:** decimals, and integers outside JavaScript's safe range, are sent as exact text.
- **Errors:** a JSON body with `code` and `message`. Codes and statuses are stable; the message text is not.

| Status | When |
| :-- | :-- |
| 403 | `authorization_denied` |
| 422 | An invalid or unsupported request, such as `ssrm_invalid_request`, `ssrm_unknown_column` or `ssrm_unsupported_filter` |
| 503 | The server is busy or the database is unavailable |
| 504 | The query timed out |

## Identifying a row

A typed row key identifies one pivot row. It keeps NULL, an empty label, the text `null` and a label containing `|||` apart. A display path (`row_path`, `rowPath`) is a legacy convenience and cannot tell them apart. Send the row's key whenever you have it. If a V1 request sends both, the key decides.

`GET /api/drill-through` takes `row_key` with `row_fields`. It answers 400 instead of guessing:

| `code` | Meaning |
| :-- | :-- |
| `invalid_row_key` | The key is malformed, has no `row_fields`, or contradicts `row_path` |
| `ambiguous_row_path` | Without a key, the path has an empty part or more parts than `row_fields` |
| `invalid_drill_request` | The fields or values do not match the dataset |

An empty `row_path` means every row. To drill into a single-level NULL or empty label, send its key.
