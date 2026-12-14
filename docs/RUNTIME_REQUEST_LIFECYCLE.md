# Runtime Request Lifecycle

This is the contract for server-side viewport, structural, chart, analysis, and detail requests.

## Identity

Every profiled runtime request should carry these identifiers end to end:

- `requestId`: unique browser-generated request id for correlating client queue, Dash callback, runtime service, and adapter profile entries.
- `sessionId`: browser tab/session id.
- `clientInstance`: component instance id, so two grids in one session do not supersede each other.
- `stateEpoch`: structural data/view epoch. Field/filter/grouping changes advance it.
- `windowSeq`: viewport request sequence inside the epoch.
- `abortGeneration`: hard-reset generation. Older generations are rejected.
- `cacheKey`: client row-cache key for the structural view that emitted the request.
- `adapter.responseCacheKey`: adapter-local response-window cache key for the exact row/column/expansion window.

## Lanes

`RuntimeRequestCoordinator.active_request_key()` maps requests to server cancellation lanes:

- `data`: viewport and structural data refreshes.
- `chart`: chart requests.
- `analysis` allows concurrent time, aggregate, history, and position lookups.
- `None`: export, drill, update, and other operations that must not be superseded as viewport work.

The key is `(sessionId, clientInstance, lifecycleLane)`. Component instances are isolated. Grid and chart requests supersede earlier requests in their own lane. Analysis reads share the grid's `stateEpoch` and `abortGeneration` without advancing `windowSeq`. An analysis read may precede the structural request for a new epoch. The server rejects older generations at registration and again before delivery. A newer generation also cancels outstanding analysis tasks for that instance on the same worker.

On a new epoch, a chart request initializes only the chart sequence.
Unused sequences start at `-1` internally so the first request can use
sequence zero even if the previous epoch had a high grid sequence. A grid request that starts a new epoch likewise resets
the chart sequence. Both local and Redis gates enforce this rule.

## Registration And Freshness

`RuntimeRequestCoordinator.register_request()` is the first server gate for non-export requests. It delegates to `SessionRequestGate` and rejects requests that are already older than the current `(stateEpoch, abortGeneration, windowSeq)` for the same session/client/intent.

After backend execution, `RuntimeRequestCoordinator.response_is_current()` is checked again. A response that was current when started can still become stale if a newer epoch/window/generation was registered while it was running.

## In-Process Cancellation

Before data execution, `PivotRuntimeService` calls `replace_active_request_task()`. For the data and chart lanes, a newer task in the same `(sessionId, clientInstance, lane)` cancels the older in-process task. If the older task receives `CancelledError` and `consume_superseded_cancel()` returns true, the service returns `status="stale"` instead of surfacing cancellation as an error.

## Cache Ownership

Client row-block scheduling remains in `useServerSideRowModel.js`; adapter response-window, row-block, grand-total, pivot-catalog, center-column, prefetch, lock, and generation state are owned by `AdapterViewportCache`.

The runtime service is the boundary between those caches. It must profile both the client `cacheKey` and the adapter `responseCacheKey` so stale-row or duplicate-request bugs can be traced across the boundary.

## Profiling Contract

When profiling is enabled, `profile.request` must include:

- `requestId`
- `sessionId`
- `clientInstance`
- `stateEpoch`
- `windowSeq`
- `abortGeneration`
- `cacheKey`
- `lifecycleLane`
- `cancellationOutcome`

`cancellationOutcome` values:

- `not_cancelled`: request was not rejected or superseded by the runtime lifecycle.
- `stale_registration_rejected`: the server gate rejected the request before backend execution.
- `superseded_cancelled`: a newer request superseded the task or invalidated its analysis generation.
- `stale_response_dropped`: backend work completed, but the response failed the final freshness check.

When adapter profiling is present, `profile.adapter.responseCacheKey` and `profile.adapter.cacheGeneration` must also be present.
