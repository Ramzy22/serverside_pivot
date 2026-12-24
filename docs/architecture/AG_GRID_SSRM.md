# AG Grid Server-Side Row Model

The adapter serves AG Grid Enterprise 36.2, 36.3 and 37.0 from the same pivot runtime as the other hosts.
Install `serverside-pivot[api]` and register the routes on your FastAPI app. Supply your
existing runtime service, user dependency and dataset authorizer. Access defaults to denied.
The user object needs an `id`, one `role` and an `attributes` dictionary, as in
`pivot_engine.security.User`. Each table's policy needs a `rowSecurity` entry; use
`{"mode": "global"}` when every allowed user may see every row.

```python
from pivot_engine import SsrmOptions, register_ssrm_api

register_ssrm_api(
    app,
    lambda: service,
    current_user_dependency=current_user,
    dataset_authorizer=authorizer,
    options=SsrmOptions(
        record_keys={"sales": ("order_id",)},
        column_fields={"sales": {"revenue": "amount"}},
    ),
)
```

## Connect the grid

For a `sales` dataset with a unique `order_id`, a `region` and an `amount`, use these
grid options after registering the AG Grid Enterprise modules.

```js
const gridOptions = {
  rowModelType: 'serverSide',
  getRowId: p => p.data.__ssrmId,
  columnDefs: [
    {
      field: 'region', rowGroup: true, hide: true,
      valueFormatter: p => (p.data?.__ssrmLabels ? p.data.__ssrmLabels.region ?? '(Blank)' : p.value),
    },
    { field: 'amount', colId: 'revenue', aggFunc: 'sum' },
  ],
  serverSideDatasource: {
    async getRows(params) {
      try {
        const response = await fetch('/v1/ssrm/sales/rows', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(params.request),
        })
        if (!response.ok) return params.fail()
        params.success(await response.json())
      } catch {
        params.fail()
      }
    },
  },
}
```

- Send `datasetParameters` alongside the request fields on both endpoints for a parameterized dataset.
- For Set Filters, POST `{field, filterModel}` to `/v1/ssrm/sales/filter-values` and pass the
  response's `values` to the filter callback. Include any custom column IDs in the dataset's
  `column_fields` mapping because this request has no column definitions.
- Keep the group's typed key in its field. Use `__ssrmLabels` for display so blanks, dates and
  large numbers route to the correct children. Decimals and integers outside JavaScript's safe
  range arrive as strings. Without `record_keys`, record IDs depend on position and may change
  after sorting, filtering or refreshing.
- For pivot mode, match `serverSidePivotResultFieldSeparator` to `pivot_result_field_separator`
  (default `_`). Choose a separator absent from pivot labels and value IDs. The default limit
  is 2,000 pivot members. Conflicting fields and invalid requests return HTTP 422.
- A dataset that the policy allows but the server has not loaded returns HTTP 422 with the code
  `ssrm_unknown_dataset`. Load or register it before the first request.

## How paging works

Each `groupKeys` path selects one parent. The requested row range and `rowCount` apply to
its immediate children. Expanding another branch leaves the page unchanged. On the level
tier, the sibling index stores each node's position under its parent for the current sort.
The index can grow as parents are loaded. Below the last grouping level, the adapter pages
through filtered and sorted records.

See the [reference backend](../../scripts/ssrm_reference_backend.py) and
[grid example](../../scripts/ssrm_contract_page.html) for a working pair. Run
`python scripts/certify_ssrm_reference.py` with the reference grid dependencies and Chrome installed
to compare the adapter with the reference processor.
