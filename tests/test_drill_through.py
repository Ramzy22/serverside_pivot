"""
Tests for the /api/drill-through REST endpoint (DRILL-03 through DRILL-06).
They use the Dash test client (app.server.test_client()) to hit the endpoint directly.

Coverage:
  DRILL-03 - /api/drill-through endpoint accessible via HTTP GET
  DRILL-04 - Server-side pagination (page/page_size params)
  DRILL-05 - sort_col/sort_dir and filter params applied
  DRILL-06 - Pivot coordinate filters (row_path / row_fields) applied by DuckDB
"""
import datetime as dt
import sys
import os
from decimal import Decimal

# The conftest.py at the repo root already inserts pivot_engine/ onto sys.path.
# For the Dash app, we also need dash_presentation/ on the path.
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'dash_presentation')))

import pytest
import pyarrow as pa
import pyarrow.compute as pc


DRILL_TABLE = "nasdaq_trader_demo_history"
ROOT_FIELD = "desk"
ROOT_VALUE = "Consumer Tactical"
CHILD_FIELD = "strategy"
CHILD_VALUE = "Event Driven"
SORT_FIELD = "day_pnl"
TEXT_FILTER = "TSLA"


# ---------------------------------------------------------------------------
# Fixture: Flask test client backed by deterministic in-memory Arrow data
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def client():
    """Exercise the real route and controller without optional demo files."""
    import app as app_module

    table = pa.table({
        'desk': [ROOT_VALUE] * 12 + ['Other Desk', 'Other Desk'],
        'strategy': [CHILD_VALUE] * 6 + ['Momentum'] * 6 + [CHILD_VALUE, 'Momentum'],
        'day_pnl': [30, -20, 100, 10, -50, 70, 0, 40, 90, 20, 60, 80, 500, -500],
        'symbol': ['TSLA', 'AAPL', 'MSFT', 'NVDA', 'AMZN', 'META',
                   'TSLA', 'GOOG', 'IBM', 'ORCL', 'TSLA', 'INTC', 'TSLA', 'AMD'],
    })

    def load_test_data(adapter):
        adapter.controller.load_data_from_arrow(DRILL_TABLE, table)
        assert table.filter(pc.equal(table[ROOT_FIELD], ROOT_VALUE)).num_rows >= 11

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(app_module, '_adapter', None)
        patch.setattr(app_module, 'load_initial_data', load_test_data)
        patch.setitem(app_module.app.server.config, 'TESTING', True)
        adapter = app_module.get_adapter()
        try:
            with app_module.app.server.test_client() as c:
                yield c
        finally:
            adapter.controller.close()


# ---------------------------------------------------------------------------
# DRILL-03: Endpoint returns HTTP 200 with a "rows" key
# ---------------------------------------------------------------------------

def test_endpoint_returns_rows(client):
    """GET /api/drill-through returns the requested root rows."""
    resp = client.get(
        "/api/drill-through",
        query_string={
            "table": DRILL_TABLE,
            "row_path": ROOT_VALUE,
            "row_fields": ROOT_FIELD,
            "page": 0,
            "page_size": 10,
        },
    )
    assert resp.status_code == 200, (
        f"Expected 200, got {resp.status_code}. "
        "Route /api/drill-through must return successfully."
    )
    data = resp.get_json()
    assert data is not None, "Response body is not JSON"
    assert 'rows' in data, f"'rows' key missing from response: {data.keys()}"
    assert isinstance(data['rows'], list), f"'rows' should be a list, got {type(data['rows'])}"
    assert len(data['rows']) == 10
    assert all(row[ROOT_FIELD] == ROOT_VALUE for row in data['rows'])


# ---------------------------------------------------------------------------
# DRILL-04: Pagination — page=0 and page=1 return non-overlapping row sets
# ---------------------------------------------------------------------------

def test_pagination(client):
    """Sorted five-row pages contain the expected non-overlapping records."""
    page_size = 5
    resp0 = client.get(
        "/api/drill-through",
        query_string={
            "table": DRILL_TABLE,
            "row_path": ROOT_VALUE,
            "row_fields": ROOT_FIELD,
            "page": 0,
            "page_size": page_size,
            "sort_col": SORT_FIELD,
            "sort_dir": "asc",
        },
    )
    resp1 = client.get(
        "/api/drill-through",
        query_string={
            "table": DRILL_TABLE,
            "row_path": ROOT_VALUE,
            "row_fields": ROOT_FIELD,
            "page": 1,
            "page_size": page_size,
            "sort_col": SORT_FIELD,
            "sort_dir": "asc",
        },
    )
    assert resp0.status_code == 200, f"page=0 got {resp0.status_code}"
    assert resp1.status_code == 200, f"page=1 got {resp1.status_code}"

    rows0 = resp0.get_json()['rows']
    rows1 = resp1.get_json()['rows']

    assert len(rows0) <= page_size, f"page 0 returned {len(rows0)} rows > page_size {page_size}"
    assert len(rows1) <= page_size, f"page 1 returned {len(rows1)} rows > page_size {page_size}"

    # Pages must be non-overlapping (at least one field value differs between pages)
    assert rows0 != rows1, (
        "page=0 and page=1 returned identical rows — pagination is not working"
    )
    assert [row[SORT_FIELD] for row in rows0] == [-50, -20, 0, 10, 20]
    assert [row[SORT_FIELD] for row in rows1] == [30, 40, 60, 70, 80]


# ---------------------------------------------------------------------------
# DRILL-05: sort_col / sort_dir and text filter params accepted
# ---------------------------------------------------------------------------

def test_sort_and_filter(client):
    """Sorting orders the root rows; text filtering returns every TSLA row."""
    # Check exact descending values so ignoring or reversing the sort fails.
    resp_sort = client.get(
        "/api/drill-through",
        query_string={
            "table": DRILL_TABLE,
            "row_path": ROOT_VALUE,
            "row_fields": ROOT_FIELD,
            "sort_col": SORT_FIELD,
            "sort_dir": "desc",
            "page": 0,
            "page_size": 10,
        },
    )
    assert resp_sort.status_code == 200, f"sort request got {resp_sort.status_code}"
    sort_rows = resp_sort.get_json()['rows']
    assert isinstance(sort_rows, list), "'rows' must be a list"
    assert [row[SORT_FIELD] for row in sort_rows] == [100, 90, 80, 70, 60, 40, 30, 20, 10, 0]

    # Filter check: filter=TSLA should return rows containing "TSLA"
    resp_filter = client.get(
        "/api/drill-through",
        query_string={
            "table": DRILL_TABLE,
            "row_path": "",
            "row_fields": ROOT_FIELD,
            "filter": TEXT_FILTER,
            "page": 0,
            "page_size": 10,
        },
    )
    assert resp_filter.status_code == 200, f"filter request got {resp_filter.status_code}"
    filter_rows = resp_filter.get_json()['rows']
    assert isinstance(filter_rows, list), "'rows' must be a list"
    assert len(filter_rows) == 4
    assert all(row['symbol'] == TEXT_FILTER for row in filter_rows)
    assert sorted(row[SORT_FIELD] for row in filter_rows) == [0, 30, 60, 500]


# ---------------------------------------------------------------------------
# DRILL-06: Pivot coordinate filters applied — row_path / row_fields
# ---------------------------------------------------------------------------

def test_coordinate_filters(client):
    """Passing row_path with two field values returns exactly matching rows."""
    resp = client.get(
        "/api/drill-through",
        query_string={
            "table": DRILL_TABLE,
            "row_path": f"{ROOT_VALUE}|||{CHILD_VALUE}",
            "row_fields": f"{ROOT_FIELD},{CHILD_FIELD}",
            "page": 0,
            "page_size": 20,
        },
    )
    assert resp.status_code == 200, f"coordinate filter request got {resp.status_code}"
    rows = resp.get_json()['rows']
    assert isinstance(rows, list), "'rows' must be a list"
    assert sorted(row[SORT_FIELD] for row in rows) == [-50, -20, 10, 30, 70, 100]
    for row in rows:
        assert row.get(ROOT_FIELD) == ROOT_VALUE, (
            f"Expected {ROOT_FIELD}={ROOT_VALUE!r}, got {row.get(ROOT_FIELD)} in row {row}"
        )
        assert row.get(CHILD_FIELD) == CHILD_VALUE, (
            f"Expected {CHILD_FIELD}={CHILD_VALUE!r}, got {row.get(CHILD_FIELD)} in row {row}"
        )


# ---------------------------------------------------------------------------
# DRILL-04 (extended): total_rows count in response
# ---------------------------------------------------------------------------

def test_total_rows_count_in_response(client):
    """The total counts all root matches, including those beyond this page."""
    resp = client.get(
        "/api/drill-through",
        query_string={
            "table": DRILL_TABLE,
            "row_path": ROOT_VALUE,
            "row_fields": ROOT_FIELD,
            "page": 0,
            "page_size": 10,
        },
    )
    assert resp.status_code == 200, f"Got {resp.status_code}"
    data = resp.get_json()
    assert 'total_rows' in data, (
        f"'total_rows' key missing from response: {list(data.keys())}"
    )
    assert isinstance(data['total_rows'], int), (
        f"'total_rows' should be an int, got {type(data['total_rows'])}"
    )
    assert data['total_rows'] >= len(data.get('rows', [])), (
        f"total_rows ({data['total_rows']}) < len(rows) ({len(data.get('rows', []))})"
    )
    assert data['total_rows'] == 12


# ---------------------------------------------------------------------------
# Row identity: a request never returns the records of another row
# ---------------------------------------------------------------------------

_LABELS = [None, "", "null", "X", "A|||B", "0"]


@pytest.fixture(scope="module")
def drill():
    from dash import Dash, html
    from pivot_engine import create_tanstack_adapter, register_pivot_app
    from pivot_engine.core.identity import CanonicalPathCodec

    adapter = create_tanstack_adapter(backend_uri=":memory:drill_route_identity")
    adapter.controller.load_data_from_arrow("trades", pa.table({
        "region": ["A"] * 6 + ["B"] * 6,
        "desk": _LABELS * 2,
        "lot size": pa.array([0, 1, 2, None, 0, 1] * 2, pa.int64()),
        "order_id": list(range(12)),
    }))
    app = Dash("drill_route_identity")
    app.layout = html.Div()
    register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="drill-identity", dev_unauthenticated=True)

    def request(fields, *, key=None, path=None):
        query = {"table": "trades", "row_fields": ",".join(fields)}
        if key is not None:
            query["row_key"] = key if isinstance(key, str) else CanonicalPathCodec.encode(key)
        if path is not None:
            query["row_path"] = path
        response = http.get("/api/drill-through", query_string=query)
        body = response.get_json()
        if response.status_code != 200:
            assert "rows" not in body
            return response.status_code, body["code"]
        return 200, sorted(row["order_id"] for row in body["rows"])

    with app.server.test_client() as http:
        yield request
    adapter.controller.close()


def test_a_row_key_returns_only_its_own_row(drill):
    for index, label in enumerate(_LABELS):
        assert drill(["region", "desk"], key=["A", label]) == (200, [index]), label
        assert drill(["region", "desk"], key=["A", label], path=f"A|||{label or ''}") == (200, [index]), label
        assert drill(["desk"], key=[label]) == (200, [index, index + 6]), label
    assert drill(["region", "lot size"], key=["A", 0]) == (200, [0, 4])
    assert drill(["region", "lot size"], key=["A", None]) == (200, [3])
    assert drill(["region", "desk", "lot size"], key=["B", None, 0]) == (200, [6])


def test_the_escaped_grid_id_is_a_row_key(drill):
    from urllib.parse import quote

    assert drill(["region", "desk"], key="@pivot-path:" + quote('["A",null]')) == (200, [0])
    assert drill(["region", "desk"], key="@pivot-path:" + quote('["A",""]')) == (200, [1])
    assert drill(["region", "desk"], key="@pivot-path:broken") == (400, "invalid_row_key")


def test_plain_paths_still_work_without_a_key(drill):
    assert drill(["region", "desk"], path="A|||X") == (200, [3])
    assert drill(["region", "desk"], path="A") == (200, list(range(6)))
    assert drill([]) == (200, list(range(12)))
    assert drill(["region", "lot size"], path="A|||1") == (200, [1, 5])


@pytest.mark.parametrize("path", ["A|||", "|||X", "A|||X|||Y", "A|||A|||B"])
def test_a_path_that_cannot_name_one_row_is_refused(drill, path):
    assert drill(["region", "desk"], path=path) == (400, "ambiguous_row_path")


@pytest.mark.parametrize(("fields", "key", "path"), [
    (["region", "desk"], "not json", None),
    (["region", "desk"], "5", None),
    (["region", "desk"], '["A","X"]', None),      # members that are not typed
    (["region", "desk"], ["A", "X"], "B|||X"),    # another row's path
    (["region", "desk"], ["A", None], "A|||X"),
    (["region", "desk"], ["A", "X"], "A"),        # the parent's path
    ([], ["A"], None),                            # no fields to apply the key to
    (["region", "lot size"], ["A", 0], "B|||0"),  # contradicted, though the key has a number
    (["region", "lot size"], ["A", 0], "A|||1"),
    (["region", "lot size"], ["A", 0], "A|||"),
])
def test_a_malformed_or_contradicted_key_is_refused(drill, fields, key, path):
    assert drill(fields, key=key, path=path) == (400, "invalid_row_key")


@pytest.mark.parametrize(("fields", "key", "path"), [
    (["region", "desk"], ["A"], None),            # fewer members than fields
    (["region"], ["A", "X"], None),               # more members than fields
    (["region", "desk"], "[]", None),             # the grand total is not a row of these fields
    (["region", "desk"], ["A", 0], None),         # the number 0, but desk is text
    (["region", "lot size"], ["A", "0"], None),   # the text "0", but lot size is a number
    (["region", "no such field"], None, "A|||X"),
])
def test_a_request_that_does_not_fit_the_dataset_is_refused(drill, fields, key, path):
    assert drill(fields, key=key, path=path) == (400, "invalid_drill_request")


@pytest.mark.parametrize(("member", "spellings", "others"), [
    (1, ["1", "1.0"], ["2", "", "null", "one"]),
    (1.5, ["1.5", "1.50"], ["1", "nan"]),
    (Decimal("1.10"), ["1.10", "1.1"], ["1.11", "sNaN"]),
    (2**53 + 1, ["9007199254740993"], ["9007199254740992"]),
    (True, ["True", "true"], ["false", "1"]),
    (dt.date(2025, 1, 2), ["2025-01-02"], ["2025-01-03", "2"]),
    (dt.datetime(2025, 1, 2, 3, 4), ["2025-01-02T03:04:00", "2025-01-02 03:04:00"], ["2025-01-02T03:05:00", "x"]),
    (None, ["", "null"], ["None", "0"]),
])
def test_a_display_path_is_compared_with_the_typed_key(member, spellings, others):
    from pivot_engine.transport.core_bridge import row_key_shows

    for text in spellings:
        assert row_key_shows(["A", member, "Z"], f"A|||{text}|||Z"), text
    for text in others:
        assert not row_key_shows(["A", member, "Z"], f"A|||{text}|||Z"), text
        assert not row_key_shows(["A", member], f"B|||{text}"), text


def test_a_deep_path_of_nulls_is_validated_without_listing_every_spelling():
    import tracemalloc

    from pivot_engine.transport.core_bridge import row_key_shows

    depth = 400  # 2 ** 400 combinations of "" and "null"
    tracemalloc.start()
    try:
        assert row_key_shows([None] * depth, "|||".join(["", "null"] * (depth // 2)))
        assert not row_key_shows([None] * depth, "|||".join(["", "null"] * (depth // 2)) + "x")
        assert row_key_shows(["|||"] * depth, "|||".join(["|||"] * depth))
        assert tracemalloc.get_traced_memory()[1] < 1_000_000
    finally:
        tracemalloc.stop()
