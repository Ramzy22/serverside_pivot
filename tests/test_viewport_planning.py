"""Behavior shared by the viewport adapter and the semantic bridge."""
import asyncio
from types import SimpleNamespace

import ibis

from pivot_engine.core.frame import DEPTH
from pivot_engine.core.ir import Window
from pivot_engine.tanstack_adapter import TanStackPivotAdapter
from pivot_engine.transport import core_bridge
from pivot_engine.transport.contracts import TanStackOperation, TanStackRequest, TanStackResponse
from pivot_engine.types.pivot_spec import Measure, PivotSpec


def test_schema_cache_can_serve_data_only_without_losing_schema():
    adapter = TanStackPivotAdapter(SimpleNamespace())
    request = TanStackRequest(TanStackOperation.GET_DATA, "t", [], {}, [], ["r"], [])
    key = adapter._response_window_cache_key(request, 2, 3, None, 0, None, True, False, None)
    schema = {"total_center_cols": 1, "columns": []}
    adapter._store_window_response(key, TanStackResponse([{"r": "A"}], [], col_schema=schema))

    def read(needs_schema):
        return asyncio.run(adapter.handle_virtual_scroll_request(
            request, 2, 3, needs_col_schema=needs_schema, _allow_prefetch=False, profiling=True,
        ))

    data = read(False)
    assert data.col_schema is None
    assert data.profile["adapter"]["path"] == "response_cache_hit"
    data.data[0]["r"] = "changed"
    original = read(True)
    assert original.col_schema == schema
    assert original.data == [{"r": "A"}]


def test_projected_color_bounds_exclude_total_and_flag_nan():
    spec = PivotSpec(table="t", rows=["r"], measures=[Measure(field="v", agg="sum", alias="sales")])
    query = core_bridge.spec_to_query(spec, True, ibis.schema({"r": "string", "v": "float64"}))
    rows, stats, has_nan = core_bridge._legacy_rows_and_color_stats(
        {DEPTH: [0, 1, 1, 1], "r": [None, "A", "B", "C"], "sales": [999, -5, 4, float("nan")]},
        query, [("display", "sales")],
    )
    assert rows[0]["_rowKey"] == "[]"
    assert rows[1]["display"] == -5
    assert stats["byCol"]["display"] == {"min": -5, "max": 4}
    assert has_nan


def test_window_offsets_only_skip_preorder_total():
    from pivot_engine.transport.core_planning import plan_window

    assert plan_window(2, 4, "before") == Window(3, 3)
    assert plan_window(2, 4, "after") == Window(2, 3)
    assert plan_window(2, None, "none") == Window(2, None)


def test_tabular_footer_plan_expands_all_despite_collapse():
    from pivot_engine.viewport_plan import hierarchy_paths

    overrides = [["__ALL__"], ["__COLLAPSED__", "A"]]
    assert hierarchy_paths(overrides, "after") == [["__ALL__"]]
    assert hierarchy_paths(overrides, "before") == [["__ALL__"], ["__COLLAPSED__", "A"]]
    assert hierarchy_paths(True, "before") == [["__ALL__"]]


def test_hidden_axis_sort_does_not_change_visible_row_order():
    spec = PivotSpec(
        table="t", rows=["r"], measures=[Measure(field="v", agg="sum", alias="sales")],
        sort=[{"field": "inactive_axis", "sortKeyField": "__sortkey__inactive_axis"},
              {"field": "r", "order": "desc"}],
    )
    query = core_bridge.spec_to_query(spec, True, ibis.schema({"r": "string", "v": "float64"}))
    assert len(query.sort) == 1
    assert query.sort[0].field == "r"
    assert query.sort[0].desc
