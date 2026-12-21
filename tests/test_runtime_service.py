import asyncio
import csv
from dataclasses import replace
import io
import os
import zipfile
import sys
import xml.etree.ElementTree as ET

import pyarrow as pa
import pytest

sys.path.append(os.getcwd())
sys.path.append(os.path.join(os.getcwd(), "pivot_engine"))

from pivot_engine import create_tanstack_adapter
from pivot_engine.runtime import PivotRequestContext, PivotRuntimeService, PivotViewState, SessionRequestGate
from pivot_engine.backends.execution import QueryTimeoutError
from pivot_engine.tanstack_adapter import TanStackResponse


def _make_adapter():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "region": ["North", "North", "South", "South"],
            "country": ["USA", "Canada", "Brazil", "Chile"],
            "sales": [100, 80, 120, 70],
            "cost": [10, 8, 12, 7],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    return adapter


def test_concurrent_analysis_reads_cancel_only_when_the_grid_generation_changes():
    from pivot_engine.runtime.request_coordinator import RuntimeRequestCoordinator

    async def exercise():
        coordinator = RuntimeRequestCoordinator()
        context = PivotRequestContext(table="sales", intent="analysis", state_epoch=2, abort_generation=3)

        async def read():
            assert coordinator.replace_active_request_task(context)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                assert coordinator.consume_superseded_cancel()
            finally:
                coordinator.release_active_request_task(context)

        pending = [asyncio.create_task(read()) for _ in range(2)]
        await asyncio.sleep(0)
        grid = replace(context, intent="viewport", window_seq=20)
        assert coordinator.replace_active_request_task(grid)
        await asyncio.sleep(0)
        assert all(not task.done() for task in pending)
        assert coordinator.replace_active_request_task(replace(grid, abort_generation=4))
        await asyncio.wait_for(asyncio.gather(*pending), timeout=2)
        coordinator.release_active_request_task(grid)
        assert not coordinator._analysis_tasks

    asyncio.run(exercise())


@pytest.mark.parametrize("layout,subtotals", [(None, True), ("tabular", True), ("tabular", False)])
def test_location_matches_visible_order_and_does_not_pollute_viewport(layout, subtotals):
    adapter = _make_adapter()
    service = PivotRuntimeService(lambda: adapter)
    state = PivotViewState(row_fields=["region", "country"], val_configs=[{"field": "sales", "agg": "sum"}],
                           layout_mode=layout, show_subtotals=subtotals,
                           expanded=True, sorting=[{"id": "sales_sum", "desc": True}])
    context = PivotRequestContext(table="sales_data", viewport_active=True, end_row=10, intent="analysis")
    try:
        visible = service.process(state, context)
        assert visible.status == "data", visible.message
        assert sum(bool(row.get("_pathFields")) for row in visible.data) == (6 if subtotals else 4)
        for index, row in enumerate(visible.data):
            if not row.get("_pathFields"):
                continue
            path = [row[field] for field in row["_pathFields"]]
            result = service.process(replace(state, viewport={"locatePath": path}), context)
            assert result.status == "data", result.message
            assert result.data[0]["_rowIndex"] == index
        hidden = service.process(replace(state, layout_mode=None, show_subtotals=True, expanded={},
                                         viewport={"locatePath": ["North", "USA"]}), context)
        assert hidden.data[0]["_rowIndex"] is None
        assert service.process(state, context).data == visible.data
    finally:
        adapter.controller.close()


def test_viewport_source_rows_are_opt_in_and_only_for_single_record_leaves():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("sales_data", pa.table({
        "desk": ["A", "A", "A", "B"], "book": ["One", "Two", "Two", "One"],
        "year": [2026, 2026, 2026, 2025], "sales": [1, 2, 3, 10],
        "note": ["single", "first", "second", "filtered"],
    }))
    service = PivotRuntimeService(lambda: adapter)
    state = PivotViewState(row_fields=["desk", "book"], col_fields=["year"],
                           val_configs=[{"field": "sales", "agg": "sum"}], expanded=True,
                           filters={"year": {"type": "eq", "value": 2026}})
    context = PivotRequestContext(table="sales_data", viewport_active=True, end_row=8, col_end=0)
    try:
        plain = service.process(state, context)
        assert all("_sourceRow" not in row for row in plain.data)
        rich = service.process(replace(state, viewport={"includeSourceRows": True}), context)
        assert rich.status == "data", rich.message
        rows = {row["_path"]: row for row in rich.data if "_path" in row}
        assert rows["A|||One"]["_sourceRow"] == {
            "desk": "A", "book": "One", "year": 2026, "sales": 1, "note": "single",
        }
        assert "_sourceRow" not in rows["A"] and "_sourceRow" not in rows["A|||Two"]
        assert "B|||One" not in rows
        assert all("_sourceRow" not in row for row in service.process(state, context).data)
        axis_view = service.process(replace(
            state, col_fields=[], row_fields=["desk", "book", "Measure Name"],
            measure_axis={"placement": "rows", "labelField": "Measure Name", "valueField": "Amount",
                          "members": [{"measureAlias": "sales_sum", "label": "Sales", "order": 0}]},
            viewport={"includeSourceRows": True},
        ), context)
        assert axis_view.status == "data", axis_view.message
        axis_rows = {row["_path"]: row for row in axis_view.data if "_path" in row}
        assert axis_rows["A|||One|||Sales"]["_sourceRow"]["note"] == "single"
        assert "_sourceRow" not in axis_rows["A|||One"] and "_sourceRow" not in axis_rows["A|||Two|||Sales"]
    finally:
        adapter.controller.close()


def test_ragged_source_rows_attach_to_single_record_leaves_at_every_depth():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("sales_data", pa.table({
        "desk": ["A", "A", "C", "D", "D", "E"], "book": ["One", None, None, None, None, "One"],
        "sales": [1, 2, 3, 4, 5, 6], "note": ["a-one", "a-null", "c-only", "d1", "d2", "e-one"],
    }))
    service = PivotRuntimeService(lambda: adapter)
    state = PivotViewState(row_fields=["desk", "book"], val_configs=[{"field": "sales", "agg": "sum"}],
                           expanded=True, group_allow_unbalanced=True, viewport={"includeSourceRows": True})
    context = PivotRequestContext(table="sales_data", viewport_active=True, end_row=50)
    try:
        response = service.process(state, context)
        assert response.status == "data", response.message
        sources = {row["_path"]: row.get("_sourceRow", {}).get("note")
                   for row in response.data if not str(row.get("_path", "")).startswith("__")}
        # C's path ends at depth 1 with one record; D's has two; A is a group over a depth-2 leaf and
        # its own depth-1 record, which only the __ragn filter keeps out of A|||One's match.
        assert sources == {"A": None, "A|||One": "a-one", "C": "c-only", "D": None, "E": None, "E|||One": "e-one"}
    finally:
        adapter.controller.close()


def test_ragged_missing_values_are_part_of_the_view_and_null_is_always_missing():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("t", pa.table({
        "desk": ["A", "A", "C", "F"], "book": ["One", None, None, ""], "sales": [1, 2, 3, 4],
    }))
    service = PivotRuntimeService(lambda: adapter)
    context = PivotRequestContext(table="t", viewport_active=True, end_row=50)

    def paths(values):
        state = PivotViewState(row_fields=["desk", "book"], val_configs=[{"field": "sales", "agg": "sum"}],
                               expanded=True, group_allow_unbalanced=True, unbalanced_values=values)
        response = service.process(state, context)
        assert response.status == "data", response.message
        return [(row["_path"], row["sales_sum"]) for row in response.data]

    try:
        default = [("A", 3), ("A|||One", 1), ("C", 3), ("F", 4), ("__grand_total__", 10)]
        assert paths(None) == default  # NULL and "" end a path
        # An explicit list replaces "" but never NULL; listing NULL changes nothing.
        explicit = [("A", 3), ("A|||One", 1), ("C", 3), ("F", 4), ("F|||", 4), ("__grand_total__", 10)]
        assert paths([None]) == explicit
        assert paths(["One"]) == [("A", 3), ("C", 3), ("F", 4), ("F|||", 4), ("__grand_total__", 10)]
        assert paths(None) == default  # each answered for its own values, never from another's cache
    finally:
        adapter.controller.close()


def test_response_cache_key_covers_every_request_field_that_changes_the_answer():
    import dataclasses
    import inspect

    from pivot_engine.adapter_viewport_cache import AdapterViewportKeyBuilder
    from pivot_engine.transport.contracts import TanStackOperation, TanStackRequest

    # The window and request mechanics, not the view's meaning. A data view's global filter is
    # inside ``filters``; filter-option requests, which overload it, are not window-cached.
    mechanics = {"operation", "pagination", "version", "full_export", "locate_path", "global_filter"}
    source = inspect.getsource(AdapterViewportKeyBuilder.request_structure_fingerprint)
    fields = {f.name for f in dataclasses.fields(TanStackRequest)}
    assert {name for name in fields - mechanics if f'"{name}"' not in source} == set()

    keys = AdapterViewportKeyBuilder(lambda: 0)
    base = TanStackRequest(operation=TanStackOperation.GET_DATA, table="t", columns=[], filters={}, sorting=[],
                           grouping=["a", "b"], aggregations=[], group_allow_unbalanced=True)
    for change in ({"group_allow_unbalanced": False}, {"unbalanced_values": ["x"]}, {"unbalanced_values": [None]}):
        assert (keys.request_structure_fingerprint(dataclasses.replace(base, **change))
                != keys.request_structure_fingerprint(base)), change


def _make_duplicate_group_adapter():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "region": ["North", "North", "North", "South"],
            "country": ["USA", "USA", "Canada", "Brazil"],
            "sales": [100.0, 20.0, 80.0, 120.0],
            "cost": [10.0, 2.0, 8.0, 12.0],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    return adapter


@pytest.mark.asyncio
async def test_prewarm_builds_level_tables_for_a_different_viewport_window(monkeypatch):
    from pivot_engine.core.physical.level_tables import BoundStatement

    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    backend = adapter.controller.backend
    original_runner = backend._lease_statement_runner
    statements = []

    def track_statements(execution):
        run = original_runner(execution)

        def track(statement):
            if isinstance(statement, BoundStatement):
                statements.append(statement.kind)
            return run(statement)

        return track

    monkeypatch.setattr(backend, "_lease_statement_runner", track_statements)
    view = PivotViewState(row_fields=["region", "country"], val_configs=[{"field": "sales", "agg": "sum"}],
                          expanded={"North": True})
    context = PivotRequestContext(table="sales_data", start_row=1, end_row=2, viewport_active=True,
                                  include_grand_total=True, needs_col_schema=True)

    await asyncio.create_task(service.prewarm("sales_data", view))
    assert "insert" in statements
    statements.clear()
    response = await service.process_async(view, context)
    assert any(row["sales_sum"] == 80 and row["country"] == "Canada" for row in response.data)
    assert "read" in statements and "insert" not in statements

    adapter.controller.load_data_from_arrow("sales_data", pa.table({
        "region": ["North", "North"], "country": ["USA", "Canada"], "sales": [100, 800],
    }))
    statements.clear()
    response = await service.process_async(view, context)
    assert any(row["sales_sum"] == 800 and row["country"] == "Canada" for row in response.data)
    assert "insert" in statements


@pytest.mark.parametrize("use_async", [False, True])
def test_oracle_expiry_checked_inside_core_read(monkeypatch, use_async):
    from pivot_engine.transport.core_bridge import core_locked_call, run_core_read

    controller = _make_adapter().controller
    try:
        with monkeypatch.context() as local:
            local.setattr(controller, "_oracle_backend", True)
            controller._oracle_deadlines["sales_data"] = 0
            before = controller.core_epoch()
            if use_async:
                observed = asyncio.run(run_core_read(controller, "sales_data", lambda _: controller.core_epoch()))
            else:
                observed = core_locked_call(controller, "sales_data", controller.core_epoch)
            assert observed > before
    finally:
        controller.close()


@pytest.mark.parametrize("use_async", [False, True])
@pytest.mark.parametrize("expired", [False, True])
def test_forced_oracle_refresh_rebuilds_column_catalog(monkeypatch, use_async, expired):
    from pivot_engine.core.physical import capabilities
    from pivot_engine.types.pivot_spec import Measure, PivotConfig, PivotSpec

    controller = _make_adapter().controller
    # Use storage-free SQL on DuckDB to simulate an upstream change without a revision signal.
    monkeypatch.setattr(capabilities, "level_tables", lambda _backend: False)
    monkeypatch.setattr(controller, "_oracle_backend", True)
    spec = PivotSpec(table="sales_data", rows=["region"], columns=["country"],
                     measures=[Measure(field="sales", agg="sum", alias="net")],
                     pivot_config=PivotConfig(enabled=True))

    def read(force=False):
        if use_async:
            return asyncio.run(controller.run_pivot_async(spec, force_refresh=force))
        return controller.run_pivot(spec, force_refresh=force)

    try:
        assert "France_net" not in read().column_names
        controller.con.con.execute("INSERT INTO sales_data VALUES ('North', 'France', 17, 3)")
        if expired:
            controller._oracle_deadlines["sales_data"] = 0
        result = read(True)
        assert result.column("France_net").to_pylist()[0] == 17
        assert read().equals(result)
    finally:
        monkeypatch.undo()
        controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("ttl", [300, 0], ids=["cached", "direct"])
async def test_oracle_viewport_reuses_levels_across_windows_and_invalidates_on_reload(monkeypatch, ttl):
    from pivot_engine.core.physical import capabilities
    from pivot_engine.core.physical.oracle_levels import OracleLevelStore
    from pivot_engine.transport import core_bridge

    adapter = _make_adapter()
    controller = adapter.controller
    controller._oracle_backend = True
    controller._oracle_ttls["sales_data"] = ttl
    controller.level_store = OracleLevelStore(64 << 20)
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    monkeypatch.setattr(capabilities, "level_tables", lambda _backend: False)
    load = controller.level_store._load
    execute = core_bridge.execute
    executed = []

    def record_load(*args, **kwargs):
        executed.append("load")
        return load(*args, **kwargs)

    def record(query, *args, **kwargs):
        if kwargs.get("_level_store") is None:
            executed.append("direct")
        return execute(query, *args, **kwargs)

    monkeypatch.setattr(core_bridge, "execute", record)
    monkeypatch.setattr(controller.level_store, "_load", record_load)
    view = PivotViewState(row_fields=["region"], col_fields=["country"],
                          val_configs=[{"field": "sales", "agg": "sum"}])

    async def page(row, col):
        return await service.process_async(view, PivotRequestContext(
            table="sales_data", start_row=row, end_row=row, col_start=col, col_end=col,
            viewport_active=True, include_grand_total=True, needs_col_schema=True,
        ))

    try:
        first = await page(0, 1)  # Canada
        second = await page(1, 0)  # Brazil
        assert [row["Canada_sales_sum"] for row in first.data if not row.get("_isTotal")] == [80]
        assert [row["Brazil_sales_sum"] for row in second.data if not row.get("_isTotal")] == [120]
        assert executed == (["load"] if ttl else ["direct", "direct"])
        calls = len(executed)
        view.sorting = [{"id": "region", "desc": True}]
        sorted_page = await page(0, 0)
        assert [row["region"] for row in sorted_page.data if not row.get("_isTotal")] == ["South"]
        assert len(executed) == calls + (0 if ttl else 1)
        with monkeypatch.context() as local:
            local.setattr(controller.cache, "clear", lambda: pytest.fail("dataset expiry cleared the entire cache"))
            if ttl:
                # Expiry must precede even an exact adapter-window hit.
                controller._oracle_deadlines["sales_data"] = 0
                expired = await page(0, 0)
                assert expired.status == "data"
                assert executed == ["load", "load"]
            controller.invalidate_dataset("sales_data")
        await page(0, 0)
        calls = len(executed)
        assert calls == (3 if ttl else 4)

        adapter.controller.load_data_from_arrow("sales_data", pa.table({
            "region": ["South"], "country": ["Brazil"], "sales": [500],
        }))
        fresh = await page(0, 0)
        assert [row["Brazil_sales_sum"] for row in fresh.data if not row.get("_isTotal")] == [500]
        assert len(executed) == calls + 1
    finally:
        adapter.controller.close()


def test_expand_all_state_parser_preserves_explicit_collapsed_overrides():
    assert PivotRuntimeService._parse_expanded_paths({
        "__ALL__": True,
        "North": False,
        "South|||Brazil": False,
    }) == [
        ["__ALL__"],
        ["__COLLAPSED__", "North"],
        ["__COLLAPSED__", "South", "Brazil"],
    ]


def test_runtime_service_propagates_tabular_layout_and_subtotal_contract_to_adapter():
    class CaptureAdapter:
        def __init__(self):
            self.request = None

        async def handle_virtual_scroll_request(
            self,
            request,
            start_row,
            end_row,
            expanded_paths,
            **kwargs,
        ):
            self.request = request
            return TanStackResponse(
                data=[],
                columns=[],
                total_rows=0,
                version=request.version,
            )

    adapter = CaptureAdapter()
    service = PivotRuntimeService(
        adapter_getter=lambda: adapter,
        session_gate=SessionRequestGate(),
    )

    response = service.process(
        PivotViewState(
            row_fields=["region", "country", "instrument"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={"__ALL__": True},
            show_subtotals=True,
            layout_mode="tabular",
        ),
        PivotRequestContext(
            table="sales_data",
            trigger_prop="pivot.viewport",
            session_id="layout-session",
            client_instance="layout-client",
            state_epoch=2,
            window_seq=3,
            viewport_active=True,
            start_row=0,
            end_row=25,
        ),
    )

    assert response.status == "data"
    assert adapter.request.layout_mode == "tabular"
    assert adapter.request.include_subtotals is True
    assert adapter.request.show_subtotal_footers is True


def _make_weighted_average_adapter():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "region": ["North", "North", "South"],
            "rate": [0.10, 0.20, 0.40],
            "notional": [100.0, 300.0, 200.0],
        }
    )
    adapter.controller.load_data_from_arrow("rate_data", table)
    return adapter


def _make_absolute_sort_adapter():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "book": ["Low", "Large Loss", "Gain", "Mid Loss"],
            "pnl": [5.0, -100.0, 30.0, -50.0],
        }
    )
    adapter.controller.load_data_from_arrow("risk_data", table)
    return adapter


def test_runtime_service_build_tanstack_sorting_preserves_visible_order_metadata():
    sorting, column_sort_options = PivotRuntimeService._build_tanstack_sorting(
        PivotViewState(
            row_fields=["tenor"],
            sorting=[{"id": "hierarchy", "desc": True}],
            sort_options={
                "columnOptions": {
                    "tenor": {
                        "sortKeyField": "tenor_order",
                        "semanticType": "tenor",
                        "nulls": "last",
                    }
                }
            },
        )
    )

    assert sorting == [
        {
            "id": "hierarchy",
            "desc": True,
            "sortKeyField": "tenor_order",
            "semanticType": "tenor",
            "nulls": "last",
        }
    ]
    assert column_sort_options["tenor"]["sortKeyField"] == "tenor_order"


def test_runtime_service_build_tanstack_sorting_injects_default_sort_key_field():
    sorting, _ = PivotRuntimeService._build_tanstack_sorting(
        PivotViewState(
            row_fields=["bucket"],
            sorting=[],
            sort_options={"columnOptions": {"bucket": {"sortKeyField": "__sortkey__bucket"}}},
        )
    )

    assert sorting == [{"id": "bucket", "desc": False, "sortKeyField": "__sortkey__bucket"}]


def test_runtime_service_export_uses_runtime_viewport_execution_and_returns_file_payload():
    class ExportAdapter:
        def __init__(self):
            self.handle_request_calls = 0
            self.virtual_scroll_calls = []

        async def handle_request(self, request):
            self.handle_request_calls += 1
            return TanStackResponse(data=[], columns=[], total_rows=0)

        async def handle_virtual_scroll_request(self, request, start_row, end_row, expanded_paths, **kwargs):
            self.virtual_scroll_calls.append(
                {
                    "request": request,
                    "start": start_row,
                    "end": end_row,
                    "expanded": expanded_paths,
                    "kwargs": kwargs,
                }
            )
            return TanStackResponse(
                data=[
                    {"_id": "North", "sales_sum": 100},
                    {"_id": "South", "sales_sum": 80},
                ],
                columns=[
                    {"id": "hierarchy", "header": "Region"},
                    {"id": "sales_sum", "header": "Sales"},
                ],
                total_rows=2,
                version=7,
            )

    adapter = ExportAdapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    response = service.process(
        PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded=True,
            show_col_totals=True,
            show_subtotals=True,
            layout_mode="tabular",
            export_request={
                "format": "csv",
                "rowStart": 0,
                "rowEnd": 2,
                "colIds": ["hierarchy", "sales_sum"],
            },
        ),
        PivotRequestContext(
            table="sales_data",
            trigger_prop="pivot.runtimeRequest",
            session_id="sess-export",
            client_instance="client-export",
            state_epoch=4,
            window_seq=7,
        ),
    )

    assert response.status == "export"
    assert adapter.handle_request_calls == 0
    assert len(adapter.virtual_scroll_calls) == 1
    call = adapter.virtual_scroll_calls[0]
    assert call["start"] == 0
    assert call["end"] == 1
    assert call["expanded"] == [["__ALL__"]]
    assert call["request"].grouping == ["region"]
    assert call["request"].layout_mode == "tabular"
    assert call["request"].show_subtotal_footers is True
    assert call["request"].pagination["pageSize"] == 2
    assert call["kwargs"]["needs_col_schema"] is True
    assert call["kwargs"]["requested_center_ids"] == ["hierarchy", "sales_sum"]
    assert response.export_payload["format"] == "csv"
    assert response.export_payload["rows"] == 2
    assert "content" not in response.export_payload
    content_path = response.export_payload["contentPath"]
    try:
        with open(content_path, "rb") as export_file:
            assert export_file.read() == b"\xef\xbb\xbfRegion,Sales\r\nNorth,100\r\nSouth,80\r\n"
        assert response.export_payload["contentLength"] == os.path.getsize(content_path)
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)


@pytest.mark.parametrize("layout_mode", ["hierarchy", "outline", "tabular"])
def test_runtime_service_all_rows_export_is_independent_of_viewport_and_collapsed_state(layout_mode):
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    total_rows = 251
    adapter.controller.load_data_from_arrow(
        "full_export_data",
        pa.Table.from_pydict(
            {
                "instrument": [f"Instrument {index:03d}" for index in range(total_rows)],
                "sales": [float(index) for index in range(total_rows)],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    # Warm the controller with the ordinary 100-row virtual window first.  The
    # export must still fetch the entire result rather than reusing that window.
    # This matches the browser sequence: users scroll/view a page and then
    # export from the same pivot state.
    if layout_mode == "tabular":
        visible_response = service.process(
            PivotViewState(
                row_fields=["instrument"],
                val_configs=[{"field": "sales", "agg": "sum"}],
                expanded={},
                layout_mode=layout_mode,
                show_subtotals=False,
            ),
            PivotRequestContext(
                table="full_export_data",
                trigger_prop="pivot.runtimeRequest",
                session_id=f"all-rows-{layout_mode}",
                client_instance="all-rows-client",
                state_epoch=1,
                window_seq=1,
                viewport_active=True,
                start_row=0,
                end_row=99,
            ),
        )
        assert visible_response.status == "data"
        assert len(visible_response.data) == 100

    response = service.process(
        PivotViewState(
            row_fields=["instrument"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            # No open nodes: a viewport export would only contain root rows.
            expanded={},
            layout_mode=layout_mode,
            show_subtotals=False,
            export_request={
                "format": "csv",
                "rowStart": 0,
                # Deliberately smaller than the dataset, proving allRows does
                # not inherit the 100-row virtual viewport.
                "rowEnd": 100,
                "allRows": True,
            },
        ),
        PivotRequestContext(
            table="full_export_data",
            trigger_prop="pivot.runtimeRequest",
            session_id=f"all-rows-{layout_mode}",
            client_instance="all-rows-client",
            state_epoch=1,
            window_seq=1,
        ),
    )

    assert response.status == "export"
    # The hierarchy includes its grand-total row as well as all leaf records.
    assert response.export_payload["rows"] > 100
    content_path = response.export_payload["contentPath"]
    try:
        with open(content_path, encoding="utf-8-sig", newline="") as export_file:
            exported_rows = list(csv.reader(export_file))
        assert len(exported_rows) == response.export_payload["rows"] + 1
        assert exported_rows[1][0] == "Instrument 000"
        assert any(row[0] == "Instrument 250" for row in exported_rows[1:])
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)


def test_runtime_service_current_table_export_preserves_collapsed_hierarchy_state():
    """Current-table copy must not silently expand records hidden in the grid."""
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={},
            layout_mode="hierarchy",
            show_subtotals=False,
            export_request={
                "format": "csv",
                "includeHeaders": True,
                "rowStart": 0,
                "rowEnd": 10,
                "allRows": False,
            },
        ),
        PivotRequestContext(
            table="sales_data",
            trigger_prop="pivot.runtimeRequest",
            session_id="current-table-copy",
            client_instance="current-table-client",
        ),
    )

    assert response.status == "export"
    content_path = response.export_payload["contentPath"]
    try:
        with open(content_path, encoding="utf-8-sig", newline="") as export_file:
            exported_rows = list(csv.reader(export_file))
        assert exported_rows == [
            ["Region/Country", "sales"],
            ["North", "180"],
            ["South", "190"],
            ["Grand Total", "370"],
        ]
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)


def test_runtime_service_html_copy_uses_semantic_header_section():
    """Rich clipboard copies expose their labels to every paste target."""
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={},
            layout_mode="hierarchy",
            show_subtotals=False,
            export_request={
                "format": "html",
                "includeHeaders": True,
                "rowStart": 0,
                "rowEnd": 10,
                "allRows": False,
            },
        ),
        PivotRequestContext(
            table="sales_data",
            trigger_prop="pivot.runtimeRequest",
            session_id="current-table-html-copy",
            client_instance="current-table-html-client",
        ),
    )

    assert response.status == "export"
    content_path = response.export_payload["contentPath"]
    try:
        with open(content_path, encoding="utf-8") as export_file:
            exported_html = export_file.read()
        assert "<thead><tr>" in exported_html
        assert "<th " in exported_html
        assert "Region/Country" in exported_html
        assert "</thead><tbody>" in exported_html
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)


def test_runtime_service_two_level_tabular_all_rows_export_is_not_limited_to_viewport():
    """A two-field tabular export must not fall back to its loaded row block."""
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    total_rows = 251
    adapter.controller.load_data_from_arrow(
        "two_level_full_export_data",
        pa.Table.from_pydict(
            {
                "portfolio": [f"Portfolio {index % 5}" for index in range(total_rows)],
                "instrument": [f"Instrument {index:03d}" for index in range(total_rows)],
                "sales": [float(index) for index in range(total_rows)],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["portfolio", "instrument"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={},
            layout_mode="tabular",
            show_subtotals=False,
            export_request={
                "format": "csv",
                "rowStart": 0,
                # Mirrors the virtual block size that previously caused a
                # two-level export to stop early.
                "rowEnd": 123,
                "allRows": True,
            },
        ),
        PivotRequestContext(
            table="two_level_full_export_data",
            trigger_prop="pivot.runtimeRequest",
            session_id="two-level-all-rows",
            client_instance="two-level-client",
            state_epoch=1,
            window_seq=1,
        ),
    )

    assert response.status == "export"
    content_path = response.export_payload["contentPath"]
    try:
        with open(content_path, encoding="utf-8-sig", newline="") as export_file:
            exported_rows = list(csv.reader(export_file))
        assert exported_rows[0][:2] == ["Portfolio", "Instrument"]
        # The backend may append its grand-total line; all 251 leaf records
        # must still be present even though the requested window ends at 123.
        assert sum(row[1].startswith("Instrument ") for row in exported_rows[1:]) == total_rows
        assert any(row[:2] == ["Portfolio 0", "Instrument 250"] for row in exported_rows[1:])
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)


def test_runtime_service_tabular_export_uses_repeated_dimension_columns():
    response = TanStackResponse(
        data=[
            {
                "_id": "Paris",
                "_path": "Europe|||France|||Paris",
                "_pathFields": ["continent", "country", "city"],
                "depth": 2,
                "city": "Paris",
                "sales_sum": 123.5,
            },
            {
                "_id": "Lyon",
                "_path": "Europe|||France|||Lyon",
                "_pathFields": ["continent", "country", "city"],
                "depth": 2,
                "city": "Lyon",
                "sales_sum": 80.0,
            },
            {
                "_id": "France",
                "_path": "Europe|||France",
                "_pathFields": ["continent", "country"],
                "depth": 1,
                "country": "France",
                "sales_sum": 203.5,
                "_isTabularSubtotal": True,
            },
        ],
        # A hierarchy placeholder is what older/partially initialized clients
        # provide. It must expand into the three visible tabular dimensions.
        columns=[
            {"id": "hierarchy", "header": "Hierarchy"},
            {"id": "sales_sum", "header": "Sales"},
        ],
        total_rows=2,
    )
    state = PivotViewState(
        row_fields=["continent", "country", "city"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        layout_mode="tabular",
        show_subtotals=False,
    )

    payload = PivotRuntimeService._build_export_payload(
        response,
        state,
        {"format": "csv", "colIds": ["hierarchy", "sales_sum"]},
    )
    try:
        with open(payload["contentPath"], encoding="utf-8-sig", newline="") as export_file:
            rows = list(csv.reader(export_file))
        assert rows == [
            ["Continent", "Country", "City", "Sales"],
            ["Europe", "France", "Paris", "123.5"],
            ["Europe", "France", "Lyon", "80.0"],
        ]
    finally:
        if os.path.exists(payload["contentPath"]):
            os.remove(payload["contentPath"])


def test_runtime_service_csv_export_preserves_nulls_decimals_and_neutralizes_formulas():
    response = TanStackResponse(
        data=[
            {"_id": "North", "country": "US", "amount_sum": 123.5, "count_sum": 2},
            {"_id": "South", "country": "FR", "amount_sum": -42.25, "count_sum": 0},
            {"_id": "West", "country": None, "amount_sum": None, "count_sum": None},
            {"_id": "@cmd", "country": "=2+2", "amount_sum": "+SUM(A1:A2)", "count_sum": "-cmd"},
        ],
        columns=[
            {"id": "hierarchy", "header": "Region"},
            {"id": "country", "header": "Country"},
            {"id": "amount_sum", "header": "Amount"},
            {"id": "count_sum", "header": "Count"},
        ],
        total_rows=4,
    )
    state = PivotViewState(row_fields=["region"], val_configs=[])

    payload = PivotRuntimeService._build_export_payload(
        response,
        state,
        {
            "format": "csv",
            "colIds": ["hierarchy", "country", "amount_sum", "count_sum"],
        },
    )

    try:
        with open(payload["contentPath"], "rb") as export_file:
            assert export_file.read(3) == b"\xef\xbb\xbf"
        with open(payload["contentPath"], encoding="utf-8-sig", newline="") as export_file:
            rows = list(csv.reader(export_file))
        assert rows == [
            ["Region", "Country", "Amount", "Count"],
            ["North", "US", "123.5", "2"],
            ["South", "FR", "-42.25", "0"],
            ["West", "", "", ""],
            ["'@cmd", "'=2+2", "'+SUM(A1:A2)", "'-cmd"],
        ]
    finally:
        if os.path.exists(payload["contentPath"]):
            os.remove(payload["contentPath"])


def test_runtime_service_export_without_col_ids_materializes_full_virtual_columns():
    class ExportAdapter:
        def __init__(self):
            self.virtual_scroll_calls = []

        async def handle_virtual_scroll_request(self, request, start_row, end_row, expanded_paths, **kwargs):
            self.virtual_scroll_calls.append(
                {
                    "request": request,
                    "start": start_row,
                    "end": end_row,
                    "expanded": expanded_paths,
                    "kwargs": kwargs,
                }
            )
            metrics = {f"metric_{index}": index for index in range(30)}
            return TanStackResponse(
                data=[{"_id": "North", "region": "North", "month": "M29", **metrics}],
                columns=[
                    {"id": "hierarchy", "header": "Region"},
                    {"id": "region", "header": "Region"},
                    {"id": "month", "header": "Month"},
                    *[
                        {"id": f"metric_{index}", "header": f"Metric {index}"}
                        for index in range(30)
                    ],
                ],
                total_rows=1,
            )

    adapter = ExportAdapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    response = service.process(
        PivotViewState(
            row_fields=["region"],
            col_fields=["month"],
            val_configs=[{"field": "metric", "agg": "sum"}],
            expanded=True,
            export_request={
                "format": "csv",
                "rowStart": 0,
                "rowEnd": 1,
            },
        ),
        PivotRequestContext(
            table="sales_data",
            trigger_prop="pivot.runtimeRequest",
            session_id="sess-export-full",
            client_instance="client-export-full",
            state_epoch=4,
            window_seq=8,
        ),
    )

    assert response.status == "export"
    assert len(adapter.virtual_scroll_calls) == 1
    call = adapter.virtual_scroll_calls[0]
    assert call["kwargs"]["needs_col_schema"] is False
    assert call["kwargs"]["requested_center_ids"] is None
    assert call["kwargs"]["col_end"] is None
    assert response.export_payload["columns"] == 31
    content_path = response.export_payload["contentPath"]
    try:
        with open(content_path, "rb") as export_file:
            content = export_file.read().decode("utf-8-sig")
        assert "Metric 29" in content
        assert content.splitlines()[0].startswith("Region,Metric 0")
        assert "North,0,1,2,3,4,5,6,7,8,9" in content
        assert content.rstrip().endswith(",29")
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)


def test_formatted_html_export_defaults_to_comma_grouping():
    assert PivotRuntimeService._format_export_number(1234567.5, "fixed:2", 2, None) == "1,234,567.50"


@pytest.mark.parametrize("group_separator", ["space", "thin_space"])
def test_formatted_html_export_uses_plain_spaces_for_number_grouping(group_separator):
    formatted = PivotRuntimeService._format_export_number(
        1234567.5,
        "fixed:2",
        2,
        group_separator,
    )

    assert formatted == "1 234 567.50"
    assert "\u00a0" not in formatted
    assert "\u202f" not in formatted


def test_runtime_service_export_xlsx_preserves_values_types_and_table_styles():
    class ExportAdapter:
        async def handle_virtual_scroll_request(self, request, start_row, end_row, expanded_paths, **kwargs):
            return TanStackResponse(
                data=[
                    {"_id": "North", "sales_sum": 123.5, "depth": 0},
                    {"_id": "South", "sales_sum": -42.25, "depth": 0},
                    {"_id": "West", "sales_sum": None, "depth": 0},
                ],
                columns=[
                    {"id": "hierarchy", "header": "Region"},
                    {"id": "sales_sum", "header": "Sales"},
                ],
                total_rows=3,
            )

    service = PivotRuntimeService(adapter_getter=lambda: ExportAdapter(), session_gate=SessionRequestGate())
    response = service.process(
        PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "sales", "agg": "sum", "format": "currency:$"}],
            expanded=True,
            show_col_totals=True,
            export_request={
                "format": "xlsx",
                "includeHeaders": True,
                "rowStart": 0,
                "rowEnd": 3,
                "colIds": ["hierarchy", "sales_sum"],
                "style": {
                    "fontFamily": "Aptos, sans-serif",
                    "fontSize": "12px",
                    "rowHeight": 28,
                    "theme": {
                        "headerBg": "#123456",
                        "headerText": "#ffffff",
                        "surfaceBg": "#ffffff",
                        "hierarchyBg": "#f8fafc",
                        "text": "#111827",
                        "textSec": "#374151",
                        "border": "#cbd5e1",
                    },
                    "headerLabels": {
                        "hierarchy": "Region",
                        "_id": "Region",
                        "sales_sum": "Styled Sales",
                    },
                    "headerFormatting": {
                        "sales_sum": {"background": "#654321", "color": "#ffeecc"}
                    },
                    "columnWidths": {"hierarchy": 160, "_id": 160, "sales_sum": 120},
                    "decimalPlaces": 2,
                    "numberGroupSeparator": "comma",
                    "cellFormatRules": {
                        "North:::sales_sum": {"bg": "#ddeeff", "color": "#123123", "bold": True, "italic": True}
                    },
                    "conditionalFormatting": [
                        {"column": "sales_sum", "condition": ">", "value": 90, "style": {"background": "#ffeeaa", "color": "#7c2d12"}}
                    ],
                },
            },
        ),
        PivotRequestContext(
            table="sales_data",
            trigger_prop="pivot.runtimeRequest",
            session_id="sess-export-style",
            client_instance="client-export-style",
        ),
    )

    assert response.status == "export"
    assert response.export_payload["format"] == "xlsx"
    assert response.export_payload["filename"] == "pivot_export.xlsx"
    assert response.export_payload["contentType"].startswith("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    assert "content" not in response.export_payload
    content_path = response.export_payload["contentPath"]
    try:
        with zipfile.ZipFile(content_path) as workbook:
            names = set(workbook.namelist())
            sheet = ET.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
            styles_content = workbook.read("xl/styles.xml")
            styles = ET.fromstring(styles_content)
        assert "xl/styles.xml" in names

        ns = {"x": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
        cells = {cell.attrib["r"]: cell for cell in sheet.findall(".//x:c", ns)}
        assert cells["B2"].get("t") is None
        assert cells["B2"].findtext("x:v", namespaces=ns) == "123.5"
        assert cells["B3"].get("t") is None
        assert cells["B3"].findtext("x:v", namespaces=ns) == "-42.25"
        assert cells["B4"].find("x:v", ns) is None
        assert cells["B2"].get("s") is not None

        assert len(styles.findall(".//x:fonts/x:font", ns)) > 1
        assert len(styles.findall(".//x:fills/x:fill", ns)) > 2
        assert len(styles.findall(".//x:borders/x:border", ns)) > 1
        assert len(styles.findall(".//x:cellXfs/x:xf", ns)) > 1
        assert styles.find(".//x:numFmts", ns) is not None
        styles_text = styles_content.decode("utf-8")
        assert "Aptos" in styles_text
        assert "FF123456" in styles_text
        assert "FF654321" in styles_text
        assert "FFFFEECC" in styles_text
        assert "FFDDEEFF" in styles_text
        assert "FF123123" in styles_text
        assert "FFCBD5E1" in styles_text
        assert "applyAlignment=\"1\"" in styles_text
        assert "formatCode=\"&quot;$&quot;#,##0.00;[Red]-&quot;$&quot;#,##0.00\"" in styles_text

        columns = sheet.findall(".//x:cols/x:col", ns)
        assert columns
        assert any(float(column.attrib["width"]) > 10 for column in columns)
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)


def test_runtime_service_export_xlsx_preserves_merged_pivot_header_hierarchy():
    class ExportAdapter:
        async def handle_virtual_scroll_request(self, request, start_row, end_row, expanded_paths, **kwargs):
            return TanStackResponse(
                data=[
                    {
                        "_id": "North",
                        "fy24_q1_sales_sum": 10,
                        "fy24_q2_sales_sum": 20,
                        "fy25_q1_sales_sum": 30,
                    }
                ],
                columns=[
                    {"id": "hierarchy", "header": "Region"},
                    {"id": "fy24_q1_sales_sum", "header": "Revenue (Sum)"},
                    {"id": "fy24_q2_sales_sum", "header": "Revenue (Sum)"},
                    {"id": "fy25_q1_sales_sum", "header": "Revenue (Sum)"},
                ],
                total_rows=1,
            )

    service = PivotRuntimeService(adapter_getter=lambda: ExportAdapter(), session_gate=SessionRequestGate())
    response = service.process(
        PivotViewState(
            row_fields=["region"],
            col_fields=["quarter"],
            val_configs=[{"field": "sales", "agg": "sum", "label": "Revenue"}],
            expanded=True,
            export_request={
                "format": "xlsx",
                "includeHeaders": True,
                "rowStart": 0,
                "rowEnd": 1,
                "colIds": ["hierarchy", "fy24_q1_sales_sum", "fy24_q2_sales_sum", "fy25_q1_sales_sum"],
                "style": {
                    "mergedHeaders": True,
                    "mergedHeaderRows": [
                        [
                            {"label": "Region", "columnIds": ["hierarchy"], "rowSpan": 3},
                            {"label": "FY 2024", "columnIds": ["fy24_q1_sales_sum", "fy24_q2_sales_sum"]},
                            {"label": "FY 2025", "columnIds": ["fy25_q1_sales_sum"]},
                        ],
                        [
                            {"label": "Q1", "columnIds": ["fy24_q1_sales_sum"]},
                            {"label": "Q2", "columnIds": ["fy24_q2_sales_sum"]},
                            {"label": "Q1", "columnIds": ["fy25_q1_sales_sum"]},
                        ],
                        [
                            {"label": "Revenue (Sum)", "columnIds": ["fy24_q1_sales_sum"]},
                            {"label": "Revenue (Sum)", "columnIds": ["fy24_q2_sales_sum"]},
                            {"label": "Revenue (Sum)", "columnIds": ["fy25_q1_sales_sum"]},
                        ],
                    ],
                },
            },
        ),
        PivotRequestContext(
            table="sales_data",
            trigger_prop="pivot.runtimeRequest",
            session_id="sess-export-merged-headers",
            client_instance="client-export-merged-headers",
        ),
    )

    assert response.status == "export"
    content_path = response.export_payload["contentPath"]
    try:
        with zipfile.ZipFile(content_path) as workbook:
            sheet = ET.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
        ns = {"x": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
        merge_refs = {merge.attrib["ref"] for merge in sheet.findall(".//x:mergeCells/x:mergeCell", ns)}
        cells = {cell.attrib["r"]: cell for cell in sheet.findall(".//x:c", ns)}
        assert {"A1:A3", "B1:C1"}.issubset(merge_refs)
        assert cells["A1"].findtext("x:is/x:t", namespaces=ns) == "Region"
        assert cells["B1"].findtext("x:is/x:t", namespaces=ns) == "FY 2024"
        assert cells["B2"].findtext("x:is/x:t", namespaces=ns) == "Q1"
        assert cells["B3"].findtext("x:is/x:t", namespaces=ns) == "Revenue (Sum)"
        assert cells["B4"].findtext("x:v", namespaces=ns) == "10"
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)


def test_runtime_service_export_header_style_uses_measure_header_style():
    state = PivotViewState(
        val_configs=[
            {
                "field": "sales",
                "agg": "sum",
                "headerStyle": {"background": "#112233", "color": "#f8fafc"},
            }
        ]
    )

    style = PivotRuntimeService._export_header_style(
        "sales_sum",
        "Sales",
        {"valConfigs": state.val_configs, "theme": {"headerBg": "#ffffff", "headerText": "#111827"}},
        state,
    )

    assert style["background"] == "#112233"
    assert style["color"] == "#f8fafc"


def test_runtime_service_works_without_dash():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="custom.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-runtime",
            "client_instance": "client-a",
            "intent": "viewport",
        },
    )
    state = PivotViewState(
        row_fields=["region", "country"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        filters={},
        sorting=[],
        expanded={"North": True},
        show_row_totals=False,
        show_col_totals=True,
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert isinstance(response.data, list)
    assert response.total_rows is not None
    assert response.total_rows >= len(response.data)


def test_runtime_service_groups_by_custom_category_dimension():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    custom_dimension = {
        "id": "sales_band",
        "field": "__custom_category__sales_band",
        "name": "Sales Band",
        "fallbackLabel": "Small",
        "rules": [
            {
                "id": "large",
                "label": "Large",
                "condition": {
                    "op": "AND",
                    "clauses": [
                        {"field": "sales", "operator": "gte", "value": 100},
                    ],
                },
            }
        ],
    }

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="custom.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-custom-category",
            "client_instance": "client-custom-category",
            "intent": "viewport",
            "include_grand_total": False,
        },
    )
    state = PivotViewState(
        row_fields=["__custom_category__sales_band"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        custom_dimensions=[custom_dimension],
        filters={},
        sorting=[],
        expanded={},
        show_row_totals=False,
        show_col_totals=False,
    )

    response = service.process(state, context)

    assert response.status == "data"
    totals_by_band = {
        row.get("_id"): row.get("sales_sum")
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    }
    assert totals_by_band == {"Large": 220, "Small": 150}


def test_runtime_service_pivots_by_custom_category_column_dimension():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    custom_dimension = {
        "id": "sales_band",
        "field": "__custom_category__sales_band",
        "name": "Sales Band",
        "fallbackLabel": "Small",
        "rules": [
            {
                "id": "large",
                "label": "Large",
                "condition": {
                    "op": "AND",
                    "clauses": [
                        {"field": "sales", "operator": "gte", "value": 100},
                    ],
                },
            }
        ],
    }

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="custom-column.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-custom-category-column",
            "client_instance": "client-custom-category-column",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["region"],
        col_fields=["__custom_category__sales_band"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        custom_dimensions=[custom_dimension],
        filters={},
        sorting=[],
        expanded={},
        show_row_totals=False,
        show_col_totals=False,
    )

    response = service.process(state, context)

    assert response.status == "data"
    response_ids = {
        column.get("id")
        for column in response.columns or []
        if isinstance(column, dict)
    }
    assert "Large_sales_sum" in response_ids
    assert "Small_sales_sum" in response_ids
    totals_by_region = {
        row.get("region"): row
        for row in response.data or []
        if isinstance(row, dict) and not row.get("_isTotal")
    }
    assert totals_by_region["North"]["Large_sales_sum"] == 100
    assert totals_by_region["North"]["Small_sales_sum"] == 80
    assert totals_by_region["South"]["Large_sales_sum"] == 120
    assert totals_by_region["South"]["Small_sales_sum"] == 70


def test_runtime_service_preserves_custom_category_creation_order_on_column_axis():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "region": ["North", "North", "North"],
            "desk": ["Beta", "Alpha", "Gamma"],
            "sales": [10, 20, 30],
        }
    )
    adapter.controller.load_data_from_arrow("category_column_order_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    category_field = "__custom_category__desk_bucket"
    custom_dimension = {
        "id": "desk_bucket",
        "field": category_field,
        "name": "Desk Bucket",
        "fallbackLabel": "Other",
        "order": "creation",
        "rules": [
            {
                "id": "beta",
                "label": "Beta",
                "condition": {
                    "op": "AND",
                    "clauses": [
                        {"field": "desk", "operator": "eq", "value": "Beta"},
                    ],
                },
            },
            {
                "id": "alpha",
                "label": "Alpha",
                "condition": {
                    "op": "AND",
                    "clauses": [
                        {"field": "desk", "operator": "eq", "value": "Alpha"},
                    ],
                },
            },
        ],
    }

    response = service.process(
        PivotViewState(
            row_fields=["region"],
            col_fields=[category_field],
            val_configs=[{"field": "sales", "agg": "sum"}],
            custom_dimensions=[custom_dimension],
            filters={},
            sorting=[],
            expanded={},
            show_row_totals=False,
            show_col_totals=False,
        ),
        PivotRequestContext.from_frontend(
            table="category_column_order_data",
            trigger_prop="custom-column-order.viewport",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 1,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-custom-category-column-order",
                "client_instance": "client-custom-category-column-order",
                "intent": "viewport",
                "include_grand_total": False,
                "needs_col_schema": True,
            },
        ),
    )

    assert response.status == "data"
    measure_columns = [
        column.get("id")
        for column in response.columns or []
        if isinstance(column, dict) and column.get("id", "").endswith("_sales_sum")
    ]
    assert measure_columns == ["Beta_sales_sum", "Alpha_sales_sum", "Other_sales_sum"]


def test_runtime_service_custom_category_multi_condition_empty_semantics_match_client():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "desk": ["", " ", None, "Rates", "FX", "Macro"],
            "sales": [10, 20, 30, 40, 50, 60],
        }
    )
    adapter.controller.load_data_from_arrow("custom_category_multi_condition_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    category_field = "__custom_category__desk_bucket"
    custom_dimension = {
        "id": "desk_bucket",
        "field": category_field,
        "name": "Desk Bucket",
        "fallbackLabel": "Other",
        "rules": [
            {
                "id": "blank_or_rates",
                "label": "Blank or Rates",
                "field": "desk",
                "condition": {
                    "op": "OR",
                    "clauses": [
                        {"operator": "isNull", "value": ""},
                        {"operator": "contains", "value": "rate"},
                    ],
                },
            },
            {
                "id": "named_high",
                "label": "Named High",
                "field": "desk",
                "condition": {
                    "op": "AND",
                    "clauses": [
                        {"operator": "isNotNull", "value": ""},
                        {"operator": "notIn", "value": "Macro"},
                        {"field": "sales", "operator": "gte", "value": 40},
                    ],
                },
            },
        ],
    }

    response = service.process(
        PivotViewState(
            row_fields=[category_field],
            val_configs=[{"field": "sales", "agg": "sum"}],
            custom_dimensions=[custom_dimension],
            filters={},
            sorting=[],
            expanded={},
            show_row_totals=False,
            show_col_totals=False,
        ),
        PivotRequestContext.from_frontend(
            table="custom_category_multi_condition_data",
            trigger_prop="custom-category.viewport",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 1,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-custom-category-multi",
                "client_instance": "client-custom-category-multi",
                "intent": "viewport",
                "include_grand_total": False,
            },
        ),
    )

    assert response.status == "data"
    totals_by_bucket = {
        row.get("_id"): row.get("sales_sum")
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    }
    assert totals_by_bucket == {"Blank or Rates": 100, "Named High": 50, "Other": 60}


@pytest.mark.parametrize("native_cancel", [True, False])
def test_runtime_service_cancels_superseded_viewport_work(native_cancel):
    from pivot_engine.backends.execution import CancellationUnavailableError

    class SlowAdapter:
        def __init__(self):
            self.first_started = asyncio.Event()
            self.first_cancelled = False
            self.calls = 0

        async def handle_virtual_scroll_request(self, *args, **kwargs):
            self.calls += 1
            if self.calls == 1:
                self.first_started.set()
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    self.first_cancelled = True
                    if not native_cancel:
                        raise CancellationUnavailableError()
                    raise
            return TanStackResponse(
                data=[{"region": "North", "sales_sum": 1}],
                columns=[],
                total_rows=1,
                version=2,
            )

    async def _run():
        adapter = SlowAdapter()
        service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
        state = PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "sales", "agg": "sum"}],
        )
        base_viewport = {
            "start": 0,
            "end": 20,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-cancel",
            "client_instance": "grid-a",
            "intent": "viewport",
            "cache_key": "client-cache-cancel",
            "profile": True,
        }
        first_context = PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="custom.viewport",
            viewport={**base_viewport, "window_seq": 1, "requestId": "req-cancel-1"},
        )
        second_context = PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="custom.viewport",
            viewport={**base_viewport, "window_seq": 2, "requestId": "req-cancel-2"},
        )

        first_task = asyncio.create_task(service.process_async(state, first_context))
        await asyncio.wait_for(adapter.first_started.wait(), timeout=1)
        second_response = await service.process_async(state, second_context)
        first_response = await asyncio.wait_for(first_task, timeout=1)

        assert second_response.status == "data"
        assert first_response.status == "stale"
        assert adapter.first_cancelled
        assert first_response.profile["request"]["requestId"] == "req-cancel-1"
        assert first_response.profile["request"]["cacheKey"] == "client-cache-cancel"
        assert first_response.profile["request"]["cancellationOutcome"] == (
            "superseded_cancelled" if native_cancel else "stale_response_dropped"
        )
        assert second_response.profile["request"]["cancellationOutcome"] == "not_cancelled"

    asyncio.run(_run())


def test_runtime_service_times_out_slow_backend_request():
    class SlowAdapter:
        async def handle_virtual_scroll_request(self, *args, **kwargs):
            await asyncio.sleep(1)
            return TanStackResponse(data=[], columns=[], total_rows=0)

    async def _run():
        adapter = SlowAdapter()
        service = PivotRuntimeService(
            adapter_getter=lambda: adapter,
            session_gate=SessionRequestGate(),
            request_timeout_seconds=0.01,
            circuit_breaker_failures=10,
        )
        state = PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "sales", "agg": "sum"}],
        )
        context = PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="custom.viewport",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 1,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-timeout",
                "client_instance": "grid-timeout",
                "intent": "viewport",
            },
        )

        response = await service.process_async(state, context)

        assert response.status == "timeout"
        assert "timeout" in response.message.lower()

    asyncio.run(_run())


def test_runtime_service_returns_only_the_stable_native_timeout_code():
    class TimeoutAdapter:
        async def handle_virtual_scroll_request(self, *args, **kwargs):
            raise QueryTimeoutError("database server detail")

    async def _run():
        service = PivotRuntimeService(
            adapter_getter=TimeoutAdapter,
            session_gate=SessionRequestGate(),
            request_timeout_seconds=1,
            circuit_breaker_failures=10,
        )
        state = PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "sales", "agg": "sum"}],
        )
        context = PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="custom.viewport",
            viewport={
                "start": 0,
                "end": 20,
                "session_id": "timeout-code",
                "client_instance": "timeout-grid",
                "state_epoch": 1,
                "window_seq": 1,
                "abort_generation": 1,
            },
        )

        response = await service.process_async(state, context)

        assert response.status == "timeout"
        assert response.message == "query_timeout"
        assert "database server detail" not in response.message

    asyncio.run(_run())


def test_runtime_service_opens_circuit_after_backend_failures():
    class FailingAdapter:
        def __init__(self):
            self.calls = 0

        async def handle_virtual_scroll_request(self, *args, **kwargs):
            self.calls += 1
            raise RuntimeError("backend boom")

    async def _run():
        adapter = FailingAdapter()
        service = PivotRuntimeService(
            adapter_getter=lambda: adapter,
            session_gate=SessionRequestGate(),
            request_timeout_seconds=1,
            circuit_breaker_failures=1,
            circuit_breaker_cooldown_seconds=60,
        )
        state = PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "sales", "agg": "sum"}],
        )
        base_viewport = {
            "start": 0,
            "end": 20,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-circuit",
            "client_instance": "grid-circuit",
            "intent": "viewport",
        }
        first_context = PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="custom.viewport",
            viewport={**base_viewport, "window_seq": 1},
        )
        second_context = PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="custom.viewport",
            viewport={**base_viewport, "window_seq": 2},
        )

        first_response = await service.process_async(state, first_context)
        second_response = await service.process_async(state, second_context)

        assert first_response.status == "error"
        assert first_response.message == "database_execution_failed"
        assert "backend boom" not in first_response.message
        assert second_response.status == "error"
        assert "circuit" in second_response.message.lower()
        assert adapter.calls == 1

    asyncio.run(_run())


def test_runtime_service_includes_profile_when_requested():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="custom.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 2,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-profile",
            "client_instance": "client-profile",
            "intent": "viewport",
            "requestId": "req-profile-1",
            "cache_key": "client-cache-profile",
            "profile": True,
        },
    )
    state = PivotViewState(
        row_fields=["region"],
        val_configs=[{"field": "sales", "agg": "sum"}],
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert response.profile is not None
    assert response.profile["request"]["requestId"] == "req-profile-1"
    assert response.profile["request"]["viewMode"] == "pivot"
    assert response.profile["request"]["sessionId"] == "sess-profile"
    assert response.profile["request"]["clientInstance"] == "client-profile"
    assert response.profile["request"]["stateEpoch"] == 1
    assert response.profile["request"]["windowSeq"] == 2
    assert response.profile["request"]["abortGeneration"] == 1
    assert response.profile["request"]["cacheKey"] == "client-cache-profile"
    assert response.profile["request"]["lifecycleLane"] == "data"
    assert response.profile["request"]["cancellationOutcome"] == "not_cancelled"
    assert response.profile["service"]["totalMs"] is not None
    assert response.profile["adapter"]["operation"] == "virtual_scroll"
    assert response.profile["adapter"]["responseCacheKey"]
    assert isinstance(response.profile["adapter"]["cacheGeneration"], int)
    assert response.profile["controller"]["operation"] == "hierarchy_view"


def test_runtime_service_preserves_absolute_sort_metadata():
    adapter = _make_absolute_sort_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="risk_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-absolute-sort",
            "client_instance": "grid-absolute-sort",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["book"],
        val_configs=[{"field": "pnl", "agg": "sum"}],
        sorting=[{"id": "pnl_sum", "desc": True, "sortType": "absolute", "absoluteSort": True}],
        show_row_totals=False,
        show_col_totals=False,
    )

    response = service.process(state, context)

    assert response.status == "data"
    ordered_books = [
        row["book"]
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    ]
    assert ordered_books == ["Large Loss", "Mid Loss", "Gain", "Low"]


def test_runtime_service_drillthrough_preserves_request_metadata():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.drillThrough",
        viewport={
            "window_seq": 3,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-drill",
            "client_instance": "client-drill",
            "intent": "structural",
        },
    )
    state = PivotViewState(
        row_fields=["region", "country"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        drill_through={
            "row_path": "North",
            "row_fields": ["region"],
            "page": 0,
            "page_size": 1,
            "sort_col": "sales",
            "sort_dir": "desc",
            "filter": "",
        },
    )

    response = service.process(state, context)

    assert response.status == "drillthrough"
    assert response.drill_payload is not None
    assert response.drill_payload["page"] == 0
    assert response.drill_payload["pageSize"] == 1
    assert response.drill_payload["totalRows"] == 2
    assert response.drill_payload["rowPath"] == "North"
    assert response.drill_payload["rowFields"] == ["region"]
    assert len(response.drill_payload["rows"]) == 1
    assert response.drill_payload["rows"][0]["sales"] == 100


def test_request_context_accepts_camel_case_runtime_metadata():
    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.runtimeRequest",
        viewport={
            "start": 5,
            "end": 25,
            "windowSeq": 11,
            "stateEpoch": 3,
            "abortGeneration": 7,
            "sessionId": "sess-camel",
            "clientInstance": "client-camel",
            "cacheKey": "client-cache-camel",
            "intent": "viewport",
            "colStart": 2,
            "colEnd": 9,
            "needsColSchema": True,
            "includeGrandTotal": True,
        },
    )

    assert context.start_row == 5
    assert context.end_row == 25
    assert context.window_seq == 11
    assert context.state_epoch == 3
    assert context.abort_generation == 7
    assert context.session_id == "sess-camel"
    assert context.client_instance == "client-camel"
    assert context.cache_key == "client-cache-camel"
    assert context.col_start == 2
    assert context.col_end == 9
    assert context.needs_col_schema is True


def test_runtime_service_weighted_average_root_level_returns_rows():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "tenor": ["1M", "2W", "1D", "6Y"],
            "rate": [0.0310, 0.0280, 0.0250, 0.0450],
            "notional": [120.0, 80.0, 150.0, 60.0],
        }
    )
    adapter.controller.load_data_from_arrow("tenor_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="tenor_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-tenor-runtime",
            "client_instance": "grid-tenor-runtime",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["tenor"],
        val_configs=[
            {"field": "notional", "agg": "sum"},
            {"field": "rate", "agg": "weighted_avg", "weightField": "notional"},
        ],
        sorting=[{"id": "tenor", "desc": False, "semanticType": "tenor"}],
        filters={},
        expanded={},
        show_row_totals=False,
        show_col_totals=False,
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert response.total_rows == 4
    by_tenor = {
        row["tenor"]: row
        for row in (response.data or [])
        if isinstance(row, dict) and row.get("tenor")
    }
    assert set(by_tenor) == {"1D", "2W", "1M", "6Y"}
    assert by_tenor["1M"]["notional_sum"] == 120.0
    assert by_tenor["1M"]["rate_weighted_avg"] == pytest.approx(0.0310)


def test_runtime_service_batch_updates_refresh_visible_window():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    base_context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 8,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-update-batch",
            "client_instance": "grid-update-batch",
            "intent": "viewport",
            "needs_col_schema": True,
        },
    )
    base_state = PivotViewState(
        row_fields=["region", "country"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        expanded={"North": True, "South": True},
        show_col_totals=False,
    )

    initial_response = service.process(base_state, base_context)
    assert initial_response.status == "data"
    north_usa_before = next(
        row for row in (initial_response.data or [])
        if row.get("_path") == "North|||USA"
    )
    assert north_usa_before["sales_sum"] == 100

    update_response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={"North": True, "South": True},
            show_col_totals=False,
            cell_updates=[
                {"rowId": "North|||USA", "colId": "sales_sum", "value": 999},
                {"rowId": "South|||Brazil", "colId": "sales_sum", "value": 321},
            ],
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.cellUpdates",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 9,
                "state_epoch": 1,
                "abort_generation": 2,
                "session_id": "sess-update-batch",
                "client_instance": "grid-update-batch",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )

    assert update_response.status == "data"
    rows_by_path = {
        row.get("_path"): row
        for row in (update_response.data or [])
        if isinstance(row, dict) and row.get("_path")
    }
    assert rows_by_path["North|||USA"]["sales_sum"] == 999
    assert rows_by_path["South|||Brazil"]["sales_sum"] == 321
    assert rows_by_path["North"]["sales_sum"] == 1079
    assert rows_by_path["South"]["sales_sum"] == 391


def test_runtime_service_row_transaction_supports_add_remove_update_and_upsert():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={"North": True, "South": True, "West": True},
            show_col_totals=False,
            transaction_request={
                "keyFields": ["region", "country"],
                "refreshMode": "smart",
                "add": [
                    {"region": "West", "country": "Mexico", "sales": 50, "cost": 5},
                ],
                "remove": [
                    {"keys": {"region": "South", "country": "Chile"}},
                ],
                "update": [
                    {"keys": {"region": "South", "country": "Brazil"}, "values": {"sales": 321}},
                ],
                "upsert": [
                    {"keys": {"region": "North", "country": "Canada"}, "rowData": {"sales": 180}},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 30,
                "window_seq": 10,
                "state_epoch": 1,
                "abort_generation": 3,
                "session_id": "sess-transaction",
                "client_instance": "grid-transaction",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )

    assert response.status == "data"
    assert response.transaction_result is not None
    assert response.transaction_result["requested"] == {"add": 1, "remove": 1, "update": 1, "upsert": 1}
    assert response.transaction_result["applied"]["add"] == 1
    assert response.transaction_result["applied"]["remove"] == 1
    assert response.transaction_result["applied"]["update"] == 1
    assert response.transaction_result["applied"]["upsertUpdated"] == 1
    assert response.transaction_result["refreshMode"] == "structural"
    assert response.transaction_result["history"]["captureable"] is True
    assert response.transaction_result["inverseTransaction"]["refreshMode"] == "structural"
    assert response.transaction_result["inverseTransaction"]["remove"] == [
        {"keys": {"region": "West", "country": "Mexico"}}
    ]
    assert {"keys": {"region": "South", "country": "Brazil"}, "values": {"sales": 120}} in response.transaction_result["inverseTransaction"]["update"]
    assert {"keys": {"region": "North", "country": "Canada"}, "values": {"sales": 80}} in response.transaction_result["inverseTransaction"]["update"]
    assert {"region": "South", "country": "Chile", "sales": 70, "cost": 7} in response.transaction_result["inverseTransaction"]["add"]
    assert response.transaction_result["redoTransaction"]["refreshMode"] == "structural"
    assert {"region": "West", "country": "Mexico", "sales": 50, "cost": 5} in response.transaction_result["redoTransaction"]["add"]
    assert {"keys": {"region": "South", "country": "Chile"}} in response.transaction_result["redoTransaction"]["remove"]
    assert {"keys": {"region": "South", "country": "Brazil"}, "values": {"sales": 321}} in response.transaction_result["redoTransaction"]["update"]
    assert {"keys": {"region": "North", "country": "Canada"}, "rowData": {"region": "North", "country": "Canada", "sales": 180}} in response.transaction_result["redoTransaction"]["upsert"]
    rows_by_path = {
        row.get("_path"): row
        for row in (response.data or [])
        if isinstance(row, dict) and row.get("_path")
    }
    assert rows_by_path["North|||Canada"]["sales_sum"] == 180
    assert rows_by_path["South|||Brazil"]["sales_sum"] == 321
    assert rows_by_path["West|||Mexico"]["sales_sum"] == 50
    assert "South|||Chile" not in rows_by_path


def test_runtime_service_aggregate_sum_edit_propagates_across_duplicate_source_rows():
    adapter = _make_duplicate_group_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={"North": True, "South": True},
            show_col_totals=False,
            transaction_request={
                "refreshMode": "viewport",
                "update": [
                    {"rowId": "North|||USA", "colId": "sales_sum", "value": 180, "oldValue": 120},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 12,
                "state_epoch": 1,
                "abort_generation": 5,
                "session_id": "sess-aggregate-sum",
                "client_instance": "grid-aggregate-sum",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )

    assert response.status == "data"
    assert response.transaction_result is not None
    propagation = response.transaction_result["propagation"][0]
    assert propagation["aggregationFn"] == "sum"
    assert propagation["strategy"] == "equal_delta"
    assert propagation["execution"] == "set_based_sql"
    assert propagation["updatedRowCount"] == 2
    assert response.transaction_result["applied"]["update"] == 2
    inverse_update = response.transaction_result["inverseTransaction"]["update"][0]
    assert inverse_update["rowId"] == "North|||USA"
    assert inverse_update["colId"] == "sales_sum"
    assert inverse_update["value"] == pytest.approx(120)
    assert inverse_update["oldValue"] == pytest.approx(180)
    rows_by_path = {
        row.get("_path"): row
        for row in (response.data or [])
        if isinstance(row, dict) and row.get("_path")
    }
    assert rows_by_path["North|||USA"]["sales_sum"] == pytest.approx(180)
    assert rows_by_path["North"]["sales_sum"] == pytest.approx(260)
    persisted_rows = adapter.controller.con.table("sales_data").execute().to_dict("records")
    north_usa_sales = sorted(
        row["sales"]
        for row in persisted_rows
        if row["region"] == "North" and row["country"] == "USA"
    )
    assert north_usa_sales == pytest.approx([50.0, 130.0])

    undo_response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={"North": True, "South": True},
            show_col_totals=False,
            transaction_request=response.transaction_result["inverseTransaction"],
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 12_1,
                "state_epoch": 1,
                "abort_generation": 5,
                "session_id": "sess-aggregate-sum-undo",
                "client_instance": "grid-aggregate-sum",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )
    assert undo_response.status == "data"
    persisted_rows = adapter.controller.con.table("sales_data").execute().to_dict("records")
    north_usa_sales = sorted(
        row["sales"]
        for row in persisted_rows
        if row["region"] == "North" and row["country"] == "USA"
    )
    assert north_usa_sales == pytest.approx([20.0, 100.0])


def test_runtime_service_pivoted_aggregate_edit_resolves_column_scope():
    adapter = _make_duplicate_group_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region"],
            col_fields=["country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={},
            show_col_totals=False,
            transaction_request={
                "refreshMode": "viewport",
                "update": [
                    {"rowId": "North", "colId": "USA_sales_sum", "value": 180, "oldValue": 120},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 13,
                "state_epoch": 1,
                "abort_generation": 6,
                "session_id": "sess-pivoted-aggregate",
                "client_instance": "grid-pivoted-aggregate",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )

    assert response.status == "data"
    north_row = next(
        row for row in (response.data or [])
        if isinstance(row, dict) and row.get("_path") == "North"
    )
    assert north_row["USA_sales_sum"] == pytest.approx(180)
    assert north_row["Canada_sales_sum"] == pytest.approx(80)
    persisted_rows = adapter.controller.con.table("sales_data").execute().to_dict("records")
    north_canada_sales = [
        row["sales"]
        for row in persisted_rows
        if row["region"] == "North" and row["country"] == "Canada"
    ]
    assert north_canada_sales == pytest.approx([80.0])


def test_runtime_service_integer_sum_aggregate_edit_uses_balanced_distribution_and_reversible_history():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={},
            show_col_totals=False,
            transaction_request={
                "refreshMode": "viewport",
                "update": [
                    {"rowId": "North", "colId": "sales_sum", "value": 181, "oldValue": 180},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 13_1,
                "state_epoch": 1,
                "abort_generation": 6,
                "session_id": "sess-int-aggregate",
                "client_instance": "grid-int-aggregate",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )

    assert response.status == "data"
    assert response.transaction_result is not None
    propagation = response.transaction_result["propagation"][0]
    assert propagation["aggregationFn"] == "sum"
    assert propagation["strategy"] == "balanced_delta"
    assert propagation["execution"] == "set_based_sql"
    assert propagation["updatedRowCount"] == 1

    persisted_rows = adapter.controller.con.table("sales_data").execute().to_dict("records")
    north_sales = sorted(
        row["sales"]
        for row in persisted_rows
        if row["region"] == "North"
    )
    assert north_sales == [80, 101]

    inverse_update = response.transaction_result["inverseTransaction"]["update"][0]
    assert inverse_update == {
        "rowId": "North",
        "colId": "sales_sum",
        "value": 180.0,
        "oldValue": 181.0,
    }

    undo_response = service.process(
        PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={},
            show_col_totals=False,
            transaction_request=response.transaction_result["inverseTransaction"],
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 13_2,
                "state_epoch": 1,
                "abort_generation": 7,
                "session_id": "sess-int-aggregate-undo",
                "client_instance": "grid-int-aggregate",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )

    assert undo_response.status == "data"
    persisted_rows = adapter.controller.con.table("sales_data").execute().to_dict("records")
    north_sales = sorted(
        row["sales"]
        for row in persisted_rows
        if row["region"] == "North"
    )
    assert north_sales == [80, 100]


def test_runtime_service_patch_refresh_returns_visible_row_patch_instead_of_full_window():
    adapter = _make_duplicate_group_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={"North": True, "South": True},
            show_col_totals=False,
            transaction_request={
                "refreshMode": "patch",
                "visibleRowPaths": ["North", "North|||USA", "__grand_total__"],
                "visibleCenterColumnIds": ["sales_sum"],
                "update": [
                    {"rowId": "North|||USA", "colId": "sales_sum", "value": 180, "oldValue": 120},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 13_3,
                "state_epoch": 1,
                "abort_generation": 8,
                "session_id": "sess-patch-refresh",
                "client_instance": "grid-patch-refresh",
                "intent": "viewport",
                "needs_col_schema": False,
            },
        ),
    )

    assert response.status == "patched"
    assert response.transaction_result is not None
    assert response.transaction_result["refreshMode"] == "patch"
    assert response.patch_payload is not None
    patch_rows_by_path = {
        row.get("_path"): row
        for row in (response.patch_payload.get("rows") or [])
        if isinstance(row, dict) and row.get("_path")
    }
    assert patch_rows_by_path["North|||USA"]["sales_sum"] == pytest.approx(180)
    assert patch_rows_by_path["North"]["sales_sum"] == pytest.approx(260)
    assert patch_rows_by_path["__grand_total__"]["sales_sum"] == pytest.approx(380)


def test_runtime_service_patch_refresh_covers_visible_descendants_for_parent_edit():
    adapter = _make_duplicate_group_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={"East": True, "North": True, "South": True, "West": True},
            show_col_totals=False,
            transaction_request={
                "refreshMode": "patch",
                "visibleRowPaths": [
                    "North",
                    "North|||Canada",
                    "North|||USA",
                    "South",
                    "South|||Brazil",
                    "__grand_total__",
                ],
                "visibleCenterColumnIds": ["sales_sum"],
                "update": [
                    {"rowId": "North", "rowPath": "North", "colId": "sales_sum", "value": 300, "oldValue": 200},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 13_4,
                "state_epoch": 1,
                "abort_generation": 9,
                "session_id": "sess-patch-branch",
                "client_instance": "grid-patch-branch",
                "intent": "viewport",
                "needs_col_schema": False,
            },
        ),
    )

    assert response.status == "patched"
    assert response.patch_payload is not None
    patch_rows_by_path = {
        row.get("_path"): row
        for row in (response.patch_payload.get("rows") or [])
        if isinstance(row, dict) and row.get("_path")
    }
    assert response.transaction_result["deferredViewportRefresh"] is False
    assert response.patch_payload["deferredViewportRefresh"] is False
    assert list(patch_rows_by_path) == ["North", "North|||Canada", "North|||USA", "__grand_total__"]
    assert patch_rows_by_path["North"]["sales_sum"] == pytest.approx(300)
    assert patch_rows_by_path["North|||Canada"]["sales_sum"] == pytest.approx(113.33333333333334)
    assert patch_rows_by_path["North|||USA"]["sales_sum"] == pytest.approx(186.66666666666669)
    assert patch_rows_by_path["__grand_total__"]["sales_sum"] == pytest.approx(420)


def test_runtime_service_parent_aggregate_edit_supports_proportional_formula():
    adapter = _make_duplicate_group_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={"North": True, "South": True},
            show_col_totals=False,
            transaction_request={
                "refreshMode": "patch",
                "visibleRowPaths": ["North", "North|||Canada", "North|||USA", "__grand_total__"],
                "visibleCenterColumnIds": ["sales_sum"],
                "update": [
                    {
                        "rowId": "North",
                        "rowPath": "North",
                        "colId": "sales_sum",
                        "value": 260,
                        "oldValue": 200,
                        "propagationStrategy": "proportional",
                    },
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 13_5,
                "state_epoch": 1,
                "abort_generation": 10,
                "session_id": "sess-patch-proportional",
                "client_instance": "grid-patch-proportional",
                "intent": "viewport",
                "needs_col_schema": False,
            },
        ),
    )

    assert response.status == "patched"
    assert response.transaction_result is not None
    assert response.transaction_result["deferredViewportRefresh"] is False
    propagation = response.transaction_result["propagation"][0]
    assert propagation["strategy"] == "proportional"
    patch_rows_by_path = {
        row.get("_path"): row
        for row in (response.patch_payload.get("rows") or [])
        if isinstance(row, dict) and row.get("_path")
    }
    assert patch_rows_by_path["North"]["sales_sum"] == pytest.approx(260)
    assert patch_rows_by_path["North|||USA"]["sales_sum"] == pytest.approx(156)
    assert patch_rows_by_path["North|||Canada"]["sales_sum"] == pytest.approx(104)
    assert patch_rows_by_path["__grand_total__"]["sales_sum"] == pytest.approx(380)


def test_runtime_service_weighted_average_edit_shifts_source_rows_consistently():
    adapter = _make_weighted_average_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region"],
            val_configs=[{"field": "rate", "agg": "weighted_avg", "weightField": "notional"}],
            expanded={},
            show_col_totals=False,
            transaction_request={
                "refreshMode": "viewport",
                "update": [
                    {"rowId": "North", "colId": "rate_weighted_avg", "value": 0.2, "oldValue": 0.175},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="rate_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 14,
                "state_epoch": 1,
                "abort_generation": 7,
                "session_id": "sess-weighted-aggregate",
                "client_instance": "grid-weighted-aggregate",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )

    assert response.status == "data"
    assert response.transaction_result["propagation"][0]["aggregationFn"] == "weighted_avg"
    assert response.transaction_result["propagation"][0]["strategy"] == "uniform_shift"
    persisted_rows = adapter.controller.con.table("rate_data").execute().to_dict("records")
    north_rates = sorted(row["rate"] for row in persisted_rows if row["region"] == "North")
    assert north_rates == pytest.approx([0.125, 0.225])


def test_runtime_service_count_aggregate_edit_is_rejected():
    adapter = _make_duplicate_group_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "count"}],
            expanded={"North": True},
            show_col_totals=False,
            transaction_request={
                "refreshMode": "viewport",
                "update": [
                    {"rowId": "North|||USA", "colId": "sales_count", "value": 9, "oldValue": 2},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 15,
                "state_epoch": 1,
                "abort_generation": 8,
                "session_id": "sess-count-aggregate",
                "client_instance": "grid-count-aggregate",
                "intent": "viewport",
                "needs_col_schema": True,
            },
        ),
    )

    assert response.status == "data"
    assert response.transaction_result["applied"]["update"] == 0
    assert "Count-based aggregates cannot be edited" in response.transaction_result["warnings"][0]
    persisted_rows = adapter.controller.con.table("sales_data").execute().to_dict("records")
    north_usa_sales = sorted(
        row["sales"]
        for row in persisted_rows
        if row["region"] == "North" and row["country"] == "USA"
    )
    assert north_usa_sales == pytest.approx([20.0, 100.0])


def test_runtime_service_transaction_refresh_mode_none_returns_transaction_result_only():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            row_fields=["region", "country"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            transaction_request={
                "keyFields": ["region", "country"],
                "refreshMode": "none",
                "update": [
                    {"keys": {"region": "North", "country": "USA"}, "values": {"sales": 444}},
                ],
            },
        ),
        PivotRequestContext.from_frontend(
            table="sales_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 11,
                "state_epoch": 1,
                "abort_generation": 4,
                "session_id": "sess-transaction-none",
                "client_instance": "grid-transaction-none",
                "intent": "viewport",
            },
        ),
    )

    assert response.status == "transaction_applied"
    assert response.transaction_result is not None
    assert response.transaction_result["applied"]["update"] == 1
    assert response.transaction_result["refreshMode"] == "none"
    assert response.transaction_result["history"]["captureable"] is True
    assert response.transaction_result["inverseTransaction"]["refreshMode"] == "smart"
    assert response.transaction_result["inverseTransaction"]["update"] == [
        {"keys": {"region": "North", "country": "USA"}, "values": {"sales": 100}}
    ]
    assert response.transaction_result["redoTransaction"]["update"] == [
        {"keys": {"region": "North", "country": "USA"}, "values": {"sales": 444}}
    ]
    persisted_rows = adapter.controller.con.table("sales_data").execute().to_dict("records")
    north_usa = next(row for row in persisted_rows if row["region"] == "North" and row["country"] == "USA")
    assert north_usa["sales"] == 444


def test_initial_structural_load_includes_col_schema_payload_without_sentinel():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.rowFields",
        viewport=None,
    )
    state = PivotViewState(
        row_fields=["region", "country"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        filters={},
        sorting=[],
        expanded={},
        show_row_totals=False,
        show_col_totals=True,
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert isinstance(response.columns, list)
    assert isinstance(response.col_schema, dict)
    assert response.col_schema.get("columns")
    assert not any(
        isinstance(col, dict) and col.get("id") == "__col_schema"
        for col in response.columns
    )


def test_runtime_service_isolates_instances_by_client_instance():
    adapter = _make_adapter()
    gate = SessionRequestGate()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=gate)

    shared_viewport = {
        "start": 0,
        "end": 10,
        "window_seq": 5,
        "state_epoch": 2,
        "abort_generation": 2,
        "session_id": "sess-shared",
        "intent": "viewport",
    }

    context_a = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="custom.viewport",
        viewport={**shared_viewport, "client_instance": "grid-a"},
    )
    context_b = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="custom.viewport",
        viewport={**shared_viewport, "client_instance": "grid-b"},
    )

    state = PivotViewState(
        row_fields=["region"],
        val_configs=[{"field": "sales", "agg": "sum"}],
    )

    response_a = service.process(state, context_a)
    response_b = service.process(state, context_b)

    assert response_a.status == "data"
    assert response_b.status == "data"


def test_tree_runtime_service_adjacency_shows_roots_until_expanded():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(
        "tree_data",
        pa.Table.from_pydict(
            {
                "id": [1, 2, 3, 4],
                "parent_id": [None, 1, 1, 2],
                "name": ["Root", "Child A", "Child B", "Grandchild"],
                "sales": [100, 40, 60, 10],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="tree_data",
        trigger_prop="pivot-grid.runtimeRequest",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-tree",
            "client_instance": "grid-tree",
            "intent": "viewport",
        },
    )

    state = PivotViewState(
        view_mode="tree",
        tree_config={
            "sourceType": "adjacency",
            "idField": "id",
            "parentIdField": "parent_id",
            "labelField": "name",
            "valueFields": ["sales"],
        },
        detail_config={"enabled": True, "defaultKind": "records"},
    )

    collapsed_response = service.process(state, context)
    assert collapsed_response.status == "data"
    assert collapsed_response.total_rows == 1
    assert collapsed_response.data[0]["_id"] == "Root"
    assert collapsed_response.data[0]["_path"] == "1"
    assert collapsed_response.data[0]["_has_children"] is True

    expanded_response = service.process(
        PivotViewState(
            view_mode="tree",
            tree_config=state.tree_config,
            detail_config=state.detail_config,
            expanded={"1": True, "1|||2": True},
        ),
        PivotRequestContext.from_frontend(
            table="tree_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 2,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-tree",
                "client_instance": "grid-tree",
                "intent": "viewport",
            },
        ),
    )

    assert expanded_response.status == "data"
    assert expanded_response.total_rows == 4
    labels = [row["_id"] for row in expanded_response.data]
    assert labels == ["Root", "Child A", "Grandchild", "Child B"]
    depths = {row["_id"]: row["_depth"] for row in expanded_response.data}
    assert depths["Root"] == 0
    assert depths["Child A"] == 1
    assert depths["Grandchild"] == 2


def test_tree_runtime_service_adjacency_data_path_avoids_full_row_materialization(monkeypatch):
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(
        "tree_data",
        pa.Table.from_pydict(
            {
                "id": [1, 2, 3, 4],
                "parent_id": [None, 1, 1, 2],
                "name": ["Root", "Child A", "Child B", "Grandchild"],
                "sales": [100, 40, 60, 10],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    def fail_full_load(*_args, **_kwargs):
        raise AssertionError("tree data request should not materialize the full filtered row set")

    monkeypatch.setattr(service._tree_service, "_load_source_rows", fail_full_load)

    response = service.process(
        PivotViewState(
            view_mode="tree",
            tree_config={
                "sourceType": "adjacency",
                "idField": "id",
                "parentIdField": "parent_id",
                "labelField": "name",
                "valueFields": ["sales"],
            },
            detail_config={"enabled": True, "defaultKind": "records"},
            expanded={"1": True},
        ),
        PivotRequestContext.from_frontend(
            table="tree_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 3,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-tree-adj-fast",
                "client_instance": "grid-tree-adj-fast",
                "intent": "viewport",
            },
        ),
    )

    assert response.status == "data"
    assert response.total_rows == 3
    assert [row["_id"] for row in response.data] == ["Root", "Child A", "Child B"]


def test_tree_runtime_service_path_data_path_avoids_full_row_materialization(monkeypatch):
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(
        "tree_data",
        pa.Table.from_pydict(
            {
                "path": [
                    "Root",
                    "Root|||Child A",
                    "Root|||Child B",
                    "Root|||Child A|||Grandchild",
                ],
                "name": ["Root", "Child A", "Child B", "Grandchild"],
                "sales": [100, 40, 60, 10],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    def fail_full_load(*_args, **_kwargs):
        raise AssertionError("tree path request should not materialize the full filtered row set")

    monkeypatch.setattr(service._tree_service, "_load_source_rows", fail_full_load)

    response = service.process(
        PivotViewState(
            view_mode="tree",
            tree_config={
                "sourceType": "path",
                "pathField": "path",
                "labelField": "name",
                "valueFields": ["sales"],
            },
            detail_config={"enabled": True, "defaultKind": "records"},
            expanded={"Root": True, "Root|||Child A": True},
        ),
        PivotRequestContext.from_frontend(
            table="tree_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 4,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-tree-path-fast",
                "client_instance": "grid-tree-path-fast",
                "intent": "viewport",
            },
        ),
    )

    assert response.status == "data"
    assert response.total_rows == 4
    assert [row["_id"] for row in response.data] == ["Root", "Child A", "Grandchild", "Child B"]


def test_tree_runtime_service_parent_id_mode_alias_and_group_default_expanded():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(
        "tree_data",
        pa.Table.from_pydict(
            {
                "id": [1, 2, 3, 4],
                "parent_id": [None, 1, 1, 2],
                "name": ["Root", "Child A", "Child B", "Grandchild"],
                "sales": [100, 40, 60, 10],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            view_mode="tree",
            tree_config={
                "mode": "parentId",
                "idField": "id",
                "parentIdField": "parent_id",
                "labelField": "name",
                "valueFields": ["sales"],
                "groupDefaultExpanded": 1,
            },
            detail_config={"enabled": True, "defaultKind": "records"},
        ),
        PivotRequestContext.from_frontend(
            table="tree_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 5,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-tree-parent-id",
                "client_instance": "grid-tree-parent-id",
                "intent": "viewport",
            },
        ),
    )

    assert response.status == "data"
    assert response.total_rows == 3
    assert [row["_id"] for row in response.data] == ["Root", "Child A", "Child B"]
    assert response.data[0]["_is_expanded"] is True


def test_tree_runtime_service_explicit_expanded_state_overrides_group_default_expanded():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(
        "tree_data",
        pa.Table.from_pydict(
            {
                "id": [1, 2, 3, 4],
                "parent_id": [None, 1, 1, 2],
                "name": ["Root", "Child A", "Child B", "Grandchild"],
                "sales": [100, 40, 60, 10],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            view_mode="tree",
            tree_config={
                "mode": "parentId",
                "idField": "id",
                "parentIdField": "parent_id",
                "labelField": "name",
                "valueFields": ["sales"],
                "groupDefaultExpanded": 1,
            },
            detail_config={"enabled": True, "defaultKind": "records"},
            expanded={"1": False},
        ),
        PivotRequestContext.from_frontend(
            table="tree_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 6,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-tree-parent-id-override",
                "client_instance": "grid-tree-parent-id-override",
                "intent": "viewport",
            },
        ),
    )

    assert response.status == "data"
    assert response.total_rows == 1
    assert [row["_id"] for row in response.data] == ["Root"]
    assert response.data[0]["_is_expanded"] is False


def test_tree_runtime_service_open_by_default_paths_expand_specific_branch():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(
        "tree_data",
        pa.Table.from_pydict(
            {
                "path": [
                    "Root",
                    "Root|||Child A",
                    "Root|||Child B",
                    "Root|||Child A|||Grandchild",
                ],
                "name": ["Root", "Child A", "Child B", "Grandchild"],
                "sales": [100, 40, 60, 10],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            view_mode="tree",
            tree_config={
                "sourceType": "path",
                "pathField": "path",
                "labelField": "name",
                "valueFields": ["sales"],
                "openByDefault": [["Root"], ["Root", "Child A"]],
            },
            detail_config={"enabled": True, "defaultKind": "records"},
        ),
        PivotRequestContext.from_frontend(
            table="tree_data",
            trigger_prop="pivot-grid.runtimeRequest",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 7,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-tree-open-by-default",
                "client_instance": "grid-tree-open-by-default",
                "intent": "viewport",
            },
        ),
    )

    assert response.status == "data"
    assert response.total_rows == 4
    assert [row["_id"] for row in response.data] == ["Root", "Child A", "Grandchild", "Child B"]


@pytest.mark.parametrize("member", [None, "", "A|||B", "A", "B"])
def test_pivot_detail_preserves_typed_group_identity(member):
    from pivot_engine.core.identity import CanonicalPathCodec

    adapter = create_tanstack_adapter(backend_uri=":memory:")
    try:
        adapter.controller.load_data_from_arrow("d", pa.table({
            "region": [None, "", "A|||B", "A", "B"], "amount": [1, 2, 3, 4, 5],
        }))
        service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
        # Older grids used the ordinary display path as the detail cache key.
        key = member if member == "A" else CanonicalPathCodec.encode([member])
        response = service.process(
            PivotViewState(
                row_fields=["region"], val_configs=[{"field": "amount", "agg": "sum"}],
                detail_request={"rowPath": member or "", "rowKey": key, "rowFields": ["region"]},
            ),
            PivotRequestContext(table="d", trigger_prop="pivot-grid.detailRequest"),
        )
        assert response.status == "detail_data", response.message
        assert response.detail_payload["rowKey"] == key
        assert [row["region"] for row in response.detail_payload["rows"]] == [member]
    finally:
        adapter.controller.close()


def test_tree_detail_request_returns_records_payload():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow(
        "tree_data",
        pa.Table.from_pydict(
            {
                "id": [1, 2, 3, 4],
                "parent_id": [None, 1, 1, 2],
                "name": ["Root", "Child A", "Child B", "Grandchild"],
                "sales": [100, 40, 60, 10],
            }
        ),
    )
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    response = service.process(
        PivotViewState(
            view_mode="tree",
            tree_config={
                "sourceType": "adjacency",
                "idField": "id",
                "parentIdField": "parent_id",
                "labelField": "name",
                "valueFields": ["sales"],
            },
            detail_config={"enabled": True, "defaultKind": "records"},
            detail_request={
                "rowPath": "1",
                "rowKey": "1",
                "page": 0,
                "pageSize": 10,
                "detailKind": "records",
            },
        ),
        PivotRequestContext.from_frontend(
            table="tree_data",
            trigger_prop="pivot-grid.detailRequest",
            viewport={
                "window_seq": 3,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-tree",
                "client_instance": "grid-tree",
                "intent": "structural",
            },
        ),
    )

    assert response.status == "detail_data"
    assert response.detail_payload is not None
    assert response.detail_payload["rowPath"] == "1"
    assert response.detail_payload["detailKind"] == "records"
    assert response.detail_payload["totalRows"] == 4
    assert [row["name"] for row in response.detail_payload["rows"]] == [
        "Root",
        "Child A",
        "Child B",
        "Grandchild",
    ]


def test_collapsed_hierarchy_total_rows_counts_only_visible_root_level():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "cost": [1, 1, 1, 1, 2, 2, 2, 2],
            "region": ["North", "North", "South", "South", "North", "North", "South", "South"],
            "country": ["USA", "Canada", "USA", "Canada", "USA", "Canada", "USA", "Canada"],
            "date": ["2023-01-01", "2023-01-02", "2023-01-01", "2023-01-02"] * 2,
            "sales": [10, 20, 30, 40, 50, 60, 70, 80],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 50,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-collapsed",
            "client_instance": "grid-collapsed",
            "intent": "viewport",
            "include_grand_total": True,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["cost", "region", "country"],
        col_fields=["date"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        filters={},
        sorting=[],
        expanded={},
        show_row_totals=False,
        show_col_totals=True,
    )

    response = service.process(state, context)

    # Collapsed tree should contain only root-level groups + grand total.
    assert response.status == "data"
    assert response.total_rows == 3
    assert isinstance(response.data, list)
    assert len(response.data) == 3


def test_runtime_service_ignores_stale_expanded_paths_across_row_field_type_changes():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "sales": [998, 998, 1],
            "region": ["West", "South", "North"],
            "country": ["USA", "Canada", "Brazil"],
            "cost": [5, 6, 7],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.expanded",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 7,
            "state_epoch": 3,
            "abort_generation": 3,
            "session_id": "sess-stale-expanded",
            "client_instance": "grid-stale-expanded",
            "intent": "expansion",
            "include_grand_total": True,
        },
    )
    state = PivotViewState(
        row_fields=["sales", "region"],
        val_configs=[{"field": "cost", "agg": "sum"}],
        expanded={
            "998": True,
            "West": True,
            "South": True,
        },
        show_row_totals=False,
        show_col_totals=True,
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert response.total_rows == 5
    child_rows = [
        row for row in (response.data or [])
        if isinstance(row, dict) and row.get("depth") == 1 and row.get("sales") == 998
    ]
    assert len(child_rows) == 2
    assert {row.get("region") for row in child_rows} == {"West", "South"}


def test_runtime_service_ignores_stale_deeper_expanded_paths_after_row_field_change():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "sales": [998, 998, 1],
            "region": ["West", "South", "North"],
            "country": ["USA", "Canada", "Brazil"],
            "cost": [5, 6, 7],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.expanded",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 8,
            "state_epoch": 3,
            "abort_generation": 3,
            "session_id": "sess-stale-expanded-deep",
            "client_instance": "grid-stale-expanded-deep",
            "intent": "expansion",
            "include_grand_total": True,
        },
    )
    state = PivotViewState(
        row_fields=["sales", "region", "country"],
        val_configs=[{"field": "cost", "agg": "sum"}],
        expanded={
            "998": True,
            "998|||West": True,
            "South|||Canada": True,
        },
        show_row_totals=False,
        show_col_totals=True,
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert response.total_rows == 6
    visible_paths = [row.get("_path") for row in (response.data or []) if isinstance(row, dict)]
    assert "998|||West|||USA" in visible_paths
    assert "998|||South|||Canada" not in visible_paths


def test_runtime_service_preserves_sorting_when_stale_expanded_paths_are_dropped():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "sales": [998, 998, 1],
            "region": ["West", "South", "North"],
            "country": ["USA", "Canada", "Brazil"],
            "cost": [5, 6, 7],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.expanded",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 9,
            "state_epoch": 3,
            "abort_generation": 3,
            "session_id": "sess-stale-expanded-sort",
            "client_instance": "grid-stale-expanded-sort",
            "intent": "expansion",
            "include_grand_total": True,
        },
    )
    state = PivotViewState(
        row_fields=["sales", "region"],
        val_configs=[{"field": "cost", "agg": "sum"}],
        sorting=[{"id": "cost_sum", "desc": True}],
        expanded={
            "998": True,
            "West": True,
            "South": True,
        },
        show_row_totals=False,
        show_col_totals=True,
    )

    response = service.process(state, context)

    assert response.status == "data"
    top_level_rows = [
        row for row in (response.data or [])
        if isinstance(row, dict) and row.get("depth") == 0 and not row.get("_isTotal")
    ]
    assert [row.get("sales") for row in top_level_rows] == [998, 1]


def test_curve_pillar_tenor_sort_uses_hidden_sort_key_and_keeps_display_field():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "Curve Pillar": ["1M", "2W", "1D", "1M", "2W", "1D"],
            "__sortkey__Curve Pillar": [30, 14, 1, 30, 14, 1],
            "sales": [3, 2, 1, 6, 5, 4],
        }
    )
    adapter.controller.load_data_from_arrow("curve_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="curve_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-curve-sort",
            "client_instance": "grid-curve-sort",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["Curve Pillar"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        sorting=[{"id": "Curve Pillar", "desc": False}],
        sort_options={
            "columnOptions": {
                "Curve Pillar": {
                    "sortType": "curve_pillar_tenor",
                    "sortKeyField": "__sortkey__Curve Pillar",
                }
            }
        },
        show_row_totals=False,
        show_col_totals=False,
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert isinstance(response.data, list)

    ordered_labels = [
        row.get("Curve Pillar")
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    ]
    assert ordered_labels == ["1D", "2W", "1M"]
    assert all(
        "__sortkey__Curve Pillar" not in row
        for row in response.data
        if isinstance(row, dict)
    )


def test_custom_category_parent_expands_curve_pillar_children_with_hidden_sort_key():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "desk": ["Rates", "Rates", "Rates", "Rates", "Rates", "Credit", "Credit", "Credit", "Credit", "Credit"],
            "Curve Pillar": ["1M", "2W", "1D", "6Y", "3M", "1M", "2W", "1D", "6Y", "10Y"],
            "__sortkey__Curve Pillar": [30, 14, 1, 2190, 90, 30, 14, 1, 2190, 3650],
            "pv01": [10, 20, 30, 40, 50, 15, 25, 35, 45, 55],
        }
    )
    adapter.controller.load_data_from_arrow("curve_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    category_field = "__custom_category__desk_contains_a"
    custom_dimension = {
        "id": "desk_contains_a",
        "field": category_field,
        "name": "Desk contains a",
        "fallbackLabel": "Other",
        "rules": [
            {
                "id": "has_a",
                "label": "Has A",
                "condition": {
                    "op": "AND",
                    "clauses": [
                        {"field": "desk", "operator": "contains", "value": "a"},
                    ],
                },
            }
        ],
    }

    response = service.process(
        PivotViewState(
            row_fields=[category_field, "Curve Pillar"],
            val_configs=[{"field": "pv01", "agg": "sum"}],
            custom_dimensions=[custom_dimension],
            sorting=[{"id": "Curve Pillar", "desc": False}],
            sort_options={
                "columnOptions": {
                    "Curve Pillar": {
                        "sortType": "curve_pillar_tenor",
                        "sortKeyField": "__sortkey__Curve Pillar",
                    }
                }
            },
            expanded={"Has A": True},
            show_row_totals=False,
            show_col_totals=False,
        ),
        PivotRequestContext.from_frontend(
            table="curve_data",
            trigger_prop="curve-pivot-grid.viewport",
            viewport={
                "start": 0,
                "end": 20,
                "window_seq": 1,
                "state_epoch": 1,
                "abort_generation": 1,
                "session_id": "sess-custom-category-curve",
                "client_instance": "grid-custom-category-curve",
                "intent": "viewport",
                "include_grand_total": False,
                "needs_col_schema": True,
            },
        ),
    )

    assert response.status == "data"
    paths = [row.get("_path") for row in response.data if isinstance(row, dict)]
    assert "Has A|||1D" in paths
    assert "Has A|||2W" in paths
    assert "Has A|||1M" in paths
    assert [
        row.get("Curve Pillar")
        for row in response.data
        if isinstance(row, dict) and row.get("_path", "").startswith("Has A|||")
    ] == ["1D", "2W", "1M", "3M", "6Y"]
    assert all(
        "__sortkey__Curve Pillar" not in row
        for row in response.data
        if isinstance(row, dict)
    )


def test_chart_request_returns_chart_data_payload():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.chartRequest",
        viewport={
            "start": 0,
            "end": 10,
            "col_start": 0,
            "col_end": 0,
            "window_seq": 3,
            "state_epoch": 2,
            "abort_generation": 2,
            "session_id": "sess-chart",
            "client_instance": "grid-chart",
            "intent": "chart",
            "include_grand_total": True,
            "needs_col_schema": False,
        },
    )
    state = PivotViewState(
        row_fields=["region", "country"],
        col_fields=[],
        val_configs=[{"field": "sales", "agg": "sum"}],
        filters={},
        sorting=[],
        expanded={},
        show_row_totals=False,
        show_col_totals=True,
        chart_request={
            "needs_col_schema": False,
            "pane_id": "chart-pane-1",
            "request_signature": "sig-1",
        },
    )

    response = service.process(state, context)

    assert response.status == "chart_data"
    assert isinstance(response.chart_data, dict)
    assert isinstance(response.chart_data.get("rows"), list)
    assert response.chart_data.get("stateEpoch") == 2
    assert response.chart_data.get("paneId") == "chart-pane-1"
    assert response.chart_data.get("requestSignature") == "sig-1"


def test_report_mode_sorts_and_trims_visible_siblings_by_metric():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "region": ["North", "North", "South", "South", "East", "East"],
            "country": ["USA", "Canada", "Brazil", "Chile", "Japan", "China"],
            "sales": [100, 80, 120, 70, 90, 60],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-report-sort",
            "client_instance": "grid-report-sort",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["region", "country"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        expanded=True,
        show_row_totals=False,
        show_col_totals=False,
        view_mode="report",
        report_def={
            "levels": [
                {
                    "field": "region",
                    "label": "Region",
                    "topN": 2,
                    "sortBy": "sales_sum",
                    "sortDir": "desc",
                },
                {
                    "field": "country",
                    "label": "Country",
                    "topN": 1,
                    "sortBy": "sales_sum",
                    "sortDir": "asc",
                },
            ]
        },
    )

    response = service.process(state, context)

    assert response.status == "data"
    visible_rows = [
        (row.get("depth"), row.get("_id"))
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    ]
    assert visible_rows == [
        (0, "South"),
        (1, "Chile"),
        (1, "Other"),
        (0, "North"),
        (1, "Canada"),
        (1, "Other"),
        (0, "Other"),
    ]
    assert response.total_rows == 7
    assert response.data[0].get("_levelLabel") == "Region"
    assert response.data[1].get("_levelLabel") == "Country"
    assert response.data[1].get("_groupTotalCount") == 2
    assert response.data[2].get("_isOther") is True
    assert response.data[2].get("sales_sum") == 120
    assert response.data[5].get("_isOther") is True
    assert response.data[5].get("sales_sum") == 100
    assert response.data[6].get("_isOther") is True
    assert response.data[6].get("sales_sum") == 150
    assert "__reportSortBy" not in response.data[0]
    assert "__reportSortDir" not in response.data[0]


def test_branching_report_can_use_custom_category_as_level():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    custom_dimension = {
        "id": "sales_band",
        "field": "__custom_category__sales_band",
        "name": "Sales Band",
        "fallbackLabel": "Small",
        "rules": [
            {
                "id": "large",
                "label": "Large",
                "condition": {
                    "op": "AND",
                    "clauses": [
                        {"field": "sales", "operator": "gte", "value": 100},
                    ],
                },
            }
        ],
    }

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-report-custom-category",
            "client_instance": "grid-report-custom-category",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["__custom_category__sales_band"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        custom_dimensions=[custom_dimension],
        expanded=True,
        show_row_totals=False,
        show_col_totals=False,
        view_mode="report",
        report_def={
            "levels": [
                {
                    "field": "__custom_category__sales_band",
                    "label": "Sales Band",
                    "sortBy": "sales_sum",
                    "sortDir": "desc",
                },
            ]
        },
    )

    response = service.process(state, context)

    assert response.status == "data"
    visible_rows = [
        (row.get("_levelLabel"), row.get("_id"), row.get("sales_sum"))
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    ]
    assert visible_rows == [
        ("Sales Band", "Large", 220),
        ("Sales Band", "Small", 150),
    ]


def test_branching_report_topn_adds_other_aggregate_row():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-report-other",
            "client_instance": "grid-report-other",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["region"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        expanded=True,
        show_row_totals=False,
        show_col_totals=False,
        view_mode="report",
        report_def={
            "root": {
                "field": "region",
                "label": "Region",
                "topN": 1,
                "sortBy": "sales_sum",
                "sortDir": "desc",
            }
        },
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert [
        (row.get("depth"), row.get("_id"), row.get("sales_sum"), row.get("_isOther"))
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    ] == [
        (0, "South", 190, None),
        (0, "Other", 180, True),
    ]
    assert response.total_rows == 2


def test_report_mode_conditional_children_override_child_rules():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-report-conditional",
            "client_instance": "grid-report-conditional",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["region", "country"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        expanded=True,
        show_row_totals=False,
        show_col_totals=False,
        view_mode="report",
        report_def={
            "levels": [
                {
                    "field": "region",
                    "label": "Region",
                    "conditionalChildren": {
                        "South": {
                            "field": "country",
                            "label": "South Country",
                            "topN": 1,
                            "sortBy": "sales_sum",
                            "sortDir": "desc",
                        },
                        "*": {
                            "field": "country",
                            "label": "Country",
                            "topN": 1,
                            "sortBy": "sales_sum",
                            "sortDir": "asc",
                        },
                    },
                }
            ]
        },
    )

    response = service.process(state, context)

    assert response.status == "data"
    visible_rows = [
        (row.get("depth"), row.get("_id"), row.get("_levelLabel"))
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    ]
    assert visible_rows == [
        (0, "North", "Region"),
        (1, "Canada", "Country"),
        (1, "Other", "Country"),
        (0, "South", "Region"),
        (1, "Brazil", "South Country"),
        (1, "Other", "South Country"),
    ]
    assert response.total_rows == 6


def test_branching_report_root_supports_per_value_child_fields():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "region": ["North", "North", "East", "East", "East"],
            "country": ["USA", "Canada", "France", "Germany", "France"],
            "product": ["A", "B", "C", "D", "C"],
            "sales": [100, 80, 90, 60, 30],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-branch-tree",
            "client_instance": "grid-branch-tree",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["region", "product", "country"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        expanded={"North": True, "East": True},
        show_row_totals=False,
        show_col_totals=False,
        view_mode="report",
        report_def={
            "root": {
                "field": "region",
                "label": "Region",
                "sortBy": "sales_sum",
                "sortDir": "desc",
                "childrenByValue": {
                    "North": {
                        "field": "product",
                        "label": "North Product",
                        "sortBy": "sales_sum",
                        "sortDir": "desc",
                    },
                    "East": {
                        "field": "country",
                        "label": "East Country",
                        "sortBy": "sales_sum",
                        "sortDir": "desc",
                    },
                },
            }
        },
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert [
        (row.get("depth"), row.get("_id"), row.get("_levelField"))
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    ] == [
        (0, "East", "region"),
        (1, "France", "country"),
        (1, "Germany", "country"),
        (0, "North", "region"),
        (1, "A", "product"),
        (1, "B", "product"),
    ]
    assert response.data[1].get("_pathFields") == ["region", "country"]
    assert response.data[4].get("_pathFields") == ["region", "product"]
    assert response.total_rows == 6


def test_branching_report_branches_override_default_child_for_matching_row():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    table = pa.Table.from_pydict(
        {
            "region": ["North", "North", "East", "East", "East"],
            "country": ["USA", "Canada", "France", "Germany", "France"],
            "product": ["A", "B", "C", "D", "C"],
            "sales": [100, 80, 90, 50, 20],
        }
    )
    adapter.controller.load_data_from_arrow("sales_data", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-branch-override",
            "client_instance": "grid-branch-override",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["region", "country", "product"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        expanded={"North": True, "East": True},
        show_row_totals=False,
        show_col_totals=False,
        view_mode="report",
        report_def={
            "root": {
                "field": "region",
                "label": "Region",
                "sortBy": "sales_sum",
                "sortDir": "desc",
                "defaultChild": {
                    "field": "country",
                    "label": "Country",
                    "sortBy": "sales_sum",
                    "sortDir": "desc",
                },
                "branches": [
                    {
                        "label": "North Segment",
                        "condition": {
                            "op": "AND",
                            "clauses": [
                                {
                                    "field": "region",
                                    "operator": "eq",
                                    "value": "North",
                                    "values": [],
                                }
                            ],
                        },
                        "child": {
                            "field": "product",
                            "label": "North Product",
                            "sortBy": "sales_sum",
                            "sortDir": "desc",
                        },
                    }
                ],
            }
        },
    )

    response = service.process(state, context)

    assert response.status == "data"
    assert [
        (row.get("depth"), row.get("_id"), row.get("_levelField"))
        for row in response.data
        if isinstance(row, dict) and not row.get("_isTotal")
    ] == [
        (0, "North", "region"),
        (1, "A", "product"),
        (1, "B", "product"),
        (0, "East", "region"),
        (1, "France", "country"),
        (1, "Germany", "country"),
    ]
    assert response.data[1].get("_pathFields") == ["region", "product"]
    assert response.data[4].get("_pathFields") == ["region", "country"]
    assert response.data[0].get("_id") == "North"
    assert response.data[0].get("_label") == "North Segment"
    assert response.total_rows == 6


def test_branching_report_emits_format_and_debug_metadata():
    adapter = _make_adapter()
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())

    context = PivotRequestContext.from_frontend(
        table="sales_data",
        trigger_prop="pivot-grid.viewport",
        viewport={
            "start": 0,
            "end": 20,
            "window_seq": 1,
            "state_epoch": 1,
            "abort_generation": 1,
            "session_id": "sess-report-format-debug",
            "client_instance": "grid-report-format-debug",
            "intent": "viewport",
            "include_grand_total": False,
            "needs_col_schema": True,
        },
    )
    state = PivotViewState(
        row_fields=["region", "country"],
        val_configs=[{"field": "sales", "agg": "sum"}],
        expanded=True,
        show_row_totals=False,
        show_col_totals=False,
        view_mode="report",
        report_def={
            "root": {
                "field": "region",
                "label": "Region",
                "format": {
                    "indent": 12,
                    "bold": True,
                    "rowColor": "#eef2ff",
                    "labelPrefix": "[",
                    "labelSuffix": "]",
                    "numberFormat": "currency:$",
                    "borderStyle": "solid",
                    "borderColor": "#334155",
                    "borderWidth": 2,
                },
                "defaultChild": {
                    "field": "country",
                    "label": "Country",
                },
            }
        },
    )

    response = service.process(state, context)

    assert response.status == "data"
    north = next(row for row in response.data if row.get("_id") == "North")
    assert north.get("_reportDisplayLabel") == "[North]"
    assert north.get("_reportFormat")["bold"] is True
    assert north.get("_reportFormat")["borderStyle"] == "solid"
    assert north.get("_reportFormat")["borderWidth"] == 2
    assert north.get("_reportDebug")["levelField"] == "region"
    assert north.get("_reportDebug")["childrenSource"] == "Default children"


def test_runtime_service_all_rows_export_includes_every_pivot_column_beyond_the_viewport():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    members = [f"M{index:02d}" for index in range(30)]
    adapter.controller.load_data_from_arrow(
        "wide_export_data",
        pa.Table.from_pydict({
            "region": [("North", "South")[index % 2] for index in range(60)],
            "member": [members[index % 30] for index in range(60)],
            "sales": [float(index) for index in range(60)],
        }),
    )
    adapter.bounded_pivot_export_capable = False  # the windowed (core) export path, not the bounded pager
    service = PivotRuntimeService(adapter_getter=lambda: adapter, session_gate=SessionRequestGate())
    response = service.process(
        PivotViewState(
            row_fields=["region"],
            col_fields=["member"],
            val_configs=[{"field": "sales", "agg": "sum"}],
            expanded={},
            layout_mode="hierarchy",
            export_request={"format": "csv", "rowStart": 0, "rowEnd": 1, "allRows": True},
        ),
        PivotRequestContext(
            table="wide_export_data",
            trigger_prop="pivot.runtimeRequest",
            session_id="wide-export",
            client_instance="wide-export-client",
            state_epoch=1,
            window_seq=1,
            viewport_active=True,
            start_row=0,
            end_row=1,
            col_start=0,
            col_end=4,  # the viewport shows five member columns
        ),
    )
    assert response.status == "export"
    content_path = response.export_payload["contentPath"]
    try:
        with open(content_path, encoding="utf-8-sig", newline="") as export_file:
            text = export_file.read()
        assert all(member in text for member in members), text[:400]
    finally:
        if os.path.exists(content_path):
            os.remove(content_path)
