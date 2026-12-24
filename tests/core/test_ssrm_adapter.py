"""AG Grid SSRM adapter (docs/architecture/AG_GRID_SSRM.md).

Requests are AG Grid 36.2 ``IServerSideGetRowsRequest`` bodies, as ``reference/ag_grid_36_2`` sends them.
Values are the reference's expected values (``tests/fixture.test.ts``). Two deliberate differences:
text orders by binary collation (REQ-BACK-002), not the reference's ``en-GB`` collator; ``first``/``last``
are refused (a set of records has no row order, REQ-AGG-008) instead of using file order.
"""

from __future__ import annotations

import asyncio
import json
import pathlib
from dataclasses import replace

import ibis
import pyarrow as pa
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from pivot_engine.core.identity import CanonicalPathCodec, CanonicalScalarCodec
from pivot_engine.core.ir import Predicate, PredicateGroup, SortKey, Window
from pivot_engine.transport.ssrm import (
    GROUP_AUTO_COLUMN_ID, ID_FIELD, LABELS_FIELD, SsrmOptions, SsrmRequestError, filter_predicates, plan_request,
    read_filter_values, read_rows,
)

from ..oracle.ir_adapter import oracle_children, oracle_rows
from .test_core_semantics import RECORDS, _table, examples

_DATA = pathlib.Path(__file__).resolve().parents[1] / "data" / "flagship_parity_rows.json"
REFERENCE = SsrmOptions(pivot_result_field_separator="|", pivot_row_total_label="Total")


def _cols(*names, agg=None):
    return [{"id": n, "field": n, "displayName": n, **({"aggFunc": agg} if agg else {})} for n in names]


BASE = {
    "startRow": 0, "endRow": 50,
    "rowGroupCols": _cols("region", "account"), "groupKeys": [],
    "pivotCols": _cols("period"), "valueCols": _cols("ventes_€", "unités", "écart", agg="sum"),
    "pivotMode": True, "filterModel": {"scope": {"filterType": "set", "values": ["Included"]}}, "sortModel": [],
}


@pytest.fixture(scope="module")
def flagship():
    rows = json.loads(_DATA.read_text(encoding="utf-8"))["rows"]
    con = ibis.duckdb.connect()
    con.create_table("flagship", pa.Table.from_pylist(rows))
    return con


def _rows(con, request, options=REFERENCE):
    return read_rows(request, con.table, dataset="flagship", options=options)


# --------------------------------------------------------------------- the reference's scenarios


def test_root_groups_pivot_fields_and_grand_total(flagship):
    result = _rows(flagship, BASE)
    assert result["rowCount"] == 2
    assert result["pivotResultFields"] == [
        "Q1|ventes_€", "Q1|unités", "Q1|écart", "Q2|ventes_€", "Q2|unités", "Q2|écart",
        "Total|ventes_€", "Total|unités", "Total|écart",
    ]
    by_region = {r[LABELS_FIELD]["region"]: r for r in result["rowData"]}
    assert [r[LABELS_FIELD]["region"] for r in result["rowData"]] == ["München", "Éclair"]  # binary order (REQ-BACK-002)
    assert (by_region["Éclair"]["Q1|ventes_€"], by_region["Éclair"]["Q2|ventes_€"]) == (100.25, 20)
    assert (by_region["München"]["Q1|ventes_€"], by_region["München"]["Q2|ventes_€"]) == (49.75, 30)
    assert by_region["Éclair"]["Total|ventes_€"] == 120.25
    assert by_region["München"]["Total|ventes_€"] == 79.75
    grand = result["grandTotalData"]
    assert (grand["Q1|ventes_€"], grand["Q2|ventes_€"], grand["Q1|unités"], grand["Q2|unités"]) == (150, 50, 5, 5)
    assert (grand["Q1|écart"], grand["Q2|écart"]) == (-8.25, 1.5)
    assert (grand["ventes_€"], grand["unités"], grand["écart"], grand["Total|ventes_€"]) == (200, 10, -6.75, 200)


def test_child_route_uses_group_keys_and_the_window(flagship):
    result = _rows(flagship, {**BASE, "groupKeys": ["Éclair"], "startRow": 0, "endRow": 1})
    assert result["rowCount"] == 1
    assert [(r[LABELS_FIELD]["account"], r["Q1|ventes_€"]) for r in result["rowData"]] == [("東京", 100.25)]
    assert "grandTotalData" not in result  # only the root level carries it
    row = result["rowData"][0]
    assert CanonicalScalarCodec.decode(row["account"]) == "東京"  # the grouped field is the typed key
    assert CanonicalPathCodec.decode(row[ID_FIELD]) == ("Éclair", "東京")


def test_typed_group_keys_round_trip(flagship):
    """AG Grid sends the grouped field's value back as the key: the typed member, not its text."""
    root = _rows(flagship, BASE)
    key = next(r["region"] for r in root["rowData"] if r[LABELS_FIELD]["region"] == "München")
    assert _rows(flagship, {**BASE, "groupKeys": [key]})["rowData"][0][LABELS_FIELD]["account"] == "القاهرة"


def test_leaf_route_returns_the_records(flagship):
    result = _rows(flagship, {**BASE, "groupKeys": ["München", "القاهرة"]})
    assert result["rowCount"] == 2
    assert [r["rowId"] for r in result["rowData"]] == ["q1-munchen", "q2-munchen"]
    assert result["rowData"][1]["copyUnicode"] == "Éclair München 東京 القاهرة 🚀"
    assert result["rowData"][1]["copyNull"] is None


def test_sorted_and_windowed_groups(flagship):
    request = {**BASE, "pivotMode": False, "pivotCols": [], "sortModel": [{"colId": "region", "sort": "desc"}],
               "startRow": 1, "endRow": 2}
    result = _rows(flagship, request)
    assert result["rowCount"] == 2
    assert [r[LABELS_FIELD]["region"] for r in result["rowData"]] == ["München"]  # binary desc: Éclair, München
    assert "pivotResultFields" not in result
    auto = _rows(flagship, {**request, "sortModel": [{"colId": GROUP_AUTO_COLUMN_ID, "sort": "desc"}]})
    assert auto["rowData"] == result["rowData"]


def test_value_sort_and_absolute_sort(flagship):
    request = {**BASE, "pivotMode": False, "pivotCols": [], "filterModel": None}
    by_value = _rows(flagship, {**request, "sortModel": [{"colId": "écart", "sort": "asc"}]})
    assert [r[LABELS_FIELD]["region"] for r in by_value["rowData"]] == ["Éclair", "München", "São Paulo"]  # -10, 3.25, 99
    absolute = _rows(flagship, {**request, "sortModel": [{"colId": "écart", "sort": "asc", "type": "absolute"}]})
    assert [r[LABELS_FIELD]["region"] for r in absolute["rowData"]] == ["München", "Éclair", "São Paulo"]


def test_pivot_cell_sort(flagship):
    result = _rows(flagship, {**BASE, "sortModel": [{"colId": "Q2|ventes_€", "sort": "desc"}]})
    assert [r[LABELS_FIELD]["region"] for r in result["rowData"]] == ["München", "Éclair"]  # 30 > 20
    result = _rows(flagship, {**BASE, "sortModel": [{"colId": "Total|ventes_€", "sort": "desc"}]})
    assert [r[LABELS_FIELD]["region"] for r in result["rowData"]] == ["Éclair", "München"]  # 120.25 > 79.75


def test_set_filter_blanks_are_null_or_empty_text(flagship):
    request = {**BASE, "rowGroupCols": [], "pivotMode": False, "pivotCols": [], "valueCols": []}
    for blank in ("copyEmpty", "copyNull"):
        result = _rows(flagship, {**request, "filterModel": {
            "scope": {"filterType": "set", "values": ["Included"]}, blank: {"filterType": "set", "values": [None]}}})
        assert [r["rowId"] for r in result["rowData"]] == ["q2-munchen"]


def test_aggregations(flagship):
    request = {**BASE, "pivotMode": False, "pivotCols": [], "filterModel": None}
    for agg, expected in [("avg", 60.125), ("min", 20), ("max", 100.25), ("count", 2)]:
        result = _rows(flagship, {**request, "valueCols": _cols("ventes_€", agg=agg)})
        assert next(r for r in result["rowData"] if r[LABELS_FIELD]["region"] == "Éclair")["ventes_€"] == expected
    for agg in ("first", "last", "median"):
        with pytest.raises(SsrmRequestError) as error:
            _rows(flagship, {**request, "valueCols": _cols("ventes_€", agg=agg)})
        assert error.value.code == "ssrm_unsupported_aggregation"


def test_no_row_groups_in_pivot_mode_is_the_grand_total_row(flagship):
    result = _rows(flagship, {**BASE, "rowGroupCols": []})
    assert result["rowCount"] == 1
    assert result["rowData"][0]["Q1|ventes_€"] == 150


def test_filter_values_under_the_other_filters(flagship):
    model = {"scope": {"filterType": "set", "values": ["Included"]},
             "region": {"filterType": "set", "values": ["Éclair"]}}
    values = read_filter_values({"field": "region", "filterModel": model}, flagship.table, dataset="flagship")
    assert values == {"values": ["München", "Éclair"], "total": 2}  # its own filter is left out
    accounts = read_filter_values({"field": "account", "filterModel": model}, flagship.table, dataset="flagship")
    assert accounts == {"values": ["東京"], "total": 1}


def test_pivot_member_cap(flagship):
    with pytest.raises(SsrmRequestError) as error:
        _rows(flagship, BASE, replace(REFERENCE, max_pivot_members=1))
    assert error.value.code == "ssrm_too_many_pivot_columns"


# --------------------------------------------------------------------- request mapping


FAMILIES = {"t": "string", "n": "integer", "x": "floating", "d": "date", "ts": "timestamp"}


def test_filter_models_map_to_predicates():
    def one(model):
        (p,) = filter_predicates(model, FAMILIES)
        return p

    assert one({"t": {"filterType": "text", "type": "contains", "filter": "Ab"}}) == Predicate("t", "contains", "Ab", False)
    assert one({"t": {"filterType": "text", "type": "blank"}}) == Predicate("t", "is_empty")
    assert one({"n": {"filterType": "number", "type": "greaterThan", "filter": 3}}) == Predicate("n", ">", 3)
    assert one({"n": {"filterType": "number", "type": "inRange", "filter": 1, "filterTo": 5}}) == PredicateGroup(
        "and", (Predicate("n", ">", 1), Predicate("n", "<", 5)))
    import datetime as dt

    assert one({"d": {"filterType": "date", "type": "lessThan", "dateFrom": "2024-01-02 00:00:00"}}) == Predicate(
        "d", "<", dt.date(2024, 1, 2))
    day, next_day = dt.datetime(2024, 1, 2), dt.datetime(2024, 1, 3)
    on_day = {"filterType": "date", "type": "equals", "dateFrom": "2024-01-02 00:00:00"}
    assert one({"ts": on_day}) == PredicateGroup("and", (Predicate("ts", ">=", day), Predicate("ts", "<", next_day)))
    assert one({"ts": {**on_day, "type": "greaterThan"}}) == Predicate("ts", ">=", next_day)
    assert one({"ts": {**on_day, "type": "inRange", "dateTo": "2024-01-05 00:00:00"}}) == PredicateGroup(
        "and", (Predicate("ts", ">=", next_day), Predicate("ts", "<", dt.datetime(2024, 1, 5))))
    assert one({"n": {"filterType": "number", "operator": "OR", "conditions": [
        {"filterType": "number", "type": "equals", "filter": 1},
        {"filterType": "number", "type": "equals", "filter": 2}]}}) == PredicateGroup(
        "or", (Predicate("n", "=", 1), Predicate("n", "=", 2)))
    assert one({"n": {"filterType": "set", "values": ["1", None]}}) == PredicateGroup(
        "or", (Predicate("n", "in", (1,)), Predicate("n", "is_null")))
    assert one({"t": {"filterType": "multi", "filterModels": [
        None, {"filterType": "set", "values": ["a"]}]}}) == Predicate("t", "in", ("a",))
    assert filter_predicates({"n": {"filterType": "number", "type": "empty"}}, FAMILIES) == ()
    inclusive = SsrmOptions(number_range_inclusive=True)
    assert filter_predicates({"n": {"filterType": "number", "type": "inRange", "filter": 1, "filterTo": 5}},
                             FAMILIES, inclusive) == (Predicate("n", "between", (1, 5)),)


@pytest.mark.parametrize("model, code", [
    ({"filterType": "join", "type": "AND", "conditions": []}, "ssrm_unsupported_filter"),
    ({"d": {"filterType": "date", "type": "today"}}, "ssrm_unsupported_filter"),
    ({"nope": {"filterType": "set", "values": []}}, "ssrm_unknown_column"),
    ({"n": {"filterType": "number", "type": "equals"}}, "ssrm_invalid_value"),
    ({"n": {"filterType": "number", "type": "equals", "filter": "x"}}, "ssrm_invalid_value"),
])
def test_unsupported_filter_models_are_typed_errors(model, code):
    with pytest.raises(SsrmRequestError) as error:
        filter_predicates(model, FAMILIES)
    assert error.value.code == code


def test_row_security_is_added_and_protected_client_filters_are_dropped():
    request = {"rowGroupCols": _cols("t"), "groupKeys": [], "valueCols": _cols("x", agg="sum"),
               "filterModel": {"n": {"filterType": "set", "values": ["7"]},
                               "t": {"filterType": "set", "values": ["a"]}}}
    server = (Predicate("n", "=", 1),)
    plan = plan_request(request, dataset="d", families=FAMILIES, server_filters=server, protected_fields=("n",))
    assert plan.query.filters == (Predicate("t", "in", ("a",)), Predicate("n", "=", 1))


def test_requests_map_to_children_windows():
    request = {"startRow": 10, "endRow": 30, "rowGroupCols": _cols("t", "n"), "groupKeys": ["a"],
               "valueCols": _cols("x", agg="avg"), "sortModel": [{"colId": "x", "sort": "desc"}]}
    plan = plan_request(request, dataset="d", families=FAMILIES)
    assert plan.kind == "groups"
    assert plan.query.window == Window(10, 20, ("a",))
    assert plan.query.sort == (SortKey(plan.query.measures[0].alias, True),)
    assert not plan.needs_grand_total
    assert plan_request({**request, "rowGroupCols": _cols("n", "t"), "groupKeys": ["12"]},
                        dataset="d", families=FAMILIES).query.window.parent == (12,)
    encoded = CanonicalScalarCodec.encode(None)
    assert plan_request({**request, "rowGroupCols": _cols("n", "t"), "groupKeys": [encoded]},
                        dataset="d", families=FAMILIES).query.window.parent == (None,)


@pytest.mark.parametrize("change, code", [
    ({"groupKeys": ["a", "b", "c"]}, "ssrm_invalid_request"),
    ({"rowGroupCols": [{"id": "nope"}]}, "ssrm_unknown_column"),
    ({"startRow": 5, "endRow": 1}, "ssrm_invalid_request"),
    ({"pivotMode": True, "pivotCols": _cols("t")}, "ssrm_invalid_request"),  # no catalog given
])
def test_invalid_requests_are_typed_errors(change, code):
    request = {"startRow": 0, "endRow": 10, "rowGroupCols": _cols("t", "n"), "groupKeys": [],
               "valueCols": _cols("x", agg="sum"), **change}
    with pytest.raises(SsrmRequestError) as error:
        plan_request(request, dataset="d", families=FAMILIES, column_members=None)
    assert error.value.code == code


# --------------------------------------------------------------------- against the oracle


@settings(max_examples=examples(60), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(records=RECORDS, data=st.data())
def test_every_ssrm_level_equals_the_oracle_children(records, data):
    """Each block AG Grid loads is the oracle's children window of its group keys (REQ-PAGE-006)."""
    from pivot_engine.core.ir import MeasureRef, PivotQuery

    rows = data.draw(st.sampled_from([("r",), ("r", "c"), ("r", "c", "k")]))
    desc = data.draw(st.booleans())
    by_value = data.draw(st.booleans())
    query = PivotQuery("t", rows, (MeasureRef("m0", "sum", "v"),),
                       sort=(SortKey("m0", desc),) if by_value else tuple(SortKey(r, desc) for r in rows))
    full = replace(query, window=Window())
    nodes = [p for p, _ in oracle_rows(full, records) if len(p) < len(rows)]
    parent = data.draw(st.sampled_from(nodes))
    start = data.draw(st.integers(0, 3))
    end = start + data.draw(st.integers(0, 4))
    request = {"startRow": start, "endRow": end, "rowGroupCols": _cols(*rows),
               "groupKeys": [CanonicalScalarCodec.encode(v) for v in parent],
               "valueCols": [{"id": "v", "field": "v", "aggFunc": "sum"}],
               "sortModel": [{"colId": "v" if by_value else GROUP_AUTO_COLUMN_ID, "sort": "desc" if desc else "asc"}]}
    con = ibis.duckdb.connect()
    con.create_table("t", _table(records))
    result = read_rows(request, con.table, dataset="t")
    expected, total = oracle_children(replace(query, window=Window(start, end - start, parent)), records, parent)
    assert result["rowCount"] == total
    got = [(CanonicalPathCodec.decode(r[ID_FIELD]), r["v"]) for r in result["rowData"]]
    assert got == [(tuple(p), v["m0"]) for p, v in expected]
    if not parent:
        grand = [v for p, v in oracle_rows(full, records) if p == ()][0]
        assert result["grandTotalData"]["v"] == grand["m0"]


# --------------------------------------------------------------------- HTTP: authorization and row security


def test_http_endpoints_apply_authorization_and_row_security():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from pivot_engine import create_tanstack_adapter
    from pivot_engine.runtime import PivotRuntimeService
    from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
    from pivot_engine.runtime.ssrm_service import register_ssrm_api

    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("sales", pa.Table.from_pylist([
        {"tenant": "A", "region": "North", "sales": 100},
        {"tenant": "A", "region": "South", "sales": 5},
        {"tenant": "B", "region": "North", "sales": 200},
    ]))
    service = PivotRuntimeService(adapter_getter=lambda: adapter)

    class User:
        def __init__(self, tenant):
            self.id, self.attributes, self.role = f"user-{tenant}", {"tenant": tenant}, "viewer"

    active = {"user": User("A")}

    async def current_user():
        return active["user"]

    policy = RuntimeDatasetAuthorizer({"sales": {"roles": {"viewer"},
                                                 "rowSecurity": {"mode": "claims", "claims": {"tenant": "tenant"}}}})
    app = FastAPI()
    register_ssrm_api(app, lambda: service, current_user_dependency=current_user, dataset_authorizer=policy,
                      options=REFERENCE)
    client = TestClient(app)
    request = {"startRow": 0, "endRow": 100, "rowGroupCols": _cols("region"), "groupKeys": [],
               "valueCols": _cols("sales", agg="sum"), "pivotCols": [], "pivotMode": False, "sortModel": [],
               # A client filter on the protected field cannot widen the grant.
               "filterModel": {"tenant": {"filterType": "set", "values": ["A", "B"]}}}

    body = client.post("/v1/ssrm/sales/rows", json=request).json()
    assert {r[LABELS_FIELD]["region"]: r["sales"] for r in body["rowData"]} == {"North": 100, "South": 5}
    assert body["grandTotalData"]["sales"] == 105
    active["user"] = User("B")
    body = client.post("/v1/ssrm/sales/rows", json=request).json()
    assert {r[LABELS_FIELD]["region"]: r["sales"] for r in body["rowData"]} == {"North": 200}
    leaf = client.post("/v1/ssrm/sales/rows", json={**request, "groupKeys": ["North"]}).json()
    assert [r["tenant"] for r in leaf["rowData"]] == ["B"]
    values = client.post("/v1/ssrm/sales/filter-values", json={"field": "tenant"}).json()
    assert values == {"values": ["B"], "total": 1}

    denied = client.post("/v1/ssrm/other/rows", json=request)
    assert denied.status_code == 403 and denied.json()["code"] == "authorization_denied"
    bad = client.post("/v1/ssrm/sales/rows", json={**request, "valueCols": _cols("sales", agg="first")})
    assert bad.status_code == 422 and bad.json()["code"] == "ssrm_unsupported_aggregation"


def test_service_runs_under_admission(monkeypatch):
    """Every read goes through the lifecycle's admission (one QUERY reservation per request)."""
    from pivot_engine import create_tanstack_adapter
    from pivot_engine.runtime import PivotRuntimeService
    from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
    from pivot_engine.runtime.ssrm_service import SsrmRuntimeService

    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("sales", pa.Table.from_pylist([{"region": "N", "sales": 1}]))
    runtime = PivotRuntimeService(adapter_getter=lambda: adapter)
    kinds = []
    original = runtime._lifecycle.run_backend_operation

    async def spy(context, trigger, operation, **kwargs):
        kinds.append((trigger, kwargs["resource_kind"]))
        return await original(context, trigger, operation, **kwargs)

    monkeypatch.setattr(runtime._lifecycle, "run_backend_operation", spy)
    ssrm = SsrmRuntimeService(lambda: runtime, dataset_authorizer=RuntimeDatasetAuthorizer(
        {"sales": {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}}}))

    class User:
        id, attributes, role = "u", {}, "viewer"

    out = asyncio.run(ssrm.rows("sales", {"rowGroupCols": _cols("region"), "groupKeys": [],
                                          "valueCols": _cols("sales", agg="sum")}, principal=User()))
    assert out["rowData"][0]["sales"] == 1
    assert [t for t, _ in kinds] == ["ssrm"]


def _tenant_app(monkeypatch=None, *, no_predicates=False):
    import datetime as dt

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from pivot_engine import create_tanstack_adapter
    from pivot_engine.runtime import PivotRuntimeService
    from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
    from pivot_engine.runtime.ssrm_service import SsrmRuntimeService, register_ssrm_api

    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("sales", pa.Table.from_pylist([
        {"tenant": "A", "region": "North", "sales": 100, "day": dt.date(2026, 1, 1), "active": True},
        {"tenant": "B", "region": "North", "sales": 200, "day": dt.date(2026, 1, 2), "active": False}]))
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    if no_predicates:  # leave only the scoped grant on dataset access
        monkeypatch.setattr(SsrmRuntimeService, "_security_of",
                            staticmethod(lambda principal, grant: lambda families: ((), ())))

    class User:
        id, attributes, role = "user-a", {"tenant": "A"}, "viewer"

    async def current_user():
        return User()

    app = FastAPI()
    register_ssrm_api(app, lambda: service, current_user_dependency=current_user,
                      dataset_authorizer=RuntimeDatasetAuthorizer({"sales": {
                          "roles": {"viewer"}, "rowSecurity": {"mode": "claims", "claims": {"tenant": "tenant"}}}}))
    return TestClient(app), User


def test_row_security_layer_predicates():
    """Layer 1: the explicit predicates ``apply_rls_to_spec`` derives, on every read."""
    from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
    from pivot_engine.runtime.ssrm_service import SsrmRuntimeService

    _, User = _tenant_app()
    policy = RuntimeDatasetAuthorizer({"sales": {"roles": {"viewer"},
                                                 "rowSecurity": {"mode": "claims", "claims": {"tenant": "tenant"}}}})
    grant = policy.authorize(principal=User(), table="sales", operation="read")
    predicates, protected = SsrmRuntimeService._security_of(User(), grant)({"tenant": "string", "sales": "integer"})
    assert protected == ("tenant",)
    assert [(p.field, p.op, p.value) for p in predicates] in ([("tenant", "=", "A")], [("tenant", "in", ("A",))])


def test_row_security_layer_scope(monkeypatch):
    """Layer 2: with no predicates at all, the grant on dataset access still hides other tenants."""
    client, _ = _tenant_app(monkeypatch, no_predicates=True)
    request = {"startRow": 0, "endRow": 10, "rowGroupCols": _cols("region"), "groupKeys": [],
               "valueCols": _cols("sales", agg="sum")}
    assert client.post("/v1/ssrm/sales/rows", json=request).json()["grandTotalData"]["sales"] == 100
    leaf = client.post("/v1/ssrm/sales/rows", json={**request, "groupKeys": ["North"]}).json()
    assert [r["tenant"] for r in leaf["rowData"]] == ["A"]


# Errors of the server's own setup


def _setup_client(getter):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
    from pivot_engine.runtime.ssrm_service import register_ssrm_api

    app = FastAPI()
    user = type("User", (), {"id": "u", "attributes": {}, "role": "viewer"})()
    policy = {name: {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}} for name in ("sales", "later")}
    register_ssrm_api(app, getter, current_user_dependency=lambda: user,
                      dataset_authorizer=RuntimeDatasetAuthorizer(policy))
    return TestClient(app, raise_server_exceptions=False)


@pytest.mark.parametrize("where", ["service", "adapter"])
def test_an_error_in_the_applications_getter_is_not_the_requests_fault(where):
    from pivot_engine.runtime import PivotRuntimeService

    def broken():
        raise ValueError("the configuration file is missing")

    client = _setup_client(broken if where == "service" else lambda: PivotRuntimeService(adapter_getter=broken))
    for path, body in (("rows", {"startRow": 0, "endRow": 10}), ("filter-values", {"field": "region"})):
        response = client.post(f"/v1/ssrm/sales/{path}", json=body)
        assert response.status_code == 500 and "configuration" not in response.text


def test_an_error_in_the_adapter_getter_is_not_shown_by_the_runtime_route():
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from pivot_engine.runtime import PivotRuntimeService
    from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
    from pivot_engine.runtime.http_transport import register_runtime_http_transport

    def broken():
        raise ValueError("the configuration file is missing")

    app = FastAPI()
    user = type("User", (), {"id": "u", "attributes": {}, "role": "viewer"})()
    register_runtime_http_transport(
        app, lambda: PivotRuntimeService(adapter_getter=broken), current_user_dependency=lambda: user,
        dataset_authorizer=RuntimeDatasetAuthorizer({"sales": {"roles": {"viewer"}, "rowSecurity": {"mode": "global"}}}))
    response = TestClient(app, raise_server_exceptions=False).post("/v1/runtime", json={
        "schemaVersion": 1, "kind": "data", "requestId": "1", "table": "sales", "state": {"rowFields": ["region"]},
        "payload": {"start": 0, "end": 10}})
    assert "configuration" not in response.text and "invalid_dataset_parameters" not in response.text
    assert response.status_code >= 500 or response.json()["status"] == "error"


@pytest.mark.parametrize("registered_only", [False, True])
def test_a_dataset_that_was_never_loaded_is_named_and_does_not_stop_the_others(registered_only):
    from pivot_engine import create_tanstack_adapter
    from pivot_engine.runtime import PivotRuntimeService

    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("sales", pa.table({"region": ["N"]}))
    if registered_only:
        adapter.controller.catalog._registered_only = True
        adapter.controller.register_ibis_table("sales", adapter.controller.con.table("sales"))
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    client = _setup_client(lambda: service)
    for path, body in (("rows", {"startRow": 0, "endRow": 10}), ("filter-values", {"field": "region"})) * 6:
        response = client.post(f"/v1/ssrm/later/{path}", json=body)
        assert (response.status_code, response.json()["code"]) == (422, "ssrm_unknown_dataset"), response.text
    assert client.post("/v1/ssrm/sales/rows", json={"startRow": 0, "endRow": 10}).json()["rowCount"] == 1


# Group keys and record identity


@pytest.fixture(scope="module")
def edge():
    """NULL and large-integer group members, exact decimals, a sortable signed value."""
    from decimal import Decimal

    con = ibis.duckdb.connect()
    con.create_table("edge", pa.table({
        "id": pa.array([1, 2, 3, 4, 5], pa.int64()),
        "region": pa.array(["N", None, None, "S", "S"], pa.string()),
        "big": pa.array([9007199254740993, 9007199254740993, 7, 7, 7], pa.int64()),
        "amount": pa.array([Decimal("1.123456789012345678"), Decimal("1.123456789012345679"), Decimal("2"),
                            Decimal("3"), Decimal("-4")], pa.decimal128(38, 18)),
        "signed": pa.array([-10, 1, 2, 5, -7], pa.int64()),
    }))
    return con


def _edge_rows(con, request, options=SsrmOptions()):
    return read_rows({"startRow": 0, "endRow": 100, "valueCols": [], "pivotCols": [], "pivotMode": False,
                      "sortModel": [], "filterModel": None, **request}, con.table, dataset="edge", options=options)


def test_null_group_routes_by_its_typed_key(edge):
    root = _edge_rows(edge, {"rowGroupCols": _cols("region", "big"), "groupKeys": []})
    null_row = next(r for r in root["rowData"] if r[LABELS_FIELD]["region"] is None)
    assert isinstance(null_row["region"], str)  # AG Grid takes the key from this field: never null
    children = _edge_rows(edge, {"rowGroupCols": _cols("region", "big"), "groupKeys": [null_row["region"]]})
    labels = sorted((r[LABELS_FIELD]["big"] for r in children["rowData"]), key=str)
    assert labels == [7, "9007199254740993"]  # its own children, not the root again; 2^53 + 1 as exact text
    leaf_key = next(r["big"] for r in children["rowData"] if r[LABELS_FIELD]["big"] == "9007199254740993")
    records = _edge_rows(edge, {"rowGroupCols": _cols("region", "big"),
                                "groupKeys": [null_row["region"], leaf_key]})
    assert sorted(r["id"] for r in records["rowData"]) == [2]  # 2^53 + 1 routes exactly, not to 2^53


def test_decimals_and_large_integers_are_exact(edge):
    values = read_filter_values({"field": "amount"}, edge.table, dataset="edge")
    assert values["values"] == ["-4.000000000000000000", "1.123456789012345678", "1.123456789012345679",
                                "2.000000000000000000", "3.000000000000000000"]
    picked = _edge_rows(edge, {"rowGroupCols": [], "filterModel": {
        "amount": {"filterType": "set", "values": [values["values"][1]]}}})
    assert [r["id"] for r in picked["rowData"]] == [1]
    assert picked["rowData"][0]["big"] == "9007199254740993"
    total = _edge_rows(edge, {"rowGroupCols": _cols("region"), "valueCols": _cols("amount", agg="sum")})
    assert total["grandTotalData"]["amount"] == "3.246913578024691357"


def test_record_rows_have_namespaced_ids(edge):
    flat = {"rowGroupCols": [], "sortModel": [{"colId": "signed", "sort": "desc"}]}
    keyed = SsrmOptions(record_keys={"edge": ("id",)})
    first = _edge_rows(edge, flat, keyed)["rowData"]
    resorted = _edge_rows(edge, {**flat, "sortModel": []}, keyed)["rowData"]
    assert {r["id"]: r[ID_FIELD] for r in first} == {r["id"]: r[ID_FIELD] for r in resorted}  # stable
    assert len({r[ID_FIELD] for r in first}) == 5 and all(r[ID_FIELD].startswith("r[") for r in first)
    positional = _edge_rows(edge, {"rowGroupCols": _cols("region"), "groupKeys": ["S"], "startRow": 1,
                                   "endRow": 3})["rowData"]
    assert [r[ID_FIELD] for r in positional] == ['p1@["{\\"type\\":\\"str\\",\\"value\\":\\"S\\",\\"version\\":1}"]']
    groups = _edge_rows(edge, {"rowGroupCols": _cols("region")})["rowData"]
    assert all(r[ID_FIELD].startswith("[") for r in groups)  # disjoint from "r…" and "p…"


def test_level_store_serves_the_children_window(edge):
    from pivot_engine.core.physical.oracle_levels import OracleLevelStore

    store = OracleLevelStore(64 << 20)
    calls = []

    def levels(query):
        calls.append(query.window.parent)
        return store

    request = {"rowGroupCols": _cols("region", "big"), "valueCols": _cols("signed", agg="sum"),
               "sortModel": [{"colId": "signed", "sort": "desc"}]}
    try:
        for keys in ([], ["S"]):
            via_store = _edge_rows_with(edge, {**request, "groupKeys": keys}, levels)
            assert via_store == _edge_rows(edge, {**request, "groupKeys": keys})
        assert calls == [(), ("S",)]
        assert store.siblings  # the sibling tables were built: no whole-tree read
    finally:
        store.invalidate()
        store.backend.disconnect()


def _edge_rows_with(con, request, levels):
    return read_rows({"startRow": 0, "endRow": 100, "pivotCols": [], "pivotMode": False, "filterModel": None,
                      **request}, con.table, dataset="edge", level_store=levels)


def test_column_ids_map_to_fields(edge):
    place = [{"id": "place", "field": "region"}]
    request = {"rowGroupCols": place, "filterModel": {"place": {"filterType": "set", "values": ["S", "N"]}},
               "sortModel": [{"colId": "place", "sort": "desc"}]}
    rows = _edge_rows(edge, request)["rowData"]
    assert [r[LABELS_FIELD]["region"] for r in rows] == ["S", "N"]
    auto = _edge_rows(edge, {**request, "sortModel": [{"colId": GROUP_AUTO_COLUMN_ID + "-place", "sort": "desc"}]})
    assert auto["rowData"] == rows
    configured = SsrmOptions(column_fields={"edge": {"money": "signed"}})
    records = _edge_rows(edge, {"rowGroupCols": [], "sortModel": [{"colId": "money", "sort": "asc"}]}, configured)
    assert [r["signed"] for r in records["rowData"]] == [-10, -7, 1, 2, 5]


def test_absolute_sort_on_records(edge):
    request = {"rowGroupCols": [], "sortModel": [{"colId": "signed", "sort": "asc", "type": "absolute"}]}
    assert [r["signed"] for r in _edge_rows(edge, request)["rowData"]] == [1, 2, 5, -7, -10]


def test_grand_total_row_is_paged(flagship):
    assert _rows(flagship, {**BASE, "rowGroupCols": [], "startRow": 1, "endRow": 2}) == {
        "rowData": [], "rowCount": 1, "pivotResultFields": _rows(flagship, {**BASE, "rowGroupCols": []})[
            "pivotResultFields"]}


@pytest.mark.parametrize("change", [
    {"filterModel": {"region": {"filterType": "text", "operator": "AND", "conditions": [None]}}},
    {"filterModel": {"region": {"filterType": "text", "conditions": "x"}}},
    {"filterModel": {"region": {"filterType": "set", "values": [{"a": 1}]}}},
    {"filterModel": {"region": {"filterType": "multi", "filterModels": {"a": 1}}}},
    {"filterModel": {"region": {"filterType": "text", "type": "equals", "filter": {"x": 1}}}},
    {"sortModel": [{"colId": "region", "sort": "up"}]},
    {"sortModel": [None]},
    {"startRow": True, "endRow": 2},
])
def test_malformed_requests_are_422(flagship, change):
    with pytest.raises(SsrmRequestError) as error:
        _rows(flagship, {**BASE, **change})
    assert error.value.code in {"ssrm_invalid_request", "ssrm_invalid_value"}


def test_pivot_separator_conflicts_are_refused(flagship):
    request = {**BASE, "valueCols": [{"id": "gross_sales", "field": "ventes_€", "aggFunc": "sum"}],
               "filterModel": None}
    with pytest.raises(SsrmRequestError) as error:
        _rows(flagship, request, SsrmOptions())  # AG Grid's default separator "_"
    assert error.value.code == "ssrm_pivot_separator_conflict"
    assert "gross_sales" in str(error.value)
    toy = {**BASE, "filterModel": None, "valueCols": _cols("x", agg="sum"), "rowGroupCols": _cols("n"),
           "pivotCols": _cols("t")}
    assert plan_request(toy, dataset="d", families=FAMILIES, column_members=[("Q1",)]).pivot_fields == ("Q1_x",)
    with pytest.raises(SsrmRequestError) as member:
        plan_request(toy, dataset="d", families=FAMILIES, column_members=[("Q_1",)])
    assert member.value.code == "ssrm_pivot_separator_conflict"


# Column binding and request validation


def test_aggregates_are_written_at_the_field_ag_grid_reads(edge):
    revenue = [{"id": "revenue", "field": "amount", "aggFunc": "sum"}]
    rows = _edge_rows(edge, {"rowGroupCols": _cols("region"), "valueCols": revenue})
    assert {r[LABELS_FIELD]["region"]: r["amount"] for r in rows["rowData"]} == {
        "N": "1.123456789012345678", "S": "-1.000000000000000000", None: "3.123456789012345679"}
    assert all("revenue" not in r for r in rows["rowData"])
    dotted = _edge_rows(edge, {"rowGroupCols": _cols("region"),
                               "valueCols": [{"id": "v", "field": "totals.amount", "aggFunc": "sum"}]},
                        SsrmOptions(column_fields={"edge": {"v": "amount"}}))
    assert dotted["rowData"][0]["totals"] == {"amount": "1.123456789012345678"}  # AG Grid's dot notation
    flat = _edge_rows(edge, {"rowGroupCols": _cols("region"),
                             "valueCols": [{"id": "v", "field": "totals.amount", "aggFunc": "sum"}]},
                      SsrmOptions(column_fields={"edge": {"v": "amount"}}, field_dot_notation=False))
    assert flat["rowData"][0]["totals.amount"] == "1.123456789012345678"


def test_group_keys_and_aggregates_never_share_a_slot(edge):
    clash_id = [{"id": "region", "field": "amount", "aggFunc": "sum"}]  # a value colId equal to a group field
    rows = _edge_rows(edge, {"rowGroupCols": [{"id": "place", "field": "region"}], "valueCols": clash_id})
    north = next(r for r in rows["rowData"] if r[LABELS_FIELD]["region"] == "N")
    assert CanonicalScalarCodec.decode(north["region"]) == "N" and north["amount"] == "1.123456789012345678"
    children = _edge_rows(edge, {"rowGroupCols": [{"id": "place", "field": "region"}], "valueCols": clash_id,
                                 "groupKeys": [north["region"]]})
    assert [r["id"] for r in children["rowData"]] == [1]  # the key still routes
    for values in ([{"id": "x", "field": "region", "aggFunc": "count"}],  # the aggregate in the group's slot
                   [{"id": "x", "field": "region.n", "aggFunc": "count"}],  # inside it, as a dotted path
                   [{"id": "x", "field": "__ssrmLabels", "aggFunc": "count"}]):  # a reserved slot
        with pytest.raises(SsrmRequestError) as error:
            _edge_rows(edge, {"rowGroupCols": _cols("region"), "valueCols": values},
                       SsrmOptions(column_fields={"edge": {"x": "id"}}))
        assert error.value.code == "ssrm_column_conflict"


def test_absolute_sort_on_numeric_groups(edge):
    for col in ("signed", GROUP_AUTO_COLUMN_ID, GROUP_AUTO_COLUMN_ID + "-signed"):
        rows = _edge_rows(edge, {"rowGroupCols": _cols("signed"),
                                 "sortModel": [{"colId": col, "sort": "asc", "type": "absolute"}]})
        assert [r[LABELS_FIELD]["signed"] for r in rows["rowData"]] == [1, 2, 5, -7, -10]
    mixed = _edge_rows(edge, {"rowGroupCols": _cols("region", "signed"), "groupKeys": ["S"],
                              "sortModel": [{"colId": GROUP_AUTO_COLUMN_ID, "sort": "desc", "type": "absolute"}]})
    assert [r[LABELS_FIELD]["signed"] for r in mixed["rowData"]] == [-7, 5]  # text level: by value
    with pytest.raises(SsrmRequestError) as error:  # one text column has no magnitude
        _edge_rows(edge, {"rowGroupCols": _cols("region"),
                          "sortModel": [{"colId": "region", "sort": "asc", "type": "absolute"}]})
    assert error.value.code == "ssrm_invalid_query"


def test_internal_aliases_never_collide_with_dataset_columns():
    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({"m0": ["a", "b", "a"], "__ssrm_m0": [1, 2, 3], "v": [1, 2, 3]}))
    rows = read_rows({"rowGroupCols": _cols("m0", "__ssrm_m0"), "groupKeys": [],
                      "valueCols": _cols("v", agg="sum")}, con.table, dataset="t")
    assert {r[LABELS_FIELD]["m0"]: r["v"] for r in rows["rowData"]} == {"a": 4, "b": 2}


@pytest.mark.parametrize("text", ["2026-01-01", "2026-01-01 00:00:00", "2026-01-01T00:00:00"])
def test_iso_date_filters(text):  # useIsoSeparator
    import datetime as dt

    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({"d": pa.array([dt.date(2026, 1, 1), dt.date(2026, 1, 2)], pa.date32()),
                                    "ts": pa.array([dt.datetime(2026, 1, 1, 13), dt.datetime(2026, 1, 2)]),
                                    "id": [1, 2]}))
    for column in ("d", "ts"):
        rows = read_rows({"filterModel": {column: {"filterType": "date", "type": "equals", "dateFrom": text}}},
                         con.table, dataset="t")
        assert [r["id"] for r in rows["rowData"]] == [1]
    with pytest.raises(SsrmRequestError) as error:  # a date column holds whole days
        read_rows({"filterModel": {"d": {"filterType": "date", "type": "equals",
                                         "dateFrom": "2026-01-01T10:00:00"}}}, con.table, dataset="t")
    assert error.value.code == "ssrm_invalid_value"


_FAMILY_TABLE = None


def _fuzz_table():
    import datetime as dt
    from decimal import Decimal

    global _FAMILY_TABLE
    if _FAMILY_TABLE is None:
        con = ibis.duckdb.connect()
        con.create_table("f", pa.table({
            "t": ["a", None, "b"], "n": pa.array([1, None, 3], pa.int64()), "x": [0.5, float("nan"), float("inf")],
            "i8": pa.array([-128, None, 127], pa.int8()), "u": pa.array([2**63 + 1, None, 2**64 - 1], pa.uint64()),
            "d2": pa.array([Decimal("-0.25"), Decimal("0.00"), None], pa.decimal128(2, 2)),
            "d": pa.array([dt.date(2024, 1, 1), None, dt.date(2024, 1, 2)], pa.date32()),
            "ts": pa.array([dt.datetime(2024, 1, 1), None, dt.datetime(2024, 1, 2)]),
            "dec": pa.array([Decimal("1.5"), None, Decimal("2")], pa.decimal128(10, 2)),
            "b": [True, None, False]}))
        _FAMILY_TABLE = con
    return _FAMILY_TABLE


_NAMES = ["t", "n", "x", "d", "ts", "dec", "b", "i8", "u", "d2", GROUP_AUTO_COLUMN_ID]
_WORDS = ["filterType", "type", "filter", "filterTo", "dateFrom", "dateTo", "values", "conditions", "operator",
          "filterModels", "colId", "sort", "id", "field", "aggFunc", "set", "text", "number", "date", "multi",
          "equals", "inRange", "lessThan", "blank", "contains", "AND", "OR", "asc", "desc", "absolute", "sum",
          "avg", "2024-01-01", "2024-01-01T00:00:00", "1e400", "NaN", "9999-12-31", "0001-01-01", "1e30",
          "123456789012345678901234567890.5", "0E-40", "9223372036854775808", "128", "-129",
          "18446744073709551615", "18446744073709551616", "Infinity", "-Infinity", "0.00", "0",
          '{"type":"str","value":"N","version":1}', '{"type":"int","value":"128","version":1}']
_SCALARS = (st.none() | st.booleans() | st.integers(-(2**70), 2**70) | st.floats(allow_nan=True)
            | st.text(max_size=5) | st.sampled_from(_NAMES + _WORDS))
_JSON = st.recursive(_SCALARS, lambda inner: st.lists(inner, max_size=3)
                     | st.dictionaries(st.sampled_from(_NAMES + _WORDS), inner, max_size=4), max_leaves=14)
_COLUMN = st.fixed_dictionaries({"id": st.sampled_from(_NAMES)},
                                optional={"field": st.sampled_from(_NAMES + ["a.b", "__ssrmId"]),
                                          "aggFunc": st.sampled_from(["sum", "avg", "count", "first", "x"])})
_REQUEST = st.fixed_dictionaries({}, optional={
    "rowGroupCols": st.lists(_COLUMN, max_size=2) | _JSON, "valueCols": st.lists(_COLUMN, max_size=2) | _JSON,
    "pivotCols": st.lists(_COLUMN, max_size=1) | _JSON, "pivotMode": st.booleans() | _JSON,
    "groupKeys": st.lists(_SCALARS, max_size=2) | _JSON, "filterModel": st.dictionaries(
        st.sampled_from(_NAMES), _JSON, max_size=2) | _JSON, "sortModel": st.lists(
        st.fixed_dictionaries({"colId": st.sampled_from(_NAMES), "sort": st.sampled_from(["asc", "desc", "x"])},
                              optional={"type": st.sampled_from(["absolute", "default"])}), max_size=2) | _JSON,
    "startRow": st.integers(-2, 5) | _JSON, "endRow": st.integers(-2, 8) | _JSON})


@settings(max_examples=examples(400), deadline=None, suppress_health_check=list(HealthCheck))
@given(request=_REQUEST | _JSON, filter_request=st.fixed_dictionaries(
    {"field": st.sampled_from(_NAMES) | _JSON}, optional={"filterModel": _JSON, "limit": _JSON, "offset": _JSON,
                                                         "search": _JSON}))
def test_any_request_is_a_result_or_a_typed_refusal(request, filter_request):
    """The adapter's input contract, end to end through the engine: never an untyped error (an HTTP 500)."""
    con = _fuzz_table()
    for read, body in ((read_rows, request), (read_filter_values, filter_request)):
        try:
            result = read(body, con.table, dataset="f")
        except SsrmRequestError:
            continue
        json.dumps(result)  # a result is JSON as it stands


def test_pivot_catalog_work_is_bounded(monkeypatch):  # catalog before the cap
    from pivot_engine.core import exec as core

    flagship = ibis.duckdb.connect()  # a fresh catalog cache
    flagship.create_table("flagship", pa.Table.from_pylist(json.loads(_DATA.read_text(encoding="utf-8"))["rows"]))

    seen = []
    original = core._column_members

    def spy(query, resolve, **kwargs):
        seen.append(kwargs.get("limit"))
        return original(query, resolve, **kwargs)

    monkeypatch.setattr(core, "_column_members", spy)
    with pytest.raises(SsrmRequestError) as error:
        _rows(flagship, BASE, replace(REFERENCE, max_pivot_members=1))
    assert error.value.code == "ssrm_too_many_pivot_columns"
    assert seen == [2]  # probed for cap + 1 members in the engine, never the whole catalog
    ok = _rows(flagship, BASE, replace(REFERENCE, max_pivot_members=2))  # Q1, Q2: complete, then cached
    assert ok["pivotResultFields"][:2] == ["Q1|ventes_€", "Q1|unités"] and seen == [2, 3]
    _rows(flagship, BASE, replace(REFERENCE, max_pivot_members=2))
    assert seen == [2, 3]  # served from the catalog cache


# Pivot catalog and field conflicts


def _pivot_table():
    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({"r": ["a", "a", "b"], "p": ["P1", "P2", "P2"], "v": [1, 2, 3]}))
    return con


_PIVOT = {"rowGroupCols": _cols("r"), "pivotCols": _cols("p"), "valueCols": _cols("v", agg="sum"),
          "pivotMode": True, "groupKeys": []}


@pytest.mark.parametrize("bounded", [True, False])
def test_a_catalog_read_overtaken_by_an_invalidation_is_not_cached(monkeypatch, bounded):
    """A catalog read that an invalidation overtakes may answer its own request, but is never
    published: the next request reads the changed data, bounded probe or not."""
    from pivot_engine.core import exec as core
    from pivot_engine.core.catalog import store_for
    from pivot_engine.core.ir import MeasureRef, PivotQuery

    con = _pivot_table()
    original, calls = core._column_members, []

    def overtaken(query, resolve, **kwargs):
        result = original(query, resolve, **kwargs)
        if not calls:  # the data changes, and the change is announced, while this read is in flight
            con.raw_sql("UPDATE t SET p = 'P3' WHERE p = 'P1'")
            store_for(con).invalidate("t")
        calls.append(result)
        return result

    monkeypatch.setattr(core, "_column_members", overtaken)
    if bounded:
        def fields():
            return read_rows(_PIVOT, con.table, dataset="t")["pivotResultFields"]
    else:
        monkeypatch.setattr("pivot_engine.core.physical.capabilities.level_tables", lambda _backend: False)
        query = PivotQuery("t", ("r",), (MeasureRef("v", "sum", "v"),), columns=("p",))

        def fields():
            return [m[0] for m in core.column_members(query, con.table)]
    fields()  # may be the data before the change: it was read before the invalidation
    assert set(fields()) == ({"P2_v", "P3_v"} if bounded else {"P2", "P3"})
    assert len(calls) == 2


def test_catalog_publishing_is_guarded_by_every_invalidation():
    from pivot_engine.core.catalog import CatalogStore
    from pivot_engine.core.ir import MeasureRef, PivotQuery

    con = _pivot_table()
    store, query = CatalogStore(con), PivotQuery("t", ("r",), (MeasureRef("v", "sum", "v"),))
    for invalidate in (lambda: store.invalidate("t"), lambda: store.invalidate("other"), store.invalidate):
        def stale(invalidate=invalidate):
            invalidate()
            return "stale"
        assert store.get(query, con.table("t"), "k", stale) == "stale"
        assert store.get(query, con.table("t"), "k", lambda: "fresh") == "fresh"
        assert store.get(query, con.table("t"), "k", lambda: "recomputed") == "fresh"  # published
        store.invalidate()


_PATHS = st.lists(st.lists(st.sampled_from(["a", "b", "__ssrmId", "c"]), min_size=1, max_size=3).map(tuple),
                  max_size=12)


@settings(max_examples=examples(500), deadline=None)
@given(paths=_PATHS)
def test_slot_conflicts_are_found_by_neighbours(paths):
    """The sorted neighbour check finds exactly the conflicts the pairwise definition does."""
    from pivot_engine.transport.ssrm import _disjoint

    slots = [(p, f"s{i}") for i, p in enumerate(paths)]
    pairwise = any(a[:len(b)] == b or b[:len(a)] == a for i, (a, _) in enumerate(slots) for b, _ in slots[i + 1:])
    try:
        _disjoint(slots)
        found = False
    except SsrmRequestError as error:
        assert error.code == "ssrm_column_conflict"
        found = True
    assert found == pairwise


def test_pivot_planning_is_not_quadratic():
    """2,000 members x 4 value columns (8,000 slots) planned in well under a second (it took
    6 s with a pairwise check)."""
    import time

    from pivot_engine.transport.ssrm import plan_request

    families = {"r": "string", "p": "string", **{k: "floating" for k in "abcd"}}
    request = {"rowGroupCols": _cols("r"), "pivotCols": _cols("p"), "valueCols": _cols(*"abcd", agg="sum"),
               "pivotMode": True}
    started = time.perf_counter()
    plan = plan_request(request, dataset="t", families=families, column_members=[(f"m{i}",) for i in range(2000)],
                        options=SsrmOptions(max_pivot_members=2000))
    assert len(plan.pivot_fields) == 8000 and time.perf_counter() - started < 1.0


def test_records_are_written_through_the_grid_binding():
    """A record row puts each request column's value where AG Grid reads it, as group rows do;
    other columns at their own names unless a request column's slot covers them."""
    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({"r": ["a", "b"], "amount": [1, 2], "totals": ["x", "y"], "id": [1, 2]}))
    options = SsrmOptions(column_fields={"t": {"money": "amount", "region": "r"}})
    request = {"rowGroupCols": [{"id": "region", "field": "place"}],
               "valueCols": [{"id": "money", "field": "totals.amount", "aggFunc": "sum"}]}
    groups = read_rows({**request, "groupKeys": []}, con.table, dataset="t", options=options)["rowData"]
    assert [(r[LABELS_FIELD]["place"], r["totals"]) for r in groups] == [("a", {"amount": 1}), ("b", {"amount": 2})]
    records = read_rows({**request, "groupKeys": [groups[0]["place"]]}, con.table, dataset="t",
                        options=options)["rowData"]
    assert len(records) == 1
    record = {k: v for k, v in records[0].items() if k != ID_FIELD}
    # place (the group column) and totals.amount (the value column) as the grid reads them; the dataset
    # column "totals" is covered by the value column's slot; the rest at their own names.
    assert record == {"place": "a", "totals": {"amount": 1}, "r": "a", "amount": 1, "id": 1}
    flat = read_rows({**request, "groupKeys": ["a"]}, con.table, dataset="t",
                     options=replace(options, field_dot_notation=False))["rowData"][0]
    assert flat["totals.amount"] == 1 and flat["totals"] == "x"


@pytest.mark.parametrize(("option", "expected"), [
    ("equals", [2]), ("notEqual", [1]), ("lessThan", [1]), ("lessThanOrEqual", [1, 2]), ("greaterThan", []),
    ("greaterThanOrEqual", [2])])
def test_date_filters_on_the_last_day(option, expected):
    import datetime as dt

    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({"ts": pa.array([dt.datetime(2026, 1, 1), dt.datetime(9999, 12, 31, 5)]),
                                    "id": [1, 2]}))
    rows = read_rows({"filterModel": {"ts": {"filterType": "date", "type": option, "dateFrom": "9999-12-31"}}},
                     con.table, dataset="t")
    assert [r["id"] for r in rows["rowData"]] == expected


def test_values_beyond_the_column_type_are_results_or_typed(edge):
    beyond = "123456789012345678901234567890.5"
    rows = _edge_rows(edge, {"rowGroupCols": [], "filterModel": {"amount": {"filterType": "set", "values": [
        beyond, "1.123456789012345678"]}}})
    assert [r["id"] for r in rows["rowData"]] == [1]  # REQ-TOT-009: the value the type cannot hold is no member
    below = _edge_rows(edge, {"rowGroupCols": [], "filterModel": {"amount": {"filterType": "number",
                                                                             "type": "lessThan", "filter": "1e30"}}})
    assert below["rowCount"] == 5
    for request, code in (({"rowGroupCols": [], "startRow": 0, "endRow": 2**63}, "ssrm_invalid_query"),
                          ({"rowGroupCols": _cols("amount"), "groupKeys": ["1e30"]}, "ssrm_invalid_query")):
        with pytest.raises(SsrmRequestError) as error:
            _edge_rows(edge, request)
        assert error.value.code == code


# Numeric domains


def _domains():
    from decimal import Decimal

    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({
        "d2": pa.array([Decimal("-0.25"), Decimal("0.00"), Decimal("0.25")], pa.decimal128(2, 2)),
        "x": [1.25, float("nan"), None], "i8": pa.array([-128, 5, 127], pa.int8()),
        "u": pa.array([2**63 + 1, 1, 2], pa.uint64()), "id": [1, 2, 3]}))
    return con


def _ids(rows):
    return sorted(r["id"] for r in rows["rowData"])


@pytest.mark.parametrize(("option", "value", "expected"), [
    ("equals", 0, [2]), ("greaterThan", 0, [3]), ("lessThan", 0, [1]), ("greaterThan", "0.00", [3]),
    ("notEqual", "0", [1, 3])])
def test_decimal_zero_filters_when_precision_equals_scale(option, value, expected):
    rows = read_rows({"filterModel": {"d2": {"filterType": "number", "type": option, "filter": value}}},
                     _domains().table, dataset="t")
    assert _ids(rows) == expected


def test_nan_is_null_in_options_blanks_and_groups():  # REQ-NULL-005
    con = _domains()
    assert read_filter_values({"field": "x"}, con.table, dataset="t") == {"values": [1.25, None], "total": 2}
    blanks = read_rows({"filterModel": {"x": {"filterType": "set", "values": [None]}}}, con.table, dataset="t")
    assert _ids(blanks) == [2, 3]
    groups = read_rows({"rowGroupCols": _cols("x"), "groupKeys": []}, con.table, dataset="t")["rowData"]
    assert [r[LABELS_FIELD]["x"] for r in groups] == [1.25, None]
    null = groups[1]
    assert _ids(read_rows({"rowGroupCols": _cols("x"), "groupKeys": [null["x"]]}, con.table, dataset="t")) == [2, 3]


@pytest.mark.parametrize("grouped", [False, True])
def test_absolute_sort_over_the_least_signed_value(grouped):
    request = {"sortModel": [{"colId": "i8", "sort": "desc", "type": "absolute"}]}
    if grouped:
        rows = read_rows({**request, "rowGroupCols": _cols("i8"), "groupKeys": []}, _domains().table, dataset="t")
        assert [r[LABELS_FIELD]["i8"] for r in rows["rowData"]] == [-128, 127, 5]
    else:
        assert [r["i8"] for r in read_rows(request, _domains().table, dataset="t")["rowData"]] == [-128, 127, 5]


def test_unsigned_values_round_trip_through_set_filters():
    con = _domains()
    options = read_filter_values({"field": "u"}, con.table, dataset="t")["values"]
    assert "9223372036854775809" in options
    rows = read_rows({"filterModel": {"u": {"filterType": "set", "values": ["9223372036854775809"]}}},
                     con.table, dataset="t")
    assert _ids(rows) == [1]
    groups = read_rows({"rowGroupCols": _cols("u"), "groupKeys": []}, con.table, dataset="t")["rowData"]
    big = next(r for r in groups if r[LABELS_FIELD]["u"] == "9223372036854775809")
    assert _ids(read_rows({"rowGroupCols": _cols("u"), "groupKeys": [big["u"]]}, con.table, dataset="t")) == [1]


@pytest.mark.parametrize("key", ["128", "-129", CanonicalScalarCodec.encode("N"), CanonicalScalarCodec.encode(1.5),
                                 CanonicalScalarCodec.encode(128)])
def test_group_keys_the_column_cannot_hold_are_422(key):
    with pytest.raises(SsrmRequestError) as error:
        read_rows({"rowGroupCols": _cols("i8", "id"), "groupKeys": [key]}, _domains().table, dataset="t")
    assert error.value.code == "ssrm_invalid_query"


# Floating-point keys and filters


def _float32():
    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({"g": ["a", "a", "b"], "y": pa.array([0.5, -3e38, float("inf")], pa.float32()),
                                    "x": [0.5, -2.0, float("inf")], "id": [1, 2, 3]}))
    return con


@pytest.mark.parametrize("key", [1e100, "1e100", 0.1, 10**400, CanonicalScalarCodec.encode(1e100)])
@pytest.mark.parametrize("leaf", [False, True])
def test_float32_group_keys_the_column_cannot_hold_are_422(key, leaf):  # REQ-NULL-005
    """Both the intermediate children and the leaf records validate the same FLOAT32 domain."""
    cols = _cols("y", "id") if not leaf else _cols("y")
    with pytest.raises(SsrmRequestError) as error:
        read_rows({"rowGroupCols": cols, "groupKeys": [key]}, _float32().table, dataset="t")
    assert error.value.code == "ssrm_invalid_query"


def test_float32_group_keys_it_holds_expand():
    con = _float32()
    groups = read_rows({"rowGroupCols": _cols("y", "id"), "groupKeys": []}, con.table, dataset="t")["rowData"]
    assert [r[LABELS_FIELD]["y"] for r in groups] == [-3.0000000054977558e38, 0.5, "Infinity"]
    for group, expected in zip(groups, ([2], [1], [3]), strict=True):
        rows = read_rows({"rowGroupCols": _cols("y"), "groupKeys": [group["y"]]}, con.table, dataset="t")
        assert _ids(rows) == expected


@pytest.mark.parametrize(("option", "value"), [
    ("lessThan", "NaN"), ("equals", "nan"), ("equals", "inf"), ("inRange", "NaN")])
def test_number_filter_texts_that_are_no_number_are_refused(option, value):
    model = {"filterType": "number", "type": option, "filter": value, **({"filterTo": 1} if option == "inRange" else {})}
    with pytest.raises(SsrmRequestError) as error:
        read_rows({"filterModel": {"x": model}}, _float32().table, dataset="t")
    assert error.value.code == "ssrm_invalid_value"


@pytest.mark.parametrize(("option", "value", "expected"), [
    ("equals", "Infinity", [3]), ("lessThan", "Infinity", [1, 2]), ("greaterThan", "-Infinity", [1, 2, 3]),
    ("lessThan", 1e308, [1, 2])])
def test_the_infinities_filter_by_their_own_names(option, value, expected):
    rows = read_rows({"filterModel": {"x": {"filterType": "number", "type": option, "filter": value}}},
                     _float32().table, dataset="t")
    assert _ids(rows) == expected


def test_a_set_filter_value_is_validated_after_parsing():
    with pytest.raises(SsrmRequestError):
        read_rows({"filterModel": {"x": {"filterType": "set", "values": ["NaN"]}}}, _float32().table, dataset="t")
    # 1e400 is a number, but no double: no member, never rounded to infinity
    rows = read_rows({"filterModel": {"x": {"filterType": "set", "values": ["1e400"]}}}, _float32().table,
                     dataset="t")
    assert _ids(rows) == []


# Runtime errors and exact comparisons


def test_invalid_requests_never_open_the_circuit_for_other_callers():
    client, _ = _tenant_app()
    good = {"startRow": 0, "endRow": 10, "rowGroupCols": _cols("region"), "groupKeys": [],
            "valueCols": _cols("sales", agg="sum")}
    bad = [{**good, "rowGroupCols": _cols("sales", "region"), "valueCols": [],
            "groupKeys": [CanonicalScalarCodec.encode(1.5)]},  # the core refuses it: ssrm_invalid_query
           {**good, "filterModel": {"sales": {"filterType": "number", "type": "lessThan", "filter": "NaN"}}},
           {**good, "rowGroupCols": _cols("nope")}, {**good, "valueCols": _cols("sales", agg="first")}]
    codes = set()
    for request in bad * 3:  # 12 refusals: well past the default threshold of 5
        response = client.post("/v1/ssrm/sales/rows", json=request)
        assert response.status_code == 422
        codes.add(response.json()["code"])
    assert "ssrm_invalid_query" in codes
    assert client.post("/v1/ssrm/sales/rows", json=good).status_code == 200
    assert client.post("/v1/ssrm/sales/filter-values", json={"field": "region"}).status_code == 200


def test_an_open_circuit_is_503_and_a_timeout_504(monkeypatch):
    from pivot_engine.backends.execution import DatabaseExecutionError
    from pivot_engine.runtime.resilience import PivotRequestTimeout
    from pivot_engine.transport import core_bridge

    client, _ = _tenant_app()
    request = {"startRow": 0, "endRow": 10, "rowGroupCols": _cols("region"), "groupKeys": []}

    def down(*_args, **_kwargs):
        raise DatabaseExecutionError("connection lost")

    monkeypatch.setattr(core_bridge, "run_core_read", down)
    for _ in range(5):  # genuine backend failures still count
        with pytest.raises(DatabaseExecutionError):
            client.post("/v1/ssrm/sales/rows", json=request)
    response = client.post("/v1/ssrm/sales/rows", json=request)
    assert (response.status_code, response.json()["code"]) == (503, "backend_unavailable")
    assert client.post("/v1/ssrm/sales/filter-values", json={"field": "region"}).status_code == 503

    client, _ = _tenant_app()

    def slow(*_args, **_kwargs):
        raise PivotRequestTimeout()

    monkeypatch.setattr(core_bridge, "run_core_read", slow)
    response = client.post("/v1/ssrm/sales/rows", json=request)
    assert (response.status_code, response.json()["code"]) == (504, "query_timeout")


def test_incompatible_filter_values_are_refused_before_backend_health_accounting():
    client, user = _tenant_app()
    models = [
        {"day": {"filterType": "set", "values": [1]}},
        {"active": {"filterType": "set", "values": ["true", "invalid"]}},
        {"region": {"filterType": "set", "values": [1]}},
        {"region": {"filterType": "number", "type": "equals", "filter": 1}},
        {"sales": {"filterType": "text", "type": "equals", "filter": "invalid"}},
        {"sales": {"filterType": "date", "type": "equals", "dateFrom": 1}},
        {"day": {"filterType": "date", "type": "equals", "dateFrom": 1}},
        {"active": {"filterType": "multi", "filterModels": [
            None, {"filterType": "set", "values": [0]}]}},
    ]
    for model in models:
        for endpoint in ("rows", "filter-values"):
            response = client.post(f"/v1/ssrm/sales/{endpoint}", json={"field": "tenant", "filterModel": model})
            assert response.status_code == 422, (model, response.text)
            assert response.json()["code"] in {"ssrm_invalid_value", "ssrm_unsupported_filter"}
    user.id, user.attributes = "user-b", {"tenant": "B"}
    response = client.post("/v1/ssrm/sales/rows", json={"filterModel": {
        "active": {"filterType": "set", "values": ["false"]},
        "day": {"filterType": "set", "values": ["2026-01-02"]}}})
    assert [r["sales"] for r in response.json()["rowData"]] == [200]
    assert client.post("/v1/ssrm/sales/filter-values", json={"field": "sales"}).json()["values"] == [200]


def test_floating_literals_compare_in_the_column_domain():
    con = ibis.duckdb.connect()
    con.create_table("numbers", pa.table({
        "id": [1, 2, 3, 4],
        "u": pa.array([2**63 - 1, 2**63, 2**63 + 1, None], pa.uint64()),
        "x": pa.array([0, 0.1, 0.5, None], pa.float32()),
    }))

    def ids(field, model):
        return _ids(read_rows({"filterModel": {field: model}}, con.table, dataset="numbers",
                              options=SsrmOptions(number_range_inclusive=True)))

    for value in (float(2**63), 2**63, str(2**63)):
        for op, expected in (("equals", [2]), ("lessThan", [1]), ("greaterThan", [3])):
            assert ids("u", {"filterType": "number", "type": op, "filter": value}) == expected
        assert ids("u", {"filterType": "set", "values": [value]}) == [2]
        assert ids("u", {"filterType": "number", "type": "inRange", "filter": value, "filterTo": value}) == [2]

    # The stored FLOAT32 is just above these doubles. Only its own option should select it.
    option = read_filter_values({"field": "x"}, con.table, dataset="numbers")["values"][1]
    assert ids("x", {"filterType": "set", "values": [str(option)]}) == [2]
    for value in (0.1, 0.10000000001, "0.10000000001"):
        assert ids("x", {"filterType": "set", "values": [value]}) == []
        assert ids("x", {"filterType": "number", "type": "equals", "filter": value}) == []
        assert ids("x", {"filterType": "number", "type": "greaterThan", "filter": value}) == [2, 3]


def _doubles():
    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({"x": [float(2**53), 0.0, 0.1, float("inf"), 5e-324, float("-inf")],
                                    "g": ["a"] * 6, "id": [1, 2, 3, 4, 5, 6]}))
    return con


def _canonical_float(text):
    return json.dumps({"type": "float", "value": text, "version": 1}, separators=(",", ":"), sort_keys=True)


@pytest.mark.parametrize("key", [9007199254740993, "9007199254740993", "1e-400", "-1e-400", "1e400",
                                 _canonical_float("1e400"), _canonical_float("9007199254740993"),
                                 _canonical_float("1e-400"), _canonical_float("1"), _canonical_float("nan")])
def test_a_float_key_is_never_rounded_to_another_member(key):
    """A key no double holds names no member: refused, never rounded to 2^53, 0 or infinity; a canonical key
    must be exactly the text the codec writes."""
    with pytest.raises(SsrmRequestError) as error:
        read_rows({"rowGroupCols": _cols("x", "g"), "groupKeys": [key]}, _doubles().table, dataset="t")
    assert error.value.code in {"ssrm_invalid_query", "ssrm_invalid_value"}


@pytest.mark.parametrize("key", ["9007199254740992", 9007199254740992, _canonical_float(repr(2.0**53))])
def test_a_float_key_that_names_a_double_expands(key):
    rows = read_rows({"rowGroupCols": _cols("x", "id"), "groupKeys": [key]}, _doubles().table, dataset="t")
    assert [r[LABELS_FIELD]["id"] for r in rows["rowData"]] == [1]


@pytest.mark.parametrize(("values", "expected"), [
    (["9007199254740993"], []), (["1e-400"], []), (["9007199254740992"], [1]), (["0.1"], [3]),
    (["5e-324", "1e-400"], [5]), (["-Infinity"], [6])])
def test_set_filter_values_select_exactly(values, expected):
    rows = read_rows({"filterModel": {"x": {"filterType": "set", "values": values}}}, _doubles().table, dataset="t")
    assert _ids(rows) == expected


@pytest.mark.parametrize(("option", "value", "expected"), [
    ("lessThan", "9007199254740993", [1, 2, 3, 5, 6]), ("greaterThan", "9007199254740991", [1, 4]),
    ("greaterThan", "1e-400", [1, 3, 4, 5]), ("lessThan", "1e-400", [2, 6]), ("equals", "1e400", []),
    ("greaterThan", "1e400", [4]), ("lessThan", "-1e400", [6]), ("equals", "1e-400", []),
    ("notEqual", "1e-400", [1, 2, 3, 4, 5, 6])])
def test_number_filters_compare_float_columns_exactly(option, value, expected):  # REQ-TOT-009
    rows = read_rows({"filterModel": {"x": {"filterType": "number", "type": option, "filter": value}}},
                     _doubles().table, dataset="t")
    assert _ids(rows) == expected


def test_records_and_groups_order_absolute_then_id_alike():
    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({"amount": [1, -1], "id": [1, 2]}))
    sort = [{"colId": "amount", "sort": "asc", "type": "absolute"}, {"colId": "id", "sort": "asc"}]
    records = read_rows({"sortModel": sort}, con.table, dataset="t")["rowData"]
    groups = read_rows({"sortModel": sort, "rowGroupCols": _cols("id"), "groupKeys": []}, con.table, dataset="t")
    assert [r["id"] for r in records] == [1, 2] == [r[LABELS_FIELD]["id"] for r in groups["rowData"]]
