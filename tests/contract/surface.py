"""Describe the public API (docs/PUBLIC_API.md) of whichever serverside-pivot is importable, as plain JSON.

It runs against the source tree or an installed wheel, including older releases, so it imports nothing from the
tests and reports a surface that a release lacks as absent instead of failing.

    python tests/contract/surface.py                 # print the surface
    python tests/contract/surface.py --check FILE    # exit 1 if it differs from FILE
"""

from __future__ import annotations

import argparse
import dataclasses
import enum
import importlib
import inspect
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Mapping, Optional

# Public module -> names used when the module does not declare ``__all__`` itself.
PUBLIC_MODULES: Dict[str, List[str]] = {
    "pivot_engine": [],
    "pivot_engine.runtime": [],
    "pivot_engine.complete_rest_api": [
        "CompletePivotAPI", "RealTimePivotAPI", "create_complete_api", "create_realtime_api",
    ],
    "streamlit_serverside_pivot": [],
}
# Older import paths that must keep resolving to the same object: path -> names.
COMPATIBILITY_PATHS: Dict[str, List[str]] = {
    "pivot_engine.transport": ["TanStackOperation", "TanStackRequest", "TanStackResponse"],
    "pivot_engine.transport.contracts": ["TanStackOperation", "TanStackRequest", "TanStackResponse"],
    "pivot_engine.tanstack_adapter": [
        "TanStackOperation", "TanStackPivotAdapter", "TanStackRequest", "TanStackResponse", "create_tanstack_adapter",
    ],
    "pivot_engine.transport.ssrm": ["SsrmOptions", "SsrmRequestError"],
}
# The documented methods of public classes. Their other methods are private.
DOCUMENTED_METHODS: Dict[str, List[str]] = {
    "TanStackPivotAdapter": ["load_data", "push_stream_changes"],
    "ScalablePivotController": [
        "close", "load_data_from_arrow", "register_ibis_table", "register_oracle_table", "register_sql_dataset",
    ],
    "PivotRuntimeService": ["process", "process_async"],
    "CompletePivotAPI": ["get_app"],
    "RealTimePivotAPI": ["get_app"],
}
STABLE_ROUTES = (
    "GET /health",
    "POST /v1/runtime",
    "GET /v1/runtime/payload/{token}",
    "POST /v1/runtime/subscription",
    "POST /v1/runtime/stream",
    "POST /v1/ssrm/{table}/rows",
    "POST /v1/ssrm/{table}/filter-values",
    "WS /ws/pivot/{connection_id}",
    "GET /api/drill-through",
)


# --------------------------------------------------------------------- Python


def _default(value: Any) -> Any:
    """A default as JSON when its value is deterministic, else its type: never a memory address."""
    if isinstance(value, enum.Enum):
        return f"{type(value).__name__}.{value.name}"
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (list, tuple)):
        return [_default(item) for item in value]
    if isinstance(value, Mapping):
        return {str(key): _default(item) for key, item in value.items()}
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return f"<{type(value).__name__}>"
    if repr(value) == "<factory>":
        return "<factory>"
    return f"<{type(value).__name__}>"


def _parameters(function: Any) -> List[Dict[str, Any]]:
    out = []
    for parameter in inspect.signature(function).parameters.values():
        if parameter.name == "self":
            continue
        entry: Dict[str, Any] = {"name": parameter.name, "kind": parameter.kind.name.lower()}
        if parameter.default is not inspect.Parameter.empty:
            entry["default"] = _default(parameter.default)
        out.append(entry)
    return out


def _describe(value: Any) -> Dict[str, Any]:
    if isinstance(value, type) and issubclass(value, enum.Enum):
        return {"type": "enum", "members": {member.name: _default(member.value) for member in value}}
    if isinstance(value, type):
        out: Dict[str, Any] = {"type": "class"}
        if issubclass(value, BaseException):
            out["exception"] = next(base.__name__ for base in value.__mro__[1:] if base.__module__ == "builtins")
        try:
            out["constructor"] = _parameters(value)
        except ValueError:  # an exception that keeps the builtin constructor has no signature
            out["constructor"] = []
        if dataclasses.is_dataclass(value):
            out["fields"] = [item.name for item in dataclasses.fields(value) if not item.name.startswith("_")]
        methods = {
            name: _parameters(getattr(value, name))
            for name in DOCUMENTED_METHODS.get(value.__name__, []) if hasattr(value, name)
        }
        if methods:
            out["methods"] = methods
        return out
    if callable(value):
        return {"type": "function", "parameters": _parameters(value)}
    return {"type": "constant", "value": _default(value)}


def python_surface() -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for module_name, fallback in PUBLIC_MODULES.items():
        module = importlib.import_module(module_name)
        names = getattr(module, "__all__", None) or fallback
        out[module_name] = {name: _describe(getattr(module, name)) for name in sorted(names)}
    return out


def compatibility_surface() -> Dict[str, List[str]]:
    return {
        module_name: [name for name in names if hasattr(importlib.import_module(module_name), name)]
        for module_name, names in COMPATIBILITY_PATHS.items()
    }


# --------------------------------------------------------------------- protocol, Dash and routes


def protocol_surface() -> Dict[str, Any]:
    root = Path(importlib.import_module("pivot_engine.runtime").__file__).parent
    return {
        name: json.loads((root / filename).read_text(encoding="utf-8"))
        for name, filename in (("request", "runtime-contract.schema.json"), ("response", "runtime-response.schema.json"))
    }


def _prop_type(value: Any) -> Any:
    """A Dash prop type without descriptions, and with unions in a stable order.

    Older Dash generators expand a boolean to ``true | false``, each a shape with only ``valueOf``.
    """
    if isinstance(value, Mapping):
        if value.get("name") == "shape" and set(value.get("value") or ()) == {"valueOf"}:
            return {**{key: item for key, item in value.items() if key == "required"}, "name": "bool"}
        return {key: _prop_type(item) for key, item in sorted(value.items()) if key not in {"description", "raw"}}
    if isinstance(value, list):
        members = {json.dumps(_prop_type(item), sort_keys=True) for item in value}
        return [json.loads(item) for item in sorted(members)]
    return value


def dash_props(metadata: Mapping[str, Any]) -> Dict[str, Any]:
    (component,) = metadata.values()
    return {
        name: {"type": _prop_type(prop.get("type", {})), "required": bool(prop.get("required"))}
        for name, prop in sorted(component["props"].items())
    }


def dash_surface() -> Dict[str, Any]:
    # Import the class as an application does: importing its module would replace the class on the package.
    from serverside_pivot import DashTanstackPivot

    package = Path(sys.modules[DashTanstackPivot.__module__].__file__).parent
    return dash_props(json.loads((package / "metadata.json").read_text(encoding="utf-8")))


async def _user() -> Any:
    return SimpleNamespace(id="contract", role="viewer", attributes={})


def _engine(tables: Mapping[str, Any]) -> Any:
    from pivot_engine import create_tanstack_adapter

    adapter = create_tanstack_adapter(":memory:public_api_contract")
    for name, table in tables.items():
        adapter.controller.load_data_from_arrow(name, table)
    return adapter


def _ssrm_app(adapter: Any) -> Any:
    from fastapi import FastAPI
    from pivot_engine import PivotRuntimeService, RuntimeDatasetAuthorizer
    from pivot_engine.runtime import register_ssrm_api
    from pivot_engine.transport.ssrm import SsrmOptions

    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    app = FastAPI()
    register_ssrm_api(
        app, lambda: service, current_user_dependency=_user,
        dataset_authorizer=RuntimeDatasetAuthorizer({
            "sales": {"roles": {"viewer"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}},
        }),
        options=SsrmOptions(record_keys={"sales": ("order_id",)}),
    )
    return app


def routes_surface(adapter: Any) -> List[str]:
    from dash import Dash, html
    from pivot_engine import register_pivot_app
    from pivot_engine.complete_rest_api import RealTimePivotAPI

    found = set()
    for app in (RealTimePivotAPI(adapter.controller).get_app(), _ssrm_app(adapter)):
        # Newer FastAPI versions nest included routers; the OpenAPI document lists every HTTP route.
        for path, methods in app.openapi()["paths"].items():
            found |= {f"{method.upper()} {path}" for method in methods}
        found |= {f"WS {route.path}" for route in app.routes if type(route).__name__ == "APIWebSocketRoute"}
    dash_app = Dash("public_api_contract")
    dash_app.layout = html.Div()
    register_pivot_app(dash_app, adapter_getter=lambda: adapter, pivot_id="contract", dev_unauthenticated=True)
    for rule in dash_app.server.url_map.iter_rules():
        found |= {f"{method} {rule.rule}" for method in rule.methods or ()}
    return [route for route in STABLE_ROUTES if route in found]


# --------------------------------------------------------------------- AG Grid SSRM


def _column(name: str, agg: Optional[str] = None) -> Dict[str, Any]:
    return {"id": name, "field": name, "displayName": name, **({"aggFunc": agg} if agg else {})}


def _rows_request(**changes: Any) -> Dict[str, Any]:
    """AG Grid 36.2 ``IServerSideGetRowsRequest``."""
    return {
        "startRow": 0, "endRow": 100, "rowGroupCols": [], "valueCols": [], "pivotCols": [], "pivotMode": False,
        "groupKeys": [], "filterModel": None, "sortModel": [], **changes,
    }


def ssrm_cases() -> Dict[str, Dict[str, Any]]:
    """Requests whose answers are part of the contract. Never edit one: add another."""
    groups = [_column("region"), _column("product")]
    amount = [_column("amount", "sum")]

    def filtered(model: Any) -> Dict[str, Any]:
        by_id = [{"colId": "order_id", "sort": "asc"}]
        return {"route": "rows", "body": _rows_request(filterModel=model, sortModel=by_id)}

    def text(option: str, value: Optional[str] = None) -> Dict[str, Any]:
        return {"filterType": "text", "type": option, **({} if value is None else {"filter": value})}

    def number(option: str, value: Any, to: Any = None) -> Dict[str, Any]:
        return {"filterType": "number", "type": option, "filter": value, **({} if to is None else {"filterTo": to})}

    def date(option: str, value: str, to: Optional[str] = None) -> Dict[str, Any]:
        return {"filterType": "date", "type": option, "dateFrom": value, "dateTo": to}

    rows = {
        "groups": _rows_request(rowGroupCols=groups, valueCols=amount),
        "groups_page": _rows_request(rowGroupCols=groups, valueCols=amount, startRow=1, endRow=2),
        "groups_past_the_end": _rows_request(rowGroupCols=groups, valueCols=amount, startRow=50, endRow=60),
        "groups_sorted_by_key": _rows_request(
            rowGroupCols=groups, valueCols=amount, sortModel=[{"colId": "region", "sort": "desc"}]),
        "groups_sorted_by_value": _rows_request(
            rowGroupCols=groups, valueCols=amount, sortModel=[{"colId": "amount", "sort": "desc"}]),
        "groups_sorted_by_absolute_value": _rows_request(
            rowGroupCols=groups, valueCols=amount, sortModel=[{"colId": "amount", "sort": "desc", "type": "absolute"}]),
        "children": _rows_request(rowGroupCols=groups, valueCols=amount, groupKeys=["EMEA"]),
        "children_of_null": _rows_request(
            rowGroupCols=groups, valueCols=amount, groupKeys=['{"type":"none","value":null,"version":1}']),
        "group_records": _rows_request(rowGroupCols=groups, valueCols=amount, groupKeys=["EMEA", "Bonds"]),
        "records_page": _rows_request(startRow=2, endRow=4, sortModel=[{"colId": "order_id", "sort": "desc"}]),
        **{f"aggregation_{agg}": _rows_request(rowGroupCols=[_column("region")], valueCols=[_column("amount", agg)])
           for agg in ("sum", "min", "max", "count", "avg")},
        "pivot": _rows_request(
            rowGroupCols=[_column("region")], valueCols=amount, pivotCols=[_column("year")], pivotMode=True),
        "pivot_sorted_by_cell": _rows_request(
            rowGroupCols=[_column("region")], valueCols=amount, pivotCols=[_column("year")], pivotMode=True,
            sortModel=[{"colId": "2025_amount", "sort": "desc"}]),
        "pivot_without_groups": _rows_request(valueCols=amount, pivotCols=[_column("year")], pivotMode=True),
        "error_unknown_column": _rows_request(rowGroupCols=[_column("nope")]),
        "error_unsupported_aggregation": _rows_request(rowGroupCols=groups, valueCols=[_column("amount", "first")]),
        "error_invalid_window": _rows_request(startRow=5, endRow=1),
        "error_invalid_value": _rows_request(filterModel={"quantity": number("equals", "many")}),
        "error_unsupported_filter": _rows_request(filterModel={"region": text("matches", "E")}),
        "error_advanced_filter": _rows_request(filterModel={"filterType": "join", "type": "AND", "conditions": []}),
    }
    out = {name: {"route": "rows", "body": body} for name, body in rows.items()}
    out.update({
        "filter_text_equals": filtered({"region": text("equals", "emea")}),
        "filter_text_not_equal": filtered({"region": text("notEqual", "EMEA")}),
        "filter_text_contains": filtered({"product": text("contains", "on")}),
        "filter_text_not_contains": filtered({"product": text("notContains", "on")}),
        "filter_text_starts_with": filtered({"product": text("startsWith", "b")}),
        "filter_text_ends_with": filtered({"product": text("endsWith", "DS")}),
        "filter_blank": filtered({"region": text("blank")}),
        "filter_not_blank": filtered({"region": text("notBlank")}),
        "filter_number_equals": filtered({"quantity": number("equals", 0)}),
        "filter_number_greater": filtered({"quantity": number("greaterThan", 2)}),
        "filter_number_less_or_equal": filtered({"quantity": number("lessThanOrEqual", 2)}),
        "filter_number_in_range": filtered({"quantity": number("inRange", 1, 4)}),
        "filter_date_equals": filtered({"traded": date("equals", "2025-01-02 00:00:00")}),
        "filter_date_in_range": filtered({"traded": date("inRange", "2025-01-01 00:00:00", "2025-01-04 00:00:00")}),
        "filter_set": filtered({"region": {"filterType": "set", "values": ["APAC", None]}}),
        "filter_set_empty": filtered({"region": {"filterType": "set", "values": []}}),
        "filter_or": filtered({"quantity": {"filterType": "number", "operator": "OR", "conditions": [
            number("equals", 1), number("equals", 5)]}}),
        "filter_two_columns": filtered({"region": text("equals", "EMEA"), "quantity": number("greaterThan", 1)}),
        "filter_multi": filtered({"region": {"filterType": "multi", "filterModels": [
            text("contains", "A"), {"filterType": "set", "values": ["EMEA"]}]}}),
        "filter_values": {"route": "filter-values", "body": {"field": "region"}},
        "filter_values_ignore_their_own_filter": {"route": "filter-values", "body": {
            "field": "region", "filterModel": {"region": text("equals", "EMEA"), "quantity": number("lessThan", 3)}}},
        "filter_values_search_and_page": {"route": "filter-values", "body": {
            "field": "product", "search": "o", "offset": 1, "limit": 1}},
        "error_filter_values_unknown_column": {"route": "filter-values", "body": {"field": "nope"}},
        "error_not_authorized": {"route": "rows", "table": "secret", "body": _rows_request()},
    })
    return out


def contract_tables() -> Dict[str, Any]:
    import datetime as dt
    from decimal import Decimal

    import pyarrow as pa

    day = dt.date(2025, 1, 1)
    sales = pa.table({
        "order_id": pa.array(range(1, 9), pa.int64()),
        "region": ["EMEA", "EMEA", "APAC", "APAC", None, "", "EMEA", "APAC"],
        "product": ["Bonds", "Rates", "Bonds", "Options", "Rates", "Bonds", "Bonds", "Rates"],
        "year": ["2024", "2025", "2024", "2025", "2025", "2024", "2025", "2024"],
        "traded": [day + dt.timedelta(days=i) for i in range(8)],
        "quantity": pa.array([0, 1, 2, 3, 4, 5, 6, None], pa.int64()),
        "amount": pa.array([Decimal(v) for v in ("10.50", "-20.25", "5.00", "7.75", "1.10", "2.20", "3.30", "-90.00")],
                           pa.decimal128(12, 2)),
    })
    return {"sales": sales, "secret": sales.slice(0, 1)}


def ssrm_surface(adapter: Any) -> Dict[str, Any]:
    from fastapi.testclient import TestClient

    out: Dict[str, Any] = {}
    with TestClient(_ssrm_app(adapter)) as client:
        for name, case in ssrm_cases().items():
            table = case.get("table", "sales")
            response = client.post(f"/v1/ssrm/{table}/{case['route']}", json=case["body"])
            answer = response.json()
            if response.status_code != 200:  # the code is stable; the message is prose
                answer = {"code": answer.get("code"), "message": "<text>" if answer.get("message") else None}
            out[name] = {"request": case, "status": response.status_code, "response": answer}
    return out


def collect() -> Dict[str, Any]:
    adapter = _engine(contract_tables())
    try:
        surface = {
            "python": python_surface(),
            "compatibility": compatibility_surface(),
            "protocol": protocol_surface(),
            "dash": dash_surface(),
            "routes": routes_surface(adapter),
            "ssrm": ssrm_surface(adapter),
        }
    finally:
        adapter.controller.close()
    return json.loads(json.dumps(surface, sort_keys=True))


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", type=Path)
    parser.add_argument("--output", type=Path)
    options = parser.parse_args(argv)
    surface = collect()
    if options.output:
        options.output.write_text(json.dumps(surface, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    elif options.check is None:
        print(json.dumps(surface, indent=1, sort_keys=True))
    if options.check is not None:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from compatibility import differences

        changes = differences(json.loads(options.check.read_text(encoding="utf-8")), surface)
        for change in changes:
            print(change)
        print(f"public API: {len(changes)} difference(s) from {options.check.name}")
        return 1 if changes else 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
