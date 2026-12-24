"""A user attribute that names nobody's rows refuses, on every edge that applies row rules (REQ-SEC-002).

The dataset has rows whose rule columns are empty text, blank text or NULL: an attribute taken literally would
open them. An attribute of the wrong type (text for a number column) is a refusal too, not a server error.
"""

from __future__ import annotations

import datetime as dt
import json
from typing import Any

import pyarrow as pa
import pyarrow.flight as fl
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pivot_engine.core.authority.scope import ScopeValueError
from pivot_engine.flight_server import PivotFlightServer
from pivot_engine.runtime import PivotRuntimeService
from pivot_engine.runtime.dataset_authorization import RowScopeAuthorizationError, RuntimeDatasetAuthorizer
from pivot_engine.runtime.http_transport import register_runtime_http_transport
from pivot_engine.runtime.mutation_authorization import RuntimeMutationAuthorizer
from pivot_engine.runtime.ssrm_service import register_ssrm_api
from pivot_engine.security import User, apply_rls_to_spec
from pivot_engine.tanstack_adapter import create_tanstack_adapter
from pivot_engine.types.pivot_spec import PivotSpec

from .isolation_fixtures import TABLE, Principal
from .test_rest_isolation_matrix import CASES as REST_CASES
from .test_tenant_isolation_matrix import BASE_STATE, PROTOCOL_KIND, READ_CASES

TENANTS = ["A", "", "  ", None]
NAMES_NOBODY = [None, "", "  ", "\t\n", [], ["A", ""], ["A", " "], ["A", None], (), float("nan"), ["A", float("nan")]]
# (rule column, attribute): no exact value of the column's type.
WRONG_TYPE = [
    ("branch", "north"), ("branch", "1.5"), ("branch", True), ("rate", "nan"), ("rate", "north"),
    ("price", "north"), ("price", "1e50"), ("day", "north"), ("day", "5"), ("day", 5), ("day", "2026-13-45"),
    ("seen", "north"), ("open", "true"), ("missing_column", "A"),
]


def _table() -> pa.Table:
    n = len(TENANTS)
    return pa.table({
        "tenant": pa.array(TENANTS, pa.string()),
        "region": pa.array(["North"] * n, pa.string()),
        "product": pa.array(["x"] * n, pa.string()),
        "amount": pa.array([1] * n, pa.int64()),
        "secret": pa.array([f"secret-{i}" for i in range(n)], pa.string()),
        "id": pa.array([f"n{i}" for i in range(n)], pa.string()),
        "parent_id": pa.array([None] * n, pa.string()),
        "branch": pa.array([1, 2, None, None], pa.int64()),
        "rate": pa.array([1.5, float("nan"), None, None], pa.float64()),
        "price": pa.array([1, 2, None, None], pa.decimal128(9, 2)),
        "day": pa.array([dt.date(2026, 1, 5), None, None, None], pa.date32()),
        "seen": pa.array([dt.datetime(2026, 1, 5), None, None, None], pa.timestamp("us")),
        "open": pa.array([True, False, None, None], pa.bool_()),
    })


def _authorizer(column: str) -> RuntimeDatasetAuthorizer:
    return RuntimeDatasetAuthorizer({TABLE: {
        "roles": {"viewer"}, "operations": {"read", "export", "mutate"},
        "rowSecurity": {"mode": "claims", "claims": {"claim": column}},
    }})


class _Env:
    def __init__(self, column: str, attribute: Any):
        self.adapter = create_tanstack_adapter(backend_uri=":memory:")
        self.adapter.controller.load_data_from_arrow(TABLE, _table())
        self.principal = User(id="u", username="u", role="viewer", attributes={"claim": attribute})
        service = PivotRuntimeService(adapter_getter=lambda: self.adapter)
        app = FastAPI()

        async def user():
            return self.principal

        policy = _authorizer(column)
        register_runtime_http_transport(
            app, lambda: service, current_user_dependency=user, dataset_authorizer=policy,
            mutation_authorizer=RuntimeMutationAuthorizer({TABLE: {"roles": {"viewer"}, "columns": {"amount"}}}))
        register_ssrm_api(app, lambda: service, current_user_dependency=user, dataset_authorizer=policy)
        self.client = TestClient(app, raise_server_exceptions=False)

    def runtime(self, case):
        overrides, payload, _ = READ_CASES[case]
        return self.client.post("/v1/runtime", json={
            "schemaVersion": 1, "kind": PROTOCOL_KIND[case], "requestId": case, "table": TABLE,
            "clientInstance": "c", "stateEpoch": 1, "windowSeq": 1,
            "state": {**BASE_STATE, **overrides}, "payload": payload})


def _refused(response) -> None:
    assert response.status_code == 403, (response.status_code, response.text)
    assert "secret-" not in response.text and "North" not in response.text
    body = response.json()
    assert not body.get("rowData") and not body.get("values")
    assert not (body.get("payload") or {}).get("data")


SSRM_ROWS = {"startRow": 0, "endRow": 10, "rowGroupCols": [], "groupKeys": [], "pivotCols": [], "valueCols": [],
             "pivotMode": False, "filterModel": {}, "sortModel": []}
SSRM_CASES = [("rows", SSRM_ROWS), ("filter-values", {"field": "secret", "filterModel": {}})]


def _every_edge(env: _Env, runtime_cases=sorted(READ_CASES)) -> None:
    for path, body in SSRM_CASES:
        _refused(env.client.post(f"/v1/ssrm/{TABLE}/{path}", json=body))
    for case in runtime_cases:
        _refused(env.runtime(case))
    for path in ("subscription", "stream"):
        _refused(env.client.post(f"/v1/runtime/{path}", json={
            "table": TABLE, "action": "subscribe", "state": BASE_STATE, "payload": {"start": 0, "end": 10}}))


@pytest.mark.parametrize("attribute", NAMES_NOBODY, ids=repr)
def test_an_attribute_that_names_nobody_opens_no_row_on_any_http_edge(attribute):
    _every_edge(_Env("tenant", attribute))


@pytest.mark.parametrize("column,attribute", WRONG_TYPE, ids=repr)
def test_an_attribute_of_the_wrong_type_is_refused_on_every_http_edge(column, attribute):
    _every_edge(_Env(column, attribute))


def test_refusals_do_not_stop_other_users():
    """One user's unusable attribute is not a database failure: it must not open the shared circuit."""
    env = _Env("branch", "north")
    for _ in range(12):
        _refused(env.client.post(f"/v1/ssrm/{TABLE}/rows", json=SSRM_ROWS))
    env.principal = User(id="v", username="v", role="viewer", attributes={"claim": "1"})
    served = env.client.post(f"/v1/ssrm/{TABLE}/rows", json=SSRM_ROWS)
    assert served.status_code == 200, served.text
    assert [row["secret"] for row in served.json()["rowData"]] == ["secret-0"]


@pytest.mark.parametrize("column,attribute", [
    ("tenant", "A"), ("tenant", ["A", "Z"]), ("branch", 1), ("branch", "1"), ("rate", "1.5"), ("price", "1.00"),
    ("day", "2026-01-05"), ("day", dt.date(2026, 1, 5)), ("seen", "2026-01-05T00:00:00"), ("open", True),
])
def test_a_usable_attribute_still_opens_exactly_its_rows(column, attribute):
    response = _Env(column, attribute).client.post(f"/v1/ssrm/{TABLE}/rows", json=SSRM_ROWS)
    assert response.status_code == 200, response.text
    assert [row["secret"] for row in response.json()["rowData"]] == ["secret-0"]


@pytest.mark.parametrize("attribute,column,changed", [
    ("A", "tenant", [99, 1, 1, 1]), ("", "tenant", None), (" ", "tenant", None), (None, "tenant", None),
    ("north", "branch", None),
])
def test_an_unusable_attribute_changes_no_row(attribute, column, changed):
    env = _Env(column, attribute)
    response = env.client.post("/v1/runtime", json={
        "schemaVersion": 1, "kind": "transaction", "requestId": "w", "table": TABLE, "clientInstance": "c",
        "stateEpoch": 1, "windowSeq": 1, "state": BASE_STATE,
        "payload": {"refreshMode": "none", "keyFields": ["product", "region"],
                    "update": [{"keys": {"product": "x", "region": "North"}, "values": {"amount": 99}}]}})
    stored = env.adapter.controller.con.con.execute(f"SELECT amount FROM {TABLE} ORDER BY id").fetchall()
    assert [amount for (amount,) in stored] == (changed or [1] * len(TENANTS)), response.text
    assert "secret-" not in response.text
    if changed is None:
        assert response.status_code == 403, response.text


@pytest.mark.parametrize("attribute,column", [("", "tenant"), (["A", ""], "tenant"), ("north", "branch")])
def test_rest_and_flight_refuse_an_unusable_attribute(attribute, column):
    import pivot_engine.complete_rest_api as rest
    import pivot_engine.security as security
    from pivot_engine.complete_rest_api import CompletePivotAPI
    from pivot_engine.scalable_pivot_controller import ScalablePivotController

    controller = ScalablePivotController(backend_uri=":memory:")
    controller.load_data_from_arrow(TABLE, _table())
    api = CompletePivotAPI(controller, dataset_authorizer=_authorizer(column))

    async def user():
        return User(id="u", username="u", role="viewer", attributes={"claim": attribute})

    for module in (rest, security):
        api.app.dependency_overrides[module.get_current_user] = user
    client = TestClient(api.app, raise_server_exceptions=False)
    for (method, path), bodies in REST_CASES.items():
        for body in bodies:
            _refused(client.request(method, path, json=body))

    principal = Principal(attributes={"claim": attribute})
    server = PivotFlightServer(controller, location=None, principal_resolver=lambda _token: principal,
                               dataset_authorizer=_authorizer(column))
    context = type("Ctx", (), {"get_middleware": lambda self, _name: type("Auth", (), {"principal": principal})()})()
    spec = {"table": TABLE, "rows": ["secret"], "measures": [{"field": "amount", "agg": "sum", "alias": "s"}],
            "filters": []}
    try:
        with pytest.raises(fl.FlightUnauthorizedError):
            list(server.do_action(context, fl.Action("pivot", json.dumps(spec).encode())))
    finally:
        server.shutdown()


@pytest.mark.parametrize("attribute", NAMES_NOBODY, ids=repr)
def test_no_grant_is_issued_and_no_rule_is_derived(attribute):
    principal = User(id="u", username="u", role="viewer", attributes={"tenant": attribute, "claim": attribute})
    with pytest.raises(RowScopeAuthorizationError):
        _authorizer("tenant").authorize(principal=principal, table=TABLE, operation="read")
    # Without a dataset policy, the attributes themselves are the row rules.
    with pytest.raises(ScopeValueError):
        apply_rls_to_spec(PivotSpec(table=TABLE), principal)
