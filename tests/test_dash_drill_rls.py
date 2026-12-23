"""Dash drill-through must enforce the same read grants as pivot queries."""

import pyarrow as pa
import pytest
from dash import Dash, html

from pivot_engine.core.identity import CanonicalPathCodec
from pivot_engine.dash_integration import register_pivot_app
from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
from pivot_engine.security import User
from pivot_engine.tanstack_adapter import create_tanstack_adapter
from serverside_pivot import DashTanstackPivot


@pytest.fixture
def adapter():
    adapter = create_tanstack_adapter()
    try:
        adapter.controller.load_data_from_arrow(
            "sales", pa.table({"region": ["EU", "US", "US"], "amount": [10, 20, 30]})
        )
        yield adapter
    finally:
        adapter.controller.close()


def _app():
    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="p", table="sales", serverSide=True)])
    return app


def _policy(**permissions):
    return RuntimeDatasetAuthorizer({
        "sales": {
            "rowSecurity": {"mode": "claims", "claims": {"region": "region"}},
            **permissions,
        }
    })


async def _principal(request):
    # Test identities stand in for the host's authenticated sessions.
    region = request.headers.get("X-Test-Region")
    return User(id=region or "guest", username="viewer", role="viewer",
                attributes={"region": region} if region else {})


def _drill(client, region="EU", **query):
    return client.get("/api/drill-through", query_string={"table": "sales", **query},
                      headers={"X-Test-Region": region})


def test_drill_scopes_first_read_and_reads_after_subscription(adapter):
    app = _app()
    register_pivot_app(
        app, lambda: adapter, "p", allowed_drill_tables=["sales"],
        drill_authorizer=lambda request, table: True,
        runtime_dataset_authorizer=_policy(), runtime_principal_getter=_principal,
    )
    client = app.server.test_client()

    def assert_eu_only():
        response = _drill(client)
        assert response.status_code == 200
        assert response.json["total_rows"] == 1
        assert [row["region"] for row in response.json["rows"]] == ["EU"]

    assert_eu_only()
    subscription = client.post(
        "/_serverside_pivot/subscription", headers={"X-Test-Region": "EU"},
        json={
            "pivotId": "p", "table": "sales", "action": "subscribe",
            "state": {
                "rowFields": ["region"], "colFields": [], "filters": {}, "sorting": [],
                "expanded": {}, "valConfigs": [{"id": "amount_sum", "field": "amount", "agg": "sum"}],
            },
            "payload": {"startRow": 0, "endRow": 10},
        },
    )
    assert subscription.status_code == 200
    assert [row["_path"] for row in subscription.json["rows"]] == ["EU"]
    assert_eu_only()
    empty = _drill(client, row_fields="region", row_path="US")
    assert empty.status_code == 200
    assert empty.json["rows"] == []
    assert empty.json["total_rows"] == 0
    by_key = _drill(client, row_fields="region", row_key=CanonicalPathCodec.encode(["US"]))
    assert by_key.status_code == 200
    assert by_key.json["total_rows"] == 0
    assert by_key.json["rows"] == []
    page = _drill(client, "US", page_size=1, page=1, sort_col="amount")
    assert page.status_code == 200
    assert page.json["total_rows"] == 2
    assert [row["amount"] for row in page.json["rows"]] == [30]
    assert_eu_only()


def test_drill_denies_unusable_scope_without_revealing_schema(adapter):
    app = _app()
    policy = _policy(rowSecurity={"mode": "claims", "claims": {"region": "missing_column"}})
    register_pivot_app(
        app, lambda: adapter, "p",
        runtime_dataset_authorizer=policy, runtime_principal_getter=_principal,
    )
    response = _drill(app.server.test_client())
    assert response.status_code == 403
    assert response.json == {"error": "Forbidden"}


def test_drill_accepts_shared_policy_and_adapter(adapter):
    app = _app()
    policy = _policy()

    def get_adapter():
        return adapter

    for pivot in ("p", "second"):
        register_pivot_app(
            app, get_adapter, pivot, allowed_drill_tables=["sales"],
            runtime_dataset_authorizer=policy, runtime_principal_getter=_principal,
        )
    response = _drill(app.server.test_client())
    assert response.status_code == 200
    assert response.json["total_rows"] == 1
    assert [row["region"] for row in response.json["rows"]] == ["EU"]


@pytest.mark.parametrize("policy, principal, region", [
    (None, None, "EU"),
    (None, _principal, "EU"),
    (_policy(), None, "EU"),
    (_policy(), _principal, ""),
    (_policy(operations=["export"]), _principal, "EU"),
    (_policy(), lambda request: None, "EU"),
])
def test_drill_denies_missing_read_grant_before_adapter_access(policy, principal, region):
    app = _app()
    register_pivot_app(
        app, lambda: pytest.fail("unauthorized adapter access"), "p",
        dev_unauthenticated=False, drill_authorizer=lambda request, table: True,
        runtime_dataset_authorizer=policy, runtime_principal_getter=principal,
    )
    response = _drill(app.server.test_client(), region)
    assert response.status_code == 403
    assert response.json == {"error": "Forbidden"}


@pytest.mark.parametrize("first_table, expected", [("other", 200), ("sales", 403)])
def test_shared_drill_route_never_uses_another_pivots_policy(adapter, first_table, expected):
    app = _app()
    register_pivot_app(
        app, lambda: adapter, "first", allowed_drill_tables=[first_table],
        dev_unauthenticated=True,
    )
    register_pivot_app(
        app, lambda: adapter, "p", allowed_drill_tables=["sales"],
        runtime_dataset_authorizer=_policy(), runtime_principal_getter=_principal,
    )
    response = _drill(app.server.test_client())
    assert response.status_code == expected
    if expected == 200:
        assert response.json["total_rows"] == 1
        assert [row["region"] for row in response.json["rows"]] == ["EU"]
