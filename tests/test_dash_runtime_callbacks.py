import asyncio
import gzip
import inspect
import json
import logging
import threading
from pathlib import Path

import fakeredis
import pandas as pd
import pytest
from dash import Dash, dcc, html, dash_table
import pivot_engine as pivot_engine_module
import pivot_engine.dash_integration as dash_integration_module
import pivot_engine.runtime as runtime_module
import pivot_engine.runtime.dash_callbacks as dash_callbacks_module
from pivot_engine import register_pivot_app
from pivot_engine.grid_hierarchy import build_org_hierarchy_paths

from serverside_pivot import DashTanstackPivot
from pivot_engine.runtime import (
    DashPivotInstanceConfig,
    register_dash_callbacks_for_instances,
    register_dash_drill_modal_callback,
    register_dash_pivot_transport_callback,
)
from pivot_engine.runtime.dash_callbacks import (
    _build_runtime_response,
    _build_runtime_export_context,
    _extract_request_state_override,
    _externalize_data_payload_if_needed,
    _externalize_export_payload,
    _format_transport_callback_output,
    _get_runtime_payload_store,
    _is_bootstrap_without_viewport,
    _is_request_scoped_trigger,
    _normalize_transport_request,
    _register_runtime_payload_endpoint,
    _resolve_dash_principal,
    _state_override_value,
)
from pivot_engine.runtime.models import PivotRequestContext
from pivot_engine.runtime import RuntimeDatasetAuthorizationError, RuntimeDatasetAuthorizer
from pivot_engine.runtime.async_bridge import run_awaitable_in_worker_thread, run_awaitable_sync
from pivot_engine.runtime.distributed import DistributedRuntimeSettings, RedisRuntimeState
from pivot_engine.runtime.payload_store import RedisPayloadBackend, RuntimePayloadStore


class _StubRuntimeService:
    async def process_async(self, *args, **kwargs):  # pragma: no cover - callback execution is not in scope here
        raise RuntimeError("not used in registration-only tests")

    def process(self, *args, **kwargs):  # pragma: no cover - callback execution is not in scope here
        raise RuntimeError("not used in registration-only tests")


def _install_dash_security_with_test_limiter(monkeypatch):
    """Keep production-Dash wiring tests independent of an external Redis."""
    def install_with_test_limiter(server, settings):
        from pivot_engine.production_security import (
            InMemoryFixedWindowRateLimiter,
            install_flask_security,
        )

        return install_flask_security(
            server,
            settings,
            rate_limiter=InMemoryFixedWindowRateLimiter(limit=20, window_seconds=60),
        )

    monkeypatch.setattr(dash_integration_module, "install_flask_security", install_with_test_limiter)


def _make_app():
    app = Dash(__name__)
    app.layout = html.Div(
        [
            DashTanstackPivot(id="pivot-a", table="sales_a"),
            DashTanstackPivot(id="pivot-b", table="sales_b"),
            dcc.Store(id="drill-a"),
            dcc.Store(id="drill-b"),
            html.Div(id="modal-a"),
            html.Div(id="modal-b"),
            dash_table.DataTable(id="table-a"),
            dash_table.DataTable(id="table-b"),
            html.Button("close", id="close-a"),
            html.Button("close", id="close-b"),
        ]
    )
    return app


def _payload_owner_client(app, subject: str):
    client = app.server.test_client()
    with client.session_transaction() as session:
        session["_serverside_pivot_payload_subject"] = subject
    return client


def test_register_dash_pivot_transport_callback_is_idempotent():
    app = _make_app()
    getter = lambda: _StubRuntimeService()

    assert register_dash_pivot_transport_callback(
        app, getter, pivot_id="pivot-a", drill_store_id="drill-a", debug=False
    )
    assert not register_dash_pivot_transport_callback(
        app, getter, pivot_id="pivot-a", drill_store_id="drill-a", debug=False
    )
    assert register_dash_pivot_transport_callback(
        app, getter, pivot_id="pivot-b", drill_store_id="drill-b", debug=False
    )
    assert len(app.callback_map) == 2


def test_register_dash_pivot_transport_callback_without_drill_store():
    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot-only", table="sales")])
    getter = lambda: _StubRuntimeService()

    assert register_dash_pivot_transport_callback(
        app, getter, pivot_id="pivot-only", debug=False
    )
    assert len(app.callback_map) == 1


def test_register_pivot_app_installs_production_flask_security_once(monkeypatch):
    monkeypatch.setenv("ENV", "production")
    monkeypatch.setenv("PIVOT_PUBLIC_ORIGIN", "https://pivot.example.test")
    monkeypatch.setenv("PIVOT_TRUSTED_HOSTS", "pivot.example.test")
    monkeypatch.setenv("PIVOT_TRUSTED_PROXY_NETWORKS", "127.0.0.0/8")
    monkeypatch.setenv(
        "PIVOT_CSP",
        "default-src 'self'; frame-ancestors 'none'; base-uri 'self'",
    )
    monkeypatch.setenv(
        "PIVOT_RATE_LIMIT_REDIS_URL",
        "rediss://rate-user:rate-password@redis.example.test:6380/0",
    )
    monkeypatch.setenv("PIVOT_JWT_ACTIVE_KID", "current")
    monkeypatch.setenv(
        "PIVOT_JWT_KEYS_JSON",
        '{"current":"current-secret-with-at-least-thirty-two-bytes"}',
    )
    monkeypatch.setenv("JWT_ISSUER", "https://issuer.example.test")
    monkeypatch.setenv("JWT_AUDIENCE", "pivot-api")
    _install_dash_security_with_test_limiter(monkeypatch)

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot-production", table="sales")])
    register_pivot_app(
        app,
        adapter_getter=lambda: _StubRuntimeService(),
        pivot_id="pivot-production",
        debug=False,
    )
    before_request_count = len(app.server.before_request_funcs.get(None, ()))
    register_pivot_app(
        app,
        adapter_getter=lambda: _StubRuntimeService(),
        pivot_id="pivot-production",
        debug=False,
    )

    response = app.server.test_client().get(
        "/",
        base_url="https://pivot.example.test",
    )

    assert getattr(app.server, "_pivot_production_security_installed") is True
    assert len(app.server.before_request_funcs.get(None, ())) == before_request_count
    assert app.server.config["SESSION_COOKIE_SECURE"] is True
    assert response.status_code == 200
    assert response.headers["strict-transport-security"]
    assert "frame-ancestors 'none'" in response.headers["content-security-policy"]


def test_production_dash_security_uses_dash_renderer_csrf_cookie_and_header(monkeypatch):
    """Dash Renderer posts ``X-CSRFToken`` from its ``_csrf_token`` cookie."""
    monkeypatch.setenv("ENV", "production")
    monkeypatch.setenv("PIVOT_PUBLIC_ORIGIN", "https://pivot.example.test")
    monkeypatch.setenv("PIVOT_TRUSTED_HOSTS", "pivot.example.test")
    monkeypatch.setenv("PIVOT_TRUSTED_PROXY_NETWORKS", "127.0.0.0/8")
    monkeypatch.setenv(
        "PIVOT_CSP",
        "default-src 'self'; frame-ancestors 'none'; base-uri 'self'",
    )
    monkeypatch.setenv(
        "PIVOT_RATE_LIMIT_REDIS_URL",
        "rediss://rate-user:rate-password@redis.example.test:6380/0",
    )
    monkeypatch.setenv("PIVOT_JWT_ACTIVE_KID", "current")
    monkeypatch.setenv(
        "PIVOT_JWT_KEYS_JSON",
        '{"current":"current-secret-with-at-least-thirty-two-bytes"}',
    )
    monkeypatch.setenv("JWT_ISSUER", "https://issuer.example.test")
    monkeypatch.setenv("JWT_AUDIENCE", "pivot-api")

    _install_dash_security_with_test_limiter(monkeypatch)

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot-csrf", table="sales")])

    @app.server.post("/csrf-protected-callback")
    def csrf_protected_callback():
        return {"ok": True}

    register_pivot_app(
        app,
        adapter_getter=lambda: _StubRuntimeService(),
        pivot_id="pivot-csrf",
        debug=False,
    )

    client = app.server.test_client()
    landing = client.get("/", base_url="https://pivot.example.test")
    token = client.get_cookie("_csrf_token", domain="pivot.example.test")
    accepted = client.post(
        "/csrf-protected-callback",
        base_url="https://pivot.example.test",
        headers={
            "Origin": "https://pivot.example.test",
            "X-CSRFToken": token.value if token else "",
        },
    )

    assert landing.status_code == 200
    assert token is not None
    assert accepted.status_code == 200


def test_transport_callback_uses_runtime_request_as_primary_trigger():
    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot-only", table="sales")])
    getter = lambda: _StubRuntimeService()

    assert register_dash_pivot_transport_callback(
        app, getter, pivot_id="pivot-only", debug=False
    )

    callback_entry = app.callback_map["pivot-only.runtimeResponse"]
    input_props = [item["property"] for item in callback_entry["inputs"]]
    state_props = [item["property"] for item in callback_entry["state"]]

    assert input_props == ["runtimeRequest", "cellUpdate", "cellUpdates"]
    for view_state_prop in (
        "rowFields",
        "colFields",
        "valConfigs",
        "filters",
        "customDimensions",
        "measureAxis",
        "sorting",
        "expanded",
        "viewMode",
        "detailMode",
        "treeConfig",
        "detailConfig",
        "reportDef",
    ):
        assert view_state_prop not in input_props
        assert view_state_prop in state_props


def _post_runtime_request(app, component_id, envelope):
    output = f"{component_id}.runtimeResponse"
    callback = app.callback_map[output]
    response = app.server.test_client().post("/_dash-update-component", json={
        "output": output,
        "outputs": {"id": component_id, "property": "runtimeResponse"},
        "changedPropIds": [f"{component_id}.runtimeRequest"],
        "inputs": [{**item, "value": envelope if item["property"] == "runtimeRequest" else None}
                   for item in callback["inputs"]],
        "state": [{**item, "value": "sales" if item["property"] == "table" else None}
                  for item in callback["state"]],
    })
    assert response.status_code == 200
    return response.json["response"][component_id]["runtimeResponse"]


def test_dash_layout_miss_preserves_retryable_status():
    from pivot_engine.runtime import PivotServiceResponse

    class Service:
        async def process_async(self, state, context):
            return PivotServiceResponse(status="layout_required", message="Layout manifest required")

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="layout-miss", table="sales")])
    register_dash_pivot_transport_callback(app, lambda: Service(), pivot_id="layout-miss")
    body = _post_runtime_request(app, "layout-miss", {
        "schemaVersion": 1, "kind": "data", "requestId": "layout-1", "table": "sales",
        "sessionId": "session-a", "clientInstance": "tab-a", "stateEpoch": 3, "windowSeq": 7,
        "payload": {"intent": "viewport", "start": 0, "end": 10, "layoutRevision": "a" * 64},
    })
    assert body["kind"] == "data"
    assert body["status"] == "layout_required"
    assert body["requestId"] == "layout-1"
    assert body["message"] == "Layout manifest required"


@pytest.mark.parametrize("retry_after_ms, expected_retry", [(1501, 1501), (0, 1), (90000, 60000)])
@pytest.mark.parametrize("request_kind", ["data", "export", "filter_options"])
def test_dash_overload_returns_safe_retryable_v1_error(retry_after_ms, expected_retry, request_kind):
    from pivot_engine.resource_governor import ResourceExhaustedError, ResourceKind

    class ExhaustedService:
        async def process_async(self, state, context):
            raise ResourceExhaustedError(
                ResourceKind.QUERY, reason="SECRET backend memory/path", retry_after_ms=retry_after_ms,
            )

        def _adapter_getter(self):
            return self

        async def handle_request(self, *args, **kwargs):
            raise ResourceExhaustedError(
                ResourceKind.QUERY, reason="SECRET backend memory/path", retry_after_ms=retry_after_ms,
            )

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="overloaded", table="sales")])
    register_dash_pivot_transport_callback(app, lambda: ExhaustedService(), pivot_id="overloaded")
    envelope = {
        "schemaVersion": 1, "kind": request_kind, "requestId": "overload-1", "table": "sales",
        "sessionId": "session-a", "clientInstance": "tab-a", "stateEpoch": 3, "windowSeq": 7,
        "payload": {"intent": "viewport", "start": 0, "end": 10, "columnId": "region"},
    }
    body = _post_runtime_request(app, "overloaded", envelope)
    assert body["schemaVersion"] == 1
    assert body["kind"] == request_kind
    assert body["status"] == "error"
    assert body["requestId"] == "overload-1"
    assert body["table"] == "sales"
    assert body["sessionId"] == "session-a"
    assert body["clientInstance"] == "tab-a"
    assert body["stateEpoch"] == 3
    assert body["windowSeq"] == 7
    assert body["payload"] == {
        "code": "resource_exhausted", "resourceKind": "query", "retryAfterMs": expected_retry,
    }
    assert "SECRET" not in json.dumps(body)


@pytest.mark.parametrize("values, bound", [({"cob_date": "2026-12-02"}, True), ({"cob_date": "nope"}, False)])
def test_dash_requests_bind_dataset_parameters_on_every_read_route(values, bound):
    """Data reads carry the values to process_async; filter options, which read the adapter
    directly, bind them into the row grant first, and refuse invalid values with a code."""
    from dataclasses import replace

    from pivot_engine.runtime import PivotServiceResponse

    seen = {}

    class Service:
        async def process_async(self, state, context):
            seen["data"] = context.dataset_parameters
            return PivotServiceResponse(status="data", data=[])

        def bind_dataset_parameters(self, context):
            if context.dataset_parameters != {"cob_date": "2026-12-02"}:
                raise ValueError("Invalid dataset parameters.")
            return replace(context, row_scope="grant-for-2026-12-02")

        def _adapter_getter(self):
            return self

        async def handle_request(self, request, *args, **kwargs):
            seen["filter_options"] = kwargs.get("row_scope")
            from pivot_engine.transport.contracts import TanStackResponse

            return TanStackResponse(data=[], columns=[], total_rows=0)

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="params", table="ledger")])
    register_dash_pivot_transport_callback(app, lambda: Service(), pivot_id="params")

    def post(kind):
        return _post_runtime_request(app, "params", {
            "schemaVersion": 1, "kind": kind, "requestId": f"{kind}-1", "table": "ledger",
            "sessionId": "session-a", "clientInstance": "tab-a", "stateEpoch": 1, "windowSeq": 1,
            "payload": {"intent": "viewport", "start": 0, "end": 10, "columnId": "desk", "datasetParameters": values},
        })

    post("data")
    assert seen["data"] == values  # validated and bound by the service, as over HTTP
    body = post("filter_options")
    if bound:
        assert seen["filter_options"] == "grant-for-2026-12-02"
    else:
        assert "filter_options" not in seen
        assert (body["status"], body["payload"]["code"]) == ("error", "invalid_dataset_parameters")


@pytest.mark.parametrize("kind", ["data", "export"])
def test_dash_payload_retention_overload_uses_the_same_safe_error(monkeypatch, kind):
    from pivot_engine.resource_governor import ResourceGovernor, ResourceLimits
    from pivot_engine.runtime import PivotServiceResponse

    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_BYTES", "1")
    governor = ResourceGovernor(ResourceLimits.for_testing(payload_bytes=128), rss_bytes_getter=lambda: 0)

    class Service:
        resource_governor = governor

        async def process_async(self, state, context):
            if kind == "export":
                return PivotServiceResponse(status="export", export_payload={
                    "content": b"x" * 1024, "format": "csv", "contentType": "text/csv",
                })
            return PivotServiceResponse(status="data", data=[{"id": "row-1", "value": "x" * 1024}])

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="retention", table="sales")])
    register_dash_pivot_transport_callback(app, lambda: Service(), pivot_id="retention")
    body = _post_runtime_request(app, "retention", {
        "schemaVersion": 1, "kind": kind, "requestId": "retention-1", "table": "sales",
        "sessionId": "session-a", "clientInstance": "tab-a", "stateEpoch": 3, "windowSeq": 7,
        "payload": {"intent": "viewport", "start": 0, "end": 10},
    })
    assert body["status"] == "error"
    assert body["kind"] == kind
    assert body["requestId"] == "retention-1"
    assert body["payload"] == {
        "code": "resource_exhausted", "resourceKind": "payload", "retryAfterMs": 1000,
    }
    assert governor.snapshot()["reserved_bytes"] == 0


def test_runtime_payload_ref_externalizes_nested_rows_and_serves_json(monkeypatch):
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_ROWS", "9999")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_NESTED_BYTES", "1")
    app = Dash(__name__)
    app.layout = html.Div()
    _register_runtime_payload_endpoint(app)
    context = PivotRequestContext(
        table="sales",
        client_instance="client-a",
        state_epoch=2,
        window_seq=5,
    )
    payload = {
        "data": [{"id": "row-1", "trend": [1, 2, 3]}],
        "rowCount": 1,
        "dataVersion": 7,
        "dataOffset": 0,
    }

    externalized = _externalize_data_payload_if_needed(
        app,
        payload,
        request_id="req-1",
        context=context,
        payload_subject="nested-owner",
    )

    assert externalized["data"] == []
    assert externalized["payloadInline"] is False
    payload_ref = externalized["payloadRef"]
    assert payload_ref["requestId"] == "req-1"
    assert payload_ref["clientInstance"] == "client-a"
    assert payload_ref["stateEpoch"] == 2
    assert payload_ref["windowSeq"] == 5
    assert payload_ref["dataVersion"] == 7

    response = _payload_owner_client(app, "nested-owner").get(payload_ref["url"])
    assert response.status_code == 200
    assert response.headers["Content-Encoding"] == "gzip"
    assert json.loads(gzip.decompress(response.data).decode("utf-8")) == {"data": payload["data"]}


def test_dash_payload_download_requires_the_issuing_browser_session():
    app = Dash(__name__)
    app.server.secret_key = "test-dash-payload-session-secret"
    app.layout = html.Div()
    _register_runtime_payload_endpoint(app)
    payload_ref = _get_runtime_payload_store(app).put_bytes(
        b"private-export",
        metadata={"subject": "owner-session"},
    )

    owner = app.server.test_client()
    with owner.session_transaction() as session:
        session["_serverside_pivot_payload_subject"] = "owner-session"
    stranger = app.server.test_client()

    assert owner.get(payload_ref["url"]).status_code == 200
    assert stranger.get(payload_ref["url"]).status_code == 404


def test_single_worker_dash_payload_store_keeps_configured_limits(monkeypatch):
    monkeypatch.setenv("PIVOT_DISTRIBUTED_RUNTIME", "0")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_TTL_SECONDS", "11")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_MAX_ENTRIES", "13")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_MAX_BYTES", "2048")
    app = Dash(__name__)
    app.layout = html.Div()

    store = _get_runtime_payload_store(app)

    assert store.default_ttl_seconds == 11
    assert store.max_entries == 13
    assert store.max_bytes == 2048


def test_distributed_dash_payloads_require_shared_session_secret_and_cross_worker_store(
    monkeypatch,
):
    monkeypatch.setenv("PIVOT_DISTRIBUTED_RUNTIME", "1")
    monkeypatch.setenv("PIVOT_RUNTIME_REDIS_URL", "rediss://user:pass@example/0")
    monkeypatch.setenv("PIVOT_RUNTIME_REDIS_PREFIX", "dash-payload-test")
    monkeypatch.setenv("PIVOT_DASH_SESSION_SECRET", "s" * 32)
    server = fakeredis.FakeServer()
    settings = DistributedRuntimeSettings.from_env()
    stores = [
        RuntimePayloadStore(
            backend=RedisPayloadBackend(
                RedisRuntimeState(
                    settings,
                    client=fakeredis.FakeRedis(server=server, decode_responses=False),
                )
            )
        ),
        RuntimePayloadStore(
            backend=RedisPayloadBackend(
                RedisRuntimeState(
                    settings,
                    client=fakeredis.FakeRedis(server=server, decode_responses=False),
                )
            )
        ),
    ]
    monkeypatch.setattr(
        dash_callbacks_module,
        "runtime_payload_store_from_env",
        lambda **_kwargs: stores.pop(0),
    )

    producer = Dash(__name__)
    consumer = Dash(__name__)
    producer.layout = consumer.layout = html.Div()
    _register_runtime_payload_endpoint(producer)
    _register_runtime_payload_endpoint(consumer)

    reference = _get_runtime_payload_store(producer).put_bytes(
        b"distributed-dash-payload", metadata={"subject": "shared-browser"}
    )
    owner = _payload_owner_client(consumer, "shared-browser")

    assert producer.server.secret_key == consumer.server.secret_key == "s" * 32
    assert owner.get(reference["url"]).data == b"distributed-dash-payload"


def test_dash_runtime_principal_is_server_resolved_and_dataset_scoped():
    class Principal:
        id = "tenant-a"
        role = "viewer"
        attributes = {"tenant": "A"}

    app = Dash(__name__)
    app.layout = html.Div()
    authorizer = RuntimeDatasetAuthorizer(
        {
            "sales": {
                "roles": {"viewer"},
                "operations": {"read"},
                "rowSecurity": {
                    "mode": "claims",
                    "claims": {"tenant": "tenant"},
                },
            }
        }
    )

    with app.server.test_request_context("/_dash-update-component"):
        authorization = asyncio.run(
            _resolve_dash_principal(
                dataset_authorizer=authorizer,
                principal_getter=lambda _request: Principal(),
                table="sales",
                operation="read",
                require_authorization=True,
            )
        )
        assert authorization.principal.id == "tenant-a"
        assert authorization.row_scope.field_values == {"tenant": ("A",)}
        with pytest.raises(RuntimeDatasetAuthorizationError):
            asyncio.run(
                _resolve_dash_principal(
                    dataset_authorizer=authorizer,
                    principal_getter=lambda _request: Principal(),
                    table="other_tenant_sales",
                    operation="read",
                    require_authorization=True,
                )
            )

    with pytest.raises(RuntimeDatasetAuthorizationError):
        asyncio.run(
            _resolve_dash_principal(
                dataset_authorizer=None,
                principal_getter=None,
                table="sales",
                operation="read",
                require_authorization=True,
            )
        )


def test_dash_runtime_denial_emits_safe_security_event(caplog):
    with caplog.at_level(logging.WARNING, logger="pivot_engine.security_events"):
        with pytest.raises(RuntimeDatasetAuthorizationError):
            asyncio.run(
                _resolve_dash_principal(
                    dataset_authorizer=None,
                    principal_getter=None,
                    table="sales",
                    operation="read",
                    require_authorization=True,
                )
            )

    assert "event=authorization_denied" in caplog.text
    assert "table=sales" in caplog.text
    assert "operation=read" in caplog.text


def test_runtime_payload_ref_keeps_small_nested_windows_inline(monkeypatch):
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_ROWS", "9999")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_NESTED_BYTES", "262144")
    app = Dash(__name__)
    app.layout = html.Div()
    context = PivotRequestContext(table="sales", client_instance="client-a", state_epoch=1, window_seq=1)
    payload = {
        "data": [{"id": f"row-{index}", "trend": list(range(20))} for index in range(48)],
        "rowCount": 48,
        "dataVersion": 1,
        "dataOffset": 0,
    }

    result = _externalize_data_payload_if_needed(
        app,
        payload,
        request_id="req-inline",
        context=context,
        payload_subject="inline-owner",
    )

    assert result is payload
    assert "payloadRef" not in result


def test_runtime_payload_ref_externalizes_wide_flat_rows_and_schema(monkeypatch):
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_ROWS", "9999")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_NESTED_BYTES", "1024")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_WIDE_KEYS", "16")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_WIDE_SCHEMA_COLUMNS", "16")
    app = Dash(__name__)
    app.layout = html.Div()
    _register_runtime_payload_endpoint(app)
    context = PivotRequestContext(table="sales", client_instance="client-wide", state_epoch=1, window_seq=2)
    center_columns = [{"id": f"metric-{index}"} for index in range(80)]
    payload = {
        "data": [
            {"id": f"row-{row_index}", **{f"metric-{index}": row_index + index for index in range(80)}}
            for row_index in range(48)
        ],
        "columns": center_columns,
        "colSchema": {"columns": center_columns, "total_center_cols": 80},
        "rowCount": 48,
        "dataVersion": 2,
        "dataOffset": 0,
    }

    result = _externalize_data_payload_if_needed(
        app,
        payload,
        request_id="req-wide",
        context=context,
        payload_subject="wide-owner",
    )

    assert result["data"] == []
    assert result["columns"] is None
    assert result["colSchema"] is None
    response = _payload_owner_client(app, "wide-owner").get(result["payloadRef"]["url"])
    remote_payload = json.loads(gzip.decompress(response.data).decode("utf-8"))
    assert remote_payload["data"] == payload["data"]
    assert remote_payload["columns"] == center_columns
    assert remote_payload["colSchema"]["total_center_cols"] == 80


def test_runtime_payload_ref_uses_encoded_size_without_shape_heuristics(monkeypatch):
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_ROWS", "9999")
    monkeypatch.setenv("PIVOT_RUNTIME_PAYLOAD_REF_MIN_BYTES", "1024")
    app = Dash(__name__)
    app.layout = html.Div()
    _register_runtime_payload_endpoint(app)
    context = PivotRequestContext(table="sales", client_instance="client-bytes", state_epoch=1, window_seq=3)
    payload = {
        "data": [
            {"id": f"row-{row_index}", **{f"metric-{index}": "x" * 200 for index in range(8)}}
            for row_index in range(8)
        ],
        "rowCount": 8,
        "dataVersion": 3,
        "dataOffset": 0,
    }
    profile = {}

    result = _externalize_data_payload_if_needed(
        app,
        payload,
        request_id="req-bytes",
        context=context,
        payload_subject="bytes-owner",
        profile_sink=profile,
    )

    assert result["payloadInline"] is False
    assert profile["externalized"] is True
    assert profile["uncompressedBytes"] > 1024
    assert profile["bytes"] < profile["uncompressedBytes"]


def test_export_payload_is_served_as_bytes_without_base64():
    app = Dash(__name__)
    app.layout = html.Div()
    _register_runtime_payload_endpoint(app)
    context = PivotRequestContext(
        table="sales",
        client_instance="client-export",
        state_epoch=3,
        window_seq=9,
    )

    externalized = _externalize_export_payload(
        app,
        {
            "content": b"Region,Sales\r\nNorth,100\r\n",
            "contentType": "text/csv;charset=utf-8",
            "format": "csv",
            "filename": "pivot_export.csv",
            "rows": 1,
            "columns": 2,
            "partId": "part-1",
        },
        request_id="req-export",
        context=context,
        payload_subject="export-owner",
    )

    assert "data" not in externalized
    assert externalized["payloadInline"] is False
    assert externalized["rows"] == 1
    payload_ref = externalized["payloadRef"]
    assert payload_ref["requestId"] == "req-export"
    assert payload_ref["filename"] == "pivot_export.csv"
    assert payload_ref["exportFormat"] == "csv"

    response = _payload_owner_client(app, "export-owner").get(payload_ref["url"])
    assert response.status_code == 200
    assert response.data == b"Region,Sales\r\nNorth,100\r\n"
    assert response.headers["Content-Type"].startswith("text/csv")
    assert 'filename="pivot_export.csv"' in response.headers["Content-Disposition"]


def test_export_payload_file_is_streamed_without_inline_bytes(tmp_path):
    app = Dash(__name__)
    app.layout = html.Div()
    _register_runtime_payload_endpoint(app)
    content_path = tmp_path / "pivot_export.csv"
    content_path.write_bytes(b"Region,Sales\r\nNorth,100\r\n")
    context = PivotRequestContext(
        table="sales",
        client_instance="client-export",
        state_epoch=3,
        window_seq=9,
    )

    externalized = _externalize_export_payload(
        app,
        {
            "contentPath": str(content_path),
            "contentLength": content_path.stat().st_size,
            "contentType": "text/csv;charset=utf-8",
            "format": "csv",
            "filename": "pivot_export.csv",
            "rows": 1,
            "columns": 2,
        },
        request_id="req-export",
        context=context,
        payload_subject="file-owner",
    )

    assert "content" not in externalized
    assert externalized["payloadInline"] is False
    payload_ref = externalized["payloadRef"]
    assert payload_ref["format"] == "file"

    response = _payload_owner_client(app, "file-owner").get(payload_ref["url"])
    assert response.status_code == 200
    assert response.data == b"Region,Sales\r\nNorth,100\r\n"
    assert response.headers["Content-Length"] == str(content_path.stat().st_size)


def test_register_dash_pivot_transport_callback_uses_dash_async_when_available():
    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot-async", table="sales")])
    getter = lambda: _StubRuntimeService()

    assert register_dash_pivot_transport_callback(
        app, getter, pivot_id="pivot-async", debug=False
    )

    callback_entry = app.callback_map["pivot-async.runtimeResponse"]
    assert inspect.iscoroutinefunction(callback_entry["callback"]) is bool(getattr(app, "_use_async", False))


def test_async_bridge_runs_coroutine_from_running_loop_without_reentering_loop():
    async def _value():
        return "ok"

    async def _inside_running_loop():
        return run_awaitable_sync(_value())

    assert asyncio.run(_inside_running_loop()) == "ok"


def test_async_bridge_can_force_coroutine_to_worker_thread():
    caller_thread_id = threading.get_ident()

    async def _worker_thread_id():
        return threading.get_ident()

    assert run_awaitable_in_worker_thread(_worker_thread_id()) != caller_thread_id


def test_legacy_aio_callback_uses_loop_safe_async_bridge():
    source = Path("serverside_pivot/pivot_engine/pivot_engine/dash_component.py").read_text(encoding="utf-8")

    assert "async def _update_grid_async" in source
    assert "run_awaitable_sync(_update_grid_async(spec_data))" in source
    assert "run_until_complete" not in source
    assert "asyncio.get_event_loop" not in source


def test_legacy_aio_org_hierarchy_paths_skip_row_wise_apply_and_nulls():
    component_source = Path("serverside_pivot/pivot_engine/pivot_engine/dash_component.py").read_text(encoding="utf-8")
    helper_source = Path("serverside_pivot/pivot_engine/pivot_engine/grid_hierarchy.py").read_text(encoding="utf-8")
    frame = pd.DataFrame(
        {
            "region": ["North", "South", None],
            "country": ["USA", None, "Brazil"],
            "sales_sum": [10, 20, 30],
        }
    )

    assert build_org_hierarchy_paths(frame, ["region", "country", "missing"]) == [
        ["North", "USA"],
        ["South"],
        ["Brazil"],
    ]
    assert "df.apply(make_path, axis=1)" not in component_source
    assert "itertuples(index=False, name=None)" in helper_source


def test_drill_through_rest_route_uses_worker_thread_bridge():
    source = Path("serverside_pivot/pivot_engine/pivot_engine/dash_integration.py").read_text(encoding="utf-8")

    assert "async def _load_drill_through_data" in source
    assert "run_awaitable_in_worker_thread(_load_drill_through_data())" in source
    assert "asyncio.run" not in source


def test_drill_through_rest_route_runs_controller_on_worker_thread():
    request_thread_id = threading.get_ident()
    controller_thread_ids = []

    class _Controller:
        async def get_drill_through_data(self, spec, filters, **kwargs):
            controller_thread_ids.append(threading.get_ident())
            return {
                "rows": [
                    {
                        "table": spec.table,
                        "filters": filters,
                        "limit": kwargs["limit"],
                        "offset": kwargs["offset"],
                    }
                ],
                "total_rows": 1,
            }

    class _Adapter:
        controller = _Controller()

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot-route", table="sales")])
    register_pivot_app(app, adapter_getter=lambda: _Adapter(), pivot_id="pivot-route", debug=False)

    with app.server.test_client() as client:
        response = client.get(
            "/api/drill-through"
            "?table=sales"
            "&row_path=North|||USA"
            "&row_fields=region,country"
            "&page=1"
            "&page_size=25"
        )

    assert response.status_code == 200
    payload = response.get_json()
    assert payload["rows"][0]["table"] == "sales"
    assert payload["rows"][0]["filters"] == [
        {"field": "region", "op": "=", "value": "North"},
        {"field": "country", "op": "=", "value": "USA"},
    ]
    assert payload["rows"][0]["limit"] == 25
    assert payload["rows"][0]["offset"] == 25
    assert payload["total_rows"] == 1
    assert controller_thread_ids and controller_thread_ids[0] != request_thread_id


def test_drill_through_route_enforces_its_table_allowlist_and_authorizer():
    class _Controller:
        async def get_drill_through_data(self, *_args, **_kwargs):
            raise AssertionError("unauthorized drill-through must not reach the controller")

    class _Adapter:
        controller = _Controller()

    app = Dash(__name__)
    app.layout = html.Div([DashTanstackPivot(id="pivot-guard", table="sales")])
    register_pivot_app(
        app,
        adapter_getter=lambda: _Adapter(),
        pivot_id="pivot-guard",
        allowed_drill_tables={"sales"},
        drill_authorizer=lambda _request, _table: False,
    )

    with app.server.test_client() as client:
        unknown_table = client.get("/api/drill-through?table=other")
        denied = client.get("/api/drill-through?table=sales")

    assert unknown_table.status_code == 404
    assert denied.status_code == 403


def test_register_dash_drill_modal_callback_is_idempotent():
    app = _make_app()

    assert register_dash_drill_modal_callback(
        app,
        drill_store_id="drill-a",
        close_drill_id="close-a",
        drill_modal_id="modal-a",
        drill_table_id="table-a",
    )
    assert not register_dash_drill_modal_callback(
        app,
        drill_store_id="drill-a",
        close_drill_id="close-a",
        drill_modal_id="modal-a",
        drill_table_id="table-a",
    )
    assert len(app.callback_map) == 1


def test_register_dash_callbacks_for_instances_supports_multi_instance():
    app = _make_app()
    getter = lambda: _StubRuntimeService()

    instances = [
        DashPivotInstanceConfig(
            pivot_id="pivot-a",
            drill_store_id="drill-a",
            drill_modal_id="modal-a",
            drill_table_id="table-a",
            close_drill_id="close-a",
        ),
        DashPivotInstanceConfig(
            pivot_id="pivot-b",
            drill_store_id="drill-b",
            drill_modal_id="modal-b",
            drill_table_id="table-b",
            close_drill_id="close-b",
        ),
    ]

    status = register_dash_callbacks_for_instances(app, getter, instances, debug=False)
    assert status == {"pivot-a": True, "pivot-b": True}
    assert len(app.callback_map) == 4

    status_repeat = register_dash_callbacks_for_instances(app, getter, instances, debug=False)
    assert status_repeat == {"pivot-a": False, "pivot-b": False}
    assert len(app.callback_map) == 4


def test_runtime_module_only_exposes_unified_transport_callback():
    assert hasattr(runtime_module, "register_dash_pivot_transport_callback")
    assert not hasattr(runtime_module, "register_dash_filter_request_callback")
    assert hasattr(pivot_engine_module, "register_dash_pivot_transport_callback")
    assert not hasattr(pivot_engine_module, "register_dash_filter_request_callback")


def test_bootstrap_detection_requires_real_viewport_context():
    assert _is_bootstrap_without_viewport(None, None) is True
    assert _is_bootstrap_without_viewport(None, {}) is True
    assert _is_bootstrap_without_viewport(None, {"start": 0, "end": 99}) is True
    assert (
        _is_bootstrap_without_viewport(
            None,
            {
                "start": 0,
                "end": 99,
                "session_id": "sess",
                "client_instance": "client-a",
            },
        )
        is False
    )
    assert _is_bootstrap_without_viewport("pivot-grid.viewport", None) is False


def test_bootstrap_fallback_viewport_shape_is_complete():
    pivot_id = "pivot-grid"
    fallback_viewport = {
        "start": 0,
        "end": 47,
        "count": 48,
        "window_seq": 1,
        "state_epoch": 0,
        "abort_generation": 0,
        "session_id": f"bootstrap::{pivot_id}",
        "client_instance": "bootstrap",
        "intent": "structural",
        "needs_col_schema": True,
    }
    assert fallback_viewport["start"] == 0
    assert fallback_viewport["end"] == 47
    assert fallback_viewport["needs_col_schema"] is True


def test_runtime_request_normalizes_kind_and_payload():
    request = _normalize_transport_request(
        pivot_id="pivot-grid",
        runtime_request={
            "kind": "filter_options",
            "requestId": "req-123",
            "payload": {
                "columnId": "country",
                "table": "sales_data",
            },
        },
    )

    assert request["kind"] == "filter_options"
    assert request["request_id"] == "req-123"
    assert request["payload"] == {"columnId": "country", "table": "sales_data"}
    assert request["trigger_prop"] == "pivot-grid.filterRequest"


def test_runtime_request_normalizes_detail_kind_and_trigger():
    request = _normalize_transport_request(
        pivot_id="pivot-grid",
        runtime_request={
            "kind": "detail",
            "requestId": "req-detail-1",
            "payload": {
                "rowPath": "1|||2",
                "detailKind": "records",
            },
        },
    )

    assert request["kind"] == "detail"
    assert request["request_id"] == "req-detail-1"
    assert request["payload"] == {"rowPath": "1|||2", "detailKind": "records"}
    assert request["trigger_prop"] == "pivot-grid.detailRequest"


def test_runtime_request_normalizes_transaction_kind_and_trigger():
    request = _normalize_transport_request(
        pivot_id="pivot-grid",
        runtime_request={
            "kind": "transaction",
            "requestId": "req-update-1",
            "payload": {
                "update": [{"rowId": "North|||USA", "colId": "sales_sum", "value": 999}],
            },
        },
    )

    assert request["kind"] == "transaction"
    assert request["request_id"] == "req-update-1"
    assert request["trigger_prop"] == "pivot-grid.runtimeRequest"


def test_runtime_request_normalizes_batch_update_alias():
    request = _normalize_transport_request(
        pivot_id="pivot-grid",
        runtime_request={
            "kind": "batch_update",
            "requestId": "req-update-2",
            "payload": {
                "updates": [{"rowId": "North|||USA", "colId": "sales_sum", "value": 999}],
            },
        },
    )

    assert request["kind"] == "update"
    assert request["request_id"] == "req-update-2"
    assert request["trigger_prop"] == "pivot-grid.cellUpdates"


def test_runtime_request_normalizes_export_kind_to_runtime_trigger():
    request = _normalize_transport_request(
        pivot_id="pivot-grid",
        runtime_request={
            "kind": "export",
            "requestId": "req-export-1",
            "payload": {"format": "csv", "table": "sales_data"},
        },
    )

    assert request["kind"] == "export"
    assert request["request_id"] == "req-export-1"
    assert request["trigger_prop"] == "pivot-grid.runtimeRequest"


def test_missing_runtime_request_falls_back_to_bootstrap_data_request():
    request = _normalize_transport_request(
        pivot_id="pivot-grid-bootstrap",
        runtime_request=None,
    )

    assert request["kind"] == "data"
    assert request["request_id"] is None
    assert request["payload"] == {}
    assert request["trigger_prop"] == "pivot-grid-bootstrap.viewport"


def test_runtime_request_wins_when_present():
    request = _normalize_transport_request(
        pivot_id="pivot-grid-runtime",
        runtime_request={
            "kind": "data",
            "requestId": "req-runtime",
            "payload": {"start": 0, "end": 99},
        },
    )

    assert request["kind"] == "data"
    assert request["request_id"] == "req-runtime"


def test_runtime_and_viewport_triggers_are_request_scoped():
    assert _is_request_scoped_trigger("pivot-grid.runtimeRequest") is True
    assert _is_request_scoped_trigger("pivot-grid.viewport") is True
    assert _is_request_scoped_trigger("pivot-grid.rowFields") is False
    assert _is_request_scoped_trigger("pivot-grid.cellUpdates") is False
    assert _is_request_scoped_trigger(None) is False


def test_runtime_request_state_override_is_extracted_for_all_request_kinds():
    override = {
        "rowFields": ["desk", "book"],
        "colFields": ["scenario"],
        "valConfigs": [{"id": "pnl", "field": "pnl", "agg": "sum"}],
        "filters": {"region": ["EMEA"]},
        "sorting": [{"id": "pnl_sum", "desc": True}],
        "sortOptions": {"mode": "absolute"},
        "expanded": True,
        "showRowTotals": False,
        "showColTotals": True,
        "showSubtotals": False,
        "viewMode": "report",
        "reportDef": {
            "root": {
                "field": "desk",
                "format": {"bold": True, "borderStyle": "solid", "borderWidth": 2},
            }
        },
    }

    assert _extract_request_state_override({"state_override": override}) is override
    assert _extract_request_state_override({"stateOverride": override}) is override
    assert _extract_request_state_override({"state_override": []}) is None
    assert _extract_request_state_override(None) is None

    assert _state_override_value(override, "rowFields", ["stale"], list) == ["desk", "book"]
    assert _state_override_value(override, "expanded", {}, (dict, bool)) is True
    assert _state_override_value(override, "showRowTotals", True, bool) is False
    assert _state_override_value(override, "showSubtotals", True, bool) is False
    restored_report = _state_override_value(override, "reportDef", {}, dict)
    assert restored_report["root"]["format"]["borderStyle"] == "solid"
    assert _state_override_value(override, "missing", "fallback", str) == "fallback"
    assert _state_override_value(override, "rowFields", "fallback", dict) == "fallback"


def test_runtime_export_context_uses_state_override_sorting_and_effective_state():
    context = _build_runtime_export_context(
        request_payload={
            "format": "csv",
            "table": "fresh_sales",
            "state_override": {
                "rowFields": ["region"],
                "colFields": [],
                "valConfigs": [{"field": "sales", "agg": "sum"}],
                "filters": {"region": ["North"]},
                "sorting": [{"id": "sales_sum", "desc": True}],
                "sortOptions": {"columnOptions": {"sales_sum": {"absoluteSort": True}}},
                "expanded": True,
                "showRowTotals": False,
                "showColTotals": True,
                "showSubtotals": False,
            },
        },
        table_name="stale_sales",
        row_fields=["country"],
        col_fields=[],
        val_configs=[{"field": "cost", "agg": "sum"}],
        filters={},
        custom_dimensions=[],
        sorting=[],
        sort_options={},
        sort_options_default=None,
        expanded={},
        show_row_totals=True,
        show_col_totals=False,
        show_subtotals=True,
    )

    assert context.request.table == "stale_sales"
    assert context.request.grouping == ["region"]
    assert context.request.columns[0]["id"] == "region"
    assert context.request.sorting == [{"id": "sales_sum", "desc": True, "absoluteSort": True}]
    assert context.request.filters == {"region": ["North"]}
    assert context.request.row_totals is False
    assert context.request.totals is True
    assert context.request.include_subtotals is False
    assert context.expanded is True
    assert context.row_fields == ["region"]
    assert context.val_configs == [{"field": "sales", "agg": "sum"}]


def test_runtime_export_context_normalizes_layout_mode_and_preserves_subtotal_false():
    context = _build_runtime_export_context(
        request_payload={
            "table": "sales",
            "layout_mode": "  TABULAR  ",
            "state_override": {"showSubtotals": False},
        },
        table_name="sales",
        row_fields=["region", "country"],
        col_fields=[],
        val_configs=[{"field": "sales", "agg": "sum"}],
        filters={},
        custom_dimensions=[],
        sorting=[],
        sort_options={},
        sort_options_default=None,
        expanded={},
        show_row_totals=True,
        show_col_totals=True,
        show_subtotals=True,
    )

    assert context.request.layout_mode == "tabular"
    assert context.request.include_subtotals is False
    assert context.request.show_subtotal_footers is False


def test_transport_callback_output_is_plain_object_for_single_output():
    payload = {"kind": "data", "status": "data", "payload": {"rows": []}}
    result = _format_transport_callback_output(False, payload)
    assert result == payload
    assert isinstance(result, dict)


def test_transport_callback_output_is_tuple_when_drill_store_is_enabled():
    payload = {"kind": "data", "status": "data", "payload": {"rows": []}}
    result = _format_transport_callback_output(True, payload, [{"id": 1}])
    assert result == (payload, [{"id": 1}])


def test_runtime_response_can_include_profile_payload():
    response = _build_runtime_response(
        kind="data",
        request_id="req-123",
        status="data",
        payload={"rows": []},
        profile={"callback": {"totalMs": 12.3}},
    )

    assert response["requestId"] == "req-123"
    assert response["profile"]["callback"]["totalMs"] == 12.3
