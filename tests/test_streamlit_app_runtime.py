"""The runtime API that ``st_serverside_pivot`` serves from the Streamlit server."""

import asyncio
import gc
import json
import pickle
import sys
import threading
import uuid
import weakref
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from starlette.applications import Starlette
from starlette.testclient import TestClient

_PACKAGE_ROOT = Path(__file__).resolve().parents[1] / "serverside_pivot"
if str(_PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(_PACKAGE_ROOT))

pytest.importorskip("streamlit", minversion="1.57")

from pivot_engine import create_tanstack_adapter  # noqa: E402
from pivot_engine.runtime import PivotRuntimeService  # noqa: E402
from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizationError  # noqa: E402
from streamlit_serverside_pivot import app_runtime  # noqa: E402

_real_is_shown = app_runtime._is_shown


@pytest.fixture(autouse=True)
def shown(monkeypatch):
    """The views Streamlit has on screen. Tests sweep explicitly."""
    views = {("session-a", "pivot"), ("session-b", "pivot")}
    monkeypatch.setattr(app_runtime, "_is_shown", lambda session, key, grant: (session, key) in views)
    monkeypatch.setattr(app_runtime, "_start_sweeper", lambda: None)
    yield views
    app_runtime._views.clear()
    app_runtime._grants.clear()


@pytest.fixture
def connected(monkeypatch):
    sessions = {"session-a", "session-b"}
    monkeypatch.setattr(app_runtime, "_is_connected", sessions.__contains__)
    return sessions


@pytest.fixture
def client(connected):
    return TestClient(Starlette(routes=app_runtime.pivot_routes()))


def _adapter(revenue=100):
    # Plain ":memory:" is one database shared by the whole process.
    adapter = create_tanstack_adapter(backend_uri=f":memory:{uuid.uuid4().hex}")
    adapter.load_data(pd.DataFrame({"region": ["North"], "revenue": [revenue]}), "sales")
    adapter.load_data(pd.DataFrame({"region": ["North"], "revenue": [1]}), "payroll")
    return adapter


def _grant(adapter, *, session_id="session-a", table="sales", key="pivot"):
    """Render a view once and return the grant it was given."""
    with app_runtime.view_grant(session_id, adapter=adapter, table=table, key=key) as grant:
        return grant


def _post(client, token, *, kind="data", table="sales", payload=None, headers=None):
    return client.post(
        f"{app_runtime.ROUTE_PREFIX}/v1/runtime",
        headers=headers or ({app_runtime.GRANT_HEADER: token} if token else {}),
        json={
            "schemaVersion": 1, "kind": kind, "requestId": "1", "table": table,
            "state": {
                "rowFields": ["region"], "colFields": [],
                "valConfigs": [{"field": "revenue", "agg": "sum"}],
            },
            "payload": payload or {"intent": "viewport", "start": 0, "end": 10},
        },
    )


def test_a_grant_reads_its_own_adapter(client):
    first, second = _grant(_adapter(100)), _grant(_adapter(250), session_id="session-b")

    for grant, expected in ((first, 100), (second, 250)):
        response = _post(client, grant.token)
        assert response.status_code == 200
        rows = response.json()["payload"]["data"]
        assert next(row for row in rows if row.get("region") == "North")["revenue_sum"] == expected


@pytest.mark.parametrize("token", [None, "", "not-a-grant"])
def test_requests_without_a_grant_are_rejected(client, token):
    assert _post(client, token).status_code == 401


def test_a_grant_is_limited_to_reading_its_table(client):
    grant = _grant(_adapter())

    assert _post(client, grant.token, table="payroll").status_code == 403
    edit = {"updates": [{"rowId": "North", "colId": "revenue", "value": 1}]}
    assert _post(client, grant.token, kind="update", payload=edit).status_code == 403


def test_a_grant_stops_working_while_its_session_is_disconnected(client, connected):
    grant = _grant(_adapter())

    connected.discard("session-a")
    assert _post(client, grant.token).status_code == 401
    connected.add("session-a")
    assert _post(client, grant.token).status_code == 200


def test_reruns_keep_a_grant_until_its_table_or_adapter_changes(client):
    adapter = _adapter()
    grant = _grant(adapter)

    assert _grant(adapter) is grant
    other_table = _grant(adapter, table="payroll")
    assert other_table is not grant
    other_adapter = _grant(_adapter(), table="payroll")
    assert other_adapter.host is not grant.host

    assert _post(client, grant.token).status_code == 401
    assert _post(client, other_table.token, table="payroll").status_code == 401
    assert _post(client, other_adapter.token, table="payroll").status_code == 200


def test_replacing_a_grant_rejects_its_token_while_an_earlier_request_still_runs(client, monkeypatch):
    adapter = _adapter()
    started, release = threading.Event(), threading.Event()
    process = PivotRuntimeService.process_async

    async def slow_process(self, *args):
        started.set()
        assert await asyncio.to_thread(release.wait, 30)
        return await process(self, *args)

    monkeypatch.setattr(PivotRuntimeService, "process_async", slow_process)
    token = _grant(adapter).token
    with ThreadPoolExecutor(1) as pool:
        running = pool.submit(_post, client, token)
        try:
            assert started.wait(30)
            _grant(adapter, table="payroll")
            assert _post(client, token).status_code == 401
        finally:
            release.set()
        assert running.result(30).status_code == 200
    assert _post(client, token).status_code == 401


def test_a_revoked_grant_fails_the_check_that_open_streams_repeat(connected):
    """The broker turns this denial into AUTH_REVOKED and ends the stream."""
    app_runtime.pivot_routes()
    adapter = _adapter()
    grant = _grant(adapter)
    authorizer = app_runtime._GrantAuthorizer()
    authorizer.authorize(principal=grant, table="sales")

    _grant(adapter, table="payroll")

    with pytest.raises(RuntimeDatasetAuthorizationError):
        authorizer.authorize(principal=grant, table="sales")


def test_sessions_share_an_adapter_host_but_not_grants_or_workload_accounts():
    app_runtime.pivot_routes()
    adapter = _adapter()
    first, second = _grant(adapter), _grant(adapter, session_id="session-b")

    assert first.host is second.host
    assert first.token != second.token
    assert first.attributes != second.attributes


def test_views_that_are_gone_lose_their_grant_and_adapter_host(client, shown):
    removed, kept = _grant(_adapter()), _grant(_adapter(), session_id="session-b")
    removed_token, adapter_id = removed.token, id(removed.host.adapter)
    del removed

    shown.discard(("session-a", "pivot"))
    app_runtime._sweep()
    app_runtime._sweep()
    gc.collect()

    assert _post(client, removed_token).status_code == 401
    assert adapter_id not in app_runtime._hosts
    assert _post(client, kept.token).status_code == 200
    assert list(app_runtime._views) == [("session-b", "pivot")]


def test_a_view_missing_only_briefly_keeps_its_grant(client, shown):
    grant = _grant(_adapter())

    for _ in range(2):
        shown.discard(("session-a", "pivot"))
        app_runtime._sweep()
        shown.add(("session-a", "pivot"))
        app_runtime._sweep()

    assert _post(client, grant.token).status_code == 200


def test_reusing_a_key_does_not_keep_a_pivot_grant(client, monkeypatch):
    import streamlit.runtime as runtime
    from streamlit.runtime.state.session_state import SessionState
    from streamlit.runtime.state.common import WidgetMetadata

    state = SessionState()
    info = SimpleNamespace(session=SimpleNamespace(session_state=state))
    manager = SimpleNamespace(get_session_info=lambda session: info)
    monkeypatch.setattr(runtime, "exists", lambda: True)
    monkeypatch.setattr(runtime, "get_instance", lambda: SimpleNamespace(_session_mgr=manager))
    monkeypatch.setattr(app_runtime, "_is_shown", _real_is_shown)

    def register(presenter):
        state.register_widget(WidgetMetadata(
            id="$$ID-abc-pivot", deserializer=lambda _: {}, serializer=str,
            value_type="json_value", presenter=presenter,
        ), "pivot")

    def original(value, state):
        return value

    grant = _grant(_adapter())
    register(original)
    grant.presenter = weakref.ref(original)
    app_runtime._sweep()
    app_runtime._sweep()
    assert _post(client, grant.token).status_code == 200
    register(lambda value, state: value)
    assert "pivot" in state
    app_runtime._sweep()
    app_runtime._sweep()
    assert _post(client, grant.token).status_code == 401


def test_lookup_errors_are_isolated_and_fail_closed(client, monkeypatch, caplog):
    broken = _grant(_adapter())
    removed = _grant(_adapter(), session_id="session-b")
    kept = _grant(_adapter(), key="another")

    def lookup(session, key, grant):
        if grant is broken:
            raise RuntimeError("session lookup failed")
        return grant is kept

    monkeypatch.setattr(app_runtime, "_is_shown", lookup)
    app_runtime._sweep()
    assert _post(client, broken.token).status_code == 200
    app_runtime._sweep()
    assert _post(client, broken.token).status_code == 401
    assert _post(client, removed.token).status_code == 401
    assert _post(client, kept.token).status_code == 200
    assert "session lookup failed" in caplog.text
    assert broken.token not in caplog.text


def test_sweep_does_not_revoke_a_replacement_during_lookup(client, monkeypatch):
    adapter = _adapter()
    first = _grant(adapter)
    first.missing = True
    started, resume = threading.Event(), threading.Event()

    def lookup(session, key, grant):
        started.set()
        resume.wait(10)
        return False

    monkeypatch.setattr(app_runtime, "_is_shown", lookup)
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(app_runtime._sweep)
        try:
            assert started.wait(5)
            current = _grant(adapter, table="payroll")
            assert not pending.done()
        finally:
            resume.set()
        pending.result(timeout=5)
    assert _post(client, first.token).status_code == 401
    assert _post(client, current.token, table="payroll").status_code == 200


def test_strict_session_state_accepts_keyed_and_unkeyed_pivots(monkeypatch):
    import streamlit_serverside_pivot as host
    from streamlit import config
    from streamlit.testing.v1 import AppTest

    # AppTest creates a new Streamlit runtime and component registry.
    monkeypatch.setattr(host, "_component", None)
    app = AppTest.from_string("""
import streamlit as st
from streamlit_serverside_pivot import pivot_workspace
assert st.get_option("runner.enforceSerializableSessionState")
pivot_workspace("sales", key="demo", view_state={"viewMode": "table"},
                on_view_state_change=lambda: None)
pivot_workspace("sales")
""")
    option = "runner.enforceSerializableSessionState"
    previous = config.get_option(option)
    try:
        config.set_option(option, True)
        app.run(timeout=15)
    finally:
        config.set_option(option, previous)
    assert not app.exception
    assert app.session_state["demo"] == {"view_state": {"viewMode": "table"}}
    assert pickle.dumps(app.session_state["demo"])


@pytest.fixture
def mounted_app(monkeypatch):
    """An app showing one pivot, whose mount a test can interrupt."""
    import streamlit_serverside_pivot as host
    from streamlit.testing.v1 import AppTest

    app_runtime.pivot_routes()
    monkeypatch.setattr(host, "_component", None)
    adapter = _adapter()
    monkeypatch.setattr(host, "test_adapter", adapter, raising=False)
    monkeypatch.setattr(host, "test_state", None, raising=False)
    app = AppTest.from_string("""
import streamlit_serverside_pivot as host
from streamlit.runtime.scriptrunner import get_script_run_ctx
host._component = None  # some versions give each AppTest run a new registry
host.test_state = get_script_run_ctx().session_state._state
host.st_serverside_pivot(host.test_adapter, "sales", key="demo")
""").run(timeout=15)
    assert not app.exception
    (grant,) = app_runtime._views.values()

    def registered():
        state = host.test_state
        return state._get_widget_metadata(state._get_widget_id("demo")).presenter

    assert grant.presenter() is registered()
    return SimpleNamespace(app=app, host=host, grant=grant, registered=registered)


def test_a_rerun_that_interrupts_a_registered_pivot_keeps_its_grant_current(mounted_app, monkeypatch):
    """Streamlit raises reruns while sending the component, after registering it."""
    mount = mounted_app.host.pivot_workspace
    earlier = mounted_app.registered()

    def interrupted(*args, **options):
        mount(*args, **options)
        raise RuntimeError("interrupted")

    monkeypatch.setattr(mounted_app.host, "pivot_workspace", interrupted)
    mounted_app.app.run(timeout=15)

    assert mounted_app.registered() is not earlier
    assert mounted_app.grant.presenter() is mounted_app.registered()


def test_a_pivot_that_never_registers_does_not_adopt_the_widget_holding_its_key(mounted_app, monkeypatch):
    earlier = mounted_app.registered()

    def failing(*args, **options):
        raise RuntimeError("failed before registration")

    # As after another component took the key: the registration is not the grant's.
    mounted_app.grant.presenter = None
    monkeypatch.setattr(mounted_app.host, "pivot_workspace", failing)
    mounted_app.app.run(timeout=15)

    assert mounted_app.registered() is earlier
    assert mounted_app.grant.presenter is None


def test_a_pivot_loads_through_community_cloud(mounted_app, client, connected, monkeypatch):
    """Its proxy drops the request headers it does not know, even Authorization."""
    forwarded = {"accept", "content-type", "if-none-match", "x-xsrftoken"}
    sent = {}
    mount = mounted_app.host._mount_workspace

    def record(options):
        sent.update(options["data"]["transportHeaders"])
        return mount(options)

    monkeypatch.setattr(mounted_app.host, "_mount_workspace", record)
    assert not mounted_app.app.run(timeout=15).exception
    connected.add(mounted_app.grant.session_id)

    received = {name: value for name, value in sent.items() if name.lower() in forwarded}

    assert _post(client, None, headers=received).status_code == 200


def _first_stream_frame(client, url, *, headers, body):
    """Status, content type and first ``data:`` frame of an endless SSE response, then disconnect.

    It drives the ASGI application itself. Starlette's TestClient before 1.0 collects the whole response before
    it returns, so it would wait for ever on a stream that ends only when the client leaves.
    """
    async def read():
        sent, start, text = asyncio.Queue(), {}, ""
        finished = asyncio.Event()
        await sent.put({"type": "http.request", "body": json.dumps(body).encode(), "more_body": False})

        async def send(message):
            nonlocal text
            if message["type"] == "http.response.start":
                start.update(message)
            elif not finished.is_set():
                text += message.get("body", b"").decode()
                if any(line.startswith("data: ") for line in text.split("\n")[:-1]) or not message.get("more_body"):
                    finished.set()

        scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}, "http_version": "1.1",
            "method": "POST", "scheme": "http", "path": url, "raw_path": url.encode(), "root_path": "",
            "query_string": b"", "client": ("testclient", 1), "server": ("testserver", 80),
            "headers": [(name.lower().encode(), value.encode()) for name, value in
                        {"host": "testserver", "content-type": "application/json", **headers}.items()],
        }
        task = asyncio.create_task(client.app(scope, sent.get, send))
        try:
            waiting = asyncio.create_task(finished.wait())
            await asyncio.wait({task, waiting}, timeout=30, return_when=asyncio.FIRST_COMPLETED)
            waiting.cancel()
            assert finished.is_set(), f"no frame arrived: {start} {text!r}"
            await sent.put({"type": "http.disconnect"})
            await asyncio.wait_for(task, 30)  # the stream must end when its client leaves
        finally:
            task.cancel()
        response_headers = {name.decode(): value.decode() for name, value in start["headers"]}
        frame = next((line for line in text.split("\n") if line.startswith("data: ")), None)
        return start["status"], response_headers["content-type"], frame

    return asyncio.run(read())


def test_live_updates_reach_a_pivot_through_its_route(client):
    """The front end asks for live updates at the pivot's route, with its grant."""
    adapter = _adapter()
    token = _grant(adapter).token
    endpoint = f"{app_runtime.ROUTE_PREFIX}/v1/runtime"
    subscribe = {
        "table": "sales", "action": "subscribe",
        "state": {"rowFields": ["region"], "valConfigs": [{"field": "revenue", "agg": "sum"}]},
        "payload": {"start": 0, "end": 10},
    }

    assert client.post(f"{endpoint}/subscription", json=subscribe).status_code == 401
    assert client.post(f"{endpoint}/stream", json=subscribe).status_code == 401

    granted = {app_runtime.GRANT_HEADER: token}
    snapshot = client.post(f"{endpoint}/subscription", headers=granted, json=subscribe)
    assert snapshot.status_code == 200
    assert snapshot.json()["type"] == "SNAPSHOT"
    adapter.push_stream_changes("sales", [{"region": "North", "revenue": 300}], mode="update", key_fields=["region"])
    poll = {"subscriptionId": snapshot.json()["subscriptionId"], "ackSeq": snapshot.json()["seq"]}
    patch = client.post(f"{endpoint}/subscription", headers=granted, json={"table": "sales", "action": "poll", "payload": poll})
    assert patch.status_code == 200
    assert patch.json()["type"] == "PATCH"

    status, content_type, frame = _first_stream_frame(client, f"{endpoint}/stream", headers=granted, body=subscribe)
    assert status == 200
    assert content_type.startswith("text/event-stream")
    assert json.loads(frame[len("data: "):])["type"] == "SNAPSHOT"


def _subscribe_and_leave(client, token, baseline_id):
    """Subscribe, then unsubscribe as the browser does when its page closes."""
    snapshot = _subscribe(client, token, baseline_id)
    assert snapshot.status_code == 200, snapshot.text
    client.post(
        f"{app_runtime.ROUTE_PREFIX}/v1/runtime/subscription", headers={app_runtime.GRANT_HEADER: token},
        json={"table": "sales", "action": "unsubscribe",
              "payload": {"subscriptionId": snapshot.json()["subscriptionId"]}},
    ).raise_for_status()


def _subscribe(client, token, baseline_id):
    return client.post(
        f"{app_runtime.ROUTE_PREFIX}/v1/runtime/subscription", headers={app_runtime.GRANT_HEADER: token},
        json={
            "table": "sales", "action": "subscribe",
            "state": {"rowFields": ["region"], "valConfigs": [{"field": "revenue", "agg": "sum"}]},
            "payload": {"start": 0, "end": 10, "baselineId": baseline_id},
        },
    )


@pytest.mark.parametrize("captured", ["before the first visitor", "while a visitor is there"])
def test_a_baseline_outlives_the_visitors_of_its_pivot(client, shown, monkeypatch, captured):
    """The app captures it once and shows it to everyone, so the last visitor to leave must not end it."""
    monkeypatch.setattr(app_runtime, "_close", lambda gateway: gateway.close())  # Close at once, not in a thread.
    adapter = _adapter()
    if captured == "before the first visitor":
        baseline = adapter.capture_baseline("sales", ttl_seconds=3600).snapshot_id
        token = _grant(adapter).token
    else:
        token = _grant(adapter).token
        _subscribe_and_leave(client, token, None)
        baseline = adapter.capture_baseline("sales", ttl_seconds=3600).snapshot_id
    _subscribe_and_leave(client, token, baseline)

    shown.discard(("session-a", "pivot"))
    app_runtime._sweep()
    app_runtime._sweep()
    gc.collect()
    assert id(adapter) not in app_runtime._hosts

    shown.add(("session-a", "pivot"))
    token = _grant(adapter).token
    snapshot = _subscribe(client, token, baseline)
    assert snapshot.status_code == 200, snapshot.text
    # The next visitor also gets live updates again.
    adapter.push_stream_changes("sales", [{"region": "North", "revenue": 300}], mode="update", key_fields=["region"])
    patch = client.post(
        f"{app_runtime.ROUTE_PREFIX}/v1/runtime/subscription", headers={app_runtime.GRANT_HEADER: token},
        json={"table": "sales", "action": "poll", "payload": {
            "subscriptionId": snapshot.json()["subscriptionId"], "ackSeq": snapshot.json()["seq"]}},
    )
    assert "300" in patch.text


@pytest.mark.parametrize("visited", [False, True])
def test_an_adapter_that_goes_away_closes_its_baselines(client, shown, monkeypatch, visited):
    monkeypatch.setattr(app_runtime, "_close", lambda gateway: gateway.close())
    adapter = _adapter()
    if visited:
        _subscribe_and_leave(client, _grant(adapter).token, None)
        shown.discard(("session-a", "pivot"))
    adapter.capture_baseline("sales", ttl_seconds=3600)
    snapshots = adapter.get_streaming_stack()["snapshot_provider"]
    assert snapshots.list_snapshots("sales")
    del adapter
    app_runtime._sweep()
    app_runtime._sweep()
    gc.collect()  # The host, which kept the adapter,
    gc.collect()  # then the adapter.
    assert not snapshots.list_snapshots("sales")


def test_a_stream_with_an_expired_baseline_says_so(client):
    token = _grant(_adapter()).token
    response = client.post(
        f"{app_runtime.ROUTE_PREFIX}/v1/runtime/stream", headers={app_runtime.GRANT_HEADER: token},
        json={
            "table": "sales", "payload": {"start": 0, "end": 10, "baselineId": "snap_gone"},
            "state": {"rowFields": ["region"], "valConfigs": [{"field": "revenue", "agg": "sum"}]},
        },
    )
    assert response.status_code == 410
    assert response.json()["code"] == "snapshot_expired"


def test_a_view_keeps_its_grant_while_it_renders_for_the_first_time(client, shown):
    shown.clear()
    with app_runtime.view_grant("session-a", adapter=_adapter(), table="sales", key="pivot") as grant:
        app_runtime._sweep()
        app_runtime._sweep()
        assert _post(client, grant.token).status_code == 200


def test_closing_a_host_does_not_wait_for_its_exports():
    release, closed = threading.Event(), threading.Event()

    class Gateway:
        def close(self):
            release.wait(30)
            closed.set()

    app_runtime._close(Gateway())
    assert not closed.is_set()
    release.set()
    assert closed.wait(30)


def test_large_payloads_are_referenced_relative_to_the_endpoint(client, monkeypatch):
    """An absolute path would lose the prefix a hosting proxy adds."""
    monkeypatch.setenv("PIVOT_RUNTIME_HTTP_INLINE_BYTES", "1")
    grant = _grant(_adapter())

    url = _post(client, grant.token).json()["payload"]["payloadRef"]["url"]

    assert url.startswith("runtime/payload/")
    payload_url = f"{app_runtime.ROUTE_PREFIX}/v1/{url}"
    assert client.get(payload_url).status_code == 401
    other = _grant(grant.host.adapter, session_id="session-b")
    assert client.get(payload_url, headers={app_runtime.GRANT_HEADER: other.token}).status_code == 404
    assert client.get(payload_url, headers={app_runtime.GRANT_HEADER: grant.token}).status_code == 200


def test_routes_follow_the_configured_base_path(monkeypatch):
    import streamlit as st

    monkeypatch.setattr(st, "get_option", {"server.baseUrlPath": "/team/app/"}.get)

    assert app_runtime.pivot_routes()[0].path == "/team/app/serverside-pivot"


def test_rendering_without_mounted_routes_explains_how_to_start_the_app(monkeypatch):
    monkeypatch.setattr(app_runtime, "_routes_created", False)

    with pytest.raises(RuntimeError, match=r"st\.App\(.*routes=pivot_routes\(\)\)"):
        _grant(_adapter())
