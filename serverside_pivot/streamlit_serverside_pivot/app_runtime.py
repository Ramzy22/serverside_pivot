"""Serve the Pivot Runtime V1 API from the Streamlit server itself.

``st.App(..., routes=pivot_routes())`` mounts one route next to Streamlit's
own. Every request on it must carry a grant that ``st_serverside_pivot``
issued while running the user's script, and works only while that browser
session is connected and still shows the pivot. Host access control such as
``st.login`` therefore also guards the route.

Grants live here rather than in ``st.session_state``: they hold runtime
objects, which apps that enforce serializable session state cannot store.
"""

from __future__ import annotations

import logging
import secrets
import threading
import time
import weakref
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Iterator

from fastapi import FastAPI, Request
from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.routing import Mount
from starlette.websockets import WebSocketClose

from pivot_engine.runtime import (
    PivotRuntimeService,
    RuntimeDatasetAuthorizer,
    register_runtime_http_transport,
)

ROUTE_PREFIX = "/serverside-pivot"
# The header Streamlit's own uploads use. Hosting proxies may drop names they do
# not know: Community Cloud forwards this one but not Authorization, and a token
# in the URL would end up in access logs.
GRANT_HEADER = "X-Xsrftoken"
# The ``streamlit:`` scheme is resolved by the frontend against the address
# this Streamlit server is reached at, including any proxy or base path.
RUNTIME_ENDPOINT = f"streamlit:{ROUTE_PREFIX}/v1/runtime"

_SCOPE_KEY = "serverside_pivot.grant"
_ROLE = "viewer"
_SWEEP_SECONDS = 5.0
_logger = logging.getLogger(__name__)


class _GrantAuthorizer(RuntimeDatasetAuthorizer):
    """Allow a grant to read and export the one table it was issued for."""

    def __init__(self) -> None:
        super().__init__({
            "*": {
                "roles": {_ROLE},
                "operations": {"read", "export"},
                "rowSecurity": {"mode": "global"},
            }
        })

    def authorize(self, *, principal: Any, table: str, operation: str = "read") -> Any:
        if str(table or "").strip() != principal.table:
            self._deny(
                principal=principal, table=str(table), operation=operation,
                reason="table_not_granted",
            )
        # Subscription streams authorize again on every poll, so this ends
        # streams that were opened before the grant was revoked.
        if not _is_usable(principal):
            self._deny(
                principal=principal, table=str(table), operation=operation,
                reason="grant_revoked",
            )
        return super().authorize(principal=principal, table=table, operation=operation)


async def _current_grant(request: Request) -> "_Grant":
    return request.scope[_SCOPE_KEY]


class _AdapterHost:
    """The runtime API for one adapter, shared by every session using it."""

    def __init__(self, adapter: Any) -> None:
        self.adapter = adapter
        # FastAPI caches route functions for the whole process, so they must not keep the adapter.
        service = PivotRuntimeService(adapter_getter=weakref.ref(adapter))
        self.app = FastAPI(openapi_url=None)
        gateway = register_runtime_http_transport(
            self.app,
            lambda: service,
            current_user_dependency=_current_grant,
            dataset_authorizer=_GrantAuthorizer(),
            # Relative to the endpoint, so it survives a proxy path prefix.
            payload_url_prefix="runtime/payload",
        )
        # Starlette does not forward shutdown to mounted applications.
        weakref.finalize(self, _close, gateway)


def _close(gateway: Any) -> None:
    # Closing waits for running exports to stop. The last reference to a host
    # may be dropped by a script thread or on the server's event loop, and
    # neither may wait. New threads are not reliable once the process is exiting.
    if threading.main_thread().is_alive():
        threading.Thread(target=gateway.close, name="serverside-pivot-close").start()
    else:
        gateway.close()


@dataclass(eq=False)
class _Grant:
    """A bearer capability, and the principal its requests run as."""

    table: str
    session_id: str
    host: _AdapterHost = field(repr=False)
    id: str = field(default_factory=lambda: secrets.token_hex(16))
    token: str = field(default_factory=lambda: secrets.token_urlsafe(32), repr=False)
    role: str = _ROLE
    # Script threads currently rendering the view, which Streamlit may not list yet.
    rendering: int = field(default=0, repr=False)
    missing: bool = field(default=False, repr=False)
    # Streamlit creates a fresh presenter for each V2 widget registration.
    # A weak reference avoids keeping the session or its callbacks alive.
    presenter: weakref.ReferenceType[Any] | None = field(default=None, repr=False)

    @property
    def attributes(self) -> dict[str, Any]:
        # Each browser session gets its own workload account; without one, all
        # sessions would share the small ``system`` allowance.
        return {"accounting_tenant": f"streamlit-{self.session_id}"}


# ``_views`` owns the grants, one per (session id, component key), and
# ``_grants`` finds them by token. Both change together under ``_lock``. Hosts
# are owned by their grants and by the requests still running on them, so
# revoking a grant never interrupts a request it already authorized.
_views: "dict[tuple[str, str], _Grant]" = {}
_grants: "dict[str, _Grant]" = {}
_hosts: "weakref.WeakValueDictionary[int, _AdapterHost]" = weakref.WeakValueDictionary()
_lock = threading.RLock()
_sweeper: "threading.Thread | None" = None
_routes_created = False


def _is_connected(session_id: str) -> bool:
    # Streamlit keeps a disconnected session's state for a while so the browser
    # can reconnect. Its grants must not stay usable in the meantime.
    from streamlit.runtime import exists, get_instance

    return exists() and get_instance().is_active_session(session_id)


def _is_usable(grant: _Grant) -> bool:
    return _grants.get(grant.token) is grant and _is_connected(grant.session_id)


async def _dispatch(scope: Any, receive: Any, send: Any) -> None:
    if scope["type"] != "http":
        await WebSocketClose()(scope, receive, send)
        return
    grant = _grants.get(Headers(scope=scope).get(GRANT_HEADER, ""))
    if grant is None or not _is_usable(grant):
        response = JSONResponse({"detail": "Pivot session is not active."}, status_code=401)
        await response(scope, receive, send)
        return
    await grant.host.app({**scope, _SCOPE_KEY: grant}, receive, send)


def pivot_routes() -> list[Mount]:
    """Return the routes ``st_serverside_pivot`` needs, for ``st.App(routes=...)``."""
    global _routes_created
    import streamlit as st

    base_path = str(st.get_option("server.baseUrlPath") or "").strip("/")
    _routes_created = True
    return [Mount((f"/{base_path}" if base_path else "") + ROUTE_PREFIX, app=_dispatch)]


def _is_shown(session_id: str, key: str, grant: _Grant) -> bool:
    """Whether this pivot still owns its registration in the session.

    Streamlit drops a keyed component's state when a run ends without rendering
    it, and leaves it alone when only an unrelated fragment ran or when the run
    ended in an error or ``st.stop()``. Sessions waiting for a reconnect are
    kept; there is no public lookup for those.
    """
    from streamlit.runtime import exists, get_instance

    info = get_instance()._session_mgr.get_session_info(session_id) if exists() else None
    if info is None or grant.presenter is None:
        return False
    presenter = grant.presenter()
    if presenter is None:
        return False
    state = info.session.session_state
    # A different widget can reuse the key, even with the same widget ID.
    metadata = state._get_widget_metadata(state._get_widget_id(key))
    return metadata is not None and metadata.presenter is presenter and key in state


def _host_for(adapter: Any) -> _AdapterHost:
    # A live host keeps its adapter alive, so the id cannot be reused.
    host = _hosts.get(id(adapter))
    if host is None:
        host = _hosts[id(adapter)] = _AdapterHost(adapter)
    return host


def _revoke(view: "tuple[str, str]") -> None:
    grant = _views.pop(view, None)
    if grant is not None:
        del _grants[grant.token]


def _sweep() -> None:
    """Revoke the grants of views that are gone.

    A view has to be missing twice in a row: some Streamlit versions, such as
    1.57, also drop components that ``st.rerun()`` kept from rendering in time.
    """
    with _lock:
        pending = [(view, g, g.presenter) for view, g in _views.items() if not g.rendering]
    for view, grant, registration in pending:
        # Inspect Streamlit outside the registry lock. An unavailable session
        # gets the same grace period as a missing view, then fails closed.
        try:
            gone = not _is_shown(*view, grant)
        except Exception:
            _logger.warning("Pivot session lookup failed during grant cleanup", exc_info=True)
            gone = True
        with _lock:
            if (
                _views.get(view) is not grant
                or grant.rendering
                or grant.presenter is not registration
            ):
                continue
            if gone and grant.missing:
                _revoke(view)
            grant.missing = gone


def _sweep_until_empty() -> None:
    global _sweeper
    while True:
        time.sleep(_SWEEP_SECONDS)
        _sweep()
        with _lock:
            if not _views:
                _sweeper = None
                return


def _start_sweeper() -> None:
    # Nothing calls this package when a page without a pivot runs, so cleanup
    # cannot wait for the next render. The thread ends with the last grant.
    global _sweeper
    if _sweeper is None or not _sweeper.is_alive():
        _sweeper = threading.Thread(
            target=_sweep_until_empty, name="serverside-pivot-grants", daemon=True,
        )
        _sweeper.start()


@contextmanager
def view_grant(session_id: str, *, adapter: Any, table: str, key: str) -> "Iterator[_Grant]":
    """Provide the grant for one view while it renders, replacing it if its target changed."""
    if not _routes_created:
        raise RuntimeError(
            "st_serverside_pivot needs its routes mounted on the Streamlit server. "
            "Create an app.py containing:\n\n"
            "    import streamlit as st\n"
            "    from streamlit_serverside_pivot import pivot_routes\n\n"
            '    app = st.App("dashboard.py", routes=pivot_routes())\n\n'
            "and start it with `streamlit run app.py`, where dashboard.py is this script."
        )
    view = (session_id, key)
    with _lock:
        grant = _views.get(view)
        if grant is None or grant.table != table or grant.host.adapter is not adapter:
            replacement = _Grant(table=table, session_id=session_id, host=_host_for(adapter))
            _revoke(view)
            grant = _views[view] = _grants[replacement.token] = replacement
        grant.rendering += 1
        _start_sweeper()
    try:
        yield grant
    finally:
        with _lock:
            grant.rendering -= 1
