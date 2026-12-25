"""Streamlit V2 host for the host-neutral Pivot Runtime Protocol V1.

The Streamlit component only mounts the shared React workspace.  All viewport
and command traffic goes directly from the browser to the runtime API; it is
not serialized through Streamlit's rerun channel.  The optional ``view_state``
output is deliberately reserved for durable, user-meaningful state changes.

``st_serverside_pivot`` serves that API from the Streamlit server itself, via
``st.App(..., routes=pivot_routes())``. ``pivot_workspace`` connects to a
runtime API hosted elsewhere.
"""

from __future__ import annotations

import json
import weakref
from dataclasses import replace
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, Sequence


_COMPONENT_NAME = "serverside-pivot.pivot_workspace"
_component: Any = None


def _component_script(build_dir: Optional[Path] = None) -> str:
    """Return the Vite entry declared by the package-local build manifest.

    A hashed entry filename is necessary for browser cache correctness, but
    filesystem timestamps cannot identify it reliably: an in-place Python
    upgrade may give every old and new asset the same timestamp. Vite's
    manifest records the exact entry instead. The fallback only supports
    distributions built before the manifest was introduced.
    """
    build_dir = build_dir or Path(__file__).parent / "frontend" / "build"
    manifest_path = build_dir / "pivot-workspace-manifest.json"
    if manifest_path.is_file():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise RuntimeError(
                "The Streamlit workspace build manifest is invalid. "
                "Install a built serverside-pivot distribution."
            ) from error
        entry = manifest.get("src/index.tsx") if isinstance(manifest, dict) else None
        entry_file = entry.get("file") if isinstance(entry, dict) else None
        candidate = build_dir / entry_file if isinstance(entry_file, str) else None
        if candidate is not None and candidate.is_file():
            return candidate.relative_to(build_dir).as_posix()
        raise RuntimeError(
            "The Streamlit workspace entry declared by its build manifest is missing. "
            "Install a built serverside-pivot distribution."
        )

    candidates = list(build_dir.glob("pivot-workspace-*.js"))
    if not candidates:
        raise RuntimeError(
            "The Streamlit workspace assets are missing. "
            "Install a built serverside-pivot distribution."
        )
    return max(candidates, key=lambda path: path.stat().st_mtime_ns).name


def _get_component() -> Any:
    """Register lazily so importing this package does not require Streamlit."""
    global _component
    if _component is None:
        try:
            import streamlit as st
        except ImportError as error:  # pragma: no cover - exercised by users
            raise ImportError(
                "Streamlit support is optional. Install serverside-pivot[streamlit]."
            ) from error
        component_api = getattr(getattr(st, "components", None), "v2", None)
        if component_api is None or not hasattr(component_api, "component"):
            raise RuntimeError(
                "The Streamlit host requires Streamlit >=1.57. "
                "Install serverside-pivot[streamlit]."
            )
        try:
            from streamlit.components.v2.get_bidi_component_manager import (
                get_bidi_component_manager,
            )
            from streamlit.components.v2.manifest_scanner import (
                ComponentConfig,
                ComponentManifest,
            )

            manager = get_bidi_component_manager()
            package_root = Path(__file__).resolve().parent
            expected_asset_root = (package_root / "frontend" / "build").resolve()
            current_asset_root = manager.get_component_asset_root(_COMPONENT_NAME)
            if (
                current_asset_root is None
                or current_asset_root.resolve() != expected_asset_root
            ):
                manager.register_from_manifest(
                    ComponentManifest(
                        name="serverside-pivot",
                        version="0.4.10",
                        components=[
                            ComponentConfig(
                                name="pivot_workspace",
                                asset_dir="frontend/build",
                            )
                        ],
                    ),
                    package_root,
                )
        except Exception:  # pragma: no cover - mocked streamlit in unit tests
            pass
        _component = component_api.component(
            _COMPONENT_NAME,
            js=_component_script(),
            # V2 requires a non-empty HTML asset declaration even though the
            # React renderer owns the contents of the host element.
            html=" ",
            isolate_styles=True,
        )
    return _component


def _serializable_presenter(present: Callable[..., Any]) -> Callable[..., Any]:
    """Keep Streamlit's presentation logic but expose a pickleable snapshot.

    Streamlit 1.57 checks the presented value instead of the stored JSON.
    Its V2 presenter creates a local dict subclass that pickle cannot import.
    Only adapt this widget, and only when serializability is enforced.
    """
    def snapshot(value: Any, state: Any) -> Any:
        result = present(value, state)
        return dict(result) if isinstance(result, dict) else result

    return snapshot


def _mount_workspace(options: dict[str, Any]) -> Any:
    component = _get_component()
    import streamlit as st

    if not st.get_option("runner.enforceSerializableSessionState"):
        return component(**options)

    from streamlit.runtime.scriptrunner import get_script_run_ctx

    ctx = get_script_run_ctx()
    if ctx is None:
        return component(**options)
    state = ctx.session_state._state
    key = options["key"]
    if key is not None:
        result = component(**options)
        widget_ids = (state._get_widget_id(str(key)),)
    else:
        # Unkeyed standalone mounts have no key-to-ID mapping. Newer
        # Streamlit versions keep the run's IDs in a thread-safe set.
        ids = getattr(ctx, "shared", ctx).widget_ids_this_run
        snapshot = ids.snapshot if hasattr(ids, "snapshot") else ids.copy
        before = snapshot()
        result = component(**options)
        widget_ids = snapshot() - before
    for widget_id in widget_ids:
        metadata = state._get_widget_metadata(widget_id)
        if metadata is not None and metadata.presenter is not None:
            state._set_widget_metadata(replace(
                metadata, presenter=_serializable_presenter(metadata.presenter),
            ))
    return result


def pivot_workspace(
    table: str,
    *,
    runtime_endpoint: str = "/v1/runtime",
    key: Optional[str] = None,
    server_side: bool = True,
    row_fields: Optional[Sequence[str]] = None,
    col_fields: Optional[Sequence[str]] = None,
    val_configs: Optional[Sequence[Mapping[str, Any]]] = None,
    view_state: Optional[Mapping[str, Any]] = None,
    transport_headers: Optional[Mapping[str, str]] = None,
    on_view_state_change: Optional[Callable[[], None]] = None,
    **configuration: Any,
) -> Any:
    """Render the pivot in a Streamlit application.

    ``runtime_endpoint`` must route to
    :func:`pivot_engine.register_runtime_http_transport` (normally the
    ``/v1/runtime`` endpoint registered by :class:`CompletePivotAPI`).  It is
    intentionally a browser endpoint, not a Streamlit callback.

    ``transport_headers`` are sent by browser requests. Prefer same-origin
    cookie authentication and never put a secret intended only for the Python
    process in this argument.

    With ``runner.enforceSerializableSessionState`` enabled, the component's
    entry in session state is a plain dictionary snapshot. Use
    ``on_view_state_change`` to receive updates from the workspace.
    """
    normalized_table = str(table or "").strip()
    if not normalized_table:
        raise ValueError("pivot_workspace requires a non-empty table name.")

    # ``configuration`` deliberately accepts the shared React workspace
    # shape as well as this Python wrapper's snake_case arguments.  This is
    # important for host-neutral presets: a caller may pass one
    # ``PivotWorkspaceProps`` mapping to Dash, React, and Streamlit without
    # having its layout silently reset here.  Explicit snake_case arguments
    # continue to take precedence, including an intentional empty list.
    shared_row_fields = configuration.pop("rowFields", None)
    shared_col_fields = configuration.pop("colFields", None)
    shared_val_configs = configuration.pop("valConfigs", None)
    resolved_row_fields = row_fields if row_fields is not None else shared_row_fields
    resolved_col_fields = col_fields if col_fields is not None else shared_col_fields
    resolved_val_configs = val_configs if val_configs is not None else shared_val_configs

    component_data = {
        "runtimeEndpoint": str(runtime_endpoint or "/v1/runtime"),
        "transportHeaders": dict(transport_headers or {}),
        # ``setStateValue`` requests a Streamlit script rerun. Only enable
        # that output channel for callers which explicitly asked for it;
        # viewport and resize work must remain entirely in the browser.
        "viewStateEnabled": on_view_state_change is not None,
        "configuration": {
            **dict(configuration),
            "table": normalized_table,
            "serverSide": bool(server_side),
            "rowFields": list(resolved_row_fields or ()),
            "colFields": list(resolved_col_fields or ()),
            "valConfigs": [dict(item) for item in (resolved_val_configs or ())],
            **dict(view_state or {}),
        },
    }
    mount_options: dict[str, Any] = {
        "key": key,
        "data": component_data,
    }
    # Streamlit V2 permits default state only for state keys which have a
    # matching change callback.  The workspace configuration itself already
    # carries the initial view state, so omit the callback state entirely when
    # an app chooses the one-way embedding API.
    if on_view_state_change is not None:
        mount_options["default"] = {"view_state": dict(view_state or {})}
        mount_options["on_view_state_change"] = on_view_state_change
    return _mount_workspace(mount_options)


def pivot_routes() -> list[Any]:
    """Return the routes to pass to ``st.App`` so ``st_serverside_pivot`` works.

    ::

        app = st.App("dashboard.py", routes=pivot_routes())
    """
    from .app_runtime import pivot_routes as create_routes

    return create_routes()


def _registered_presenter(context: Any, key: str) -> Any:
    state = context.session_state._state
    metadata = state._get_widget_metadata(state._get_widget_id(key))
    return None if metadata is None else metadata.presenter


def st_serverside_pivot(
    adapter: Any,
    table: str,
    *,
    key: str,
    row_fields: Optional[Sequence[str]] = None,
    col_fields: Optional[Sequence[str]] = None,
    val_configs: Optional[Sequence[Mapping[str, Any]]] = None,
    view_state: Optional[Mapping[str, Any]] = None,
    on_view_state_change: Optional[Callable[[], None]] = None,
    **configuration: Any,
) -> Any:
    """Render a pivot over ``table`` in ``adapter``, with no separate server.

    The app must be started through an ``st.App`` that mounts
    :func:`pivot_routes`. ``adapter`` comes from
    ``pivot_engine.create_tanstack_adapter``; create it in an
    ``st.cache_resource`` function so reruns reuse it. ``key`` must be unique
    within the session.

    Access allows reads and exports of ``table`` only. It stops when the browser
    session disconnects or within two cleanup checks (about 5–10 seconds) of a
    completed run that omits the pivot. A run that ends in an error or ``st.stop()``
    does not count, so call ``st.session_state.clear()`` when logging a user out.

    Every session that renders the pivot can read the whole table; give users
    different tables or databases to restrict rows. All
    adapters created with ``":memory:"`` share one database, so separate them
    by name, as in ``":memory:team_a"``.
    """
    table = str(table or "").strip()
    if not table:
        raise ValueError("st_serverside_pivot requires a non-empty table name.")
    if not isinstance(key, str) or not key.strip():
        raise ValueError("st_serverside_pivot requires a non-empty string key.")

    from streamlit.runtime.scriptrunner import get_script_run_ctx

    from .app_runtime import GRANT_HEADER, RUNTIME_ENDPOINT, view_grant

    context = get_script_run_ctx()
    if context is None:
        raise RuntimeError("st_serverside_pivot must be called from a running Streamlit app.")
    with view_grant(context.session_id, adapter=adapter, table=table, key=key) as grant:
        before = _registered_presenter(context, key)
        try:
            return pivot_workspace(
                table,
                runtime_endpoint=RUNTIME_ENDPOINT,
                transport_headers={GRANT_HEADER: grant.token},
                key=key,
                row_fields=row_fields,
                col_fields=col_fields,
                val_configs=val_configs,
                view_state=view_state,
                on_view_state_change=on_view_state_change,
                **configuration,
            )
        finally:
            # Streamlit can raise a pending rerun after registering the
            # component, and the pivot then stays on screen. A registration
            # that this call did not make may belong to another widget.
            presenter = _registered_presenter(context, key)
            if presenter is not None and presenter is not before:
                grant.presenter = weakref.ref(presenter)


__all__ = ["pivot_routes", "pivot_workspace", "st_serverside_pivot"]
