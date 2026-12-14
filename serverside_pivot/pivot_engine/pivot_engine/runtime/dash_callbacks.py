"""Reusable Dash transport callbacks for pivot runtime service."""

from __future__ import annotations

import asyncio
import logging
import atexit
import inspect
import json
import os
import secrets
import traceback
import time
import threading
import weakref
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional, Set

try:
    import dash
    from dash import Input, Output, State, no_update
except ImportError:
    dash = None
    Input = Output = State = no_update = None


def _require_dash() -> None:
    if dash is None or Input is None or Output is None or State is None:
        raise ImportError(
            "Dash support is optional. Install serverside-pivot[dash]."
        )

from .models import PivotRequestContext, PivotViewState
from .async_bridge import run_awaitable_sync
from .contracts import (
    RuntimeContractError,
    build_resource_exhausted_response,
    build_runtime_response,
    normalize_runtime_request,
)
from .dataset_authorization import (
    RuntimeDatasetAuthorizationError,
    RuntimeDatasetAuthorizer,
)
from .distributed import (
    DistributedRuntimeConfigurationError,
    DistributedRuntimeSettings,
)
from .payload_store import RuntimePayloadStore, runtime_payload_store_from_env
from .service import PivotRuntimeService
from ..resource_governor import (
    ResourceExhaustedError, ResourceKind, SYSTEM_ACCOUNT, WorkloadAccount,
    account_for_principal, current_workload_account, get_worker_resource_governor,
)
from ..production_security import resolve_runtime_environment
from ..security_events import log_authorization_denied


_PAYLOAD_SESSION_SUBJECT_KEY = "_serverside_pivot_payload_subject"
_DASH_RESOURCE_LOCK = threading.RLock()


class _DashExportRegistration:
    """Keep a pivot's service and authorization together for its whole lifetime."""

    def __init__(self, key, service_getter, dataset_authorizer, principal_getter):
        self.key = key
        self.service_getter = service_getter
        self.dataset_authorizer = dataset_authorizer
        self.principal_getter = principal_getter
        self._lock = threading.RLock()
        self._gateway = None
        self._closed = False

    def gateway(self, app):
        with self._lock:
            if self._gateway is None:
                if self._closed:
                    raise RuntimeError("Dash export registration is closed.")
                from .http_transport import RuntimeHttpGateway
                service = self.service_getter()
                with _DASH_RESOURCE_LOCK:
                    setattr(app, "_pivot_runtime_resource_governor", service.resource_governor)
                    store = _get_runtime_payload_store(app)
                self._gateway = RuntimeHttpGateway(
                    self.service_getter, payload_store=store,
                    payload_url_prefix="/_serverside_pivot/payload",
                    dataset_authorizer=self.dataset_authorizer,
                    export_payload_metadata={"dashRegistration": self.key},
                )
            return self._gateway

    def close(self):
        with self._lock:
            self._closed = True
            if self._gateway is not None:
                self._gateway.close()


def _close_dash_export_registrations(registrations):
    for registration in tuple(registrations.values()):
        registration.close()


def _register_dash_export_shutdown(cleanup):
    # ThreadPoolExecutor joins workers before ordinary atexit callbacks. Use
    # the same pre-join facility when Python provides it, so cancellation can
    # unblock those workers. Other runtimes require explicit host close while
    # work is active; atexit/finalization remain best-effort fallbacks there.
    register_before_join = getattr(threading, "_register_atexit", None)
    if callable(register_before_join):
        register_before_join(cleanup)
    atexit.register(cleanup)


def _dash_export_registrations(app):
    with _DASH_RESOURCE_LOCK:
        registrations = getattr(app, "_pivot_runtime_export_registrations", None)
        if registrations is None:
            registrations = {}
            setattr(app, "_pivot_runtime_export_registrations", registrations)
            # Flask teardown runs per request, not at application shutdown.
            # Hosts can invoke this callable on graceful shutdown. Normal
            # interpreter exit and collection of the Dash app also close work.
            cleanup = weakref.finalize(app, _close_dash_export_registrations, registrations)
            cleanup.atexit = False
            setattr(app, "_pivot_runtime_close_export_jobs", cleanup)
            _register_dash_export_shutdown(cleanup)
        return registrations


def _normalize_id(value: Any) -> str:
    """Create a stable string key for string/dict Dash ids."""
    if isinstance(value, (str, int, float, bool)) or value is None:
        return str(value)
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    except TypeError:  # pragma: no cover - defensive fallback
        return repr(value)


def _get_callback_registry(app: Any) -> Set[str]:
    """Get (or initialize) a registry of callbacks already registered on app."""
    registry = getattr(app, "_pivot_engine_callback_registry", None)
    if registry is None:
        registry = set()
        setattr(app, "_pivot_engine_callback_registry", registry)
    return registry


def _debug_print(enabled: bool, *parts: Any) -> None:
    if enabled:
        try:
            print(*parts, flush=True)
        except OSError:
            try:
                print(*parts)
            except OSError:
                pass


async def _await_if_needed(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _is_bootstrap_without_viewport(triggered_prop: Optional[str], viewport: Any) -> bool:
    """
    Detect an initial Dash callback call that has no concrete viewport/session
    metadata from the frontend yet.

    Dash commonly fires the first callback before the React component has
    emitted its first runtimeRequest. In that case we still want a real
    bootstrap data response, not a stale no-op keyed to anonymous/default
    window_seq=0 metadata.
    """
    if isinstance(triggered_prop, str) and triggered_prop.endswith(".viewport") and not isinstance(viewport, dict):
        return False
    if not isinstance(viewport, dict):
        return True
    return not (
        viewport.get("start") is not None
        and viewport.get("end") is not None
        and viewport.get("session_id")
        and viewport.get("client_instance")
    )


def _get_triggered_props(ctx: Any) -> list[str]:
    triggered = getattr(ctx, "triggered", None) or []
    props: list[str] = []
    for item in triggered:
        prop_id = item.get("prop_id")
        if prop_id:
            props.append(str(prop_id))
    return props


def _is_request_scoped_trigger(trigger_prop: Any) -> bool:
    """Return whether a Dash trigger carries fresh request-window metadata."""
    return isinstance(trigger_prop, str) and trigger_prop.endswith(
        (".runtimeRequest", ".viewport")
    )


def _extract_request_id(payload: Any) -> Optional[str]:
    if not isinstance(payload, dict):
        return None
    request_id = (
        payload.get("requestId")
        or payload.get("request_id")
        or payload.get("request_signature")
        or payload.get("window_seq")
        or payload.get("version")
    )
    return str(request_id) if request_id is not None else None


def _coerce_runtime_request_payload(runtime_request: Dict[str, Any]) -> Dict[str, Any]:
    payload = runtime_request.get("payload")
    if isinstance(payload, dict):
        return payload
    return {
        key: value
        for key, value in runtime_request.items()
        if key
        not in {
            "kind",
            "requestId",
            "table",
            "session_id",
            "client_instance",
            "state_epoch",
            "window_seq",
            "abort_generation",
        }
    }


def _extract_request_state_override(request_payload: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(request_payload, dict):
        return None
    override = request_payload.get("state_override")
    if override is None:
        override = request_payload.get("stateOverride")
    return override if isinstance(override, dict) else None


def _state_override_value(
    state_override: Optional[Dict[str, Any]],
    key: str,
    fallback: Any,
    expected_type: Optional[Any] = None,
    *,
    allow_none: bool = False,
) -> Any:
    if not isinstance(state_override, dict) or key not in state_override:
        return fallback
    value = state_override.get(key)
    if value is None:
        return None if allow_none else fallback
    if expected_type is not None and not isinstance(value, expected_type):
        return fallback
    return value


@dataclass(frozen=True)
class _DashRuntimeAuthorization:
    """Host principal together with its server-issued immutable row scope."""

    principal: Any
    row_scope: Any


async def _resolve_dash_principal(
    *,
    dataset_authorizer: Optional[RuntimeDatasetAuthorizer],
    principal_getter: Optional[Callable[[Any], Any]],
    table: str,
    operation: str,
    require_authorization: bool,
) -> _DashRuntimeAuthorization:
    """Resolve the host principal and enforce a server-owned Dash dataset policy.

    Dash callback values are browser-controlled, so neither a component table
    prop nor an anonymous Flask request can grant access. Development apps may
    deliberately omit both hooks for backwards compatibility; production
    registration sets ``require_authorization`` and therefore fails closed.
    """
    if dataset_authorizer is None and principal_getter is None:
        if not require_authorization:
            return _DashRuntimeAuthorization(principal=None, row_scope=None)
        log_authorization_denied(
            principal=None,
            table=table,
            operation=operation,
            reason="dash_authorization_not_configured",
        )
        raise RuntimeDatasetAuthorizationError(
            "Dash runtime access requires a dataset policy and principal resolver."
        )
    if dataset_authorizer is None or principal_getter is None:
        log_authorization_denied(
            principal=None,
            table=table,
            operation=operation,
            reason="dash_authorization_incomplete",
        )
        raise RuntimeDatasetAuthorizationError(
            "Dash runtime dataset authorization is incompletely configured."
        )
    from flask import request as flask_request

    try:
        principal = await _await_if_needed(principal_getter(flask_request))
    except RuntimeDatasetAuthorizationError:
        log_authorization_denied(
            principal=None,
            table=table,
            operation=operation,
            reason="dash_authentication_denied",
        )
        raise
    except Exception as exc:
        log_authorization_denied(
            principal=None,
            table=table,
            operation=operation,
            reason="dash_authentication_failed",
        )
        raise RuntimeDatasetAuthorizationError("Dash runtime authentication failed.") from exc
    row_scope = dataset_authorizer.authorize(
        principal=principal,
        table=table,
        operation=operation,
    )
    return _DashRuntimeAuthorization(principal=principal, row_scope=row_scope)


def _runtime_dataset_operation(kind: str) -> str:
    if kind == "export":
        return "export"
    if kind in {"update", "transaction"}:
        return "mutate"
    return "read"


def _principal_session_id(principal: Any) -> Optional[str]:
    if principal is None:
        return None
    identifier = str(getattr(principal, "id", "") or "").strip()
    return f"principal:{identifier or 'authenticated'}"


def _normalize_request_layout_mode(value: Any) -> str:
    normalized = str(value or "").strip().lower()
    return normalized if normalized in {"hierarchy", "outline", "tabular"} else "hierarchy"


@dataclass
class _RuntimeExportContext:
    request: Any
    expanded: Any
    row_fields: Any
    val_configs: Any


def _build_runtime_export_context(
    *,
    request_payload: Dict[str, Any],
    table_name: Optional[str],
    row_fields: Any,
    col_fields: Any,
    val_configs: Any,
    filters: Any,
    custom_dimensions: Any,
    measure_axis: Any = None,
    sorting: Any,
    sort_options: Any,
    sort_options_default: Optional[Dict],
    expanded: Any,
    show_row_totals: bool,
    show_col_totals: bool,
    show_subtotals: bool = True,
) -> _RuntimeExportContext:
    """Build the export request from the same effective state as the visible pivot."""
    from ..tanstack_adapter import TanStackOperation, TanStackRequest

    request_state_override = _extract_request_state_override(request_payload)
    effective_row_fields = _state_override_value(request_state_override, "rowFields", row_fields or [], list)
    effective_col_fields = _state_override_value(request_state_override, "colFields", col_fields or [], list)
    effective_val_configs = _state_override_value(request_state_override, "valConfigs", val_configs or [], list)
    effective_filters = _state_override_value(request_state_override, "filters", filters or {}, dict)
    effective_custom_dimensions = _state_override_value(request_state_override, "customDimensions", custom_dimensions or [], list)
    effective_measure_axis = _state_override_value(request_state_override, "measureAxis", measure_axis or {}, dict)
    effective_sorting = _state_override_value(request_state_override, "sorting", sorting or [], list)
    effective_sort_options = _state_override_value(
        request_state_override,
        "sortOptions",
        sort_options or sort_options_default or {},
        dict,
    )
    effective_expanded = _state_override_value(request_state_override, "expanded", expanded, (dict, bool))
    effective_show_row_totals = _state_override_value(
        request_state_override,
        "showRowTotals",
        show_row_totals,
        bool,
    )
    effective_show_col_totals = _state_override_value(
        request_state_override,
        "showColTotals",
        show_col_totals,
        bool,
    )
    effective_show_subtotals = _state_override_value(
        request_state_override,
        "showSubtotals",
        show_subtotals,
        bool,
    )
    effective_group_allow_unbalanced = _state_override_value(
        request_state_override,
        "groupAllowUnbalanced",
        False,
        bool,
    )
    effective_unbalanced_values = _state_override_value(
        request_state_override,
        "unbalancedValues",
        None,
        list,
        allow_none=True,
    )
    effective_show_grand_total = _state_override_value(
        request_state_override,
        "showGrandTotal",
        None,
        bool,
        allow_none=True,
    )

    export_state = PivotViewState(
        row_fields=effective_row_fields,
        col_fields=effective_col_fields,
        val_configs=effective_val_configs,
        filters=effective_filters,
        custom_dimensions=effective_custom_dimensions,
        measure_axis=effective_measure_axis,
        sorting=effective_sorting,
        sort_options=effective_sort_options,
        expanded=effective_expanded,
        show_row_totals=effective_show_row_totals,
        show_col_totals=effective_show_col_totals,
        show_subtotals=effective_show_subtotals,
        group_allow_unbalanced=effective_group_allow_unbalanced,
        unbalanced_values=effective_unbalanced_values,
        show_grand_total=effective_show_grand_total,
    )
    tanstack_sorting, column_sort_options = PivotRuntimeService._build_tanstack_sorting(export_state)
    request_columns = PivotRuntimeService._build_request_columns(
        effective_row_fields or [],
        effective_col_fields or [],
        effective_val_configs or [],
    )
    resolved_table = table_name or request_payload.get("table")
    effective_filters = effective_filters or {}
    request_layout_mode = _normalize_request_layout_mode(
        request_payload.get("layout_mode") if isinstance(request_payload, dict) else None
    )

    return _RuntimeExportContext(
        request=TanStackRequest(
            operation=TanStackOperation.GET_DATA,
            table=resolved_table,
            columns=request_columns,
            filters=effective_filters,
            custom_dimensions=effective_custom_dimensions or [],
            measure_axis=effective_measure_axis or None,
            sorting=tanstack_sorting,
            grouping=effective_row_fields or [],
            aggregations=[],
            pagination={"pageIndex": 0, "pageSize": 10_000_000},
            global_filter=effective_filters.get("global") if isinstance(effective_filters, dict) else None,
            totals=effective_show_col_totals,
            row_totals=effective_show_row_totals,
            include_subtotals=effective_show_subtotals,
            group_allow_unbalanced=effective_group_allow_unbalanced,
            unbalanced_values=effective_unbalanced_values,
            layout_mode=request_layout_mode,
            show_subtotal_footers=effective_show_subtotals,
            column_sort_options=column_sort_options or None,
        ),
        expanded=effective_expanded,
        row_fields=effective_row_fields,
        val_configs=effective_val_configs,
    )


def _merge_profiles(*profiles: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    merged: Dict[str, Any] = {}
    for profile in profiles:
        if not isinstance(profile, dict):
            continue
        for key, value in profile.items():
            if isinstance(value, dict) and isinstance(merged.get(key), dict):
                merged[key] = {**merged[key], **value}
            else:
                merged[key] = value
    return merged or None


def _normalize_transport_request(
    *,
    pivot_id: Any,
    runtime_request: Any,
) -> Dict[str, Any]:
    """Compatibility import point for existing extensions and tests."""
    return normalize_runtime_request(
        pivot_id=pivot_id,
        runtime_request=runtime_request,
    )


def _build_runtime_response(
    *,
    kind: str,
    request_id: Optional[str],
    status: str,
    payload: Dict[str, Any],
    table: Optional[str] = None,
    session_id: Optional[str] = None,
    client_instance: Optional[str] = None,
    state_epoch: Optional[int] = None,
    window_seq: Optional[int] = None,
    message: Optional[str] = None,
    profile: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Adapt the canonical protocol response for older Dash component builds.

    The canonical V1 protocol is camel-case only.  Existing Dash bundles read
    a few snake-case response members, so aliases are added at this outermost
    Dash-only boundary rather than leaking into HTTP or React transports.
    """
    response = build_runtime_response(
        kind=kind,
        request_id=request_id,
        status=status,
        payload=payload,
        table=table,
        session_id=session_id,
        client_instance=client_instance,
        state_epoch=state_epoch,
        window_seq=window_seq,
        message=message,
        profile=profile,
    )
    response.update(
        {
            key: value
            for key, value in {
                "session_id": session_id,
                "client_instance": client_instance,
                "state_epoch": state_epoch,
                "window_seq": window_seq,
            }.items()
            if value is not None
        }
    )
    return response


def _format_transport_callback_output(
    include_drill_store: bool,
    runtime_response_payload: Any,
    drill_payload: Any = no_update,
):
    if not include_drill_store:
        return runtime_response_payload
    return (runtime_response_payload, drill_payload)


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def _runtime_payload_refs_enabled() -> bool:
    return os.environ.get("PIVOT_RUNTIME_PAYLOAD_REFS", "1").lower() not in {"0", "false", "no"}


def _env_flag(name: str, default: bool = False) -> bool:
    fallback = "1" if default else "0"
    return os.environ.get(name, fallback).strip().lower() not in {"0", "false", "no", "off"}


def _is_production_environment() -> bool:
    return resolve_runtime_environment() == "production"


def _dev_unauthenticated_from_env() -> bool:
    import os

    return str(os.environ.get("PIVOT_DEV_UNAUTHENTICATED", "")).strip().lower() in {"1", "true", "yes", "on"}


def resolve_dash_authorization_requirement(
    require_dataset_authorization: Optional[bool] = None,
    *,
    dev_unauthenticated: Optional[bool] = None,
) -> bool:
    """Dash reads require a dataset policy by default (REQ-SEC-006).

    Unauthenticated access is an explicit development opt-in
    (``dev_unauthenticated=True`` or ``PIVOT_DEV_UNAUTHENTICATED=1``) and is
    never honoured in production.
    """
    if require_dataset_authorization is not None:
        return bool(require_dataset_authorization) or _is_production_environment()
    if _is_production_environment():
        return True
    opt_in = _dev_unauthenticated_from_env() if dev_unauthenticated is None else bool(dev_unauthenticated)
    if opt_in:
        logging.getLogger(__name__).warning(
            "serverside_pivot Dash runtime is running WITHOUT dataset authorization "
            "(development opt-in). Never enable this in production."
        )
        return False
    return True


def _get_runtime_payload_store(app: Any) -> RuntimePayloadStore:
    with _DASH_RESOURCE_LOCK:
        return _get_runtime_payload_store_locked(app)


def _get_runtime_payload_store_locked(app: Any) -> RuntimePayloadStore:
    governor = getattr(app, "_pivot_runtime_resource_governor", None)
    if governor is None:
        governor = get_worker_resource_governor()
    store = getattr(app, "_pivot_runtime_payload_store", None)
    if store is None:
        store = runtime_payload_store_from_env(
            default_ttl_seconds=_env_int("PIVOT_RUNTIME_PAYLOAD_TTL_SECONDS", 120),
            max_entries=_env_int("PIVOT_RUNTIME_PAYLOAD_MAX_ENTRIES", 256),
            max_bytes=_env_int("PIVOT_RUNTIME_PAYLOAD_MAX_BYTES", 128 * 1024 * 1024),
            governor=governor,
        )
        setattr(app, "_pivot_runtime_payload_store", store)
    elif store.governor is not governor:
        raise ValueError("Dash payload store must use its runtime worker governor")
    return store


def _ensure_dash_payload_session_support(app: Any) -> None:
    """Ensure the Flask session can bind one-time payload references to a browser."""
    settings = DistributedRuntimeSettings.from_env()
    if settings.enabled:
        secret = str(os.environ.get("PIVOT_DASH_SESSION_SECRET") or "")
        if len(secret.encode("utf-8")) < 32:
            raise DistributedRuntimeConfigurationError(
                "Distributed Dash runtime requires PIVOT_DASH_SESSION_SECRET with at least 32 bytes."
            )
        app.server.secret_key = secret
        return
    if app.server.secret_key:
        return
    # Dash applications frequently do not configure Flask sessions because the
    # component itself is stateless. Payload references are different: their
    # bearer token must not be enough to retrieve data. A process-local random
    # key makes the session signed without leaking data across browsers.
    app.server.secret_key = secrets.token_urlsafe(32)


def _dash_payload_subject() -> str:
    """Return the opaque, signed-session subject for the current Dash browser."""
    from flask import session

    subject = session.get(_PAYLOAD_SESSION_SUBJECT_KEY)
    if isinstance(subject, str) and subject:
        return subject
    subject = secrets.token_urlsafe(32)
    session[_PAYLOAD_SESSION_SUBJECT_KEY] = subject
    return subject


def _register_runtime_payload_endpoint(app: Any) -> None:
    _ensure_dash_payload_session_support(app)
    if "_serverside_pivot_runtime_payload" in getattr(app.server, "view_functions", {}):
        return

    @app.server.route("/_serverside_pivot/payload/<token>", methods=["GET"], endpoint="_serverside_pivot_runtime_payload")
    def _serverside_pivot_runtime_payload(token: str):
        from flask import Response, session

        store = _get_runtime_payload_store(app)
        item = store.get(token)
        if item is None:
            return Response("payload expired or not found", status=404, content_type="text/plain")
        metadata = item.metadata if isinstance(item.metadata, dict) else {}
        expected_subject = metadata.get("dashSessionSubject") or metadata.get("subject")
        if (
            not isinstance(expected_subject, str)
            or not expected_subject
            or not secrets.compare_digest(
                expected_subject,
                str(session.get(_PAYLOAD_SESSION_SUBJECT_KEY) or ""),
            )
        ):
            # Deliberately use the same response as a missing token. This
            # prevents a payload reference from becoming an oracle.
            return Response("payload expired or not found", status=404, content_type="text/plain")

        if metadata.get("dashSessionSubject") is not None:
            from flask import request as flask_request
            registration = getattr(app, "_pivot_runtime_export_registrations", {}).get(metadata.get("dashRegistration"))
            principal_getter = registration.principal_getter if registration is not None else None
            authorizer = registration.dataset_authorizer if registration is not None else None
            if principal_getter is None or authorizer is None:
                return Response("payload expired or not found", status=404, content_type="text/plain")
            try:
                principal = principal_getter(flask_request)
                if inspect.isawaitable(principal):
                    principal = run_awaitable_sync(principal)
                authorizer.authorize(principal=principal, table=metadata.get("table"), operation="export")
                if (str(getattr(principal, "id", "")) != metadata.get("subject")
                        or (account_for_principal(principal).tenant_id or "system") != metadata.get("accountingAccountId")):
                    raise RuntimeDatasetAuthorizationError("Export payload owner mismatch.")
            except Exception:
                return Response("payload expired or not found", status=404, content_type="text/plain")

        owner = metadata.get("_accountingTenant")
        try:
            account = WorkloadAccount.tenant(owner) if isinstance(owner, str) else SYSTEM_ACCOUNT
        except ValueError:
            return Response("payload expired or not found", status=404, content_type="text/plain")
        limits = store.governor.limits
        initial_bytes = max(1, limits.download_bytes // limits.max_downloads)
        lease = None
        try:
            lease = store.governor.reserve(ResourceKind.DOWNLOAD, initial_bytes, account=account)
            if not item.file_path and item.size > initial_bytes:
                lease.grow(item.size - initial_bytes)
        except ResourceExhaustedError:
            if lease is not None:
                lease.release()
            return Response("download capacity unavailable", status=503, content_type="text/plain")

        if item.file_path:
            try:
                file_handle = open(item.file_path, "rb")
            except OSError:
                lease.release()
                return Response("payload expired or not found", status=404, content_type="text/plain")

            def _stream_file():
                try:
                    while True:
                        chunk = file_handle.read(1024 * 1024)
                        if not chunk:
                            break
                        yield chunk
                finally:
                    file_handle.close()

            response = Response(_stream_file(), status=200, content_type=item.content_type)
        else:
            response = Response(item.body, status=200, content_type=item.content_type)
        body_iterator = response.response
        def _admitted_body():
            try:
                yield from body_iterator
            finally:
                lease.release()
        response.response = _admitted_body()
        response.call_on_close(lease.release)
        weakref.finalize(response, lease.release)
        response.headers["Cache-Control"] = "no-store"
        content_encoding = item.metadata.get("contentEncoding") if isinstance(item.metadata, dict) else None
        if content_encoding:
            response.headers["Content-Encoding"] = str(content_encoding)
        filename = item.metadata.get("filename") if isinstance(item.metadata, dict) else None
        if filename:
            safe_filename = str(filename).replace("\\", "_").replace("/", "_").replace('"', "")
            response.headers["Content-Disposition"] = f'attachment; filename="{safe_filename}"'
        response.headers["Content-Length"] = str(int(item.size or len(item.body or b"")))
        return response


def _register_runtime_subscription_endpoint(app: Any) -> None:
    """Mount the same-origin Dash subscription & baseline fast-lane route.

    Bypasses Dash's full 25-prop callback graph on high-frequency ticks while
    enforcing the exact same signed session and dataset authorization policy as
    `/_serverside_pivot/payload/<token>`.
    """
    _ensure_dash_payload_session_support(app)
    if "_serverside_pivot_runtime_subscription" in getattr(app.server, "view_functions", {}):
        return

    @app.server.route(
        "/_serverside_pivot/subscription",
        methods=["POST"],
        endpoint="_serverside_pivot_runtime_subscription",
    )
    def _serverside_pivot_runtime_subscription():
        from flask import Response, request as flask_request
        from ..diff.snapshot_provider import SnapshotAuthorizationError, SnapshotExpiredError

        body = flask_request.get_json(silent=True)
        if not isinstance(body, dict):
            return Response(
                json.dumps({"type": "ERROR", "code": "invalid_json"}),
                status=422,
                content_type="application/json",
            )

        registrations = _dash_export_registrations(app)
        if not registrations:
            return Response(
                json.dumps({"type": "ERROR", "code": "no_registered_runtime"}),
                status=404,
                content_type="application/json",
            )

        pivot_id_hint = body.get("pivotId")
        registration = None
        if pivot_id_hint is not None:
            target_prefix = f"pivot::{_normalize_id(pivot_id_hint)}::"
            for reg_key, reg in registrations.items():
                if reg_key.startswith(target_prefix):
                    registration = reg
                    break
        if registration is None:
            registration = next(iter(registrations.values()))

        table = str(body.get("table") or "").strip()
        action = str(body.get("action") or "poll").strip().lower()
        payload = body.get("payload") if isinstance(body.get("payload"), dict) else {}
        state = body.get("state") if isinstance(body.get("state"), dict) else {}

        gateway = registration.gateway(app)
        sub_service = gateway.subscription_service
        if not table:
            sub_id = str(payload.get("subscriptionId") or "")
            existing = sub_service.broker.get_subscription(sub_id) if sub_id else None
            if existing is not None:
                table = existing.table
        if not table:
            return Response(
                json.dumps({"type": "ERROR", "code": "missing_table"}),
                status=422,
                content_type="application/json",
            )

        # Reject mutations over the read-only Dash fast-lane unless explicitly authorized.
        if action == "push_changes":
            return Response(
                json.dumps({"type": "AUTH_REVOKED", "code": "mutation_not_allowed_on_fastlane"}),
                status=403,
                content_type="application/json",
            )

        principal = None
        row_scope = None
        try:
            auth_result = run_awaitable_sync(
                _resolve_dash_principal(
                    dataset_authorizer=registration.dataset_authorizer,
                    principal_getter=registration.principal_getter,
                    table=table,
                    operation="read",
                    require_authorization=resolve_dash_authorization_requirement(),
                )
            )
            principal = auth_result.principal
            row_scope = auth_result.row_scope
            result = sub_service.handle_command(
                table=table,
                action=action,
                payload=payload,
                state=state,
                principal=principal,
                row_scope=row_scope,
            )
            return Response(
                json.dumps(result, default=str, separators=(",", ":")),
                status=200,
                content_type="application/json",
                headers={"Cache-Control": "no-store"},
            )
        except (RuntimeDatasetAuthorizationError, SnapshotAuthorizationError):
            return Response(
                json.dumps({"type": "AUTH_REVOKED", "code": "authorization_denied"}),
                status=403,
                content_type="application/json",
            )
        except SnapshotExpiredError:
            return Response(
                json.dumps({"type": "ERROR", "code": SnapshotExpiredError.code}),
                status=410,
                content_type="application/json",
            )
        except ResourceExhaustedError:
            return Response(
                json.dumps({"type": "ERROR", "code": ResourceExhaustedError.code}),
                status=503,
                content_type="application/json",
            )
        except ValueError as exc:
            return Response(
                json.dumps({"type": "ERROR", "code": "invalid_subscription_request", "message": str(exc)}),
                status=422,
                content_type="application/json",
            )
        except Exception as exc:
            logging.getLogger(__name__).exception("Unhandled error in /_serverside_pivot/subscription")
            return Response(
                json.dumps({"type": "ERROR", "code": "subscription_internal_error", "message": str(exc)}),
                status=500,
                content_type="application/json",
            )


def _externalize_data_payload_if_needed(
    app: Any,
    payload: Dict[str, Any],
    *,
    request_id: Optional[str],
    context: PivotRequestContext,
    payload_subject: str,
    profile_sink: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    if not _runtime_payload_refs_enabled() or not isinstance(payload, dict):
        return payload
    rows = payload.get("data")
    if not isinstance(rows, list) or not rows:
        return payload

    columns = payload.get("columns")
    col_schema = payload.get("colSchema")
    remote_payload: Dict[str, Any] = {"data": rows}
    if isinstance(columns, list):
        remote_payload["columns"] = columns
    if isinstance(col_schema, dict):
        remote_payload["colSchema"] = col_schema
    encoded_payload = RuntimePayloadStore.serialize_json(remote_payload)
    raw_payload_bytes = len(encoded_payload)
    if profile_sink is not None:
        profile_sink.update({
            "bytes": raw_payload_bytes,
            "uncompressedBytes": raw_payload_bytes,
            "externalized": False,
            "rowCount": len(rows),
        })

    min_rows = max(1, _env_int("PIVOT_RUNTIME_PAYLOAD_REF_MIN_ROWS", 500))
    min_payload_bytes = max(
        1,
        _env_int(
            "PIVOT_RUNTIME_PAYLOAD_REF_MIN_BYTES",
            _env_int("PIVOT_RUNTIME_PAYLOAD_REF_MIN_NESTED_BYTES", 256 * 1024),
        ),
    )
    # Small windows are faster inline. Always measure the actual JSON, though:
    # shape heuristics can miss a few unusually large columns and leave Dash
    # serializing a multi-megabyte callback response.
    if len(rows) < min_rows and len(encoded_payload) < min_payload_bytes:
        return payload

    store = _get_runtime_payload_store(app)
    payload_ref = store.put_json(
        remote_payload,
        serialized_body=encoded_payload,
        compress=_env_flag("PIVOT_RUNTIME_PAYLOAD_REF_GZIP", True),
        metadata={
            "subject": payload_subject,
            "requestId": request_id,
            "stateEpoch": context.state_epoch,
            "windowSeq": context.window_seq,
            "clientInstance": context.client_instance,
            "dataVersion": payload.get("dataVersion"),
            "rowCount": payload.get("rowCount"),
            "dataOffset": payload.get("dataOffset"),
        },
    )
    if profile_sink is not None:
        profile_sink.update({
            "bytes": int(payload_ref.get("bytes") or raw_payload_bytes),
            "uncompressedBytes": int(payload_ref.get("uncompressedBytes") or raw_payload_bytes),
            "externalized": True,
            "contentEncoding": payload_ref.get("contentEncoding"),
        })
    inline_payload = {
        **payload,
        "data": [],
        "payloadRef": payload_ref,
        "payloadInline": False,
    }
    if "columns" in remote_payload:
        inline_payload["columns"] = None
    if "colSchema" in remote_payload:
        inline_payload["colSchema"] = None
    return inline_payload


def _externalize_export_payload(
    app: Any,
    payload: Dict[str, Any],
    *,
    request_id: Optional[str],
    context: PivotRequestContext,
    payload_subject: str,
) -> Dict[str, Any]:
    if not isinstance(payload, dict):
        return {}
    content_path = payload.get("contentPath") or payload.get("content_path")
    if isinstance(content_path, str) and content_path:
        store = _get_runtime_payload_store(app)
        payload_ref = store.put_file(
            content_path,
            content_type=str(payload.get("contentType") or "application/octet-stream"),
            metadata={
                "subject": payload_subject,
                "requestId": request_id,
                "stateEpoch": context.state_epoch,
                "windowSeq": context.window_seq,
                "clientInstance": context.client_instance,
                "filename": payload.get("filename"),
                "exportFormat": payload.get("format"),
                "rowCount": payload.get("rows"),
                "partId": payload.get("partId"),
            },
        )
        return {
            "payloadRef": payload_ref,
            "payloadInline": False,
            "format": payload.get("format"),
            "filename": payload.get("filename"),
            "rows": payload.get("rows"),
            "columns": payload.get("columns"),
            "partId": payload.get("partId"),
        }
    content = payload.get("content")
    if not isinstance(content, (bytes, bytearray)):
        return {
            key: value
            for key, value in payload.items()
            if key != "content"
        }
    store = _get_runtime_payload_store(app)
    payload_ref = store.put_bytes(
        bytes(content),
        content_type=str(payload.get("contentType") or "application/octet-stream"),
        metadata={
            "subject": payload_subject,
            "requestId": request_id,
            "stateEpoch": context.state_epoch,
            "windowSeq": context.window_seq,
            "clientInstance": context.client_instance,
            "filename": payload.get("filename"),
            "exportFormat": payload.get("format"),
            "rowCount": payload.get("rows"),
            "partId": payload.get("partId"),
        },
    )
    return {
        "payloadRef": payload_ref,
        "payloadInline": False,
        "format": payload.get("format"),
        "filename": payload.get("filename"),
        "rows": payload.get("rows"),
        "columns": payload.get("columns"),
        "partId": payload.get("partId"),
    }


@dataclass
class DashPivotInstanceConfig:
    """IDs that define one pivot instance wiring in a Dash app."""

    pivot_id: Any
    drill_store_id: Optional[Any] = None
    drill_modal_id: Optional[Any] = None
    drill_table_id: Optional[Any] = None
    close_drill_id: Optional[Any] = None


def register_dash_pivot_transport_callback(
    app: Any,
    runtime_service_getter: Callable[[], Any],
    *,
    pivot_id: Any,
    drill_store_id: Optional[Any] = None,
    debug: bool = False,
    sort_options_default: Optional[Dict] = None,
    dataset_authorizer: Optional[RuntimeDatasetAuthorizer] = None,
    principal_getter: Optional[Callable[[Any], Any]] = None,
    require_dataset_authorization: Optional[bool] = None,
) -> bool:
    """
    Register the main Dash -> runtime transport callback for one pivot component.

    Returns True when the callback is newly registered, False when it already existed.
    """
    registry = _get_callback_registry(app)
    callback_key = f"pivot::{_normalize_id(pivot_id)}::{_normalize_id(drill_store_id)}"
    if callback_key in registry:
        return False

    require_dataset_authorization = resolve_dash_authorization_requirement(
        require_dataset_authorization
    )

    include_drill_store = drill_store_id is not None
    _require_dash()
    _register_runtime_payload_endpoint(app)
    _register_runtime_subscription_endpoint(app)
    export_registration = _DashExportRegistration(
        callback_key, runtime_service_getter, dataset_authorizer, principal_getter,
    )
    _dash_export_registrations(app)[callback_key] = export_registration

    outputs = [Output(pivot_id, "runtimeResponse")]
    if include_drill_store:
        outputs.append(Output(drill_store_id, "data"))

    def _response_tuple(runtime_response_payload, drill_payload=no_update):
        return _format_transport_callback_output(
            include_drill_store,
            runtime_response_payload,
            drill_payload,
        )

    callback_args = (
        *outputs,
        Input(pivot_id, "runtimeRequest"),
        # Legacy command props remain Inputs for backwards compatibility.
        Input(pivot_id, "cellUpdate"),
        Input(pivot_id, "cellUpdates"),
        State(pivot_id, "rowFields"),
        State(pivot_id, "colFields"),
        State(pivot_id, "valConfigs"),
        State(pivot_id, "filters"),
        State(pivot_id, "customDimensions"),
        State(pivot_id, "measureAxis"),
        State(pivot_id, "sorting"),
        State(pivot_id, "expanded"),
        State(pivot_id, "immersiveMode"),
        State(pivot_id, "showRowTotals"),
        State(pivot_id, "showColTotals"),
        State(pivot_id, "showSubtotals"),
        State(pivot_id, "viewMode"),
        State(pivot_id, "detailMode"),
        State(pivot_id, "treeConfig"),
        State(pivot_id, "detailConfig"),
        State(pivot_id, "reportDef"),
        State(pivot_id, "table"),
        State(pivot_id, "sortOptions"),
    )

    async def _update_pivot_table_async(
        runtime_request,
        cell_update,
        cell_updates,
        row_fields,
        col_fields,
        val_configs,
        filters,
        custom_dimensions,
        measure_axis,
        sorting,
        expanded,
        immersive_mode,
        show_row_totals,
        show_col_totals,
        show_subtotals,
        view_mode,
        detail_mode,
        tree_config,
        detail_config,
        report_def,
        table_name,
        sort_options,
        *,
        response_metadata,
    ):
        """Main transport adapter callback for one pivot instance."""
        callback_started_at = time.perf_counter()
        payload_subject = _dash_payload_subject()
        ctx = dash.callback_context
        triggered_props = _get_triggered_props(ctx)
        triggered_prop = triggered_props[0] if triggered_props else None
        transport_request = _normalize_transport_request(
            pivot_id=pivot_id,
            runtime_request=runtime_request,
        )
        if transport_request.get("error"):
            return _response_tuple(
                _build_runtime_response(
                    kind=transport_request.get("kind") or "data",
                    request_id=transport_request.get("request_id"),
                    status="error",
                    payload={
                        "errorCode": transport_request.get("error_code")
                        or "invalid_runtime_request",
                    },
                    message=str(transport_request.get("error")),
                )
            )
        request_kind = transport_request["kind"]
        request_id = transport_request.get("request_id")
        request_payload = transport_request.get("payload") if isinstance(transport_request.get("payload"), dict) else {}
        synthetic_trigger_prop = transport_request.get("trigger_prop")
        effective_trigger_prop = synthetic_trigger_prop or triggered_prop
        if isinstance(triggered_prop, str) and not triggered_prop.endswith(".runtimeRequest"):
            effective_trigger_prop = triggered_prop
            # When a Dash prop (not runtimeRequest) triggers the callback, the request_id
            # comes from the last runtimeRequest and was already marked as handled by the
            # frontend's deduplication guard. Generate a fresh id so the response is accepted.
            request_id = f"prop-refresh:{triggered_prop}:{int(time.time() * 1000)}"
            if triggered_prop.endswith(".cellUpdate") or triggered_prop.endswith(".cellUpdates"):
                request_kind = "update"
        profiling_enabled = bool(request_payload.get("profile") or request_payload.get("profiling"))
        resolved_show_row_totals = True if show_row_totals is None else bool(show_row_totals)
        resolved_show_col_totals = True if show_col_totals is None else bool(show_col_totals)
        resolved_show_subtotals = True if show_subtotals is None else bool(show_subtotals)

        if request_kind == "data" and _is_bootstrap_without_viewport(triggered_prop, request_payload):
            _debug_print(
                debug,
                "Bootstrap request without viewport/session context detected; using fallback bootstrap viewport.",
            )
            bootstrap_request_id = f"bootstrap:{_normalize_id(pivot_id)}:1"
            bootstrap_row_count = max(16, _env_int("PIVOT_RUNTIME_INITIAL_ROWS", 48))
            request_payload = {
                "requestId": bootstrap_request_id,
                "start": 0,
                "end": bootstrap_row_count - 1,
                "count": bootstrap_row_count,
                "window_seq": 1,
                "state_epoch": 0,
                "abort_generation": 0,
                "session_id": f"bootstrap::{_normalize_id(pivot_id)}",
                "client_instance": "bootstrap",
                "intent": "structural",
                "needs_col_schema": True,
                # Keep first-load row semantics aligned with frontend totals mode.
                "include_grand_total": resolved_show_col_totals,
            }
            request_id = request_id or bootstrap_request_id
            if triggered_prop is None:
                triggered_prop = f"{_normalize_id(pivot_id)}.bootstrap"

        response_metadata.update(
            kind=request_kind,
            request_id=request_id,
            table=table_name or request_payload.get("table"),
            session_id=request_payload.get("session_id"),
            client_instance=request_payload.get("client_instance"),
            state_epoch=request_payload.get("state_epoch"),
            window_seq=request_payload.get("window_seq"),
        )

        if request_kind == "export" and request_payload.get("action") in {"start", "status", "cancel"}:
            resolved_table = table_name or transport_request.get("table") or request_payload.get("table")
            try:
                authorization = await _resolve_dash_principal(
                    dataset_authorizer=dataset_authorizer, principal_getter=principal_getter,
                    table=resolved_table, operation="export",
                    require_authorization=require_dataset_authorization,
                )
                envelope = dict(runtime_request) if isinstance(runtime_request, dict) else {}
                envelope["table"] = resolved_table
                envelope["payload"] = request_payload
                export_gateway = export_registration.gateway(app)
                response = await export_gateway.process(
                    envelope, principal=authorization.principal,
                    payload_session_subject=payload_subject,
                )
                return _response_tuple(response)
            except RuntimeDatasetAuthorizationError:
                return _response_tuple(_build_runtime_response(
                    kind="export", request_id=request_id, status="error", payload={},
                    table=resolved_table, message="Dataset access is not authorized.",
                ))
            except RuntimeContractError as exc:
                return _response_tuple(_build_runtime_response(
                    kind="export", request_id=request_id, status="error", payload={"code": exc.code},
                    table=resolved_table, message=str(exc),
                ))

        if request_kind == "filter_options":
            column_id = request_payload.get("columnId") or request_payload.get("column_id")
            resolved_table = table_name or request_payload.get("table")
            request_state_override = _extract_request_state_override(request_payload)
            effective_row_fields = _state_override_value(request_state_override, "rowFields", row_fields or [], list)
            effective_col_fields = _state_override_value(request_state_override, "colFields", col_fields or [], list)
            effective_val_configs = _state_override_value(request_state_override, "valConfigs", val_configs or [], list)
            effective_filters = _state_override_value(request_state_override, "filters", filters or {}, dict)
            effective_custom_dimensions = _state_override_value(request_state_override, "customDimensions", custom_dimensions or [], list)
            effective_measure_axis = _state_override_value(request_state_override, "measureAxis", measure_axis or {}, dict)
            effective_tree_config = _state_override_value(
                request_state_override,
                "treeConfig",
                tree_config if isinstance(tree_config, dict) else None,
                dict,
                allow_none=True,
            )
            search = str(request_payload.get("search") or "").strip()
            try:
                limit = max(1, min(int(request_payload.get("limit", 250)), 500))
            except (TypeError, ValueError):
                limit = 250
            try:
                offset = max(0, int(request_payload.get("offset", 0)))
            except (TypeError, ValueError):
                offset = 0
            filter_started_at = time.perf_counter()
            if not column_id or not resolved_table:
                callback_finished_at = time.perf_counter()
                return _response_tuple(
                    _build_runtime_response(
                        kind="filter_options",
                        request_id=request_id,
                        status="error",
                        payload={"columnId": column_id, "options": []},
                        table=resolved_table,
                        message="Missing filter request column or table.",
                        profile={
                            "callback": {
                                "totalMs": round((callback_finished_at - callback_started_at) * 1000, 3),
                                "executeMs": round((callback_finished_at - filter_started_at) * 1000, 3),
                            }
                        } if profiling_enabled else None,
                    ),
                )

            _debug_print(debug, "[filter-request]", {"columnId": column_id, "table": resolved_table, "search": search, "offset": offset, "limit": limit})

            try:
                authorization = await _resolve_dash_principal(
                    dataset_authorizer=dataset_authorizer,
                    principal_getter=principal_getter,
                    table=resolved_table,
                    operation="read",
                    require_authorization=require_dataset_authorization,
                )
            except RuntimeDatasetAuthorizationError:
                callback_finished_at = time.perf_counter()
                return _response_tuple(
                    _build_runtime_response(
                        kind="filter_options",
                        request_id=request_id,
                        status="error",
                        payload={"columnId": column_id, "options": []},
                        table=resolved_table,
                        message="Dataset access is not authorized.",
                        profile={
                            "callback": {
                                "totalMs": round((callback_finished_at - callback_started_at) * 1000, 3),
                                "executeMs": round((callback_finished_at - filter_started_at) * 1000, 3),
                            }
                        } if profiling_enabled else None,
                    )
                )

            principal_session_id = _principal_session_id(authorization.principal)
            if principal_session_id:
                response_metadata["session_id"] = principal_session_id

            from ..tanstack_adapter import TanStackOperation, TanStackRequest

            service = runtime_service_getter()
            adapter = service._adapter_getter()
            # Filter options read the adapter directly, so bind the request's
            # dataset parameters here as process_async does for other reads.
            row_scope = authorization.row_scope
            bind_parameters = getattr(service, "bind_dataset_parameters", None)
            dataset_parameters = request_payload.get("datasetParameters") if isinstance(request_payload, dict) else None
            try:
                if callable(bind_parameters):
                    row_scope = bind_parameters(PivotRequestContext(
                        table=resolved_table, row_scope=row_scope, dataset_parameters=dataset_parameters,
                    )).row_scope
                elif dataset_parameters:
                    raise ValueError("Invalid dataset parameters.")
            except ValueError:
                return _response_tuple(
                    _build_runtime_response(
                        kind="filter_options",
                        request_id=request_id,
                        status="error",
                        payload={"columnId": column_id, "options": [], "code": "invalid_dataset_parameters"},
                        table=resolved_table,
                        message="Invalid dataset parameters.",
                    )
                )
            request_columns = PivotRuntimeService._build_request_columns(
                effective_row_fields or [],
                effective_col_fields or [],
                effective_val_configs or [],
            )
            if isinstance(effective_tree_config, dict):
                for field_name in (
                    effective_tree_config.get("labelField"),
                    effective_tree_config.get("idField"),
                    effective_tree_config.get("parentIdField"),
                    effective_tree_config.get("pathField"),
                ):
                    if isinstance(field_name, str) and field_name and not any(col.get("id") == field_name for col in request_columns):
                        request_columns.append({"id": field_name})
                for field_name in (effective_tree_config.get("valueFields") or []):
                    if isinstance(field_name, str) and field_name and not any(col.get("id") == field_name for col in request_columns):
                        request_columns.append({"id": field_name})
            request = TanStackRequest(
                operation=TanStackOperation.GET_UNIQUE_VALUES,
                table=resolved_table,
                columns=request_columns,
                filters=effective_filters or {},
                custom_dimensions=effective_custom_dimensions or [],
                measure_axis=effective_measure_axis or None,
                sorting=[],
                grouping=effective_row_fields or [],
                aggregations=[],
                pagination={"pageIndex": offset // limit if limit else 0, "pageSize": limit, "offset": offset, "search": search},
                global_filter=column_id,
            )
            response = await _await_if_needed(
                adapter.handle_request(
                    request,
                    user=authorization.principal,
                    row_scope=row_scope,
                )
            )
            next_filter_options = [d.get("value") for d in (response.data or [])]
            pagination = response.pagination if isinstance(response.pagination, dict) else {}
            total_options = pagination.get("totalRows", len(next_filter_options))
            has_more = bool(pagination.get("hasMore", False))
            _debug_print(debug, "[filter-response]", {"columnId": column_id, "count": len(next_filter_options), "total": total_options, "hasMore": has_more})
            callback_finished_at = time.perf_counter()
            return _response_tuple(
                _build_runtime_response(
                    kind="filter_options",
                    request_id=request_id,
                    status="ok",
                    payload={
                        "columnId": column_id,
                        "options": next_filter_options,
                        "search": search,
                        "offset": offset,
                        "limit": limit,
                        "total": total_options,
                        "hasMore": has_more,
                    },
                    table=resolved_table,
                    profile={
                        "request": {
                            "requestId": request_id,
                            "kind": "filter_options",
                            "table": resolved_table,
                            "columnId": column_id,
                            "search": search,
                            "offset": offset,
                            "limit": limit,
                        },
                        "callback": {
                            "totalMs": round((callback_finished_at - callback_started_at) * 1000, 3),
                            "executeMs": round((callback_finished_at - filter_started_at) * 1000, 3),
                        },
                    } if profiling_enabled else None,
                ),
            )

        active_request_meta = request_payload
        # Data runtime requests are routed through a synthetic ``.viewport`` trigger so
        # PivotRequestContext.trigger_kind remains ``viewport``. Treat both that trigger
        # and the real ``.runtimeRequest`` Dash prop as request-scoped. Otherwise every
        # scroll request is incorrectly rewritten to ``structural``, which makes the
        # backend emit structural/schema responses and can create a viewport re-request
        # loop. A genuine non-request prop refresh can still carry the previous
        # runtimeRequest value, so only that case is forced to structural.
        request_scoped_trigger = (
            _is_request_scoped_trigger(triggered_prop)
            or _is_request_scoped_trigger(effective_trigger_prop)
        )
        if not request_scoped_trigger:
            active_request_meta = {**(active_request_meta if isinstance(active_request_meta, dict) else {}), "intent": "structural"}
        viewport_table = request_payload.get("table") if isinstance(request_payload, dict) else None
        request_table = active_request_meta.get("table") if isinstance(active_request_meta, dict) else None
        resolved_table = table_name or request_table or viewport_table
        if not resolved_table:
            _debug_print(debug, "Missing table in request context; skipping update.")
            return _response_tuple(
                _build_runtime_response(
                    kind=request_kind,
                    request_id=request_id,
                    status="error",
                    payload={},
                    message="Missing table in request context.",
                ),
            )

        try:
            authorization = await _resolve_dash_principal(
                dataset_authorizer=dataset_authorizer,
                principal_getter=principal_getter,
                table=resolved_table,
                operation=_runtime_dataset_operation(request_kind),
                require_authorization=require_dataset_authorization,
            )
        except RuntimeDatasetAuthorizationError:
            return _response_tuple(
                _build_runtime_response(
                    kind=request_kind,
                    request_id=request_id,
                    status="error",
                    payload={},
                    table=resolved_table,
                    message="Dataset access is not authorized.",
                )
            )

        context = PivotRequestContext.from_frontend(
            table=resolved_table,
            trigger_prop=effective_trigger_prop,
            viewport=active_request_meta,
        )
        context.principal = authorization.principal
        context.accounting_account = account_for_principal(authorization.principal)
        context.row_scope = authorization.row_scope
        principal_session_id = _principal_session_id(authorization.principal)
        if principal_session_id:
            context.session_id = principal_session_id
        response_metadata.update(
            table=resolved_table,
            session_id=context.session_id,
            client_instance=context.client_instance,
            state_epoch=context.state_epoch,
            window_seq=context.window_seq,
        )
        # Runtime state_override is a snapshot attached to a specific runtimeRequest.
        # When a normal Dash prop (viewMode, reportDef, rowFields, etc.) triggers this
        # callback, reusing the previous runtimeRequest override can force the backend
        # to process stale mode/fields and leave the UI/data out of sync.
        request_state_override = (
            _extract_request_state_override(request_payload)
            if request_scoped_trigger
            else None
        )
        effective_row_fields = _state_override_value(request_state_override, "rowFields", row_fields or [], list)
        effective_col_fields = _state_override_value(request_state_override, "colFields", col_fields or [], list)
        effective_val_configs = _state_override_value(request_state_override, "valConfigs", val_configs or [], list)
        effective_filters = _state_override_value(request_state_override, "filters", filters or {}, dict)
        effective_custom_dimensions = _state_override_value(request_state_override, "customDimensions", custom_dimensions or [], list)
        effective_measure_axis = _state_override_value(request_state_override, "measureAxis", measure_axis or {}, dict)
        effective_sorting = _state_override_value(request_state_override, "sorting", sorting or [], list)
        effective_sort_options = _state_override_value(
            request_state_override,
            "sortOptions",
            sort_options or sort_options_default or {},
            dict,
        )
        effective_expanded = _state_override_value(request_state_override, "expanded", expanded, (dict, bool))
        effective_immersive_mode = _state_override_value(request_state_override, "immersiveMode", bool(immersive_mode), bool)
        effective_show_row_totals = _state_override_value(
            request_state_override,
            "showRowTotals",
            resolved_show_row_totals,
            bool,
        )
        effective_show_col_totals = _state_override_value(
            request_state_override,
            "showColTotals",
            resolved_show_col_totals,
            bool,
        )
        effective_show_subtotals = _state_override_value(
            request_state_override,
            "showSubtotals",
            resolved_show_subtotals,
            bool,
        )
        effective_group_allow_unbalanced = _state_override_value(
            request_state_override,
            "groupAllowUnbalanced",
            False,
            bool,
        )
        effective_unbalanced_values = _state_override_value(
            request_state_override,
            "unbalancedValues",
            None,
            list,
            allow_none=True,
        )
        effective_show_grand_total = _state_override_value(
            request_state_override,
            "showGrandTotal",
            None,
            bool,
            allow_none=True,
        )
        # Read layout_mode from payload — it is local frontend state (not a Dash prop),
        # so it can only arrive via the request payload.
        request_layout_mode = _normalize_request_layout_mode(
            request_payload.get("layout_mode") if isinstance(request_payload, dict) else None
        )
        effective_view_mode = _state_override_value(
            request_state_override,
            "viewMode",
            view_mode if isinstance(view_mode, str) else "pivot",
            str,
        )
        effective_detail_mode = _state_override_value(
            request_state_override,
            "detailMode",
            detail_mode if isinstance(detail_mode, str) else "none",
            str,
        )
        effective_tree_config = _state_override_value(
            request_state_override,
            "treeConfig",
            tree_config if isinstance(tree_config, dict) else None,
            dict,
            allow_none=True,
        )
        effective_detail_config = _state_override_value(
            request_state_override,
            "detailConfig",
            detail_config if isinstance(detail_config, dict) else None,
            dict,
            allow_none=True,
        )
        effective_report_def = _state_override_value(
            request_state_override,
            "reportDef",
            report_def if isinstance(report_def, dict) else None,
            dict,
            allow_none=True,
        )
        runtime_single_update = None
        runtime_batch_updates = []
        runtime_transaction_request = None
        if request_kind in {"update", "transaction"} and isinstance(request_payload, dict):
            if isinstance(request_payload.get("update"), dict):
                runtime_single_update = request_payload.get("update")
            elif request_payload.get("rowId") is not None and request_payload.get("colId") is not None:
                runtime_single_update = request_payload
            batch_source = request_payload.get("updates")
            if batch_source is None:
                batch_source = request_payload.get("cellUpdates")
            if isinstance(batch_source, list):
                runtime_batch_updates = [
                    update_payload
                    for update_payload in batch_source
                    if isinstance(update_payload, dict)
                ]
            transaction_markers = (
                request_kind == "transaction"
                or any(
                    marker in request_payload
                    for marker in ("add", "remove", "upsert", "operations", "refreshMode", "refresh_mode", "keyFields", "key_fields")
                )
            )
            if transaction_markers:
                runtime_transaction_request = request_payload
        state = PivotViewState(
            row_fields=effective_row_fields,
            col_fields=effective_col_fields,
            val_configs=effective_val_configs,
            filters=effective_filters,
            custom_dimensions=effective_custom_dimensions,
            measure_axis=effective_measure_axis,
            sorting=effective_sorting,
            sort_options=effective_sort_options,
            expanded=effective_expanded,
            immersive_mode=bool(effective_immersive_mode),
            show_row_totals=effective_show_row_totals,
            show_col_totals=effective_show_col_totals,
            show_subtotals=effective_show_subtotals,
            group_allow_unbalanced=effective_group_allow_unbalanced,
            unbalanced_values=effective_unbalanced_values,
            show_grand_total=effective_show_grand_total,
            layout_mode=request_layout_mode,
            cell_update=runtime_single_update or (cell_update if isinstance(cell_update, dict) else None),
            cell_updates=(
                runtime_batch_updates
                if runtime_batch_updates
                else [update_payload for update_payload in (cell_updates or []) if isinstance(update_payload, dict)]
            ),
            transaction_request=runtime_transaction_request,
            drill_through=request_payload if request_kind == "drill" and isinstance(request_payload, dict) else None,
            detail_request=request_payload if request_kind == "detail" and isinstance(request_payload, dict) else None,
            export_request=request_payload if request_kind == "export" and isinstance(request_payload, dict) else {},
            viewport=request_payload if isinstance(request_payload, dict) else {},
            chart_request=request_payload if request_kind == "chart" and isinstance(request_payload, dict) else {},
            view_mode=effective_view_mode,
            detail_mode=effective_detail_mode,
            tree_config=effective_tree_config,
            detail_config=effective_detail_config,
            report_def=effective_report_def,
        )
        state_built_at = time.perf_counter()

        _debug_print(
            debug,
            "[pivot-request]",
            {
                "trigger": triggered_prop,
                "request_kind": request_kind,
                "view_mode": state.view_mode,
                "table": context.table,
                "session_id": context.session_id,
                "client_instance": context.client_instance,
                "state_epoch": context.state_epoch,
                "window_seq": context.window_seq,
                "abort_generation": context.abort_generation,
                "intent": context.intent,
                "viewport_active": context.viewport_active,
                "start_row": context.start_row,
                "end_row": context.end_row,
                "col_start": context.col_start,
                "col_end": context.col_end,
                "needs_col_schema": context.needs_col_schema,
                "include_grand_total": context.include_grand_total,
                "chart_request": request_payload if request_kind == "chart" and isinstance(request_payload, dict) else None,
                "detail_request": request_payload if request_kind == "detail" and isinstance(request_payload, dict) else None,
                "row_fields": state.row_fields,
                "custom_dimensions": len(state.custom_dimensions or []),
                "sorting": state.sorting,
                "sort_options": state.sort_options,
                "sort_options_default_used": bool(
                    sort_options_default and not sort_options
                ),
            },
        )

        try:
            account_token = current_workload_account.set(context.accounting_account)
            try:
                service = runtime_service_getter()
                service_governor = getattr(service, "resource_governor", None)
                if service_governor is not None:
                    setattr(app, "_pivot_runtime_resource_governor", service_governor)
                process_async = getattr(service, "process_async", None)
                if callable(process_async):
                    result = await _await_if_needed(process_async(state, context))
                else:
                    result = await asyncio.to_thread(service.process, state, context)
            finally:
                current_workload_account.reset(account_token)
            service_finished_at = time.perf_counter()
        except ResourceExhaustedError:
            # The callback boundary also covers filter queries and payload
            # retention, and encodes every admission failure identically.
            raise
        except Exception as exc:  # pragma: no cover - defensive
            service_finished_at = time.perf_counter()
            _debug_print(debug, f"Error in pivot runtime service: {exc}")
            if debug:
                _debug_print(debug, traceback.format_exc())
            return _response_tuple(
                _build_runtime_response(
                    kind=request_kind,
                    request_id=request_id,
                    status="error",
                    payload={},
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    message=str(exc),
                    profile={
                        "callback": {
                            "totalMs": round((service_finished_at - callback_started_at) * 1000, 3),
                            "normalizeMs": round((state_built_at - callback_started_at) * 1000, 3),
                            "serviceMs": round((service_finished_at - state_built_at) * 1000, 3),
                        }
                    } if profiling_enabled else None,
                ),
            )

        callback_finished_at = time.perf_counter()
        merged_profile = _merge_profiles(
            result.profile,
            {
                "callback": {
                    "totalMs": round((callback_finished_at - callback_started_at) * 1000, 3),
                    "normalizeMs": round((state_built_at - callback_started_at) * 1000, 3),
                    "serviceMs": round((service_finished_at - state_built_at) * 1000, 3),
                    "responseBuildMs": round((callback_finished_at - service_finished_at) * 1000, 3),
                }
            } if profiling_enabled else None,
        )

        if debug:
            data_rows = result.data or []
            first_row = data_rows[0] if data_rows and isinstance(data_rows[0], dict) else {}
            first_row_keys = list(first_row.keys())[:12] if first_row else []
            columns_sample = []
            col_schema_total = None
            col_schema_sample = []
            if isinstance(result.columns, list):
                for col in result.columns[:8]:
                    if isinstance(col, dict):
                        columns_sample.append(col.get("id"))
                    else:  # pragma: no cover - defensive
                        columns_sample.append(str(col))
            if isinstance(result.col_schema, dict):
                col_schema_total = result.col_schema.get("total_center_cols")
                for item in (result.col_schema.get("columns") or [])[:8]:
                    if isinstance(item, dict):
                        col_schema_sample.append(item.get("id"))
            _debug_print(
                debug,
                "[pivot-response]",
                {
                    "status": result.status,
                    "session_id": context.session_id,
                    "client_instance": context.client_instance,
                    "state_epoch": context.state_epoch,
                    "window_seq": context.window_seq,
                    "intent": context.intent,
                    "original_intent": context.original_intent,
                    "start_row": context.start_row,
                    "end_row": context.end_row,
                    "col_start": context.col_start,
                    "col_end": context.col_end,
                    "needs_col_schema": context.needs_col_schema,
                    "include_grand_total": context.include_grand_total,
                    "rows": len(data_rows),
                    "total_rows": result.total_rows,
                    "data_offset": result.data_offset,
                    "data_version": result.data_version,
                    "columns_emitted": result.columns is not None,
                    "columns_count": len(result.columns or []),
                    "columns_sample": columns_sample,
                    "col_schema_total": col_schema_total,
                    "col_schema_sample": col_schema_sample,
                    "first_row_path": first_row.get("_path") if first_row else None,
                    "first_row_keys": first_row_keys,
                    "message": result.message,
                },
            )

        if result.status == "stale":
            return _response_tuple(
                _build_runtime_response(
                    kind=request_kind,
                    request_id=request_id,
                    status="stale",
                    payload={},
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    profile=merged_profile,
                ),
            )

        if result.status == "layout_required":
            return _response_tuple(
                _build_runtime_response(
                    kind=request_kind,
                    request_id=request_id,
                    status="layout_required",
                    payload={},
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    message=result.message,
                    profile=merged_profile,
                ),
            )

        if result.status == "drillthrough":
            return _response_tuple(
                _build_runtime_response(
                    kind="drill",
                    request_id=request_id,
                    status="drillthrough",
                    payload=result.drill_payload or {"rows": result.drill_records or []},
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    profile=merged_profile,
                ),
                (result.drill_records or []),
            )

        if result.status == "detail_data":
            return _response_tuple(
                _build_runtime_response(
                    kind="detail",
                    request_id=request_id,
                    status="detail_data",
                    payload=result.detail_payload or {},
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    profile=merged_profile,
                ),
            )

        if result.status == "chart_data":
            return _response_tuple(
                _build_runtime_response(
                    kind="chart",
                    request_id=request_id,
                    status="chart_data",
                    payload=result.chart_data or {},
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    profile=merged_profile,
                ),
            )

        if result.status == "export":
            account_token = current_workload_account.set(context.accounting_account)
            try:
                export_payload = _externalize_export_payload(
                    app,
                    result.export_payload or {},
                    request_id=request_id,
                    context=context,
                    payload_subject=payload_subject,
                )
            finally:
                current_workload_account.reset(account_token)
            return _response_tuple(
                _build_runtime_response(
                    kind="export",
                    request_id=request_id,
                    status="ok",
                    payload=export_payload,
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    profile=merged_profile,
                ),
            )

        if result.status == "data":
            payload_build_started_at = time.perf_counter()
            columns_out = result.columns if result.columns is not None else no_update
            data_out = list(result.data or [])
            if result.color_scale_stats is not None:
                # Prepend a sentinel row the frontend strips before rendering
                data_out = [{"_path": "__color_scale_stats__", "_colorScaleStats": result.color_scale_stats}] + data_out
            data_payload = {
                "data": data_out,
                "rowCount": result.total_rows if result.total_rows is not None else 0,
                "columns": columns_out if columns_out is not no_update else None,
                "colSchema": result.col_schema,
                "layoutRevision": result.layout_revision,
                "dataOffset": result.data_offset,
                "dataVersion": result.data_version,
                "transaction": result.transaction_result,
                "editOverlay": result.edit_overlay,
                "formulaErrors": result.formula_errors or None,
                **(
                    {"availableFields": result.available_fields}
                    if result.available_fields is not None
                    else {}
                ),
            }
            payload_profile: Optional[Dict[str, Any]] = {} if profiling_enabled else None
            account_token = current_workload_account.set(context.accounting_account)
            try:
                data_payload = _externalize_data_payload_if_needed(
                    app,
                    data_payload,
                    request_id=request_id,
                    context=context,
                    payload_subject=payload_subject,
                    profile_sink=payload_profile,
                )
            finally:
                current_workload_account.reset(account_token)
            if profiling_enabled:
                payload_build_finished_at = time.perf_counter()
                if payload_profile:
                    merged_profile["payload"] = payload_profile
                callback_profile = merged_profile.setdefault("callback", {})
                callback_profile["payloadBuildMs"] = round(
                    (payload_build_finished_at - payload_build_started_at) * 1000,
                    3,
                )
                callback_profile["responseBuildMs"] = round(
                    (payload_build_finished_at - service_finished_at) * 1000,
                    3,
                )
                callback_profile["totalMs"] = round(
                    (payload_build_finished_at - callback_started_at) * 1000,
                    3,
                )
            return _response_tuple(
                _build_runtime_response(
                    kind="transaction" if request_kind == "transaction" and result.transaction_result else "data",
                    request_id=request_id,
                    status="data",
                    payload=data_payload,
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    profile=merged_profile,
                ),
            )

        if result.status == "transaction_applied":
            return _response_tuple(
                _build_runtime_response(
                    kind="transaction",
                    request_id=request_id,
                    status="transaction_applied",
                    payload={
                        "transaction": result.transaction_result or {},
                    },
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    profile=merged_profile,
                ),
            )

        if result.status == "patched":
            return _response_tuple(
                _build_runtime_response(
                    kind="transaction",
                    request_id=request_id,
                    status="patched",
                    payload={
                        "patch": result.patch_payload or {},
                        "dataOffset": result.data_offset,
                        "dataVersion": result.data_version,
                        "transaction": result.transaction_result or {},
                        "editOverlay": result.edit_overlay,
                    },
                    table=resolved_table,
                    session_id=context.session_id,
                    client_instance=context.client_instance,
                    state_epoch=context.state_epoch,
                    window_seq=context.window_seq,
                    profile=merged_profile,
                ),
            )

        if result.message:
            _debug_print(debug, f"Error in pivot engine: {result.message}")
        return _response_tuple(
            _build_runtime_response(
                kind=request_kind,
                request_id=request_id,
                status="error",
                payload={
                    **(result.export_payload or {} if request_kind == "export" else {}),
                    **({"code": result.error_code} if result.error_code else {}),
                },
                table=resolved_table,
                session_id=context.session_id,
                client_instance=context.client_instance,
                state_epoch=context.state_epoch,
                window_seq=context.window_seq,
                message=result.message,
                profile=merged_profile,
            ),
        )

    async def _update_with_resource_errors(*callback_values):
        response_metadata = {}
        try:
            return await _update_pivot_table_async(
                *callback_values, response_metadata=response_metadata,
            )
        except ResourceExhaustedError as exc:
            response = build_resource_exhausted_response(
                exc, kind=response_metadata["kind"], request_id=response_metadata["request_id"],
            )
            return _response_tuple(_build_runtime_response(
                **response_metadata, status=response["status"], payload=response["payload"],
            ))

    if getattr(app, "_use_async", False):
        @app.callback(*callback_args)
        async def _update_pivot_table(*callback_values):
            return await _update_with_resource_errors(*callback_values)
    else:
        @app.callback(*callback_args)
        def _update_pivot_table(*callback_values):
            return run_awaitable_sync(_update_with_resource_errors(*callback_values))

    registry.add(callback_key)
    return True


def register_dash_drill_modal_callback(
    app: Any,
    *,
    drill_store_id: Any,
    close_drill_id: Any,
    drill_modal_id: Any,
    drill_table_id: Any,
) -> bool:
    """
    Register drill modal callback for one pivot instance.

    Returns True when newly registered, False when already registered.
    """
    registry = _get_callback_registry(app)
    callback_key = (
        f"drill::{_normalize_id(drill_store_id)}::{_normalize_id(close_drill_id)}::"
        f"{_normalize_id(drill_modal_id)}::{_normalize_id(drill_table_id)}"
    )
    if callback_key in registry:
        return False

    _require_dash()

    @app.callback(
        Output(drill_modal_id, "style"),
        Output(drill_table_id, "data"),
        Output(drill_table_id, "columns"),
        Input(drill_store_id, "data"),
        Input(close_drill_id, "n_clicks"),
        prevent_initial_call=True,
    )
    def _toggle_drill_modal(drill_data, n_clicks):
        ctx = dash.callback_context
        if not ctx.triggered:
            return no_update

        trigger = ctx.triggered[0]["prop_id"]

        if trigger.endswith(".n_clicks"):
            return {"display": "none"}, [], []

        if drill_data:
            columns = [{"name": key, "id": key} for key in drill_data[0].keys()] if drill_data else []
            return {
                "display": "block",
                "position": "fixed",
                "zIndex": 10002,
                "left": 0,
                "top": 0,
                "width": "100%",
                "height": "100%",
                "backgroundColor": "rgba(0,0,0,0.5)",
            }, drill_data, columns

        return {"display": "none"}, [], []

    registry.add(callback_key)
    return True


def register_dash_callbacks_for_instances(
    app: Any,
    runtime_service_getter: Callable[[], Any],
    instances: Iterable[DashPivotInstanceConfig],
    *,
    debug: bool = False,
) -> Dict[str, bool]:
    """
    Register callbacks for multiple instances.

    Returns a dict of normalized pivot id -> registration status for transport callback.
    """
    status: Dict[str, bool] = {}
    for instance in instances:
        registered = register_dash_pivot_transport_callback(
            app,
            runtime_service_getter,
            pivot_id=instance.pivot_id,
            drill_store_id=instance.drill_store_id,
            debug=debug,
        )
        status[_normalize_id(instance.pivot_id)] = registered

        if (
            instance.drill_modal_id is not None
            and instance.drill_table_id is not None
            and instance.close_drill_id is not None
        ):
            register_dash_drill_modal_callback(
                app,
                drill_store_id=instance.drill_store_id,
                close_drill_id=instance.close_drill_id,
                drill_modal_id=instance.drill_modal_id,
                drill_table_id=instance.drill_table_id,
            )
    return status
