"""
pivot_engine package - enhanced with scalable capabilities

Exposes the pivot controller (``ScalablePivotController``; ``PivotController`` is
the same class under its historical name) and the edges built on it.

``__all__`` is the public API (docs/PUBLIC_API.md). Modules it does not list are private.
"""
from .scalable_pivot_controller import ScalablePivotController

PivotController = ScalablePivotController

from .tanstack_adapter import TanStackPivotAdapter, create_tanstack_adapter
from .types.tanstack import TanStackOperation, TanStackRequest
from .dash_integration import register_pivot_app
from .client_mode import (
    configure_pivot_execution,
    resolve_client_engine_kind,
    resolve_execution_mode,
)
from .runtime import (
    DashPivotInstanceConfig,
    PivotRequestContext,
    PivotRuntimeService,
    PivotServiceResponse,
    PivotViewState,
    RuntimeDatasetAuthorizer,
    RuntimeDatasetAuthorizationError,
    RuntimeMutationAuthorizer,
    RuntimeHttpGateway,
    SessionRequestGate,
    SsrmOptions,
    register_dash_callbacks_for_instances,
    register_dash_drill_modal_callback,
    register_dash_pivot_transport_callback,
    register_runtime_http_transport,
    register_ssrm_api,
)

__all__ = [
    "register_pivot_app",
    "PivotController",
    "ScalablePivotController",
    "create_tanstack_adapter",
    "TanStackRequest",
    "TanStackOperation",
    "TanStackPivotAdapter",
    "PivotRequestContext",
    "PivotRuntimeService",
    "PivotServiceResponse",
    "PivotViewState",
    "RuntimeDatasetAuthorizer",
    "RuntimeDatasetAuthorizationError",
    "RuntimeMutationAuthorizer",
    "RuntimeHttpGateway",
    "SessionRequestGate",
    "DashPivotInstanceConfig",
    "register_dash_pivot_transport_callback",
    "register_dash_drill_modal_callback",
    "register_dash_callbacks_for_instances",
    "register_runtime_http_transport",
    "register_ssrm_api",
    "SsrmOptions",
    "resolve_execution_mode",
    "resolve_client_engine_kind",
    "configure_pivot_execution",
]
