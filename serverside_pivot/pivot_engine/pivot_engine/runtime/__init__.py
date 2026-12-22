"""Transport-agnostic runtime API for multi-instance pivot serving.

``__all__`` is the public API (docs/PUBLIC_API.md). The submodules are private.
"""

from .dash_callbacks import (
    DashPivotInstanceConfig,
    register_dash_callbacks_for_instances,
    register_dash_drill_modal_callback,
    register_dash_pivot_transport_callback,
)
from .models import PivotRequestContext, PivotServiceResponse, PivotViewState, safe_int
from .contracts import (
    RUNTIME_PROTOCOL_NAME,
    RUNTIME_SCHEMA_VERSION,
    RuntimeContractError,
    validate_runtime_request_v1,
    validate_runtime_response_v1,
)
from .resilience import CircuitBreaker, CircuitBreakerOpen, PivotRequestTimeout
from .request_coordinator import RuntimeRequestCoordinator
from .lifecycle import RuntimeRequestLifecycle
from .service import PivotRuntimeService
from .session_gate import SessionRequestGate
from .router import DistributedEditingUnavailable
from .distributed import (
    DistributedRuntimeConfigurationError,
    DistributedRuntimeSettings,
    DistributedRuntimeUnavailable,
    RedisRuntimeState,
    distributed_runtime_from_env,
)
from .http_transport import RuntimeHttpGateway, register_runtime_http_transport
from .ssrm_service import SsrmRuntimeService, register_ssrm_api
from ..transport.ssrm import SsrmOptions
from .mutation_authorization import (
    MutationGrant,
    MutationTableAccess,
    RuntimeMutationAuthorizationError,
    RuntimeMutationAuthorizer,
)
from .dataset_authorization import (
    DatasetTableAccess,
    RowScopeAuthorizationError,
    RowScopeGrant,
    RowSecurityPolicy,
    RuntimeDatasetAuthorizationError,
    RuntimeDatasetAuthorizer,
)
from ..production_security import (
    InMemoryFixedWindowRateLimiter,
    ProductionSecuritySettings,
    RedisFixedWindowRateLimiter,
    install_asgi_security,
    install_flask_security,
)

__all__ = [
    "SsrmOptions",
    "DashPivotInstanceConfig",
    "PivotRequestContext",
    "PivotServiceResponse",
    "PivotViewState",
    "PivotRuntimeService",
    "RuntimeRequestCoordinator",
    "RuntimeRequestLifecycle",
    "CircuitBreaker",
    "CircuitBreakerOpen",
    "PivotRequestTimeout",
    "SessionRequestGate",
    "DistributedEditingUnavailable",
    "DistributedRuntimeConfigurationError",
    "DistributedRuntimeSettings",
    "DistributedRuntimeUnavailable",
    "RedisRuntimeState",
    "distributed_runtime_from_env",
    "register_dash_callbacks_for_instances",
    "register_dash_drill_modal_callback",
    "register_dash_pivot_transport_callback",
    "safe_int",
    "RUNTIME_SCHEMA_VERSION",
    "RUNTIME_PROTOCOL_NAME",
    "RuntimeContractError",
    "RuntimeHttpGateway",
    "validate_runtime_request_v1",
    "validate_runtime_response_v1",
    "register_runtime_http_transport",
    "SsrmRuntimeService",
    "register_ssrm_api",
    "MutationGrant",
    "MutationTableAccess",
    "RuntimeMutationAuthorizationError",
    "RuntimeMutationAuthorizer",
    "DatasetTableAccess",
    "RowScopeAuthorizationError",
    "RowScopeGrant",
    "RowSecurityPolicy",
    "RuntimeDatasetAuthorizationError",
    "RuntimeDatasetAuthorizer",
    "InMemoryFixedWindowRateLimiter",
    "ProductionSecuritySettings",
    "RedisFixedWindowRateLimiter",
    "install_asgi_security",
    "install_flask_security",
]
