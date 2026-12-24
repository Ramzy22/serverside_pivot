"""AG Grid SSRM endpoints over the runtime (docs/architecture/AG_GRID_SSRM.md).

Every request takes the same path as the product's own reads:

1. dataset authorization for ``read`` → the server-issued row grant;
2. dataset parameters bound into that grant (``PivotRuntimeService.bind_dataset_parameters``);
3. the grant active on dataset access for the whole request (``scoped_execution``), plus the same explicit
   row-security predicates ``apply_rls_to_spec`` adds; a client filter on a protected field is dropped and a
   security predicate the adapter cannot express fails the request (never a looser read);
4. admission, deadline and cancellation through the runtime lifecycle (``ResourceKind.QUERY``);
5. the core read under the controller's table lock (``run_core_read``).
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Callable, Dict, Mapping, Optional, Tuple, cast

from ..core.ir import IRValidationError
from ..resource_governor import ResourceKind, account_for_principal
from ..transport.ssrm import Security, SsrmOptions, SsrmRequestError, read_filter_values, read_rows
from .dataset_authorization import RuntimeDatasetAuthorizer
from .models import PivotRequestContext

__all__ = ["SsrmRuntimeService", "register_ssrm_api"]


class SsrmRuntimeService:
    def __init__(self, runtime_service_getter: Callable[[], Any], *,
                 dataset_authorizer: Optional[RuntimeDatasetAuthorizer] = None,
                 options: SsrmOptions = SsrmOptions()) -> None:
        self._runtime_service_getter = runtime_service_getter
        # An omitted dataset policy is deny-by-default, as for the V1 gateway.
        self.dataset_authorizer = dataset_authorizer or RuntimeDatasetAuthorizer()
        self.options = options

    # ------------------------------------------------------------------ request setup

    def _context(self, table: str, request: Mapping[str, Any], principal: Any) -> PivotRequestContext:
        if not isinstance(table, str) or not table.strip():
            raise SsrmRequestError("ssrm_invalid_request", "a dataset is required.")
        grant = self.dataset_authorizer.authorize(principal=principal, table=table, operation="read")
        context = PivotRequestContext(
            table=table, row_scope=grant, principal=principal,
            accounting_account=account_for_principal(principal),
            dataset_parameters=request.get("datasetParameters"),
        )
        service = self._runtime_service_getter()
        service._adapter_getter()  # the application's own code: its errors are not the request's
        try:
            return service.bind_dataset_parameters(context)
        except ValueError:
            raise SsrmRequestError("invalid_dataset_parameters", "Invalid dataset parameters.") from None

    @staticmethod
    def _security_of(principal: Any, grant: Any) -> Security:
        """The server-owned row predicates and the fields they protect, as ``apply_rls_to_spec`` derives them
        for the product's own reads.  A rule the core cannot express fails the request (never a looser read)."""

        def security(families: Mapping[str, str]) -> Tuple[Tuple[Any, ...], Tuple[str, ...]]:
            from ..security import apply_rls_to_spec
            from ..transport.core_bridge import _dimension_filter

            spec = SimpleNamespace(filters=[])
            user = principal if hasattr(principal, "attributes") else SimpleNamespace(attributes={})
            apply_rls_to_spec(cast(Any, spec), cast(Any, user), row_scope=grant)  # reads .filters/.attributes
            reasons: list = []
            predicates = tuple(_dimension_filter(f, families, reasons) for f in spec.filters)
            if reasons or any(p is None for p in predicates):
                raise SsrmRequestError("ssrm_row_security", "a row-security rule cannot be applied to this dataset.")
            return predicates, tuple(str(f["field"]) for f in spec.filters)

        return security

    async def _run(self, context: PivotRequestContext, read: Callable[[Callable[[str], Any]], Any]) -> Any:
        from ..core.authority.scope import connections_of, is_protecting, scoped_execution
        from ..transport.core_bridge import run_core_read

        service = self._runtime_service_getter()
        adapter = service._adapter_getter()
        controller = adapter.controller
        lifecycle = service._lifecycle
        connections = connections_of(adapter) if is_protecting(context.row_scope) else ()
        with scoped_execution(context.row_scope, connections=connections):
            return await lifecycle.run_backend_operation(
                context, "ssrm", lambda: run_core_read(controller, context.table, read),
                resource_kind=ResourceKind.QUERY,
                reservation_bytes=lifecycle.reservation_bytes(ResourceKind.QUERY),
            )

    # ------------------------------------------------------------------ endpoints

    async def rows(self, table: str, request: Mapping[str, Any], *, principal: Any) -> Dict[str, Any]:
        """``LoadSuccessParams`` for one ``IServerSideGetRowsRequest``."""
        if not isinstance(request, Mapping):
            raise SsrmRequestError("ssrm_invalid_request", "the request must be an object.")
        context = self._context(table, request, principal)
        security = self._security_of(principal, context.row_scope)
        controller = getattr(self._runtime_service_getter()._adapter_getter(), "controller", None)
        levels_for = getattr(controller, "viewport_levels", None)  # the level tier (an Oracle level store)
        return await self._guarded(self._run(context, lambda resolve: read_rows(
            request, resolve, dataset=table, security=security, options=self.options,
            level_store=levels_for if callable(levels_for) else None)))

    async def filter_values(self, table: str, request: Mapping[str, Any], *, principal: Any) -> Dict[str, Any]:
        """Set Filter values of one column under every other column's filter (AG Grid's ``values`` callback)."""
        if not isinstance(request, Mapping):
            raise SsrmRequestError("ssrm_invalid_request", "the request must be an object.")
        context = self._context(table, request, principal)
        security = self._security_of(principal, context.row_scope)
        return await self._guarded(self._run(context, lambda resolve: read_filter_values(
            request, resolve, dataset=table, security=security, options=self.options)))

    @staticmethod
    async def _guarded(awaitable: Any) -> Dict[str, Any]:
        from ..transport.core_bridge import CoreUnsupported

        try:
            result: Dict[str, Any] = await awaitable
            return result
        except IRValidationError as exc:
            raise SsrmRequestError("ssrm_invalid_query", str(exc)) from None
        except CoreUnsupported as exc:
            raise SsrmRequestError(exc.code, str(exc)) from None


def register_ssrm_api(app: Any, runtime_service_getter: Callable[[], Any], *, route_prefix: str = "/v1/ssrm",
                      current_user_dependency: Optional[Callable[..., Any]] = None,
                      dataset_authorizer: Optional[RuntimeDatasetAuthorizer] = None,
                      options: SsrmOptions = SsrmOptions()) -> SsrmRuntimeService:
    """Register ``POST {prefix}/{table}/rows`` and ``POST {prefix}/{table}/filter-values`` on a FastAPI app.

    The bodies are AG Grid's ``params.request`` (plus optional ``datasetParameters``) and
    ``{field, filterModel, search?, offset?, limit?}``.
    """
    try:
        from fastapi import APIRouter, Body, Depends
        from fastapi.responses import JSONResponse
    except ImportError as exc:  # pragma: no cover - optional API dependency
        raise RuntimeError("FastAPI support requires serverside-pivot[api].") from exc

    from ..core.authority.scope import ScopeError
    from ..core.postgres import ConnectionLostError
    from ..resource_governor import ResourceExhaustedError
    from ..security_events import log_authorization_denied
    from .dataset_authorization import RuntimeDatasetAuthorizationError
    from .resilience import CircuitBreakerOpen, PivotRequestTimeout

    if current_user_dependency is None:
        from ..security import get_current_user

        current_user_dependency = get_current_user
    service = SsrmRuntimeService(runtime_service_getter, dataset_authorizer=dataset_authorizer, options=options)
    router = APIRouter(prefix="/" + route_prefix.strip("/"), tags=["pivot-ssrm"])

    async def answer(call: Callable[[], Any], table: str, user: Any) -> Any:
        try:
            return await call()
        except RuntimeDatasetAuthorizationError as exc:
            return JSONResponse(status_code=403, content={"code": "authorization_denied", "message": str(exc)})
        except ScopeError:  # the grant cannot be applied, such as text for a number column; the detail is server-side
            log_authorization_denied(principal=user, table=table, operation="read", reason="row_scope_denied")
            return JSONResponse(status_code=403, content={
                "code": "authorization_denied", "message": "Row-level access is not authorized."})
        except SsrmRequestError as exc:
            return JSONResponse(status_code=422, content={"code": exc.code, "message": str(exc)})
        except ResourceExhaustedError as exc:
            return JSONResponse(status_code=503, content={"code": ResourceExhaustedError.code, "message": str(exc)})
        except (CircuitBreakerOpen, ConnectionLostError) as exc:  # the backend failed: retry later
            return JSONResponse(status_code=503, content={"code": "backend_unavailable", "message": str(exc)})
        except PivotRequestTimeout as exc:
            return JSONResponse(status_code=504, content={"code": PivotRequestTimeout.code, "message": str(exc)})

    @router.post("/{table}/rows")
    async def ssrm_rows(table: str, request: Any = Body(...), user: Any = Depends(current_user_dependency)):
        return await answer(lambda: service.rows(table, request, principal=user), table, user)

    @router.post("/{table}/filter-values")
    async def ssrm_filter_values(table: str, request: Any = Body(...), user: Any = Depends(current_user_dependency)):
        return await answer(lambda: service.filter_values(table, request, principal=user), table, user)

    app.include_router(router)
    return service
