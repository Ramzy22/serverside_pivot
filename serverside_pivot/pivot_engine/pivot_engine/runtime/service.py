"""Transport-agnostic runtime service for pivot requests."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from types import MappingProxyType
from typing import Any, Callable, Optional

from ..core.authority.scope import connections_of, current_scope, is_protecting, scoped_execution
from ..core.physical.capabilities import level_tables
from ..resource_governor import (
    ResourceGovernor,
    account_for_principal,
    current_workload_account,
    get_worker_resource_governor,
)
from ..transport.core_bridge import run_core_read

from .compatibility import RuntimeCompatibilityMixin
from .dataset_authorization import RowScopeGrant
from .models import PivotRequestContext, PivotServiceResponse, PivotViewState
from .resilience import CircuitBreaker
from .request_coordinator import RuntimeRequestCoordinator
from .session_gate import SessionRequestGate
from .distributed import RedisRuntimeState, distributed_runtime_from_env
from .detail_service import DetailRuntimeService
from .drill_service import RuntimeDrillService
from .export_service import RuntimeExportService
from .lifecycle import RuntimeRequestLifecycle
from .report_service import RuntimeReportService
from .request_factory import RuntimeRequestFactory
from .router import RuntimeRequestRouter
from .tree_service import TreeRuntimeService


class PivotRuntimeService(RuntimeCompatibilityMixin):
    """Executes pivot operations using generic state/context contracts."""

    def __init__(
        self,
        adapter_getter: Callable[[], Any],
        session_gate: Optional[SessionRequestGate] = None,
        debug: bool = False,
        request_timeout_seconds: Optional[float] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
        circuit_breaker_failures: int = 5,
        circuit_breaker_cooldown_seconds: float = 30.0,
        request_coordinator: Optional[RuntimeRequestCoordinator] = None,
        distributed_runtime: Optional[RedisRuntimeState] = None,
        resource_governor: Optional[ResourceGovernor] = None,
    ):
        # One service-scoped owner is shared by all sessions and transports in
        # this worker. Hosts may inject their worker governor explicitly.
        self.resource_governor = resource_governor or get_worker_resource_governor()
        try:
            from ..admin_api import register_resource_governor

            register_resource_governor(self.resource_governor)
        except (ImportError, AttributeError):
            # The core runtime remains usable in hosts that do not mount the
            # optional admin router.
            pass
        self.distributed_runtime = distributed_runtime or distributed_runtime_from_env()
        if request_coordinator is not None and session_gate is not None:
            if request_coordinator.session_gate is not session_gate:
                raise ValueError(
                    "request_coordinator and session_gate must use the same gate."
                )
        if request_coordinator is not None and session_gate is None:
            resolved_session_gate = request_coordinator.session_gate
        else:
            resolved_session_gate = session_gate or SessionRequestGate(
                runtime_state=self.distributed_runtime
            )
        if self.distributed_runtime is not None:
            gate_state = getattr(resolved_session_gate, "_runtime_state", None)
            if gate_state is not self.distributed_runtime:
                raise ValueError(
                    "Distributed runtime services require the coordinator to use "
                    "their shared Redis runtime state."
                )
        def checked_adapter_getter():
            adapter = adapter_getter()
            controller = getattr(adapter, "controller", None)
            bound_governor = getattr(controller, "resource_governor", None)
            if bound_governor is not None and bound_governor is not self.resource_governor:
                raise ValueError("Runtime controller must use its worker governor")
            return adapter

        self._adapter_getter = checked_adapter_getter
        self._lifecycle = RuntimeRequestLifecycle(
            resource_governor=self.resource_governor,
            session_gate=resolved_session_gate,
            request_coordinator=request_coordinator,
            request_timeout_seconds=request_timeout_seconds,
            circuit_breaker=circuit_breaker,
            circuit_breaker_failures=circuit_breaker_failures,
            circuit_breaker_cooldown_seconds=circuit_breaker_cooldown_seconds,
        )
        # Compatibility aliases for diagnostics and integrations. Lifecycle
        # mutation is owned by RuntimeRequestLifecycle.
        self._request_coordinator = self._lifecycle.coordinator
        self._request_timeout_seconds = self._lifecycle.request_timeout_seconds
        self._circuit_breaker = self._lifecycle.circuit_breaker
        self._debug = debug
        self._tree_service = TreeRuntimeService(debug=debug)
        self._detail_service = DetailRuntimeService(self._tree_service, debug=debug)
        self._report_service = RuntimeReportService()
        self._export_service = RuntimeExportService()
        self._drill_service = RuntimeDrillService()
        self._router = RuntimeRequestRouter(
            adapter_getter=self._adapter_getter,
            lifecycle=self._lifecycle,
            tree_service=self._tree_service,
            detail_service=self._detail_service,
            report_service=self._report_service,
            export_service=self._export_service,
            drill_service=self._drill_service,
            distributed_runtime=self.distributed_runtime,
            debug=debug,
        )

    async def process_async(
        self,
        state: PivotViewState,
        context: PivotRequestContext,
    ) -> PivotServiceResponse:
        """Process one pivot request and return a transport-neutral response."""
        trigger_kind = self._router.trigger_kind(state, context)
        editing = self._router.is_editing_command(state, trigger_kind)
        if self.distributed_runtime is not None and editing:
            return await self._router.process_async(state, context)
        if editing and self._dataset_parameters(context.table) is not None:
            return PivotServiceResponse(status="error", message="Dataset parameters are read-only.",
                                        error_code="dataset_parameters_read_only")
        try:
            context = self.bind_dataset_parameters(context)
        except ValueError:
            return PivotServiceResponse(status="error", message="Invalid dataset parameters.",
                                        error_code="invalid_dataset_parameters")
        return await self._router.process_async(state, context)

    def _dataset_parameters(self, table: str) -> Any:
        controller = getattr(self._adapter_getter(), "controller", None)
        lookup = getattr(getattr(controller, "catalog", None), "parameters_for", None)
        return lookup(table) if callable(lookup) else None

    def bind_dataset_parameters(self, context: PivotRequestContext) -> PivotRequestContext:
        """Bind ``context.dataset_parameters`` into the row grant, once per request.

        Every host entry point calls this before its first dataset read: the
        typed values become part of the grant's scope fingerprint, which keys
        every cache. A context whose grant is already bound is returned as is.
        Raises ``ValueError`` for values the dataset does not declare or accept.
        """
        if getattr(context.row_scope, "dataset_parameters", None) is not None:
            return context
        parameters = self._dataset_parameters(context.table)
        values = context.dataset_parameters
        if parameters is None:
            if values is not None and values != {}:
                raise ValueError("Invalid dataset parameters.")
            return context
        resolved = parameters.resolve(values)
        grant = context.row_scope or RowScopeGrant(context.table, context.session_id, MappingProxyType({}), "global")
        return replace(context, row_scope=grant.with_dataset_parameters(resolved))

    async def prewarm(
        self,
        dataset: str,
        view: PivotViewState,
        *,
        include_grand_total: bool = True,
        principal: Any = None,
        row_scope: RowScopeGrant | None = None,
    ) -> None:
        """Populate the worker's DuckDB level tables for a pivot view.

        Await this at startup or schedule it as a task in the host's event loop.
        Use the same view, total setting and server-issued grant as the real read.
        """
        if not isinstance(dataset, str) or not dataset.strip():
            raise ValueError("dataset must be a non-empty string")
        if view.view_mode != "pivot":
            raise ValueError("View prewarming requires pivot mode.")
        dataset = dataset.strip()
        if row_scope is None:
            row_scope = current_scope().grant_for(dataset)
        if row_scope is not None and row_scope.table != dataset:
            raise ValueError("The row grant must match the prewarm dataset.")

        adapter = self._adapter_getter()
        controller = getattr(adapter, "controller", None)
        if not level_tables(getattr(controller, "con", None)):
            raise ValueError("View prewarming requires writable in-process DuckDB level tables.")

        context = PivotRequestContext(
            table=dataset, viewport_active=True, end_row=0, col_end=0,
            needs_col_schema=True, include_grand_total=include_grand_total,
            accounting_account=(current_workload_account.get() if principal is None else account_for_principal(principal)),
        )
        request = RuntimeRequestFactory.build_request(view, context)
        expanded = RuntimeRequestFactory.parse_expanded_paths(view.expanded)

        async def warm_view() -> None:
            # An existing viewport entry can be returned before the adapter resolves the dataset.
            await run_core_read(controller, dataset, lambda resolve: resolve(dataset))
            await adapter.handle_virtual_scroll_request(
                request, 0, 0, expanded, user=principal, row_scope=row_scope,
                col_end=0, needs_col_schema=True, include_grand_total=include_grand_total,
                _allow_prefetch=False,
            )

        connections = connections_of(adapter) if is_protecting(row_scope) else ()
        with scoped_execution(row_scope, connections=connections):
            await self._lifecycle.run_backend_operation(context, "prewarm", warm_view)

    def process(
        self,
        state: PivotViewState,
        context: PivotRequestContext,
    ) -> PivotServiceResponse:
        """Sync wrapper for sync transports."""
        return asyncio.run(self.process_async(state, context))
