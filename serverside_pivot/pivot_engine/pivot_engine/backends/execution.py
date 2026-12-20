"""Statement-owned cancellation primitives for physical database leases."""

from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Literal, Optional


class DatabaseExecutionError(RuntimeError):
    """A database execution failed without exposing driver details to callers."""

    code = "database_execution_failed"

    def __init__(self, detail: Optional[str] = None) -> None:
        super().__init__(self.code)
        self.detail = detail


class QueryCancelledError(DatabaseExecutionError):
    """The active physical statement was cancelled by a client request."""

    code = "query_cancelled"


class QueryTimeoutError(DatabaseExecutionError):
    """The active physical statement exceeded its configured deadline."""

    code = "query_timeout"


class CancellationUnavailableError(DatabaseExecutionError):
    """The backend cannot make the requested database-level cancellation guarantee."""

    code = "cancellation_unavailable"


CancellationReason = Literal["client_cancelled", "query_timeout"]


def resolve_query_timeout_seconds(explicit: Optional[float] = None) -> Optional[float]:
    """Resolve an explicit or ``QUERY_TIMEOUT`` database deadline safely."""
    candidate: Any = explicit
    if candidate is None:
        candidate = os.environ.get("QUERY_TIMEOUT")
    if candidate is None or candidate == "":
        return None
    try:
        timeout_seconds = float(candidate)
    except (TypeError, ValueError) as exc:
        raise ValueError("QUERY_TIMEOUT must be a positive number of seconds.") from exc
    if timeout_seconds <= 0:
        raise ValueError("QUERY_TIMEOUT must be a positive number of seconds.")
    return timeout_seconds


class DatabaseExecution:
    """Own one statement's cancellation state and exact physical lease.

    A cancellation can arrive before the executor thread obtains its lease. In
    that case ``attach_lease`` applies the already-recorded cancellation to the
    newly leased cursor before it can be reused for normal work.
    """

    def __init__(self, query_id: str) -> None:
        self.query_id = str(query_id)
        self._lock = threading.RLock()
        self._completion = threading.Event()
        self._cancel_complete = threading.Event()
        self._cancel_complete.set()
        self._lease_released = False
        self._lease: Optional[Any] = None
        self._reason: Optional[CancellationReason] = None
        self._finished = False
        self._cancel_invoked = False
        self._cancel_succeeded = False
        self._cancel_error: Optional[BaseException] = None
        self._duckdb_done: threading.Event | None = None

    @property
    def reason(self) -> Optional[CancellationReason]:
        with self._lock:
            return self._reason

    @property
    def cancellation_requested(self) -> bool:
        return self.reason is not None

    @property
    def cancellation_succeeded(self) -> bool:
        with self._lock:
            return self._cancel_succeeded

    @property
    def cancel_error(self) -> Optional[BaseException]:
        with self._lock:
            return self._cancel_error

    @property
    def finished(self) -> bool:
        with self._lock:
            return self._finished

    def attach_lease(self, lease: Any) -> None:
        """Attach the physical statement lease and honour a pending cancel."""
        with self._lock:
            if self._lease is not None:
                raise RuntimeError("A database execution already owns a lease.")
            self._lease = lease
            cancellation = self._take_pending_cancellation_locked()
        if cancellation is not None:
            self._invoke_native_cancel(*cancellation)

    def request_cancel(self, reason: CancellationReason) -> bool:
        """Request one idempotent cancellation of this execution's exact lease."""
        if reason not in {"client_cancelled", "query_timeout"}:
            raise ValueError("Unsupported database cancellation reason.")
        with self._lock:
            if self._finished or self._lease_released or self._reason is not None:
                return False
            self._reason = reason
            cancellation = self._take_pending_cancellation_locked()
        if cancellation is not None:
            self._invoke_native_cancel(*cancellation)
        return True

    @contextmanager
    def duckdb_statement(self) -> Iterator[None]:
        """Cover native startup through fetch, excluding lease cleanup.

        DuckDB can clear a pre-start interrupt when execute begins. Keep
        delivering the same request until this statement leaves the driver.
        """
        done = threading.Event()
        with self._lock:
            if self._reason == "query_timeout":
                raise QueryTimeoutError()
            if self._reason is not None:
                raise QueryCancelledError()
            self._duckdb_done = done
        try:
            yield
        finally:
            with self._lock:
                done.set()
            self._cancel_complete.wait()

    def release_lease(self) -> None:
        """Revoke cancellation and drain any selected callback before pool handoff."""
        with self._lock:
            self._lease_released = True
        self._cancel_complete.wait()
        with self._lock:
            self._lease = None

    def finish(self) -> None:
        """Acknowledge worker cleanup after it returned or retired its lease."""
        with self._lock:
            self._finished = True
            self._completion.set()

    def wait_for_completion(self, timeout: Optional[float] = None) -> bool:
        """Wait until the worker has returned or discarded the statement lease."""
        return self._completion.wait(timeout)

    def _take_pending_cancellation_locked(self) -> Optional[tuple[Any, Any]]:
        if (
            self._reason is None
            or self._lease is None
            or self._cancel_invoked
            or (self._duckdb_done is not None and self._duckdb_done.is_set())
        ):
            return None
        self._cancel_invoked = True
        self._cancel_complete.clear()
        cancel = getattr(self._lease, "interrupt", None)
        if not callable(cancel):
            cancel = getattr(self._lease, "cancel", None)
        return self._lease, cancel

    def _invoke_native_cancel(self, _lease: Any, cancel: Any) -> None:
        retrying = False
        try:
            if not callable(cancel):
                with self._lock:
                    self._cancel_error = CancellationUnavailableError()
                return
            try:
                cancel()
                with self._lock:
                    # A retry worker may finish before Thread.start returns.
                    # Publish the outcome before it can acknowledge cleanup.
                    self._cancel_succeeded = True
                    done = self._duckdb_done
                if done is not None and not done.is_set():
                    # Never block the cancelling event loop on a native query.
                    threading.Thread(
                        target=self._retry_duckdb_interrupt, args=(done, cancel),
                        name="duckdb-interrupt", daemon=True,
                    ).start()
                    retrying = True
            except BaseException as exc:  # The worker owns safe lease retirement.
                with self._lock:
                    self._cancel_error = exc
                    self._cancel_succeeded = False
        finally:
            if not retrying:
                self._cancel_complete.set()

    def _retry_duckdb_interrupt(self, done: threading.Event, interrupt: Any) -> None:
        try:
            while not done.wait(0.01):
                interrupt()
        except BaseException as exc:
            with self._lock:
                self._cancel_error = exc
                self._cancel_succeeded = False
        finally:
            self._cancel_complete.set()


class RequestExecution:
    """Cancellation for one request that runs several statements in sequence.

    A cancel interrupts the statement running now (through its
    ``DatabaseExecution`` lease) and refuses every later statement, so a
    cancelled or timed-out request stops at the database instead of running
    its remaining statements.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._reason: Optional[CancellationReason] = None
        self._current: Optional[DatabaseExecution] = None

    def begin(self, execution: DatabaseExecution) -> None:
        with self._lock:
            reason = self._reason
            if reason is None:
                self._current = execution
        if reason == "query_timeout":
            raise QueryTimeoutError()
        if reason is not None:
            raise QueryCancelledError()

    def end(self, execution: DatabaseExecution) -> None:
        with self._lock:
            if self._current is execution:
                self._current = None

    def request_cancel(self, reason: CancellationReason) -> bool:
        """Cancel once: the running statement, then every statement after it."""
        if reason not in {"client_cancelled", "query_timeout"}:
            raise ValueError("Unsupported database cancellation reason.")
        with self._lock:
            if self._reason is not None:
                return False
            self._reason = reason
            current = self._current
        if current is not None:
            current.request_cancel(reason)
        return True


async def await_native_cleanup(worker: Any, timeout: float) -> None:
    """Keep the caller's reservation until the physical worker has exited."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    timed_out = False
    while not worker.done():
        try:
            remaining = None if timed_out else max(0, deadline - loop.time())
            await asyncio.wait_for(asyncio.shield(worker), timeout=remaining)
        except asyncio.CancelledError:
            # Repeated caller cancellations cannot interrupt physical cleanup.
            continue
        except asyncio.TimeoutError:
            timed_out = True
        except DatabaseExecutionError:
            break
    error = None if worker.cancelled() else worker.exception()
    if timed_out:
        raise DatabaseExecutionError("database cleanup acknowledgement timed out")
    if error is not None and not isinstance(error, DatabaseExecutionError):
        raise error
