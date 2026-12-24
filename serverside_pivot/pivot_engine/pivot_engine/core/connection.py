"""Who may use a DuckDB or PostgreSQL backend's native connection, and when.

An Ibis DuckDB backend owns one native connection (``backend.con``). It holds one
transaction and one pending result, so two threads using it at once corrupt each
other: a lost edit, an aborted transaction for every later caller, or a process
frozen inside the driver. Nothing in the package may touch it except through here
(``tests/core/test_connection_ownership.py`` checks the source):

* :func:`exclusive` owns the native connection for a write, a transaction or
  session-local state (temporary tables). A transaction holds it until it ends.
* :func:`session` gives a read its own cursor. Cursors share the database but not
  the connection, so reads and lookups never wait for a load or an edit.
* :func:`read` and :func:`lookup` are the two common reads. A thread that owns the
  connection reads through it, so a transaction sees its own writes.

Lock order: an owner must not wait for a table, store or catalog build lock. Run
cache invalidation after releasing the connection.

PostgreSQL has no cursors that read beside a transaction: one psycopg connection has
one transaction, and savepoints opened by two threads end in the wrong order. Reads,
lookups and writes therefore take turns on it. :func:`once_more` handles a connection
that the server closed (``core.postgres``).

Other backends keep their driver's own rules; these helpers pass them through.
"""

from __future__ import annotations

import threading
import weakref
from contextlib import contextmanager
from typing import Any, Callable, Iterator

from .literals import exact_decimals
from .postgres import ConnectionLostError, is_postgres, lost, reopen, to_arrow
from .results import ExactArrowData

__all__ = ["base_lookup", "exclusive", "lookup", "once_more", "prepare", "read", "read_batches",
           "session"]

_OWNER_ATTR = "_pivot_connection_owner"
_CREATE_LOCK = threading.Lock()


class _Owner:
    """A re-entrant lock that can say whether the calling thread holds it."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._depth = 0
        self._thread = 0

    def held(self) -> bool:
        return self._depth > 0 and self._thread == threading.get_ident()

    def nested(self) -> bool:
        return self._depth > 1

    def __enter__(self) -> None:
        self._lock.acquire()
        self._thread = threading.get_ident()
        self._depth += 1

    def __exit__(self, *_exc: object) -> None:
        self._depth -= 1
        self._lock.release()


def _is_duckdb(backend: Any) -> bool:
    return getattr(backend, "name", None) == "duckdb" and callable(
        getattr(getattr(backend, "con", None), "cursor", None))


def _owner(backend: Any) -> _Owner:
    # An attribute, not a mapping: Ibis compares in-memory backends by parameters, so two different
    # databases are equal as dictionary keys.
    owner = getattr(backend, _OWNER_ATTR, None)
    if owner is None:
        with _CREATE_LOCK:
            owner = getattr(backend, _OWNER_ATTR, None)
            if owner is None:
                owner = _Owner()
                object.__setattr__(backend, _OWNER_ATTR, owner)
    return owner


@contextmanager
def exclusive(backend: Any) -> Iterator[None]:
    """Own ``backend``'s native connection (re-entrant)."""
    if not _is_duckdb(backend) and not is_postgres(backend):
        yield
        return
    with _owner(backend):
        yield


def once_more(backend: Any, statement: Callable[[], Any]) -> Any:
    """Run a statement that changes nothing (a read, or the ``BEGIN`` of a write) on the connection this thread
    owns. If the server had closed the connection, run it once more on a new one, when there may be one."""
    if not is_postgres(backend):
        return statement()
    # Inside a transaction the earlier statements are lost with the connection: the caller must know.
    alone = not _owner(backend).nested() and backend.con.info.transaction_status.name in {"IDLE", "UNKNOWN"}
    try:
        return statement()
    except Exception as exc:
        if not lost(backend):
            raise
        if not alone or not reopen(backend):
            raise ConnectionLostError() from exc
    return statement()


@contextmanager
def session(backend: Any) -> Iterator[Any]:
    """A view of a DuckDB ``backend`` on its own cursor, closed on exit. Never keep it or its results."""
    from .authority.scope import connection_guard

    cursor = backend.con.cursor()
    try:
        view = object.__new__(type(backend))
        guarded = {"table", "sql", "raw_sql"}
        view.__dict__.update({k: v for k, v in backend.__dict__.items()
                              if k not in guarded and not k.startswith("_pivot_")})
        view.con = cursor
        # Registered in-memory tables belong to one connection, and go with this cursor.
        view._memtables = weakref.WeakSet()
        view._make_memtable_finalizer = lambda _name: None
        guard = connection_guard(backend)
        if guard is not None:
            guard.cover(view)
        yield view
    finally:
        cursor.close()


def _catalog_errors() -> tuple[type[BaseException], ...]:
    import duckdb
    from ibis.common.exceptions import TableNotFound

    return (duckdb.CatalogException, TableNotFound)


def read(expr: Any, method: str = "to_pyarrow") -> Any:
    """``expr.to_pyarrow()`` (or ``execute``) without sharing the native connection."""
    with exact_decimals():
        return _read(expr, method)


def _read(expr: Any, method: str) -> Any:
    try:
        backend = expr._find_backend()
    except Exception:  # noqa: BLE001 - no single backend (in-memory tables only): Ibis decides
        backend = None
    if is_postgres(backend):
        with exclusive(backend):
            return once_more(backend, lambda: to_arrow(backend, expr) if method == "to_pyarrow"
                             else getattr(expr, method)())
    if not _is_duckdb(backend):
        return getattr(expr, method)()
    if not _owner(backend).held():
        try:
            with session(backend) as view:
                return _run(view, expr, method)
        except _catalog_errors():
            pass  # a temporary table lives on the native connection only
    with exclusive(backend):
        return _run(backend, expr, method)


def _run(backend: Any, expr: Any, method: str) -> Any:
    if method != "to_pyarrow":
        return getattr(backend, method)(expr)
    # What Ibis's own ``to_pyarrow`` does, except that an integer sum may be wider than its declared type.
    relation = backend._to_duckdb_relation(expr)
    return expr.__pyarrow_result__(relation.to_arrow_table(), data_mapper=ExactArrowData)


@contextmanager
def read_batches(backend: Any, expr: Any, chunk_size: int) -> Iterator[Any]:
    """Keep a DuckDB stream on the cursor that owns its data until closed."""
    if not _owner(backend).held():
        with session(backend) as view:
            try:
                with exact_decimals():
                    reader = view.to_pyarrow_batches(expr, chunk_size=chunk_size)
            except _catalog_errors():
                pass  # A temporary table needs the native connection.
            else:
                # Never replay a partially consumed stream on a consumer error.
                with reader:
                    yield reader
                return
    with exclusive(backend):
        with exact_decimals():
            reader = backend.to_pyarrow_batches(expr, chunk_size=chunk_size)
        with reader:
            yield reader


def lookup(backend: Any, name: str, **location: Any) -> Any:
    """``backend.table(name)`` without sharing the native connection; the row scope applies as it does there."""
    from .authority.scope import apply_scope, connection_guard

    guard = connection_guard(backend)
    relation = base_lookup(backend, name, **location)
    return relation if guard is None else apply_scope(name, relation, protected=guard.protected)


def base_lookup(backend: Any, name: str, **location: Any) -> Any:
    """The relation before its row scope. For the table catalog only, which caches it and applies the scope."""
    from .authority.scope import connection_guard

    guard = connection_guard(backend)
    native = guard.raw_table if guard is not None else backend.table
    if is_postgres(backend):
        with exclusive(backend):
            return once_more(backend, lambda: native(name, **location))
    if not _is_duckdb(backend):
        return native(name, **location)
    if not _owner(backend).held():
        try:
            with session(backend) as view:
                return view.table(name, **location).op().copy(source=backend).to_expr()
        except _catalog_errors():
            pass  # temporary, or being replaced by a load: the owner's view is the settled one
    with exclusive(backend):
        return native(name, **location)


def prepare(backend: Any, expr: Any) -> None:
    """Register what a statement on its own cursor needs from the native connection.

    Only Python functions live there: builtin markers (``__pivot_bind``) need no registration, and a
    cursor registers its own in-memory tables. A statement without functions never waits for an owner.
    """
    if not _is_duckdb(backend):
        with exclusive(backend):
            backend._run_pre_execute_hooks(expr)
        return
    from ibis.expr.operations import ScalarUDF

    if any(udf.__input_type__.name.lower() != "builtin" for udf in expr.op().find(ScalarUDF)):
        with exclusive(backend):
            backend._register_udfs(expr)
