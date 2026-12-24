"""
IbisBackend - database-agnostic backend for any Ibis-supported database.

Features:
- Ibis query execution (SQL injection safe)
- Arrow table output for zero-copy data transfer
- Connection pooling
- Query timeout and cancellation
- Performance metrics
- Database-agnostic operations and cloud capability descriptors
"""

from typing import Any, Callable, List, Dict, Optional, Union
import asyncio
import itertools
import os
import threading
import time
from contextlib import contextmanager

try:
    import ibis
except ImportError:
    ibis = None

try:
    import pyarrow as pa
except ImportError:
    pa = None

from pivot_engine.util.sql_builder import quote_ident
from pivot_engine.backends.capabilities import (
    BackendCapabilities,
    resolve_backend_capabilities,
)
from pivot_engine.backends.duckdb_backend import (
    ConnectionPool,
    _fetch_arrow_table,
    _resolve_duckdb_memory_limit,
    _validate_duckdb_memory_envelope,
    _validate_duckdb_threads,
)
from pivot_engine.resource_governor import ResourceLimits
from ..core.authority.scope import run_in_executor_scoped
from ..core.connection import exclusive, lookup, once_more, prepare, read, read_batches
from ..core.exec import compiled_sql
from ..core.postgres import is_postgres, reopenable, statement_timed_out
from ..core.results import ExactArrowData
from pivot_engine.backends.execution import (
    CancellationUnavailableError,
    DatabaseExecution,
    DatabaseExecutionError,
    QueryCancelledError,
    QueryTimeoutError,
    RequestExecution,
    resolve_query_timeout_seconds,
)


_CANCELLATION_CLEANUP_TIMEOUT_SECONDS = 5.0


def _in_memory_tables(expr: Any) -> List[Any]:
    """(name, Arrow data) of every in-memory table an Ibis expression reads."""
    import ibis.expr.operations as ops

    return [(op.name, op.data.to_pyarrow(op.schema)) for op in expr.op().find(ops.InMemoryTable)]


def _connect_ibis_uri(connection_uri: str, **connection_kwargs) -> Any:
    """Connect to any Ibis-supported local or cloud database from a URI."""
    from urllib.parse import urlparse, parse_qs

    uri = str(connection_uri).strip()
    lower = uri.lower()

    def connect_duckdb(target):
        threads = connection_kwargs.pop("threads", None)
        if threads is not None:
            connection_kwargs["threads"] = _validate_duckdb_threads(threads)
        return ibis.duckdb.connect(target, **connection_kwargs)

    if lower.startswith(("postgres://", "postgresql://")):
        parsed = urlparse(uri)
        query_params = {k: v[-1] for k, v in parse_qs(parsed.query).items() if v}
        merged_kwargs = {**query_params, **connection_kwargs}
        return ibis.postgres.connect(
            host=parsed.hostname,
            port=parsed.port,
            user=parsed.username,
            password=parsed.password,
            database=parsed.path.lstrip("/") or merged_kwargs.pop("database", None),
            **merged_kwargs,
        )
    if lower.startswith(("mysql://", "mariadb://")):
        parsed = urlparse(uri)
        return ibis.mysql.connect(
            host=parsed.hostname,
            port=parsed.port or 3306,
            user=parsed.username,
            password=parsed.password,
            database=parsed.path.lstrip("/"),
            **connection_kwargs,
        )
    if lower.startswith("bigquery://"):
        parsed = urlparse(uri)
        kwargs = dict(connection_kwargs)
        if parsed.hostname and "project_id" not in kwargs:
            kwargs["project_id"] = parsed.hostname
        if parsed.path.lstrip("/") and "dataset_id" not in kwargs:
            kwargs["dataset_id"] = parsed.path.lstrip("/")
        return ibis.bigquery.connect(**kwargs)
    if lower.startswith("snowflake://"):
        parsed = urlparse(uri)
        kwargs = dict(connection_kwargs)
        path_parts = [p for p in parsed.path.lstrip("/").split("/") if p]
        if path_parts and "database" not in kwargs:
            kwargs["database"] = "/".join(path_parts[:2]) if len(path_parts) >= 2 else path_parts[0]
        return ibis.snowflake.connect(
            user=parsed.username,
            password=parsed.password,
            account=parsed.hostname,
            **kwargs,
        )
    if lower.startswith("clickhouse://"):
        parsed = urlparse(uri)
        return ibis.clickhouse.connect(
            host=parsed.hostname,
            port=parsed.port or 8123,
            user=parsed.username,
            password=parsed.password,
            database=parsed.path.lstrip("/") if parsed.path else "default",
            **connection_kwargs,
        )
    if lower.startswith("databricks://"):
        parsed = urlparse(uri)
        kwargs = dict(connection_kwargs)
        if parsed.hostname and "server_hostname" not in kwargs:
            kwargs["server_hostname"] = parsed.hostname
        return ibis.databricks.connect(**kwargs)
    if lower.startswith("trino://"):
        parsed = urlparse(uri)
        path_parts = [p for p in parsed.path.lstrip("/").split("/") if p]
        kwargs = dict(connection_kwargs)
        if len(path_parts) >= 1 and "database" not in kwargs:
            kwargs["database"] = path_parts[0]
        if len(path_parts) >= 2 and "schema" not in kwargs:
            kwargs["schema"] = path_parts[1]
        return ibis.trino.connect(
            host=parsed.hostname or "localhost",
            port=parsed.port or 8080,
            user=parsed.username or kwargs.pop("user", "trino"),
            password=parsed.password,
            **kwargs,
        )
    if lower.startswith("mssql://"):
        parsed = urlparse(uri)
        return ibis.mssql.connect(
            host=parsed.hostname,
            port=parsed.port or 1433,
            user=parsed.username,
            password=parsed.password,
            database=parsed.path.lstrip("/") or None,
            **connection_kwargs,
        )
    if lower.startswith("oracle://"):
        parsed = urlparse(uri)
        return ibis.oracle.connect(
            host=parsed.hostname,
            port=parsed.port or 1521,
            user=parsed.username,
            password=parsed.password,
            database=parsed.path.lstrip("/") or None,
            **connection_kwargs,
        )
    if lower.startswith("sqlite://"):
        db_path = uri[len("sqlite://"):]
        return ibis.sqlite.connect(db_path, **connection_kwargs)
    if lower.startswith(("md://", "md:", "motherduck://", "motherduck:")):
        normalized_md = uri
        if lower.startswith("motherduck://"):
            normalized_md = "md:" + uri[len("motherduck://"):]
        elif lower.startswith("md://"):
            normalized_md = "md:" + uri[len("md://"):]
        return connect_duckdb(normalized_md)
    if lower.startswith("duckdb://") or uri == ":memory:":
        target = uri[len("duckdb://"):] if lower.startswith("duckdb://") else uri
        if len(target) >= 3 and target[0] == "/" and target[2] == ":":
            target = target[1:]
        return connect_duckdb(target)

    if "://" in uri and hasattr(ibis, "connect"):
        return ibis.connect(uri, **connection_kwargs)

    return connect_duckdb(uri)


class IbisBackend:
    """
    Database-agnostic backend that works with any Ibis-supported database.
    """

    def __init__(
        self,
        connection: Optional[Any] = None,
        connection_uri: Optional[str] = None,
        query_timeout_seconds: Optional[float] = None,
        memory_limit: Optional[str] = None,
        resource_limits: Optional[ResourceLimits] = None,
        max_connections: Optional[int] = None,
        allow_remote_ddl: Optional[bool] = None,
        allow_remote_mutations: Optional[bool] = None,
        read_only: Optional[bool] = None,
        allow_soft_timeout: Optional[bool] = None,
        oracle_pool: Optional[Any] = None,
        oracle_cancellation: bool = True,
        bind_values: bool = True,
        oracle_restrict_leaf_partials: bool = False,
        **connection_kwargs
    ):
        """
        Initialize Ibis backend.

        Args:
            connection: An existing Ibis connection
            connection_uri: URI string for connecting to the database
            **connection_kwargs: Additional connection parameters
        """
        if ibis is None:
            raise ImportError("ibis package required. Install: pip install ibis-framework")

        self.con = connection
        self.connection_uri = connection_uri
        self.resource_limits = resource_limits or ResourceLimits.from_environment()
        resolved_memory_limit = _resolve_duckdb_memory_limit(memory_limit, self.resource_limits)

        # Support for different database backends based on URI
        if connection_uri:
            self.con = _connect_ibis_uri(connection_uri, **connection_kwargs)
            reopenable(self.con)

        # Reconcile and apply the policy only for DuckDB. Other Ibis dialects
        # must not receive a DuckDB-specific SET statement, but callers still
        # get deterministic validation when they explicitly provide limits.
        raw_connection = getattr(self.con, "con", None)
        backend_name = str(getattr(self.con, "name", "") or "").lower()
        is_duckdb = backend_name == "duckdb" and raw_connection is not None
        if is_duckdb:
            configure = getattr(raw_connection, "execute", None)
            if resolved_memory_limit is not None:
                _validate_duckdb_memory_envelope(resolved_memory_limit, self.resource_limits)
                if callable(configure):
                    configure(f"SET memory_limit='{resolved_memory_limit}'")
            # URI connections receive threads at connect time. Existing connections
            # keep their settings unless the caller explicitly overrides them.
            if not connection_uri and connection_kwargs.get("threads") is not None:
                safe_threads = _validate_duckdb_threads(connection_kwargs["threads"])
                if callable(configure):
                    configure(f"SET threads={safe_threads}")
        self.memory_limit = resolved_memory_limit

        # Track query stats — lock guards counters updated from executor threads.
        self._query_count = 0
        self._total_time = 0.0
        self._stats_lock = threading.Lock()
        self._query_id_counter = itertools.count(1)
        self._running_queries_lock = threading.RLock()
        self._running_queries: Dict[str, Any] = {}
        self._query_timeout_seconds = resolve_query_timeout_seconds(
            query_timeout_seconds
        )
        self._allow_soft_timeout = (
            bool(allow_soft_timeout)
            if allow_soft_timeout is not None
            else os.environ.get("PIVOT_ALLOW_SOFT_QUERY_TIMEOUT", "0").strip().lower() in {"1", "true", "yes"}
        )
        # Every admitted query can hold a cursor or session at once. Exports and
        # downloads borrow too, so a low query limit does not shrink the pool.
        pool_size = max_connections or max(10, self.resource_limits.max_queries)
        self._duckdb_pool: Optional[ConnectionPool] = None
        self._oracle_pool = oracle_pool if backend_name == "oracle" and oracle_cancellation else None
        self._owns_oracle_pool = False
        if backend_name == "oracle":
            from .oracle_schema import install_oracle_schema

            install_oracle_schema(self.con)
            self.con._pivot_bind_values = bind_values
            self.con._pivot_restrict_leaf_partials = oracle_restrict_leaf_partials
            credentials = getattr(self.con, "_con_kwargs", None) or {}
            if (oracle_cancellation and oracle_pool is None and raw_connection is not None
                    and credentials.get("user") and credentials.get("password") is not None):
                import oracledb

                self._oracle_pool = oracledb.create_pool(
                    user=credentials["user"], password=credentials["password"], dsn=raw_connection.dsn,
                    min=0, max=pool_size, increment=1,
                )
                self._owns_oracle_pool = True
        self._execution_metrics = {
            "cancellation_attempts": 0,
            "cancellation_successes": 0,
            "cancellation_failures": 0,
            "timeouts": 0,
            "healthy_checkins": 0,
            "discarded_leases": 0,
        }
        if self._uses_duckdb_cursor_leases():
            self._duckdb_pool = ConnectionPool(
                lambda: self.con.con.cursor(),
                max_size=pool_size,
            )
        self.capabilities: BackendCapabilities = resolve_backend_capabilities(
            self.con,
            connection_uri=connection_uri,
            has_cancellable_pool=self._duckdb_pool is not None or self._oracle_pool is not None,
            allow_remote_ddl=allow_remote_ddl,
            allow_remote_mutations=allow_remote_mutations,
            read_only=read_only,
        )
        if self._query_timeout_seconds is not None:
            if not self.cancellation_status()["available"] and not self._allow_soft_timeout:
                raise CancellationUnavailableError()

    def _backend_name(self) -> str:
        return str(getattr(self.con, "name", "unknown") or "unknown").lower()

    def _uses_duckdb_cursor_leases(self) -> bool:
        raw_connection = getattr(self.con, "con", None)
        return self._backend_name() == "duckdb" and callable(
            getattr(raw_connection, "cursor", None)
        )

    def cancellation_status(self) -> Dict[str, Any]:
        """Describe whether this backend can stop an exact active statement."""
        available = self._duckdb_pool is not None or self._oracle_pool is not None
        return {
            "available": available,
            "backend": self._backend_name(),
            "code": None if available else "cancellation_unavailable",
        }

    def execution_metrics(self) -> Dict[str, int]:
        """Return statement execution counters without exposing driver errors."""
        with self._running_queries_lock:
            return {
                "running": sum(
                    isinstance(item, DatabaseExecution)
                    for item in self._running_queries.values()
                ),
                **self._execution_metrics,
            }

    def execute(self, query: Union[Dict[str, Any], str], params: Optional[List[Any]] = None, return_arrow: bool = True) -> Union[pa.Table, List[Dict[str, Any]]]:
        """
        Execute a query and return the result.

        Args:
            query: A dictionary containing the 'ibis_expr' or 'sql', or a raw SQL string.
            params: Optional list of parameters (mostly for raw SQL).
            return_arrow: If True, returns PyArrow Table. If False, returns list of dicts.

        Returns:
            A PyArrow Table or list of dicts.
        """
        start_time = time.time()

        try:
            result = None
            # Handle dictionary query wrapper
            if isinstance(query, dict):
                if 'ibis_expr' in query:
                    ibis_expr = query['ibis_expr']
                    # Prefer to_pyarrow() for zero-copy efficiency
                    if return_arrow and hasattr(ibis_expr, 'to_pyarrow'):
                        result = read(ibis_expr)
                    else:
                        result = read(ibis_expr, "execute")
                elif 'sql' in query:
                    result = self._raw_result(query['sql'], return_arrow)
                else:
                    raise ValueError("Query dict must contain either 'ibis_expr' or 'sql'")
            # Handle raw SQL string
            elif isinstance(query, str):
                result = self._raw_result(query, return_arrow)
            else:
                 raise ValueError(f"Invalid query type: {type(query)}")

            # Convert to Arrow table if requested and not already
            if return_arrow and not isinstance(result, pa.Table):
                if hasattr(result, 'to_arrow_table'):
                    result = result.to_arrow_table()
                elif hasattr(result, 'to_arrow'):
                    result = result.to_arrow()
                elif pa is not None:
                    import pandas as pd
                    if isinstance(result, pd.DataFrame):
                        result = pa.Table.from_pandas(result)
                    else:
                        # Fallback for other types
                        try:
                            df = pd.DataFrame(result)
                            result = pa.Table.from_pandas(df)
                        except Exception:  # nosec B110
                            pass
            elif not return_arrow and isinstance(result, pa.Table):
                 result = result.to_pylist()

            # Performance tracking — guarded because execute() runs in worker threads
            # via run_in_executor and multiple threads can race on these counters.
            elapsed = time.time() - start_time
            with self._stats_lock:
                self._query_count += 1
                self._total_time += elapsed

            return result
        except Exception as e:
            # Log error and re-raise
            print(f"Error executing query:\nQuery: {query}\nError: {e}")
            raise

    def _raw_result(self, sql: str, return_arrow: bool) -> Any:
        """Run SQL on the native connection; an Arrow result is fetched before anyone else may use it."""
        with exclusive(self.con):
            result = self.con.raw_sql(sql)
            if (return_arrow or self._duckdb_pool is not None) and getattr(result, "description", None) is not None:
                fetch = getattr(result, "to_arrow_table", None) or getattr(result, "fetch_arrow_table", None)
                if callable(fetch):
                    return fetch()
            return result

    def _record_lease_disposition(
        self,
        execution: DatabaseExecution,
        retained: bool,
    ) -> None:
        with self._running_queries_lock:
            key = "healthy_checkins" if retained else "discarded_leases"
            self._execution_metrics[key] += 1
            if execution.cancellation_requested:
                outcome_key = (
                    "cancellation_successes"
                    if execution.cancellation_succeeded
                    else "cancellation_failures"
                )
                self._execution_metrics[outcome_key] += 1

    def _execute_duckdb_ibis_with_lease(
        self,
        query: Union[Dict[str, Any], str],
        params: Optional[List[Any]],
        return_arrow: bool,
        execution: DatabaseExecution,
    ) -> Any:
        """Compile and execute Ibis DuckDB work on one cancellable cursor."""
        if self._duckdb_pool is None:
            raise RuntimeError("Ibis DuckDB execution requires an initialized connection pool.")
        lease = None
        discard = False
        started_at = time.time()
        memtables: List[Any] = []
        registered: List[str] = []
        try:
            ibis_expr = query.get("ibis_expr") if isinstance(query, dict) else None
            if ibis_expr is not None:
                prepare(self.con, ibis_expr)
                expression = ibis_expr.as_table()
                sql = compiled_sql(self.con, expression)  # SQL tier of the compile cache
                # In-memory tables live on the Ibis connection, not on pooled
                # cursors: the lease sees them only once registered on it.
                memtables = _in_memory_tables(expression)
            elif isinstance(query, dict) and "sql" in query:
                sql = query["sql"]
            elif isinstance(query, str):
                sql = query
            else:
                raise ValueError("Query must contain an ibis_expr or SQL string.")

            lease = self._duckdb_pool.checkout()
            execution.attach_lease(lease)
            if execution.cancellation_requested:
                raise QueryCancelledError()
            for name, data in memtables:
                lease.register(name, data)
                registered.append(name)
            stmt_kind = query.get("kind") if isinstance(query, dict) else None
            with execution.duckdb_statement():
                cursor_res = lease.execute(sql, params) if params else lease.execute(sql)
                if stmt_kind in {"create", "drop"}:
                    raw_table = pa.table({})
                else:
                    raw_table = _fetch_arrow_table(cursor_res)
            if execution.cancellation_requested:
                raise QueryCancelledError()

            if ibis_expr is not None:
                result = ibis_expr.__pyarrow_result__(
                    raw_table,
                    data_mapper=ExactArrowData,
                )
            else:
                result = raw_table
            if not return_arrow and isinstance(result, pa.Table):
                result = result.to_pylist()
            with self._stats_lock:
                self._query_count += 1
                self._total_time += time.time() - started_at
            return result
        except BaseException as exc:
            if execution.cancellation_requested:
                discard = execution.cancel_error is not None
                if execution.reason == "query_timeout":
                    raise QueryTimeoutError() from exc
                raise QueryCancelledError() from exc
            if isinstance(exc, DatabaseExecutionError):
                raise
            raise DatabaseExecutionError(str(exc)) from exc
        finally:
            try:
                if lease is not None:
                    for name in registered:
                        try:
                            lease.unregister(name)
                        except Exception:  # noqa: BLE001 - a lease that cannot unregister is retired
                            discard = True
                    execution.release_lease()
                    discard = discard or execution.cancel_error is not None
                    retained = self._duckdb_pool.checkin(lease, discard=discard)
                    self._record_lease_disposition(execution, retained)
            finally:
                execution.finish()

    async def _await_execution_cleanup(self, worker: Any) -> None:
        from .execution import await_native_cleanup

        await await_native_cleanup(worker, _CANCELLATION_CLEANUP_TIMEOUT_SECONDS)

    async def _execute_async_without_cancellation(
        self,
        query: Union[Dict[str, Any], str],
        params: Optional[List[Any]],
        return_arrow: bool,
        *,
        timeout_seconds: Optional[float] = None,
    ) -> Any:
        """Preserve normal async Ibis execution when no hard deadline is requested."""
        loop = asyncio.get_running_loop()
        task = run_in_executor_scoped(loop, None, self._timed(self.execute), query, params, return_arrow)
        query_id = f"ibis-query-{next(self._query_id_counter)}"
        with self._running_queries_lock:
            self._running_queries[query_id] = task
        try:
            if timeout_seconds is None:
                return await asyncio.shield(task)
            done, _pending = await asyncio.wait({task}, timeout=timeout_seconds)
            if done:
                return task.result()
            with self._running_queries_lock:
                self._execution_metrics["timeouts"] += 1
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    continue
                except Exception:
                    break
            raise QueryTimeoutError()
        except asyncio.CancelledError as exc:
            # The underlying executor future cannot stop the physical query.
            # Keep the runtime reservation owned until that thread actually
            # exits, even if the caller cancels this wrapper again.
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    continue
                except Exception:
                    break
            # Do not let an outer asyncio timeout claim database cancellation.
            raise CancellationUnavailableError() from exc
        finally:
            with self._running_queries_lock:
                self._running_queries.pop(query_id, None)

    async def execute_async(
        self,
        query: Union[Dict[str, Any], str],
        params: Optional[List[Any]] = None,
        return_arrow: bool = True,
        *,
        timeout_seconds: Optional[float] = None,
    ) -> Any:
        """Execute with native DuckDB cancellation when an exact lease is available."""
        requested_timeout = (
            resolve_query_timeout_seconds(timeout_seconds)
            if timeout_seconds is not None
            else getattr(self, "_query_timeout_seconds", None)
        )
        if getattr(self, "_duckdb_pool", None) is None:
            if requested_timeout is not None and not getattr(self, "_allow_soft_timeout", False):
                raise CancellationUnavailableError()
            return await self._execute_async_without_cancellation(
                query,
                params,
                return_arrow,
                timeout_seconds=requested_timeout,
            )

        execution = DatabaseExecution(f"ibis-query-{next(self._query_id_counter)}")
        with self._running_queries_lock:
            self._running_queries[execution.query_id] = execution
        worker = run_in_executor_scoped(asyncio.get_running_loop(), None,
            self._execute_duckdb_ibis_with_lease,
            query,
            params,
            return_arrow,
            execution,
        )
        worker.add_done_callback(
            lambda _worker: self._remove_execution(execution.query_id)
        )
        try:
            if requested_timeout is None:
                return await asyncio.shield(worker)
            done, _pending = await asyncio.wait({worker}, timeout=requested_timeout)
            if done:
                return worker.result()
            if execution.request_cancel("query_timeout"):
                with self._running_queries_lock:
                    self._execution_metrics["cancellation_attempts"] += 1
                    self._execution_metrics["timeouts"] += 1
            await self._await_execution_cleanup(worker)
            raise QueryTimeoutError()
        except asyncio.CancelledError:
            if execution.request_cancel("client_cancelled"):
                with self._running_queries_lock:
                    self._execution_metrics["cancellation_attempts"] += 1
            await self._await_execution_cleanup(worker)
            raise
        finally:
            if worker.done():
                with self._running_queries_lock:
                    self._running_queries.pop(execution.query_id, None)

    def _lease_statement_runner(self, request: RequestExecution) -> Callable[[Any], Any]:
        """A core statement runner: each statement on its own cancellable lease."""

        def run(expr: Any) -> Any:
            from ..core.physical.level_tables import BoundStatement

            execution = DatabaseExecution(f"ibis-query-{next(self._query_id_counter)}")
            request.begin(execution)
            with self._running_queries_lock:
                self._running_queries[execution.query_id] = execution
            try:
                if isinstance(expr, BoundStatement):
                    target = expr.target if expr.target is not None else expr.expr._find_backend()
                    if target is not self.con:
                        try:
                            return expr.to_pyarrow(execution)
                        except Exception as exc:
                            if execution.reason == "query_timeout":
                                raise QueryTimeoutError() from exc
                            if execution.cancellation_requested:
                                raise QueryCancelledError() from exc
                            raise
                if getattr(self, "_oracle_pool", None) is not None:
                    if isinstance(expr, BoundStatement):
                        return expr.to_pyarrow()
                    return self._execute_oracle_statement(expr, execution)
                if isinstance(expr, BoundStatement):
                    return self._execute_duckdb_ibis_with_lease(
                        {"sql": expr.sql, "kind": expr.kind}, expr.params or None, True, execution)
                return self._execute_duckdb_ibis_with_lease({"ibis_expr": expr}, None, True, execution)
            finally:
                if not execution.finished:
                    execution.finish()
                request.end(execution)
                self._remove_execution(execution.query_id)

        return run

    def _execute_oracle_statement(self, expr: Any, execution: DatabaseExecution) -> Any:
        from ..core.physical.oracle_parameters import compile_statement
        from ..core.physical.fetch import oracle_to_pyarrow, to_pyarrow
        from ibis.expr.operations import InMemoryTable

        pool = self._oracle_pool
        lease = None
        try:
            sources, _ = expr._find_backends()
            if any(source is not self.con for source in sources) or expr.op().find(InMemoryTable):
                # A registered expression may belong to a different backend or require
                # session-local staging. Its established execution path owns that state.
                return to_pyarrow(expr)
            statement = compile_statement(expr)
            if execution.cancellation_requested:
                raise QueryCancelledError()
            lease = pool.acquire()
            execution.attach_lease(lease)
            if execution.cancellation_requested:
                raise QueryCancelledError()
            result = oracle_to_pyarrow(expr, lease, statement=statement)
            if execution.cancellation_requested:
                raise QueryCancelledError()
            return result
        except Exception as exc:
            error = exc.args[0] if exc.args else None
            if execution.reason == "query_timeout":
                raise QueryTimeoutError() from exc
            if execution.cancellation_requested or getattr(error, "code", None) == 1013:
                raise QueryCancelledError() from exc
            raise
        finally:
            try:
                if lease is not None:
                    execution.release_lease()
                    is_healthy = getattr(lease, "is_healthy", None)
                    retained = execution.cancel_error is None and (not callable(is_healthy) or is_healthy())
                    if retained:
                        pool.release(lease)
                    else:
                        pool.drop(lease)
                    self._record_lease_disposition(execution, retained)
            finally:
                execution.finish()

    def _timed(self, work: Callable[..., Any]) -> Callable[..., Any]:
        """``work``, with PostgreSQL's own ``statement_timeout`` reported as a query timeout."""
        def run(*args: Any) -> Any:
            try:
                return work(*args)
            except Exception as exc:
                if is_postgres(self.con):
                    with exclusive(self.con):
                        timed_out = statement_timed_out(self.con, exc)
                    if timed_out:
                        raise QueryTimeoutError() from exc
                raise

        return run

    async def run_statements(self, work: Callable[[], Any], *, timeout_seconds: Optional[float] = None) -> Any:
        """Run ``work`` (synchronous, any number of core statements) with request-level cancellation.

        With a cancellable pool, core statements use an exclusive DuckDB cursor
        or Oracle connection. A client cancel or deadline interrupts the lease
        and stops subsequent statements. Without a pool, a deadline is soft
        (when allowed) or refused with ``CancellationUnavailableError``.
        """
        from ..core.exec import statement_runner

        requested_timeout = (
            resolve_query_timeout_seconds(timeout_seconds)
            if timeout_seconds is not None
            else getattr(self, "_query_timeout_seconds", None)
        )
        loop = asyncio.get_running_loop()
        if getattr(self, "_duckdb_pool", None) is None and getattr(self, "_oracle_pool", None) is None:
            if requested_timeout is not None and not getattr(self, "_allow_soft_timeout", False):
                raise CancellationUnavailableError()
            task = run_in_executor_scoped(loop, None, self._timed(work))
            try:
                if requested_timeout is None:
                    return await asyncio.shield(task)
                done, _pending = await asyncio.wait({task}, timeout=requested_timeout)
                if done:
                    return task.result()
                with self._running_queries_lock:
                    self._execution_metrics["timeouts"] += 1
                raise QueryTimeoutError()
            except asyncio.CancelledError as exc:
                # The executor thread cannot stop a physical query here: do not
                # let an outer cancellation claim database cancellation.
                raise CancellationUnavailableError() from exc
            finally:
                while not task.done():  # keep ownership until the physical work exits
                    try:
                        await asyncio.shield(task)
                    except asyncio.CancelledError:
                        continue
                    except Exception:  # noqa: BLE001 - its outcome was already reported
                        break

        request = RequestExecution()
        runner = self._lease_statement_runner(request)

        def bound() -> Any:
            with statement_runner(runner):
                return work()

        worker = run_in_executor_scoped(loop, None, bound)
        try:
            if requested_timeout is None:
                return await asyncio.shield(worker)
            done, _pending = await asyncio.wait({worker}, timeout=requested_timeout)
            if done:
                return worker.result()
            if request.request_cancel("query_timeout"):
                with self._running_queries_lock:
                    self._execution_metrics["cancellation_attempts"] += 1
                    self._execution_metrics["timeouts"] += 1
            await self._await_execution_cleanup(worker)
            raise QueryTimeoutError()
        except asyncio.CancelledError:
            if request.request_cancel("client_cancelled"):
                with self._running_queries_lock:
                    self._execution_metrics["cancellation_attempts"] += 1
            await self._await_execution_cleanup(worker)
            raise

    async def cancel_query(self, query_id: Union[int, str]) -> bool:
        """Cancel an owned statement and wait for its cleanup acknowledgement."""
        normalized_query_id = str(query_id)
        with self._running_queries_lock:
            item = self._running_queries.get(normalized_query_id)
        if not isinstance(item, DatabaseExecution):
            return False
        requested = item.request_cancel("client_cancelled")
        if requested:
            with self._running_queries_lock:
                self._execution_metrics["cancellation_attempts"] += 1
            completed = await asyncio.to_thread(
                item.wait_for_completion,
                _CANCELLATION_CLEANUP_TIMEOUT_SECONDS,
            )
            if not completed:
                raise DatabaseExecutionError("database cleanup acknowledgement timed out")
            with self._running_queries_lock:
                self._running_queries.pop(normalized_query_id, None)
        return requested

    def _remove_execution(self, query_id: str) -> None:
        with self._running_queries_lock:
            self._running_queries.pop(query_id, None)

    def execute_arrow(
        self,
        query: Union[str, Dict[str, Any]],
        params: Optional[List[Any]] = None
    ) -> pa.Table:
        """
        Execute query and return Arrow table.
        """
        return self.execute(query, params, return_arrow=True)

    def execute_batch(
        self,
        queries: List[Dict[str, Any]],
        return_arrow: bool = False
    ) -> List[Union[List[Dict[str, Any]], pa.Table]]:
        """
        Execute multiple queries in sequence.
        """
        results = []
        for query in queries:
            result = self.execute(query, return_arrow=return_arrow)
            results.append(result)
        return results

    def execute_streaming(
        self,
        query: Union[str, Dict[str, Any]],
        params: Optional[List[Any]] = None,
        batch_size: int = 10000
    ):
        """
        Execute query and yield results in batches using efficient streaming if possible.

        Yields:
            Batches of rows as list of dicts (or Arrow RecordBatches if we enhanced the signature)
        """
        for batch in self.execute_record_batches(
            query,
            params=params,
            max_batch_bytes=32 * 1024 * 1024,
            max_batch_rows=batch_size,
        ):
            yield batch.to_pylist()

    def execute_record_batches(
        self,
        query: Union[str, Dict[str, Any]],
        params: Optional[List[Any]] = None,
        *,
        max_batch_bytes: int = 32 * 1024 * 1024,
        max_batch_rows: int = 10_000,
        chunk_rows: Optional[int] = None,
    ):
        """Yield native Arrow batches without a full-table execute fallback."""
        if chunk_rows is not None:
            max_batch_rows = int(chunk_rows)
        if pa is None:
            raise ImportError("pyarrow is required for bounded export batches")
        if max_batch_bytes <= 0 or max_batch_rows <= 0:
            raise ValueError("record-batch limits must be positive")
        from pivot_engine.export_executor import iter_bounded_record_batches

        if isinstance(query, dict) and "ibis_expr" in query:
            expression = query["ibis_expr"]
            if self._duckdb_pool is not None and hasattr(expression, "_find_backend"):
                with read_batches(self.con, expression, int(max_batch_rows)) as reader:
                    for raw_batch in reader:
                        yield from iter_bounded_record_batches(
                            raw_batch,
                            max_batch_bytes=max_batch_bytes,
                            max_batch_rows=max_batch_rows,
                        )
                return
            to_batches = getattr(expression, "to_pyarrow_batches", None)
            if callable(to_batches):
                for raw_batch in to_batches(limit=None, chunk_size=int(max_batch_rows)):
                    yield from iter_bounded_record_batches(
                        raw_batch,
                        max_batch_bytes=max_batch_bytes,
                        max_batch_rows=max_batch_rows,
                    )
                return
            # Cloud Ibis expressions that expose limit() + to_pyarrow() can page
            # bounded Arrow chunks without materializing the entire table.
            limit_fn = getattr(expression, "limit", None)
            to_pyarrow_fn = getattr(expression, "to_pyarrow", None)
            if callable(limit_fn) and callable(to_pyarrow_fn):
                offset = 0
                chunk_rows = int(max_batch_rows)
                while True:
                    paged_expr = limit_fn(chunk_rows, offset=offset) if offset else limit_fn(chunk_rows)
                    page_table = paged_expr.to_pyarrow()
                    if page_table is None or page_table.num_rows == 0:
                        return
                    yield from iter_bounded_record_batches(
                        page_table,
                        max_batch_bytes=max_batch_bytes,
                        max_batch_rows=max_batch_rows,
                    )
                    if page_table.num_rows < chunk_rows:
                        return
                    offset += int(page_table.num_rows)

        # A DuckDB Ibis connection can expose the same cursor-level reader for
        # raw SQL. Other Ibis backends must provide their own native batch API;
        # execute()->Table is deliberately not used here.
        if self._duckdb_pool is None:
            from pivot_engine.resource_governor import ResourceExhaustedError, ResourceKind

            raise ResourceExhaustedError(
                ResourceKind.EXPORT,
                reason="bounded_streaming_unavailable",
            )
        if isinstance(query, dict):
            sql = query.get("sql")
            params = query.get("params", [])
        else:
            sql = query
            params = params or []
        if not sql:
            raise ValueError("A SQL query is required for bounded record batches")

        with self._duckdb_pool.get_connection() as lease:
            result = lease.execute(sql, params) if params else lease.execute(sql)
            reader_factory = getattr(result, "fetch_record_batch", None)
            if callable(reader_factory):
                reader = reader_factory(int(max_batch_rows))
                for raw_batch in reader:
                    yield from iter_bounded_record_batches(
                        raw_batch,
                        max_batch_bytes=max_batch_bytes,
                        max_batch_rows=max_batch_rows,
                    )
                return
            description = getattr(result, "description", None) or []
            columns = [item[0] for item in description]
            while True:
                rows = result.fetchmany(int(max_batch_rows))
                if not rows:
                    return
                batch = pa.RecordBatch.from_pylist([dict(zip(columns, row)) for row in rows])
                yield from iter_bounded_record_batches(
                    batch,
                    max_batch_bytes=max_batch_bytes,
                    max_batch_rows=max_batch_rows,
                )

    def register_arrow_dataset(
        self,
        name: str,
        arrow_table: pa.Table,
        temporary: bool = True
    ):
        """
        Register Arrow table as queryable dataset.

        Args:
            name: Name to register as
            arrow_table: Arrow table to register
            temporary: If True, table is session-only
        """
        if ibis is None:
            raise ImportError("ibis required")

        # In Ibis, register the table as a temporary table
        if temporary:
            with exclusive(self.con):
                self.con.create_table(name, arrow_table, temp=True)
        else:
            with exclusive(self.con):
                self.con.create_table(name, arrow_table)

    def create_index(self, table_name: str, columns: List[str], index_name: Optional[str] = None):
        """
        Create a database index on the specified table and columns.
        This provides a performance boost for large datasets.
        """
        if not getattr(getattr(self, "capabilities", None), "supports_ddl_materialization", True):
            return
        if not index_name:
            # Generate a safe index name
            import hashlib
            cols_str = "_".join(columns)
            hash_suffix = hashlib.sha256(cols_str.encode()).hexdigest()[:8]
            index_name = f"idx_{table_name}_{hash_suffix}"[:63]

        try:
            # Construct SQL for index creation
            # Most SQL dialects support "CREATE INDEX [IF NOT EXISTS] name ON table (cols)"
            # We use a generic approach and handle exceptions
            
            safe_table = quote_ident(table_name)
            safe_index_name = quote_ident(index_name)
            safe_cols = ", ".join(quote_ident(column) for column in columns)

            sql = f"CREATE INDEX IF NOT EXISTS {safe_index_name} ON {safe_table} ({safe_cols})"
            
            # Execute raw SQL
            # Note: Ibis backends might vary in how they expose raw execution
            if hasattr(self.con, 'raw_sql'):
                with exclusive(self.con):
                    self.con.raw_sql(sql)
            elif hasattr(self.con, 'execute'):
                self.con.execute(sql)
            else:
                print(f"Warning: Backend {type(self.con)} does not support raw SQL for indexing.")
                
        except Exception as e:
            # Log but don't fail the operation - indexing is an optimization
            print(f"Warning: Failed to create index {index_name} on {table_name}: {e}")

    def get_schema(self, table_name: str) -> Dict[str, str]:
        """
        Get schema information for a table.
        Returns a dictionary of column names to types.
        """
        if self.con is None:
            raise ValueError("Backend not connected")
        
        try:
            schema = lookup(self.con, table_name).schema()
            return {name: str(dtype) for name, dtype in schema.items()}
        except Exception as e:
            print(f"Error getting schema for {table_name}: {e}")
            return {}

    def get_stats(self) -> Dict[str, Any]:
        """
        Get backend performance statistics.
        """
        avg_time = self._total_time / self._query_count if self._query_count > 0 else 0

        return {
            "query_count": self._query_count,
            "total_time": self._total_time,
            "avg_query_time": avg_time,
            "backend_type": getattr(self.con, 'name', 'unknown') if self.con else 'disconnected'
        }

    def reset_stats(self):
        """Reset performance counters"""
        with self._stats_lock:
            self._query_count = 0
            self._total_time = 0.0

    def _execute_transaction_sql(self, sql: str):
        """Execute transaction control SQL or fail before pretending it worked."""
        if self.con is None:
            raise ValueError("Backend not connected")

        raw_sql = getattr(self.con, "raw_sql", None)
        if callable(raw_sql):
            return raw_sql(sql)

        execute = getattr(self.con, "execute", None)
        if callable(execute):
            return execute(sql)

        raise NotImplementedError(
            f"Transactions are not supported by {type(self.con).__name__}: "
            "the connection exposes neither raw_sql() nor execute()."
        )

    @contextmanager
    def transaction(self):
        """
        Context manager for transactions.

        Backends that cannot execute transaction-control SQL must fail explicitly
        instead of silently yielding without BEGIN/COMMIT/ROLLBACK protection.
        """
        # The connection has one transaction: it belongs to this thread until it ends.
        with exclusive(self.con):
            once_more(self.con, lambda: self._execute_transaction_sql("BEGIN TRANSACTION"))
            try:
                yield
                self._execute_transaction_sql("COMMIT")
            except BaseException:
                self._execute_transaction_sql("ROLLBACK")
                raise

    def close(self):
        """Close database connection"""
        if not hasattr(self, "con"):
            return
        pool = getattr(self, "_duckdb_pool", None)
        if pool is not None:
            pool.close()
            self._duckdb_pool = None
        oracle_pool = getattr(self, "_oracle_pool", None)
        if oracle_pool is not None:
            self._oracle_pool = None
            if self._owns_oracle_pool:
                oracle_pool.close(force=True)
        if self.con is not None:
            try:
                close = getattr(self.con, "close", None)
                if not callable(close):
                    close = getattr(getattr(self.con, "con", None), "close", None)
                if callable(close):
                    close()
            finally:
                self.con = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __del__(self):
        """Cleanup on deletion"""
        if hasattr(self, 'close'):
            self.close()
