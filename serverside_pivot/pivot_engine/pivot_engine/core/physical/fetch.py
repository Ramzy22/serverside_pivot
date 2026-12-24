"""A core statement's result as Arrow: the one place results cross from a database.

Oracle requests the expression's Arrow schema when the driver can supply it.
Oracle projects zoned timestamps as UTC before either driver path reads them.
The cursor fallback handles older drivers. Ibis 12 sets
``oracledb.defaults.fetch_decimals``, so the fallback converts Decimal values
to float only for floating result columns.

SQLite's parser has a fixed stack: a core tree nests enough derived tables
(``FROM (SELECT ...)``) to overflow it ("parser stack overflow").  On SQLite
the derived tables are hoisted into top-level CTEs (sqlglot's
``eliminate_subqueries``, same meaning) before the statement runs, and the
result is converted exactly as Ibis converts it.  DuckDB reads on its own cursor
(``core.connection``), and PostgreSQL's numbers are read as the server computed
them (``core.postgres``).  Every other backend uses Ibis's ``to_pyarrow`` unchanged.
"""

from __future__ import annotations

from inspect import signature
from typing import Any, Optional, Tuple

import pyarrow as pa

from ..connection import read

__all__ = ["to_pyarrow"]


def _backend(expr: Any) -> Any:
    try:
        return expr._find_backend()
    except Exception:  # noqa: BLE001 - an unbound expression (memtables only)
        return None


def to_pyarrow(expr: Any, backend: Optional[Any] = None) -> Any:
    """``expr.to_pyarrow()`` on ``backend`` (default: the expression's own)."""
    backend = backend if backend is not None else _backend(expr)
    if backend is None:
        return expr.to_pyarrow()
    name = str(getattr(backend, "name", ""))
    if name == "sqlite":
        return _sqlite_to_pyarrow(backend, expr)
    if name == "oracle":
        backend._run_pre_execute_hooks(expr.as_table())
        return oracle_to_pyarrow(expr, backend.con)
    if name in {"duckdb", "postgres"} and backend is _backend(expr):
        return read(expr)
    return backend.to_pyarrow(expr)


def _supports_arrow(fetch: Any, schema: pa.Schema) -> bool:
    # Require explicit types so NUMBER never takes an intermediate double.
    # Zoned timestamps must already have been projected into naive UTC.
    if not all(
        pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_decimal(t)
        or pa.types.is_string(t) or pa.types.is_binary(t) or pa.types.is_date(t)
        or (pa.types.is_timestamp(t) and t.tz is None)
        for t in schema.types
    ):
        return False
    try:
        return "requested_schema" in signature(fetch).parameters
    except (TypeError, ValueError):
        return False


def _utc_projection(sql: str, schema: pa.Schema) -> tuple[str, pa.Schema]:
    """Convert the instant in Oracle before the driver discards the stored offset."""
    if not any(pa.types.is_timestamp(t) and t.tz for t in schema.types):
        return sql, schema
    columns = []
    fields = []
    for field in schema:
        name = '"' + field.name.replace('"', '""') + '"'
        if pa.types.is_timestamp(field.type) and field.type.tz:
            columns.append(f"SYS_EXTRACT_UTC(pivot_out.{name}) AS {name}")
            field = field.with_type(pa.timestamp(field.type.unit))
        else:
            columns.append(f"pivot_out.{name}")
        fields.append(field)
    return f"SELECT {', '.join(columns)} FROM ({sql}) pivot_out", pa.schema(fields)  # noqa: S608  # nosec B608


def oracle_to_pyarrow(expr: Any, connection: Any, *, statement: Optional[Tuple[str, dict[str, Any]]] = None) -> Any:
    from ..authority.verifier import verify_scoped
    from .oracle_parameters import ParentClob, compile_statement

    verify_scoped(expr)
    table_expr = expr.as_table()
    arrow_schema = table_expr.schema().to_pyarrow()
    sql, params = statement if statement is not None else compile_statement(table_expr)
    sql, driver_schema = _utc_projection(sql, arrow_schema)
    if any(isinstance(v, ParentClob) for v in params.values()):
        from oracledb import DB_TYPE_CLOB

        # The temporary LOB belongs to this statement's lease. Never store
        # a connection-specific object in the compiled parameter mapping.
        params = {k: connection.createlob(DB_TYPE_CLOB, str(v)) if isinstance(v, ParentClob) else v
                  for k, v in params.items()}
    fetch = getattr(connection, "fetch_df_all", None)
    size = 10_000
    if callable(fetch) and _supports_arrow(fetch, driver_schema):
        frame = fetch(sql, parameters=params or None, arraysize=size, requested_schema=driver_schema)
        table = pa.table(frame).rename_columns(arrow_schema.names).cast(arrow_schema)
        return expr.__pyarrow_result__(table)

    cursor = connection.cursor()
    try:
        cursor.arraysize = cursor.prefetchrows = size
        if params:
            cursor.execute(sql, params)
        else:
            cursor.execute(sql)
        batches = []
        while batch := cursor.fetchmany(size):
            columns = []
            for values, dtype in zip(zip(*batch, strict=True), arrow_schema.types, strict=True):
                if pa.types.is_floating(dtype):
                    values = tuple(float(v) if v is not None else None for v in values)
                columns.append(pa.array(values, type=dtype))
            batches.append(pa.RecordBatch.from_arrays(columns, schema=arrow_schema))
    finally:
        cursor.close()
    table = pa.Table.from_batches(batches, schema=arrow_schema)
    return expr.__pyarrow_result__(table)


def _sqlite_to_pyarrow(backend: Any, expr: Any) -> Any:
    """``backend.to_pyarrow(expr)`` with the statement's derived tables flattened into CTEs."""
    import sqlglot as sg

    backend._run_pre_execute_hooks(expr)
    table_expr = expr.as_table()
    schema = table_expr.schema()
    sql = _flattened(backend.compiler.to_sqlglot(expr).sql(dialect=backend.dialect,
                                                            unsupported_level=sg.ErrorLevel.RAISE), backend.dialect)
    with backend._safe_raw_sql(sql) as cursor:
        frame = backend._fetch_from_cursor(cursor, schema)
    table = pa.Table.from_pandas(frame, schema=schema.to_pyarrow(), preserve_index=False)
    return expr.__pyarrow_result__(table)


def _flattened(sql: str, dialect: Any) -> str:
    """``sql`` with its derived tables as CTEs; re-parsed from text, as the optimizer expects a parsed tree
    (Ibis-built CTE nodes lack ``unwrap``).  A statement the optimizer cannot rewrite runs unflattened:
    the same meaning."""
    import logging

    import sqlglot as sg
    from sqlglot.optimizer.eliminate_subqueries import eliminate_subqueries

    try:
        return str(eliminate_subqueries(sg.parse_one(sql, read=dialect)).sql(dialect=dialect))
    except Exception:  # noqa: BLE001 - any optimizer failure keeps the original statement
        logging.getLogger(__name__).debug("SQLite statement not flattened", exc_info=True)
        return sql
