"""PostgreSQL through one psycopg connection: reading a result, and what to do when the server closes it.

A connection holds settings the caller relies on (a read-only session, ``statement_timeout``, a role). A new
connection must have the same ones, or none may be opened:

* a connection the engine opened from a URI (:func:`reopenable`) is opened again from that URI. The settings in the
  URI and the attributes of the psycopg connection carry over. SQL can change the rest (``SET``, a temporary table):
  the engine notices it, and then does not reopen;
* a connection the caller supplied is never replaced. Reads raise :class:`ConnectionLostError` until the caller
  provides another one.

A statement runs again only if it is a single read outside a transaction, or the ``BEGIN`` of a write.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from decimal import Decimal
from typing import Any, List, Optional

import ibis.expr.types as ir
import pyarrow as pa

from .results import WIDE_INT

__all__ = ["ConnectionLostError", "is_postgres", "lost", "reopen", "reopenable", "statement_timed_out", "to_arrow"]

_REOPEN_ATTR = "_pivot_reopen"
_FETCH_ROWS = 10_000
_CARRIED = ("autocommit", "isolation_level", "read_only", "deferrable", "prepare_threshold")
# SQL that leaves something in the session. Ibis's own in-memory tables are registered again when needed.
_SESSION_SQL = re.compile(
    r"(?:^|;)\s*(?:(?:SET|RESET)\b(?!\s+(?:LOCAL|TRANSACTION|CONSTRAINTS)\b)|DISCARD\b|DO\b|CALL\b|LOAD\b|PREPARE\b"
    r"|CREATE\s+(?:OR\s+REPLACE\s+)?(?:LOCAL\s+|GLOBAL\s+)?TEMP(?:ORARY)?\b(?!\s+TABLE\s+\"?ibis_\w*memtable))"
    r"|\bset_config\s*\(", re.IGNORECASE)
_COMMENT = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)

_log = logging.getLogger(__name__)


class ConnectionLostError(RuntimeError):
    """The database closed the connection and the engine may not replace it."""

    def __init__(self) -> None:
        super().__init__("The connection to the database was closed.")


def is_postgres(backend: Any) -> bool:
    return getattr(backend, "name", None) == "postgres" and hasattr(getattr(backend, "con", None), "transaction")


def lost(backend: Any) -> bool:
    return bool(backend.con.closed)


def statement_timed_out(backend: Any, error: BaseException) -> bool:
    """Whether the server stopped a statement at ``statement_timeout``. An administrator's cancel has the same
    SQLSTATE and a message in the server's language, so the setting tells them apart."""
    if getattr(error, "sqlstate", None) != "57014":
        return False
    try:
        with backend.con.transaction(), backend.con.cursor() as cursor:
            row = cursor.execute("SELECT current_setting('statement_timeout')").fetchone()
    except Exception:  # noqa: BLE001 - the connection is gone too: report the first error
        return False
    return row is not None and row[0] != "0"


def _changes_session(sql: str) -> bool:
    # Also as written: what looks like a comment may be text in quotes, with a statement after it.
    return bool(_SESSION_SQL.search(sql) or _SESSION_SQL.search(_COMMENT.sub(" ", sql)))


class _Session:
    """What is known of a connection the engine opened: whether SQL changed its session."""

    changed = False


def reopenable(backend: Any) -> None:
    """Let the engine open ``backend``'s connection again: it opened this one, and nothing has used it yet."""
    if is_postgres(backend) and getattr(backend, "_can_reconnect", False):
        setattr(backend, _REOPEN_ATTR, _Session())
        _watch(backend)


def _watch(backend: Any) -> None:
    session = getattr(backend, _REOPEN_ATTR)
    connection = backend.con
    base = connection.cursor_factory

    class WatchingCursor(base):  # type: ignore[misc,valid-type]  # the driver's class, known at run time
        def execute(self, query: Any, *args: Any, **kwargs: Any) -> Any:
            text = query.decode("utf-8", "replace") if isinstance(query, bytes) else query
            if not isinstance(text, str):
                text = query.as_string(self.connection)
            if _changes_session(text):
                session.changed = True
            return super().execute(query, *args, **kwargs)

    connection.cursor_factory = WatchingCursor


def reopen(backend: Any) -> bool:
    """Replace a connection the server closed, if a new one is sure to have the same session settings."""
    session: Optional[_Session] = getattr(backend, _REOPEN_ATTR, None)
    if session is None or session.changed:
        _log.error("PostgreSQL closed the connection. It is not reopened because %s: a new one could lose session "
                   "settings such as read-only or statement_timeout. Provide a new connection%s.",
                   "SQL changed its session" if session is not None else "the application supplied it",
                   ", or put the settings in the connection URI" if session is not None else "")
        return False
    old = backend.con
    try:
        backend.reconnect()
    except Exception:  # noqa: BLE001 - the server is still away: the next read tries again
        _log.warning("PostgreSQL closed the connection and does not accept a new one yet.", exc_info=True)
        return False
    for name in _CARRIED:
        setattr(backend.con, name, getattr(old, name))
    backend._memtables.clear()  # temporary tables of the old session
    _watch(backend)
    _log.warning("PostgreSQL closed the connection. A new one was opened with the same settings.")
    return True


def to_arrow(backend: Any, expr: Any) -> Any:
    """``backend.to_pyarrow(expr)`` with the numbers the server computed.

    PostgreSQL returns ``numeric`` for the average of integers and the sum of bigints, which Ibis types as double
    and int64; and for a ``numeric`` without a declared scale, Ibis assumes a scale of 9.
    """
    backend._run_pre_execute_hooks(expr)
    table_expr = expr.as_table()
    schema = table_expr.schema()
    sql = backend.compile(table_expr)
    rows: List[Any] = []
    # A named cursor reads in chunks. Its name must be unique in the session.
    with backend.con.transaction(), backend.con.cursor(name=f"pivot_{uuid.uuid4().hex}") as cursor:
        cursor.execute(sql)
        while chunk := cursor.fetchmany(_FETCH_ROWS):
            rows.extend(chunk)
    columns = [_column([row[i] for row in rows], dtype) for i, dtype in enumerate(schema.types)]
    table = pa.Table.from_arrays(columns, names=list(schema.names))
    if isinstance(expr, ir.Table):
        return table
    return table[0][0] if expr.op().shape.is_scalar() else table[0]


def _column(values: List[Any], dtype: Any) -> Any:
    target = dtype.to_pyarrow()
    if dtype.is_floating():
        return pa.array([None if v is None else float(v) for v in values], type=target)
    if dtype.is_integer():
        whole = [None if v is None else int(v) for v in values]
        try:
            return pa.array(whole, type=target)
        except (pa.ArrowInvalid, OverflowError):  # a sum of integers (REQ-AGG-004)
            return pa.array([None if v is None else Decimal(v) for v in whole], type=WIDE_INT)
    if dtype.is_decimal():
        return _decimals(values, dtype.scale)
    if dtype.is_string():
        return pa.array([_text(v) for v in values], type=target)
    return pa.array(values, type=target)


def _decimals(values: List[Any], declared: Optional[int]) -> Any:
    """Exact decimals: at the declared scale, or at the server's own when it has more digits or none is declared."""
    numbers = [None if v is None or Decimal(v).is_nan() else Decimal(v) for v in values]  # a NaN is NULL (REQ-NULL-005)
    scale, whole = declared or 0, 1
    for number in numbers:
        if number is None or not number.is_finite():
            continue
        _sign, digits, exponent = number.as_tuple()
        places = -int(exponent)
        if places > scale and declared is not None:  # zeros past the declared scale add nothing
            trailing = len(digits) - len("".join(map(str, digits)).rstrip("0")) if any(digits) else places
            places = max(scale, places - trailing)
        scale = max(scale, places)
        whole = max(whole, number.adjusted() + 1)
    dtype = pa.decimal128(38, scale) if whole + scale <= 38 else pa.decimal256(76, scale)
    return pa.array(numbers, type=dtype)


def _text(value: Any) -> Any:
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value) if isinstance(value, (dict, list)) else str(value)
