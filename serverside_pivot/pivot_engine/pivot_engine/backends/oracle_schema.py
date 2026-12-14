"""Lossless Oracle metadata for Ibis table discovery and dataset registration."""

from __future__ import annotations

from collections.abc import Mapping
from types import MethodType
from typing import Any

import ibis
import ibis.expr.datatypes as dt
from ibis.common.exceptions import TableNotFound


def _number_type(column: str, precision: int | None, scale: int | None,
                 nullable: bool, overrides: dict[str, str]) -> Any:
    if precision is None and scale is None:
        if column not in overrides:
            raise ValueError(
                f"Oracle NUMBER column {column!r} needs an exact decimal type. "
                "Use register_oracle_table with number_types or declare the registered SQL schema."
            )
        dtype = dt.dtype(overrides.pop(column))
        if (not dtype.is_decimal() or dtype.precision is None or dtype.scale is None
                or not 0 <= dtype.scale <= dtype.precision <= 38):
            raise ValueError(f"Expected decimal(p, s) with 0 <= s <= p <= 38 for {column!r}")
        return dtype.copy(nullable=nullable)

    # NUMBER(*,s) uses the full precision. A negative scale adds integer places.
    p, s = int(precision or 38), int(scale or 0)
    if s == 0 and p <= 18:
        return dt.Int64(nullable=nullable)
    width = max(p - min(s, 0), s)
    if width > 38:
        raise ValueError(f"Oracle column {column!r} exceeds decimal128 capacity. Declare an exact SQL projection.")
    return dt.Decimal(width, max(s, 0), nullable=nullable)


def oracle_schema(backend: Any, name: str, *, catalog: str | None = None,
                  database: str | None = None, number_types: Mapping[str, str] | None = None) -> Any:
    """Read original types before Ibis collapses DATE and wide NUMBER metadata."""
    from ibis.backends.oracle import metadata_row_to_type

    overrides = dict(number_types or {})
    with backend.con.cursor() as cursor:
        cursor.execute(
            "SELECT column_name, data_type, data_precision, data_scale, nullable "
            "FROM all_tab_columns WHERE owner = :owner AND table_name = :table_name ORDER BY column_id",
            owner=database or backend.con.username.upper(), table_name=name,
        )
        rows = cursor.fetchall()
    if not rows:
        raise TableNotFound(name)
    fields = {}
    for column, kind, precision, scale, flag in rows:
        nullable = flag == "Y"
        if kind == "DATE":
            dtype = dt.Timestamp(scale=0, nullable=nullable)
        elif kind == "NUMBER":
            dtype = _number_type(column, precision, scale, nullable, overrides)
        elif kind.startswith("TIMESTAMP"):
            # Ibis also interprets TIMESTAMP(0) as int64 when data_scale is zero.
            zone = "UTC" if "TIME ZONE" in kind else None
            dtype = dt.Timestamp(timezone=zone, scale=int(scale) if scale is not None else 6, nullable=nullable)
        else:
            dtype = metadata_row_to_type(type_mapper=backend.compiler.type_mapper, type_string=kind,
                                         precision=precision, scale=scale, nullable=nullable)
        fields[column] = dtype
    if overrides:
        raise ValueError(f"number_types must target unconstrained NUMBER columns only: {sorted(overrides)}")
    return ibis.schema(fields)


def install_oracle_schema(backend: Any) -> None:
    """Scope the discovery hook to this Ibis Oracle connection."""
    if type(backend).__module__ == "ibis.backends.oracle":
        backend.get_schema = MethodType(oracle_schema, backend)
