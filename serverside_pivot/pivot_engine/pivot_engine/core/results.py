"""A statement's values as Arrow, without loss: the last step of every read.

Ibis types the sum of integers ``int64``. DuckDB adds them in 128 bits and PostgreSQL in ``numeric``, so a sum
can exceed that type (REQ-AGG-004: it widens, it never overflows). A column whose integers do not fit its declared
type is delivered as ``WIDE_INT``; every other column has exactly its declared type. ``WIDE_INT`` is a type no
source column has, so readers can tell a wide integer from a decimal measure.
"""

from __future__ import annotations

from typing import Any, List

import pyarrow as pa
from ibis.backends.duckdb.converter import DuckDBPyArrowData

__all__ = ["WIDE_INT", "ExactArrowData", "conform", "values"]

WIDE_INT = pa.decimal256(39, 0)


def _cast(values: Any, dtype: Any) -> Any:
    """``values`` (an Arrow column or scalar) as ``dtype``, or as ``WIDE_INT`` when its integers do not fit."""
    if values.type == dtype:
        return values
    try:
        return values.cast(dtype)
    except pa.ArrowInvalid:
        if pa.types.is_integer(dtype) and pa.types.is_decimal(values.type) and values.type.scale == 0:
            return values.cast(WIDE_INT)
        raise


def conform(table: Any, schema: Any) -> Any:
    """``table`` with the columns and types of ``schema``."""
    if table.schema == schema:
        return table
    columns = [_cast(table.column(i), field.type) for i, field in enumerate(schema)]
    return pa.Table.from_arrays(columns, schema=pa.schema(
        [field.with_type(column.type) for field, column in zip(schema, columns, strict=True)]))


def values(column: Any) -> List[Any]:
    """An Arrow column as Python values; a ``WIDE_INT`` one holds integers, not decimals."""
    out: List[Any] = column.to_pylist()
    return [None if v is None else int(v) for v in out] if column.type == WIDE_INT else out


class ExactArrowData(DuckDBPyArrowData):  # type: ignore[misc]  # Ibis is untyped
    """Ibis's conversion of a result to an expression's type, with integers that may be wider."""

    @classmethod
    def convert_scalar(cls, scalar: Any, dtype: Any) -> Any:
        desired = dtype.to_pyarrow()
        return _cast(scalar, desired) if pa.types.is_integer(desired) else super().convert_scalar(scalar, dtype)

    @classmethod
    def convert_column(cls, column: Any, dtype: Any) -> Any:
        desired = dtype.to_pyarrow()
        return _cast(column, desired) if pa.types.is_integer(desired) else super().convert_column(column, dtype)

    @classmethod
    def convert_table(cls, table: Any, schema: Any) -> Any:
        desired = schema.to_pyarrow()
        if table.schema == desired:
            return table
        columns = [cls.convert_column(table[name], dtype) for name, dtype in schema.items()]
        return pa.Table.from_arrays(columns, schema=pa.schema(
            [field.with_type(column.type) for field, column in zip(desired, columns, strict=True)]))
