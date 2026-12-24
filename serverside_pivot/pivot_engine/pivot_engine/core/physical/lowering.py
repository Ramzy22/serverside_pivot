"""Ibis lowering of every registry aggregation (REQ-AGG-001..004).

The registry (``core/registry.py``) holds engine-free metadata read from
``core/spec/aggregation-registry.json``; this module binds each entry to its
Ibis expression.  :func:`check_drift` runs at import, so a spec entry without
a lowering (or the reverse) can never ship.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Callable, Dict, Optional

import ibis
import ibis.expr.datatypes as dt

from ..registry import REGISTRY, Registry
from .capabilities import backend_name

__all__ = ["LOWERINGS", "check_drift", "lower", "widened_decimal_scale"]

Lowering = Callable[[Any, Any, Any], Any]  # (column or None for count(*), table, measure) -> Ibis scalar


@ibis.udf.scalar.builtin(name="divide")  # type: ignore[untyped-decorator]  # Ibis decorators are untyped
def _duck_div(a: int, b: int) -> int:  # type: ignore[empty-body]
    """DuckDB integer division truncated toward zero (preserves HUGEINT when given HUGEINT operands)."""


@ibis.udf.scalar.builtin(name="mod")  # type: ignore[untyped-decorator]  # Ibis decorators are untyped
def _duck_mod(a: int, b: int) -> int:  # type: ignore[empty-body]
    """DuckDB integer remainder with dividend sign (preserves HUGEINT when given HUGEINT operands)."""


@ibis.udf.scalar.builtin(name="factorial")  # type: ignore[untyped-decorator]  # Ibis decorators are untyped
def _duck_factorial(a: int) -> int:  # type: ignore[empty-body]
    """DuckDB's factorial: a constant HUGEINT, a type Ibis cannot name."""


@ibis.udf.scalar.builtin(name="lpad")  # type: ignore[untyped-decorator]  # Ibis decorators are untyped
def _duck_lpad(text: str, width: int, fill: str) -> str:  # type: ignore[empty-body]
    """DuckDB's lpad. Ibis spells its own with five copies of ``text``."""


@ibis.udf.scalar.builtin(name="left")  # type: ignore[untyped-decorator]  # Ibis decorators are untyped
def _duck_left(text: str, width: int) -> str:  # type: ignore[empty-body]
    """DuckDB's left. Ibis spells its own with two copies of ``text``."""


@ibis.udf.scalar.builtin(name="div", signature=(  # type: ignore[untyped-decorator]
    (dt.decimal, dt.decimal), dt.Decimal(38, 0)))
def _postgres_div(a: Any, b: Any) -> Any:
    """PostgreSQL's exact integer quotient of two numerics."""


def widened_decimal_scale(precision: Optional[int], scale: int) -> int:
    """Preserve the input integer range and add up to 12 fractional digits within precision 38."""
    eff_precision = precision if precision is not None else 38
    return scale + min(12, max(0, 38 - eff_precision))


def _signed_decimal(total: Any, magnitude: Any, dtype: Any, scale: int) -> Any:
    """``magnitude / 10**scale`` with the sign of ``total``, as DECIMAL(38, scale). Multiplying by the power of
    ten is exact; a decimal division is not."""
    signed = (magnitude * (total < 0).ifelse(-1, 1)).cast(dt.Decimal(38, 0))
    if scale:
        signed = signed * ibis.literal(format(Decimal(1).scaleb(-scale), "f")).cast(dt.Decimal(38, scale))
    return signed.cast(dtype.copy(precision=38, scale=scale))


def _duckdb_decimal_avg(col: Any, dtype: Any) -> Any:
    """Exact fixed-point decimal AVG on DuckDB (avoids DuckDB's lossy DOUBLE AVG(DECIMAL)).

    Matches Oracle's widened NUMBER(38, scale + min(12, max(0, 38 - precision))) with
    round-half-away-from-zero semantics. Each step repeats the aggregates it uses, and a level can hold
    hundreds of these: keep the formula short, or compiling it takes longer than running it.
    """
    scale = int(dtype.scale)
    target_scale = widened_decimal_scale(dtype.precision, scale)
    one = _duck_factorial(1)  # a HUGEINT: arithmetic with it is 128-bit
    total = col.sum()
    digits = _duck_lpad(total.abs().cast("string").replace(".", ""), 38, "0")  # total * 10**scale
    units = (_duck_left(digits, 19).cast("uint64") * one * ibis.literal(10**19, type="uint64")
             + digits.right(19).cast("uint64"))
    n = col.count().nullif(0) * one
    widen = ibis.literal(10 ** (target_scale - scale), type="int64")
    # units * widen can exceed 128 bits; the whole part and the remainder do not.
    magnitude = _duck_div(units, n) * widen + _duck_div(_duck_mod(units, n) * 2 * widen + n, n * 2)
    return _signed_decimal(total, magnitude, dtype, target_scale)


def _postgres_decimal_avg(col: Any, dtype: Any) -> Any:
    """The same value on PostgreSQL, whose AVG(numeric) keeps about 16 significant digits."""
    target_scale = widened_decimal_scale(dtype.precision, int(dtype.scale))
    total = col.sum()
    n = col.count().nullif(0).cast(dt.Decimal(38, 0))
    doubled = total.abs() * 2
    for digits in (target_scale // 2, target_scale - target_scale // 2):  # 10**38 is not a DECIMAL(38, 0)
        doubled = doubled * ibis.literal(10**digits, type=dt.Decimal(38, 0))
    magnitude = _postgres_div(doubled + n, n * 2)
    return _signed_decimal(total, magnitude, dtype, target_scale)


def _sum(col: Any, _t: Any, _m: Any) -> Any:
    return col.sum()


def _count(col: Any, t: Any, _m: Any) -> Any:
    return t.count() if col is None else col.count()


def _avg(col: Any, t: Any, _m: Any) -> Any:
    col_dtype = col.type()
    if col_dtype.is_decimal() and col_dtype.scale is not None:
        name = backend_name(t)
        if name == "oracle":
            # AVG can produce more fractional digits than the input. Preserve its
            # integer range and add up to 12 fractional digits in Oracle's NUMBER.
            scale = widened_decimal_scale(col_dtype.precision, int(col_dtype.scale))
            return col.mean().cast(col_dtype.copy(precision=38, scale=scale))
        if name == "duckdb":
            return _duckdb_decimal_avg(col, col_dtype)
        if name == "postgres":
            return _postgres_decimal_avg(col, col_dtype)
    return col.mean()


def _weighted_avg(col: Any, t: Any, m: Any, weight: Any = None) -> Any:
    weight = t[m.weight] if weight is None else weight
    valid = col.notnull() & weight.notnull()  # only complete (x, w) pairs count
    numerator = valid.ifelse(col.cast("float64") * weight.cast("float64"), ibis.null()).sum()
    denominator = valid.ifelse(weight.cast("float64"), ibis.null()).sum()
    return ibis.ifelse(denominator.coalesce(0) == 0, ibis.null(), numerator / denominator)


def _ordered(col: Any, t: Any, m: Any, last: bool) -> Any:
    """REQ-AGG-008: the value at the extreme order; ties resolve to the extreme value, so it is deterministic."""
    order = t[m.order_by]
    valid = col.notnull() & order.notnull()
    if backend_name(t) == "postgres":  # it has no FIRST or LAST: the first item of the ordered values
        return col.collect(where=valid, order_by=[order.desc(), col.desc()] if last else [order, col])[0]
    return (col.last if last else col.first)(where=valid, order_by=[order, col])


def _series(col: Any, t: Any, m: Any) -> Any:
    """REQ-AGG-009: the values as a list in a defined order: the order field, ties by value, else by value."""
    if m.order_by is None:
        return col.collect(where=col.notnull(), order_by=[col])
    order = t[m.order_by]
    return col.collect(where=col.notnull() & order.notnull(), order_by=[order, col])


# Every lowering ignores NULL inputs (SQL semantics) except count(*), matching
# the registry's "nulls" rules.
LOWERINGS: Dict[str, Lowering] = {
    "sum": _sum,
    "count": _count,
    "avg": _avg,
    "min": lambda col, _t, _m: col.min(),
    "max": lambda col, _t, _m: col.max(),
    # exact, NULL ignored on every backend (REQ-AGG-003)
    "count_distinct": lambda col, _t, _m: col.nunique(where=col.notnull()),
    "median": lambda col, _t, _m: col.cast("float64").median(),
    "stddev": lambda col, _t, _m: col.cast("float64").std(how="sample"),
    "variance": lambda col, _t, _m: col.cast("float64").var(how="sample"),
    "percentile": lambda col, _t, m: col.cast("float64").quantile(float(m.q)),
    "weighted_avg": _weighted_avg,
    "first": lambda col, t, m: _ordered(col, t, m, last=False),
    "last": lambda col, t, m: _ordered(col, t, m, last=True),
    "array_agg": _series,
}


def check_drift(registry: Registry) -> None:
    names = set(registry.names())
    if names != set(LOWERINGS):
        raise RuntimeError(
            f"aggregation registry drift: spec-only={sorted(names - set(LOWERINGS))} "
            f"lowering-only={sorted(set(LOWERINGS) - names)}"
        )


def lower(measure: Any, table: Any, condition: Any = None) -> Any:
    """Aggregate ``measure``; with ``condition``, over the matching records only (a pivot cell)."""
    REGISTRY.get(measure.agg)  # unknown aggregation -> typed error
    if condition is None:
        column = None if measure.field is None else table[measure.field]
        return LOWERINGS[measure.agg](column, table, measure)
    if measure.field is None:  # count(*) of the matching records
        return table.count(where=condition)
    column = condition.ifelse(table[measure.field], ibis.null())
    if measure.agg == "weighted_avg":
        return _weighted_avg(column, table, measure, condition.ifelse(table[measure.weight], ibis.null()))
    return LOWERINGS[measure.agg](column, table, measure)


check_drift(REGISTRY)
