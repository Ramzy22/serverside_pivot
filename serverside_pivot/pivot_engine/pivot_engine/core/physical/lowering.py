"""Ibis lowering of every registry aggregation (REQ-AGG-001..004).

The registry (``core/registry.py``) holds engine-free metadata read from
``core/spec/aggregation-registry.json``; this module binds each entry to its
Ibis expression.  :func:`check_drift` runs at import, so a spec entry without
a lowering (or the reverse) can never ship.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

import ibis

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


def widened_decimal_scale(precision: Optional[int], scale: int) -> int:
    """Preserve the input integer range and add up to 12 fractional digits within precision 38."""
    eff_precision = precision if precision is not None else 38
    return scale + min(12, max(0, 38 - eff_precision))


def _duckdb_decimal_avg(col: Any, dtype: Any) -> Any:
    """Exact fixed-point decimal AVG on DuckDB (avoids DuckDB's lossy DOUBLE AVG(DECIMAL)).

    Matches Oracle's widened NUMBER(38, scale + min(12, max(0, 38 - precision))) with
    round-half-away-from-zero semantics.
    """
    scale = int(dtype.scale)
    target_scale = widened_decimal_scale(dtype.precision, scale)
    extra = target_scale - scale
    pow_e = 10**extra

    total = col.sum()
    cnt = col.count()
    # In DuckDB, SUM(BIGINT) evaluates in HUGEINT (128-bit exact integer).
    zero_h = col.notnull().ifelse(ibis.literal(0, type="int64"), ibis.literal(0, type="int64")).sum().coalesce(0)
    abs_digits = total.abs().cast("string").replace(".", "").lpad(39, "0")
    ten13 = ibis.literal(10**13, type="int64") + zero_h
    h0 = abs_digits.substr(0, 13).cast("int64") + zero_h
    h1 = abs_digits.substr(13, 13).cast("int64") + zero_h
    h2 = abs_digits.substr(26, 13).cast("int64") + zero_h
    abs_u = (h0 * ten13 + h1) * ten13 + h2

    n = cnt.nullif(0) + zero_h
    q = _duck_div(abs_u, n)
    r = _duck_mod(abs_u, n)
    pe = ibis.literal(pow_e, type="int64") + zero_h
    frac_num = r * pe
    frac_q = _duck_div(frac_num, n)
    frac_r = _duck_mod(frac_num, n)
    two = ibis.literal(2, type="int64") + zero_h
    one = ibis.literal(1, type="int64") + zero_h
    round_up = (frac_r * two >= n).ifelse(one, zero_h)
    scaled_abs = q * pe + frac_q + round_up

    sign = ((total < 0) & (scaled_abs > zero_h)).ifelse("-", "")
    if target_scale == 0:
        formatted = sign + scaled_abs.cast("string")
    else:
        pt = one
        rem = target_scale
        while rem > 0:
            step = min(18, rem)
            pt = pt * (ibis.literal(10**step, type="int64") + zero_h)
            rem -= step
        whole = _duck_div(scaled_abs, pt).cast("string")
        frac = _duck_mod(scaled_abs, pt).cast("string").lpad(target_scale, "0")
        formatted = sign + whole + "." + frac
    target_type = dtype.copy(precision=38, scale=target_scale)
    return (cnt == 0).ifelse(ibis.null().cast(target_type), formatted.cast(target_type))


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
