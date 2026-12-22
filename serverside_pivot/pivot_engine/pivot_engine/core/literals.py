"""Literal values fitted to the concrete column types (REQ-TOT-009).

A request names values as exact numbers; a column holds only what its type holds: ``DECIMAL(p, s)`` the
multiples of ``10^-s`` below ``10^(p-s)`` in magnitude, an integer type the integers within its bounds
(``INT8``: -128 to 127; ``UINT64``: 0 to 2^64 - 1). An engine casts a literal to the column type, so a value
the type cannot hold would fail the statement. This pass runs once per read, after validation and before any
physical strategy, so every strategy sees values the type can hold:

* a **filter** value keeps its exact meaning, and is passed at the column's scale: ``x < 1e30`` on
  ``DECIMAL(38, 18)`` is every non-NULL record, ``x = 1.0000000000000000001`` none,
  ``x > 1.0000000000000000001`` is ``x >= 1.000000000000000001``; ``x = 128`` on ``INT8`` none;
* a **member** value (a path, a parent, an expanded or collapsed node, a column member, a member sort) names
  a node; one the column cannot hold (out of its range, or not of its type: text for a number, NaN, which is
  NULL (REQ-NULL-005)) names none and is an ``IRValidationError``.
"""

from __future__ import annotations

import math
import struct
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import date, datetime
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, localcontext
from typing import Any, Dict, Iterator, Mapping, Optional, Sequence, Tuple, TypeVar, Union

import ibis

from .ir import DetailQuery, DistinctQuery, IRValidationError, PivotQuery, Predicate, PredicateGroup

__all__ = ["exact_decimals", "fit_literals", "float_literal", "parse_float"]

Q = TypeVar("Q", PivotQuery, DetailQuery, DistinctQuery)


@contextmanager
def exact_decimals() -> Iterator[None]:
    """Keep every digit of a Decimal while its statement is compiled.

    sqlglot 29 writes a negative number as ``-`` and ``abs(value)``, and ``abs`` rounds to the caller's
    decimal context: 28 digits by default, where ``DECIMAL(38, s)`` holds 38. The rounded literal selects
    the wrong records, or overflows the column type.
    """
    with localcontext() as ctx:
        ctx.prec = 1000  # beyond any column type; an exact operation costs only the digits it has
        yield


def float_literal(value: float, dtype: Any = "float64") -> Any:
    """The finite ``value`` as an expression, exactly.

    Ibis writes ``0.09999999999999999`` as it is. DuckDB reads that as a DECIMAL, and its cast to DOUBLE can
    miss the nearest double: here it gives 0.1. A cast from text is correctly rounded.
    """
    return ibis.literal(repr(value)).cast(dtype)


@dataclass(frozen=True)
class _Domain:
    """The exact numbers a column type holds: the multiples of ``10^-scale`` in ``[low, high]``."""

    low: Decimal
    high: Decimal
    scale: int
    integral: bool  # an integer type: values are passed as ``int``

    @staticmethod
    def of(dtype: Any) -> Optional[_Domain]:
        if dtype.is_decimal() and dtype.precision is not None and dtype.scale is not None:
            precision, scale = int(dtype.precision), int(dtype.scale)
            with localcontext() as ctx:
                ctx.prec = precision + scale + 4
                top = Decimal(10) ** (precision - scale) - Decimal(1).scaleb(-scale)
            return _Domain(top.copy_negate(), top, scale, False)  # copy_negate: never rounded
        if dtype.is_integer():
            bounds = dtype.bounds
            return _Domain(Decimal(bounds.lower), Decimal(bounds.upper), 0, True)
        return None

    def fit(self, value: Decimal) -> _Fit:
        return _Fit(value, self)

    def typed(self, value: Optional[Decimal]) -> Any:
        return int(value) if value is not None and self.integral else value


# The binary floats by width: (value format, same-width signed integer format) for stepping the bit pattern.
_FLOAT_FORMATS: Dict[int, Tuple[str, str]] = {2: ("<e", "<h"), 4: ("<f", "<i"), 8: ("<d", "<q")}


@dataclass(frozen=True)
class _FloatDomain:
    """The values a binary float type holds: its finite values and the two infinities (REQ-NULL-005)."""

    value_format: str
    bits_format: str

    @staticmethod
    def of(dtype: Any) -> Optional[_FloatDomain]:
        formats = _FLOAT_FORMATS.get(dtype.nbytes) if dtype.is_floating() else None
        return None if formats is None else _FloatDomain(*formats)

    def round(self, value: float) -> float:
        """``value`` as the nearest value of the type (an infinity beyond its finite range)."""
        try:
            return float(struct.unpack(self.value_format, struct.pack(self.value_format, value))[0])
        except OverflowError:
            return math.copysign(math.inf, value)

    def step(self, value: float, up: bool) -> float:
        """The type's next value above (``up``) or below ``value``: one step of the IEEE bit pattern, which
        orders a sign's magnitudes; the infinities sit one step beyond the greatest finite magnitude."""
        if value == 0:
            tiny = float(struct.unpack(self.value_format, struct.pack(self.bits_format, 1))[0])
            return tiny if up else -tiny
        bits = struct.unpack(self.bits_format, struct.pack(self.value_format, value))[0]
        bits += 1 if (value > 0) == up else -1  # away from zero: one more magnitude step
        return float(struct.unpack(self.value_format, struct.pack(self.bits_format, bits))[0])

    def fit(self, value: Decimal) -> _Fit:
        """The exact ``value`` among the type's values: itself if one of them, else the two around it."""
        nearest = self.round(float(value))  # Decimal -> float rounds correctly; then to this width
        if math.isinf(nearest):  # beyond the greatest finite value
            greatest = self.step(math.inf, up=False)
            return _Fit.of(None, greatest, math.inf) if nearest > 0 else _Fit.of(None, -math.inf, -greatest)
        held = Decimal(nearest)  # the exact binary value
        if held == value:
            return _Fit.of(nearest, nearest, nearest)
        if held < value:
            return _Fit.of(None, nearest, self.step(nearest, up=True))
        return _Fit.of(None, self.step(nearest, up=False), nearest)

    def typed(self, value: Any) -> Any:
        return value


Domain = Union[_Domain, _FloatDomain]


class _Fit:
    """``value`` within a domain: the value itself if the type holds it, else its neighbours."""

    exact: Optional[Decimal]  # the value, at the domain's scale, if the type holds it
    floor: Optional[Decimal]  # the greatest value the type holds <= value, if any
    ceil: Optional[Decimal]  # the least value the type holds >= value, if any

    @staticmethod
    def of(exact: Any, floor: Any, ceil: Any) -> _Fit:
        fit = _Fit.__new__(_Fit)
        fit.exact, fit.floor, fit.ceil = exact, floor, ceil
        return fit

    def __init__(self, value: Decimal, domain: _Domain) -> None:
        low, high, scale = domain.low, domain.high, domain.scale
        unit = Decimal(1).scaleb(-scale)
        if not value:  # zero first: its exponent says nothing about its magnitude
            zero = Decimal(0).scaleb(-scale)
            held = low <= 0 <= high
            self.exact = zero if held else None
            self.floor = zero if held else (high if high < 0 else None)
            self.ceil = zero if held else (low if low > 0 else None)
            return
        widest = max(low.copy_abs(), high.copy_abs())
        if value.adjusted() > widest.adjusted() + 1:  # far beyond the type: settled without scaling the value
            self.exact = None
            self.floor, self.ceil = (high, None) if value > 0 else (None, low)
            return
        with localcontext() as ctx:  # exact: enough digits for the type and for the value
            ctx.prec = len(widest.as_tuple().digits) + len(value.as_tuple().digits) + 2 * scale + 8
            ctx.Emax, ctx.Emin = 999_999_999, -999_999_999
            if value.adjusted() < -scale - 1:  # 0 < |value| < unit: between two multiples of the unit
                zero = Decimal(0).scaleb(-scale)
                floor, ceil = (zero, unit) if value > 0 else (unit.copy_negate(), zero)
            else:
                scaled = value.scaleb(scale)  # keeps value's exponent: 0.1 at scale 2 is 1E+1, not 10
                floor = scaled.to_integral_value(ROUND_FLOOR).scaleb(-scale).quantize(unit)
                ceil = scaled.to_integral_value(ROUND_CEILING).scaleb(-scale).quantize(unit)
            # At the column's scale: a literal of a finer scale would widen the column, and overflow it.
            self.exact = floor if floor == value and low <= value <= high else None
            self.floor = None if floor < low else min(floor, high)
            self.ceil = None if ceil > high else max(ceil, low)


def _number(value: Any) -> Optional[Decimal]:
    if isinstance(value, Decimal) and value.is_finite():
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return Decimal(value)
    if isinstance(value, float) and math.isfinite(value):
        # Keep the exact binary value. Letting SQL choose a common type can round
        # neighbouring integers to one double, or a double to the nearest FLOAT32.
        return Decimal.from_float(value)
    return None  # explicit infinities and non-numeric values need no finite bounds


def _never(field: str) -> Predicate:
    return Predicate(field, "in", ())


def _filter(f: Any, domains: Mapping[str, Domain]) -> Any:
    if isinstance(f, PredicateGroup):
        return replace(f, items=tuple(_filter(i, domains) for i in f.items))
    if not isinstance(f, Predicate) or f.field not in domains:
        return f
    domain = domains[f.field]
    if f.op in {"in", "not_in"} and isinstance(f.value, (tuple, list)):
        kept = []
        for v in f.value:
            n = _number(v)
            exact = None if n is None else domain.fit(n).exact
            if n is None or exact is not None:
                kept.append(v if n is None else domain.typed(exact))
            # else: a value the type cannot hold is no member of the set
        return replace(f, value=tuple(kept))
    if f.op == "between" and isinstance(f.value, (tuple, list)) and len(f.value) == 2:
        low, high = (_number(v) for v in f.value)
        lo = f.value[0] if low is None else domain.typed(domain.fit(low).ceil)
        hi = f.value[1] if high is None else domain.typed(domain.fit(high).floor)
        if (low is not None and lo is None) or (high is not None and hi is None):
            return _never(f.field)
        return replace(f, value=(lo, hi))
    n = _number(f.value)
    if n is None:
        return f
    fit = domain.fit(n)
    if fit.exact is not None:
        return replace(f, value=domain.typed(fit.exact))
    if f.op == "=":
        return _never(f.field)
    if f.op == "!=":
        return Predicate(f.field, "is_not_null")
    if f.op in {"<", "<="}:
        return _never(f.field) if fit.floor is None else Predicate(f.field, "<=", domain.typed(fit.floor))
    if f.op in {">", ">="}:
        return _never(f.field) if fit.ceil is None else Predicate(f.field, ">=", domain.typed(fit.ceil))
    return f


def _holds_float(domain: Optional[_FloatDomain], value: Any) -> bool:
    """Whether a binary float column holds ``value`` exactly: NaN is no value (REQ-NULL-005), the infinities
    are; a finite value must be one of the type's values, so a FLOAT32 holds neither 1e100 (beyond its range)
    nor 0.1 (between two of its values), and no float holds 2^53 + 1 or 1e-400."""
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return False
    if isinstance(value, Decimal):  # asked itself: math.isinf would round 1e400 to an infinity first
        if not value.is_finite():
            return value.is_infinite()
    elif isinstance(value, float) and not math.isfinite(value):
        return not math.isnan(value)
    exact = Decimal(value)  # a float's exact binary value; an int or a decimal as it is
    return domain is None or domain.fit(exact).exact is not None


def _holds(dtype: Any, domain: Optional[Domain], value: Any) -> bool:
    """Whether a column of ``dtype`` can hold ``value`` (None: the NULL member)."""
    if value is None:
        return True
    if dtype.is_boolean():
        return isinstance(value, bool)
    if dtype.is_string():
        return isinstance(value, str)
    if dtype.is_timestamp():
        return isinstance(value, datetime)
    if dtype.is_date():
        return isinstance(value, date) and not isinstance(value, datetime)
    if dtype.is_floating():
        return _holds_float(domain if isinstance(domain, _FloatDomain) else None, value)
    if dtype.is_numeric():
        if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
            return False
        if isinstance(value, float):  # a JSON number: the decimal it prints as
            if not math.isfinite(value):
                return False
            value = Decimal(repr(value))
        n = _number(value)
        return n is not None and (domain is None or domain.fit(n).exact is not None)
    return True  # a type the core does not type-check (e.g. binary)


def _members(fields: Sequence[str], values: Sequence[Any], schema: Any, domains: Mapping[str, Domain],
             what: str) -> None:
    for name, value in zip(fields, values, strict=False):
        if name in schema and not _holds(schema[name], domains.get(name), value):
            raise IRValidationError(f"{what}: {value!r} is no value of {name!r} ({schema[name]}).")


def parse_float(text: str) -> Union[float, Decimal]:
    """A float column's value from text, never rounded: the double the text names (its shortest spelling,
    ``"0.1"``, or its exact binary value), else the exact decimal it denotes, which :func:`fit_literals` then
    compares exactly (``"9007199254740993"`` is no double: ``=`` it matches nothing, ``<`` it is ``<= 2^53``).
    ``nan`` and the infinities by name become those floats. Raises ``decimal.InvalidOperation`` on non-numbers."""
    number = Decimal(text.strip())
    if not number.is_finite():
        return float(number) if number.is_infinite() else math.nan
    double = float(number)
    if math.isfinite(double) and (Decimal(repr(double)) == number or Decimal(double) == number):
        return double
    return number


def fit_literals(query: Q, schema: Any) -> Q:
    """``query`` with every literal fitted to ``schema`` (an Ibis schema of the resolved relation)."""
    domains: Dict[str, Domain] = {}
    for name, dtype in schema.items():
        domain: Optional[Domain] = _Domain.of(dtype) or _FloatDomain.of(dtype)
        if domain is not None:
            domains[name] = domain
    out: Any = query
    if domains and query.filters:
        out = replace(out, filters=tuple(_filter(f, domains) for f in query.filters))
    if domains and query.categories:
        out = replace(out, categories=tuple(
            replace(c, rules=tuple(replace(r, when=_filter(r.when, domains)) for r in c.rules))
            for c in query.categories))
    if isinstance(query, DetailQuery):
        _members(query.path_fields, query.path, schema, domains, "path")
    if isinstance(query, PivotQuery):
        if query.window.parent is not None:
            _members(query.rows, query.window.parent, schema, domains, "window parent")
        for path in (*(query.expanded or ()), *query.collapsed):
            _members(query.rows, path, schema, domains, "expanded or collapsed path")
        for member in query.column_members:
            _members(query.columns, member, schema, domains, "column member")
        for key in query.sort:
            if key.member is not None:
                _members(query.columns, key.member, schema, domains, "sort member")
    return out  # type: ignore[no-any-return]
