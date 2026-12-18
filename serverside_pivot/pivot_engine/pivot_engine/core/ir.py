"""Semantic IR: what a pivot query *means*, independent of any engine.

Pure data, no Ibis.  Validated against a dataset schema (column -> type
family) before planning; every invalid input is a typed error, never a silent
fallback (REQ-AGG-001, F-SILENT).
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Dict, FrozenSet, List, Mapping, Optional, Tuple, Union

from .registry import REGISTRY, UnknownAggregationError
from .rejection import RequestRejected

__all__ = [
    "Category",
    "CategoryRule",
    "ColumnOrder",
    "IRValidationError",
    "MeasureFilter",
    "MeasureRef",
    "PivotQuery",
    "Predicate",
    "PredicateGroup",
    "SortKey",
    "Unpivot",
    "UnpivotMember",
    "Window",
    "PREDICATE_OPS",
    "extend_schema",
    "from_wire",
]

STRING_OPS = frozenset({"contains", "not_contains", "starts_with", "ends_with"})
PREDICATE_OPS = frozenset(
    {"=", "!=", ">", ">=", "<", "<=", "in", "not_in", "is_null", "is_not_null", "between",
     "is_empty", "is_not_empty"}  # REQ-NULL-004: empty = NULL or a text of spaces only
    | STRING_OPS
)
GROUP_OPS = frozenset({"and", "or"})
# Operators where ``case_sensitive=False`` folds case (string columns only).
# Membership stays exact: case variants are distinct groups (REQ-NULL-002, F-CASE).
CASE_FOLDING_OPS = frozenset({"=", "!="}) | STRING_OPS
_COMPARISON_OPS = frozenset({"=", "!=", ">", ">=", "<", "<="})


class IRValidationError(ValueError, RequestRejected):
    """The query is not meaningful for this dataset."""


@dataclass(frozen=True)
class MeasureRef:
    alias: str
    agg: str
    field: Optional[str]  # None only for count(*) and a formula
    weight: Optional[str] = None  # weighted_avg
    q: Optional[float] = None  # percentile, in [0, 1]
    order_by: Optional[str] = None  # first / last (REQ-AGG-008)
    expr: Optional[Expr] = None  # a formula (REQ-AGG-010)


@dataclass(frozen=True)
class Expr:
    """A formula expression (REQ-AGG-010), evaluated on one node's measures.

    ``op`` is ``num`` (args: a finite number), ``ref`` (args: a measure alias),
    ``null`` (no args: an invalid formula part), ``+ - * /`` (two expressions),
    ``neg abs ceil floor trunc`` (one), ``round``
    (an expression and integer digits 0..12), ``pow`` (an expression and a
    number exponent, |e| <= 64), ``min max`` (two to eight expressions).
    """

    op: str
    args: Tuple[Any, ...] = ()

    def refs(self) -> List[str]:
        if self.op == "ref":
            return [str(self.args[0])]
        return [r for a in self.args if isinstance(a, Expr) for r in a.refs()]


FORMULA_AGG = "formula"
_UNARY = frozenset({"neg", "abs", "ceil", "floor", "trunc"})
_BINARY = frozenset({"+", "-", "*", "/"})


def check_expr(e: Any, depth: int = 0) -> None:
    """Validate a formula expression's shape (REQ-AGG-010); references are checked by the query."""
    if not isinstance(e, Expr) or depth > 32:
        raise IRValidationError("a formula is a bounded expression tree.")
    a = e.args
    if e.op == "null":
        if a:
            raise IRValidationError("a formula null takes no operands.")
    elif e.op == "num":
        if len(a) != 1 or isinstance(a[0], bool) or not isinstance(a[0], (int, float)) or not math.isfinite(a[0]):
            raise IRValidationError("a formula number is one finite number.")
    elif e.op == "ref":
        if len(a) != 1 or not isinstance(a[0], str) or not a[0]:
            raise IRValidationError("a formula reference names one measure.")
    elif e.op in _BINARY:
        if len(a) != 2:
            raise IRValidationError(f"formula operator {e.op!r} takes two operands.")
        for x in a:
            check_expr(x, depth + 1)
    elif e.op in _UNARY:
        if len(a) != 1:
            raise IRValidationError(f"formula function {e.op!r} takes one operand.")
        check_expr(a[0], depth + 1)
    elif e.op == "round":
        if len(a) != 2 or isinstance(a[1], bool) or not isinstance(a[1], int) or not 0 <= a[1] <= 12:
            raise IRValidationError("round takes an operand and integer digits 0..12.")
        check_expr(a[0], depth + 1)
    elif e.op == "pow":
        if (len(a) != 2 or isinstance(a[1], bool) or not isinstance(a[1], (int, float))
                or not math.isfinite(a[1]) or abs(a[1]) > 64):
            raise IRValidationError("pow takes an operand and a number exponent of at most 64.")
        check_expr(a[0], depth + 1)
    elif e.op in {"min", "max"}:
        if not 2 <= len(a) <= 8:
            raise IRValidationError(f"{e.op} takes two to eight operands.")
        for x in a:
            check_expr(x, depth + 1)
    else:
        raise IRValidationError(f"unknown formula operator {e.op!r}.")


def expr_to_wire(e: Expr) -> Dict[str, Any]:
    return {"op": e.op, "args": [expr_to_wire(x) if isinstance(x, Expr) else x for x in e.args]}


def expr_from_wire(obj: Any) -> Expr:
    return Expr(str(obj["op"]), tuple(expr_from_wire(x) if isinstance(x, Mapping) else x for x in obj.get("args", ())))


@dataclass(frozen=True)
class Predicate:
    """Row predicate evaluated before aggregation (part of E0).

    NULL rules (REQ-NULL-003): membership (``in`` / ``not_in``) is set
    membership, so a ``None`` in the list selects the NULL group and
    ``not_in`` keeps NULL rows unless ``None`` is listed; comparisons,
    ``between`` and string operators never match NULL.
    """

    field: str
    op: str
    value: Any = None
    case_sensitive: bool = True  # honoured by CASE_FOLDING_OPS on string columns


@dataclass(frozen=True)
class PredicateGroup:
    """``and`` / ``or`` over predicates or nested groups."""

    op: str
    items: Tuple[Filter, ...]


Filter = Union[Predicate, PredicateGroup]


@dataclass(frozen=True)
class MeasureFilter:
    """Group predicate at hierarchy ``level`` (1-based), evaluated on E0 (REQ-TOT-001).

    ``cells``: the group is the level's path and every column dimension, a
    pivot cell's grain (REQ-DIM-006), instead of the level's path alone.
    """

    level: int
    measure: str
    op: str
    value: Any
    cells: bool = False


@dataclass(frozen=True)
class SortKey:
    """One entry of the sibling order (REQ-SORT-001).

    ``field`` is a row dimension (orders its own level by value) or a measure
    alias (orders siblings at every level by the node's value).  NULLS LAST in
    both directions (REQ-BACK-001).  ``absolute`` orders a numeric value by its
    magnitude (REQ-SORT-002).  ``by`` (dimension entries only) orders the
    level's members by MIN(by) over each member's records (REQ-SORT-003).
    ``member`` (measure entries only) orders by the node's value within one
    column member, a pivot cell (REQ-SORT-004).  ``semantic`` (text dimension
    entries only) orders the members by a key computed from the member value:
    "tenor" (REQ-SORT-005).  ``nulls_first`` puts the entry's NULLs before
    every value, in both directions (REQ-SORT-006).
    """

    field: str
    desc: bool = False
    absolute: bool = False
    by: Optional[str] = None
    member: Optional[Tuple[Any, ...]] = None
    semantic: Optional[str] = None
    nulls_first: bool = False


SEMANTIC_SORTS = frozenset({"tenor"})


@dataclass(frozen=True)
class ColumnOrder:
    """How one column dimension orders the column catalog (REQ-PIV-002).

    The catalog's members are ordered column by column.  A field orders its
    members by ``total`` (a measure alias of the query: the member's own value
    as a one-level tree over E0), else by MIN(``by``) over the member's E0
    records (REQ-SORT-003), else by its ``semantic`` key (REQ-SORT-005), else
    by the member value; ``absolute`` orders a numeric key by magnitude.
    NULLs come last in both directions unless ``nulls_first`` (REQ-SORT-006);
    ties fall back to the member value ascending, NULLS LAST.
    """

    field: str
    desc: bool = False
    total: Optional[str] = None
    by: Optional[str] = None
    semantic: Optional[str] = None
    absolute: bool = False
    nulls_first: bool = False


_MAX_ROW = 2**63 - 1


@dataclass(frozen=True)
class Window:
    """A row window: of the flattened visible tree (REQ-PAGE-001), or with ``parent`` of that node's
    children in sibling order, whatever the expansion state (REQ-PAGE-006; ``()`` is the grand total)."""

    offset: int = 0
    limit: Optional[int] = None
    parent: Optional[Tuple[Any, ...]] = None


DERIVED_FUNCS = frozenset({
    "ratio", "percent_of_total", "percent_of_parent", "rank", "dense_rank", "cumulative", "moving_avg",
})


def _is_nan(value: Any) -> bool:
    return (isinstance(value, float) and value != value) or (isinstance(value, Decimal) and value.is_nan())


def check_filter(f: Any, schema: Mapping[str, str]) -> None:
    """Validate one row filter against ``schema`` (column -> type family)."""
    if isinstance(f, PredicateGroup):
        if f.op not in GROUP_OPS:
            raise IRValidationError(f"unsupported filter group operator {f.op!r}.")
        if not f.items:
            raise IRValidationError("a filter group needs at least one condition.")
        for item in f.items:
            check_filter(item, schema)
        return
    if not isinstance(f, Predicate):
        raise IRValidationError(f"filter {f!r} is not a predicate or group.")
    if f.field not in schema:
        raise IRValidationError(f"filter references unknown column {f.field!r}.")
    if f.op not in PREDICATE_OPS:
        raise IRValidationError(f"unsupported filter operator {f.op!r}.")
    if f.op in {"in", "not_in"} and not isinstance(f.value, (list, tuple, frozenset, set)):
        raise IRValidationError(f"{f.op} requires a list value.")
    if f.op == "between" and not (isinstance(f.value, (list, tuple)) and len(f.value) == 2):
        raise IRValidationError("between requires [low, high].")
    values = f.value if isinstance(f.value, (list, tuple, frozenset, set)) else (f.value,)
    if any(_is_nan(v) for v in values):  # REQ-NULL-005: NaN is no value, so no filter compares with it
        raise IRValidationError(f"filter on {f.field!r} compares with NaN, which is no value (REQ-NULL-005).")
    if f.op in STRING_OPS:
        if schema[f.field] != "string":
            raise IRValidationError(f"{f.op} requires a string column, not {schema[f.field]} {f.field!r}.")
        if not isinstance(f.value, str):
            raise IRValidationError(f"{f.op} requires a string value.")


@dataclass(frozen=True)
class CategoryRule:
    when: Filter
    label: Any


@dataclass(frozen=True)
class Category:
    """A user-defined dimension column (REQ-DIM-001).

    Each record gets the label of the first rule whose condition holds (row
    filter semantics, so a condition never matches NULL unless it says so),
    otherwise ``fallback``.  Rules may reference earlier categories.  Labels
    and the fallback share one type family: string, integer or floating.
    """

    name: str
    rules: Tuple[CategoryRule, ...]
    fallback: Any

    def family(self) -> str:
        labels = [r.label for r in self.rules] + [self.fallback]
        if any(v is None or isinstance(v, bool) for v in labels):
            raise IRValidationError(f"category {self.name!r} labels must be text or numbers, not NULL or booleans.")
        if all(isinstance(v, str) for v in labels):
            return "string"
        if all(isinstance(v, int) for v in labels):
            return "integer"
        if all(isinstance(v, (int, float)) for v in labels):
            return "floating"
        raise IRValidationError(f"category {self.name!r} mixes label types.")


def extend_schema(schema: Mapping[str, str], categories: Tuple[Category, ...]) -> Dict[str, str]:
    """``schema`` plus the category columns, validating each category in order."""
    out = dict(schema)
    for c in categories:
        if not c.name or c.name in out:
            raise IRValidationError(f"category name {c.name!r} is empty or collides with a column.")
        for rule in c.rules:
            check_filter(rule.when, out)
        out[c.name] = c.family()
    return out


@dataclass(frozen=True)
class UnpivotMember:
    label: str  # the member's value in the label column
    field: Optional[str]  # the source column whose value the member's records carry (None: a formula)
    order: int  # the member's value in the key column (its display order)
    # REQ-DIM-003: the member's own aggregation of ``field`` (all members or none)
    agg: Optional[str] = None
    weight: Optional[str] = None
    q: Optional[float] = None
    order_by: Optional[str] = None
    # REQ-DIM-007: a formula member (agg "formula") over the query's measures, on the member's records
    expr: Optional[Expr] = None

    def measure(self) -> MeasureRef:
        return MeasureRef(self.label, str(self.agg), self.field, self.weight, self.q, self.order_by, self.expr)


MEMBER_AGG = "member"  # REQ-DIM-003: the value measure of a per-member measure axis


_NUMERIC = frozenset({"integer", "floating", "decimal"})


@dataclass(frozen=True)
class Unpivot:
    """The measure axis (REQ-DIM-002): measures as members of a dimension.

    Each record becomes one record per member, carrying every column plus
    ``label`` (the member's label), ``value`` (the member's source value) and
    ``key`` (the member's order); with ``drop_nulls`` a record whose value is
    NULL is dropped.  Applied after the categories and before the row
    filters, so the label is an ordinary dimension and ``value`` an ordinary
    measure field.  Values share one type: floating when every source is
    numeric, else the sources' common family, else text.
    """

    label: str
    value: str
    key: str
    members: Tuple[UnpivotMember, ...]
    drop_nulls: bool = False

    @property
    def per_member(self) -> bool:
        return any(m.agg is not None for m in self.members)

    def value_family(self, schema: Mapping[str, str]) -> str:
        families = {schema[m.field] for m in self.members if m.field is not None}  # a formula member is numeric
        if families <= _NUMERIC:
            return "floating"
        return families.pop() if len(families) == 1 else "string"

    def extend(self, schema: Mapping[str, str]) -> Dict[str, str]:
        if not self.members:
            raise IRValidationError("a measure axis needs at least one member.")
        if len({m.label for m in self.members}) != len(self.members):
            raise IRValidationError("measure axis member labels must be unique.")
        names = [self.label, self.value, self.key]
        if len(set(names)) != 3 or any(not n or n in schema for n in names):
            raise IRValidationError(f"measure axis columns {names} are empty, repeated or collide with a column.")
        for m in self.members:
            if m.agg == FORMULA_AGG:  # REQ-DIM-007
                if m.field is not None or m.expr is None:
                    raise IRValidationError(f"formula member {m.label!r} has an expression and no source field.")
                check_expr(m.expr)
            elif m.expr is not None or m.field not in schema:
                raise IRValidationError(f"measure axis member {m.label!r} references unknown column {m.field!r}.")
        if self.per_member:
            if any(m.agg is None for m in self.members):
                raise IRValidationError("a per-member measure axis needs an aggregation on every member.")
            for m in self.members:  # each member is an ordinary measure of its source field
                if m.agg != FORMULA_AGG:
                    PivotQuery(dataset="__axis", rows=(), measures=(m.measure(),)).validate(schema)
            if any(m.agg == FORMULA_AGG for m in self.members) and self.value_family(schema) != "floating":
                raise IRValidationError("formula members need a numeric measure axis.")
            if len({m.agg == "array_agg" for m in self.members}) > 1:  # one value column: one kind of value
                raise IRValidationError("a measure axis cannot mix series (array_agg) and scalar members.")
        return {**schema, self.label: "string", self.value: self.value_family(schema), self.key: "integer"}


@dataclass(frozen=True)
class Ragged:
    """A ragged hierarchy over ``fields`` (REQ-DIM-005).

    Each record's path is its present values of ``fields`` in order; a value
    is missing when NULL or NaN, or when it is one of ``missing`` (default: the
    empty text).  The prepared relation gains, per position i, the i-th
    present value ``__rag{i}`` (NULL once the path has ended) and the index of
    the field it came from ``__ragf{i}``, plus the path length ``__ragn``.
    The query's rows are the positional columns; a NULL there is no node.
    """

    fields: Tuple[str, ...]
    missing: Optional[Tuple[Any, ...]] = None

    def names(self) -> Tuple[str, ...]:
        return tuple(f"__rag{i}" for i in range(1, len(self.fields) + 1))

    def extend(self, schema: Mapping[str, str]) -> Dict[str, str]:
        if not self.fields or len(set(self.fields)) != len(self.fields):
            raise IRValidationError("a ragged hierarchy needs distinct fields.")
        for f in self.fields:
            if f not in schema:
                raise IRValidationError(f"ragged hierarchy references unknown column {f!r}.")
        families = {schema[f] for f in self.fields}
        if len(families) != 1 or families <= {"other", "boolean"}:
            raise IRValidationError("a ragged hierarchy's fields share one orderable type.")
        out = dict(schema)
        family = families.pop()
        for i, name in enumerate(self.names(), start=1):
            if name in out or f"__ragf{i}" in out:
                raise IRValidationError(f"ragged hierarchy column {name!r} collides with a column.")
            out[name] = family
            out[f"__ragf{i}"] = "integer"
        out["__ragn"] = "integer"
        return out


def relation_schema(schema: Mapping[str, str], categories: Tuple[Category, ...],
                    unpivot: Optional[Unpivot], ragged: Optional[Ragged] = None) -> Dict[str, str]:
    """The schema the query sees: the dataset's, its categories, the measure axis, then a ragged hierarchy."""
    out = extend_schema(schema, categories)
    out = out if unpivot is None else unpivot.extend(out)
    return out if ragged is None else ragged.extend(out)


@dataclass(frozen=True)
class DerivedMeasure:
    """A measure computed from base measures over the visible tree (REQ-AGG-005, REQ-AGG-007).

    * ``ratio``: ``of / of2``; a NULL or zero denominator gives ``null_value``.
    * ``percent_of_total``: ``of`` divided by the grand total's ``of``.
    * ``percent_of_parent``: ``of`` divided by the immediate parent's ``of``. Missing parents give NULL.
    * ``rank`` / ``dense_rank``: 1-based among siblings (same parent node) by
      ``of`` (largest first unless ``desc=False``); ties share a rank; a NULL
      ``of`` has no rank.
    * ``cumulative`` / ``moving_avg``: sum / average of ``of`` over siblings in
      display order, within the rows frame ``frame`` relative to the node
      (``None`` = unbounded; default from the first sibling to the node).
    """

    alias: str
    func: str
    of: str
    of2: Optional[str] = None
    desc: bool = True
    frame: Optional[Tuple[Optional[int], Optional[int]]] = None
    null_value: Optional[float] = None


@dataclass(frozen=True)
class PivotQuery:
    dataset: str
    rows: Tuple[str, ...]
    measures: Tuple[MeasureRef, ...]
    filters: Tuple[Filter, ...] = ()  # combined with AND
    measure_filters: Tuple[MeasureFilter, ...] = ()
    sort: Tuple[SortKey, ...] = ()
    totals: str = "visible"  # REQ-TOT-003 / REQ-TOT-004
    # REQ-LAYOUT-001: a group row "before" its descendants (pre-order) or "after" them (post-order);
    # REQ-LAYOUT-002: "none" = no group rows, a flat table of the leaves.
    subtotals: str = "before"
    expanded: Optional[FrozenSet[Tuple[Any, ...]]] = None  # None = everything expanded
    window: Window = field(default_factory=Window)
    # Column pivot (REQ-PIV-001): the column dimensions and the explicit,
    # ordered column window of typed members (see exec.column_members).
    columns: Tuple[str, ...] = ()
    column_members: Tuple[Tuple[Any, ...], ...] = ()
    derived: Tuple[DerivedMeasure, ...] = ()
    categories: Tuple[Category, ...] = ()  # REQ-DIM-001: computed before filters, in order
    unpivot: Optional[Unpivot] = None  # REQ-DIM-002: the measure axis, after the categories
    ragged: Optional[Ragged] = None  # REQ-DIM-005: a ragged hierarchy; rows are its positional columns
    result_filters: Tuple[Predicate, ...] = ()  # deepest rows, after derived measures and before paging
    collapsed: FrozenSet[Tuple[Any, ...]] = frozenset()  # keep these nodes, hide their descendants

    def collapsed_by_depth(self) -> Dict[int, FrozenSet[Tuple[Any, ...]]]:
        if self.subtotals == "none":
            return {}
        roots: Dict[int, set[Tuple[Any, ...]]] = {}
        for path in self.collapsed:
            roots.setdefault(len(path), set()).add(path)
        return {depth: frozenset(paths) for depth, paths in sorted(roots.items())}

    def cells(self) -> List[Tuple[int, Tuple[Any, ...], MeasureRef, str]]:
        """(member index, member, measure, output column) for every pivot cell."""
        return [(j, member, m, cell_name(j, m.alias))
                for j, member in enumerate(self.column_members) for m in self.measures]

    def aggregate_columns(self) -> List[str]:
        """Columns produced by aggregation: one per measure (the row total), then one per cell."""
        return [*(m.alias for m in self.measures), *(c[3] for c in self.cells())]

    def series_measures(self) -> FrozenSet[str]:
        """Aliases of list-valued measures (REQ-AGG-009), including a per-member axis of series."""
        axis = self.unpivot
        member_series = axis is not None and axis.per_member and all(m.agg == "array_agg" for m in axis.members)
        return frozenset(m.alias for m in self.measures
                         if m.agg == "array_agg" or (m.agg == MEMBER_AGG and member_series))

    def value_columns(self) -> List[str]:
        """Output value columns: measures, derived measures, then cells."""
        return [*(m.alias for m in self.measures), *(d.alias for d in self.derived), *(c[3] for c in self.cells())]

    def validate(self, schema: Mapping[str, str]) -> PivotQuery:
        """``schema`` maps column -> type family ("string", "integer", "floating", "decimal", ...)."""
        schema = relation_schema(schema, self.categories, self.unpivot, self.ragged)
        if self.ragged is not None and tuple(self.rows) != self.ragged.names():
            raise IRValidationError("a ragged hierarchy's rows are its positional columns, in order.")
        if self.ragged is not None and self.subtotals == "none":
            raise IRValidationError("a ragged hierarchy has no flat layout: its leaves end at different depths.")
        columns = set(schema)

        def need(name: Optional[str], what: str) -> None:
            if name is None or name not in columns:
                raise IRValidationError(f"{what} references unknown column {name!r}.")

        if not self.dataset:
            raise IRValidationError("dataset is required.")
        if len(set(self.rows)) != len(self.rows):
            raise IRValidationError("row dimensions must be unique.")
        for name in self.rows:
            need(name, "row dimension")
        if not self.measures:
            raise IRValidationError("at least one measure is required.")
        aliases = [m.alias for m in self.measures]
        if len(set(aliases)) != len(aliases):
            raise IRValidationError("measure aliases must be unique.")
        overlap = set(aliases) & set(self.rows)
        if overlap:
            raise IRValidationError(f"measure alias collides with a dimension: {sorted(overlap)}")
        axis = self.unpivot
        formulas = {m.alias: m for m in self.measures if m.agg == FORMULA_AGG}
        for m in self.measures:
            if m.agg == FORMULA_AGG:  # REQ-AGG-010
                if m.field is not None or m.weight is not None or m.q is not None or m.order_by is not None:
                    raise IRValidationError(f"formula {m.alias!r} takes only an expression.")
                check_expr(m.expr)
                if m.expr is None:
                    raise RuntimeError("invariant violated: m.expr is not None")
                for ref in m.expr.refs():
                    if ref not in aliases:
                        raise IRValidationError(f"formula {m.alias!r} references unknown measure {ref!r}.")
                continue
            if m.expr is not None:
                raise IRValidationError(f"measure {m.alias!r} is not a formula and takes no expression.")
            if axis is not None and axis.per_member and m.field == axis.value and m.agg != MEMBER_AGG:
                raise IRValidationError(f"a per-member measure axis aggregates {m.field!r} by member ({MEMBER_AGG!r}).")
            if m.agg == MEMBER_AGG:  # REQ-DIM-003: each member's own aggregation, NULL above the label
                if axis is None or not axis.per_member or m.field != axis.value:
                    raise IRValidationError(f"{MEMBER_AGG!r} aggregates the value of a per-member measure axis.")
                if m.weight is not None or m.q is not None or m.order_by is not None:
                    raise IRValidationError(f"{MEMBER_AGG!r} takes no parameters: the members carry them.")
                continue
            try:
                entry = REGISTRY.get(m.agg)
            except UnknownAggregationError as exc:
                raise IRValidationError(str(exc)) from None
            if m.field is None:
                if "star" not in entry.inputs:
                    raise IRValidationError(f"{m.agg} requires a field.")
            else:
                need(m.field, f"measure {m.alias!r}")
                if not entry.accepts(schema[m.field]):
                    raise IRValidationError(f"{m.agg} does not accept {schema[m.field]} column {m.field!r}.")
            if ("q" in entry.params) != (m.q is not None):
                raise IRValidationError(f"{m.agg} {'requires' if 'q' in entry.params else 'does not take'} q.")
            if m.q is not None and not (isinstance(m.q, (int, float)) and 0 <= m.q <= 1):
                raise IRValidationError(f"percentile q must be within [0, 1], not {m.q!r}.")
            if ("weight" in entry.params) != (m.weight is not None):
                raise IRValidationError(
                    f"{m.agg} {'requires' if 'weight' in entry.params else 'does not take'} a weight field.")
            if m.weight is not None:
                need(m.weight, f"weight of measure {m.alias!r}")
                if schema[m.weight] not in {"integer", "floating", "decimal"}:
                    raise IRValidationError(f"weight column {m.weight!r} must be numeric.")
            required = "orderBy" in entry.params and "orderBy" not in entry.optional_params
            if (required and m.order_by is None) or ("orderBy" not in entry.params and m.order_by is not None):
                # REQ-AGG-008: never an arbitrary record
                need_order = "needs an order field" if required else "does not take an order field"
                raise IRValidationError(f"{m.agg} {need_order}.")
            if m.order_by is not None:
                need(m.order_by, f"order field of measure {m.alias!r}")
                if schema[m.order_by] == "other":
                    raise IRValidationError(f"order field {m.order_by!r} is not orderable.")
        series = self.series_measures()  # REQ-AGG-009: a series is shown, never compared or computed with
        if axis is not None:  # REQ-DIM-007: a formula member references plain measures only
            plain_refs = {m.alias for m in self.measures if m.agg not in {MEMBER_AGG, FORMULA_AGG}} - series
            for axis_member in axis.members:
                if axis_member.expr is not None:
                    unknown = sorted(set(axis_member.expr.refs()) - plain_refs)
                    if unknown:
                        raise IRValidationError(f"formula member {axis_member.label!r} references {unknown}: "
                                                "only plain, non-series measures of the query.")
        for f in formulas.values():
            if f.expr is None:
                raise RuntimeError("invariant violated: f.expr is not None")
            if set(f.expr.refs()) & series:
                raise IRValidationError(f"formula {f.alias!r} over a series measure.")
        visiting: List[str] = []
        done: set[str] = set()

        def acyclic(alias: str) -> None:
            if alias in done or alias not in formulas:
                return
            if alias in visiting:
                raise IRValidationError(f"formula {alias!r} references itself.")
            visiting.append(alias)
            expr = formulas[alias].expr
            if expr is None:
                raise RuntimeError("invariant violated: expr is not None")
            for ref in expr.refs():
                acyclic(ref)
            visiting.pop()
            done.add(alias)

        for alias in formulas:
            acyclic(alias)
        for flt in self.filters:
            check_filter(flt, schema)
        for mf in self.measure_filters:
            if mf.measure in series:
                raise IRValidationError(f"measure filter on the series measure {mf.measure!r}.")
            if mf.measure not in aliases:
                raise IRValidationError(f"measure filter references unknown measure {mf.measure!r}.")
            if not 1 <= mf.level <= len(self.rows):
                raise IRValidationError(f"measure filter level {mf.level} outside 1..{len(self.rows)}.")
            if mf.op not in _COMPARISON_OPS:
                raise IRValidationError(f"unsupported measure filter operator {mf.op!r}.")
            if mf.cells and not self.columns:
                raise IRValidationError("a cell-grain measure filter needs column dimensions.")
            if _is_nan(mf.value):  # REQ-NULL-005
                raise IRValidationError(f"measure filter on {mf.measure!r} compares with NaN, which is no value.")
        if len({(s.field, s.member) for s in self.sort}) != len(self.sort):
            raise IRValidationError("each sort field (and column member) may appear once.")
        for s in self.sort:
            if s.field in series:
                raise IRValidationError(f"sort on the series measure {s.field!r}.")
            if s.field not in self.rows and s.field not in aliases:
                raise IRValidationError(f"sort key {s.field!r} is neither a row dimension nor a measure.")
            if s.absolute and not _numeric_sort_target(s.field, self.rows, self.measures, schema):
                raise IRValidationError(f"absolute sort needs a numeric value, not {s.field!r}.")
            if s.semantic is not None:  # REQ-SORT-005
                if s.semantic not in SEMANTIC_SORTS:
                    raise IRValidationError(f"unknown semantic sort {s.semantic!r}.")
                if s.field not in self.rows or schema.get(s.field) != "string":
                    raise IRValidationError(f"a semantic sort orders a text row dimension, not {s.field!r}.")
                if s.by is not None or s.absolute:
                    raise IRValidationError("a semantic sort takes no member key and is not absolute.")
            if s.by is not None:
                if s.field not in self.rows:
                    raise IRValidationError(f"a member key ('by') orders a row dimension, not {s.field!r}.")
                if s.by not in schema:
                    raise IRValidationError(f"unknown member key column {s.by!r}.")
                if s.absolute:
                    raise IRValidationError("a member key sort cannot be absolute.")
            if s.member is not None:
                if s.field not in aliases:
                    raise IRValidationError(f"a column member sort orders a measure, not {s.field!r}.")
                if len(s.member) != len(self.columns) or not self.columns:
                    raise IRValidationError(f"sort member {list(s.member)!r} does not match the column dimensions.")
        if self.totals not in {"visible", "all_data"}:
            raise IRValidationError(f"totals must be 'visible' or 'all_data', not {self.totals!r}.")
        if self.subtotals not in {"before", "after", "none"}:
            raise IRValidationError(f"subtotals must be 'before', 'after' or 'none', not {self.subtotals!r}.")
        if self.window.offset < 0 or (self.window.limit is not None and self.window.limit < 0):
            raise IRValidationError("window offset/limit must be non-negative.")
        if self.window.offset + (self.window.limit or 0) > _MAX_ROW:  # row positions are 64-bit integers
            raise IRValidationError(f"window offset + limit must be at most {_MAX_ROW}.")
        parent = self.window.parent
        if parent is not None and (not isinstance(parent, tuple) or len(parent) > len(self.rows)):
            raise IRValidationError(f"window parent {parent!r} is not a node path.")
        if self.expanded is not None:
            for path in self.expanded:
                if not isinstance(path, tuple) or not 1 <= len(path) < max(1, len(self.rows)):
                    raise IRValidationError(f"expanded path {path!r} is not a parent path.")
        for path in self.collapsed:
            if not isinstance(path, tuple) or not 1 <= len(path) < max(1, len(self.rows)):
                raise IRValidationError(f"collapsed path {path!r} is not a parent path.")
        if len(set(self.columns)) != len(self.columns):
            raise IRValidationError("column dimensions must be unique.")
        for name in self.columns:
            need(name, "column dimension")
        both = set(self.columns) & set(self.rows)
        if both:
            raise IRValidationError(f"a dimension cannot be both a row and a column: {sorted(both)}")
        if self.column_members and not self.columns:
            raise IRValidationError("column members require column dimensions.")
        for member in self.column_members:
            if not isinstance(member, tuple) or len(member) != len(self.columns):
                raise IRValidationError(f"column member {member!r} does not match the columns {list(self.columns)}.")
        if len(set(self.column_members)) != len(self.column_members):
            raise IRValidationError("column members must be unique.")
        names = set(aliases) | set(self.rows) | set(self.columns)
        for d in self.derived:
            if d.alias in names:
                raise IRValidationError(f"derived measure alias {d.alias!r} collides with another name.")
            names.add(d.alias)
            if d.func not in DERIVED_FUNCS:
                raise IRValidationError(f"unknown derived measure function {d.func!r}.")
            if d.of not in aliases:
                raise IRValidationError(f"derived measure {d.alias!r} references unknown measure {d.of!r}.")
            if d.of in series or d.of2 in series:
                raise IRValidationError(f"derived measure {d.alias!r} over a series measure.")
            if (d.func == "ratio") != (d.of2 is not None):
                verb = "requires" if d.func == "ratio" else "does not take"
                raise IRValidationError(f"{d.func} {verb} a denominator.")
            if d.of2 is not None and d.of2 not in aliases:
                raise IRValidationError(f"derived measure {d.alias!r} references unknown measure {d.of2!r}.")
            if d.null_value is not None and (d.func != "ratio" or not isinstance(d.null_value, (int, float))):
                raise IRValidationError("null_value applies to a ratio and must be a number.")
            if d.frame is not None:
                if d.func not in {"cumulative", "moving_avg"}:
                    raise IRValidationError(f"{d.func} does not take a frame.")
                if not (isinstance(d.frame, tuple) and len(d.frame) == 2
                        and all(b is None or isinstance(b, int) for b in d.frame)):
                    raise IRValidationError(f"frame {d.frame!r} must be (start, end) row offsets.")
                start, end = d.frame
                if start is not None and end is not None and start > end:
                    raise IRValidationError(f"frame start {start} is after its end {end}.")
        if self.result_filters and (not self.rows or not self.derived):
            raise IRValidationError("result filters require a row hierarchy and a derived measure.")
        derived_aliases = {d.alias for d in self.derived}
        for predicate in self.result_filters:
            if not isinstance(predicate, Predicate) or predicate.op not in {"=", "!=", "<", "<=", ">", ">="}:
                raise IRValidationError("result filters require a numeric comparison.")
            if predicate.field not in derived_aliases and (predicate.field not in aliases or not _numeric_sort_target(
                predicate.field, self.rows, self.measures, schema
            )):
                raise IRValidationError(f"result filter target {predicate.field!r} is not a numeric measure.")
            value = predicate.value
            if (type(value) not in (int, float) or abs(value) > 2**53 - 1 or not math.isfinite(value)):
                raise IRValidationError("result filter value must be a finite number in the safe integer range.")
        return self


def _numeric_sort_target(name: str, rows: Tuple[str, ...], measures: Tuple[MeasureRef, ...],
                         schema: Mapping[str, str]) -> bool:
    numeric = {"integer", "floating", "decimal"}
    if name in rows or name not in {m.alias for m in measures}:
        return schema.get(name) in numeric
    m = next(m for m in measures if m.alias == name)
    if m.agg in {"min", "max", "first", "last", "member"}:  # the input's type (a member axis: the value column's)
        return m.field is not None and schema.get(m.field) in numeric
    return m.agg != "array_agg"  # every other aggregation yields a number; a series is never ordered


def cell_name(member_index: int, alias: str) -> str:
    """Output column of one pivot cell; display names are an edge concern."""
    return f"__c{member_index}__{alias}"


def from_wire(obj: Mapping[str, Any], *, dataset: Optional[str] = None) -> PivotQuery:
    """Build a query from its wire form (``core/spec/semantic-ir.schema.json``).

    Structural errors are :class:`IRValidationError`; semantic validation
    against the dataset schema happens in :meth:`PivotQuery.validate`.
    """
    try:
        expanded = obj.get("expanded")
        window = obj.get("window") or {}
        return PivotQuery(
            dataset=str(dataset or obj["dataset"]),
            rows=tuple(obj["rows"]),
            measures=tuple(
                MeasureRef(m["alias"], m["agg"], m.get("field"), m.get("weight"), m.get("q"), m.get("orderBy"),
                           None if m.get("expr") is None else expr_from_wire(m["expr"]))
                for m in obj["measures"]
            ),
            filters=tuple(_filter_from_wire(f) for f in obj.get("filters", ())),
            result_filters=tuple(Predicate(f["field"], f["op"], f["value"]) for f in obj.get("resultFilters", ())),
            measure_filters=tuple(
                MeasureFilter(int(f["level"]), f["measure"], f["op"], f["value"], bool(f.get("cells", False)))
                for f in obj.get("measureFilters", ())
            ),
            sort=tuple(SortKey(s["field"], bool(s.get("desc", False)), bool(s.get("absolute", False)), s.get("by"),
                               None if s.get("member") is None else tuple(s["member"]), s.get("semantic"),
                               bool(s.get("nullsFirst", False)))
                       for s in obj.get("sort", ())),
            totals=obj.get("totals", "visible"),
            subtotals=obj.get("subtotals", "before"),
            categories=categories_from_wire(obj.get("categories", ())),
            unpivot=unpivot_from_wire(obj.get("unpivot")),
            ragged=None if obj.get("ragged") is None else Ragged(
                tuple(obj["ragged"]["fields"]),
                None if obj["ragged"].get("missing") is None else tuple(obj["ragged"]["missing"])),
            expanded=None if expanded is None else frozenset(tuple(p) for p in expanded),
            collapsed=frozenset(tuple(p) for p in obj.get("collapsed", ())),
            window=Window(int(window.get("offset", 0)), window.get("limit"),
                          None if window.get("parent") is None else tuple(window["parent"])),
            columns=tuple(obj.get("columns", ())),
            column_members=tuple(tuple(m) for m in obj.get("columnMembers", ())),
            derived=tuple(
                DerivedMeasure(d["alias"], d["func"], d["of"], d.get("of2"), bool(d.get("desc", True)),
                               None if d.get("frame") is None else (d["frame"][0], d["frame"][1]),
                               d.get("nullValue"))
                for d in obj.get("derived", ())
            ),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise IRValidationError(f"malformed query: {exc!r}") from None


def to_wire(query: PivotQuery) -> Dict[str, Any]:
    """The wire form of a query (``core/spec/semantic-ir.schema.json``); ``from_wire`` inverts it."""

    def thaw(value: Any) -> Any:
        return list(value) if isinstance(value, (tuple, list, set, frozenset)) else value

    def filt(f: Filter) -> Dict[str, Any]:
        if isinstance(f, PredicateGroup):
            return {"op": f.op, "conditions": [filt(i) for i in f.items]}
        return {"field": f.field, "op": f.op, "value": thaw(f.value), "caseSensitive": f.case_sensitive}

    out: Dict[str, Any] = {
        "dataset": query.dataset,
        "rows": list(query.rows),
        "measures": [measure_to_wire(m) for m in query.measures],
        "filters": [filt(f) for f in query.filters],
        "measureFilters": [{"level": f.level, "measure": f.measure, "op": f.op, "value": f.value,
                            **({"cells": True} if f.cells else {})}  # omitted when off: existing vectors hold
                           for f in query.measure_filters],
        "sort": [{"field": k.field, "desc": k.desc, "absolute": k.absolute, **({"by": k.by} if k.by else {}),
                  **({"member": list(k.member)} if k.member is not None else {}),
                  **({"semantic": k.semantic} if k.semantic else {}),
                  **({"nullsFirst": True} if k.nulls_first else {})}  # omitted when off: existing vectors hold
                 for k in query.sort],
        "totals": query.totals,
        "window": {"offset": query.window.offset, "limit": query.window.limit,
                   **({} if query.window.parent is None else {"parent": list(query.window.parent)})},
        "columns": list(query.columns),
        "columnMembers": [list(m) for m in query.column_members],
        "derived": [{"alias": d.alias, "func": d.func, "of": d.of, "of2": d.of2, "desc": d.desc,
                     "frame": None if d.frame is None else list(d.frame), "nullValue": d.null_value}
                    for d in query.derived],
    }
    if query.expanded is not None:
        out["expanded"] = sorted((list(p) for p in query.expanded), key=repr)
    if query.collapsed:
        out["collapsed"] = sorted((list(p) for p in query.collapsed), key=repr)
    if query.result_filters:
        out["resultFilters"] = [
            {"field": p.field, "op": p.op, "value": p.value} for p in query.result_filters
        ]
    if query.subtotals != "before":  # default omitted: existing wire forms and vectors are unchanged
        out["subtotals"] = query.subtotals
    if query.categories:
        out["categories"] = categories_to_wire(query.categories)
    if query.unpivot is not None:
        out["unpivot"] = unpivot_to_wire(query.unpivot)
    if query.ragged is not None:  # omitted when absent: existing wire forms are unchanged
        out["ragged"] = {"fields": list(query.ragged.fields),
                         **({"missing": list(query.ragged.missing)} if query.ragged.missing is not None else {})}
    return out


def measure_to_wire(m: MeasureRef) -> Dict[str, Any]:
    out: Dict[str, Any] = {"alias": m.alias, "agg": m.agg, "field": m.field, "weight": m.weight, "q": m.q}
    if m.order_by is not None:  # omitted when absent: existing wire forms and vectors are unchanged
        out["orderBy"] = m.order_by
    if m.expr is not None:
        out["expr"] = expr_to_wire(m.expr)
    return out


def _member_to_wire(m: UnpivotMember) -> Dict[str, Any]:
    out: Dict[str, Any] = {"label": m.label, "field": m.field, "order": m.order}
    for key, value in (("agg", m.agg), ("weight", m.weight), ("q", m.q), ("orderBy", m.order_by)):
        if value is not None:  # omitted when absent: existing wire forms are unchanged
            out[key] = value
    if m.expr is not None:
        out["expr"] = expr_to_wire(m.expr)
    return out


def unpivot_to_wire(u: Unpivot) -> Dict[str, Any]:
    return {"label": u.label, "value": u.value, "key": u.key, "dropNulls": u.drop_nulls,
            "members": [_member_to_wire(m) for m in u.members]}


def unpivot_from_wire(obj: Any) -> Optional[Unpivot]:
    if obj is None:
        return None
    return Unpivot(str(obj["label"]), str(obj["value"]), str(obj["key"]),
                   tuple(UnpivotMember(str(m["label"]), None if m.get("field") is None else str(m["field"]),
                                       int(m["order"]), m.get("agg"), m.get("weight"), m.get("q"), m.get("orderBy"),
                                       None if m.get("expr") is None else expr_from_wire(m["expr"]))
                         for m in obj["members"]),
                   bool(obj.get("dropNulls", False)))


def _freeze(value: Any) -> Any:
    return tuple(value) if isinstance(value, list) else value


def filter_to_wire(f: Filter) -> Dict[str, Any]:
    if isinstance(f, PredicateGroup):
        return {"op": f.op, "conditions": [filter_to_wire(i) for i in f.items]}
    value = list(f.value) if isinstance(f.value, (tuple, frozenset, set)) else f.value
    return {"field": f.field, "op": f.op, "value": value, "caseSensitive": f.case_sensitive}


def categories_to_wire(categories: Tuple[Category, ...]) -> List[Dict[str, Any]]:
    return [{"name": c.name, "rules": [{"when": filter_to_wire(r.when), "label": r.label} for r in c.rules],
             "fallback": c.fallback} for c in categories]


def categories_from_wire(objs: Any) -> Tuple[Category, ...]:
    return tuple(Category(str(o["name"]), tuple(CategoryRule(_filter_from_wire(r["when"]), r["label"])
                                                for r in o.get("rules", ())), o["fallback"]) for o in objs)


def _filter_from_wire(obj: Mapping[str, Any]) -> Filter:
    if "conditions" in obj:
        return PredicateGroup(str(obj["op"]).lower(), tuple(_filter_from_wire(c) for c in obj["conditions"]))
    return Predicate(obj["field"], obj["op"], _freeze(obj.get("value")), bool(obj.get("caseSensitive", True)))


@dataclass(frozen=True)
class DetailQuery:
    """Records under one node (drill-through / detail), paged (REQ-DET-001)."""

    dataset: str
    filters: Tuple[Filter, ...] = ()
    path_fields: Tuple[str, ...] = ()
    path: Tuple[Any, ...] = ()  # typed values; None is the NULL member
    search: Optional[str] = None  # case-insensitive substring over every column
    sort: Tuple[SortKey, ...] = ()
    window: Window = field(default_factory=Window)
    categories: Tuple[Category, ...] = ()  # REQ-DIM-001

    def validate(self, schema: Mapping[str, str]) -> DetailQuery:
        schema = extend_schema(schema, self.categories)
        if not self.dataset:
            raise IRValidationError("dataset is required.")
        if self.window.parent is not None:
            raise IRValidationError("a records window has no parent node.")
        probe = PivotQuery(dataset=self.dataset, rows=(), measures=(MeasureRef("__n", "count", None),),
                           filters=self.filters, window=self.window)
        probe.validate(schema)  # filters and window share the pivot rules
        if len(self.path) != len(self.path_fields):
            raise IRValidationError(f"path {list(self.path)!r} does not match the fields {list(self.path_fields)}.")
        if len(set(self.path_fields)) != len(self.path_fields):
            raise IRValidationError("path fields must be unique.")
        for name in self.path_fields:
            if name not in schema:
                raise IRValidationError(f"path field references unknown column {name!r}.")
        if self.search is not None and not isinstance(self.search, str):
            raise IRValidationError("search must be text.")
        if len({s.field for s in self.sort}) != len(self.sort):
            raise IRValidationError("each sort field may appear once.")
        for key in self.sort:
            if key.field not in schema:
                raise IRValidationError(f"sort key references unknown column {key.field!r}.")
            if key.absolute and schema[key.field] not in {"integer", "floating", "decimal"}:
                raise IRValidationError(f"absolute sort needs a numeric value, not {key.field!r}.")
        return self


@dataclass(frozen=True)
class DistinctQuery:
    """The distinct values of one column over E0 (filter options), paged (REQ-DET-002)."""

    dataset: str
    column: str
    filters: Tuple[Filter, ...] = ()
    search: Optional[str] = None  # case-insensitive substring of the value's text; NULL never matches
    window: Window = field(default_factory=Window)
    categories: Tuple[Category, ...] = ()  # REQ-DIM-001

    def validate(self, schema: Mapping[str, str]) -> DistinctQuery:
        schema = extend_schema(schema, self.categories)
        DetailQuery(self.dataset, filters=self.filters, search=self.search, window=self.window).validate(schema)
        if self.column not in schema:
            raise IRValidationError(f"distinct column references unknown column {self.column!r}.")
        return self
