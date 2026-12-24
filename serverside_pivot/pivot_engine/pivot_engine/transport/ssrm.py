"""AG Grid Server-Side Row Model (SSRM) adapter: request mapping and response encoding.

AG Grid's datasource posts ``IServerSideGetRowsRequest`` (AG Grid 36.2); the grid expects
``LoadSuccessParams`` back: ``rowData``, ``rowCount``, ``pivotResultFields`` and ``grandTotalData``.
This module maps that contract onto the semantic core. It is a second consumer contract over the same
core, not a second engine (docs/architecture/AG_GRID_SSRM.md):

* a request for the children of ``groupKeys`` is a children window (REQ-PAGE-006): sibling order, exact
  child count, whatever else the grid has expanded;
* a request below the last group level is a records read (REQ-DET-001);
* AG Grid's filter models and sort model become IR predicates and sort keys.

Two boundaries make it total:

* **Input.** The request is untrusted JSON, read only through ``_Json``: every value is checked for its
  shape before use. A read either returns ``LoadSuccessParams`` or raises :class:`SsrmRequestError` (IR
  validation included); nothing else escapes (``tests/core/test_ssrm_adapter.py`` fuzzes it end to end).
* **Grid binding.** ``_Grid`` binds each grid column of the request to its dataset field and to where AG
  Grid reads it, once per request. Every value of a response row is written through it, so a group key,
  an aggregate, a label and an internal alias can never land in the same slot: a configuration in which
  two would is refused before anything is read (``ssrm_column_conflict``).

The grid contract (what an integrator configures; certified by ``scripts/certify_ssrm_reference.py``):

* **Group keys.** For row grouping AG Grid takes a group's key from the grouped column's ``field`` in the
  row (``getServerSideGroupKey`` is for tree data only) and sends the ancestors' keys as ``groupKeys``.
  There, a group row carries the member's typed canonical key (``CanonicalScalarCodec``): NULL, numbers,
  dates and decimals route exactly. The display text is in ``__ssrmLabels`` (field → text): give the group
  columns ``valueFormatter: p => p.data?.__ssrmLabels && p.colDef.field in p.data.__ssrmLabels ?
  p.data.__ssrmLabels[p.colDef.field] : p.value``. A raw key is still accepted and coerced.
* **Values** are written where AG Grid reads them: a value column's aggregate at its ``field`` (a dotted
  field is a nested path, as AG Grid reads it unless ``suppressFieldDotNotation``:
  ``SsrmOptions.field_dot_notation``), a pivot result column at its full result field.
* **Row ids.** Every row carries ``__ssrmId``: ``getRowId: p => p.data.__ssrmId``. A group's id is its typed
  path (``CanonicalPathCodec``, a JSON array); a record's is ``r`` + the encoded values of the dataset's
  configured key (``SsrmOptions.record_keys``), stable across sorts and refreshes. Without a configured key
  a record's id is ``p<position>@<parent path>``: unique within one view, not stable across sort, filter or
  data changes.
* **Values are lossless.** A decimal and an integer outside JavaScript's safe range (±2^53−1) are sent as
  their exact decimal text; a value received back is coerced to the column type, so it selects exactly the
  records it names.
* **Column ids.** A ``colId`` is mapped to its dataset field by the dataset's ``SsrmOptions.column_fields``
  (colIds belong to one grid, so the map is per dataset), then the request's ``ColumnVO.field``, then the id
  itself. Set Filter values requests carry no ColumnVOs: a colId
  that is not a dataset field needs ``column_fields``.

Anything the grid cannot show faithfully is a typed :class:`SsrmRequestError`, never an approximation.
"""

from __future__ import annotations

import datetime as _dt
import math
from dataclasses import dataclass, field, replace
from decimal import Decimal
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from ..core.identity import CanonicalPathCodec, CanonicalScalarCodec
from ..core.ir import DetailQuery, MeasureRef, PivotQuery, Predicate, PredicateGroup, SortKey, Window
from ..core.rejection import RequestRejected

__all__ = ["GROUP_AUTO_COLUMN_ID", "ID_FIELD", "LABELS_FIELD", "SsrmOptions", "SsrmPlan", "SsrmRequestError",
           "encode_groups", "encode_records", "filter_predicates", "json_value", "plan_request",
           "read_filter_values", "read_rows", "type_families"]

# Server-owned row security of one request: column families → (predicates, the fields they protect).
Security = Callable[[Mapping[str, str]], Tuple[Tuple[Any, ...], Tuple[str, ...]]]
MAX_FILTER_VALUES = 10_000
_JS_SAFE_INTEGER = 2**53 - 1

GROUP_AUTO_COLUMN_ID = "ag-Grid-AutoColumn"  # AG Grid 36.2 ``GROUP_AUTO_COLUMN_ID``
ID_FIELD = "__ssrmId"
LABELS_FIELD = "__ssrmLabels"
_RESERVED_PREFIX = "__ssrm"
_NUMERIC = frozenset({"integer", "floating", "decimal"})
_FILTER_FAMILIES = {"text": {"string"}, "date": {"date", "timestamp"}, "number": _NUMERIC, "bigint": _NUMERIC}
_SCALAR_TYPES = {"string": str, "boolean": bool, "date": _dt.date, "timestamp": _dt.datetime}
_INFINITIES = frozenset({"Infinity", "-Infinity"})  # how json_value spells them (REQ-NULL-005)

# AG Grid's built-in aggFunc names → registry aggregations.  ``first``/``last`` are not mapped: AG Grid
# means "in row order", which a set of records does not have (REQ-AGG-008 needs an ``orderBy``).
_AGG_FUNCS = {"sum": "sum", "min": "min", "max": "max", "count": "count", "avg": "avg"}
_TEXT_OPS = {"equals": "=", "notEqual": "!=", "contains": "contains", "notContains": "not_contains",
             "startsWith": "starts_with", "endsWith": "ends_with"}
_SCALAR_OPS = {"equals": "=", "notEqual": "!=", "lessThan": "<", "lessThanOrEqual": "<=",
               "greaterThan": ">", "greaterThanOrEqual": ">="}
_BLANK_OPS = {"blank": "is_empty", "notBlank": "is_not_empty"}


class SsrmRequestError(ValueError, RequestRejected):
    """A request the adapter refuses; ``code`` is stable for clients."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def _invalid(message: str) -> SsrmRequestError:
    return SsrmRequestError("ssrm_invalid_request", message)


@dataclass(frozen=True)
class SsrmOptions:
    """Server-side adapter options (never taken from the request)."""

    pivot_result_field_separator: str = "_"  # AG Grid's ``serverSidePivotResultFieldSeparator`` default
    max_pivot_members: int = 2000  # SSRM pivot mode has no column window: every member is a column
    # Row-total pivot columns ``<label><sep><value id>`` after the members (AG Grid ``pivotRowTotals``), or none.
    pivot_row_total_label: Optional[str] = None
    number_range_inclusive: bool = False  # AG Grid's ``inRangeInclusive`` default
    date_range_inclusive: bool = False
    # dataset → the columns that identify one record (its primary key): stable record row ids.
    record_keys: Mapping[str, Tuple[str, ...]] = field(default_factory=dict)
    # dataset → colId → dataset field, for grid columns whose colId is not a dataset field.
    column_fields: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    # AG Grid reads a dotted ``field`` as a nested path unless the grid sets ``suppressFieldDotNotation``.
    field_dot_notation: bool = True


# --------------------------------------------------------------------- input boundary


class _Json:
    """Typed reads of untrusted request JSON: a wrong shape is an ``SsrmRequestError``, never a crash."""

    @staticmethod
    def obj(value: Any, what: str) -> Mapping[str, Any]:
        if not isinstance(value, Mapping):
            raise _invalid(f"{what} must be an object.")
        return value

    @staticmethod
    def items(value: Any, what: str) -> List[Any]:
        if value is None:
            return []
        if not isinstance(value, list):
            raise _invalid(f"{what} must be a list.")
        return value

    @staticmethod
    def text(value: Any, what: str) -> str:
        if not isinstance(value, str):
            raise _invalid(f"{what} must be a string.")
        return value

    @staticmethod
    def optional_text(value: Any, what: str) -> Optional[str]:
        return None if value is None else _Json.text(value, what)

    @staticmethod
    def integer(value: Any, what: str) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise _invalid(f"{what} must be an integer.")
        return value

    @staticmethod
    def scalar(value: Any, what: str) -> Any:
        if value is not None and not isinstance(value, (str, int, float, bool)):
            raise SsrmRequestError("ssrm_invalid_value", f"{what} must be a scalar, not {type(value).__name__}.")
        return value


def _coerce(value: Any, family: str, what: str = "value") -> Any:
    """A key or filter value as the column's typed value (AG Grid sends text for most of them)."""
    from .core_bridge import CoreUnsupported
    from .core_bridge import _coerce as coerce

    value = _Json.scalar(value, what)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SsrmRequestError("ssrm_invalid_value", f"{what} {value!r} is not a finite number.")
        if family == "decimal":
            value = repr(value)  # a JSON number: the decimal it prints as, never its binary expansion
    if isinstance(value, bool) and family in _NUMERIC:
        raise SsrmRequestError("ssrm_invalid_value", f"{what} {value!r} is not a number.")
    try:
        typed = coerce(value, family)
    except CoreUnsupported as exc:
        raise SsrmRequestError("ssrm_invalid_value", str(exc)) from None
    if family == "decimal" and isinstance(typed, Decimal) and not typed.is_finite():
        raise SsrmRequestError("ssrm_invalid_value", f"{what} {value!r} is not a finite decimal.")
    if isinstance(typed, float) and not math.isfinite(typed) and str(value).strip() not in _INFINITIES:
        # REQ-NULL-005: NaN is no value; an infinity only by its own name, never a text that overflows
        raise SsrmRequestError("ssrm_invalid_value", f"{what} {value!r} is not a number a float column holds.")
    # The legacy coercer passes non-strings and unrecognized boolean text through.
    # Reject incompatible values here, before a database can implicitly cast the column.
    if typed is not None:
        expected = (int, float, Decimal) if family in _NUMERIC else _SCALAR_TYPES.get(family, ())
        if not isinstance(typed, expected):
            raise SsrmRequestError("ssrm_invalid_value", f"{what} {value!r} is invalid for a {family} column.")
    return typed


def _temporal(value: Any, family: str, what: str) -> Any:
    """AG Grid's date filter sends ``YYYY-MM-DD HH:mm:ss``, or with ``useIsoSeparator`` ``...THH:mm:ss``.
    A date column takes the day, which must be midnight; a timestamp column the instant."""
    if family == "date" and isinstance(value, str):
        from ..core.temporal import parse_timestamp

        try:
            instant = parse_timestamp(value)
        except ValueError:
            raise SsrmRequestError("ssrm_invalid_value", f"{what} {value!r} is not a date.") from None
        if instant.tzinfo is not None or instant.time() != _dt.time():
            raise SsrmRequestError("ssrm_invalid_value", f"{what} {value!r} is not a whole day.")
        return instant.date()
    return _coerce(value, family, what)


def _group_key(key: Any, family: str) -> Any:
    if isinstance(key, str):
        try:
            return CanonicalScalarCodec.decode(key)
        except (ValueError, KeyError, TypeError):
            pass
    return _coerce(key, family, "group key")


# --------------------------------------------------------------------- grid binding


@dataclass(frozen=True)
class _Bound:
    col_id: str
    source: str  # dataset field
    out: str  # where AG Grid reads the value (the column's field)
    alias: str = ""  # measure alias (value columns)


class _Grid:
    """The request's grid columns bound to dataset fields and to where AG Grid reads them."""

    def __init__(self, request: Mapping[str, Any], families: Mapping[str, str], options: SsrmOptions,
                 dataset: str) -> None:
        self.families = families
        self.options = options
        self.column_fields = options.column_fields.get(dataset, {})
        self.ids: Dict[str, str] = {}
        self.groups: List[_Bound] = []
        self.values: List[_Bound] = []
        self.pivots: List[_Bound] = []
        self.aggs: List[str] = []
        used = set(families)

        def alias(i: int) -> str:
            name = f"{_RESERVED_PREFIX}_m{i}"
            while name in used:
                name += "_"
            used.add(name)
            return name

        for name, target in (("rowGroupCols", self.groups), ("valueCols", self.values), ("pivotCols", self.pivots)):
            for raw in _Json.items(request.get(name), name):
                column = _Json.obj(raw, f"a column of {name}")
                col_id = _Json.text(column.get("id"), f"a column id of {name}")
                out = _Json.optional_text(column.get("field"), f"the field of column {col_id!r}") or col_id
                source = self.column_fields.get(col_id, out)
                if source not in families:
                    raise SsrmRequestError("ssrm_unknown_column", f"column {col_id!r} ({source!r}) is not in "
                                                                  "the dataset.")
                self.ids.setdefault(col_id, source)
                if target is self.values:
                    agg = column.get("aggFunc") or "sum"
                    if not isinstance(agg, str) or agg not in _AGG_FUNCS:
                        raise SsrmRequestError("ssrm_unsupported_aggregation", f"aggFunc {agg!r}.")
                    self.aggs.append(_AGG_FUNCS[agg])
                    target.append(_Bound(col_id, source, out, alias(len(self.values))))
                else:
                    target.append(_Bound(col_id, source, out))
        if len({g.source for g in self.groups}) != len(self.groups):
            raise _invalid("a column can be grouped once.")
        self.count_alias = alias(len(self.values))

    def field_of(self, col_id: str) -> Optional[str]:
        """The dataset field a colId names, or None."""
        name = self.column_fields.get(col_id, self.ids.get(col_id, col_id))
        return name if name in self.families else None

    def path(self, out: str) -> Tuple[str, ...]:
        return tuple(out.split(".")) if self.options.field_dot_notation else (out,)

    def _reserved(self) -> List[Tuple[Tuple[str, ...], str]]:
        return [((ID_FIELD,), "the row id"), ((LABELS_FIELD,), "the labels")]

    def check_slots(self, pivot_fields: Sequence[str]) -> None:
        """A group row: refuse a binding in which two values would share a slot."""
        slots = self._reserved()
        slots += [(self.path(g.out), f"group column {g.col_id!r}") for g in self.groups]
        slots += [(self.path(v.out), f"value column {v.col_id!r}") for v in self.values]
        slots += [((f,), f"pivot result field {f!r}") for f in pivot_fields]  # read flat: data[field]
        _disjoint(slots)

    def record_slots(self) -> Tuple[Tuple[str, str], ...]:
        """A record row: (where AG Grid reads it, dataset column) for each value written. The request's group
        and value columns are written at their fields (two grid columns reading one field the same column is
        one slot); every other dataset column at its own name, unless a request column's slot covers it."""
        bound = {(g.out, g.source) for g in (*self.groups, *self.values)}
        taken = {self.path(out) for out, _ in bound}
        under = {p[:i] for p in taken for i in range(1, len(p))}
        free = []
        for name in self.families:
            p = self.path(name)
            if p not in under and not any(p[:i] in taken for i in range(1, len(p) + 1)):
                free.append((name, name))
        _disjoint(self._reserved() + [(self.path(out), f"grid column field {out!r}") for out, _ in bound]
                  + [(self.path(name), f"column {name!r}") for name, _ in free])
        return tuple(sorted(bound)) + tuple(free)

    def write(self, row: Dict[str, Any], out: str, value: Any) -> None:
        *parents, leaf = self.path(out)
        target = row
        for part in parents:
            target = target.setdefault(part, {})
        target[leaf] = value


def _disjoint(slots: Sequence[Tuple[Tuple[str, ...], str]]) -> None:
    """Refuse two slots of which one is the other or lies inside it. Sorted, a slot that has another as a
    prefix sorts right after it or after a slot that shares that prefix: neighbours suffice (n log n)."""
    ordered = sorted(slots)
    for (a, what_a), (b, what_b) in zip(ordered, ordered[1:], strict=False):
        if b[:len(a)] == a:
            raise SsrmRequestError("ssrm_column_conflict", f"{what_a} and {what_b} would share "
                                                           f"{'.'.join(a)!r} in the row; give them distinct fields.")


@dataclass(frozen=True)
class SsrmPlan:
    """One mapped request: what to read and how to encode it."""

    kind: str  # "groups" or "records"
    query: Any  # PivotQuery (with a children window) or DetailQuery
    grid: Any = field(repr=False, compare=False)  # _Grid
    pivot: bool = False
    pivot_fields: Tuple[str, ...] = ()  # pivotResultFields, member-major, as returned to the grid
    needs_grand_total: bool = False
    _pivot_cells: Tuple[Tuple[str, int, str], ...] = field(default=(), repr=False)  # (field, member index, alias)
    record_slots: Tuple[Tuple[str, str], ...] = field(default=(), repr=False)  # (field, dataset column)


# --------------------------------------------------------------------- filters


def _range(fld: str, low: Any, high: Any, inclusive: bool) -> Any:
    if inclusive:
        return Predicate(fld, "between", (low, high))
    return PredicateGroup("and", (Predicate(fld, ">", low), Predicate(fld, "<", high)))


def _simple(fld: str, raw: Any, family: str, options: SsrmOptions) -> Optional[Any]:
    model = _Json.obj(raw, f"a filter condition for {fld!r}")
    kind = _Json.optional_text(model.get("filterType"), f"filterType of {fld!r}")
    option = _Json.optional_text(model.get("type"), f"filter option of {fld!r}")
    if option in (None, "empty"):  # AG Grid's "choose one" placeholder: no condition
        return None
    if option in _BLANK_OPS:
        return Predicate(fld, _BLANK_OPS[option])
    if kind in _FILTER_FAMILIES and family not in _FILTER_FAMILIES[kind]:
        raise SsrmRequestError("ssrm_unsupported_filter", f"{kind} filter on {family} column {fld!r}.")
    if kind == "text":
        if option not in _TEXT_OPS:
            raise SsrmRequestError("ssrm_unsupported_filter", f"text filter option {option!r}.")
        text = _Json.optional_text(model.get("filter"), f"text filter value of {fld!r}")
        return Predicate(fld, _TEXT_OPS[option], text or "", False)
    if kind == "date":
        low = _temporal(model.get("dateFrom"), family, "dateFrom")
        high = _temporal(model.get("dateTo"), family, "dateTo")
        value_from, value_to, inclusive = "dateFrom", "dateTo", options.date_range_inclusive
    elif kind in {"number", "bigint"}:
        low = _coerce(model.get("filter"), family, "filter")
        high = _coerce(model.get("filterTo"), family, "filterTo")
        value_from, value_to, inclusive = "filter", "filterTo", options.number_range_inclusive
    else:
        raise SsrmRequestError("ssrm_unsupported_filter", f"filter type {kind!r}.")
    if option == "inRange":
        if low is None or high is None:
            raise SsrmRequestError("ssrm_invalid_value", f"inRange needs {value_from} and {value_to}.")
        if kind == "date" and family == "timestamp":  # whole days at both ends
            return PredicateGroup("and", (_day(fld, "greaterThanOrEqual" if inclusive else "greaterThan", low),
                                          _day(fld, "lessThanOrEqual" if inclusive else "lessThan", high)))
        return _range(fld, low, high, inclusive)
    if option not in _SCALAR_OPS:  # presets such as "today" need a server clock policy
        raise SsrmRequestError("ssrm_unsupported_filter", f"{kind} filter option {option!r}.")
    if low is None:
        raise SsrmRequestError("ssrm_invalid_value", f"{option} needs {value_from}.")
    if kind == "date" and family == "timestamp":
        return _day(fld, option, low)
    return Predicate(fld, _SCALAR_OPS[option], low)


def _day(fld: str, option: str, day: Any) -> Any:
    """The date filter compares whole days: on a timestamp column, a day is ``[day, next day)``."""
    if not isinstance(day, _dt.datetime):
        raise SsrmRequestError("ssrm_invalid_value", f"{day!r} is not a date.")
    start = _dt.datetime.combine(day.date(), _dt.time(), tzinfo=day.tzinfo)
    # The last day a timestamp can hold has no next day: nothing lies at or after its end.
    end = None if day.date() == _dt.date.max else start + _dt.timedelta(days=1)
    before_end = Predicate(fld, "is_not_null") if end is None else Predicate(fld, "<", end)
    from_end = Predicate(fld, "in", ()) if end is None else Predicate(fld, ">=", end)
    if option == "equals":
        return PredicateGroup("and", (Predicate(fld, ">=", start), before_end))
    if option == "notEqual":
        return PredicateGroup("or", (Predicate(fld, "<", start), from_end))
    return {"lessThan": Predicate(fld, "<", start), "lessThanOrEqual": before_end,
            "greaterThan": from_end, "greaterThanOrEqual": Predicate(fld, ">=", start)}[option]


def _model(fld: str, raw: Any, family: str, options: SsrmOptions) -> Optional[Any]:
    if raw is None:
        return None
    model = _Json.obj(raw, f"filter model for {fld!r}")
    kind = model.get("filterType")
    if kind == "set":
        values = _Json.items(model.get("values"), f"set filter values of {fld!r}")
        if "values" not in model:
            raise _invalid(f"set filter for {fld!r} needs values.")
        members = tuple(_coerce(v, family, f"set filter value of {fld!r}") for v in values if v is not None)
        if None not in values:
            return Predicate(fld, "in", members)
        # AG Grid's "(Blanks)" entry is null in the model: a NULL or an empty text.
        blanks: List[Any] = [Predicate(fld, "is_null")]
        if family == "string":
            blanks.append(Predicate(fld, "=", ""))
        parts = ([Predicate(fld, "in", members)] if members else []) + blanks
        return PredicateGroup("or", tuple(parts))
    if kind == "multi":
        models = _Json.items(model.get("filterModels"), f"filterModels of {fld!r}")
        items = [m for m in (_model(fld, m, family, options) for m in models) if m]
        return None if not items else items[0] if len(items) == 1 else PredicateGroup("and", tuple(items))
    if "conditions" in model:
        conditions = _Json.items(model.get("conditions"), f"conditions of {fld!r}")
        operator = (_Json.optional_text(model.get("operator"), f"operator of {fld!r}") or "AND").lower()
        if operator not in {"and", "or"}:
            raise SsrmRequestError("ssrm_unsupported_filter", f"filter operator {operator!r}.")
        items = [c for c in (_simple(fld, m, family, options) for m in conditions) if c is not None]
        return None if not items else items[0] if len(items) == 1 else PredicateGroup(operator, tuple(items))
    return _simple(fld, model, family, options)


def filter_predicates(filter_model: Any, families: Mapping[str, str], options: SsrmOptions = SsrmOptions(),
                      *, skip: str = "", grid: Optional[_Grid] = None, dataset: str = "") -> Tuple[Any, ...]:
    """AG Grid's column filter model as AND-ed IR predicates (``skip``: a dataset field left out)."""
    if filter_model is None:
        return ()
    model = _Json.obj(filter_model, "filterModel")
    if model.get("filterType") in ("join", "and", "or") and isinstance(model.get("filterType"), str):
        raise SsrmRequestError("ssrm_unsupported_filter", "the Advanced Filter model is not supported.")
    grid = grid or _Grid({}, families, options, dataset)
    out = []
    for col_id, raw in model.items():
        fld = grid.field_of(str(col_id))
        if fld is None:
            raise SsrmRequestError("ssrm_unknown_column", f"filter on unknown column {col_id!r}.")
        if fld == skip:
            continue
        predicate = _model(fld, raw, families[fld], options)
        if predicate is not None:
            out.append(predicate)
    return tuple(out)


# --------------------------------------------------------------------- request → IR


def _window(request: Mapping[str, Any]) -> Tuple[int, Optional[int]]:
    start, end = request.get("startRow"), request.get("endRow")
    if start is None and end is None:
        return 0, None
    start, end = _Json.integer(start, "startRow"), _Json.integer(end, "endRow")
    if start < 0 or end < start:
        raise _invalid("startRow/endRow must satisfy 0 <= startRow <= endRow.")
    return start, end - start


def _sort_items(sort_model: Any) -> List[Tuple[str, bool, bool]]:
    """(colId, descending, absolute) per sortModel entry."""
    out = []
    for raw in _Json.items(sort_model, "sortModel"):
        item = _Json.obj(raw, "a sortModel entry")
        col_id = _Json.text(item.get("colId"), "a sortModel colId")
        direction = item.get("sort")
        if direction not in ("asc", "desc") or not isinstance(direction, str):
            raise _invalid(f"sort direction {direction!r}.")
        out.append((col_id, direction == "desc", item.get("type") == "absolute"))
    return out


def plan_request(request: Any, *, dataset: str, families: Mapping[str, str],
                 server_filters: Sequence[Any] = (), protected_fields: Sequence[str] = (),
                 column_members: Optional[Sequence[Tuple[Any, ...]]] = None,
                 options: SsrmOptions = SsrmOptions()) -> SsrmPlan:
    """Map one ``IServerSideGetRowsRequest``.

    ``server_filters`` are the server-owned row-security predicates; client filters on
    ``protected_fields`` are dropped, exactly as for the product's own requests. In pivot mode,
    ``column_members`` is the ordered column catalog (``exec.column_members``) of the same query.
    """
    request = _Json.obj(request, "the request")
    grid = _Grid(request, families, options, dataset)
    keys = _Json.items(request.get("groupKeys"), "groupKeys")
    if len(keys) > len(grid.groups):
        raise _invalid("groupKeys must be no longer than rowGroupCols.")
    rows = tuple(g.source for g in grid.groups)
    path = tuple(_group_key(k, families[rows[i]]) for i, k in enumerate(keys))
    protected = set(protected_fields)
    client = tuple(p for p in filter_predicates(request.get("filterModel"), families, options, grid=grid)
                   if not (_fields_of(p) & protected))
    filters = (*client, *server_filters)
    offset, limit = _window(request)
    pivot = request.get("pivotMode") is True
    sort_items = _sort_items(request.get("sortModel"))

    if len(path) == len(rows) and (rows or not pivot):  # below the last group level: the records
        record_sort: List[SortKey] = []
        for col_id, desc, absolute in sort_items:
            fld = grid.field_of(col_id)
            if fld is not None and fld not in {k.field for k in record_sort}:
                record_sort.append(SortKey(fld, desc, absolute=absolute))  # text + absolute: typed 422
        detail = DetailQuery(dataset, filters=filters, path_fields=rows, path=path, sort=tuple(record_sort),
                             window=Window(offset, limit))
        return SsrmPlan("records", detail, grid, record_slots=grid.record_slots())

    measures = [MeasureRef(v.alias, agg, v.source) for v, agg in zip(grid.values, grid.aggs, strict=True)]
    if not measures:  # a group row still needs one value to exist; AG Grid shows none of it
        measures.append(MeasureRef(grid.count_alias, "count", None))

    pivot_columns: Tuple[str, ...] = ()
    members: Tuple[Tuple[Any, ...], ...] = ()
    pivot_fields: List[str] = []
    cells: List[Tuple[str, int, str]] = []
    if pivot and grid.pivots:
        pivot_columns = tuple(p.source for p in grid.pivots)
        if column_members is None:
            raise _invalid("pivot mode needs the column catalog.")
        if len(column_members) > options.max_pivot_members:
            raise SsrmRequestError("ssrm_too_many_pivot_columns",
                                   f"more than {options.max_pivot_members} pivot members.")
        members = tuple(tuple(m) for m in column_members)
        pivot_fields, cells = _pivot_fields(members, grid.values, options)
    grid.check_slots(pivot_fields)

    sort = _sort(sort_items, grid, {v.col_id: v.alias for v in grid.values},
                 {f: (members[j], a) for f, j, a in cells if j >= 0}, {f: a for f, j, a in cells if j < 0})
    query = PivotQuery(dataset=dataset, rows=rows, measures=tuple(measures), filters=filters, sort=sort,
                       columns=pivot_columns, column_members=members, window=Window(offset, limit, path))
    return SsrmPlan("groups", query, grid, bool(pivot_columns), tuple(pivot_fields), not path, tuple(cells))


def _pivot_fields(members: Sequence[Tuple[Any, ...]], values: Sequence[_Bound],
                  options: SsrmOptions) -> Tuple[List[str], List[Tuple[str, int, str]]]:
    """``pivotResultFields`` and their cells. AG Grid splits each field at every separator to build the
    column groups and matches the last part to a value column's colId, so no part may contain the
    separator: such a request is refused, never mis-grouped."""
    sep = options.pivot_result_field_separator
    if not sep:
        raise ValueError("SsrmOptions.pivot_result_field_separator must not be empty.")

    def part(text: str, what: str) -> str:
        if sep in text:
            raise SsrmRequestError("ssrm_pivot_separator_conflict",
                                   f"{what} {text!r} contains the pivot result field separator {sep!r}; "
                                   "configure another serverSidePivotResultFieldSeparator.")
        return text

    for v in values:
        part(v.col_id, "value column")
    fields: List[str] = []
    cells: List[Tuple[str, int, str]] = []
    for j, member in enumerate(members):
        prefix = sep.join(part("" if v is None else str(json_value(v)), "pivot member") for v in member)
        for v in values:
            fields.append(f"{prefix}{sep}{v.col_id}")
            cells.append((fields[-1], j, v.alias))
    if options.pivot_row_total_label is not None:
        label = part(options.pivot_row_total_label, "row total label")
        for v in values:
            fields.append(f"{label}{sep}{v.col_id}")
            cells.append((fields[-1], -1, v.alias))  # -1: the row's own total
    if len(set(fields)) != len(fields):
        raise SsrmRequestError("ssrm_ambiguous_pivot_member",
                               "two pivot members print the same text; their columns cannot be told apart.")
    return fields, cells


def _fields_of(p: Any) -> Set[str]:
    if isinstance(p, PredicateGroup):
        return set().union(*(_fields_of(i) for i in p.items))
    return {p.field}


def _sort(sort_items: Sequence[Tuple[str, bool, bool]], grid: _Grid, values: Mapping[str, str],
          cells: Mapping[str, Tuple[Tuple[Any, ...], str]], totals: Mapping[str, str]) -> Tuple[SortKey, ...]:
    rows = tuple(g.source for g in grid.groups)
    out: List[SortKey] = []
    seen: Set[Tuple[str, Any]] = set()

    def add(key: SortKey) -> None:
        if (key.field, key.member) not in seen:
            seen.add((key.field, key.member))
            out.append(key)

    def level(fld: str, desc: bool, absolute: bool, *, strict: bool) -> None:
        # REQ-SORT-002: absolute orders a numeric dimension by magnitude. One auto column shows every level:
        # there it applies to the numeric levels only; on one text column it is a typed 422 (IR validation).
        add(SortKey(fld, desc, absolute=absolute and (strict or grid.families[fld] in _NUMERIC)))

    for col, desc, absolute in sort_items:
        auto_level = col[len(GROUP_AUTO_COLUMN_ID) + 1:] if col.startswith(GROUP_AUTO_COLUMN_ID + "-") else None
        if col == GROUP_AUTO_COLUMN_ID:  # one group column: every level by its own member
            for r in rows:
                level(r, desc, absolute, strict=False)
        elif auto_level is not None and grid.field_of(auto_level) in rows:
            level(str(grid.field_of(auto_level)), desc, absolute, strict=True)
        elif col in values or col in totals:
            add(SortKey(values.get(col) or totals[col], desc, absolute=absolute))
        elif col in cells:
            member, alias = cells[col]
            add(SortKey(alias, desc, absolute=absolute, member=member))
        elif grid.field_of(col) in rows:
            level(str(grid.field_of(col)), desc, absolute, strict=True)
        # Any other column names no value of this view and is ignored (REQ-SORT-004).
    return tuple(out)


# --------------------------------------------------------------------- core frame → LoadSuccessParams


def json_value(value: Any) -> Any:
    """A value as JSON without loss: exact decimal text for a decimal and for an integer JavaScript cannot
    hold, ``"Infinity"``/``"-Infinity"`` for the infinities (JSON has no number for them; JavaScript's
    ``Number`` reads the text), ISO text for temporal values. A NaN never reaches a response: it is NULL
    (REQ-NULL-005)."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, Decimal):
        return format(value, "f") if value.is_finite() else None
    if isinstance(value, int):
        return value if -_JS_SAFE_INTEGER <= value <= _JS_SAFE_INTEGER else str(value)
    if isinstance(value, float):
        if math.isinf(value):
            return "Infinity" if value > 0 else "-Infinity"
        return value if math.isfinite(value) else None
    if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    return value


def encode_groups(plan: SsrmPlan, frame: Any) -> Dict[str, Any]:
    """``LoadSuccessParams`` for a group level: rows, the exact child count, pivot fields, the grand total."""
    grid: _Grid = plan.grid
    window = plan.query.window

    def values(record: Mapping[str, Any]) -> Dict[str, Any]:
        v = record["values"]
        out: Dict[str, Any] = {}
        for bound in grid.values:
            grid.write(out, bound.out, json_value(v.get(bound.alias)))
        for f, j, alias in plan._pivot_cells:  # AG Grid reads a pivot result column flat: data[field]
            out[f] = json_value(v.get(alias if j < 0 else _cell(j, alias)))
        return out

    body: Dict[str, Any]
    if not grid.groups:  # no row groups: the grid's one row is the grand total
        grand = frame.grand_total_record()
        only = [] if grand is None else [{**values(grand), ID_FIELD: grand["key"]}]
        end = None if window.limit is None else window.offset + window.limit
        body = {"rowData": only[window.offset:end], "rowCount": len(only)}
    else:
        out_rows = []
        for record in frame.records():
            path = tuple(record["path"])
            row = values(record)
            for g, member in zip(grid.groups, path, strict=False):  # check_slots: no value shares these slots
                grid.write(row, g.out, CanonicalScalarCodec.encode(member))
            row[LABELS_FIELD] = {g.out: json_value(member) for g, member in zip(grid.groups, path, strict=False)}
            row[ID_FIELD] = record["key"]  # == CanonicalPathCodec.encode(path) (REQ-ID-001)
            out_rows.append(row)
        body = {"rowData": out_rows, "rowCount": int(frame.total or 0)}
        grand = frame.grand_total_record()
        if plan.needs_grand_total and grand is not None:
            body["grandTotalData"] = values(grand)
    if plan.pivot:
        body["pivotResultFields"] = list(plan.pivot_fields)
    return body


def _cell(member_index: int, alias: str) -> str:
    from ..core.ir import cell_name

    return cell_name(member_index, alias)


def encode_records(plan: SsrmPlan, page: Any, total: int, key: Sequence[str] = ()) -> Dict[str, Any]:
    """``LoadSuccessParams`` for records (REQ-DET-001), each with a namespaced row id: ``r`` + its key's
    typed values, or, with no configured key, ``p<position>@<parent path>``."""
    query = plan.query
    grid: _Grid = plan.grid
    parent = CanonicalPathCodec.encode(list(query.path))
    out = []
    for i, row in enumerate(page.to_pylist()):
        encoded: Dict[str, Any] = {}
        for out_field, column in plan.record_slots:  # the grid binding, as on group rows
            grid.write(encoded, out_field, json_value(row.get(column)))
        encoded[ID_FIELD] = ("r" + CanonicalPathCodec.encode([row[k] for k in key]) if key
                             else f"p{query.window.offset + i}@{parent}")
        out.append(encoded)
    return {"rowData": out, "rowCount": int(total)}


# --------------------------------------------------------------------- reads (inside the request's scope)


def type_families(relation: Any) -> Dict[str, str]:
    """Column → type family of a resolved (scoped) relation."""
    from ..core.registry import type_family

    return {name: type_family(dtype) for name, dtype in relation.schema().items()}


def _no_security(_: Mapping[str, str]) -> Tuple[Tuple[Any, ...], Tuple[str, ...]]:
    return (), ()


def _typed(read: Callable[[], Dict[str, Any]]) -> Dict[str, Any]:
    """The adapter's contract: a result or an ``SsrmRequestError``, IR validation included."""
    from ..core.exec import CatalogTooLarge
    from ..core.ir import IRValidationError
    from .core_bridge import CoreUnsupported

    try:
        return read()
    except IRValidationError as exc:
        raise SsrmRequestError("ssrm_invalid_query", str(exc)) from None
    except CoreUnsupported as exc:
        raise SsrmRequestError(exc.code, str(exc)) from None
    except CatalogTooLarge as exc:
        raise SsrmRequestError("ssrm_too_many_pivot_columns", f"more than {exc.at_most} pivot members.") from None


def _dataset_families(resolve: Callable[[str], Any], dataset: str) -> Dict[str, str]:
    from ibis.common.exceptions import TableNotFound

    from ..backends.table_catalog import DatasetNotRegisteredError

    try:
        return type_families(resolve(dataset))
    except (TableNotFound, DatasetNotRegisteredError):
        raise SsrmRequestError("ssrm_unknown_dataset", f"dataset {dataset!r} is not loaded on the server.") from None


def read_rows(request: Any, resolve: Callable[[str], Any], *, dataset: str,
              security: Security = _no_security, options: SsrmOptions = SsrmOptions(),
              level_store: Optional[Callable[[Any], Any]] = None) -> Dict[str, Any]:
    """``LoadSuccessParams`` of one ``IServerSideGetRowsRequest``: run inside the request's data scope.

    ``level_store`` is the controller's ``viewport_levels``: the level tier for the query (an Oracle source's
    level store), as the product's own pivot reads use it; without it a non-DuckDB source is read by the
    reference strategy."""
    from ..core import exec as core

    def read() -> Dict[str, Any]:
        families = _dataset_families(resolve, dataset)
        server, protected = security(families)
        key = tuple(options.record_keys.get(dataset, ()))
        if any(k not in families for k in key):
            raise ValueError(f"SsrmOptions.record_keys[{dataset!r}] names a column the dataset does not have.")

        def plan(members: Optional[Sequence[Tuple[Any, ...]]]) -> SsrmPlan:
            return plan_request(request, dataset=dataset, families=families, server_filters=server,
                                protected_fields=protected, column_members=members, options=options)

        first = plan(())
        if first.kind == "records":
            page, total = core.detail(first.query, resolve)
            return encode_records(first, page, total, key)
        final = first
        if first.query.columns:  # the column catalog of this filtered, scoped query: bounded work
            catalog = replace(first.query, column_members=(), window=Window())
            final = plan(core.column_members(catalog, resolve, at_most=options.max_pivot_members))
        needs_grand = final.needs_grand_total or not final.query.rows
        frame = core.execute(final.query, resolve, grand_total=needs_grand,
                             _level_store=level_store(final.query) if level_store is not None else None)
        return encode_groups(final, frame)

    return _typed(read)


def read_filter_values(request: Any, resolve: Callable[[str], Any], *, dataset: str,
                       security: Security = _no_security, options: SsrmOptions = SsrmOptions()) -> Dict[str, Any]:
    """Set Filter values of ``field`` under every other column's filter: ``{values, total}`` (lossless)."""
    from ..core import exec as core
    from ..core.ir import DistinctQuery

    def read() -> Dict[str, Any]:
        body = _Json.obj(request, "the request")
        column = _Json.text(body.get("field"), "field")
        families = _dataset_families(resolve, dataset)
        grid = _Grid({}, families, options, dataset)
        fld = grid.field_of(column)
        if fld is None:
            raise SsrmRequestError("ssrm_unknown_column", f"column {column!r} is not in the dataset.")
        server, protected = security(families)
        hidden = set(protected)
        client = tuple(p for p in filter_predicates(body.get("filterModel"), families, options, skip=fld, grid=grid)
                       if not (_fields_of(p) & hidden))
        raw_limit, raw_offset = body.get("limit"), body.get("offset")
        search = _Json.optional_text(body.get("search"), "search")
        limit = MAX_FILTER_VALUES if raw_limit is None else max(0, min(_Json.integer(raw_limit, "limit"),
                                                                       MAX_FILTER_VALUES))
        offset = 0 if raw_offset is None else max(0, _Json.integer(raw_offset, "offset"))
        query = DistinctQuery(dataset, fld, filters=(*client, *server), search=search or None,
                              window=Window(offset, limit))
        values, total = core.distinct_values(query, resolve)
        return {"values": [json_value(v) for v in values], "total": int(total)}

    return _typed(read)
