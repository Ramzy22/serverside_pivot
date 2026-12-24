"""Record-level reads: drill-through / detail pages (REQ-DET-001).

The records under one node are the E0 records whose path dimensions equal
the node's typed path with null-safe equality (a NULL member selects the NULL
group, never "everything").  Pages follow a total order: the requested sort
keys (NULLS LAST), then every column ascending, so pages never overlap or
skip, whichever backend runs them.
"""

from __future__ import annotations

from typing import Any, List, Tuple

from ..ir import DetailQuery, DistinctQuery
from .union_all import _member_condition, distinct_rows, filtered, magnitude_ties, sort_terms

__all__ = ["lower_detail", "lower_distinct", "lower_records"]


def _search(table: Any, needle: str) -> Any:
    """Case-insensitive substring over every column's text form; NULL never matches."""
    lowered = needle.lower()
    terms = [table[c].cast("string").lower().contains(lowered).fill_null(False) for c in table.columns]
    out = terms[0]
    for term in terms[1:]:
        out = out | term
    return out


def lower_records(query: DetailQuery, relation: Any) -> Any:
    """The records a detail query selects, unordered and unpaged (E0 under the node)."""
    table = filtered(relation, query)
    if query.path_fields:
        table = table.filter(_member_condition(table, table.schema(), query.path_fields, query.path))
    if query.search:
        table = table.filter(_search(table, query.search))
    return table


def lower_detail(query: DetailQuery, relation: Any) -> Tuple[Any, Any]:
    """(page expression, count expression) for a detail query."""
    table = filtered(relation, query)
    if query.path_fields:
        table = table.filter(_member_condition(table, table.schema(), query.path_fields, query.path))
    if query.search:
        table = table.filter(_search(table, query.search))
    order: List[Any] = []
    sorted_fields = set()
    for key in query.sort:
        order += sort_terms(table[key.field], desc=key.desc, absolute=key.absolute, nulls_first=False)
        sorted_fields.add(key.field)
    # Every requested key first, then what breaks their ties: by magnitude -v and v tie (REQ-SORT-002), and
    # the value decides only after the later keys did not (NULLs are already placed).
    order += [table[key.field].asc() for key in query.sort if key.absolute and magnitude_ties(table[key.field])]
    for name in table.columns:  # total order: deterministic pages
        if name not in sorted_fields:
            order += [table[name].isnull().ifelse(1, 0), table[name].asc()]
    page = table.order_by(order)
    if query.window.limit is not None or query.window.offset:
        page = page.limit(query.window.limit, offset=query.window.offset)
    return page, table.count()



def lower_distinct(query: DistinctQuery, relation: Any) -> Tuple[Any, Any]:
    """(page of distinct values ordered by value, NULLS LAST; their count)."""
    table = filtered(relation, query)
    if query.search:
        col = table[query.column]
        table = table.filter(col.cast("string").lower().contains(query.search.lower()).fill_null(False))
    values = distinct_rows(table, [query.column])
    page = values.order_by([values[query.column].isnull().ifelse(1, 0), values[query.column].asc()])
    if query.window.limit is not None or query.window.offset:
        page = page.limit(query.window.limit, offset=query.window.offset)
    return page, values.count()
