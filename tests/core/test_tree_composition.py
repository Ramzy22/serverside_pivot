"""The visible tree is a composition of children windows (REQ-PAGE-005, REQ-PAGE-006).

These pin the property the sibling index rests on: a node's values, its sibling order and its derived
measures do not depend on which other nodes are open, so a flat window can be assembled from per-parent
child lists (docs/architecture/AG_GRID_SSRM.md).
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from hypothesis import HealthCheck, given, settings
from pivot_engine.core.ir import MeasureRef, PivotQuery, SortKey, Window

from ..oracle.ir_adapter import oracle_children, to_oracle
from ..oracle.oracle import children, pivot
from .test_core_semantics import RECORDS, _assert_equal, examples, queries


def _rows(rows: list[Any]) -> list[tuple[tuple[Any, ...], dict]]:
    return [(r.path, dict(r.values)) for r in rows]


def _composed(query: PivotQuery, records: list) -> list[tuple[tuple[Any, ...], dict]]:
    oq = to_oracle(query)
    visible = pivot(oq, records)
    grand = [r for r in visible if r.path == ()]
    out: list[Any] = []
    if query.subtotals == "none" and query.rows:
        return _rows(children(oq, records, ()) + grand)
    expanded = None if query.expanded is None else set(query.expanded)
    after = query.subtotals == "after"

    def is_open(path: tuple[Any, ...]) -> bool:
        return (len(path) < len(query.rows) and (expanded is None or path in expanded)
                and path not in query.collapsed)

    def walk(parent: tuple[Any, ...]) -> None:
        for child in children(oq, records, parent):
            if not after:
                out.append(child)
            if is_open(child.path):
                walk(child.path)
            if after:
                out.append(child)

    walk(())
    return _rows(out + grand if after else grand + out)


@settings(max_examples=examples(150), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(records=RECORDS, query=queries())
def test_visible_tree_is_the_composition_of_children_windows(records, query):  # REQ-PAGE-005 REQ-PAGE-006
    query = replace(query, window=Window())
    visible = _rows(pivot(to_oracle(query), records))
    _assert_equal(visible, _composed(query, records))


RECS = [
    {"r": "A", "c": "x", "k": None, "v": 1, "w": 1}, {"r": "A", "c": "y", "k": None, "v": 9, "w": 1},
    {"r": "A", "c": "z", "k": None, "v": 4, "w": 1}, {"r": "B", "c": "x", "k": None, "v": 20, "w": 1},
    {"r": None, "c": "x", "k": None, "v": 3, "w": 1},
]
Q = PivotQuery(dataset="t", rows=("r", "c"), measures=(MeasureRef("s", "sum", "v"),),
               sort=(SortKey("s", desc=True),), expanded=frozenset())


def test_children_window_pages_within_the_parent_and_counts_all_children():  # REQ-PAGE-006
    rows, total = oracle_children(replace(Q, window=Window(1, 1)), RECS, ("A",))
    assert total == 3
    assert [p for p, _ in rows] == [("A", "z")]  # y=9, z=4, x=1
    roots, total = oracle_children(Q, RECS, ())
    assert total == 3 and [p for p, _ in roots] == [("B",), ("A",), (None,)]


def test_children_window_ignores_expansion_and_unknown_paths_have_none():  # REQ-PAGE-006
    collapsed = replace(Q, expanded=None, collapsed=frozenset({("A",)}))
    assert oracle_children(collapsed, RECS, ("A",)) == oracle_children(Q, RECS, ("A",))
    assert oracle_children(Q, RECS, ("nope",)) == ([], 0)
    assert oracle_children(Q, RECS, ("A", "x")) == ([], 0)  # a leaf


def test_flat_layout_has_children_only_at_the_root():  # REQ-PAGE-006 REQ-LAYOUT-002
    flat = replace(Q, subtotals="none", expanded=None)
    leaves, total = oracle_children(flat, RECS, ())
    assert total == 5 and all(len(p) == 2 for p, _ in leaves)
    assert oracle_children(flat, RECS, ("A",)) == ([], 0)


def test_collapsed_node_stays_shown_and_hides_its_descendants():  # REQ-PAGE-005
    q = replace(Q, expanded=None, collapsed=frozenset({("A",)}))
    paths = [r.path for r in pivot(to_oracle(q), RECS)]
    assert paths == [(), ("B",), ("B", "x"), ("A",), (None,), (None, "x")]
