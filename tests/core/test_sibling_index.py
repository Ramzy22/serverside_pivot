"""Sibling tables reproduce the level tier's view (docs/architecture/AG_GRID_SSRM.md).

With everything expanded, the tree assembled from the sibling tables in ``__sib`` order equals the
current read row for row: paths, order, measures and derived measures (REQ-PAGE-005, REQ-PAGE-006).
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from pivot_engine.core.exec import execute
from pivot_engine.core.frame import DEPTH
from pivot_engine.core.ir import (
    DerivedMeasure,
    MeasureRef,
    PivotQuery,
    Predicate,
    SortKey,
    Window,
)
from pivot_engine.core.physical.level_tables import store_for
from pivot_engine.core.physical.sibling_index import SIB, is_flat

from .test_core_semantics import RECORDS, _assert_equal, _con, _table, examples, queries


def _full(query: PivotQuery) -> PivotQuery:
    return replace(query, expanded=None, collapsed=frozenset(), window=Window())


def _composed(con: Any, query: PivotQuery, store: Any = None) -> list[tuple[tuple[Any, ...], dict]]:
    store = store_for(con) if store is None else store
    relation = con.table("t")
    rows = query.rows
    aliases = [*(m.alias for m in query.measures), *(d.alias for d in query.derived)]
    depths = [0, len(rows)] if query.subtotals == "none" and rows else range(len(rows) + 1)
    by_parent: dict[tuple[Any, ...], list[dict]] = {}
    grand = None
    for depth in depths:
        for row in store.sibling_rows(query, relation, depth).to_pylist():
            assert row[DEPTH] == depth
            path = tuple(row[k] for k in rows[:depth])
            node = {"path": path, "sib": row[SIB], "values": {a: row[a] for a in aliases}}
            if depth == 0:
                grand = node
            else:
                parent = () if is_flat(query, depth) else path[:-1]
                by_parent.setdefault(parent, []).append(node)
    for siblings in by_parent.values():
        siblings.sort(key=lambda n: n["sib"])
        assert [n["sib"] for n in siblings] == list(range(len(siblings)))
    out: list[dict] = []
    after = query.subtotals == "after"

    def walk(parent: tuple[Any, ...]) -> None:
        for node in by_parent.get(parent, []):
            if not after:
                out.append(node)
            if query.subtotals != "none" and len(node["path"]) < len(rows):
                walk(node["path"])
            if after:
                out.append(node)

    walk(())
    assert grand is not None
    ordered = out + [grand] if after or query.subtotals == "none" else [grand, *out]
    return [(n["path"], n["values"]) for n in ordered]


def _current(con: Any, query: PivotQuery, **options: Any) -> list[tuple[tuple[Any, ...], dict]]:
    aliases = [*(m.alias for m in query.measures), *(d.alias for d in query.derived)]
    return [(r["path"], {a: r["values"][a] for a in aliases})
            for r in execute(query, con.table, **options).records()]


@settings(max_examples=examples(150), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(records=RECORDS, query=queries())
def test_sibling_tables_compose_the_current_view(records, query):  # REQ-PAGE-006
    query = _full(query)
    con = _con(_table(records))
    _assert_equal(_composed(con, query), _current(con, query))


R = [{"r": r, "c": c, "k": None, "v": v, "w": 1}
     for r, c, v in [("A", "x", 1), ("A", "y", 9), ("A", "z", 4), ("B", "x", 20), (None, "x", 3), ("B", "y", None)]]
BASE = PivotQuery(dataset="t", rows=("r", "c"), measures=(MeasureRef("s", "sum", "v"),))


@pytest.mark.parametrize("query", [
    BASE,
    replace(BASE, sort=(SortKey("s", desc=True),)),
    replace(BASE, sort=(SortKey("r", desc=True),), subtotals="after"),
    replace(BASE, subtotals="none", sort=(SortKey("s", desc=True),)),
    replace(BASE, derived=(DerivedMeasure("pp", "percent_of_parent", "s"), DerivedMeasure("rk", "rank", "s"),
                           DerivedMeasure("cu", "cumulative", "s"), DerivedMeasure("pt", "percent_of_total", "s"))),
    replace(BASE, result_filters=(Predicate("s", ">", 2),), derived=(DerivedMeasure("rk", "rank", "s"),)),
], ids=["plain", "measure-sort", "dim-desc-after", "flat", "derived", "result-filter"])
def test_sibling_tables_compose_examples(query):  # REQ-PAGE-006
    con = _con(_table(R))
    _assert_equal(_composed(con, query), _current(con, query))


def test_parents_are_filled_incrementally_and_reused():  # REQ-PAGE-005
    con = _con(_table(R))
    store = store_for(con)
    relation = con.table("t")
    first = store.sibling_rows(BASE, relation, 2, frozenset({("A",)}))
    assert {row["r"] for row in first.to_pylist()} == {"A"}
    both = store.sibling_rows(BASE, relation, 2, frozenset({("A",), (None,)}))
    assert sorted((row["r"] or "", row["c"], row[SIB]) for row in both.to_pylist()) == [
        ("", "x", 0), ("A", "x", 0), ("A", "y", 1), ("A", "z", 2)]
    assert len(store.siblings) == 1
    everything = store.sibling_rows(BASE, relation, 2)
    assert everything.num_rows == 6


@pytest.mark.parametrize("ragged", [False, True])
@pytest.mark.parametrize("totals", ["visible", "all_data"])
def test_oracle_filled_sibling_tables_match_the_reference_strategy(ragged, totals):  # REQ-PAGE-006
    import ibis
    import pyarrow as pa
    from pivot_engine.core.ir import MeasureFilter, Ragged
    from pivot_engine.core.physical.oracle_levels import OracleLevelStore

    source = ibis.duckdb.connect()
    source.create_table("t", pa.table({"r": ["A", "A", "B", "B", None], "b": ["a", None, "c", "c", "d"],
                                       "k": ["X", "Y", "Z", "T", "T"], "v": [7, 8, 2, 3, 1]}))
    store = OracleLevelStore(64 << 20)
    hierarchy = Ragged(("r", "b", "k"), (None,)) if ragged else None
    q = PivotQuery("t", hierarchy.names() if hierarchy else ("r", "b", "k"),
                   (MeasureRef("net", "sum", "v"), MeasureRef("n", "count_distinct", "v")),
                   ragged=hierarchy, totals=totals, sort=(SortKey("net", desc=True),),
                   measure_filters=(MeasureFilter(2, "net", ">", 0),),
                   derived=(DerivedMeasure("running", "cumulative", "net"),
                            DerivedMeasure("pp", "percent_of_parent", "net")))
    try:
        store.sibling_rows(q, source.table("t"), len(q.rows), frozenset({("A", "a")}))  # partial first
        _assert_equal(_composed(source, q, store), _current(source, q, strategy="union_all"))
    finally:
        store.invalidate()
        store.backend.disconnect()
        source.disconnect()
