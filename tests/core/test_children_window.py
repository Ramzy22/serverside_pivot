"""Children windows through the core equal the oracle (REQ-PAGE-006).

The level tier reads them from the sibling index; every other strategy cuts them from the whole ordered
tree. Both must give the oracle's children, in order, with the child count and the grand total.
"""

from __future__ import annotations

from dataclasses import replace

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from pivot_engine.core.exec import compile_query, execute
from pivot_engine.core.ir import (
    DerivedMeasure, DetailQuery, IRValidationError, MeasureRef, PivotQuery, SortKey, Window, from_wire, to_wire,
)

from ..oracle.ir_adapter import oracle_children, oracle_rows
from .test_core_semantics import DIM, RECORDS, _assert_equal, _con, _table, examples, queries


def _read(con, query, **options):
    frame = execute(query, con.table, grand_total=True, **options)
    rows = [(r["path"], r["values"]) for r in frame.records()]
    grand = frame.grand_total_record()
    return rows, frame.total, None if grand is None else grand["values"]


@settings(max_examples=examples(120), deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(records=RECORDS, query=queries(), data=st.data())
@pytest.mark.parametrize("strategy", [None, "union_all"])
def test_children_window_equals_the_oracle(strategy, records, query, data):  # REQ-PAGE-006
    full = replace(query, expanded=None, collapsed=frozenset(), window=Window())
    nodes = [p for p, _ in oracle_rows(full, records) if len(p) < max(len(query.rows), 1)]
    parent = data.draw(st.sampled_from(nodes) | st.tuples(DIM).filter(lambda _: len(query.rows) > 1)
                       if len(query.rows) > 1 else st.sampled_from(nodes))
    window = Window(data.draw(st.integers(0, 4)), data.draw(st.none() | st.integers(0, 4)), parent)
    query = replace(query, window=window)
    expected, total = oracle_children(query, records, parent)
    grand = [v for p, v in oracle_rows(full, records) if p == ()][0]
    con = _con(_table(records))
    # Sibling tables hold every parent loaded so far: warm the store with another parent's children,
    # or with every node, so a read must select its own parent's rows.
    warm = data.draw(st.sampled_from(["none", "other", "all"]))
    if warm == "other":
        _read(con, replace(query, window=Window(0, None, data.draw(st.sampled_from(nodes)))), strategy=strategy)
    elif warm == "all" and strategy is None:
        from pivot_engine.core.physical.level_tables import store_for

        for depth in range(len(query.rows) + 1):
            store_for(con).sibling_rows(query, con.table("t"), depth)
    rows, got_total, got_grand = _read(con, query, strategy=strategy)
    _assert_equal(rows, expected)
    assert got_total == total
    _assert_equal([((), got_grand)], [((), grand)])


R = [{"r": r, "c": c, "k": k, "v": v, "w": 1} for r, c, k, v in [
    ("A", "x", "p", 1), ("A", "y", "p", 9), ("A", "z", "q", 4), ("B", "x", "p", 20), (None, "x", None, 3)]]
Q = PivotQuery(dataset="t", rows=("r", "c"), measures=(MeasureRef("s", "sum", "v"),),
               sort=(SortKey("s", desc=True),), columns=("k",), column_members=(("p",), ("q",)),
               expanded=frozenset())


def test_children_window_reads_one_parent_and_ignores_expansion():  # REQ-PAGE-006
    con = _con(_table(R))
    rows, total, grand = _read(con, replace(Q, window=Window(1, 2, ("A",))))
    assert total == 3
    assert [p for p, _ in rows] == [("A", "z"), ("A", "x")]
    assert rows[0][1]["s"] == 4 and grand["s"] == 37
    assert _read(con, replace(Q, collapsed=frozenset({("A",)}), window=Window(1, 2, ("A",))))[0] == rows


@pytest.mark.parametrize("strategy", [None, "union_all"])
@pytest.mark.parametrize("window", [Window(), Window(0, 10, ())])
@pytest.mark.parametrize("rows", [("r",), ("r", "c")])
def test_percent_of_parent_needs_a_visible_parent(strategy, window, rows):  # REQ-AGG-007
    """Without subtotals the leaves of a deeper tree have no parent row; those of one level have the grand total."""
    con = _con(_table(R))
    query = replace(Q, rows=rows, columns=(), column_members=(), expanded=None, subtotals="none", window=window,
                    derived=(DerivedMeasure("p", "percent_of_parent", "s"),))
    expected = oracle_rows(query, R) if window.parent is None else oracle_children(query, R, ())[0]
    _assert_equal(_read(con, query, strategy=strategy)[0], expected)
    shares = {v["p"] for path, v in expected if path}
    assert shares == {None} if len(rows) == 2 else None not in shares


def test_children_of_a_leaf_or_unknown_node_are_empty():  # REQ-PAGE-006
    con = _con(_table(R))
    for parent in [("A", "x"), ("nope",)]:
        rows, total, grand = _read(con, replace(Q, window=Window(0, 10, parent)))
        assert (rows, total) == ([], 0) and grand["s"] == 37


def test_flat_layout_children_are_the_leaves_of_the_root():  # REQ-PAGE-006 REQ-LAYOUT-002
    con = _con(_table(R))
    flat = replace(Q, subtotals="none", expanded=None)
    rows, total, _ = _read(con, replace(flat, window=Window(0, 2, ())))
    assert total == 5 and [p for p, _ in rows] == [("B", "x"), ("A", "y")]
    assert _read(con, replace(flat, window=Window(0, 2, ("A",))))[:2] == ([], 0)


def test_children_window_is_part_of_the_query_identity_and_wire_form():  # REQ-PAGE-006
    from pivot_engine.core.exec import fingerprint

    q = replace(Q, window=Window(0, 5, ("A", None)))
    assert from_wire(to_wire(q)) == q
    assert fingerprint(q) != fingerprint(replace(q, window=Window(0, 5, ("A", "None"))))
    assert fingerprint(q) != fingerprint(replace(q, window=Window(0, 5)))
    with pytest.raises(IRValidationError):
        execute(replace(Q, window=Window(0, 5, ("A", "x", "extra"))), _con(_table(R)).table)
    with pytest.raises(IRValidationError):
        DetailQuery("t", window=Window(0, 5, ())).validate({"r": "string"})
    with pytest.raises(ValueError):
        compile_query(q, _con(_table(R)).table)
