"""Values at the edges of their types, on every strategy: NaN is NULL (REQ-NULL-005), the infinities are values,
and an absolute sort orders by exact magnitude over the whole type (REQ-SORT-002)."""

from __future__ import annotations

import math

import ibis
import pyarrow as pa
import pytest

from pivot_engine.core.exec import column_members, detail, distinct_values, execute
from pivot_engine.core.identity import CanonicalScalarCodec
from pivot_engine.core.ir import (
    ColumnOrder,
    DetailQuery,
    DistinctQuery,
    MeasureRef,
    PivotQuery,
    Predicate,
    PredicateGroup,
    SortKey,
)

STRATEGIES = [None, "union_all", "leaf_partials"]
NAN, INF = float("nan"), float("inf")


@pytest.fixture(scope="module")
def con():
    con = ibis.duckdb.connect()
    con.create_table("f", pa.table({"x": pa.array([1.25, NAN, None, INF, -INF, NAN]), "v": [1, 2, 4, 8, 16, 32],
                                    "id": [1, 2, 3, 4, 5, 6]}))
    con.create_table("i", pa.table({
        "i8": pa.array([-128, 127, -5, 3, None], pa.int8()),
        "i64": pa.array([-(2**63), 2**63 - 1, -5, 3, None], pa.int64()),
        "u64": pa.array([2**64 - 1, 0, 5, 2**63 + 1, None], pa.uint64()),
        "v": [1, 2, 3, 4, 5], "id": [1, 2, 3, 4, 5]}))
    return con


def _groups(con, rows, strategy, **kwargs):
    query = PivotQuery(con_name(rows), rows, (MeasureRef("n", "count", None), MeasureRef("s", "sum", "v")), **kwargs)
    return [r for r in execute(query, con.table, strategy=strategy).records() if r["path"]]


def con_name(rows):
    return "f" if rows == ("x",) else "i"


@pytest.mark.parametrize("strategy", STRATEGIES)
def test_nan_is_the_null_member(con, strategy):
    """REQ-NULL-005: NaN and NULL are one member; the infinities are members of their own."""
    groups = _groups(con, ("x",), strategy)
    by_member = {None if r["path"][0] is None else r["path"][0]: (r["values"]["n"], r["values"]["s"]) for r in groups}
    assert by_member == {1.25: (1, 1), INF: (1, 8), -INF: (1, 16), None: (3, 38)}
    for r in groups:  # every member has a row id
        CanonicalScalarCodec.encode(r["path"][0])


def test_nan_matches_what_null_matches(con):
    def ids(*filters):
        page, _ = detail(DetailQuery("f", filters=filters, sort=(SortKey("id"),)), con.table)
        return [r["id"] for r in page.to_pylist()]

    assert ids(Predicate("x", "is_null")) == [2, 3, 6]
    assert ids(Predicate("x", "in", (None,))) == [2, 3, 6]
    assert ids(Predicate("x", ">", 0.0)) == [1, 4]  # a comparison never matches NULL, so never NaN
    assert ids(Predicate("x", "!=", 1.25)) == [4, 5]
    assert ids(Predicate("x", "not_in", (1.25,))) == [2, 3, 4, 5, 6]
    assert ids(PredicateGroup("or", (Predicate("x", "=", INF), Predicate("x", "=", -INF)))) == [4, 5]
    page, _ = detail(DetailQuery("f", sort=(SortKey("id"),)), con.table)
    assert [r["x"] for r in page.to_pylist()] == [1.25, None, None, INF, -INF, None]  # records: NaN is NULL


def test_nan_is_one_filter_option_and_aggregates_skip_it(con):
    values, total = distinct_values(DistinctQuery("f", "x"), con.table)
    assert values == [-INF, 1.25, INF, None] and total == 4
    grand = execute(PivotQuery("f", (), (MeasureRef("s", "sum", "x"), MeasureRef("n", "count", "x"))), con.table,
                    grand_total=True).grand_total_record()
    assert grand["values"]["n"] == 3 and math.isnan(grand["values"]["s"])  # inf + -inf: arithmetic, not input
    finite = execute(PivotQuery("f", (), (MeasureRef("s", "sum", "x"),), filters=(Predicate("x", "<", 2.0),)),
                     con.table, grand_total=True).grand_total_record()
    assert finite["values"]["s"] == 1.25 - INF


@pytest.mark.parametrize("strategy", STRATEGIES)
@pytest.mark.parametrize(("field", "ascending"), [
    ("i8", [3, -5, 127, -128]),
    ("i64", [3, -5, 2**63 - 1, -(2**63)]),  # 2^63 is the one magnitude above 2^63 - 1
    ("u64", [0, 5, 2**63 + 1, 2**64 - 1]),
])
def test_absolute_sort_is_exact_over_the_whole_type(con, strategy, field, ascending):
    """REQ-SORT-002: abs of a signed type's least value overflows the type; the magnitude never does."""
    for desc in (False, True):
        sort = (SortKey(field, desc, absolute=True),)
        groups = _groups(con, (field,), strategy, sort=sort)
        expected = (list(reversed(ascending)) if desc else ascending) + [None]  # NULLS LAST
        assert [r["path"][0] for r in groups] == expected
        flat = _groups(con, (field,), strategy, sort=sort, subtotals="none")
        assert [r["path"][0] for r in flat] == expected
        if strategy is None:  # records and column members order the same way
            page, _ = detail(DetailQuery("i", sort=sort), con.table)
            assert [r[field] for r in page.to_pylist()] == expected
            members = column_members(PivotQuery("i", (), (MeasureRef("s", "sum", "v"),), columns=(field,)),
                                     con.table, order=(ColumnOrder(field, desc, absolute=True),))
            assert [m[0] for m in members] == expected


def test_infinite_members_round_trip():
    for value in (INF, -INF):
        assert CanonicalScalarCodec.decode(CanonicalScalarCodec.encode(value)) == value
    with pytest.raises(Exception, match="NaN"):
        CanonicalScalarCodec.encode(NAN)


def test_a_float_level_below_the_block_depth_is_typed_for_duckdb(con):
    """The level tier casts a NULL for each row field below a block's depth; the cast must name DuckDB's type
    (DOUBLE), not Ibis' (float64), or a children window over a float level fails (found by the SSRM fuzz)."""
    from pivot_engine.core.ir import Window

    con.create_table("g", pa.table({"t": ["a", "a", "b"], "y": [1.0, 2.0, 3.0]}), overwrite=True)
    query = PivotQuery("g", ("t", "y"), (MeasureRef("n", "count", None),), window=Window(parent=()))
    assert [r["path"] for r in execute(query, con.table).records() if r["path"]] == [("a",), ("b",)]
    below = PivotQuery("g", ("t", "y"), (MeasureRef("n", "count", None),), window=Window(parent=("a",)))
    assert [r["path"] for r in execute(below, con.table).records() if r["path"]] == [("a", 1.0), ("a", 2.0)]



_MAGNITUDES = [v for m in range(1, 301) for v in (-m, m)]  # -v and v tie on magnitude: the value, ascending


@pytest.mark.parametrize("strategy", STRATEGIES)
@pytest.mark.parametrize("desc", [False, True])
@pytest.mark.parametrize("insertion", ["positive_first", "negative_first"])
def test_an_absolute_sort_is_a_total_order(con, strategy, desc, insertion):
    """REQ-SORT-002, REQ-PAGE-001: by magnitude -v and v tie, so without the value as a last key their order
    may differ between two requests and a page boundary between them loses one record and repeats the other.
    Enough ties, inserted either way round, that an order left to the engine shows."""
    from pivot_engine.core.ir import Window

    values = [v for m in range(300, 0, -1) for v in ((m, -m) if insertion == "positive_first" else (-m, m))]
    name = f"z_{insertion}"
    con.create_table(name, pa.table({"g": ["a"] * len(values), "x": values, "v": [1] * len(values)}),
                     overwrite=True)
    expected = [v for m in range(300, 0, -1) for v in (-m, m)] if desc else _MAGNITUDES
    sort = (SortKey("x", desc, absolute=True),)
    measures = (MeasureRef("n", "count", None),)
    for subtotals in ("before", "none"):
        query = PivotQuery(name, ("g", "x"), measures, sort=sort, subtotals=subtotals)
        rows = [r["path"][1] for r in execute(query, con.table, strategy=strategy).records() if len(r["path"]) == 2]
        assert rows == expected, subtotals
    window = PivotQuery(name, ("g", "x"), measures, sort=sort, window=Window(parent=("a",)))
    assert [r["path"][1] for r in execute(window, con.table, strategy=strategy).records()
            if len(r["path"]) == 2] == expected
    if strategy is None:
        assert [r["x"] for r in detail(DetailQuery(name, sort=sort), con.table)[0].to_pylist()] == expected
        pages = [r["x"] for start in range(0, len(values), 50) for r in detail(
            DetailQuery(name, sort=sort, window=Window(start, 50)), con.table)[0].to_pylist()]
        assert pages == expected
        order = (ColumnOrder("x", desc, absolute=True),)
        for rows in ((), ("g",)):  # with rows, the level tier's own column order
            members = column_members(PivotQuery(name, rows, measures, columns=("x",)), con.table, order=order)
            assert [m[0] for m in members] == expected, rows


def test_the_level_tier_orders_column_members_totally_by_magnitude(con):
    """REQ-SORT-002: the level tier's own column-member order breaks a magnitude tie by the value too
    (shuffled, many ties: a tie left to DuckDB's sort comes back in scan order)."""
    import random

    values = [v for m in range(1, 3001) for v in (m, -m)]
    random.Random(7).shuffle(values)
    con.create_table("zc", pa.table({"g": ["a"] * len(values), "x": values, "v": [1] * len(values)}),
                     overwrite=True)
    query = PivotQuery("zc", ("g",), (MeasureRef("n", "count", None),), columns=("x",))
    members = column_members(query, con.table, order=(ColumnOrder("x", False, absolute=True),))
    assert [m[0] for m in members] == [v for m in range(1, 3001) for v in (-m, m)]


@pytest.mark.parametrize("make", [
    lambda nan: Predicate("x", "<", nan),
    lambda nan: Predicate("x", "in", (nan, 1.25)),
    lambda nan: PredicateGroup("or", (Predicate("x", "=", 1.25), Predicate("x", "between", (nan, 2.0)))),
])
def test_no_filter_compares_with_nan(con, make):
    """REQ-NULL-005: NaN is no value; DuckDB orders it above every number, so ``x < NaN`` would be every record."""
    from decimal import Decimal

    from pivot_engine.core.ir import IRValidationError, MeasureFilter

    for nan in (NAN, Decimal("NaN")):
        with pytest.raises(IRValidationError):
            detail(DetailQuery("f", filters=(make(nan),)), con.table)
    with pytest.raises(IRValidationError):
        execute(PivotQuery("f", ("x",), (MeasureRef("s", "sum", "v"),),
                           measure_filters=(MeasureFilter(1, "s", "<", NAN),)), con.table)


@pytest.mark.parametrize(("value", "holds"), [
    (0.5, True), (-3.0000000054977558e38, True), (INF, True), (-INF, True), (1, True),
    (1e100, False), (0.1, False), (3e38, False), (2**24 + 1, False), (10**400, False), (NAN, False), ("0.5", False)])
def test_a_float32_member_is_a_value_the_type_holds_exactly(con, value, holds):
    """REQ-NULL-005, REQ-TOT-009: a group key on FLOAT32 must survive the round trip through the type."""
    from pivot_engine.core.ir import IRValidationError, Window

    con.create_table("f32", pa.table({"y": pa.array([0.5, -3e38, INF], pa.float32()), "v": [1, 2, 3]}),
                     overwrite=True)
    for query in (PivotQuery("f32", ("y", "v"), (MeasureRef("n", "count", None),), window=Window(parent=(value,))),
                  DetailQuery("f32", path_fields=("y",), path=(value,))):
        run = (lambda: execute(query, con.table)) if isinstance(query, PivotQuery) else (lambda: detail(query, con.table))
        if holds:
            run()
        else:
            with pytest.raises(IRValidationError):
                run()


def test_a_float64_member_must_not_round(con):
    """An integer key beyond 2^53 rounds to a different double: it would select another member."""
    from pivot_engine.core.ir import IRValidationError

    con.create_table("f64", pa.table({"y": [float(2**53)], "v": [1]}), overwrite=True)
    assert len(detail(DetailQuery("f64", path_fields=("y",), path=(2**53,)), con.table)[0]) == 1
    with pytest.raises(IRValidationError):
        detail(DetailQuery("f64", path_fields=("y",), path=(2**53 + 1,)), con.table)


@pytest.mark.parametrize(("id_desc", "expected"), [(False, [1, 2, 3, 4]), (True, [2, 1, 4, 3])])
def test_every_requested_key_precedes_the_magnitude_tie(con, id_desc, expected):
    """REQ-SORT-001, REQ-SORT-002: the value breaks a -v/v tie only after the later requested keys, as among
    sibling groups; placed right after its own key it would overrule them."""
    con.create_table("mk", pa.table({"amount": [1, -1, 2, -2], "id": [1, 2, 3, 4]}), overwrite=True)
    sort = (SortKey("amount", absolute=True), SortKey("id", id_desc))
    assert [r["id"] for r in detail(DetailQuery("mk", sort=sort), con.table)[0].to_pylist()] == expected
    for strategy in STRATEGIES:  # the same precedence among groups, the second key a measure
        query = PivotQuery("mk", ("amount",), (MeasureRef("i", "min", "id"),),
                           sort=(sort[0], SortKey("i", id_desc)))
        ids = [r["values"]["i"] if "values" in r else r["i"] for r in execute(query, con.table, strategy=strategy)
               .records() if r["path"]]
        assert ids == expected, strategy
