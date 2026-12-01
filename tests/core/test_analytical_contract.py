"""Cross-strategy and metamorphic checks of the analytical contract."""

from dataclasses import replace
from decimal import Decimal

import pyarrow as pa
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from pivot_engine.core.exec import clear_compile_cache, execute
from pivot_engine.core.ir import DerivedMeasure, MeasureFilter, MeasureRef, PivotQuery, Predicate, Window

from ..oracle.ir_adapter import oracle_rows
from ..oracle.equivalence import equivalent
from .test_core_semantics import _assert_equal, _con, examples
from .test_ts_emitter_conformance import _run, emitter


PORTFOLIO = [
    {"portfolio": "Equity", "desk": None, "revenue": 1000, "profit": 200},
    {"portfolio": "Bonds", "desk": "Rates", "revenue": 6000, "profit": 600},
    {"portfolio": "Bonds", "desk": None, "revenue": 3000, "profit": 300},
]


def portfolio_query():
    return PivotQuery(
        "t", ("portfolio", "desk"),
        (MeasureRef("revenue", "sum", "revenue"), MeasureRef("profit", "sum", "profit")),
        derived=(DerivedMeasure("margin", "ratio", "profit", "revenue"),
                 DerivedMeasure("parent_share", "percent_of_parent", "profit")),
    )


@pytest.mark.parametrize("strategy", [None, "union_all", "leaf_partials"])
def test_margin_and_parent_shares_are_recomputed_at_each_level(strategy):
    con = _con(pa.Table.from_pylist(PORTFOLIO))
    try:
        query = portfolio_query()
        rows = [(r["path"], r["values"]) for r in execute(query, con.table, strategy=strategy).records()]
        _assert_equal(rows, oracle_rows(query, PORTFOLIO))
        by_path = dict(rows)
        assert by_path[()]["margin"] == 0.11
        assert by_path[()]["parent_share"] is None
        assert by_path[("Equity",)]["margin"] == 0.20
        assert by_path[("Bonds",)]["margin"] == 0.10
        assert by_path[("Bonds", None)]["parent_share"] == 1 / 3
    finally:
        con.disconnect()


def test_emitter_parent_denominator_survives_a_page_without_its_parent(emitter):
    query = replace(portfolio_query(), window=Window(2, 1))
    rows = _run(emitter, query, pa.Table.from_pylist(PORTFOLIO))
    _assert_equal(rows, oracle_rows(query, PORTFOLIO))
    assert rows[0][0] == ("Bonds", "Rates")
    assert rows[0][1]["parent_share"] == 2 / 3


def test_reference_comparison_rejects_rounding_of_exact_results():
    assert not equivalent(2**53, 2**53 + 1)
    assert not equivalent(float(2**53 + 1), 2**53 + 1)
    assert not equivalent(Decimal("100000000000000.01"), Decimal("100000000000000.02"))
    assert equivalent(0.30000000000000004, 0.3)


RECORD = st.fixed_dictionaries({
    "portfolio": st.sampled_from([None, "A", "a", "B"]),
    "desk": st.sampled_from([None, "", "A", "b"]),
    "revenue": st.integers(0, 1000),
    "profit": st.one_of(st.none(), st.integers(-100, 100), st.integers(2**53, 2**53 + 256)),
})
PORTFOLIO_SCHEMA = pa.schema([
    ("portfolio", pa.string()), ("desk", pa.string()), ("revenue", pa.int64()), ("profit", pa.int64()),
])


def read(query, con, strategy=None):
    return [(r["path"], r["values"]) for r in execute(query, con.table, strategy=strategy).records()]


@settings(max_examples=examples(25), deadline=None)
@given(records=st.lists(RECORD, max_size=7), page_size=st.integers(2, 6))
def test_analytical_values_survive_viewport_cache_expansion_and_record_order(records, page_size):
    table = pa.Table.from_pylist(records, schema=PORTFOLIO_SCHEMA)
    con = _con(table)
    shuffled = _con(pa.Table.from_pylist(list(reversed(records)), schema=PORTFOLIO_SCHEMA))
    try:
        query = portfolio_query()
        expected = oracle_rows(query, records)
        actual = read(query, con)
        _assert_equal(actual, expected)
        _assert_equal(read(query, con), expected)
        clear_compile_cache()
        _assert_equal(read(query, con, "leaf_partials"), expected)
        _assert_equal(read(query, shuffled, "union_all"), expected)

        collapsed = read(replace(query, expanded=frozenset()), con)
        _assert_equal(collapsed, [(path, values) for path, values in expected if len(path) < 2])
        reconstructed = []
        for offset in range(0, len(expected), page_size):
            reconstructed.extend(read(replace(query, window=Window(offset, page_size)), con))
        _assert_equal(reconstructed, expected)
    finally:
        shuffled.disconnect()
        con.disconnect()


def test_rank_population_can_be_filtered_before_or_after_ranking(emitter):
    facts = [{"portfolio": "A", "profit": 10}, {"portfolio": "B", "profit": 8}, {"portfolio": "C", "profit": 7}]
    table = pa.Table.from_pylist(facts)
    query = PivotQuery("t", ("portfolio",), (MeasureRef("profit", "sum", "profit"),),
                       derived=(DerivedMeasure("rank", "rank", "profit"),), window=Window(1, 1))
    before = replace(query, measure_filters=(MeasureFilter(1, "profit", "<", 10),))
    after = replace(query, result_filters=(Predicate("profit", "<", 10),))
    con = _con(table)
    try:
        for configured, rank in [(before, 1), (after, 2)]:
            expected = [(("B",), {"profit": 8, "rank": rank})]
            _assert_equal(oracle_rows(configured, facts), expected)
            _assert_equal(read(configured, con), expected)
            _assert_equal(_run(emitter, configured, table), expected)
    finally:
        con.disconnect()
