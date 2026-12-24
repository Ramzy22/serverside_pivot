"""Integer sums past 64 bits and decimal averages stay exact, on every path (REQ-AGG-001, REQ-AGG-004)."""

from __future__ import annotations

import random
from dataclasses import replace
from decimal import ROUND_HALF_UP, Decimal, localcontext

import ibis
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core.exec import execute
from pivot_engine.core.ir import DerivedMeasure, MeasureFilter, MeasureRef, PivotQuery, SortKey, Window
from pivot_engine.core.physical.lowering import _avg, widened_decimal_scale

BIG = 9_000_000_000_000_000_000
ROWS = [("N", "a", "q1", BIG), ("N", "a", "q1", BIG), ("N", "b", "q2", BIG), ("S", "a", "q1", 5), ("S", "b", "q2", -BIG)]
SUMS = {(): 2 * BIG + 5, ("N",): 3 * BIG, ("N", "a"): 2 * BIG, ("N", "b"): BIG, ("S",): 5 - BIG, ("S", "a"): 5,
        ("S", "b"): -BIG}
QUERY = PivotQuery("big", ("region", "account"), (MeasureRef("total", "sum", "n"),))
PIVOT = {"columns": ("quarter",), "column_members": (("q1",), ("q2",)), "window": Window(0, 9)}


@pytest.fixture(scope="module")
def big():
    con = ibis.duckdb.connect()
    con.create_table("big", pa.table({
        "region": [r[0] for r in ROWS], "account": [r[1] for r in ROWS], "quarter": [r[2] for r in ROWS],
        "n": pa.array([r[3] for r in ROWS], pa.int64()), "u": pa.array([2**64 - 1] * len(ROWS), pa.uint64())}))
    return con


def totals(frame, name="total"):
    return {tuple(row["path"]): row["values"][name] for row in frame.records()}


@pytest.mark.parametrize("strategy", ["union_all", "leaf_partials", None])  # None: the level tables
def test_sums_past_64_bits(big, strategy):
    def run(query):
        return execute(query, big.table, grand_total=True, strategy=strategy)

    children = {path: value for path, value in SUMS.items() if path}
    for query in (QUERY, replace(QUERY, window=Window(0, 9)), replace(QUERY, sort=(SortKey("total", desc=True),))):
        frame = run(query)
        assert {path: value for path, value in totals(frame).items() if path} == children
        assert frame.grand_total_record()["values"]["total"] == SUMS[()]
    ranked = run(replace(QUERY, sort=(SortKey("total", desc=True),))).records()
    assert [tuple(r["path"]) for r in ranked if r["path"]] == [("N",), ("N", "a"), ("N", "b"), ("S",), ("S", "a"),
                                                              ("S", "b")]
    kept = totals(run(replace(QUERY, measure_filters=(MeasureFilter(1, "total", ">", 10**19),))))
    assert kept[("N",)] == 3 * BIG and ("S",) not in kept
    running = run(replace(QUERY, derived=(DerivedMeasure("running", "cumulative", "total"),)))
    assert totals(running, "running")[("S",)] == SUMS[()]
    unsigned = run(replace(QUERY, measures=(MeasureRef("total", "sum", "u"),)))
    assert unsigned.grand_total_record()["values"]["total"] == 5 * (2**64 - 1)


@pytest.mark.parametrize("strategy", ["union_all", "leaf_partials", None])
def test_pivoted_sums_past_64_bits(big, strategy):
    frame = execute(replace(QUERY, **PIVOT), big.table, grand_total=True, strategy=strategy)
    values = {tuple(r["path"]): r["values"] for r in frame.records()}[("N",)]
    assert 2 * BIG in values.values() and 3 * BIG in values.values()


def test_the_hosts_receive_every_digit(big):
    from pivot_engine.transport.ssrm import read_rows

    column = {"id": "n", "field": "n", "displayName": "n", "aggFunc": "sum"}
    group = {"id": "region", "field": "region", "displayName": "region"}
    answer = read_rows({"startRow": 0, "endRow": 9, "rowGroupCols": [group], "valueCols": [column], "groupKeys": []},
                       big.table, dataset="big")
    assert answer["grandTotalData"]["n"] == str(SUMS[()])
    assert {r["__ssrmLabels"]["region"]: r["n"] for r in answer["rowData"]} == {"N": str(3 * BIG), "S": str(5 - BIG)}

    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("big", big.table("big").to_pyarrow())
    spec = {"table": "big", "rows": ["region"], "measures": [{"field": "n", "agg": "sum", "alias": "total"}],
            "filters": []}
    arrow = adapter.controller.run_pivot(spec, return_format="arrow")
    assert sorted(int(v) for v in arrow.column("total").to_pylist())[-1] in (3 * BIG, SUMS[()])


@pytest.mark.parametrize("precision,scale", [(12, 2), (9, 0), (38, 0), (38, 38), (38, 10), (18, 18), (1, 1), (37, 36)])
def test_decimal_averages_equal_exact_arithmetic(precision, scale):
    def exact(units):
        return Decimal((int(units < 0), tuple(map(int, str(abs(units)))), -scale))

    rng, groups = random.Random(precision * 100 + scale), {}
    for g in range(40):
        size = rng.choice([1, 2, 3, 6, 7, 9])
        most = (10**precision - 1) // (size if precision == 38 else 1)
        groups[g] = [None if rng.random() < .1 else exact(rng.choice([most, -most, 1, -1, rng.randint(-most, most)]))
                     for _ in range(size)]
    con = ibis.duckdb.connect()
    t = con.create_table("t", pa.table({
        "g": [g for g, values in groups.items() for _ in values],
        "v": pa.array([v for values in groups.values() for v in values], pa.decimal128(precision, scale))}))
    found = con.con.execute(str(ibis.to_sql(t.group_by("g").aggregate(m=_avg(t.v, t, None)), dialect="duckdb")))
    places = Decimal(1).scaleb(-widened_decimal_scale(precision, scale))
    with localcontext() as context:
        context.prec = 120
        for g, mean in found.fetchall():
            values = [v for v in groups[g] if v is not None]
            expected = (sum(values) / len(values)).quantize(places, rounding=ROUND_HALF_UP) if values else None
            assert mean == expected


def test_a_decimal_average_stays_a_short_formula():
    """A level holds one per measure and pivot column: at 88 KB each, compiling took seconds."""
    con = ibis.duckdb.connect()
    t = con.create_table("t", schema=ibis.schema({"v": "decimal(12, 2)"}))
    assert len(str(ibis.to_sql(t.aggregate(m=_avg(t.v, t, None)), dialect="duckdb"))) < 6_000
