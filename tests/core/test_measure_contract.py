"""The same measure cases on local Ibis backends, emitted SQL and live Oracle."""

import os
from dataclasses import replace
from decimal import ROUND_HALF_UP, Decimal, localcontext
from uuid import uuid4

import pyarrow as pa
import pytest
from pivot_engine.backends.ibis_backend import IbisBackend
from pivot_engine.core.exec import execute
from pivot_engine.core.ir import (
    DERIVED_FUNCS,
    DerivedMeasure,
    Expr,
    MeasureFilter,
    MeasureRef,
    PivotQuery,
    Predicate,
    Unpivot,
    UnpivotMember,
    Window,
)
from pivot_engine.core.physical import BackendCapabilityError
from pivot_engine.core.registry import REGISTRY

from ..oracle.equivalence import equivalent
from ..oracle.ir_adapter import oracle_rows
from . import test_ts_emitter_conformance
from .test_cross_backend import BACKENDS, _connect, _disconnect

measure_emitter = test_ts_emitter_conformance.emitter

SCHEMA = pa.schema([
    ("region", pa.string()), ("desk", pa.string()), ("quarter", pa.string()),
    ("value", pa.int64()), ("weight", pa.int64()), ("sequence", pa.int64()),
])
TABLE = pa.Table.from_pylist([
    dict(zip(SCHEMA.names, row, strict=True)) for row in (
        ("A", "X", "Q1", 2, 1, 1), ("A", "X", "Q1", 8, 3, 1),
        ("A", "X", "Q2", 8, None, 2), ("A", None, "Q1", -3, 0, None),
        ("B", "X", "Q1", 15, 1, 1), ("C", "Y", "Q2", 6, 0, 2),
        ("D", "Y", "Q2", None, 2, 1), (None, "Z", "Q2", 1, 1, 1),
    )
], schema=SCHEMA)
RECORDS = TABLE.to_pylist()
AMOUNTS = {
    0: Decimal("9007199254740992.01"),
    1: Decimal("9007199254740992.02"),
    2: Decimal("0.01"),
    3: Decimal("0.02"),
    4: Decimal("-9007199254740992.01"),
    5: Decimal("-9007199254740992.02"),
}
ORACLE_RECORDS = [dict(row, amount=AMOUNTS.get(i)) for i, row in enumerate(RECORDS)]
FIXED_POINT_TABLE = pa.Table.from_pylist(
    ORACLE_RECORDS,
    schema=pa.schema([*list(SCHEMA), ("amount", pa.decimal128(24, 2))]),
)

AGGREGATIONS = {
    agg: MeasureRef("metric", agg, "value", weight="weight" if agg == "weighted_avg" else None,
                    q=0.25 if agg == "percentile" else None,
                    order_by="sequence" if agg in {"first", "last", "array_agg"} else None)
    for agg in REGISTRY.names()
}
DERIVED = {
    func: DerivedMeasure("derived", func, "net", of2="orders" if func == "ratio" else None,
                         frame=(-1, 1) if func in {"cumulative", "moving_avg"} else None)
    for func in sorted(DERIVED_FUNCS)
}
BASE = PivotQuery("t", ("region", "desk"), (MeasureRef("net", "sum", "value"), MeasureRef("orders", "count", None)))
FORMULA = MeasureRef("formula", "formula", None, expr=Expr("/", (Expr("ref", ("net",)), Expr("ref", ("orders",)))))
PIVOT = {"columns": ("quarter",), "column_members": (("Q2",), ("Q1",), ("missing",))}
AXIS = Unpivot("metric_name", "metric_value", "metric_order", (
    UnpivotMember("Net", "value", 0, "sum"),
    UnpivotMember("Average", "value", 1, "avg"),
    UnpivotMember("Formula", None, 2, "formula", expr=FORMULA.expr),
), False)
ZERO_DIV_MEASURES = (
    MeasureRef("orders", "count", None),
    MeasureRef("priced", "count", "value"),
)
ZERO_DIV_FORMULA = MeasureRef(
    "formula", "formula", None, expr=Expr("/", (Expr("ref", ("orders",)), Expr("ref", ("priced",)))),
)
CASES = {
    **{agg: replace(BASE, measures=(measure,), **PIVOT) for agg, measure in AGGREGATIONS.items()},
    **{func: replace(BASE, derived=(measure,), window=Window(2, 6)) for func, measure in DERIVED.items()},
    "unordered-array-agg": replace(BASE, measures=(MeasureRef("series", "array_agg", "value"),), **PIVOT),
    "count-star": replace(BASE, measures=(BASE.measures[1],), **PIVOT),
    "empty": replace(BASE, filters=(Predicate("region", "=", "missing"),), **PIVOT),
    "formula": replace(BASE, measures=(*BASE.measures, FORMULA), **PIVOT),
    "formula-zero-denominator": replace(BASE, measures=(*ZERO_DIV_MEASURES, ZERO_DIV_FORMULA), **PIVOT),
    "ratio-zero-denominator": replace(
        BASE,
        measures=ZERO_DIV_MEASURES,
        derived=(
            DerivedMeasure("ratio_null", "ratio", "orders", of2="priced"),
            DerivedMeasure("ratio_fallback", "ratio", "orders", of2="priced", null_value=-1.0),
        ),
    ),
    "derived-with-pivot": replace(
        BASE,
        derived=(
            replace(DERIVED["rank"], alias="net_rank"),
            replace(DERIVED["percent_of_total"], alias="net_share"),
        ),
        window=Window(1, 5),
        **PIVOT,
    ),
    "string-aggregates": replace(
        BASE,
        rows=("region",),
        measures=(
            MeasureRef("lo", "min", "desk"),
            MeasureRef("hi", "max", "desk"),
            MeasureRef("uniq", "count_distinct", "desk"),
        ),
        **PIVOT,
    ),
    "string-ordered-aggregates": replace(
        BASE,
        rows=("region",),
        measures=(
            MeasureRef("first_desk", "first", "desk", order_by="sequence"),
            MeasureRef("last_desk", "last", "desk", order_by="sequence"),
            MeasureRef("desk_series", "array_agg", "desk", order_by="sequence"),
        ),
        **PIVOT,
    ),
    "member-axis": replace(BASE, rows=("region", AXIS.label), unpivot=AXIS,
                           measures=(*BASE.measures, MeasureRef("member", "member", AXIS.value))),
    "visible-totals": replace(BASE, measure_filters=(MeasureFilter(2, "net", ">", 5),), **PIVOT),
    "all-data-totals": replace(BASE, measure_filters=(MeasureFilter(2, "net", ">", 5),), totals="all_data", **PIVOT),
    "cell-measure-filter": replace(BASE, measure_filters=(MeasureFilter(2, "net", ">", 5, cells=True),), **PIVOT),
    "rank-before-result-filter": replace(BASE, derived=(DERIVED["rank"],), result_filters=(Predicate("net", "<", 15),),
                                         window=Window(1, 5)),
}


def _quantize_half_up(value: Decimal, scale: int) -> Decimal:
    with localcontext() as ctx:
        ctx.prec = max(50, len(value.as_tuple().digits) + scale + 2)
        return value.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)


def assert_rows(actual, expected, *, decimal_avg_scale=None):
    assert [path for path, _ in actual] == [path for path, _ in expected]
    for (path, got), (_, want) in zip(actual, expected, strict=True):
        assert got.keys() == want.keys(), path
        bad = {}
        for key, value in want.items():
            if decimal_avg_scale is not None and (key == "mean" or key.endswith("__mean")) and value is not None:
                rounded = _quantize_half_up(value, decimal_avg_scale)
                if not isinstance(got[key], Decimal) or got[key] != rounded:
                    bad[key] = (got[key], rounded)
            elif not equivalent(got[key], value):
                bad[key] = (got[key], value)
        assert not bad, f"{path}: (actual, reference) {bad}"


def assert_frame(con, query, records=RECORDS, *, strategy=None, decimal_avg_scale=None):
    whole = oracle_rows(replace(query, window=Window()), records)
    frame = execute(query, con.table, strategy=strategy, grand_total=True)
    actual = [(row["path"], row["values"]) for row in frame.records()]
    offset, limit = query.window.offset, query.window.limit
    assert_rows(
        actual,
        whole[offset:None if limit is None else offset + limit],
        decimal_avg_scale=decimal_avg_scale,
    )
    assert frame.total == len(whole)
    assert_rows([((), frame.grand_total_record()["values"])], [whole[0]], decimal_avg_scale=decimal_avg_scale)


# A capability refusal is accepted only for a known operation of this specific case.
GAPS = {
    "polars": {
        **dict.fromkeys(("first", "last", "array_agg", "unordered-array-agg", "string-ordered-aggregates"),
                        "ordered aggregate with a filter"),
        **dict.fromkeys((*DERIVED, "ratio-zero-denominator", "derived-with-pivot", "rank-before-result-filter"),
                        "WindowFunction"),
    },
    "sqlite": {
        "median": "Median", "percentile": "Quantile",
        "stddev": "sample variance/stddev", "variance": "sample variance/stddev",
        **dict.fromkeys(("first", "last"), "ordering of order-sensitive aggregations"),
        "array_agg": "ArrayCollect", "unordered-array-agg": "ArrayCollect",
        "string-ordered-aggregates": "ArrayCollect",
        "formula": "IsNan", "formula-zero-denominator": "IsNan", "member-axis": "IsNan",
    },
    "oracle": {
        "first": "First", "last": "Last", "array_agg": "ArrayCollect",
        "unordered-array-agg": "ArrayCollect", "string-ordered-aggregates": "ArrayCollect",
    },
}


def check_backend(con, case, query, record_property):
    try:
        assert_frame(con, query)
    except BackendCapabilityError as exc:
        operation = GAPS.get(con.name, {}).get(case)
        assert exc.backend == con.name and operation, str(exc)
        assert any(operation in reason for reason in exc.operations), str(exc)
        record_property("capability_refusal", str(exc))


@pytest.fixture(scope="module", params=BACKENDS)
def local_measure_connection(request):
    con = _connect(request.param, TABLE)
    try:
        yield con
    finally:
        _disconnect(con)


@pytest.mark.parametrize("case", CASES)
def test_local_measure_contract(local_measure_connection, case, record_property):
    check_backend(local_measure_connection, case, CASES[case], record_property)


@pytest.mark.parametrize("case", CASES)
def test_emitted_measure_contract(measure_emitter, case):
    query = CASES[case]
    rows = [(path, {key: value for key, value in values.items() if key not in query.rows})
            for path, values in test_ts_emitter_conformance._run(measure_emitter, query, TABLE)]
    assert_rows(rows, oracle_rows(query, RECORDS))


def _fixed_point_queries(dataset="t"):
    measures = (MeasureRef("net", "sum", "amount"), MeasureRef("mean", "avg", "amount"))
    unfiltered = replace(BASE, dataset=dataset, measures=measures, **PIVOT)
    filtered = replace(unfiltered, measure_filters=(MeasureFilter(2, "mean", "<", Decimal("9007199254740992.02")),))
    return unfiltered, filtered


@pytest.mark.parametrize("strategy", [None, "union_all"])
def test_local_fixed_point_measures_keep_low_digits(strategy):
    con = _connect("duckdb", FIXED_POINT_TABLE)
    try:
        for query in _fixed_point_queries():
            assert_frame(con, query, ORACLE_RECORDS, strategy=strategy, decimal_avg_scale=14)
    finally:
        _disconnect(con)


def test_emitted_fixed_point_measures_keep_low_digits(measure_emitter):
    for query in _fixed_point_queries():
        rows = [(path, {key: value for key, value in values.items() if key not in query.rows})
                for path, values in test_ts_emitter_conformance._run(measure_emitter, query, FIXED_POINT_TABLE)]
        assert_rows(rows, oracle_rows(query, ORACLE_RECORDS), decimal_avg_scale=14)


@pytest.fixture(scope="module")
def oracle_measure_connection():
    uri = os.environ.get("PIVOT_TEST_ORACLE_URI")
    if not uri:
        pytest.skip("Start the live database with the command in tests/oracle_db/README.md")
    name = f"Measures_{uuid4().hex[:20]}"
    with IbisBackend(connection_uri=uri) as backend:
        con = backend.con
        assert con.name == "oracle"
        with con.begin() as cursor:
            cursor.execute(f'''CREATE TABLE "{name}" (
                "region" VARCHAR2(16), "desk" VARCHAR2(16), "quarter" VARCHAR2(16),
                "value" NUMBER(18), "weight" NUMBER(18), "sequence" NUMBER(18), "amount" NUMBER(24,2)
            )''')
        try:
            with con.begin() as cursor:
                cursor.executemany(
                    f'INSERT INTO "{name}" VALUES (:region, :desk, :quarter, :value, :weight, :sequence, :amount)',
                    ORACLE_RECORDS,
                )
            yield con, name
        finally:
            with con.begin() as cursor:
                cursor.execute(f'DROP TABLE "{name}" PURGE')


@pytest.mark.parametrize("case", CASES)
def test_oracle_measure_contract(oracle_measure_connection, case, record_property):
    con, name = oracle_measure_connection
    check_backend(con, case, replace(CASES[case], dataset=name), record_property)


def test_oracle_fixed_point_measures_keep_low_digits(oracle_measure_connection):
    con, name = oracle_measure_connection
    for query in _fixed_point_queries(dataset=name):
        assert_frame(con, query, ORACLE_RECORDS, decimal_avg_scale=14)
