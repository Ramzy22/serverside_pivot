"""Record-level reads through the core (REQ-DET-001)."""

from __future__ import annotations

from decimal import Decimal

import ibis
import pyarrow as pa
import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st

from pivot_engine.core.exec import detail, distinct_values
from pivot_engine.core.ir import DetailQuery, DistinctQuery, IRValidationError, Predicate, SortKey, Window

DIM = st.sampled_from(["A", "a", "B", "", "x|y", None])
RECORDS = st.lists(st.fixed_dictionaries({"r": DIM, "c": DIM, "v": st.one_of(st.none(), st.integers(-5, 5))}),
                   max_size=14)


def _con(records):
    con = ibis.duckdb.connect()
    con.create_table("t", pa.table({
        "r": pa.array([x["r"] for x in records], pa.string()),
        "c": pa.array([x["c"] for x in records], pa.string()),
        "v": pa.array([x["v"] for x in records], pa.int64()),
    }))
    return con


def _key(rec):  # the documented total order: every column ascending, NULLS LAST
    return tuple((rec[c] is None, rec[c] if rec[c] is not None else 0) for c in ("r", "c", "v"))


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(RECORDS, st.lists(DIM, min_size=0, max_size=2), st.integers(1, 4))
def test_pages_partition_the_node_records(records, path, size):  # REQ-DET-001
    fields = ("r", "c")[: len(path)]
    con = _con(records)
    expected = sorted((r for r in records if all(r[f] == v for f, v in zip(fields, path, strict=True))), key=_key)
    pages, offset, total = [], 0, None
    while True:
        table, total = detail(DetailQuery("t", path_fields=fields, path=tuple(path), window=Window(offset, size)),
                              con.table)
        rows = table.to_pylist()
        pages += rows
        offset += size
        if offset >= total:
            break
    assert total == len(expected)
    assert pages == expected  # NULL member selects the NULL group, never everything


def test_sort_search_and_filters():
    records = [{"r": "A", "c": "x", "v": 3}, {"r": "A", "c": "Y", "v": None}, {"r": "A", "c": "y", "v": 1},
               {"r": "B", "c": "y", "v": 2}]
    con = _con(records)
    table, total = detail(DetailQuery("t", path_fields=("r",), path=("A",), sort=(SortKey("v", desc=True),)),
                          con.table)
    assert [r["v"] for r in table.to_pylist()] == [3, 1, None] and total == 3  # NULLS LAST when descending too
    table, total = detail(DetailQuery("t", search="Y"), con.table)
    assert total == 3 and {r["c"] for r in table.to_pylist()} == {"Y", "y"}
    table, total = detail(DetailQuery("t", filters=(Predicate("v", ">", 1),)), con.table)
    assert sorted(r["v"] for r in table.to_pylist()) == [2, 3]


@pytest.mark.parametrize("kw, message", [
    (dict(path_fields=("r",)), "path [] does not match the fields ['r']."),
    (dict(path_fields=("r", "r"), path=("A", "A")), "path fields must be unique."),
    (dict(path_fields=("zz",), path=("A",)), "path field references unknown column 'zz'."),
    (dict(search=3), "search must be text."),
    (dict(sort=(SortKey("zz"),)), "sort key references unknown column 'zz'."),
    (dict(sort=(SortKey("v"), SortKey("v", True))), "each sort field may appear once."),
    (dict(filters=(Predicate("zz", "=", 1),)), "filter references unknown column 'zz'."),
    (dict(window=Window(-1)), "window offset/limit must be non-negative."),
])
def test_invalid_detail_queries(kw, message):
    with pytest.raises(IRValidationError, match="^" + message.replace("[", r"\[").replace("]", r"\]")
                       .replace("(", r"\(").replace(")", r"\)").replace(".", r"\.") + "$"):
        detail(DetailQuery("t", **kw), _con([{"r": "A", "c": "x", "v": 1}]).table)


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(RECORDS, st.sampled_from(["r", "c"]), st.sampled_from([None, "a", "|", ""]), st.integers(1, 3))
def test_distinct_values_page_in_value_order(records, field, search, size):  # REQ-DET-002
    con = _con(records)
    pool = {r[field] for r in records if not search or (r[field] is not None and search.lower() in r[field].lower())}
    expected = sorted((v for v in pool if v is not None)) + ([None] if None in pool else [])
    got, offset = [], 0
    while True:
        page, total = distinct_values(DistinctQuery("t", field, search=search, window=Window(offset, size)), con.table)
        got += page
        offset += size
        if offset >= total:
            break
    assert total == len(expected) and got == expected


def test_distinct_values_respect_filters_and_validate():
    con = _con([{"r": "A", "c": "x", "v": 1}, {"r": "B", "c": "y", "v": 5}])
    assert distinct_values(DistinctQuery("t", "c", (Predicate("v", ">", 2),)), con.table) == (["y"], 1)
    with pytest.raises(IRValidationError, match="distinct column references unknown column 'zz'."):
        distinct_values(DistinctQuery("t", "zz"), con.table)


def test_dataset_fingerprint_detects_any_committed_change():
    from pivot_engine.core.exec import dataset_fingerprint

    con = _con([{"r": "A", "c": "x", "v": 1}, {"r": None, "c": "y", "v": 5}])
    before = dataset_fingerprint(con.table("t"))
    assert dataset_fingerprint(con.table("t")) == before
    con.raw_sql("UPDATE t SET v = 6 WHERE c = 'y'")
    assert dataset_fingerprint(con.table("t")) != before


@pytest.mark.parametrize("op, expected", [("in", [1]), ("not_in", [2, 3])])
def test_decimal_membership_is_exact(op, expected):
    """A member names exactly one decimal: no engine-default DECIMAL(18, 3) truncation (REQ-PIV-001 typed
    equality; found through the SSRM Set Filter, 2026-12-15)."""
    from decimal import Decimal

    from pivot_engine.core.exec import execute
    from pivot_engine.core.ir import MeasureRef, PivotQuery

    con = ibis.duckdb.connect()
    con.create_table("d", pa.table({
        "id": pa.array([1, 2, 3], pa.int64()),
        "amount": pa.array([Decimal("1.123456789012345678"), Decimal("1.123456789012345679"), None],
                           pa.decimal128(38, 18))}))
    member = Predicate("amount", op, (Decimal("1.123456789012345678"),))
    page, total = detail(DetailQuery("d", filters=(member,), sort=(SortKey("id"),)), con.table)
    assert [r["id"] for r in page.to_pylist()] == expected and total == len(expected)
    grouped = execute(PivotQuery("d", ("id",), (MeasureRef("n", "count", None),), filters=(member,)), con.table)
    assert sorted(r["path"][0] for r in grouped.records() if r["path"]) == expected
    values, _ = distinct_values(DistinctQuery("d", "id", filters=(member,)), con.table)
    assert values == expected


_FIT_DATA = None
# One table per column type: its values, including the type's extremes, zero and NULL (REQ-TOT-009).
_FIT_TYPES = {
    "d": (pa.decimal128(38, 18), [Decimal("1.123456789012345678"), Decimal("-1.123456789012345679"), Decimal("0"),
                                  Decimal("99999999999999999999.999999999999999999"),
                                  Decimal("-99999999999999999999.999999999999999999"),
                                  Decimal("0.000000000000000001"), None]),
    "d22": (pa.decimal128(2, 2), [Decimal("-0.25"), Decimal("0.00"), Decimal("0.25"), Decimal("0.99"),
                                  Decimal("-0.99"), None]),  # precision = scale: zero is no exponent case
    "i8": (pa.int8(), [-128, -1, 0, 1, 127, None]),
    "u64": (pa.uint64(), [0, 1, 2**63 - 1, 2**63 + 1, 2**64 - 1, None]),
    # binary floats: a value is its exact binary expansion, the infinities are values (REQ-NULL-005)
    "f64": (pa.float64(), [float(2**53), 0.1, 5e-324, -5e-324, 0.0, 1.7976931348623157e308, -2.5, float("inf"),
                           float("-inf"), None]),
    "f32": (pa.float32(), [16777216.0, 0.10000000149011612, 1.401298464324817e-45, 3.4028234663852886e38,
                           -3.4028234663852886e38, -2.5, 0.0, float("inf"), None]),
}


def _fit_data():
    global _FIT_DATA
    if _FIT_DATA is None:
        con = ibis.duckdb.connect()
        for name, (dtype, values) in _FIT_TYPES.items():
            con.create_table(name, pa.table({"id": pa.array(range(len(values)), pa.int64()),
                                             "amount": pa.array(values, dtype)}))
        _FIT_DATA = con, _FIT_TYPES["d"][1]
    return _FIT_DATA


_NUMBERS = st.one_of(
    st.integers(0, 30).flatmap(lambda places: st.decimals(allow_nan=False, allow_infinity=False, places=places)),
    st.decimals(allow_nan=False, allow_infinity=False),
    st.integers(-(10**40), 10**40),
    st.integers(-3, 3),
    st.sampled_from([-129, -128, 127, 128, 255, 2**63 - 1, 2**63, 2**63 + 1, 2**64 - 1, 2**64, -(2**63) - 1]),
    st.sampled_from(["1e30", "-1e30", "1e-40", "-1e-40", "1.1234567890123456779", "1.1234567890123456789",
                     "99999999999999999999.9999999999999999999", "-0.0000000000000000005", "1e999999999",
                     "-1e-999999999", "0E-50", "1.123456789012345678", "0.000000000000000001", "0", "0.00",
                     "-0", "0.25", "0.250", "0.255", "-0.99", "0.995", "127.5", "-128.5",
                     "-99999999999999999999.999999999999999999", "9007199254740993", "9007199254740992",
                     "9007199254740991", "1e-400", "-1e-400", "1e400", "-1e400", "5e-324", "0.1",
                     "0.10000000149011612", "0.1000000000000000055511151231257827021181583404541015625",
                     "16777217", "16777216", "1.401298464324817e-45", "1e-45", "3.4028234663852886e38",
                     "340282346638528859811704183484516925440", "3.4028235e38", "1.7976931348623157e308",
                     "1.8e308", "-2.5"]).map(Decimal))


@settings(max_examples=400, deadline=None, suppress_health_check=list(HealthCheck))
@example(table="f64", op="<", a=Decimal("0.1"), b=0)  # asks for 0.09999999999999999, which DuckDB read as 0.1
@given(table=st.sampled_from(sorted(_FIT_TYPES)),
       op=st.sampled_from(["=", "!=", "<", "<=", ">", ">=", "in", "not_in", "between"]), a=_NUMBERS, b=_NUMBERS)
def test_filter_values_beyond_the_column_type_compare_exactly(table, op, a, b):
    """REQ-TOT-009: a row-filter value is the exact number it names, whatever the column type (DECIMAL(38, 18),
    DECIMAL(2, 2), INT8, UINT64, FLOAT64, FLOAT32) can hold: the engine never sees a value the type cannot
    hold, and the records are those exact arithmetic selects (a float by its exact binary value)."""
    import operator

    con, _ = _fit_data()
    values = [None if v is None else Decimal(v) for v in _FIT_TYPES[table][1]]
    cmp = {"=": operator.eq, "!=": operator.ne, "<": operator.lt, "<=": operator.le, ">": operator.gt,
           ">=": operator.ge}
    if op in cmp:
        value, keep = a, (lambda x: cmp[op](x, Decimal(a)))
    elif op == "between":
        value, keep = (a, b), (lambda x: Decimal(a) <= x <= Decimal(b))
    else:
        value = (a, b)
        inside = (lambda x: x in {Decimal(a), Decimal(b)})
        keep = inside if op == "in" else (lambda x: not inside(x))
    expected = [i for i, x in enumerate(values) if (x is not None and keep(x)) or (x is None and op == "not_in")]
    page, total = detail(DetailQuery(table, filters=(Predicate("amount", op, value),), sort=(SortKey("id"),)),
                         con.table)
    assert [r["id"] for r in page.to_pylist()] == expected and total == len(expected)


@pytest.mark.parametrize("scoped", [False, True])
def test_a_float_value_selects_the_double_it_names(scoped):
    """REQ-TOT-009: DuckDB reads ``0.09999999999999999`` as a DECIMAL and casts it to the double 0.1."""
    from pivot_engine.core.authority.scope import compile_scope_predicate
    from pivot_engine.runtime.dataset_authorization import RowScopeGrant

    values = [0.09999999999999999, 0.1, -0.0016643773624362074, -0.9999999999999999, -1.0, 5e-324, 1e300]
    table = ibis.duckdb.connect().create_table(
        "t", pa.table({"id": range(len(values)), "amount": pa.array(values, pa.float64())}))
    for i, value in enumerate(values):
        for chosen in ([value], [value, 12.5]):
            if scoped:
                grant = RowScopeGrant(table="t", subject="u", field_values={"amount": tuple(chosen)},
                                      scope_fingerprint="u")
                hit = table.filter(compile_scope_predicate(table, grant)).id.execute().tolist()
            else:
                query = DetailQuery("t", filters=(Predicate("amount", "in", tuple(chosen)),))
                hit = detail(query, lambda _: table)[0].column("id").to_pylist()
            assert hit == [i], value


@pytest.mark.parametrize("text", [
    "-99999999999999999999.999999999999999999",  # rounds out of the type's range
    "-12345678901234567890.123456789012345678",  # rounds to another value the type holds
    "12345678901234567890.123456789012345678",
])
def test_every_digit_of_a_decimal_reaches_the_statement(text):
    """REQ-TOT-009: sqlglot 29 rounded negative literals to the caller's 28-digit decimal context."""
    from decimal import localcontext

    from pivot_engine.backends.ibis_backend import IbisBackend
    from pivot_engine.core.exec import execute
    from pivot_engine.core.ir import MeasureFilter, MeasureRef, PivotQuery
    from pivot_engine.core.physical.long_form import number

    value = Decimal(text)
    assert number(value) == text
    backend = IbisBackend(connection_uri="duckdb://:memory:")
    con = backend.con
    con.create_table("t", pa.table({"id": [1, 2], "amount": pa.array([value, Decimal(0)], pa.decimal128(38, 18))}))
    try:
        for prec in (28, 5):  # the caller's context must not matter
            with localcontext() as ctx:
                ctx.prec = prec
                for op, given_value in (("=", value), ("in", (value,)), ("between", (value, value))):
                    page, total = detail(DetailQuery("t", filters=(Predicate("amount", op, given_value),),
                                                     sort=(SortKey("id"),)), con.table)
                    assert (page["id"].to_pylist(), total) == ([1], 1), op
                pivot = PivotQuery("t", ("id",), (MeasureRef("s", "sum", "amount"),), subtotals="none",
                                   measure_filters=(MeasureFilter(1, "s", "=", value),))
                rows = execute(pivot, con.table).table.to_pylist()
                assert [r["s"] for r in rows if r["id"] is not None] == [value]
        table = con.table("t")
        matching = {"ibis_expr": table.filter(table.amount == ibis.literal(value, "decimal(38, 18)"))}
        assert sum(b.num_rows for b in backend.execute_record_batches(matching)) == 1
        assert backend.execute(matching).num_rows == 1
    finally:
        backend.close()


@pytest.mark.parametrize("query", [
    DetailQuery("d", path_fields=("amount",), path=(Decimal("1e30"),)),
    DetailQuery("d", path_fields=("amount",), path=(Decimal("1.1234567890123456789"),)),
    DetailQuery("d", path_fields=("amount",), path=("N",)),
    DetailQuery("i8", path_fields=("amount",), path=(128,)),
    DetailQuery("i8", path_fields=("amount",), path=("N",)),
    DetailQuery("i8", path_fields=("amount",), path=(Decimal("1.5"),)),
    DetailQuery("u64", path_fields=("amount",), path=(-1,)),
    DetailQuery("u64", path_fields=("amount",), path=(True,)),
    DetailQuery("f64", path_fields=("amount",), path=(2**53 + 1,)),
    DetailQuery("f64", path_fields=("amount",), path=(Decimal("1e-400"),)),
    DetailQuery("f64", path_fields=("amount",), path=(Decimal("1e400"),)),
    DetailQuery("f64", path_fields=("amount",), path=(Decimal("0.1"),)),  # 0.1's binary value is no decimal
    DetailQuery("f32", path_fields=("amount",), path=(0.1,)),
    DetailQuery("f32", path_fields=("amount",), path=(1e100,)),
])
def test_a_member_the_column_type_cannot_hold_is_invalid(query):
    """REQ-TOT-009: a path names a node; a value the column type cannot hold, by range or by type, names
    none."""
    con, _ = _fit_data()
    with pytest.raises(IRValidationError, match="is no value of 'amount'"):
        detail(query, con.table)


def test_window_positions_are_64_bit():
    con, _ = _fit_data()
    with pytest.raises(IRValidationError, match="at most"):
        detail(DetailQuery("d", window=Window(0, 2**63)), con.table)
    page, total = detail(DetailQuery("d", window=Window(2**62, 10)), con.table)
    assert page.num_rows == 0 and total == 7


@pytest.mark.parametrize(("table", "member", "expected"), [
    ("i8", -128, [0]), ("i8", 127.0, [4]), ("u64", 2**63 + 1, [3]), ("u64", 2**64 - 1, [4]),
    ("d22", Decimal("0"), [1]), ("d22", 0, [1])])
def test_members_the_column_type_holds_select_their_records(table, member, expected):
    con, _ = _fit_data()
    page, _total = detail(DetailQuery(table, path_fields=("amount",), path=(member,)), con.table)
    assert [r["id"] for r in page.to_pylist()] == expected


@pytest.mark.parametrize(("op", "value", "expected"), [
    ("between", (Decimal("0"), Decimal("0.1")), [1]), ("<=", Decimal("0.1"), [0, 1, 4]),
    ("=", Decimal("0.2500"), [2]), ("in", (Decimal("0.1"), Decimal("0.99")), [3]), (">", Decimal("0.9"), [3])])
def test_a_held_value_of_a_coarser_scale_is_passed_at_the_column_scale(op, value, expected):
    """REQ-TOT-009 (found by the property, 2026-12-18): 0.1 on DECIMAL(2, 2) is 0.10; scaling keeps the
    value's own exponent (1E+1), so without quantizing it ibis saw a DECIMAL(38, 1) and refused the compare."""
    con, _ = _fit_data()
    page, _ = detail(DetailQuery("d22", filters=(Predicate("amount", op, value),), sort=(SortKey("id"),)),
                     con.table)
    assert [r["id"] for r in page.to_pylist()] == expected
