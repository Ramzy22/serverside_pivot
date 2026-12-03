from dataclasses import replace

import ibis
from ibis.backends.sql.compilers.oracle import OracleCompiler
from pivot_engine.core.exec import compile_query
from pivot_engine.core.ir import MeasureRef, PivotQuery, Ragged, Window
from pivot_engine.core.physical import long_form, lowering, union_all


def sql(expr):
    return OracleCompiler().to_sqlglot(expr).sql(dialect="oracle")


def test_fixed_point_average_compiles_with_fractional_headroom(monkeypatch):
    monkeypatch.setattr(lowering, "backend_name", lambda _: "oracle")
    relation = ibis.table({"amount": "decimal(24, 2)", "full": "decimal(38, 2)"}, name="ledger")
    average = lowering.lower(MeasureRef("mean", "avg", "amount"), relation)
    assert average.type() == ibis.dtype("decimal(38, 14)")
    assert 'CAST(AVG("t0"."amount") AS NUMBER(38, 14))' in sql(relation.aggregate(mean=average))
    full_avg = lowering.lower(MeasureRef("mean", "avg", "full"), relation)
    assert full_avg.type() == ibis.dtype("decimal(38, 2)")
    assert lowering.widened_decimal_scale(40, 2) == 2


def test_ragged_presence_compiles_as_predicates():
    relation = ibis.table({"desk": "string", "book": "string"}, name="ledger")
    statement = sql(union_all.with_ragged(relation, Ragged(("desk", "book"))))
    assert "FALSE" not in statement
    assert "<> ''" not in statement


def test_portable_long_form_cell_flags_compile_as_numbers():
    relation = ibis.table({"desk": "string", "book": "string", "amount": "int64"}, name="ledger")
    query = PivotQuery(dataset="ledger", rows=("desk",), columns=("book",),
                       column_members=(("cash",),), measures=(MeasureRef("net", "sum", "amount"),))
    block = long_form.block(query, relation, 1, native=False)
    statement = sql(long_form.view(query, relation, {0: block.expr, 1: block.expr}, parameterized=False))
    assert '0 AS "__is_cell"' in statement
    assert '1 AS "__is_cell"' in statement
    assert "TRUE" not in statement
    assert "FALSE" not in statement


def test_oracle_pivot_without_grand_total_compiles_without_boolean_constants():
    relation = ibis.table({"desk": "string", "book": "string", "amount": "int64"}, name="ledger")
    query = PivotQuery(dataset="ledger", rows=("desk",), columns=("book",),
                       column_members=(("cash",),), measures=(MeasureRef("net", "sum", "amount"),))
    block = long_form.block(query, relation, 1, native=False, include_total=False)
    statement = sql(long_form.view(query, relation, {0: block.expr, 1: block.expr},
                                   parameterized=False, synthetic_total=True))
    assert "FALSE" not in statement


def test_oracle_engine_binds_reuse_sql_without_binding_base_literals():
    from pivot_engine.core.physical.oracle_parameters import (
        bind_values,
        compile_statement,
    )

    table = ibis.table({"desk": "string", "book": "string", "amount": "int64"}, name="ledger")
    base = table.filter(table.desk != "policy")
    query = PivotQuery(dataset="ledger", rows=("desk", "book"), window=Window(1, 20),
                       expanded=frozenset({("first",)}), measures=(MeasureRef("net", "sum", "amount"),))
    with bind_values(True):
        first = compile_statement(compile_query(query, lambda _: base))
        second = compile_statement(compile_query(replace(
            query, expanded=frozenset({("second",)}), window=Window(21, 20)
        ), lambda _: base))
    assert first[0] == second[0]
    assert "'policy'" in first[0]
    assert "'first'" not in first[0]
    assert set(first[1].values()) == {"first", 1, 21}
    assert set(second[1].values()) == {"second", 21, 41}


def test_oracle_membership_pads_for_cursor_reuse_and_splits_at_1000():
    from pivot_engine.core.physical.oracle_parameters import (
        bind_values,
        compile_statement,
        membership,
    )
    from sqlglot import exp, parse_one

    ledger = ibis.table({"desk": "int64"}, name="ledger")
    with bind_values(True):
        three = compile_statement(ledger.filter(membership(ledger.desk, [1, 2, 3])))
        four = compile_statement(ledger.filter(membership(ledger.desk, [4, 5, 6, 7])))
        large, params = compile_statement(ledger.filter(membership(ledger.desk, list(range(1001)))))
    assert three[0] == four[0]
    assert list(three[1].values()).count(3) == 2
    assert sorted(len(term.expressions) for term in parse_one(large, read="oracle").find_all(exp.In)) == [1, 1000]
    assert len(params) == 1001


def test_restricted_leaf_partials_filter_before_fine_grain_aggregation():
    relation = ibis.table({"site": "string", "desk": "string", "book": "string",
                           "position": "int64", "amount": "int64"}, name="ledger")
    query = PivotQuery(dataset="ledger", rows=("site", "desk", "book", "position"),
                       expanded=frozenset({("a",), ("a", "b"), ("a", "b", "c")}),
                       measures=(MeasureRef("net", "sum", "amount"),))
    statement = sql(compile_query(query, lambda _: relation, strategy="restricted_leaf_partials"))
    import sqlglot
    from sqlglot import exp

    tree = sqlglot.parse_one(statement, read="oracle")
    partials = [select for select in tree.find_all(exp.Select) if "__s0" in select.named_selects]
    assert sorted(len(select.args["group"].expressions) for select in partials) == [3, 4]
    fine = next(select for select in partials if len(select.args["group"].expressions) == 4)
    assert {"a", "b", "c"} <= {item.this for item in fine.find_all(exp.Literal) if item.is_string}


def test_restricted_leaf_partials_preserve_totals_and_null_paths():
    from pivot_engine.core.exec import execute
    from pivot_engine.core.ir import SortKey

    con = ibis.duckdb.connect()
    try:
        relation = con.create_table("ledger", ibis.memtable({
            "site": ["a", "a", "a", None, "z"],
            "desk": ["b", "c", "b", "x", "p"],
            "book": ["main", "reserve", None, "direct", "other"],
            "amount": [10, 20, None, -30, 40],
        }))
        query = PivotQuery(
            dataset="ledger", rows=("site", "desk", "book"),
            expanded=frozenset({("a",), ("a", "b"), (None,), (None, "x")}),
            measures=(MeasureRef("net", "sum", "amount"), MeasureRef("avg", "avg", "amount"),
                      MeasureRef("n", "count", "amount"), MeasureRef("lo", "min", "amount"),
                      MeasureRef("hi", "max", "amount")),
            sort=(SortKey("net", desc=True, absolute=True),), window=Window(1, 10),
        )
        split = execute(query, lambda _: relation, strategy="restricted_leaf_partials", grand_total=True)
        ref = execute(query, lambda _: relation, strategy="union_all", grand_total=True)
        assert list(split.records()) == list(ref.records())
        assert split.grand_total_record() == ref.grand_total_record()
    finally:
        con.disconnect()


def test_oracle_reuses_opaque_base_sql_across_distinct_aggregates():
    from ibis.expr.operations import SQLQueryResult
    from pivot_engine.core.physical.oracle_parameters import compile_statement

    con = ibis.duckdb.connect()
    try:
        base = SQLQueryResult("SELECT * FROM physical_ledger WHERE desk <> 'policy'",
                              ibis.schema({"desk": "string", "book": "string", "amount": "int64"}), con).to_expr()
        query = PivotQuery(dataset="ledger", rows=("desk", "book"), expanded=frozenset({("west",)}),
                           measures=(MeasureRef("unique_amounts", "count_distinct", "amount"),))
        statement, _ = compile_statement(compile_query(query, lambda _: base))
        assert statement.startswith("WITH ")
        assert statement.count("physical_ledger") == 1
        assert statement.count("'policy'") == 1
    finally:
        con.disconnect()
