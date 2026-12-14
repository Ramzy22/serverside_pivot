import asyncio
from dataclasses import replace

import ibis
import pytest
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


@pytest.mark.parametrize(("source", "options", "expected_hint", "wrapped"), [
    ("SELECT * FROM physical_ledger WHERE cob_date = DATE '2026-12-01'",
     {"oracle_partition_keys": ("cob_date",)}, "INLINE", False),
    ("SELECT * FROM physical_ledger WHERE desk <> 'policy'",
     {"oracle_partition_keys": ("cob_date",)}, None, False),
    ("SELECT * FROM physical_ledger WHERE cob_date = DATE '2026-12-01'",
     {"oracle_partition_keys": ("cob_date",), "oracle_cte": "auto"}, None, False),
    ("SELECT /*+ INDEX(p LEDGER_COB_I) */ p.* FROM physical_ledger p",
     {"oracle_cte": "inline"}, "INLINE", True),
    ("SELECT * FROM physical_ledger UNION ALL SELECT * FROM backup_ledger",
     {"oracle_cte": "materialize"}, "MATERIALIZE", True),
])
def test_registered_oracle_base_cte_uses_dataset_policy(source, options, expected_hint, wrapped):
    from ibis.expr.operations import SQLQueryResult
    from pivot_engine import create_tanstack_adapter
    from pivot_engine.core.physical.oracle_parameters import (
        bind_values,
        compile_statement,
    )
    from pivot_engine.transport.core_bridge import run_core_read
    from sqlglot import exp, parse_one

    controller = create_tanstack_adapter(backend_uri=":memory:").controller
    schema = ibis.schema({"desk": "string", "book": "string", "amount": "int64", "cob_date": "date"})
    base = SQLQueryResult(source, schema, controller.con).to_expr()
    query = PivotQuery(dataset="ledger", rows=("desk", "book"), expanded=frozenset({("west",)}),
                       measures=(MeasureRef("unique_amounts", "count_distinct", "amount"),))

    def compile_dataset(dataset):
        def compile_read(resolve):
            with bind_values(True):
                return compile_statement(compile_query(replace(query, dataset=dataset), resolve))

        return asyncio.run(run_core_read(controller, dataset, compile_read))

    try:
        controller.register_ibis_table("ledger", base, **options)
        statement, binds = compile_dataset("ledger")
        assert "west" in binds.values() and "'west'" not in statement
        assert statement.count("physical_ledger") == 1
        cte = next(cte for cte in parse_one(statement, read="oracle").ctes if cte.alias.startswith("pivot_base_"))
        body = cte.this.copy()
        hint = body.args.pop("hint", None)
        assert (hint.expressions[0].name if hint else None) == expected_hint
        if wrapped:
            assert isinstance(body.args["from_"].this, exp.Subquery)
            body = body.args["from_"].this.this
        assert body.sql(dialect="oracle") == parse_one(source, read="oracle").sql(dialect="oracle")

        controller.register_ibis_table("other", base, oracle_cte="auto")
        other, _ = compile_dataset("other")
        assert "/*+ INLINE */" not in other and "/*+ MATERIALIZE */" not in other

        controller.register_ibis_table("ledger", base, oracle_cte="auto")
        replaced, _ = compile_dataset("ledger")
        assert "/*+ INLINE */" not in replaced and "/*+ MATERIALIZE */" not in replaced
    finally:
        controller.close()


def test_registered_dataset_dates_are_bound_and_separate_read_scopes(monkeypatch):
    from datetime import date

    from pivot_engine import create_tanstack_adapter
    from pivot_engine.core.authority.scope import scoped_execution
    from pivot_engine.core.physical.oracle_parameters import compile_statement
    from pivot_engine.runtime import PivotRequestContext, PivotRuntimeService, PivotViewState
    from pivot_engine.transport.core_bridge import run_core_read

    adapter = create_tanstack_adapter(backend_uri=":memory:")
    controller = adapter.controller
    schema = ibis.schema({"desk": "string", "amount": "int64", "cob_date": "date"})
    source = "SELECT * FROM physical_ledger WHERE cob_date = :cob_date"
    query = PivotQuery(dataset="ledger", rows=("desk",), measures=(MeasureRef("net", "sum", "amount"),))

    try:
        monkeypatch.setattr(controller.con, "name", "oracle")
        controller.register_sql_dataset("ledger", source, schema=schema,
                                        parameters={"cob_date": {"type": "date", "default": "2026-12-01"}},
                                        oracle_partition_keys=("cob_date",))
        service = PivotRuntimeService(lambda: adapter)
        initial = PivotRequestContext(table="ledger")

        def execute(values):
            context = service.bind_dataset_parameters(replace(initial, dataset_parameters=values))
            with scoped_execution(context.row_scope):
                result = asyncio.run(run_core_read(controller, "ledger", lambda resolve: compile_statement(compile_query(query, resolve))))
            return context.row_scope.scope_fingerprint, result

        first_scope, (first_sql, first_binds) = execute(None)
        second_scope, (second_sql, second_binds) = execute({"cob_date": "2026-12-02"})
        assert first_scope != second_scope
        assert first_sql == second_sql
        assert "2026-12-01" not in first_sql and "2026-12-02" not in second_sql
        assert date(2026, 12, 1) in first_binds.values()
        assert date(2026, 12, 2) in second_binds.values()
        assert execute({"cob_date": "2026-12-01"})[0] == first_scope
        with pytest.raises(ValueError, match="Invalid dataset parameters"):
            execute({"cob_date": "invalid"})
        with pytest.raises(ValueError, match="Invalid dataset parameters"):
            execute({"other": "2026-12-01"})

        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from types import SimpleNamespace
        from pivot_engine.runtime import PivotServiceResponse, RuntimeDatasetAuthorizer, register_runtime_http_transport

        async def compile_runtime_read(_state, context):
            assert context.row_scope.dataset_parameters["cob_date"] in {date(2026, 12, 1), date(2026, 12, 2)}
            with scoped_execution(context.row_scope):
                statement, binds = await run_core_read(
                    controller, "ledger", lambda resolve: compile_statement(compile_query(query, resolve)),
                )
            assert statement == first_sql
            return PivotServiceResponse(status="data", data=[{"day": next(iter(binds.values())).day}], total_rows=1)

        monkeypatch.setattr(service._router, "process_async", compile_runtime_read)
        assert asyncio.run(service.process_async(PivotViewState(), initial)).data == [{"day": 1}]
        assert asyncio.run(service.process_async(
            PivotViewState(), replace(initial, dataset_parameters={"cob_date": "2026-12-02"}),
        )).data == [{"day": 2}]
        invalid = asyncio.run(service.process_async(
            PivotViewState(), replace(initial, dataset_parameters={"cob_date": "not-a-date"}),
        ))
        assert (invalid.status, invalid.error_code) == ("error", "invalid_dataset_parameters")
        edit = asyncio.run(service.process_async(
            PivotViewState(cell_update={"rowId": "a", "colId": "net", "value": 1}),
            replace(initial, trigger_prop="pivot.cellUpdate"),
        ))
        assert (edit.status, edit.error_code) == ("error", "dataset_parameters_read_only")
        # A bound grant is never bound twice, so its fingerprint is stable across entry points.
        bound = service.bind_dataset_parameters(replace(initial, dataset_parameters={"cob_date": "2026-12-02"}))
        assert service.bind_dataset_parameters(bound) is bound
        app = FastAPI()
        register_runtime_http_transport(
            app, lambda: service,
            current_user_dependency=lambda: SimpleNamespace(id="operator", role="viewer", attributes={}),
            dataset_authorizer=RuntimeDatasetAuthorizer({
                "ledger": {"roles": {"viewer"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}},
            }),
        )
        with TestClient(app) as http:
            def post(values):
                return http.post("/v1/runtime", json={
                    "schemaVersion": 1, "kind": "data", "requestId": "oracle-cob", "table": "ledger",
                    "payload": {"intent": "analysis", "start": 0, "end": 1, "datasetParameters": values},
                })
            assert post({"cob_date": "2026-12-02"}).json()["payload"]["data"] == [{"day": 2}]
            assert post({"cob_date": "not-a-date"}).status_code == 422
    finally:
        controller.close()
