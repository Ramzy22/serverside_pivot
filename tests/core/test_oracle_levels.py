"""Exercise the Oracle loader against a separate source, without an Oracle service."""

import json
import sys
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import ibis
import pyarrow as pa
import pytest
from pivot_engine.core.exec import execute, statement_runner
from pivot_engine.core.ir import (
    DerivedMeasure,
    MeasureFilter,
    MeasureRef,
    PivotQuery,
    Ragged,
    SortKey,
    Window,
)
from pivot_engine.core.physical.fetch import oracle_to_pyarrow
from pivot_engine.core.physical.oracle_levels import OracleLevelStore, OracleParents
from pivot_engine.core.physical.oracle_parameters import (
    ParentClob,
    bind_values,
    compile_statement,
)
from pivot_engine.core.physical.parameters import BoundStatement


@pytest.mark.parametrize("size", [1, 999, 1000, 1001, 2001, 8192])
@pytest.mark.parametrize("exclude", [False, True])
def test_parent_lists_use_one_equality_join(size, exclude):
    t = ibis.table({"r": "string"}, name="ledger")
    parents = OracleParents(2, exclude, frozenset((f"desk{i}",) for i in range(size)))
    with bind_values(True):
        sql, params = compile_statement(parents.restrict(t, ("r",), t.schema()))
    assert "desk0" not in sql
    assert list(params) == ["pivot_parents_1"]
    assert {tuple(row) for row in json.loads(params["pivot_parents_1"])} == parents.paths
    assert "JSON_TABLE" in sql and " OR " not in sql and "NVL" not in sql
    assert ("NOT EXISTS" in sql) == exclude


@pytest.mark.parametrize("exclude", [False, True])
def test_large_compound_parents_use_one_typed_clob(exclude):
    t = ibis.table({"r": "string", "n": "decimal(38, 4)", "z": "timestamp('UTC')"}, name="ledger")
    value = Decimal("9007199254740993.1234")
    stamp = datetime.fromisoformat("2026-01-01T00:00:00.123456+00:00")
    paths = frozenset((f"r{i}", value, stamp) for i in range(22_000)) | {(None, None, None)}
    with bind_values(True):
        sql, params = compile_statement(OracleParents(4, exclude, paths).restrict(t, tuple(t.columns), t.schema()))
    assert list(params) == ["pivot_parents_1"]
    payload = params["pivot_parents_1"]
    assert isinstance(payload, ParentClob)
    decoded = json.loads(payload, parse_float=Decimal)
    assert len(decoded) == len(paths)
    assert [None, None, None] in decoded and ["r123", value, stamp.isoformat()] in decoded
    assert "JSON_TABLE(:pivot_parents_1" in sql and "r123" not in sql
    assert "k1 NUMBER" in sql and "k2 TIMESTAMP WITH TIME ZONE" in sql
    assert ("NOT EXISTS" in sql) == exclude
    assert sql.count("IS NULL") == 6 and sql.count("NVL(") == 6 and " OR " not in sql


def test_parent_clob_is_materialized_on_the_executing_connection(monkeypatch):
    monkeypatch.setitem(sys.modules, "oracledb", SimpleNamespace(DB_TYPE_CLOB="CLOB"))
    t = ibis.table({"n": "int64"}, name="ledger")
    payload = ParentClob("[[1]]")
    params = {"paths": payload, "ordinary": "text"}

    class Connection:
        def createlob(self, kind, data):
            assert (kind, data) == ("CLOB", payload)
            return self

        def fetch_df_all(self, sql, *, parameters, arraysize, requested_schema):
            assert parameters == {"paths": self, "ordinary": "text"}
            return pa.table({"n": [1]})

    for _ in range(2):
        oracle_to_pyarrow(t, Connection(), statement=("sql", params))
        assert params["paths"] is payload


@pytest.mark.parametrize("change", ["reorder", "missing", "unexpected", "duplicate"])
def test_block_insert_matches_columns_by_name(change):
    source = ibis.duckdb.connect()
    source.create_table("t", pa.table({"r": ["A"], "v": [9]}))
    store = OracleLevelStore(64 << 20)
    q = PivotQuery("t", ("r",), (MeasureRef("net", "sum", "v"),))

    def run(stmt):
        data = stmt.to_pyarrow()
        if isinstance(stmt, BoundStatement):
            return data
        names = data.column_names
        if change == "reorder":
            return data.select(names[::-1])
        if change == "missing":
            return data.select(names[:-1])
        return data.rename_columns([*names[:-1], "other" if change == "unexpected" else names[0]])

    try:
        with statement_runner(run):
            if change == "reorder":
                assert execute(q, source.table, _level_store=store).records()[-1]["values"]["net"] == 9
            else:
                with pytest.raises(ValueError, match="destination schema"):
                    execute(q, source.table, _level_store=store)
                assert not store.blocks
    finally:
        store.invalidate()
        store.backend.disconnect()
        source.disconnect()


@pytest.mark.parametrize("ragged", [False, True])
@pytest.mark.parametrize("totals", ["visible", "all_data"])
def test_incremental_levels_match_direct_pages(ragged, totals):
    source = ibis.duckdb.connect()
    source.create_table("t", pa.table({"r": ["A", "A", "B", "B", None], "b": ["a", None, "c", "c", "d"],
                                       "k": ["X", "Y", "Z", "T", "T"], "v": [7, 8, 2, 3, 1]}))
    store = OracleLevelStore(64 << 20)
    hierarchy = Ragged(("r", "b", "k"), (None,)) if ragged else None
    q = PivotQuery("t", hierarchy.names() if hierarchy else ("r", "b", "k"),
                   (MeasureRef("net", "sum", "v"), MeasureRef("n", "count_distinct", "v")),
                   ragged=hierarchy, totals=totals, window=Window(0, 30),
                   measure_filters=(MeasureFilter(2, "net", ">", 0),),
                   derived=(DerivedMeasure("running", "cumulative", "net"),))
    calls = []

    def run(stmt):
        if not isinstance(stmt, BoundStatement):
            calls.append(stmt)
        return stmt.to_pyarrow()

    partial = frozenset({("A",), ("A", "a")})
    try:
        for request, count in [
            (replace(q, expanded=frozenset()), 1),
            (replace(q, expanded=partial), 3),
            (replace(q, expanded=partial, window=Window(1, 1)), 3),
            (q, 5),
            (replace(q, collapsed=frozenset({("B",)})), 5),
            (replace(q, sort=(SortKey("net", desc=True),)), 5),
        ]:
            expected = execute(request, source.table, strategy="union_all", grand_total=True)
            with statement_runner(run):
                actual = execute(request, source.table, _level_store=store, grand_total=True)
            assert actual.records() == expected.records()
            assert actual.total == expected.total
            assert actual.grand_total_record() == expected.grand_total_record()
            assert len(calls) == count
    finally:
        store.invalidate()
        store.backend.disconnect()
        source.disconnect()


def test_fetch_requests_exact_arrow_schema_and_keeps_binds():
    t = ibis.table({"r": "int64", "v": "decimal(38, 4)"}, name="ledger")
    expected = pa.Table.from_pylist([{"r": 2**53 + 1, "v": Decimal("12345678901234567890123.1234")},
                                     {"r": None, "v": None}], schema=t.schema().to_pyarrow())

    class Connection:
        def fetch_df_all(self, sql, *, parameters, arraysize, requested_schema):
            assert (sql, parameters, arraysize) == ("sql", {"p": "A"}, 10_000)
            assert requested_schema == expected.schema
            return expected

    result = oracle_to_pyarrow(t, Connection(), statement=("sql", {"p": "A"}))
    assert result.equals(expected)


def test_zoned_fetch_projects_utc_and_converts_decimal_columns():
    t = ibis.table({'z"one': "timestamp('UTC')", "v": "float64", "i": "int64"}, name="ledger")
    stamp = datetime.fromisoformat("2025-01-01T12:00:00.123456+00:00")

    class Connection:
        closed = False
        batches = iter([[(stamp, Decimal("0.5"), Decimal(2**53 + 1))], [(None, None, None)], []])

        def cursor(self):
            return self

        def execute(self, sql):
            assert 'SYS_EXTRACT_UTC(pivot_out."z""one") AS "z""one"' in sql
            assert self.arraysize == self.prefetchrows == 10_000

        def fetchmany(self, size):
            return next(self.batches)

        def close(self):
            self.closed = True

    conn = Connection()
    result = oracle_to_pyarrow(t, conn, statement=("sql", {}))
    assert conn.closed
    assert result.to_pylist() == [{'z"one': stamp, "v": 0.5, "i": 2**53 + 1}, {'z"one': None, "v": None, "i": None}]
