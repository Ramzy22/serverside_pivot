"""Live Oracle Free parity against the independent record-by-record reference."""

import asyncio
import os
from dataclasses import replace
from decimal import Decimal
from threading import Event
from uuid import uuid4

import pytest

from pivot_engine.backends.ibis_backend import IbisBackend
from pivot_engine.core.exec import execute
from pivot_engine.core.ir import MeasureFilter, MeasureRef, PivotQuery, Predicate, Ragged, SortKey, Window

from ..oracle.ir_adapter import oracle_rows


TABLE = "SalesLedger"
BASE = PivotQuery(
    dataset=TABLE,
    rows=("Region", "Channel"),
    measures=(
        MeasureRef("net", "sum", "Amount"),
        MeasureRef("mean", "avg", "Amount"),
        MeasureRef("orders", "count", None),
        MeasureRef("priced", "count", "Amount"),
        MeasureRef("buyers", "count_distinct", "Buyer"),
    ),
)
RAGGED = Ragged(("Channel", "Region"))
QUERIES = {
    "hierarchy-and-decimal-aggregates": BASE,
    "quarter-pivot": replace(BASE, measures=BASE.measures[:1], columns=("Quarter",),
                             column_members=(("Q1",), ("Q2",), ("Q3",), ("Q4",))),
    "quarter-pivot-sort": replace(BASE, measures=BASE.measures[:1], columns=("Quarter",),
                                  column_members=(("Q1",), ("Q2",)),
                                  sort=(SortKey("net", desc=True, absolute=True, member=("Q1",)),)),
    "ragged-string-levels": replace(BASE, rows=RAGGED.names(), ragged=RAGGED),
    "filtered-and-sorted": replace(BASE, filters=(Predicate("Channel", "=", "retail", False),
                                                 Predicate("Amount", ">", 0)),
                                   sort=(SortKey("net", desc=True),)),
    "measure-filter-null-group": replace(BASE, rows=("Channel",),
                                         measure_filters=(MeasureFilter(1, "orders", ">=", 10),)),
    "empty-varchar-is-null": replace(BASE, filters=(Predicate("Channel", "is_null"),)),
    "blank-or-null-channel": replace(BASE, filters=(Predicate("Channel", "is_empty"),)),
    "nonblank-channel": replace(BASE, filters=(Predicate("Channel", "is_not_empty"),)),
    "middle-page": replace(BASE, sort=(SortKey("net", desc=True),), window=Window(2, 4)),
    "past-last-page": replace(BASE, window=Window(999, 3)),
    "no-sales-match": replace(BASE, filters=(Predicate("Region", "=", "Atlantis"),)),
    "min-and-max": replace(BASE, measures=(MeasureRef("low", "min", "Amount"),
                                          MeasureRef("high", "max", "Amount"))),
    "leaf-partials": replace(BASE, measures=(BASE.measures[0], BASE.measures[2])),
    "all-record-totals": replace(BASE, totals="all_data",
                                 measure_filters=(MeasureFilter(2, "orders", ">=", 12),)),
    "collapsed-hierarchy": replace(BASE, expanded=frozenset({("EMEA",)})),
    "null-membership-filter": replace(BASE, filters=(Predicate("Channel", "in", (None, "Direct")),)),
    "zero-size-page": replace(BASE, window=Window(0, 0)),
    "subtotal-after-children": replace(BASE, subtotals="after"),
}


def sales():
    """Posted sales, refunds and pending prices across four regions and quarters."""
    records = []
    for i in range(192):
        cents = (1879 + 613 * i) % 75000
        if i % 11 == 0:
            cents = -cents
        records.append({
            "Region": ("EMEA", "APAC", "Americas", "Nordics")[i % 4],
            "Channel": "   " if i % 48 == 7 else ("Retail", "Direct", "", "retail", "Partner", None)[(i // 4) % 6],
            "Quarter": f"Q{1 + i // 48}",
            "Buyer": None if i % 13 == 0 else f"C{i % 23:03d}",
            "Amount": None if i % 17 == 0 else Decimal(cents).scaleb(-2),
        })
    return records


@pytest.fixture(scope="module")
def ledger():
    uri = os.environ.get("PIVOT_TEST_ORACLE_URI")
    if not uri:
        pytest.skip("Start the live database with the command in tests/oracle_db/README.md")
    assert uri.startswith("oracle://"), "The live suite requires an Oracle URI"
    # Each xdist worker owns its table, including during overlapping runs.
    name = f"Sales_{uuid4().hex[:20]}"
    with IbisBackend(connection_uri=uri) as backend:
        con = backend.con
        assert con.name == "oracle"
        records = sales()
        with con.begin() as cur:
            cur.execute(f'''CREATE TABLE "{name}" (
                "Region" VARCHAR2(16) NOT NULL, "Channel" VARCHAR2(16),
                "Quarter" VARCHAR2(2) NOT NULL, "Buyer" VARCHAR2(16), "Amount" NUMBER(12,2)
            )''')
        try:
            with con.begin() as cur:
                cur.executemany(
                    f'INSERT INTO "{name}" ("Region","Channel","Quarter","Buyer","Amount") '
                    'VALUES (:Region,:Channel,:Quarter,:Buyer,:Amount)', records,
                )
                cur.execute(f'SELECT COUNT(*), COUNT("Channel") FROM "{name}"')
                assert cur.fetchone() == (192, 128)
            # Oracle stores zero-length VARCHAR2 values as NULL. Derive the expected
            # input from the seed, independently of any rows returned by the database.
            expected = [dict(row, Channel=row["Channel"] or None) for row in records]
            yield backend, name, expected
        finally:
            with con.begin() as cur:
                cur.execute(f'DROP TABLE "{name}" PURGE')


@pytest.mark.parametrize("query", QUERIES.values(), ids=QUERIES.keys())
def test_oracle_database_matches_reference(ledger, query):
    backend, name, records = ledger
    query = replace(query, dataset=name)
    frame = execute(query, backend.con.table, grand_total=True)
    whole = oracle_rows(replace(query, window=Window()), records)
    offset, limit = query.window.offset, query.window.limit
    expected = whole[offset:None if limit is None else offset + limit]

    actual = list(frame.records())
    assert [row["path"] for row in actual] == [path for path, _ in expected]
    for row, (_, values) in zip(actual, expected, strict=True):
        assert_values(row["values"], values)
    assert frame.total == len(whole)
    grand = next(values for path, values in whole if path == ())
    assert_values(frame.grand_total_record()["values"], grand)


def test_bound_pivot_query_runs_on_an_oracle_statement_lease(ledger):
    backend, name, records = ledger
    assert backend.cancellation_status()["available"]
    query = replace(BASE, dataset=name, measures=(BASE.measures[0], BASE.measures[-1]),
                    expanded=frozenset({("EMEA",)}), window=Window(1, 6))
    source = backend.con.sql(f"""SELECT * FROM "{name}" WHERE "Region" <> 'Nordics'""")
    frame = asyncio.run(backend.run_statements(lambda: execute(query, lambda _: source)))
    expected = oracle_rows(query, [row for row in records if row["Region"] != "Nordics"])
    assert [(row["path"], row["values"]) for row in frame.records()] == expected
    assert backend.execution_metrics()["healthy_checkins"] > 0


def test_oracle_statement_cancellation_leaves_another_lease_usable(ledger, monkeypatch):
    from pivot_engine.core.exec import materialize
    from pivot_engine.core.physical import fetch

    backend, name, _ = ledger
    relation = backend.con.table(name)
    ready = Event()
    read = fetch.oracle_to_pyarrow

    def slow_read(expr, connection, **kwargs):
        if "slow_count" in expr.as_table().columns:
            with connection.cursor() as cursor:
                ready.set()
                cursor.execute(
                    "SELECT SUM(MOD(a.r * b.r, 17)) "
                    "FROM (SELECT LEVEL r FROM dual CONNECT BY LEVEL <= 35000) a "
                    "CROSS JOIN (SELECT LEVEL r FROM dual CONNECT BY LEVEL <= 35000) b"
                )
        return read(expr, connection, **kwargs)

    monkeypatch.setattr(fetch, "oracle_to_pyarrow", slow_read)

    async def run():
        slow_expr = relation.aggregate(slow_count=relation.count())
        blocked = asyncio.create_task(backend.run_statements(lambda: materialize(slow_expr)))
        try:
            assert await asyncio.to_thread(ready.wait, 5)
            healthy = relation.aggregate(order_count=relation.count())
            result = await asyncio.wait_for(
                backend.run_statements(lambda: materialize(healthy)), timeout=5
            )
            assert result.to_pylist() == [{"order_count": 192}]
            assert not blocked.done()
        finally:
            blocked.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(blocked, timeout=5)
        assert backend.execution_metrics()["cancellation_successes"] > 0
        assert backend.execution_metrics()["running"] == 0

    asyncio.run(run())


def assert_values(actual, expected):
    assert actual.keys() == expected.keys()
    for key, value in expected.items():
        if key == "mean" and value is not None:
            # Ibis exposes AVG(NUMBER(12,2)) at the input scale in Arrow.
            # Allow rounding a fractional cent only for this measure.
            assert abs(Decimal(str(actual[key])) - value) <= Decimal("0.005"), key
        else:
            assert actual[key] == value, key
