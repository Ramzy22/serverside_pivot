"""Live Oracle parity against the independent record-by-record reference."""

import asyncio
import os
import random
import statistics
import time
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from threading import Event
from uuid import uuid4

import pytest
from pivot_engine.backends.ibis_backend import IbisBackend
from pivot_engine.core.exec import execute
from pivot_engine.core.ir import (
    MeasureFilter,
    MeasureRef,
    PivotQuery,
    Predicate,
    Ragged,
    SortKey,
    Window,
)

from ..oracle.ir_adapter import oracle_rows

UTC = timezone.utc  # noqa: UP017 - Python 3.10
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
def oracle_plans():
    return os.environ.get("PIVOT_TEST_ORACLE_PLANS") == "1"


@pytest.fixture(scope="module")
def ledger(oracle_plans):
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
        partitions = '''
            PARTITION BY RANGE ("CobDate") (
                PARTITION cob_first VALUES LESS THAN (DATE '2026-12-02'),
                PARTITION cob_second VALUES LESS THAN (DATE '2026-12-03'),
                PARTITION cob_later VALUES LESS THAN (MAXVALUE)
            )
        ''' if oracle_plans else ""
        with con.begin() as cur:
            cur.execute(f'''CREATE TABLE "{name}" (
                "Region" VARCHAR2(16) NOT NULL, "Channel" VARCHAR2(16),
                "Quarter" VARCHAR2(2) NOT NULL, "Buyer" VARCHAR2(16), "Amount" NUMBER(12,2),
                "CobDate" DATE NOT NULL
            ) {partitions}''')
        try:
            with con.begin() as cur:
                cur.executemany(
                    f'INSERT INTO "{name}" ("Region","Channel","Quarter","Buyer","Amount","CobDate") '
                    'VALUES (:Region,:Channel,:Quarter,:Buyer,:Amount,:CobDate)',
                    [dict(row, CobDate=date(2026, 12, int(row["Quarter"][1]))) for row in records],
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


@pytest.fixture(scope="module")
def typed_facts(ledger):
    backend, _, _ = ledger
    name = f"Types_{uuid4().hex[:18]}"
    with backend.con.begin() as cur:
        cur.execute(f'''CREATE TABLE "{name}" (
            "id" NUMBER(18) NOT NULL, "d" DATE, "z" TIMESTAMP(6) WITH TIME ZONE,
            "local_z" TIMESTAMP(6) WITH LOCAL TIME ZONE, "wide" NUMBER(38,0), "n19" NUMBER(19,0))''')
    try:
        with backend.con.begin() as cur:
            cur.execute(f'''INSERT INTO "{name}" VALUES
                (1, TIMESTAMP '2024-01-01 09:00:00', TIMESTAMP '2024-07-01 10:00:00.25 +05:30',
                 TIMESTAMP '2024-07-01 10:00:00.25 +05:30', 12345678901234567890123456789012345678,
                 9999999999999999999)''')
            cur.execute(f'''INSERT INTO "{name}" VALUES
                (2, TIMESTAMP '2024-01-01 17:30:00', TIMESTAMP '2024-03-10 01:30:00 -08:00',
                 TIMESTAMP '2024-03-10 01:30:00 -08:00', -1, 0)''')
            cur.execute(f'INSERT INTO "{name}" VALUES (3, NULL, NULL, NULL, NULL, NULL)')
        yield backend.con, name
    finally:
        with backend.con.begin() as cur:
            cur.execute(f'DROP TABLE "{name}" PURGE')


def test_live_discovered_types_preserve_exact_values_on_both_fetch_paths(typed_facts):
    from pivot_engine.core.physical.fetch import oracle_to_pyarrow

    con, name = typed_facts
    source = con.table(name).order_by("id")
    assert source.schema()["id"].is_int64()
    assert source.schema()["d"].is_timestamp() and source.schema()["d"].scale == 0
    assert source.schema()["wide"].precision == 38 and source.schema()["n19"].precision == 19

    class CursorOnly:
        def cursor(self):
            return con.con.cursor()

    class ArrowOnly:
        def fetch_df_all(self, sql, *, parameters, arraysize, requested_schema):
            assert sql.count("SYS_EXTRACT_UTC") == 2
            assert requested_schema.field("z").type.tz is None
            return con.con.fetch_df_all(sql, parameters=parameters, arraysize=arraysize,
                                        requested_schema=requested_schema)

    arrow = oracle_to_pyarrow(source, ArrowOnly())
    assert arrow.equals(oracle_to_pyarrow(source, CursorOnly()))
    assert arrow.column("d").to_pylist() == [datetime(2024, 1, 1, 9), datetime(2024, 1, 1, 17, 30), None]
    for column in ("z", "local_z"):
        assert arrow.column(column).to_pylist() == [
            datetime(2024, 7, 1, 4, 30, 0, 250000, tzinfo=UTC),
            datetime(2024, 3, 10, 9, 30, tzinfo=UTC), None,
        ]
    assert arrow.column("wide").to_pylist() == [Decimal(12345678901234567890123456789012345678), -1, None]
    assert arrow.column("n19").to_pylist() == [Decimal(9999999999999999999), 0, None]


@pytest.mark.parametrize(("field", "value"), [
    ("d", datetime(2024, 1, 1, 9)),
    ("z", datetime(2024, 7, 1, 4, 30, 0, 250000, tzinfo=UTC)),
    ("local_z", datetime(2024, 7, 1, 4, 30, 0, 250000, tzinfo=UTC)),
    ("wide", Decimal(12345678901234567890123456789012345678)),
])
def test_live_typed_parent_keys_filters_and_expansion(typed_facts, field, value):
    from pivot_engine.core.physical.oracle_levels import OracleLevelStore

    con, name = typed_facts
    query = PivotQuery(name, (field, "id"), (MeasureRef("n", "count", None),),
                       expanded=frozenset({(value,), (None,)}), window=Window(0, 20))
    store = OracleLevelStore(64 << 20)
    try:
        direct = execute(query, con.table).records()
        assert (value, 1) in [r["path"] for r in direct]
        assert len({r["key"] for r in direct}) == len(direct)
        cached = execute(query, con.table, _level_store=store).records()
        assert cached == direct
        complete = replace(query, expanded=None)
        assert execute(complete, con.table, _level_store=store).records() == execute(complete, con.table).records()
        filtered = replace(query, filters=(Predicate(field, "=", value),))
        assert [r["path"] for r in execute(filtered, con.table).records() if r["path"]] == [(value,), (value, 1)]
    finally:
        store.invalidate()
        store.backend.disconnect()


def test_unconstrained_number_requires_dataset_override(ledger):
    from pivot_engine.core.physical.fetch import oracle_to_pyarrow
    from pivot_engine.scalable_pivot_controller import ScalablePivotController

    backend, _, _ = ledger
    controller = ScalablePivotController(backend_uri=os.environ["PIVOT_TEST_ORACLE_URI"])
    name = f"Free_{uuid4().hex[:18]}"
    with backend.con.begin() as cur:
        cur.execute(f'CREATE TABLE "{name}" ("amount" NUMBER)')
    try:
        with backend.con.begin() as cur:
            cur.execute(f'INSERT INTO "{name}" VALUES (9007199254740993.1)')
        with pytest.raises(ValueError, match="amount"):
            controller.con.table(name)
        with pytest.raises(ValueError, match="decimal"):
            controller.register_oracle_table("bad", name, number_types={"amount": "float64"})
        for scale in (1, 6):
            alias = f"sales_{scale}"
            controller.register_oracle_table(alias, name, number_types={"amount": f"decimal(38,{scale})"})
        for scale in (1, 6):
            table = controller.resolve_table(f"sales_{scale}")
            assert table.schema()["amount"].scale == scale
            data = oracle_to_pyarrow(table, controller.con.con)
            assert data.column("amount").to_pylist() == [Decimal("9007199254740993.1")]
    finally:
        controller.close()
        with backend.con.begin() as cur:
            cur.execute(f'DROP TABLE "{name}" PURGE')


def test_live_oracle_arrow_numbers_equal_cursor_and_exact_values(ledger, record_property):
    import ibis
    import oracledb
    from pivot_engine.core.physical.fetch import _supports_arrow, oracle_to_pyarrow

    backend, _, _ = ledger
    conn = backend.con.con
    record_property("oracle_driver", oracledb.__version__)
    schema = ibis.table({"plain": "decimal(38, 6)", "fixed": "decimal(38, 8)", "large": "int64"},
                        name="number_probe")
    assert _supports_arrow(getattr(conn, "fetch_df_all", None), schema.schema().to_pyarrow()), (
        "The live Arrow qualification needs python-oracledb with requested_schema support"
    )
    sql = """
        SELECT CAST(9007199254740993.123456 AS NUMBER) AS "plain",
               CAST(123456789012345678901234567890.12345678 AS NUMBER(38,8)) AS "fixed",
               CAST(9007199254740993 AS NUMBER(19,0)) AS "large" FROM dual
        UNION ALL
        SELECT NULL, NULL, NULL FROM dual
        ORDER BY "large" NULLS LAST
    """

    class CursorOnly:
        def cursor(self):
            return conn.cursor()

    arrow = oracle_to_pyarrow(schema, conn, statement=(sql, {}))
    cursor = oracle_to_pyarrow(schema, CursorOnly(), statement=(sql, {}))
    assert arrow.equals(cursor)
    assert arrow.to_pylist() == [
        {"plain": Decimal("9007199254740993.123456"),
         "fixed": Decimal("123456789012345678901234567890.12345678"), "large": 9007199254740993},
        {"plain": None, "fixed": None, "large": None},
    ]


@pytest.mark.parametrize("exclude", [False, True])
def test_live_oracle_large_parent_clob_matches_null_safe_filter(ledger, exclude):
    from pivot_engine.core.physical.fetch import oracle_to_pyarrow
    from pivot_engine.core.physical.oracle_levels import OracleParents
    from pivot_engine.core.physical.oracle_parameters import (
        bind_values,
        compile_statement,
    )

    backend, name, records = ledger
    source = backend.con.table(name)
    keys = ("Region", "Channel")
    selected = {("EMEA", None), ("APAC", "Retail")}
    paths = frozenset(selected | {(f"extra{i}", "Direct") for i in range(33_000)})
    with bind_values(True):
        narrowed = OracleParents(3, exclude, paths).restrict(source, keys, source.schema()).select(*keys)
        sql, params = compile_statement(narrowed)
    assert len(params) == 1 and "JSON_TABLE" in sql
    data = oracle_to_pyarrow(narrowed, backend.con.con, statement=(sql, params))
    actual = [(row["Region"], row["Channel"]) for row in data.to_pylist()]
    expected = [(r["Region"], r["Channel"]) for r in records
                if ((r["Region"], r["Channel"]) in selected) != exclude]
    assert sorted(actual, key=repr) == sorted(expected, key=repr)


def test_oracle_level_pages_match_randomized_direct_reads(ledger):
    from pivot_engine.core.physical.oracle_levels import OracleLevelStore

    backend, name, _ = ledger
    store = OracleLevelStore(64 << 20)
    rng = random.Random(1973)
    cases = list(QUERIES.values())
    rng.shuffle(cases)
    try:
        for base in cases:
            query = replace(base, dataset=name)
            for window in (query.window, Window(rng.randrange(7), rng.randrange(1, 9))):
                page = replace(query, window=window)
                direct = execute(page, backend.con.table, grand_total=True)
                cached = execute(page, backend.con.table, grand_total=True, _level_store=store)
                assert cached.records() == direct.records(), page
                assert cached.total == direct.total
                assert cached.grand_total_record() == direct.grand_total_record()
    finally:
        store.invalidate()
        store.backend.disconnect()


@pytest.fixture(scope="module")
def parent_facts(ledger):
    backend, _, _ = ledger
    name = f"PARENTS_{uuid4().hex[:18].upper()}"
    rows = [(None if i % 37 == 0 else f"k{i // 5}", None if i % 23 == 0 else i % 5, i)
            for i in range(25_000)]
    rows[:4] = [("!", 0, 0), ("!", None, 1), (None, 0, 2), (None, None, 3)]
    with backend.con.begin() as cur:
        cur.execute(f'CREATE TABLE "{name}" ("a" VARCHAR2(12), "b" NUMBER(5), "id" NUMBER(9))')
    try:
        with backend.con.begin() as cur:
            cur.executemany(f'INSERT INTO "{name}" VALUES (:1, :2, :3)', rows)
            cur.execute(f"BEGIN DBMS_STATS.GATHER_TABLE_STATS(USER, '{name}'); END;")
        yield backend.con.table(name), backend.con.con, rows
    finally:
        with backend.con.begin() as cur:
            cur.execute(f'DROP TABLE "{name}" PURGE')


def _check_parent_read(parent_facts, size, mixed, exclude, repeats):
    from pivot_engine.core.physical.fetch import oracle_to_pyarrow
    from pivot_engine.core.physical.oracle_levels import OracleParents
    from pivot_engine.core.physical.oracle_parameters import (
        bind_values,
        compile_statement,
    )

    source, conn, rows = parent_facts
    # Keep ("!", 0) and ("!", NULL) out of mixed sets to catch sentinel collisions.
    keys = [(a, b) for a, b, _ in rows if a is not None and b is not None and a != "!"]
    if mixed:
        keys[:0] = [(None, 0), (None, None), ("k4", None)]
    selected = frozenset(keys[:size])
    expected = sorted(i for a, b, i in rows if ((a, b) in selected) != exclude)
    times = []
    for _ in range(repeats):
        start = time.perf_counter()
        with bind_values(True):
            parents = OracleParents(3, exclude, selected)
            expr = parents.restrict(source, ("a", "b"), source.schema()).select("id")
            sql, params = compile_statement(expr)
        assert len(params) == 1 and "JSON_TABLE" in sql and " OR " not in sql
        result = oracle_to_pyarrow(expr, conn, statement=(sql, params))
        times.append((time.perf_counter() - start) * 1000)
        assert sorted(result.column("id").to_pylist()) == expected
    return statistics.median(times[1:] or times)


@pytest.mark.parametrize("mixed", [False, True])
@pytest.mark.parametrize("exclude", [False, True])
def test_parent_nulls_and_sentinel_values(parent_facts, mixed, exclude):
    _check_parent_read(parent_facts, 4096, mixed, exclude, 1)


@pytest.mark.performance
@pytest.mark.skipif(os.environ.get("PIVOT_TEST_ORACLE_BENCHMARK") != "1", reason="Opt-in Oracle timings")
@pytest.mark.parametrize("size", [1024, 4096, 8192])
def test_oracle_level_timings_parent_lists(parent_facts, record_property, size):
    for mixed in (False, True):
        for exclude in (False, True):
            ms = _check_parent_read(parent_facts, size, mixed, exclude, 6)
            label = ("mixed" if mixed else "plain") + ("_exclude" if exclude else "_include")
            record_property(f"parents_{size}_{label}_ms", ms)
            assert ms < 1000, (size, label, ms)


@pytest.mark.performance
@pytest.mark.skipif(os.environ.get("PIVOT_TEST_ORACLE_BENCHMARK") != "1", reason="Opt-in Oracle timings")
def test_oracle_level_timings(ledger, record_property):
    import ibis
    import oracledb
    from pivot_engine.core.physical.fetch import oracle_to_pyarrow
    from pivot_engine.core.physical.oracle_levels import OracleLevelStore

    backend, name, _ = ledger
    record_property("oracle_driver", oracledb.__version__)
    sql = 'SELECT LEVEL AS "k", CAST(LEVEL / 100 AS NUMBER(16,2)) AS "v" FROM dual CONNECT BY LEVEL <= 42000'
    schema = ibis.table({"k": "int64", "v": "decimal(16, 2)"}, name="numbers")
    store = OracleLevelStore(64 << 20)
    measurements = {"fetch": [], "direct": [], "cold": [], "scroll": []}

    def measure(key, read):
        start = time.perf_counter()
        value = read()
        measurements[key].append((time.perf_counter() - start) * 1000)
        return value

    first = replace(BASE, dataset=name, expanded=frozenset(), window=Window(0, 3))
    try:
        for _ in range(6):
            store.invalidate()
            table = measure("fetch", lambda: oracle_to_pyarrow(schema, backend.con.con, statement=(sql, {})))
            assert table.num_rows == 42_000
            direct = measure("direct", lambda: execute(first, backend.con.table))
            cold = measure("cold", lambda: execute(first, backend.con.table, _level_store=store))
            assert cold.records() == direct.records()
            measure("scroll", lambda: execute(replace(first, window=Window(2, 2)), backend.con.table,
                                              _level_store=store))
        ms = {key: statistics.median(values[1:]) for key, values in measurements.items()}
        for key, elapsed in ms.items():
            record_property(f"{key}_ms", elapsed)
        assert ms["fetch"] < 150 and ms["cold"] <= 1.1 * ms["direct"] and ms["scroll"] <= 10, ms
    finally:
        store.invalidate()
        store.backend.disconnect()


def test_restricted_leaf_partials_on_live_oracle(ledger, monkeypatch):
    """Switch parents without changing the SQL or losing NULL children and totals."""
    from pivot_engine.core.physical import oracle_parameters

    backend, name, records = ledger
    base = replace(
        BASE, dataset=name, rows=("Region", "Channel", "Buyer"),
        measures=tuple(m for m in BASE.measures if m.agg in {"sum", "count"}), window=Window(1, 40),
    )
    compile_statement = oracle_parameters.compile_statement
    statements = []

    def capture(expr):
        sql, params = compile_statement(expr)
        statements.append((sql, params.copy()))
        return sql, params

    shapes = []
    for region in ("EMEA", "APAC"):
        query = replace(base, expanded=frozenset({(region,), (region, None), (region, "Direct")}))
        statements.clear()
        with monkeypatch.context() as patch:
            patch.setattr(oracle_parameters, "compile_statement", capture)
            frame = execute(query, backend.con.table, strategy="restricted_leaf_partials", grand_total=True)
        assert any(region in params.values() for _, params in statements)
        assert all(region not in sql for sql, _ in statements)
        shapes.append([sql for sql, _ in statements])
        whole = oracle_rows(replace(query, window=Window()), records)
        assert [(row["path"], row["values"]) for row in frame.records()] == whole[1:41]
        assert frame.total == len(whole)
        reference = execute(query, backend.con.table, strategy="union_all", grand_total=True)
        assert frame.grand_total_record() == reference.grand_total_record()
    assert shapes[0] == shapes[1]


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


@pytest.mark.parametrize("cte_mode", ["auto", "inline", "materialize"])
def test_registered_cob_date_reads_stay_isolated(ledger, cte_mode, oracle_plans, monkeypatch, record_property):
    from pivot_engine import create_tanstack_adapter
    from pivot_engine.core.physical import fetch
    from pivot_engine.runtime import (
        PivotRequestContext,
        PivotRuntimeService,
        PivotViewState,
    )

    backend, name, records = ledger
    record_property("oracle_server_version", backend.con.con.version)
    adapter = create_tanstack_adapter(backend_uri=os.environ["PIVOT_TEST_ORACLE_URI"])
    controller = adapter.controller
    read = fetch.oracle_to_pyarrow
    shared_base_reads = []
    plans = {}

    def capture_read(expr, connection, *, statement=None):
        result = read(expr, connection, statement=statement)
        if statement is not None and '"pivot_base_' in statement[0]:
            shared_base_reads.append(statement)
            if oracle_plans:
                cob = next((value for value in statement[1].values() if isinstance(value, date)), None)
                if cob is not None and cob not in plans:
                    with connection.cursor() as cursor:
                        cursor.execute(
                            "SELECT plan_table_output FROM TABLE(DBMS_XPLAN.DISPLAY_CURSOR("
                            "NULL, NULL, 'TYPICAL +PARTITION +ALIAS +HINT_REPORT'))"
                        )
                        plans[cob] = "\n".join(line for (line,) in cursor if line is not None)
        return result

    monkeypatch.setattr(fetch, "oracle_to_pyarrow", capture_read)
    try:
        controller.register_sql_dataset(
            "ledger_by_cob",
            f'''SELECT "Region", "Channel", "Buyer", "Amount"
                FROM "{name}"
                WHERE "CobDate" = :cob_date''',
            schema={"Region": "string", "Channel": "string", "Buyer": "string", "Amount": "decimal(12, 2)"},
            parameters={"cob_date": {"type": "date", "default": "2026-12-01"}},
            oracle_cte=cte_mode,
        )
        service = PivotRuntimeService(lambda: adapter)
        view = PivotViewState(
            row_fields=["Region", "Channel"],
            val_configs=[{"field": "Amount", "agg": "sum"}, {"field": "Buyer", "agg": "count_distinct"}],
            expanded={"EMEA": True},
        )
        context = PivotRequestContext(
            table="ledger_by_cob", viewport_active=True, end_row=100, needs_col_schema=True,
        )

        async def run():
            for cob in (None, date(2026, 12, 2), date(2026, 12, 1)):
                values = None if cob is None else {"cob_date": cob.isoformat()}
                response = await service.process_async(view, replace(context, dataset_parameters=values))
                assert response.status == "data", response.message
                quarter = f"Q{cob.day if cob else 1}"
                seed = [row for row in records if row["Quarter"] == quarter]
                query = replace(BASE, measures=(BASE.measures[0], BASE.measures[-1]))
                expected = {path[0]: (measures["net"], measures["buyers"])
                            for path, measures in oracle_rows(query, seed) if len(path) == 1}
                actual = {row["Region"]: (row["Amount_sum"], row["Buyer_count_distinct"])
                          for row in response.data if row["depth"] == 0 and not row.get("_isTotal")}
                assert actual == expected

        asyncio.run(run())
        assert {value for _, params in shared_base_reads for value in params.values() if isinstance(value, date)} == {
            date(2026, 12, 1), date(2026, 12, 2),
        }
        for sql, _ in shared_base_reads:
            assert ("/*+ INLINE */" in sql) == (cte_mode == "inline")
            assert ("/*+ MATERIALIZE */" in sql) == (cte_mode == "materialize")
        if oracle_plans:
            assert plans.keys() == {date(2026, 12, 1), date(2026, 12, 2)}
            for cob, plan in plans.items():
                record_property(f"oracle_plan_{cob.isoformat()}", plan)
                assert "Plan hash value:" in plan, plan
                assert "PARTITION RANGE SINGLE" in plan, plan
    finally:
        controller.close()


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
            assert isinstance(actual[key], Decimal), key
            assert actual[key] == value.quantize(Decimal("1e-14"), rounding=ROUND_HALF_UP), key
        else:
            assert actual[key] == value, key
