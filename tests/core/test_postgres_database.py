"""PostgreSQL through the engine: exact numbers, pivots, timeouts and lost connections.

Set PIVOT_TEST_POSTGRES_URI to a database where the tests may create and drop their own tables, and install
psycopg. The user must be allowed to end its own sessions. Without the variable the live tests are skipped.
"""

from __future__ import annotations

import os
import threading
from decimal import ROUND_HALF_UP, Decimal
from uuid import uuid4

import ibis
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from pivot_engine import PivotRuntimeService, RuntimeDatasetAuthorizer, create_tanstack_adapter, register_ssrm_api
from pivot_engine.backends.ibis_backend import _connect_ibis_uri
from pivot_engine.core import connection
from pivot_engine.core.physical.union_all import distinct_rows
from pivot_engine.core.postgres import ConnectionLostError, _changes_session

URI = os.environ.get("PIVOT_TEST_POSTGRES_URI", "")

# (region, quarter, id, amount, third, price)
ROWS = [
    ("N", "Q1", 1, "10.10", "1.00", 1.5), ("S", "Q1", 2, "20.00", "1.00", 2.5), ("N", "Q2", 3, "5.00", "0.00", 3.5),
    ("N", "Q1", 4, "-7.13", "0.00", 0.5), ("S", "Q2", None, None, None, None),
]


@pytest.mark.parametrize("dialect", ["postgres", "oracle", "snowflake", "bigquery", "mssql", "trino", "databricks"])
def test_ordered_distinct_members_keep_filter_columns_out_of_the_distinct(dialect):
    t = ibis.table({"quarter": "string", "region": "string", "amount": "int64"}, name="t")
    members = distinct_rows(t.filter(t.region == "N"), ["quarter"])
    sql = str(ibis.to_sql(members.order_by(members.quarter), dialect=dialect))
    assert "DISTINCT" not in sql
    grouped = sql[sql.index("GROUP BY"):]
    assert "quarter" in grouped and "region" not in grouped


@pytest.mark.parametrize("statement,changes", [
    ("SET statement_timeout = '5s'", True), ("SELECT 1; set role reader", True), ("RESET ALL", True),
    ("SELECT set_config('app.user', '7', false)", True), ("CREATE TEMP TABLE t (a int)", True),
    ("DO $$ BEGIN END $$", True), ("-- as reader\nSET ROLE reader", True), ("/* x */ SET ROLE reader", True),
    ("SELECT '--'; SET ROLE reader", True), ("SET LOCAL statement_timeout = 5", False), ("BEGIN TRANSACTION", False),
    ("UPDATE t SET a = 1", False), ("SELECT * FROM settings", False),
    ('CREATE TEMPORARY TABLE "ibis_pandas_memtable_x" (a int)', False),
])
def test_statements_that_change_the_session_are_noticed(statement, changes):
    assert _changes_session(statement) is changes


# --------------------------------------------------------------------------------------------- live database


@pytest.fixture(scope="module")
def admin():
    if not URI:
        pytest.skip("Set PIVOT_TEST_POSTGRES_URI to run against a live PostgreSQL")
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(URI, autocommit=True) as con:
        yield con


@pytest.fixture
def table(admin):
    name = f"pivot_{uuid4().hex}"
    admin.execute(f"CREATE TABLE {name} (region text, quarter text, id integer, amount numeric(12, 2), "
                  "third numeric(12, 2), price float8, free numeric, big bigint)")
    for row in ROWS:
        admin.execute(f"INSERT INTO {name} VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                      (*row, row[3], 9_000_000_000_000_000_000))
    yield name
    admin.execute(f"DROP TABLE {name} CASCADE")


class Client:
    """The AG Grid routes over one adapter."""

    def __init__(self, table, **adapter):
        self.table = table
        self.adapter = create_tanstack_adapter(**(adapter or {"backend_uri": URI}))
        service = PivotRuntimeService(adapter_getter=lambda: self.adapter)
        app = FastAPI()
        policy = {table: {"operations": {"read"}, "rowSecurity": {"mode": "global"}}}
        user = type("User", (), {"id": "u", "role": "viewer", "attributes": {}})()
        register_ssrm_api(app, lambda: service, dataset_authorizer=RuntimeDatasetAuthorizer(policy),
                          current_user_dependency=lambda: user)
        self.http = TestClient(app, raise_server_exceptions=False)

    @property
    def con(self):
        return self.adapter.controller.con

    def post(self, **body):
        return self.http.post(f"/v1/ssrm/{self.table}/rows", json={
            "startRow": 0, "endRow": 100, "rowGroupCols": [col("region")], "groupKeys": [], "pivotCols": [],
            "valueCols": [col("amount", "sum")], "pivotMode": False, "filterModel": {}, "sortModel": [], **body})

    def ask(self, **body):
        response = self.post(**body)
        assert response.status_code == 200, response.text
        return response.json()

    def values(self, column, agg):
        rows = self.ask(valueCols=[col(column, agg)])["rowData"]
        return {row["__ssrmLabels"]["region"]: row[column] for row in rows}

    def close(self):
        self.adapter.controller.close()


def col(name, agg=None):
    return {"id": name, "field": name, "displayName": name, **({"aggFunc": agg} if agg else {})}


@pytest.fixture
def client(table):
    c = Client(table)
    yield c
    c.close()


def by_hand(column, places):
    out = {}
    for region in ("N", "S"):
        found = [Decimal(str(row[column])) for row in ROWS if row[0] == region and row[column] is not None]
        out[region] = (sum(found) / len(found)).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
    return out


def test_averages_of_integers_decimals_and_floats(client):
    assert client.values("id", "avg") == {k: float(v) for k, v in by_hand(2, 16).items()}
    assert client.values("price", "avg") == {k: float(v) for k, v in by_hand(5, 16).items()}
    for column, index in (("amount", 3), ("third", 4)):  # a decimal average is exact text, as on DuckDB
        assert client.values(column, "avg") == {k: str(v) for k, v in by_hand(index, 14).items()}
    free = {k: round(Decimal(v), 14) for k, v in client.values("free", "avg").items()}
    assert free == by_hand(3, 14)


def test_sums_and_extremes_keep_every_digit(client):
    assert client.values("amount", "sum") == {"N": "7.97", "S": "20.00"}
    assert client.values("free", "sum") == {"N": "7.97", "S": "20.00"}
    assert client.values("amount", "min") == {"N": "-7.13", "S": "20.00"}
    assert client.values("big", "sum") == {"N": "27000000000000000000", "S": "18000000000000000000"}


PIVOT = {"pivotCols": [col("quarter")], "pivotMode": True}
SOME = {"filterModel": {"amount": {"filterType": "number", "type": "greaterThan", "filter": 0}}}


def test_a_pivot_with_a_filter_has_each_member_once(client):
    answer = client.ask(**PIVOT, **SOME)
    assert answer["pivotResultFields"] == ["Q1_amount", "Q2_amount"]
    north = next(row for row in answer["rowData"] if row["__ssrmLabels"]["region"] == "N")
    assert (north["Q1_amount"], north["Q2_amount"]) == ("10.10", "5.00")


def test_a_new_member_becomes_a_column_and_agrees_with_the_totals(client, admin):
    assert client.ask(**PIVOT)["pivotResultFields"] == ["Q1_amount", "Q2_amount"]
    admin.execute(f"INSERT INTO {client.table} (region, quarter, amount) VALUES ('N', 'Q3', 100)")
    answer = client.ask(**PIVOT)
    assert answer["pivotResultFields"] == ["Q1_amount", "Q2_amount", "Q3_amount"]
    assert answer["grandTotalData"]["Q3_amount"] == "100.00"
    assert answer["grandTotalData"]["amount"] == "127.97"
    admin.execute(f"DELETE FROM {client.table} WHERE quarter = 'Q1'")
    assert client.ask(**PIVOT)["pivotResultFields"] == ["Q2_amount", "Q3_amount"]


def test_case_insensitive_filters_see_new_spellings(client, admin):
    same = {"filterModel": {"region": {"filterType": "text", "type": "equals", "filter": "n"}}, "rowGroupCols": []}
    before = client.ask(**same)["rowCount"]
    admin.execute(f"INSERT INTO {client.table} (region) VALUES ('n')")
    assert client.ask(**same)["rowCount"] == before + 1


def test_filter_values_are_listed_once(client):
    response = client.http.post(f"/v1/ssrm/{client.table}/filter-values", json={"field": "quarter", **SOME})
    assert response.status_code == 200, response.text
    assert [v.get("value", v) if isinstance(v, dict) else v for v in response.json()["values"]] == ["Q1", "Q2"]


def test_statement_timeout_is_a_timeout(table, admin):
    slow = f"{table}_slow"
    admin.execute(f"CREATE VIEW {slow} AS SELECT i AS amount, 'N' AS region, 'Q1' AS quarter "
                  "FROM generate_series(1, 3) i WHERE pg_sleep(0.5) IS NOT NULL")
    c = Client(slow, backend_uri=f"{URI}{'&' if '?' in URI else '?'}options=-c%20statement_timeout%3D200")
    try:
        response = c.post()
        assert (response.status_code, response.json()["code"]) == (504, "query_timeout")
        assert c.con.con.execute("SELECT 1").fetchone() == (1,)  # the session still works
    finally:
        c.close()


# ------------------------------------------------------------------------------------ the server closes the connection


def end_session(admin, con):
    pid = con.con.info.backend_pid
    admin.execute("SELECT pg_terminate_backend(%s)", (pid,))
    while admin.execute("SELECT 1 FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone():
        pass


def setting(con, name):
    return con.con.execute(f"SHOW {name}").fetchone()[0]


def test_a_connection_opened_from_a_uri_recovers_with_its_settings(table, admin):
    options = "-c%20statement_timeout%3D7s%20-c%20default_transaction_read_only%3Don"
    c = Client(table, backend_uri=f"{URI}{'&' if '?' in URI else '?'}options={options}")
    try:
        c.con.con.read_only = True
        before = c.ask()
        end_session(admin, c.con)
        assert c.ask(startRow=0, endRow=99) == before
        assert (setting(c.con, "statement_timeout"), setting(c.con, "default_transaction_read_only")) == ("7s", "on")
        assert c.con.con.read_only is True and c.con.con.autocommit is True
        assert setting(c.con, "timezone") == "UTC"
    finally:
        c.close()


def test_settings_made_with_sql_are_never_lost_silently(client, admin):
    client.ask()
    client.con.con.execute("SET default_transaction_read_only = on")
    end_session(admin, client.con)
    response = client.post(endRow=99)
    assert (response.status_code, response.json()["code"]) == (503, "backend_unavailable")
    assert client.con.con.closed


def test_a_connection_from_the_caller_is_not_replaced(table, admin):
    c = Client(table)
    try:
        c.adapter.controller._set_connection(_connect_ibis_uri(URI))
        c.ask()
        mine = c.con.con
        end_session(admin, c.con)
        for end in (98, 97):
            response = c.post(endRow=end)
            assert (response.status_code, response.json()["code"]) == (503, "backend_unavailable")
        assert c.con.con is mine
        c.adapter.controller._set_connection(_connect_ibis_uri(URI))  # what the caller does
        assert c.ask(endRow=96)["rowData"]
    finally:
        c.close()


def test_a_write_is_never_repeated(client, admin):
    backend, name = client.adapter.controller.backend, client.table
    count = f"SELECT count(*) FROM {name} WHERE region = 'new'"
    insert = f"INSERT INTO {name} (region) VALUES ('new')"
    import psycopg

    with pytest.raises(psycopg.OperationalError), backend.transaction():
        client.con.raw_sql(insert)
        end_session(admin, client.con)
        client.con.raw_sql(insert)
    assert admin.execute(count).fetchone() == (0,)
    end_before = client.con.con.info.backend_pid if not client.con.con.closed else None
    with backend.transaction():  # nothing was sent yet: a new connection is safe
        client.con.raw_sql(insert)
    assert client.con.con.info.backend_pid != end_before
    assert admin.execute(count).fetchone() == (1,)


def test_a_read_inside_a_transaction_does_not_continue_on_another_connection(client, admin):
    backend = client.adapter.controller.backend
    relation = connection.lookup(client.con, client.table)
    import psycopg

    with pytest.raises(psycopg.OperationalError), backend.transaction():  # the rollback has no connection
        client.con.raw_sql(f"DELETE FROM {client.table}")
        end_session(admin, client.con)
        with pytest.raises(ConnectionLostError):
            connection.read(relation)
        raise RuntimeError("leave the transaction")
    assert connection.read(relation).num_rows == len(ROWS)


def test_concurrent_reads_share_one_new_connection(client, admin):
    relation, sessions, answers = connection.lookup(client.con, client.table), set(), []

    def read():
        answers.append(connection.read(relation).num_rows)
        sessions.add(client.con.con.info.backend_pid)

    end_session(admin, client.con)
    threads = [threading.Thread(target=read) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert answers == [len(ROWS)] * 8
    assert len(sessions) == 1


def test_reads_and_edits_at_once_do_not_mix_their_transactions(client):
    backend, name, failures = client.adapter.controller.backend, client.table, []

    def attempt(work):
        try:
            for _ in range(15):
                work()
        except Exception as exc:  # noqa: BLE001 - reported below
            failures.append(exc)

    def edit():
        with backend.transaction():
            client.con.raw_sql(f"INSERT INTO {name} (region) VALUES ('new')")

    relation = connection.lookup(client.con, name)
    work = [edit, edit, lambda: connection.read(relation), lambda: connection.read(relation.count())]
    threads = [threading.Thread(target=attempt, args=(w,)) for w in work]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not failures
    assert connection.read(relation.count()).as_py() == len(ROWS) + 30
