"""The native DuckDB connection has one user at a time (``pivot_engine.core.connection``)."""
import ast
import os
import subprocess
import sys
import threading
from pathlib import Path

import ibis
import pyarrow as pa
import pytest

import pivot_engine
from pivot_engine.backends.ibis_backend import IbisBackend
from pivot_engine.core import connection
from pivot_engine.core.authority.scope import UnscopedAccessError, install_scope_guard

PACKAGE = Path(pivot_engine.__file__).parent


@pytest.mark.parametrize("other", ["lookups", "loads"])
def test_edits_lookups_and_loads_do_not_freeze_or_lose_writes(other):
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(PACKAGE.parent), os.environ.get("PYTHONPATH", "")])}
    script = Path(__file__).with_name("connection_workload.py")
    try:
        done = subprocess.run([sys.executable, str(script), other], env=env, capture_output=True, text=True, timeout=120)
    except subprocess.TimeoutExpired:
        pytest.fail(f"the process froze while edits ran beside {other}")
    assert done.returncode == 0 and "finished" in done.stdout, done.stderr[-3000:]


@pytest.fixture
def backend():
    b = IbisBackend(connection=ibis.duckdb.connect())
    b.con.create_table("t", pa.table({"v": [1, 2]}))
    yield b
    b.close()


def in_thread(work):
    out = []
    thread = threading.Thread(target=lambda: out.append(work()), daemon=True)
    thread.start()
    thread.join(10)
    assert out, "waited for the connection's owner"
    return out[0]


def test_reads_do_not_wait_for_a_transaction_and_do_not_see_it(backend):
    table = connection.lookup(backend.con, "t")
    with pytest.raises(RuntimeError, match="undo"), backend.transaction():
        backend.con.raw_sql("INSERT INTO t VALUES (3)")
        assert connection.read(table).num_rows == 3  # the owner sees its own write
        assert in_thread(lambda: connection.read(connection.lookup(backend.con, "t")).num_rows) == 2
        raise RuntimeError("undo")
    assert connection.read(table).num_rows == 2


def test_a_second_transaction_waits_for_the_first(backend):
    started, order = threading.Event(), []

    def second():
        started.set()
        with backend.transaction():
            order.append("second")

    with backend.transaction():
        thread = threading.Thread(target=second)
        thread.start()
        started.wait(5)
        thread.join(.1)
        order.append("first")
    thread.join(10)
    assert order == ["first", "second"]


def test_temporary_tables_are_read_on_the_connection_that_has_them(backend):
    backend.con.create_table("only_here", pa.table({"v": [7]}), temp=True)
    assert in_thread(lambda: connection.read(connection.lookup(backend.con, "only_here")).to_pylist()) == [{"v": 7}]


def test_streams_see_temporary_tables_and_the_owners_transaction(backend):
    def rows(name):
        table = connection.lookup(backend.con, name)
        return [row for batch in backend.execute_record_batches({"ibis_expr": table}, max_batch_rows=1)
                for row in batch.to_pylist()]

    backend.con.create_table("temp_rows", pa.table({"v": [7]}), temp=True)
    assert rows("temp_rows") == [{"v": 7}]
    with backend.transaction():
        backend.con.raw_sql("INSERT INTO t VALUES (3)")
        assert rows("t") == [{"v": 1}, {"v": 2}, {"v": 3}]
        assert in_thread(lambda: rows("t")) == [{"v": 1}, {"v": 2}]


def test_raw_sql_consumes_results_before_returning_the_connection(backend):
    result = backend.execute("SELECT 7 AS v", return_arrow=False)
    backend.execute("SELECT 8 AS v")
    assert result == [{"v": 7}]


def test_lookups_and_batches_keep_the_row_guard(backend):
    table = connection.lookup(backend.con, "t")
    guard = install_scope_guard(backend.con)
    guard.protected.add("t")
    with pytest.raises(UnscopedAccessError):
        connection.lookup(backend.con, "t")
    with pytest.raises(UnscopedAccessError):
        list(backend.execute_record_batches({"ibis_expr": table}))


# Calls that reach a native connection when made on an Ibis backend or expression.
NATIVE = {"create_table", "drop_table", "list_tables", "raw_sql", "_run_pre_execute_hooks"}
ALLOWED = {
    ("backends/ibis_backend.py", "__init__"),  # the pool's cursor factory
    ("backends/ibis_backend.py", "run"),  # Oracle statements
    ("backends/ibis_backend.py", "execute_record_batches"),  # other backends
    ("core/connection.py", "prepare"),
    ("core/physical/fetch.py", "to_pyarrow"), ("core/physical/fetch.py", "_sqlite_to_pyarrow"),
    # Run inside exclusive() by their only callers.
    ("core/postgres.py", "to_arrow"),
    ("editing/mutation_executor.py", "_fetchone"), ("editing/mutation_executor.py", "_fetchall"),
    ("editing/mutation_executor.py", "_mutate"), ("backends/ibis_backend.py", "_execute_transaction_sql"),
}


class _Calls(ast.NodeVisitor):
    def __init__(self):
        self.functions, self.owned, self.found = [], 0, []

    def visit_FunctionDef(self, node):
        self.functions.append(node.name)
        self.generic_visit(node)
        self.functions.pop()

    visit_AsyncFunctionDef = visit_FunctionDef

    def visit_With(self, node):
        owns = any(ast.unparse(item.context_expr).startswith("exclusive(") for item in node.items)
        self.owned += owns
        self.generic_visit(node)
        self.owned -= owns

    def visit_Call(self, node):
        if isinstance(node.func, ast.Attribute) and not self.owned:
            if node.func.attr in NATIVE or ".con.con." in ast.unparse(node.func):
                self.found.append((self.functions[-1] if self.functions else "", node.lineno))
        self.generic_visit(node)


def test_nothing_else_in_the_package_uses_the_native_connection():
    stray = []
    for path in PACKAGE.rglob("*.py"):
        name = path.relative_to(PACKAGE).as_posix()
        calls = _Calls()
        calls.visit(ast.parse(path.read_text(encoding="utf-8")))
        stray += [f"{name}:{line} {function}" for function, line in calls.found if (name, function) not in ALLOWED]
    assert not stray, "use core.connection (exclusive, read or lookup): " + ", ".join(stray)
