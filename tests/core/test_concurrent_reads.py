"""Concurrency guarantees for the controller's DuckDB read path."""
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core import exec as core
from pivot_engine.core.physical.level_tables import BoundStatement, store_for
from pivot_engine.resource_governor import ResourceLimits
from pivot_engine.scalable_pivot_controller import ScalablePivotController
from pivot_engine.types.pivot_spec import Measure, PivotSpec


@pytest.fixture
def controller():
    c = create_tanstack_adapter(backend_uri="duckdb://:memory:").controller
    try:
        for i in range(8):
            c.con.raw_sql(f"CREATE TABLE t{i} AS SELECT 1 AS grp, {i + 1} AS v")
        yield c
    finally:
        c.close()


def spec(i):
    return PivotSpec(table=f"t{i}", rows=["grp"], limit=10,
                     measures=[Measure(field="v", agg="sum", alias="amount")])


def read(c, i):
    return c.run_pivot(spec(i), force_refresh=True)["amount"].to_pylist()


def filtered_spec(threshold, field="v"):
    return replace(spec(0), filters=[{"field": field, "op": ">=", "value": threshold}])


def filtered(c, threshold, field="v"):
    return c.run_pivot(filtered_spec(threshold, field), force_refresh=True)["amount"].to_pylist()


@pytest.mark.parametrize("field", ["v", "grp"])
@pytest.mark.parametrize("asynchronous", [False, True])
def test_distinct_filters_build_in_parallel(controller, monkeypatch, field, asynchronous):
    controller.con.raw_sql("INSERT INTO t0 VALUES (2, 2), (3, 3)")
    assert read(controller, 0) == [1, 2, 3]
    both = threading.Barrier(2, timeout=5)
    materialize = core.materialize

    def observe(stmt):
        if isinstance(stmt, BoundStatement) and stmt.kind == "insert":
            both.wait()
        return materialize(stmt)

    monkeypatch.setattr(core, "materialize", observe)
    if asynchronous:
        async def pair():
            return await asyncio.gather(*(controller.run_pivot_async(filtered_spec(n, field), force_refresh=True)
                                          for n in (2, 3)))
        rows = [table["amount"].to_pylist() for table in asyncio.run(pair())]
    else:
        with ThreadPoolExecutor(2) as pool:
            rows = list(pool.map(lambda n: filtered(controller, n, field), (2, 3)))
    assert rows == [[2, 3], [3]]


def test_filtered_averages_keep_weighted_and_empty_totals(controller):
    controller.con.raw_sql("INSERT INTO t0 VALUES (2, 2), (2, 4), (3, 9)")
    base = replace(spec(0), totals=True, measures=[Measure(field="v", agg="avg", alias="amount")])
    controller.run_pivot(base, force_refresh=True)

    async def load(threshold):
        query = replace(base, filters=[{"field": "grp", "op": ">=", "value": threshold}])
        result = await controller.run_pivot_async(query, force_refresh=True)
        return result["amount"].to_pylist()

    async def requests():
        return await asyncio.gather(*(load(i) for i in (2, 3, 4)))

    assert asyncio.run(requests()) == [[3, 9, 5], [9, 9], [None]]


@pytest.mark.parametrize("groups, segments", [(4096, 1), (20_000, 2)])
def test_filtered_blocks_charge_column_storage_and_evict(groups, segments):
    budget = segments * 1536 * 1024
    # The controller maps bare :memory: to a shared database. Each case
    # needs its own source table even if the previous connection is still live.
    c = ScalablePivotController(backend_uri="duckdb://:memory:", resource_limits=ResourceLimits(cache_bytes=budget))
    try:
        c.con.raw_sql(f"CREATE TABLE t0 AS SELECT i AS grp, i AS v FROM range({groups}) t(i)")
        store = store_for(c.con)
        for cutoff in (1, 2, 1):
            assert filtered(c, cutoff) == list(range(cutoff, cutoff + 10))
            block, = store.blocks.values()
            assert block.rows_loaded == groups - cutoff
            assert block.nbytes >= segments * 1024 * 1024
    finally:
        c.close()


def test_reload_keeps_previous_table_visible_until_commit(controller, monkeypatch):
    assert read(controller, 0) == [1]
    dropped, resume = threading.Event(), threading.Event()
    create = controller.con.create_table

    def pause_replacement(name, *args, **kwargs):
        # Hold the same gap as Ibis overwrite's DROP followed by RENAME.
        controller.con.raw_sql("DROP TABLE t0")
        dropped.set()
        assert resume.wait(10)
        return create(name, *args, **kwargs)

    monkeypatch.setattr(controller.con, "create_table", pause_replacement)
    with ThreadPoolExecutor(2) as pool:
        load = pool.submit(controller.load_data_from_arrow, "t0", pa.table({"grp": [1], "v": [9]}))
        try:
            assert dropped.wait(5)
            # A new filter must scan the source instead of returning the warm page.
            assert pool.submit(filtered, controller, 1).result(timeout=5) == [1]
        finally:
            resume.set()
        load.result(timeout=5)
    assert filtered(controller, 1) == [9]


def test_failed_reload_rolls_back_replacement(controller, monkeypatch):
    create = controller.con.create_table

    def fail_after_replacement(*args, **kwargs):
        create(*args, **kwargs)
        raise RuntimeError("failed load")

    monkeypatch.setattr(controller.con, "create_table", fail_after_replacement)
    with pytest.raises(RuntimeError, match="failed load"):
        controller.load_data_from_arrow("t0", pa.table({"grp": [1], "v": [9]}))
    assert read(controller, 0) == [1]


def test_nested_table_lock_does_not_wait_for_a_filtered_builder(controller, monkeypatch):
    store = store_for(controller.con)
    started, resume = threading.Event(), threading.Event()
    materialize = core.materialize

    def pause(stmt):
        if isinstance(stmt, BoundStatement) and stmt.kind == "insert" and not started.is_set():
            started.set()
            assert resume.wait(10)
        return materialize(stmt)

    monkeypatch.setattr(core, "materialize", pause)
    with ThreadPoolExecutor(1) as pool:
        builder = pool.submit(filtered, controller, 1)
        try:
            assert started.wait(5)
            with controller._execution_lock_for_table("t0"):
                pending, = store._building.values()
                # Fail immediately instead of hanging the test on a regression.
                monkeypatch.setattr(pending, "wait", lambda: pytest.fail("waited with outer lock held"))
                assert filtered(controller, 1) == [1]
        finally:
            resume.set()
        assert builder.result(timeout=5) == [1]
    assert not store._building and len(store.blocks) == 1


def test_invalidation_during_filtered_build_cannot_publish_stale_rows(controller, monkeypatch):
    store = store_for(controller.con)
    materialize = core.materialize
    inserted, resume = threading.Event(), threading.Event()

    def pause(stmt):
        result = materialize(stmt)
        if isinstance(stmt, BoundStatement) and stmt.kind == "insert" and not inserted.is_set():
            inserted.set()
            assert resume.wait(10)
        return result

    monkeypatch.setattr(core, "materialize", pause)
    with ThreadPoolExecutor(2) as pool:
        running = pool.submit(filtered, controller, 1)
        try:
            assert inserted.wait(5)
            controller.con.raw_sql("UPDATE t0 SET v = 8")
            pool.submit(store.invalidate).result(timeout=5)
        finally:
            resume.set()
        running.result(timeout=5)
    assert filtered(controller, 1) == [8]
    assert len(store.blocks) == 1


@pytest.mark.parametrize("cancel", [False, True])
def test_same_filter_waits_for_one_build_and_retries_after_cancellation(controller, monkeypatch, cancel):
    store = store_for(controller.con)
    materialize = core.materialize
    inserted, resume, waiting = threading.Event(), threading.Event(), threading.Event()
    calls = []

    def pause(stmt):
        result = materialize(stmt)
        if isinstance(stmt, BoundStatement) and stmt.kind == "insert":
            calls.append(stmt)
            if len(calls) == 1:
                inserted.set()
                assert resume.wait(10)
                if cancel:
                    raise InterruptedError("cancelled build")
        return result

    monkeypatch.setattr(core, "materialize", pause)
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(filtered, controller, 1)
        try:
            assert inserted.wait(5)
            event, = store._building.values()
            wait = event.wait

            def observe_wait():
                waiting.set()
                return wait(timeout=10)

            monkeypatch.setattr(event, "wait", observe_wait)
            second = pool.submit(filtered, controller, 1)
            assert waiting.wait(5)
        finally:
            resume.set()
        if cancel:
            with pytest.raises(InterruptedError):
                first.result(timeout=5)
        else:
            assert first.result(timeout=5) == [1]
        assert second.result(timeout=5) == [1]
    assert len(calls) == (2 if cancel else 1)
    assert not store._building
    assert filtered(controller, 1) == [1]
    assert not store._orphan_tables


def test_first_and_expired_metadata_lookups_run_at_the_same_time(controller, monkeypatch):
    catalog = controller.catalog
    original = catalog._resolve_unregistered_table
    together = threading.Barrier(8, timeout=10)
    calls = []

    def lookup(name, connection):
        calls.append(name)
        together.wait()  # each lookup has its own cursor: all eight are inside at once
        return original(name, connection)

    monkeypatch.setattr(catalog, "_resolve_unregistered_table", lookup)
    start = threading.Barrier(8, timeout=10)

    def worker(i):
        start.wait()
        return read(controller, i)

    with ThreadPoolExecutor(8) as pool:
        for wave in range(3):
            if wave == 2:
                # Expire previously cached relations, without reloading the data.
                for name, (con, table, _) in catalog._table_expr_cache.items():
                    catalog._table_expr_cache[name] = (con, table, 0)
            assert list(pool.map(worker, range(8))) == [[i + 1] for i in range(8)]
            assert len(calls) == (16 if wave == 2 else 8)


@pytest.mark.parametrize("second", [0, 1])
@pytest.mark.parametrize("asynchronous", [False, True])
def test_native_page_reads_overlap(controller, monkeypatch, second, asynchronous):
    for i in {0, second}:
        assert read(controller, i) == [i + 1]
    both = threading.Barrier(2, timeout=5)
    materialize = core.materialize

    def observe(stmt):
        if isinstance(stmt, BoundStatement) and stmt.kind == "read":
            both.wait()
        return materialize(stmt)

    monkeypatch.setattr(core, "materialize", observe)
    if asynchronous:
        async def pair():
            return await asyncio.gather(*(controller.run_pivot_async(spec(i), force_refresh=True)
                                          for i in (0, second)))
        rows = [table["amount"].to_pylist() for table in asyncio.run(pair())]
    else:
        with ThreadPoolExecutor(2) as pool:
            rows = list(pool.map(lambda i: read(controller, i), (0, second)))
    assert rows == [[1], [second + 1]]
    assert not store_for(controller.con)._readers


@pytest.mark.parametrize("cancel", [False, True])
def test_invalidation_waits_for_pinned_page_even_on_failure(controller, monkeypatch, cancel):
    assert read(controller, 0) == [1]
    store = store_for(controller.con)
    started, release, dropping = threading.Event(), threading.Event(), threading.Event()
    materialize = core.materialize
    wait = store._wait_for_readers

    def observe(stmt):
        if isinstance(stmt, BoundStatement) and stmt.kind == "read":
            started.set()
            assert release.wait(10)
            if cancel:
                raise InterruptedError("cancelled page")
        return materialize(stmt)

    def retiring(name):
        dropping.set()
        wait(name)

    with monkeypatch.context() as m, ThreadPoolExecutor(2) as pool:
        m.setattr(core, "materialize", observe)
        m.setattr(store, "_wait_for_readers", retiring)
        page = pool.submit(read, controller, 0)
        try:
            assert started.wait(5)
            invalidate = pool.submit(store.invalidate, "t0")
            assert dropping.wait(5)
            assert not invalidate.done()
        finally:
            release.set()
        invalidate.result(timeout=5)
        if cancel:
            with pytest.raises(InterruptedError):
                page.result(timeout=5)
        else:
            assert page.result(timeout=5) == [1]
    assert not store._readers and not store.blocks
    assert read(controller, 0) == [1]


def test_a_lookup_overtaken_by_an_invalidation_is_not_cached(controller, monkeypatch):
    catalog = controller.catalog
    original = catalog._resolve_unregistered_table

    def lookup(name, connection):
        relation = original(name, connection)
        controller.con.raw_sql("CREATE OR REPLACE TABLE t0 AS SELECT 1 AS grp, 1 AS v, 2 AS added")
        catalog.invalidate("t0")
        return relation

    with monkeypatch.context() as patch:
        patch.setattr(catalog, "_resolve_unregistered_table", lookup)
        catalog.resolve_table("t0")
    assert "added" in catalog.resolve_table("t0").columns
