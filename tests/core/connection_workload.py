"""Child process for test_connection_ownership: a driver freeze stops every thread, so only a parent can report it."""
import asyncio
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pyarrow as pa

from pivot_engine.scalable_pivot_controller import ScalablePivotController
from pivot_engine.types.pivot_spec import Measure, PivotSpec

ROWS, GROUPS, TABLES, EDITS = 5_000, 20, 4, 15


def arrow(value):
    ids = np.arange(ROWS)
    return pa.table({"id": ids, "g": ids % GROUPS, "v": np.full(ROWS, value)})


def main(other):
    c = ScalablePivotController(backend_uri=":memory:", enable_streaming=False, enable_incremental_views=False)
    for i in range(TABLES):
        c.load_data_from_arrow(f"read_{i}", arrow(i + 1))
        c.load_data_from_arrow(f"edit_{i}", arrow(0))
    stop, problems = threading.Event(), []

    def until_stopped(work):
        def loop():
            try:
                while not stop.is_set():
                    work()
            except BaseException as exc:  # noqa: BLE001 - reported by the parent
                problems.append(f"{type(exc).__name__}: {exc}")
        return threading.Thread(target=loop, daemon=True)

    def look_up_and_read(i):
        c.catalog.invalidate(f"read_{i}")
        spec = PivotSpec(table=f"read_{i}", rows=["g"], limit=GROUPS, measures=[Measure(field="v", agg="sum", alias="s")])
        got = c.run_pivot(spec, force_refresh=True)["s"].to_pylist()
        assert got == [(i + 1) * ROWS // GROUPS] * GROUPS, got

    def edit(i):
        for n in range(EDITS):
            asyncio.run(c.update_records(f"edit_{i}", [{"key_columns": {"id": n}, "updates": {"v": 5}}]))

    background = [until_stopped(lambda i=i: look_up_and_read(i)) for i in range(TABLES)]
    if other == "loads":
        background.append(until_stopped(lambda: c.load_data_from_arrow("loaded", arrow(9))))
    for thread in background:
        thread.start()
    with ThreadPoolExecutor(TABLES) as pool:
        list(pool.map(edit, range(TABLES)))
    stop.set()
    for thread in background:
        thread.join()
    assert not problems, problems[:3]
    for i in range(TABLES):  # every committed edit is there, and the connection still works
        assert c.con.raw_sql(f"SELECT sum(v) FROM edit_{i}").fetchone() == (5 * EDITS,)
    print("finished")


main(sys.argv[1])
