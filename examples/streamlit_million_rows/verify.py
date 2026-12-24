"""Check the actual pivot runtime payload against SQL, without a web browser."""
from collections import defaultdict
from statistics import median
from time import perf_counter

import duckdb
from pivot_engine.runtime import PivotRequestContext, PivotRuntimeService, PivotViewState

from sales import COLUMNS, EXPANDED, ROWS, VALUES, make_adapter, sales_data


def reference(db, with_channel):
    # SQL ROLLUP produces leaf groups, regional subtotals and a grand-total row.
    extra = ", channel" if with_channel else ""
    rows = db.execute(f"""
        SELECT region, product, quarter{extra}, SUM(revenue)
        FROM orders
        GROUP BY ROLLUP(region, product), quarter{extra}
    """).fetchall()
    result = defaultdict(dict)
    for region, product, *cols, amount in rows:
        key = (region, product)
        result[key]["|".join(cols) + "_revenue_sum"] = amount
    for values in result.values():
        values["__RowTotal__revenue_sum"] = sum(values.values())
    return dict(result)


def query(service, state, seq, epoch, start=0, end=80):
    context = PivotRequestContext.from_frontend(
        table="orders", trigger_prop="pivot.runtimeRequest",
        viewport={"start": start, "end": end, "window_seq": seq, "state_epoch": epoch,
                  "session_id": "validation", "client_instance": "local",
                  "intent": "structural" if seq in (1, 7, 13) else "viewport",
                  "include_grand_total": True},
    )
    begin = perf_counter()
    reply = service.process(state, context)
    elapsed = 1000 * (perf_counter() - begin)
    if reply.error_code or not reply.data:
        raise RuntimeError((reply.status, reply.error_code, reply.message))
    return reply.data, elapsed


def check(rows, expected):
    result = {}
    for row in rows:
        key = (row.get("region"), row.get("product"))
        assert key not in result, ("Duplicate row", key)
        assert bool(row.get("_isTotal")) == (key == (None, None)), key
        result[key] = {k: v for k, v in row.items() if k.endswith("_revenue_sum")}
    assert result.keys() == expected.keys(), result.keys() ^ expected.keys()
    for key, values in expected.items():
        assert result[key] == values, (key, result[key], values)
    return result[(None, None)]["__RowTotal__revenue_sum"]


def verify_layouts(service, db):
    totals = []
    seq = 0
    for epoch, fields in enumerate((COLUMNS, COLUMNS + ["channel"]), start=1):
        expected = reference(db, len(fields) == 2)
        assert len(expected) == 17
        assert all(len(x) == 4 * len(fields) + 1 for x in expected.values())
        state = PivotViewState(
            row_fields=ROWS, col_fields=fields, val_configs=VALUES,
            expanded=EXPANDED, show_row_totals=True, show_col_totals=True,
        )
        times = []
        for _ in range(6):
            seq += 1
            rows, elapsed = query(service, state, seq, epoch)
            total = check(rows, expected)
            totals.append(total)
            times.append(elapsed)
        label = "cold" if epoch == 1 else "first after layout change"
        print(f"{fields}: {sum(map(len, expected.values()))} values verified, total {total:,}. "
              f"{label} {times[0]:.1f} ms, warm median (5) {median(times[1:]):.1f} ms.")
    assert len(set(totals)) == 1


def verify_accounts(service, db):
    expected = dict(db.execute("SELECT account, sum(revenue) FROM orders GROUP BY account").fetchall())
    assert len(expected) == 5000
    state = PivotViewState(row_fields=["account"], col_fields=[], val_configs=VALUES,
                           expanded={}, show_row_totals=False, show_col_totals=False)
    actual = {}
    for seq, start in enumerate(range(0, len(expected), 200), 13):
        # The runtime viewport uses an inclusive end row.
        rows, _ = query(service, state, seq, 3, start, start + 199)
        assert len(rows) == 200, (start, len(rows))
        for row in rows:
            key = row["account"]
            assert key not in actual, ("Duplicate account", key)
            actual[key] = row["revenue_sum"]
    assert actual == expected, (len(actual), len(expected))
    print("5,000 account totals match SQL across 25 windows.")


def main():
    if not __debug__:
        raise RuntimeError("Run without -O so assertions are enabled.")
    rows = sales_data()
    assert rows.num_rows == 1_000_000
    adapter = make_adapter(rows)
    try:
        service = PivotRuntimeService(adapter_getter=lambda: adapter)
        with duckdb.connect() as db:
            db.register("orders", rows)
            verify_layouts(service, db)
            verify_accounts(service, db)
    finally:
        adapter.controller.close()


if __name__ == "__main__":
    main()
