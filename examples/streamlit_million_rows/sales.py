"""Generate one million synthetic orders locally. No files or credentials needed."""
import duckdb
from pivot_engine import create_tanstack_adapter

ROWS = ["region", "product"]
COLUMNS = ["quarter"]
VALUES = [{"field": "revenue", "agg": "sum", "label": "Revenue", "format": "currency"}]
EXPANDED = {r: True for r in ("Europe", "Americas", "Asia Pacific", "Africa")}


def sales_data(row_count=1_000_000):
    with duckdb.connect() as db:
        return db.execute("""
            SELECT
                ['Europe', 'Americas', 'Asia Pacific', 'Africa'][1 + i % 4] AS region,
                ['Software', 'Services', 'Hardware'][1 + (i // 4) % 3] AS product,
                'Q' || (1 + (i // 12) % 4) AS quarter,
                ['Direct', 'Partner'][1 + (i // 48) % 2] AS channel,
                'Account ' || lpad(((i // 96) % 5000)::VARCHAR, 4, '0') AS account,
                (10 + hash(i, 42) % 991)::BIGINT AS revenue
            FROM range(?) AS orders(i)
        """, [row_count]).to_arrow_table()


def make_adapter(rows):
    adapter = create_tanstack_adapter(":memory:launch_orders")
    adapter.load_data(rows, "orders")
    return adapter
