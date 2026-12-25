"""Run in the same directory as sales.py and dashboard.py."""
import streamlit as st
import duckdb
from streamlit_pivot import st_pivot_table
from sales import sales_data

st.set_page_config(page_title="Streamlit Pivot | Orders", layout="wide")


@st.cache_resource
def input_data():
    # Aggregate at the finest grain required by the two views.
    data = sales_data()
    with duckdb.connect() as db:
        db.register("orders", data)
        return db.execute("""
            SELECT region, product, quarter, channel, CAST(sum(revenue) AS BIGINT) AS revenue
            FROM orders GROUP BY region, product, quarter, channel
        """).to_arrow_table()


st.title("Revenue from one million orders")
source = input_data()
st.caption(f"{source.num_rows} pre-aggregated combinations. Add channel after quarter in Columns.")
st_pivot_table(source, rows=["region", "product"], columns=["quarter"],
               values=["revenue"], aggregation="sum", row_layout="hierarchy",
               show_totals=True, show_subtotals=True, key="orders")
