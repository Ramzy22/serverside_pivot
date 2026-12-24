import streamlit as st
from streamlit_serverside_pivot import st_serverside_pivot
from sales import COLUMNS, EXPANDED, ROWS, VALUES, make_adapter, sales_data

st.set_page_config(page_title="ServerSide Pivot | Orders", layout="wide")


@st.cache_resource
def orders():
    return make_adapter(sales_data())


st.title("Revenue from one million orders")
st.caption("Synthetic sales in USD · Add channel after quarter in Columns. Compare Direct and Partner.")
st_serverside_pivot(
    adapter=orders(),
    table="orders",
    row_fields=ROWS,
    col_fields=COLUMNS,
    val_configs=VALUES,
    availableFieldList=["region", "product", "quarter", "channel", "account", "revenue"],
    expanded=EXPANDED,
    showRowTotals=True,
    showColTotals=True,
    key="orders-pivot",
)
