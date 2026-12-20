"""Three analytics workspaces over a million rows each, served by Streamlit itself."""

import duckdb
import streamlit as st
from showcases import MACROS, SHOWCASES

from pivot_engine import create_tanstack_adapter
from streamlit_serverside_pivot import st_serverside_pivot

REPOSITORY = "https://github.com/Ramzy22/serverside_pivot"


@st.cache_resource(show_spinner="Simulating a million rows…")
def load(name):
    """Return the view's adapter, its number of rows and its figures per period."""
    view = SHOWCASES[name]
    database = duckdb.connect()
    database.execute(MACROS)
    rows = database.execute(view["sql"]).to_arrow_table()
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.load_data(rows, view["table"])
    figures = ", ".join(sql for _, sql, _, _ in view["metrics"])
    history = database.execute(f"SELECT {figures} FROM rows GROUP BY {view['period']} ORDER BY {view['period']}")
    return adapter, rows.num_rows, list(zip(*history.fetchall()))


st.set_page_config(page_title="serverside-pivot for Streamlit", page_icon=":material/pivot_table_chart:", layout="wide")
st.html("<style>.stMainBlockContainer { max-width: 1680px; padding-top: 3.5rem; padding-bottom: 3rem; }</style>")

title, links = st.columns([3, 2], vertical_alignment="bottom")
title.title("Pivot a million rows in Streamlit", anchor=False)
links.markdown(
    f":material/code: [GitHub]({REPOSITORY}) &emsp; :material/package_2: "
    "[PyPI](https://pypi.org/project/serverside-pivot/) &emsp; "
    f":material/description: [This page's source]({REPOSITORY}/tree/master/examples/streamlit_app)",
    text_alignment="right",
)

# A row that wraps, so a narrow window never hides a view.
header = st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center")
name = header.segmented_control(
    "View", list(SHOWCASES), default=next(iter(SHOWCASES)), required=True, label_visibility="collapsed",
    format_func=lambda name: f"{SHOWCASES[name]['icon']} {name}", key="view",
)
view = SHOWCASES[name]
adapter, row_count, history = load(name)

header.markdown(
    f"{view['about']} All {row_count:,} rows stay on the server: your browser only receives the cells on screen.",
    width="content",
)
for column, (label, _, style, scale), values in zip(st.columns(4), view["metrics"], history):
    change = values[-1] - values[-2]
    size = f"{abs(change) * 100:.1f} pts" if "%" in style else style.format(abs(change) * scale)
    column.metric(
        label, style.format(values[-1] * scale), f"{'-' if change < 0 else '+'}{size} vs last {view['period']}",
        delta_color="inverse" if label == "Leavers" else "normal", border=True,
    )

st_serverside_pivot(adapter, view["table"], key=f"showcase-{view['table']}", **view["pivot"])

st.caption("Open a group with its arrow, drag a field from **Fields**, or sort by a column. All figures are simulated.")

st.subheader("Add it to your app", anchor=False)
st.code('pip install "serverside-pivot[streamlit]"', language="bash")
start, page = st.columns(2)
start.markdown("`app.py`, started with `streamlit run app.py`")
start.code("""
import streamlit as st
from streamlit_serverside_pivot import pivot_routes

app = st.App("dashboard.py", routes=pivot_routes())
""")
page.markdown("`dashboard.py`")
page.code("""
import pandas as pd
import streamlit as st
from pivot_engine import create_tanstack_adapter
from streamlit_serverside_pivot import st_serverside_pivot

@st.cache_resource
def get_adapter():
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.load_data(pd.read_csv("sales.csv"), "sales")
    return adapter

st_serverside_pivot(
    get_adapter(), "sales", key="sales",
    row_fields=["region", "product"],
    col_fields=["quarter"],
    val_configs=[{"field": "revenue", "agg": "sum"}],
)
""")
