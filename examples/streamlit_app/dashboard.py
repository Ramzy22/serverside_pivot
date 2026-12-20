"""One million New York taxi trips in a pivot that Streamlit serves itself."""

from pathlib import Path

import duckdb
import streamlit as st
from questions import QUESTIONS

from pivot_engine import create_tanstack_adapter
from streamlit_serverside_pivot import st_serverside_pivot

DATA = Path(__file__).with_name("nyc_taxi.parquet")
REPOSITORY = "https://github.com/Ramzy22/serverside_pivot"


@st.cache_resource(show_spinner="Loading one million taxi trips…")
def get_adapter():
    trips = duckdb.sql(f"""
        SELECT *, 1 AS trips, miles * 60 / minutes AS mph,
            -- Only card tips are recorded, so the tip rate ignores other trips.
            CASE payment WHEN 'Card' THEN tip / fare END AS tip_rate,
            CASE payment WHEN 'Card' THEN fare ELSE 0 END AS card_fare
        FROM '{DATA.as_posix()}'
    """).to_arrow_table()
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.load_data(trips, "trips")
    return adapter


st.set_page_config(page_title="serverside-pivot demo", page_icon="🚕", layout="wide")
st.html("<style>.stMainBlockContainer { padding-top: 3.5rem; padding-bottom: 2rem; }</style>")

title, links = st.columns([3, 2], vertical_alignment="bottom")
title.title("Ask a million taxi rides", anchor=False)
links.markdown(
    f":material/code: [GitHub]({REPOSITORY}) &emsp; :material/package_2: "
    "[PyPI](https://pypi.org/project/serverside-pivot/) &emsp; "
    f":material/description: [This page's source]({REPOSITORY}/tree/master/examples/streamlit_app)",
    text_alignment="right",
)

st.markdown(
    "**serverside-pivot** puts a full pivot table in a Streamlit app. All the rows stay on the server, "
    "and your browser only receives the cells on screen: a few kilobytes per view."
)

name = st.pills(
    "Pick a question", list(QUESTIONS), default=next(iter(QUESTIONS)),
    required=True, label_visibility="collapsed", key="question",
)
question = QUESTIONS[name]
st.markdown(question["hint"])

st_serverside_pivot(
    get_adapter(),
    "trips",
    key=f"taxi-{question['slug']}",
    defaultTheme="dark" if st.context.theme.type == "dark" else "light",
    **question["pivot"],
)

st.caption(
    "A random sample of one million yellow cab trips from September 2026. "
    "Source: [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)."
)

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
    adapter.load_data(pd.read_csv("trips.csv"), "trips")
    return adapter

st_serverside_pivot(
    get_adapter(), "trips", key="trips",
    row_fields=["pickup_borough", "pickup_zone"],
    col_fields=["weekday"],
    val_configs=[{"field": "total", "agg": "avg"}],
)
""")
