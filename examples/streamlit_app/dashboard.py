"""A server-side pivot over the shared demo dataset, with no separate API server."""

import sys
from pathlib import Path

import streamlit as st

_ROOT = str(Path(__file__).resolve().parents[2])
if _ROOT not in sys.path:
    # Appended, so the installed packages win over this repository's sources.
    sys.path.append(_ROOT)

from examples.flagship_demo_data import DEMO_ROW_COUNT, get_demo_adapter, workspace_config
from streamlit_serverside_pivot import st_serverside_pivot

st.set_page_config(page_title="serverside-pivot", layout="wide")
st.title("serverside-pivot")
st.markdown(
    f"A pivot table over {DEMO_ROW_COUNT:,} rows held in DuckDB on the server. Scrolling, "
    "expanding and pivoting fetch only the visible cells and never rerun this script. "
    "[Source](https://github.com/Ramzy22/serverside_pivot/tree/master/examples/streamlit_app)"
)

st_serverside_pivot(
    adapter=st.cache_resource(get_demo_adapter)(),
    key="demo",
    **workspace_config("streamlit"),
)
