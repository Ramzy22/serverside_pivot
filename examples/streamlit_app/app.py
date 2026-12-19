"""Entry point of the hosted Streamlit demo: ``streamlit run examples/streamlit_app/app.py``."""

import streamlit as st

from streamlit_serverside_pivot import pivot_routes

app = st.App("dashboard.py", routes=pivot_routes())
