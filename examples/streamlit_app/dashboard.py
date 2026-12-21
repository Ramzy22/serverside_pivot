"""The landing page of serverside-pivot: three analytics workspaces over a million rows each."""

from concurrent.futures import ThreadPoolExecutor

import duckdb
import streamlit as st
from showcases import MACROS, SHOWCASES

from pivot_engine import create_tanstack_adapter
from streamlit_serverside_pivot import st_serverside_pivot

REPOSITORY = "https://github.com/Ramzy22/serverside_pivot"
PYPI = "https://pypi.org/project/serverside-pivot/"

FEATURES = [
    ("database", "Runs in your database",
     "DuckDB, Snowflake, BigQuery, PostgreSQL, ClickHouse, Databricks and more do the grouping. "
     "The browser receives the cells on screen, never the table."),
    ("speed", "Faster than AG Grid SSRM",
     f"Won all 63 scenarios of [our benchmark]({REPOSITORY}/blob/master/docs/BENCHMARK.md) "
     "at 200k, 1M and 10M rows, up to 29× faster, with identical results."),
    ("bolt", "Live updates",
     "Push rows with `push_stream_changes`: open pivots update over SSE and flash the cells that changed. "
     "Visitors can pause or freeze them."),
    ("bar_chart", "Charts that follow the pivot",
     "More than 20 chart types dock beside the table and redraw as it is pivoted, "
     "with sparklines and data bars in its cells."),
    ("drag_pan", "Pivot by drag and drop",
     "Fields, filters, sorting, formulas, themes and Excel exports all live in the pivot. "
     "None of them reruns your script."),
    ("shield_person", "Safe for many users",
     "Each Streamlit session gets its own access grant. "
     "Row-level security, query limits and cancellation keep one user from slowing the others."),
]

# Streamlit cannot switch themes from a script, so the light view restyles the
# page itself. The pivot draws in its own shadow DOM and keeps its own theme.
LIGHT_PAGE = """
.stApp, [data-testid="stHeader"] { background: #F8FAFC; color: #0F172A; }
.stApp :is(h1, h2, h3, p, li, code) { color: #0F172A; }
.stApp a, .stApp a p { color: #0E7490; }
[data-testid="stCaptionContainer"], [data-testid="stCaptionContainer"] p { color: #475569; }
[data-testid="stMetric"], [class*="st-key-feature-"] { background: #FFFFFF; }
[data-testid="stMetricLabel"] p { color: #475569; }
[data-testid="stMetricValue"] { color: #0F172A; }
[data-testid="stMetric"], [class*="st-key-feature-"] { border-color: #E2E8F0; }
.stApp hr { border-color: #E2E8F0; }
[data-testid="stButtonGroup"] button, a[data-testid="stBaseLinkButton-secondary"] {
    background: #FFFFFF; border-color: #CBD5E1; }
[data-testid="stButtonGroup"] button :is(p, [data-testid="stIconMaterial"]),
a[data-testid="stBaseLinkButton-secondary"] p { color: #0F172A; }
[data-testid="stButtonGroup"] p > span[style*="background-color"] {
    background-color: #FFE4E6 !important; color: #BE123C !important; }
[data-testid="stCode"] pre, [data-testid="stCode"] code { background: #F1F5F9; color: #0F172A; }
[data-testid="stMarkdownContainer"] :not(pre) > code { background: #E2E8F0; }
"""


def load(name):
    """Simulate a view's rows, load them into its pivot, and start its live updates if it has any."""
    view = SHOWCASES[name]
    period = view["period"]
    figures = ", ".join(sql for _, sql, _, _ in view["metrics"])
    database = duckdb.connect()
    database.execute(MACROS)
    rows = database.execute(view["sql"]).to_arrow_table()
    database.register("rows", rows)
    *_, before, last = [value for (value,) in database.execute(f"SELECT DISTINCT {period} FROM rows ORDER BY 1").fetchall()]
    # The headline figures add up the latest period, which live updates change.
    database.execute(f"CREATE TABLE latest AS SELECT * FROM rows WHERE {period} = ?", [last])
    previous = database.execute(f"SELECT {figures} FROM rows WHERE {period} = ?", [before]).fetchone()
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.load_data(rows, view["table"])
    keep_live = view["live"](adapter, view["table"], database) if "live" in view else None
    return adapter, rows.num_rows, database, previous, keep_live


@st.cache_resource(show_spinner=False)
def simulate():
    """Simulate every view once, in the background and in the order of the buttons."""
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="simulate")
    return {name: pool.submit(load, name) for name in SHOWCASES}


st.set_page_config(
    page_title="serverside-pivot: pivot a million rows in Streamlit", page_icon=":material/pivot_table_chart:",
    layout="wide",
)
st.html("""<style>
.stMainBlockContainer { max-width: 1920px; padding: 4.5rem 1.5rem 3rem; }
.st-key-hero h1 { font-size: 3rem; line-height: 1.15; padding: .4rem 0 .6rem; }
.st-key-hero [data-testid="stMarkdownContainer"] p { font-size: 1.1rem; line-height: 1.6; }
/* Bigger view buttons, so nobody misses the other views. */
[data-testid="stButtonGroup"] button { min-height: 3rem; padding: 0 1.6rem; }
[data-testid="stButtonGroup"] button p { font-size: 1.1rem; font-weight: 600; }
[data-testid="stButtonGroup"] button [data-testid="stIconMaterial"] { font-size: 1.4rem; }
.st-key-features h3 { font-size: 1.2rem; padding-bottom: .25rem; }
.st-key-features h3 [data-testid="stIconMaterial"] { font-size: 1.5rem; margin-right: .35rem; }
[class*="st-key-section-"] { padding-top: 2.5rem; }
/* The description wraps beside the buttons before it moves under them. */
.st-key-choice > :has(> [data-testid="stButtonGroup"]) { flex: 0 0 auto !important; }
.st-key-choice > :has(> [data-testid="stMarkdown"]) { flex: 1 1 18rem !important; min-width: 0 !important; }
</style>""")

# The chosen view is read before its buttons are drawn, so the page above them takes its colour.
name = st.session_state.get("view") or next(iter(SHOWCASES))
view = SHOWCASES[name]
accent = view["pivot"]["viewState"]["themeOverrides"]["primary"]
red, green, blue = (int(accent[place:place + 2], 16) for place in (1, 3, 5))
# Dark text on a bright accent, white text on a deep one.
on_accent = "#0F172A" if .299 * red + .587 * green + .114 * blue > 160 else "#FFFFFF"

with st.container(key="hero"):
    words, start = st.columns([3, 2], gap="large", vertical_alignment="bottom")
    words.markdown(
        ":blue-badge[:material/lock_open: Open source] :blue-badge[:material/balance: MIT license] "
        ":blue-badge[:material/widgets: Streamlit, Dash and React]"
    )
    words.title("Pivot a million rows in Streamlit", anchor=False)
    words.markdown(
        "**serverside-pivot** is a pivot table that leaves your data in DuckDB or your warehouse. "
        "Grouping, totals, sorting and filters run there, and the browser receives only the cells on screen, "
        "so scrolling, opening groups and pivoting never rerun your script."
    )
    start.code('pip install "serverside-pivot[streamlit]"', language="bash")
    with start.container(horizontal=True):
        st.link_button("Star on GitHub", REPOSITORY, icon=":material/star:", type="primary")
        st.link_button("Read the docs", f"{REPOSITORY}#readme", icon=":material/menu_book:")
        st.link_button("PyPI", PYPI, icon=":material/package_2:")

# The view's description sits beside its buttons, so the pivot starts higher.
choice = st.container(horizontal=True, vertical_alignment="center", gap="medium", key="choice")
choice.segmented_control(
    "View", list(SHOWCASES), default=next(iter(SHOWCASES)), required=True, label_visibility="collapsed", key="view",
    format_func=lambda name: f"{SHOWCASES[name]['icon']} {name}"
    + (" :red-badge[:material/fiber_manual_record: Live]" if "live" in SHOWCASES[name] else ""),
)
with st.spinner("Simulating a million rows…"):
    adapter, row_count, database, previous, keep_live = simulate()[name].result()

# The chosen view's colour marks the page. Streamlit's own rules are more
# specific, and the button's attributes differ across Streamlit versions.
style = f"""
[data-testid="stButtonGroup"] button:is([aria-checked="true"], [kind$="Active"]) {{
    background-color: color-mix(in srgb, {accent} 14%, transparent) !important;
    border-color: {accent} !important; color: {accent} !important; }}
[data-testid="stButtonGroup"] button:is([aria-checked="true"], [kind$="Active"]) :is(p, [data-testid="stIconMaterial"]) {{
    color: {accent} !important; }}
a[data-testid="stBaseLinkButton-primary"] {{ background: {accent}; border-color: {accent}; }}
a[data-testid="stBaseLinkButton-primary"] :is(p, [data-testid="stIconMaterial"]) {{ color: {on_accent}; }}
.st-key-hero span[style*="background-color"] {{
    background-color: color-mix(in srgb, {accent} 16%, transparent) !important; color: {accent} !important; }}
.st-key-features [data-testid="stIconMaterial"] {{ color: {accent}; }}
"""
if view.get("light"):
    style += LIGHT_PAGE
st.html(f"<style>{style}</style>")

choice.markdown(f"{view['about']} All {row_count:,} rows stay on the server.")


def show_figures():
    """The view's headline figures: its latest period, against the one before."""
    if keep_live:
        keep_live()
    figures = ", ".join(sql for _, sql, _, _ in view["metrics"])
    with database.cursor() as cursor:
        latest = cursor.execute(f"SELECT {figures} FROM latest").fetchone()
    style = ""
    columns = st.container(key="figures").columns(4)
    for place, column, (label, _, form, scale), now, before in zip(range(1, 5), columns, view["metrics"], latest, previous):
        change = now - before
        size = f"{abs(change) * 100:.1f} pts" if "%" in form else form.format(abs(change) * scale)
        inverse = label == "Leavers"
        column.metric(
            label, form.format(now * scale), f"{'-' if change < 0 else '+'}{size} vs last {view['period']}",
            delta_color="inverse" if inverse else "normal", border=True,
        )
        if view.get("light"):
            good = (change >= 0) != inverse
            style += f"""
.st-key-figures [data-testid="stColumn"]:nth-child({place}) [data-testid="stMetricDelta"] {{
    background: {"#DCFCE7" if good else "#FFE4E6"}; }}
.st-key-figures [data-testid="stColumn"]:nth-child({place}) [data-testid="stMetricDelta"] :is(p, div, svg) {{
    color: {"#166534" if good else "#9F1239"}; }}
"""
    if style:
        st.html(f"<style>{style}</style>")


# Live figures are added up again every two seconds, as long as the page is open.
(st.fragment(show_figures, run_every=2) if keep_live else show_figures)()

st_serverside_pivot(adapter, view["table"], key=f"showcase-{view['table']}", **view["pivot"])
st.caption(
    "**Try it:** drag a field in the panel on the left to pivot, open a group with its arrow, or sort by a column. "
    "Every figure on this page is simulated."
)

with st.container(key="section-why"):
    st.header("Why serverside-pivot", anchor=False)
with st.container(key="features"):
    columns = [*st.columns(3), *st.columns(3)]
    for number, (column, (icon, title, text)) in enumerate(zip(columns, FEATURES)):
        with column.container(border=True, height="stretch", key=f"feature-{number}"):
            st.subheader(f":material/{icon}: {title}", anchor=False)
            st.markdown(text)

with st.container(key="section-start"):
    st.header("Add it to your app", anchor=False)
st.markdown("**1.** Install the package.")
st.code('pip install "serverside-pivot[streamlit]"', language="bash")
start, page = st.columns(2)
start.markdown("**2.** Serve the pivot's routes with your app, in `app.py`, and start it with `streamlit run app.py`.")
start.code("""
import streamlit as st
from streamlit_serverside_pivot import pivot_routes

app = st.App("dashboard.py", routes=pivot_routes())
""")
page.markdown("**3.** Show a pivot of your data, in `dashboard.py`.")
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

st.divider()
st.caption(
    f"serverside-pivot is open source under the MIT license, and works in Dash and React too. "
    f"[GitHub]({REPOSITORY}) · [PyPI]({PYPI}) · [This page's source]({REPOSITORY}/tree/master/examples/streamlit_app)"
)
