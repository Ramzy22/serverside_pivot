"""The landing page of serverside-pivot: three analytics workspaces over half a million rows each."""

import importlib
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import duckdb
import showcases
import streamlit as st

from pivot_engine import create_tanstack_adapter
from streamlit_serverside_pivot import st_serverside_pivot

# Streamlit Cloud updates the files of a running app, which keeps the modules it has imported.
if getattr(showcases, "LOADED", None) != Path(showcases.__file__).stat().st_mtime_ns:
    importlib.reload(showcases)
MACROS, SHOWCASES = showcases.MACROS, showcases.SHOWCASES

REPOSITORY = "https://github.com/Ramzy22/serverside_pivot"
WEBSITE = os.environ.get("PIVOT_SITE_URL", "https://ramzy22.github.io/serverside_pivot/")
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

# Neither view's page is pure white or black: cards, code and the pivot's
# frame are lighter surfaces with a border, so each stands apart from the page.
# The dark colours are also Streamlit's theme, in .streamlit/config.toml.
PALETTES = {
    "dark": {"surface": "#161D2A", "border": "#263043", "text": "#D8DEE9", "muted": "#94A3B8",
             "shadow": "0 1px 2px rgb(0 0 0 / .35)", "lift": "0 30px 60px -24px rgb(0 0 0 / .8)"},
    "light": {"surface": "#FBFCFD", "border": "#D3DBE5", "text": "#1E293B", "muted": "#5B6B80",
              "shadow": "0 1px 2px rgb(15 23 42 / .06)", "lift": "0 26px 50px -24px rgb(15 23 42 / .38)"},
}

# Streamlit cannot switch themes from a script, so the light view restyles the
# page itself. The pivot draws in its own shadow DOM and keeps its own theme.
LIGHT_PAGE = """
.stApp, [data-testid="stHeader"] { background: #E9EEF4; color: #1E293B; }
.stApp :is(h1, h2, h3, p, li, code) { color: #1E293B; }
.stApp a, .stApp a p { color: #0E7490; }
[data-testid="stCaptionContainer"], [data-testid="stCaptionContainer"] p, [data-testid="stMetricLabel"] p { color: #5B6B80; }
[data-testid="stMetricValue"] { color: #1E293B; }
[data-testid="stButtonGroup"] button, a[data-testid="stBaseLinkButton-secondary"] {
    background: #FBFCFD; border-color: #C5CFDB; }
[data-testid="stButtonGroup"] button :is(p, [data-testid="stIconMaterial"]),
a[data-testid="stBaseLinkButton-secondary"] p { color: #1E293B; }
[data-testid="stButtonGroup"] p > span[style*="background-color"] {
    background-color: #FFE4E6 !important; color: #BE123C !important; }
[data-testid="stCode"] pre, [data-testid="stCode"] code { background: #FBFCFD; color: #1E293B; }
[data-testid="stMarkdownContainer"] :not(pre) > code { background: #DDE4EC; }
"""


def load(name):
    """Simulate a view's rows, load them into its pivot, and start its live updates if it has any.

    Returns the adapter, the row count, the DuckDB database of the figures, the
    figures of the period before the latest, the function that keeps live updates
    coming, and the pivot's options.
    """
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
    pivot, keep_live = view["pivot"], None
    if "live" in view:
        keep_live, comparison = view["live"](adapter, view["table"], database, rows)
        pivot = {**pivot, "diffConfig": {**pivot["diffConfig"], **comparison}}
    return adapter, rows.num_rows, database, previous, keep_live, pivot


@st.cache_resource(show_spinner=False, max_entries=1)
def simulate(loaded):
    """Simulate every view once per version of ``showcases``, in the background and in the order of the buttons."""
    pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="simulate")
    return {name: pool.submit(load, name) for name in SHOWCASES}


st.set_page_config(
    page_title="serverside-pivot: pivot half a million rows in Streamlit", page_icon=":material/pivot_table_chart:",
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
/* The top row: the links to each section in its middle, what the library works with on its right. */
.st-key-top { display: grid !important; grid-template-columns: 1fr auto 1fr; align-items: center; }
.st-key-top > :has(.st-key-sections) { grid-column: 2; width: auto !important; }
.st-key-top > :has(.st-key-works-with) { grid-column: 3; justify-self: end; width: auto !important; }
.st-key-sections p { display: flex; flex-wrap: wrap; justify-content: center; gap: .75rem; }
.st-key-sections a { display: inline-flex; align-items: center; gap: .5rem; padding: .6rem 1.35rem;
    border-radius: 999px; font-size: 1.15rem; font-weight: 600; text-decoration: none; }
.st-key-sections a [data-testid="stIconMaterial"] { font-size: 1.4rem; }
.st-key-works-with p { font-size: .95rem; text-align: right; }
.st-key-works-with-start p { font-size: 1.4rem; line-height: 1.45; }
/* Where the row is too narrow for both, the links stay centred and the rest goes under them. */
@media (max-width: 1180px) {
    .st-key-top { grid-template-columns: 1fr; row-gap: .5rem; }
    .st-key-top > * { grid-column: 1 !important; justify-self: center !important; }
    .st-key-works-with p { text-align: center; }
}
/* The sections' places, below Streamlit's own header. */
:is(#demo, #why, #add-it) { scroll-margin-top: 5rem; }
.st-key-choice { position: relative; }
.st-key-choice > :has(#demo) { position: absolute; top: 0; left: 0; width: 0; }
[data-testid="stHeaderActionElements"] { display: none; }
@media (prefers-reduced-motion: no-preference) { html, [data-testid="stMain"] { scroll-behavior: smooth; } }
/* The description wraps beside the buttons before it moves under them. */
.st-key-choice > :has(> [data-testid="stButtonGroup"]) { flex: 0 0 auto !important; }
.st-key-choice > :has(> [data-testid="stMarkdown"]) { flex: 1 1 18rem !important; min-width: 0 !important; }
/* The website's button is the biggest on the page. */
.st-key-website a { min-height: 3.6rem; }
.stApp .st-key-website a p { font-size: 1.25rem; font-weight: 700; }
.stApp .st-key-website a [data-testid="stIconMaterial"] { font-size: 1.5rem; }
/* The script below takes no room. */
[data-testid="stElementContainer"]:has(#repository-link) { display: none; }
</style>""")
# Streamlit Community Cloud's GitHub icon, at the top right, opens this page's
# app.py. It opens the repository's front page instead, where the README is.
st.html(f"""<span id="repository-link"></span><script>
if (!window.repositoryLink) {{
    window.repositoryLink = true;
    window.addEventListener("click", (event) => {{
        if (!event.target.closest?.('[data-testid="stToolbar"] button[aria-label="source"]')) return;
        event.preventDefault();
        event.stopImmediatePropagation();
        window.open("{REPOSITORY}", "_blank", "noopener");
    }}, true);
}}
</script>""", unsafe_allow_javascript=True)

# The chosen view is read before its buttons are drawn, so the page above them takes its colour.
# The website links to a view with ?view=trading.
asked = st.query_params.get("view", "").lower()
first = next((name for name in SHOWCASES if name.lower() == asked), next(iter(SHOWCASES)))
name = st.session_state.get("view") or first
view = SHOWCASES[name]
accent = view["pivot"]["themeOverrides"]["primary"]
red, green, blue = (int(accent[place:place + 2], 16) for place in (1, 3, 5))
# Dark text on a bright accent, white text on a deep one.
on_accent = "#0F172A" if .299 * red + .587 * green + .114 * blue > 160 else "#FFFFFF"

with st.container(key="hero"):
    with st.container(horizontal=True, vertical_alignment="center", key="top"):
        st.container(key="sections").markdown(
            "[:material/table_chart: Demo](#demo) "
            "[:material/lightbulb: Why serverside-pivot](#why) "
            "[:material/code: Add it to your app](#add-it)"
        )
        st.container(key="works-with").markdown(
            "Works with **Streamlit**, **Dash**, **React** and **AG Grid**"
        )
    words, start = st.columns([3, 2], gap="large", vertical_alignment="bottom")
    words.title("Pivot half a million rows in Streamlit", anchor=False)
    words.markdown(
        "**serverside-pivot** is a pivot table that leaves your data in DuckDB or your warehouse. "
        "Grouping, totals, sorting and filters run there, and the browser receives only the cells on screen, "
        "so scrolling, opening groups and pivoting never rerun your script."
    )
    start.code('pip install "serverside-pivot[streamlit]"', language="bash")
    start.container(key="website").link_button(
        "Visit the website :material/arrow_outward:", WEBSITE, icon=":material/language:", width="stretch",
        help="The benchmark, connection code for each database and a quickstart for every host",
    )
    with start.container(horizontal=True):
        st.link_button("Star on GitHub", REPOSITORY, icon=":material/star:", type="primary")
        st.link_button("Read the docs", f"{REPOSITORY}#readme", icon=":material/menu_book:")
        st.link_button("PyPI", PYPI, icon=":material/package_2:")

# The view's description sits beside its buttons, so the pivot starts higher.
choice = st.container(horizontal=True, vertical_alignment="center", gap="medium", key="choice")
choice.html('<span id="demo"></span>')
choice.segmented_control(
    "View", list(SHOWCASES), default=first, required=True, label_visibility="collapsed", key="view",
    format_func=lambda name: f"{SHOWCASES[name]['icon']} {name}"
    + (" :red-badge[:material/fiber_manual_record: Live]" if "live" in SHOWCASES[name] else ""),
)
with st.spinner("Simulating half a million rows…"):
    adapter, row_count, database, previous, keep_live, pivot = simulate(showcases.LOADED)[name].result()

# The chosen view's colour marks the page. Streamlit's own rules are more
# specific, and the button's attributes differ across Streamlit versions.
style = f"""
[data-testid="stButtonGroup"] button:is([aria-checked="true"], [kind$="Active"]) {{
    background-color: color-mix(in srgb, {accent} 14%, transparent) !important;
    border-color: {accent} !important; color: {accent} !important; }}
[data-testid="stButtonGroup"] button:is([aria-checked="true"], [kind$="Active"]) :is(p, [data-testid="stIconMaterial"]) {{
    color: {accent} !important; }}
a[data-testid="stBaseLinkButton-primary"] {{ background: {accent}; border-color: {accent}; }}
.stApp .st-key-sections a:hover {{ border-color: {accent}; }}
.stApp .st-key-sections a:hover, .stApp .st-key-sections a:hover :is(p, span, [data-testid="stIconMaterial"]) {{
    color: {accent}; }}
a[data-testid="stBaseLinkButton-primary"] :is(p, [data-testid="stIconMaterial"]) {{ color: {on_accent}; }}
.st-key-features [data-testid="stIconMaterial"] {{ color: {accent}; }}
"""
colours = PALETTES["light" if view.get("light") else "dark"]
style += """
[data-testid="stMetric"], [class*="st-key-feature-"] {{
    background: {surface}; border: 1px solid {border}; box-shadow: {shadow}; }}
[data-testid="stCode"] pre {{ border: 1px solid {border}; }}
.stApp hr {{ border-color: {border}; }}
/* The pivot has a frame of its own, in the view's colour, apart from the rest of the page. */
.st-key-stage {{
    background: color-mix(in srgb, {accent} 5%, {surface}); border: 1px solid {border}; border-top: 3px solid {accent};
    border-radius: 1.1rem; padding: .6rem 1rem 1rem;
    box-shadow: {lift}, 0 0 0 1px color-mix(in srgb, {accent} 14%, transparent), 0 0 80px -36px {accent}; }}
.stApp .st-key-stage-head p {{ color: {muted}; }}
.stApp .st-key-sections a {{ background: {surface}; border: 1px solid {border}; box-shadow: {shadow}; }}
.stApp .st-key-sections a, .stApp .st-key-sections a :is(p, span, [data-testid="stIconMaterial"]) {{ color: {text}; }}
.stApp [class*="st-key-works-with"] p {{ color: {muted}; }}
.stApp [class*="st-key-works-with"] strong {{ color: {text}; }}
.stApp .st-key-stage-head :is(strong, [data-testid="stIconMaterial"]) {{ color: {text}; }}
.stApp .st-key-website a {{
    background: color-mix(in srgb, {accent} 16%, {surface}); border: 2px solid {accent}; box-shadow: {shadow}; }}
.stApp .st-key-website a:hover {{ background: color-mix(in srgb, {accent} 28%, {surface}); border-color: {accent}; }}
.stApp .st-key-website a p {{ color: {text}; }}
.stApp .st-key-website a [data-testid="stIconMaterial"] {{ color: {accent}; }}
""".format(accent=accent, **colours)
if view.get("light"):
    style += LIGHT_PAGE
st.html(f"<style>{style}</style>")

choice.markdown(view["about"])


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

with st.container(key="stage"):
    about, hint = st.container(key="stage-head").columns(2, vertical_alignment="center")
    about.markdown(f"{view['icon']} **{name}** &ensp;·&ensp; {row_count:,} rows, all on the server")
    hint.markdown(
        ":material/touch_app: "
        + view.get("hint", "Drag a field to pivot, open a group with its arrow, or sort by a column."),
        text_alignment="right",
    )
    st_serverside_pivot(adapter, view["table"], key=f"showcase-{view['table']}", **pivot)

with st.container(key="section-why"):
    st.header("Why serverside-pivot", anchor="why")
with st.container(key="features"):
    columns = [*st.columns(3), *st.columns(3)]
    for number, (column, (icon, title, text)) in enumerate(zip(columns, FEATURES)):
        with column.container(border=True, height="stretch", key=f"feature-{number}"):
            st.subheader(f":material/{icon}: {title}", anchor=False)
            st.markdown(text)

with st.container(key="section-start"):
    st.header("Add it to your app", anchor="add-it")
    st.container(key="works-with-start").markdown("Works with **Streamlit**, **Dash**, **React** and **AG Grid**.")
    st.caption(f"The steps below are for Streamlit. [The README]({REPOSITORY}#readme) shows the others.")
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
    "Every figure on this page is simulated. "
    f"[Website]({WEBSITE}) · [GitHub]({REPOSITORY}) · [PyPI]({PYPI}) · [This page's source]({REPOSITORY}/tree/master/examples/streamlit_app)"
)
