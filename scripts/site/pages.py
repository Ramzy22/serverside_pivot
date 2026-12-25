"""Every page of the website: its address, search title, description and body.

Bodies may use {{ROOT}}, {{GH}} and {{BLOB}}. Figures come from visuals.load_figures and
visuals.load_benchmark, code from samples.py, and signatures from api.py.
"""
from __future__ import annotations

import html
import json
import os
from statistics import median
from dataclasses import dataclass

import samples as s
from api import REFERENCE, signature, version
from parts import (GH, SITE_URL, STREAMLIT_DEMO, code, command, figure_gif, install_box, live, logo, tabs)
from visuals import PALETTES, connect, load_benchmark, load_figures

esc = html.escape
F = load_figures()
BENCH = load_benchmark()


@dataclass
class Page:
    path: str          # "" for the home page, otherwise "streamlit/"
    title: str         # at most 65 characters, for search results
    desc: str          # 70 to 170 characters
    name: str          # in breadcrumbs and llms.txt
    h1: str
    lede: str
    body: str
    actions: str = ""
    card: str = ""     # the social card's headline, by default the h1
    offer: str = ""    # on the social card, one line instead of the benchmark figures


def btn(href: str, label: str, kind: str = "red") -> str:
    return f'<a class="btn {kind}" href="{href}">{label}</a>'


def band(title: str, lede: str, body: str, id: str = "") -> str:
    lede = f'<p class="lede">{lede}</p>' if lede else ""
    return (f'<section class="band"{f" id={chr(34)}{id}{chr(34)}" if id else ""}><div class="wrap">'
            f'<div class="head"><h2>{title}</h2>{lede}</div>{body}</div></section>')


def steps(items: list[tuple[str, str, str]]) -> str:
    return '<div class="steps">' + "".join(
        f'<div><div><h3>{t}</h3><p>{p}</p></div><div>{c}</div></div>' for t, p, c in items) + "</div>"


def grid(items: list[tuple[str, str]], cls: str = "more") -> str:
    return f'<div class="{cls}">' + "".join(f"<div><h3>{t}</h3><p>{d}</p></div>" for t, d in items) + "</div>"


def table(head: list[str], rows: list[list[str]], cls: str = "") -> str:
    return (f'<div class="scroll {cls}" tabindex="0" role="region" aria-label="Table"><table><thead><tr>'
            + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>"
            + "".join("<tr>" + "".join(f"<{'th' if i == 0 else 'td'}>{c}</{'th' if i == 0 else 'td'}>" for i, c in enumerate(r)) + "</tr>" for r in rows)
            + "</tbody></table></div>")


def end(title: str, *actions: str) -> str:
    return f'<section class="end"><div class="wrap"><h2>{title}</h2><div class="act">{"".join(actions)}</div></div></section>'


def links(items: list[tuple[str, str, str]]) -> str:
    return '<div class="list">' + "".join(f'<a href="{h}"><b>{t}</b><span>{d}</span></a>' for h, t, d in items) + "</div>"


DEMO_BAND = lambda name, title, lede, cap, after="": band(  # noqa: E731
    title, lede, live(name) + f'<p class="cap">{cap}</p>{after}', "demo")

MEDIAN = median(r[t][0] / r[t][1] for b in BENCH.values() for r in b["rows"] for t in ("200k", "1M", "10M"))
FIGURES = f'''<section class="figs" aria-label="Benchmark results"><div class="wrap">
<div class="fig"><b>10M</b><span>rows in the largest v0.1.0 test</span></div>
<div class="fig hot"><b>{MEDIAN:.1f}×</b><span>median speedup across 63 interactive tests</span></div>
<div class="fig"><b>{F["best"]}</b><span>peak speedup sorting 256 periods by one pivot cell</span></div>
<div class="fig"><b>{F["cells"]}</b><span>result cells checked with zero mismatches</span></div>
<p class="method">ServerSide Pivot v0.1.0 vs. a DuckDB datasource for AG Grid SSRM · 29 November 2026. Some cold starts were slower. <a href="{{{{ROOT}}}}benchmarks/#cold">See the methodology and cold starts</a>.</p>
</div></section>'''

CONNECT_CODE = ('<div class="dbcode"><div><h3>Pick yours and copy the code</h3><p class="note">Pass a connection address to <code>create_tanstack_adapter</code>, '
                'or hand it a table from an <a href="https://ibis-project.org/">Ibis</a> connection you already have.</p>'
                '<p class="note">Yours is not in the list? Any database with an Ibis backend connects the same way.</p></div><div>'
                '<div class="tablist" role="tablist" id="db-tabs" aria-label="Database">'
                + tabs("db", [f'<span id="{i}">{logo(i, 16)}{n}</span>' for i, n, _, _ in s.DB_TABS]) + "</div>"
                + "".join(f'<div role="tabpanel" id="p-db-{i}" aria-labelledby="t-db-{i}"{"" if i == 0 else " hidden"}><p class="note">{esc(note)}</p>{code(src)}</div>'
                          for i, (_, _, note, src) in enumerate(s.DB_TABS)) + "</div></div>")
DIAGRAM = ('<div class="dscroll" tabindex="0" role="region" aria-label="Diagram of supported databases and frontends">'
           + connect(PALETTES["inline"], inline=True) + '</div><ol class="mobile-flow"><li><b>Any database</b>Snowflake, BigQuery, PostgreSQL, Oracle, DuckDB or another Ibis backend</li><li><b>ServerSide Pivot</b>Your app checks access and runs queries in the database.</li><li><b>Any frontend</b>Streamlit, Dash, React or AG Grid shows the cells on screen.</li></ol>')

BENCH_CHART = f'''<div class="perf"><div>
<div class="big" id="bench-max">{F["best"]}</div>
<p class="bigl" id="bench-sum">peak speedup in 11 wide-table tests at 10M rows</p>
<div class="ctrl"><div role="group" aria-label="Rows"><button type="button" data-tier="200k" aria-pressed="false">200k</button><button type="button" data-tier="1M" aria-pressed="false">1M</button><button type="button" data-tier="10M" aria-pressed="true">10M</button></div>
<div role="group" aria-label="Workload"><button type="button" data-wl="hierarchy" aria-pressed="false">Hierarchy</button><button type="button" data-wl="wide" aria-pressed="true">Wide</button></div></div>
<p class="note" id="bench-desc"></p></div>
<div><div class="legend"><span><i style="background:var(--bar)"></i>AG Grid SSRM datasource</span><span><i style="background:var(--red)"></i>ServerSide Pivot</span><span>Median server time</span></div><div id="bench-rows"></div></div></div>
<script type="application/json" id="bench-data">{json.dumps(BENCH, ensure_ascii=False).replace("</", "<" + chr(92) + "/")}</script>'''

LIVE_STATES = '''<ol class="states" id="states"><li>Registering<span>The view subscribes</span></li><li>Capturing snapshot<span>at a known revision</span></li>
<li>Catching up<span>on changes made meanwhile</span></li><li>Atomic handoff<span>from snapshot to stream</span></li><li>Live<span>only changed cells arrive</span></li></ol>
<p class="resync">A viewer that falls too far behind is sent a fresh snapshot. Access is checked again while the stream runs, so a revoked user stops receiving data.</p>'''

SSRM_FLOW = '''<div class="flow"><div><b>AG Grid Enterprise</b><span>Your grid, unchanged</span></div>
<div><b>POST /v1/ssrm/{table}/rows</b><span>and /filter-values</span></div>
<div class="hl"><b>register_ssrm_api</b><span>Plans, authorizes and runs the query</span></div>
<div><b>Your database</b><span>DuckDB, Oracle or any Ibis backend</span></div></div>'''

WORKSPACE = [
    ("Views", "Pivot, parent-child tree, flat table, and report mode with custom period axes."),
    ("Large grids", "Row and column virtualization, prefetching, and cancellation of outdated requests."),
    ("Charts", "23 types in 11 families, from bar, waterfall and Sankey to 3D. Dock or float them beside the grid."),
    ("Formulas", "Calculated measures such as [revenue] - [cost], plus percent of row, column, parent and grand total."),
    ("Filter and drill", "Date, numeric and multi-select filters, and drill-through to source rows."),
    ("Exports", "CSV and XLSX downloads with progress and cancel. The clipboard carries TSV and HTML."),
    ("In cells", "Sparklines, data bars and color scales."),
    ("Themes", "11 built in, with --sp-* CSS variables for your own."),
    ("Saved views", "Layouts and reports persist across reloads."),
]

SHOW = [
    ("Expand and collapse", "demo_expand_collapse.gif", "Expand and collapse a hierarchy, with data bars in the columns.", "Bloomberg Black theme", "examples/demo_trader.py"),
    ("Build a chart", "demo_graph_creation.gif", "Build a chart from the toolbar and dock it next to the pivot.", "Dark theme", "examples/demo_saas.py"),
    ("Sparklines in cells", "demo_inline_cell_chart.gif", "Put sparklines in cells, then open the detail graph.", "Light theme", "examples/demo_hr.py"),
]
SHOWCASE = ('<div class="show"><div class="tablist" role="tablist" id="show-tabs" aria-label="Feature" aria-orientation="vertical">'
            + tabs("sh", [f"<b>{t}</b><span>{esc(d)}</span>" for t, _, d, _, _ in SHOW]) + "</div><div>"
            + "".join(figure_gif(i, *item) for i, item in enumerate(SHOW)) + "</div></div>")

RECORDING = ('<figure class="shot"><div class="frame"><img src="{{ROOT}}assets/demo_live_updates.gif" width="1280" height="640" loading="lazy" alt="A trading pivot receiving live profit and loss updates, with a PnL Explain panel for Equities on the right"></div>'
             '<figcaption>Live recording of <a href="{{BLOB}}examples/demo_trader.py">demo_trader.py</a></figcaption></figure>')

BROWSER_NOTE = "This is the React component with simulated data. It runs in this tab, with no server."

MODES = f'''<div class="modes">
<div><h3>In the browser</h3><p>Nothing to host. Open a page and start exploring.</p>
<dl><dt>Engine</dt><dd>DuckDB-WASM, or a lighter in-memory engine under 1,000 rows</dd><dt>Best for</dt><dd>Files and small datasets</dd>
<dt>Server</dt><dd>None needed after the data has loaded</dd><dt>Access</dt><dd>Everyone who opens the page receives all its rows</dd></dl>
<div class="act">{btn("{{ROOT}}embed/file/", "Try your own file", "ink")}</div></div>
<div class="hl"><h3>On your server</h3><p>Built for big, shared data. Rows stay in your database.</p>
<dl><dt>Engine</dt><dd>DuckDB, Oracle, Snowflake, BigQuery and other databases</dd><dt>Best for</dt><dd>Shared data, up to billions of rows</dd>
<dt>Server</dt><dd>Your Dash, Streamlit or FastAPI app</dd><dt>Access</dt><dd>Row-level security for each user</dd></dl>
<div class="act">{btn(STREAMLIT_DEMO, "Try the server demo")}</div></div></div>'''
MODES_TITLE = "Start in the browser. Scale on your server."
MODES_LEDE = "The same pivot runs in both places. Hierarchies, totals, formulas, charts and exports work either way."
AUTO = ('<div class="scale" aria-label="Where a pivot runs, by row count"><div><b>Browser, in memory</b><span>under 1,000 rows</span></div>'
        '<div class="hl"><b>Browser, DuckDB-WASM</b><span>from 1,000 rows</span></div><div><b>Your server</b><span>over 50,000 rows</span></div></div>'
        '<div class="ticks"><span>0</span><span>1,000</span><span>50,000</span></div>' + code(s.CLIENT)
        + '<p class="note">The split at 50,000 rows applies when you also pass a table or adapter. Data passed on its own always runs in the browser. '
        'Force a mode with <code>"client"</code> or <code>"server"</code>, or move the limit with <code>client_row_threshold</code>.</p>')

EXAMPLES = [
    (STREAMLIT_DEMO + "?view=trading", "trading", "Trading and risk", "Live PnL by asset class, desk and instrument, with the change since you opened the page."),
    (STREAMLIT_DEMO + "?view=revenue", "sales", "Sales and margins", "Revenue, cost and a margin formula by segment and product, over eight quarters."),
    ("{{ROOT}}embed/cloud/", "cloud", "Cloud costs", "Warehouse spend by provider, service and month."),
    ("{{ROOT}}embed/file/", "", "Your own file", "Open a CSV, Excel or Parquet file. It stays in your browser."),
]
def run_button(key: str) -> str:
    return f'<button class="btn line run" type="button" data-run="run-{key}">Run it on your PC</button>'


def run_window(key: str, title: str, src: str, before: str = "") -> str:
    """The window behind a "Run it on your PC" button: install, code, start."""
    return (f'<dialog class="run-window" id="run-{key}" aria-labelledby="run-{key}-title"><div class="run-head">'
            f'<h2 id="run-{key}-title">{title} on your PC</h2><button class="run-close" type="button" aria-label="Close">×</button></div>'
            '<div class="run-body"><h3>1. Install</h3>' + command('pip install "serverside-pivot[dash]"')
            + f'<h3>2. Save this as app.py</h3>{before}' + code(src)
            + '<h3>3. Start it</h3>' + command("python app.py")
            + '<p class="note">Then open <a href="http://127.0.0.1:8050" target="_blank" rel="noopener">http://127.0.0.1:8050</a>. You need Python 3.10 or later.</p></div></dialog>')


RUN_WINDOWS = (run_window("trading", "Live trading", s.RUN_TRADING) + run_window("sales", "Sales and margins", s.RUN_SALES)
               + run_window("cloud", "Cloud costs", s.RUN_CLOUD)
               + run_window("file", "Your own file", s.RUN_FILE, "<p>Put your file in the same folder and write its name in the code.</p>"))
EXAMPLE_CARDS = '<div class="cards">' + "".join(
    f'<div><a class="card" href="{h}">' + (f'<img src="{{{{ROOT}}}}assets/posters/{p}.webp" width="1240" height="640" alt="{esc(t)} pivot table preview" loading="lazy">' if p
                                      else '<span class="drop"><svg width="40" height="40" viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round" stroke-linecap="round"><path d="M12 16V3m-5 5 5-5 5 5M4 15v5h16v-5"/></svg>Open a file in your browser<span>CSV · Excel · Parquet</span></span>')
    + f"<h3>{t}</h3><p>{d}</p></a>{run_button(p or 'file')}</div>" for h, p, t, d in EXAMPLES) + "</div>" + RUN_WINDOWS


def quick(install: str, *blocks: str) -> str:
    return command(install) + "".join(blocks)


COMPAT = '<div class="compat" aria-label="Supported integrations">' + "".join(
    f'<a href="{href}">{logo(icon, 20)}{label}</a>' for icon, label, href in [
        ("streamlit", "Streamlit", "streamlit/"), ("plotly", "Dash", "dash/"),
        ("react", "React", "react/"), ("grid", "AG Grid", "ag-grid/"),
        ("duckdb", "DuckDB", "guides/duckdb-pivot-table/"), ("snowflake", "Snowflake", "databases/#snowflake"),
        ("postgresql", "PostgreSQL", "databases/#postgresql")]) + "</div>"

DATABASE_GUIDE = Page(
    "databases/", "Connect a pivot table to any database | ServerSide Pivot",
    "Put a live pivot table on Snowflake, BigQuery, PostgreSQL, Oracle, DuckDB, Databricks or any other Ibis backend. One line of Python, and no data to move.",
    "Databases", "Connect any database, on any cloud",
    "Leave your data in Snowflake, BigQuery, Databricks or PostgreSQL. Bring only the answers to your app, with one line of Python.",
    actions=btn("#connect", "Get the code for yours") + btn(STREAMLIT_DEMO, "Try the live demo", "line"),
    body=band("Any database in. Any frontend out.", "", DIAGRAM, "databases")
    + band("One line, and you are connected", "", CONNECT_CODE, "connect")
    + band("Your data stays put", "Your database does the heavy work. Your users get the answer.", grid([
        ("Nothing to copy", "A pivot over a warehouse table runs in the warehouse. There is no extract to build or keep in sync."),
        ("Only what is on screen", "The browser receives the visible cells, even when the table holds billions of rows."),
        ("Your access rules", 'Each user sees only the rows you allow. <a href="{{ROOT}}enterprise/#security">Set row-level security</a>.'),
        ("The same pivot everywhere", "Change the connection and keep your app. Rows, columns, charts and formulas stay the same."),
        ("Files count too", "Load CSV, Excel and Parquet files, or pandas, Polars and Arrow data."),
        ("Ready for live data", 'Stream changes into open pivots from DuckDB. <a href="{{ROOT}}live-analytics/">See live analytics</a>.')]))
    + end("Put a pivot on your database", btn("#connect", "Get the code"), btn("{{ROOT}}guides/duckdb-pivot-table/", "Follow the DuckDB tutorial", "line")))

SWITCH = steps([
    ("Start with no server", "Give the pivot an array. It runs in the visitor's browser, so there is nothing to host.", code(s.QS_REACT_BROWSER, "tsx")),
    ("Move to your server", "Change the transport. The pivot, its layout and its options stay as they are.", code(s.QS_REACT, "tsx")),
    ("Or let Dash decide", "<code>auto</code> keeps small data in the browser and sends large data to your server.", AUTO)])
RUN_ANYWHERE = Page(
    "run-anywhere/", "Run a pivot table in the browser or on your server",
    "Start with a pivot table that runs entirely in the browser. When your data grows, move it to your own server and keep the same component.",
    "Run anywhere", "Start in the browser. Scale on your server.",
    "One pivot table that works with a small file or billions of rows. Begin with nothing to host, and keep the same component when you grow.",
    actions=btn("#demo", "Try it here") + btn("#switch", "See the code", "line"),
    body=DEMO_BAND("sales", "This one runs in your browser", "20,000 orders, and no server behind them. Drag Region into Rows, or open Charts.", BROWSER_NOTE)
    + band("Pick what fits today", "You can change your mind later. Hierarchies, totals, formulas, charts and exports work in both.", MODES, "compare")
    + band("Switch without rebuilding", "", SWITCH, "switch")
    + end("Run it on your own data", btn("{{ROOT}}embed/file/", "Open a file"), btn("{{ROOT}}databases/", "Connect any database", "line")))


FAQ = '<div class="faq">' + "".join(
    f'<details><summary>{question}</summary><p>{answer}</p></details>' for question, answer in [
        ("Can I use ServerSide Pivot commercially?", 'Yes. The <a href="{{BLOB}}LICENSE">MIT license</a> allows commercial use. Include the copyright and license notice when you distribute the software.'),
        ("Do I need AG Grid Enterprise?", 'The included pivot workspace runs independently. If you connect the backend to AG Grid’s Server-Side Row Model, you need AG Grid Enterprise. <a href="{{ROOT}}compare/ag-grid/">Compare the two options</a>.'),
        ("How do I build an interactive pivot table in Python?", 'Start with the <a href="{{ROOT}}dash/#start">Dash example</a> or the <a href="{{ROOT}}streamlit/#start">Streamlit guide</a>. Set the row and column fields, then choose a measure such as the sum of revenue.'),
        ("How does this compare with pandas.pivot_table?", 'pandas returns an aggregated DataFrame. ServerSide Pivot adds a grid where users can change fields, expand groups and drill into rows. You can <a href="{{ROOT}}databases/#db-tabs">load a DataFrame</a> or query an existing database.'),
        ("Does Streamlit rerun my script on every scroll?", 'Scrolling and expanding groups send requests directly to the pivot API. You can opt into script reruns for view changes. <a href="{{ROOT}}streamlit/">See the Streamlit integration</a>.'),
        ("What happens with 10 million rows?", 'With 10 million synthetic orders in memory, the first server-side pivot took 338 ms in our single-user DuckDB test. Adding Channel took 450 ms. These medians exclude loading, network and rendering. <a href="{{ROOT}}benchmarks/#orders-10m">Reproduce both layouts</a>.'),
        ("Where does my data go?", 'The <a href="{{ROOT}}embed/file/">file view</a> processes your file in the browser. With a self-hosted backend, your server queries the database and sends results to the viewer. <a href="{{ROOT}}enterprise/">Set row-level access rules</a> for shared data.'),
        ("Can I stream live updates?", 'Yes. A pivot can start from a snapshot and receive changed cells as data arrives. <a href="{{ROOT}}live-analytics/">See how live updates work</a>.'),
    ]) + '</div>'

# The previews link directly to the corresponding live demo views.
PREVIEW_LABELS = ["Trading", "Revenue", "People"]
PREVIEW_ICONS = [
    "M2 15l6-6 5 5 9-10m-7 0h7v7",
    "M4 20v-7m7 7V4m7 16V9",
    "M16 20v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2M9 10a4 4 0 1 0 0-8 4 4 0 0 0 0 8M22 20v-2a4 4 0 0 0-3-3.9M16 2.1a4 4 0 0 1 0 7.8",
]
PREVIEW_TABS = tabs("preview", [
    f'<svg width="17" height="17" viewBox="0 0 24 24" aria-hidden="true"><path d="{icon}"/></svg>{label}'
    for icon, label in zip(PREVIEW_ICONS, PREVIEW_LABELS)
])
# Photographs of the Streamlit demo, taken by recording/views.mjs. The page turns light with the light one.
PREVIEW_VIEWS = [("revenue", "Revenue", "Two years of subscription revenue, by segment, product and region.", ""),
                 ("people", "People", "Five years of staff, by department, team and level.", " data-light")]
PREVIEW_IMAGES = "".join(
    f'<div role="tabpanel" id="p-preview-{i}" aria-labelledby="t-preview-{i}" hidden>'
    f'<a class="sample" href="{STREAMLIT_DEMO}?view={key}" aria-label="Open {label} in the live demo"{light}>'
    f'<img data-src="assets/posters/{key}.webp" width="1512" height="760" alt="{esc(desc)}"></a></div>'
    for i, (key, label, desc, light) in enumerate(PREVIEW_VIEWS, start=1)
)

HOME = Page(
    "", "Open-Source Pivot Tables for Python & React | ServerSide Pivot",
    "Put a live pivot table on any database, from thousands to billions of rows. Open source, for Streamlit, Dash, React and AG Grid.",
    "Home", "", "", card="Pivot 1 billion+ rows. Any database. Any cloud.",
    body=f'''<section class="hero home"><div class="wrap">
<div class="pitch"><canvas class="wave"></canvas><canvas class="wave"></canvas>
<p class="license">Open source <span>·</span> MIT licensed</p>
<h1 aria-label="Pivot 1 billion+ rows. Any database. Any cloud."><span class="scale-line" aria-hidden="true">Pivot <span class="reel"><span class="strip"><span>1 million rows.</span><span>10 million rows.</span><span>50 million rows.</span><span>100 million rows.</span><span>500 million rows.</span><span>1 billion<i>+</i> rows.</span></span></span></span> <span class="tagline">Any database. Any cloud.</span></h1>
<p class="sub">Leave your data in the cloud. Bring the answers to your app, in Streamlit, Dash, React or AG&nbsp;Grid.</p>
<div class="act"><a href="{STREAMLIT_DEMO}" class="btn red">Try the live demo <svg width="18" height="18" viewBox="0 0 24 24" aria-hidden="true"><path d="M4 12h16m-6-6 6 6-6 6"/></svg></a>{btn("docs/#start", "Get started", "line")}</div>
</div>
<figure class="shot"><canvas class="wave"></canvas><canvas class="wave"></canvas>
<div class="showcase">
<div class="preview-bar">
<div class="preview-tabs" role="tablist" aria-label="Preview a use case" hidden>{PREVIEW_TABS}</div>
<a class="launch" aria-label="Open trading in the live demo" href="{STREAMLIT_DEMO}?view=trading">Open demo <span>↗</span></a>
</div>
<div class="frame">
<div role="tabpanel" id="p-preview-0" aria-labelledby="t-preview-0">
<video width="1280" height="640" autoplay muted loop playsinline controls preload="auto" poster="assets/pivot-demo.webp" aria-label="Trading pivot with live profit and loss by asset class and an explanation of changes in equities">
<source src="assets/pivot-demo.webm" type="video/webm"><source src="assets/pivot-demo.mp4" type="video/mp4"></video></div>
{PREVIEW_IMAGES}</div></div>
<figcaption><span class="sample-caption">Trading desk · Live profit and loss by asset class</span>
<span class="media-tools" hidden><button type="button" id="play">Play</button><button type="button" id="expand">Full screen</button></span></figcaption>
</figure>
{COMPAT}</div></section>
<section class="benefits four" aria-label="Product highlights"><div class="wrap">
<a href="databases/">
<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M4 6c0-4 16-4 16 0s-16 4-16 0v12c0 4 16 4 16 0V6M4 12c0 4 16 4 16 0"/></svg>
<h2>Connect any database</h2><p>Snowflake, BigQuery, PostgreSQL, Oracle and more. One line of Python, and no data to move.</p>
<span>Connect yours →</span></a>
<a href="run-anywhere/">
<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 19h18M5 15l5-5 4 3 6-8m-6 0h6v6"/></svg>
<h2>Start small, go huge</h2><p>Begin in the browser with a file. Move to your server when you reach billions of rows.</p>
<span>See how it scales →</span></a>
<a href="live-analytics/">
<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M2 12h5l3-9 4 18 3-9h5"/></svg>
<h2>Watch it change live</h2><p>Totals move as new data comes in, and you see what changed since the close.</p>
<span>See live analytics →</span></a>
<a href="enterprise/">
<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 2 4 5v6q0 7 8 11 8-4 8-11V5zM8.5 12l2.5 2.5 5-5"/></svg>
<h2>Safe to share</h2><p>Each person sees only their rows. It all runs on your own infrastructure.</p>
<span>See how access works →</span></a>
</div></section>
''')


STREAMLIT = Page(
    "streamlit/", "Streamlit pivot table over millions of rows | ServerSide Pivot",
    "Add an interactive pivot table to Streamlit. Queries run in DuckDB or your warehouse, so scrolling, expanding and pivoting do not rerun your script.",
    "Streamlit", "A Streamlit pivot table without the reruns",
    "Expanding a group, scrolling, sorting and pivoting go straight to your database. Your script reruns only if you ask for the view state with <code>on_view_state_change</code>.",
    actions=btn("#start", "Add it to your app") + btn(STREAMLIT_DEMO, "Open the Streamlit demo", "line") + btn("{{ROOT}}compare/streamlit-pivot/", "Compare with Streamlit Pivot", "line"),
    body=band("Add it to your app", "Two files. The pivot's API joins the Streamlit server, so there is no second server to run.", steps([
        ("Install", "Needs Streamlit 1.57 or later.", command('pip install "serverside-pivot[streamlit]"')),
        ("Create app.py", "It mounts the pivot's routes. Streamlit marks <code>st.App</code> as experimental.", code(s.QS_ST_APP)),
        ("Create dashboard.py", "This is your normal Streamlit script.", code(s.QS_ST_DASH)),
        ("Start it", "", command("streamlit run app.py"))]), "start")
    + band("Your app stays fast", "", grid([
        ("No reruns", "Scrolling and expanding do not rerun your script, so the rest of the page stays still."),
        ("No copy in the browser", "<code>st.dataframe</code> receives the table. This pivot receives the cells on screen."),
        ("One server", "The API is mounted on Streamlit itself, so one process and one port are enough."),
        ("Isolated sessions", "Each browser session can read and export only the tables its script rendered."),
        ("Live data", 'Rows you push with <code>push_stream_changes</code> appear in open pivots. See <a href="{{ROOT}}live-analytics/">live analytics</a>.'),
        ("Any database", 'DuckDB, Snowflake, BigQuery, PostgreSQL and more. <a href="{{ROOT}}databases/">See the connection code</a>.')]))
    + band("Before you share the app", "", '''<div class="prose"><ul>
<li>Everyone who can open the page sees the whole table. Give users different tables or databases to show them different rows.</li>
<li><code>":memory:"</code> adapters share one database, so name them apart, for example <code>":memory:team_a"</code>.</li>
<li>Call <code>st.session_state.clear()</code> when logging a user out.</li></ul></div>''')
    + end("Put a pivot in your Streamlit app", btn("#start", "Copy the code"), btn("{{ROOT}}benchmarks/", "See the benchmarks", "line")))

DASH = Page(
    "dash/", "Dash pivot table with server-side aggregation | ServerSide Pivot",
    "A pivot table component for Plotly Dash. Group, pivot, chart and export millions of rows from DuckDB, Snowflake, BigQuery and other databases.",
    "Dash", "Turn your Dash app into a live pivot on any database",
    "One component and one registration call. No callbacks and no SQL to write.",
    actions=btn("#start", "Add it to your app") + btn("{{BLOB}}examples", "Browse the Dash examples", "line"),
    body=band("Add it to your app", "", steps([
        ("Install", "", command('pip install "serverside-pivot[dash]"')),
        ("Write app.py", "Without <code>dev_unauthenticated=True</code>, reads are denied until you pass a dataset policy. Use it for local development only.", code(s.QS_DASH)),
        ("Run locally", "Open the address printed in your terminal. Expand Europe to see revenue by country and year.", command("python app.py")),
        ("Connect any database", "Replace the in-memory adapter with a connection URI.", code(s.THREE)),
        ("Set access rules", "Pass the policy as <code>runtime_dataset_authorizer</code>, together with <code>runtime_principal_getter</code>, to <code>register_pivot_app</code>.", code(s.RLS))]), "start")
    + band(MODES_TITLE, 'With <code>execution_mode="auto"</code>, the engine picks where each pivot runs.', AUTO, "browser")
    + band("Everything your analysts ask for", "All of it is included, and all of it is open source.", grid(WORKSPACE))
    + band("See it in Dash", "Recorded from the example apps in the repository.", SHOWCASE)
    + end("Put a pivot in your Dash app", btn("#start", "Copy the code"), btn("{{ROOT}}live-analytics/", "Make it live", "line")))

REACT = Page(
    "react/", "React pivot table, in the browser or server-side | ServerSide Pivot",
    "A React pivot table that runs on DuckDB-WASM in the browser or on your server. Charts, formulas, drill-through and Excel export included.",
    "React", "A React pivot table that grows with your data",
    "Start with an array and no backend. Move to billions of rows on your server and keep the same component.",
    actions=btn("#start", "Add it to your app") + btn(STREAMLIT_DEMO, "Open live demo", "line"),
    body=band("Add it to your app", "The npm name has an underscore. The PyPI name has a hyphen.", steps([
        ("Install", "", command("npm install serverside_pivot")),
        ("Run it in the browser", "No server needed. From 1,000 rows the engine uses DuckDB-WASM, which it loads from jsDelivr. Set <code>duckdbBundleUrl</code> to host it yourself.", code(s.QS_REACT_BROWSER, "tsx")),
        ("Or connect a server", 'The endpoint is a FastAPI app with <code>register_runtime_http_transport</code> (<code>pip install "serverside-pivot[api]"</code>). <a href="{{BLOB}}examples/flagship_runtime_server.py">This server</a> is a complete example.', code(s.QS_REACT, "tsx"))]), "start")
    + band(MODES_TITLE, "Use <code>ClientPivotTransport</code> for the browser and <code>HttpPivotTransport</code> for a server. The component stays the same.", MODES, "browser")
    + band("Everything is in the box", "", grid(WORKSPACE))
    + end("Put a pivot in your React app", btn("#start", "Copy the code"), btn("{{BLOB}}serverside_pivot/README.md", "Read the React guide", "line")))

AGGRID = Page(
    "ag-grid/", "AG Grid SSRM backend in Python | ServerSide Pivot",
    "A ready-made Python backend for AG Grid's Server-Side Row Model: grouping, pivot mode, sorting, Set Filters and paging on FastAPI, over your database.",
    "AG Grid backend", "Keep your AG Grid. Skip writing its backend.",
    "AG Grid's Server-Side Row Model defines the requests and leaves the server to you. <code>register_ssrm_api</code> is that server.",
    actions=btn("#start", "Connect your grid") + btn("{{BLOB}}docs/architecture/AG_GRID_SSRM.md", "Read the SSRM guide", "line"),
    body=band("Your grid stays. The hard part is done.", "Your grid and its licence stay as they are. Access rules apply before any query runs.", SSRM_FLOW
              + '<p class="note">The adapter is certified against AG Grid Enterprise 36.2, 36.3 and 37.0.</p>')
    + band("Connect your grid", "", steps([
        ("Install", "", command('pip install "serverside-pivot[api]"')),
        ("Register the routes", 'Supply your own user dependency and a <a href="{{ROOT}}enterprise/#security">dataset policy</a>. Access is denied by default.', code(s.SSRM_PY)),
        ("Point the grid at it", "Each row carries a stable <code>__ssrmId</code> and display labels in <code>__ssrmLabels</code>.", code(s.SSRM_JS, "js"))]), "start")
    + band("Every request, answered", "", grid([
        ("Grouping", "Any number of levels, with each branch paged on its own."), ("Pivot mode", "Up to 2,000 pivot members by default."),
        ("Sorting and filtering", "On groups, records and pivot cells."), ("Set Filter values", "From a second endpoint, with search and paging."),
        ("Exact values", "Decimals and very large integers arrive as text, so JavaScript does not round them."),
        ("Row-level security", "Each user's row filter is added on the server.")]))
    + band("Compared with an SSRM datasource", 'On the same DuckDB data, measured on the server. <a href="{{ROOT}}benchmarks/">Method and limits</a>.', BENCH_CHART, "performance")
    + band("Want it checked on your own requests?", "A fixed-price pilot runs three of them against SQL you trust.", links([
        ("{{ROOT}}ag-grid/pilot/", "AG Grid pilot, $1,500", "Three requests, one dataset, and a pass or fail result for each.")]))
    + end("Give your grid a backend", btn("#start", "Copy the code"), btn("{{ROOT}}compare/ag-grid/", "No AG Grid licence? Compare", "line")))

# The build fails while PILOT_CONTACT is unset, so the page cannot go online without an address.
PILOT_CONTACT = os.environ.get("PILOT_CONTACT", "{{PILOT_CONTACT}}")
PILOT = Page(
    "ag-grid/pilot/", "AG Grid SSRM pilot: three requests, checked | ServerSide Pivot",
    "A fixed-price $1,500 pilot for teams on AG Grid Enterprise: three of your Server-Side Row Model requests, answered from one dataset and compared with SQL.",
    "AG Grid pilot", "Does your AG Grid server return the right rows?",
    "Bring three requests that matter to you. We run them on ServerSide Pivot and compare every cell with SQL you trust. You keep your grid and your AG Grid licence.",
    offer="Three of your requests, compared cell by cell with SQL. $1,500, fixed.",
    actions=btn(PILOT_CONTACT, "Request a 20-minute call") + btn("{{ROOT}}ag-grid/", "Or connect it yourself, free", "line"),
    body=band("$1,500, fixed", "The engine is open source and free. The pilot pays for the work on your case.", '''<div class="two"><div class="prose"><h3>You get</h3><ul>
<li>Your three requests running against one read-only dataset.</li><li>A pass or fail result for each one, with the first cell that differs.</li>
<li>The integration code, which you can run yourself.</li><li>A short handover.</li></ul></div>
<div class="prose"><h3>Not included</h3><ul><li>Production rollout, hosting or monitoring.</li><li>An AG Grid Enterprise licence.</li>
<li>Ongoing support.</li><li>Changes to your grid beyond its datasource.</li></ul></div></div>''')
    + band("How it works", "", grid([
        ("1. A 20-minute call", "You describe the request that goes wrong or takes too long to build."),
        ("2. Three written cases", "You send the request bodies, the expected results and made-up rows, never real data. If a known limit rules a case out, you hear it before any invoice."),
        ("3. The result", "All three cases run in front of you, on your version of the grid.")]))
    + band("What one case looks like", "The request is the one your grid already sends. The SQL is the answer you expect. The report says whether they match.",
           '<div class="two"><div>' + code(s.PILOT_CASE, "json") + "</div><div>" + code(s.PILOT_SQL, "sql")
           + table(["Request", "Result", "Cells compared"], s.PILOT_REPORT) + "</div></div>", "case")
    + band("Good to know before the call", "", '''<ul class="facts"><li><b>AG Grid Enterprise 36.2 to 37.0</b><span>The adapter is tested on 36.2, 36.3 and 37.0. Tell us yours: another version needs a check first.</span></li>
<li><b>Sum, average, minimum, maximum and count</b><span>Custom aggregations, tree data and the Advanced Filter are not supported. Text, number, date and Set Filters are.</span></li>
<li><b>Up to 2,000 pivot members by default</b><span>A larger pivot is refused, never cut short.</span></li>
<li><b>DuckDB 1.5, Parquet or CSV</b><span>The adapter is tested on these. Another database needs a check first, and DuckDB 2 is not supported yet.</span></li>
<li><b>Python 3.10 to 3.12, on FastAPI</b><span>The backend runs in your infrastructure.</span></li></ul>''')
    + end("Bring the request that worries you", btn(PILOT_CONTACT, "Request a 20-minute call"), btn("{{BLOB}}docs/architecture/AG_GRID_SSRM.md", "Read the SSRM guide", "line")))

BENCHMARKS = Page(
    "benchmarks/", "Pivot benchmark at 10M rows vs an AG Grid SSRM datasource",
    f"63 server-side pivot scenarios at 200k, 1M and 10M rows, compared cell by cell with an AG Grid SSRM datasource. See the results, the method and the limits.",
    "Benchmarks", "Faster in 63 of 63 interactive tests",
    "Tested against an AG Grid SSRM datasource on the same DuckDB data, with every result checked. We also show <a href=\"#cold\">where it is slower</a>.",
    actions=btn("#results", "See the results") + btn("{{BLOB}}docs/BENCHMARK.md", "Read the full report", "line"),
    body=FIGURES + band("Results", "Median server time of 5 runs.", BENCH_CHART, "results")
    + band("Pivot 10 million orders in DuckDB", "In a separate single-user test, we grouped sales by region and product, then split each quarter into Direct and Partner. Both layouts returned 17 rows including totals.",
           table(["Columns", "First request", "Repeated view", "Values checked"], [
               ["Quarter", "338.3 ms", "1.5 ms", "85"],
               ["Quarter and channel", "449.7 ms", "1.4 ms", "153"]], "cmp")
           + '''<div class="prose"><p>Each of five fresh Python processes built both layouts in order. The first request for each layout is the median across those processes. The repeated view is the median of 25 requests that can reuse cached work. All 60 responses matched SQL.</p>
<p>We timed the server runtime on a Windows laptop with an Intel Core i7-11800H and 16 GB of RAM using ServerSide Pivot 0.4.8 and DuckDB 1.5.6. Generating synthetic orders took 3.82 seconds and loading the adapter took 0.57 seconds in separate median measurements. The table excludes both steps, network time and rendering.</p>
<p><a href="{{GH}}/tree/08f400a95daafc0c8757c2eb4a9d7fb41f251df4/examples/streamlit_million_rows">Reproduce the benchmark in Python</a> · <a href="{{GH}}/blob/08f400a95daafc0c8757c2eb4a9d7fb41f251df4/examples/streamlit_million_rows/benchmark-10m.json">Inspect all five runs</a></p></div>''', "orders-10m")
    + band("Tested at 100 million rows", "An earlier DuckDB server test, archived on 13 November 2026.", '''<div class="prose">
<p>An earlier version of the engine grouped, filtered and sorted a 100-million-row dataset on the server. Opening the hierarchy from a cold start took 5.69 seconds. A subsequent filter on the hierarchy took 1.39 seconds.</p>
<p>These timings cover server queries only. The homepage demos use smaller sample datasets. The v0.1.0 comparison above covers up to 10 million rows and uses a different test method.</p>
<p><a href="{{BLOB}}docs/performance-scaling-study-1m-10m-100m.md">Read the archived scaling study</a></p></div>''', "scale-100m")
    + band("What is compared, and what is not", "", '''<div class="prose">
<h3>Backends, not products</h3><p>AG Grid is a grid. Its Server-Side Row Model needs a backend, and the benchmark uses a native DuckDB datasource written for it. The timings say nothing about AG Grid's rendering.</p>
<h3>Version and machine</h3><p>Measured on version 0.1.0 on 29 November 2026, with DuckDB 1.4.3 on an Intel Core i7-11800H with 16 GB of memory. It has not been repeated on the current release yet.</p>
<h3>Caches</h3><p>Response caches are cleared before every run. Aggregates built by the first view are kept, as in normal use.</p>
<h3 id="cold">Where it is slower</h3><p>A scenario that starts with nothing built can be slower than the datasource. At 10M rows, the first scroll of the hierarchy takes 1,630.5 ms, against 280.7 ms. Loading the 10M-row hierarchy takes 5,735 ms, against 2,339 ms.</p>
<h3>Not measured yet</h3><p>p95 latency under load, memory use, HTTP and browser time, and comparisons with Perspective or pandas. The repository has <a href="{{BLOB}}scripts/performance/concurrent_reads.py">a concurrency test</a> that reports reads per second and p95 latency on your own machine.</p></div>''')
    + band("Why it is faster", "", '''<div class="why" style="margin-top:0"><div><p>SSRM asks for each open group separately, so N open groups mean N queries. This engine loads every open group at the same depth together: one query per level. It then reuses those results when you scroll, sort or reopen a group.</p></div>
<div><div class="note">12 open groups in a 3-level hierarchy, with SSRM: 12 queries</div><div class="qrow">''' + "<i></i>" * 12 + '''</div><div class="note">With ServerSide Pivot: 3 queries</div><div class="qrow sp"><i></i><i></i><i></i></div></div></div>''')
    + band("Run it yourself", "The run fails if any cell differs.", code("python scripts/benchmark_core_vs_aggrid.py --sizes 200000,1000000 --runs 5 --max-ratio 1.0", "bash")))

LIVE = Page(
    "live-analytics/", "Live pivot tables and real-time dashboards in Python",
    "Stream row changes into open pivot tables in Dash, Streamlit and React. Only changed cells are sent, compared live with a baseline such as the close.",
    "Live analytics", "See your numbers move the moment they change",
    "Send changes from Kafka, a database trigger or a CDC job. Every open pivot updates on its own.",
    actions=btn("#start", "Make a pivot live") + btn("#demo", "Watch it", "line"),
    body=DEMO_BAND("trading", "Watch it update", "Twelve positions change every second. Pause Live holds the screen still, and Split shows each change since you opened the page.", BROWSER_NOTE)
    + band("No change lost. None counted twice.", "", LIVE_STATES)
    + band("Make a pivot live", "", steps([
        ("In Python", "Turn on streaming, then push changes. Cell-level updates need a DuckDB table that the adapter owns.", code(s.LIVE)),
        ("In React, without a server", "The browser engine takes changed rows directly.", code(s.LIVE_REACT, "tsx"))]), "start")
    + band("See what moved, and why", "The full demo compares 50,000 positions with an end-of-day baseline. The panel on the right breaks the Equities change down by desk.",
           RECORDING)
    + band("Built for live desks", "", grid([
        ("SSE", "<code>/v1/runtime/stream</code> sends a snapshot, then changes, to React and other HTTP clients."),
        ("WebSocket", "<code>/ws/pivot/{connection_id}</code> sends row change events from the packaged API."),
        ("Change data capture", '<code>PivotCDCManager</code> takes pushed events or polls tables. See <a href="{{BLOB}}docs/operations/exact-cdc.md">exact CDC</a>.'),
        ("Pause Live", "Holds the screen still while changes queue."), ("Freeze Snapshot", "Pins a copy of the data so you can keep exploring it."),
        ("Baselines", "Show the change against a saved copy, such as the end-of-day close, and its main drivers.")]))
    + end("Build a live dashboard", btn("{{ROOT}}dash/", "Start in Dash"), btn("{{ROOT}}streamlit/", "Start in Streamlit"), btn("{{ROOT}}react/", "Start in React")))

ENTERPRISE = Page(
    "enterprise/", "Embedded analytics with row-level security | ServerSide Pivot",
    "Row-level security, limits per tenant, query cancellation, pooled connections and Redis workers for pivot tables inside your own application.",
    "Enterprise", "Analytics for every team. Each sees only its rows.",
    "Runs in your infrastructure, on any database, under your access rules. Open source, with no licence per user.",
    actions=btn("#security", "See the access rules") + btn("{{BLOB}}docs/OPERATIONS.md", "Read the operations guide", "line"),
    body=band("A fair share for every team", "Limits are on by default. Each one is an environment variable and applies per worker.", '''<div class="limits">
<div><b>10</b><span>queries at once per worker</span><code>PIVOT_<wbr>MAX_<wbr>CONCURRENT_<wbr>QUERIES</code></div><div><b>4</b><span>queries at once per tenant</span><code>PIVOT_<wbr>TENANT_<wbr>MAX_<wbr>CONCURRENT_<wbr>QUERIES</code></div>
<div><b>256 MiB</b><span>memory budget per tenant</span><code>PIVOT_<wbr>TENANT_<wbr>MAX_<wbr>BYTES</code></div><div><b>1</b><span>export at a time per tenant</span><code>PIVOT_<wbr>TENANT_<wbr>MAX_<wbr>CONCURRENT_<wbr>EXPORTS</code></div></div>''')
    + band("Private by default", "Reads are denied until you write a policy. The browser cannot change a row filter.", f'''<div class="two"><ul class="facts">
<li><b>Row-level security</b><span>Each user's row filter is added to queries, exports and live updates.</span></li>
<li><b>Your sign-in</b><span>The API takes your FastAPI user dependency, or a principal getter in Dash.</span></li>
<li><b>Cancelled work stops</b><span>When a newer view replaces a request, the running DuckDB or Oracle statement is interrupted.</span></li>
<li><b>Pooled reads</b><span>The DuckDB cursor pool and the Oracle session pool grow with the query limit.</span></li>
<li><b>More workers</b><span>Set <code>PIVOT_DISTRIBUTED_RUNTIME=1</code> and a Redis URL to share responses, request ordering and cache invalidation.</span></li></ul>
<div>{code(s.RLS)}</div></div>''', "security")
    + band("Numbers you can trust", "", grid([
        ("Against AG Grid", f"{F['cells']} result cells compared in the benchmark, with no mismatch."),
        ("In the browser", f"{F['cases']} browser test cases in the flagship certification."),
        ("In releases", 'The <a href="{{BLOB}}docs/semantics/CORRECTNESS_REPORT.md">correctness report</a> covers totals, precision and exports.')]))
    + band("Before you go live", "", links([
        ("{{BLOB}}docs/operations/production-security-runbook.md", "Security runbook", "Identity, policies and secrets."),
        ("{{BLOB}}docs/operations/distributed-runtime.md", "Redis setup", "Several workers behind one address."),
        ("{{BLOB}}docs/OPERATIONS.md", "Operations guide", "Memory, limits, warehouses and Oracle."),
        ("{{BLOB}}SECURITY.md", "Security policy", "How to report a problem.")]))
    + end("Evaluate it on your own data", btn("{{ROOT}}benchmarks/", "See the benchmarks"), btn("{{ROOT}}docs/", "Read the API", "line")))

EXAMPLES_PAGE = Page(
    "examples/", "Pivot table examples: trading, sales, cloud costs | ServerSide Pivot",
    "Example analytics applications to open in your browser or run from the repository: live trading risk, sales margins, cloud costs, HR and SaaS.",
    "Examples", "Pick a dashboard. Make it yours.", "Try each one live, then copy the code into your app.",
    actions=btn(STREAMLIT_DEMO, "Open the live demo") + btn("{{ROOT}}embed/file/", "Open your file", "line"),
    body=DEMO_BAND("trading", "A live trading desk. Try it.", "Trades arrive every second. Open a desk, sort a column or build a chart.", BROWSER_NOTE, run_button("trading"))
    + band("Recorded from the Dash examples", "", SHOWCASE)
    + band("See it on a full desk", "50,000 positions, compared with yesterday's close, with the reasons behind each move.", RECORDING)
    + band("More to explore", "Sample data, or your own file. Your file never leaves your browser.", EXAMPLE_CARDS)
    + band("Take the whole app", "Clone the repository, install the package with its Dash extra, and run one.", table(
        ["Command", "Shows", "Port"], [[f"<code>{c}</code>", d, p] for c, d, p in s.DEMOS]) + '<p class="note" style="margin-top:20px">More: <a href="{{BLOB}}examples/flagship_react">a React app</a>, <a href="{{BLOB}}examples/streamlit_app">the hosted Streamlit app</a> and <a href="{{BLOB}}examples/demo_hr.py">an HR dashboard</a>.</p>'))

CSV = Page(
    "csv-pivot-table/", "Free CSV, Excel and Parquet pivot table in your browser",
    "Open a CSV, Excel or Parquet file and explore it as a pivot table with charts and Excel export. Free, no sign-up, and the file never leaves your browser.",
    "CSV pivot table", "Drop a file. Get a pivot table.", "Open a CSV, Excel or Parquet file, then drag fields to group, total and chart it. The file never leaves your browser.",
    actions=btn("{{ROOT}}embed/file/", "Open a file"),
    body=band("How it works", "", steps([
        ("Choose a file", "The first row must hold the column names. Excel files use their first sheet. Up to 100,000 rows are read.", ""),
        ("Arrange it", "Text columns become groups and numbers are added up. Drag fields between Rows, Columns and Values to change that.", ""),
        ("Take it with you", "Build a chart from the Charts button, or use Export XLSX.", "")]))
    + band("Is my data uploaded?", "", '<div class="prose"><p>No. The file view reads your file locally. To parse CSV and Parquet files it downloads DuckDB-WASM, a database that runs in the browser, from jsDelivr. Closing the tab removes the data.</p>'
           '<p>For larger data, run the same pivot over your own database in <a href="{{ROOT}}streamlit/">Streamlit</a>, <a href="{{ROOT}}dash/">Dash</a> or <a href="{{ROOT}}react/">React</a>.</p></div>'))

DOCS = Page(
    "docs/", f"API reference and guides, version {version()} | ServerSide Pivot",
    f"Install ServerSide Pivot, connect a database and look up the Python API for version {version()}, with guides for operations, security and AG Grid.",
    "Docs", "Documentation", f"Install ServerSide Pivot {version()} or jump to the Python API.",
    actions=install_box() + btn("#api", "Python API", "line") + btn("#faq", "FAQ", "line"),
    body=band("Get started", "Pick your framework for a working example and its installation requirements.", links([
        ("{{ROOT}}streamlit/#start", "Streamlit", "Two files, one server."), ("{{ROOT}}dash/#start", "Dash", "One component, one registration call."),
        ("{{ROOT}}react/#start", "React", "In the browser or with a server."), ("{{ROOT}}ag-grid/#start", "AG Grid backend", "The Server-Side Row Model, answered."),
        ("{{ROOT}}guides/duckdb-pivot-table/", "Tutorial: pivot a DuckDB file", "A million rows, from an empty folder."), ("{{ROOT}}databases/", "Connect any database", "One line of code for each.")]), "start")
    + band("Frequently asked questions", "", FAQ, "faq")
    + band("Guides", "", links([
        ("{{BLOB}}docs/OPERATIONS.md", "Operations", "Memory, limits, warehouses and Oracle."), ("{{BLOB}}docs/operations/production-security-runbook.md", "Security runbook", "Identity, policies and secrets."),
        ("{{BLOB}}docs/operations/distributed-runtime.md", "Redis and more workers", "Several workers behind one address."), ("{{BLOB}}docs/architecture/AG_GRID_SSRM.md", "AG Grid SSRM", "Set Filters, pivot mode, column IDs and paging."),
        ("{{BLOB}}docs/operations/exact-cdc.md", "Exact change data capture", "Delivery guarantees for live updates."), ("{{BLOB}}serverside_pivot/README.md", "React component", "Browser mode, row events and the grid API.")]))
    + band("Python API", f'Version {version()}. For an earlier version, open its <a href="{GH}/tags">tag on GitHub</a>.', "".join(
        f'<h3 style="margin:32px 0 12px">{section}</h3>' + "".join(
            f'<div class="api" id="{n}"><h3>{n}</h3><p>{esc(d)} <a href="{{{{BLOB}}}}serverside_pivot/{f}">Source</a></p>'
            + code((imp + "\n\n" if imp.startswith("from ") else f"# {imp}\n") + signature(n, f)) + "</div>" for n, f, imp, d in items)
        for section, items in REFERENCE), "api"))

DUCKDB = Page(
    "guides/duckdb-pivot-table/", "DuckDB pivot table UI: a step-by-step tutorial in Python",
    "Build an interactive pivot table over a DuckDB file with a million rows. Two short Python files, from an empty folder to a working Dash app.",
    "DuckDB pivot table", "A million rows in DuckDB. A pivot in two files.", "Start from an empty folder and finish with a working pivot table.",
    actions=btn("#start", "Start the tutorial"),
    body=band("Build it", "", steps([
        ("Install", "DuckDB comes with the package.", command('pip install "serverside-pivot[dash]"')),
        ("Create a database", "Run <code>python make_db.py</code>. It writes a million simulated orders to <code>analytics.db</code>. Skip this if you already have a DuckDB file.", code(s.DUCKDB_MAKE)),
        ("Show the pivot", "<code>duckdb://analytics.db</code> is a file next to your app. An absolute path takes three slashes: <code>duckdb:///absolute/path.db</code>.", code(s.DUCKDB_APP)),
        ("Open it", "Then visit http://127.0.0.1:8050. DuckDB does the grouping, and the browser receives only the cells on screen.", command("python app.py"))]), "start")
    + band("Next steps", "", links([
        ("{{ROOT}}streamlit/", "Use Streamlit instead", "The same adapter, another host."), ("{{ROOT}}live-analytics/", "Make it live", "Stream changes into the pivot."), ("{{ROOT}}enterprise/", "Set access rules", "Before anyone else opens it.")])))

COMPARE_STREAMLIT = Page(
    "compare/streamlit-pivot/", "Streamlit Pivot vs ServerSide Pivot on one million orders",
    "Compare two Streamlit pivot tables with a reproducible DuckDB example. See when 96 grouped rows suffice and when you need the underlying million orders.",
    "Streamlit comparison", "Streamlit Pivot vs ServerSide Pivot",
    "One million orders fit into 96 revenue totals by region, product, quarter and channel. What happens when someone asks which customer accounts drove the change?",
    offer="One million orders. Two runnable Python apps.",
    actions=btn("{{GH}}/tree/master/examples/streamlit_million_rows", "Get both examples") + btn("#run", "Run the comparison", "line"),
    body=band("Start with the questions you expect", 'The <a href="https://docs.streamlit.io/develop/tutorials/elements/interactive-pivot-tables">Streamlit tutorial</a> covers pre-aggregation. Our example uses DuckDB to prepare the smallest input that supports both revenue layouts.', table(
        ["User action", "Streamlit Pivot with grouped input", "ServerSide Pivot with order data"], [
            ["Show revenue by quarter", "The component groups 96 input rows.", "The adapter queries the million orders by region, product and quarter."],
            ["Add Channel to columns", "Channel is already in the input.", "The engine queries the new layout."],
            ["Switch to Account", "Rebuild the input to include Account.", "Account is available on the original table. The test checks all 5,000 accounts."],
            ["Inspect an order", "The 96 rows contain totals. Fetch individual orders with a separate query.", "Drill through to the source records your permissions allow."]], "cmp"))
    + band("Run both apps", "Use Python 3.12 in a clean environment. Start in examples/streamlit_million_rows and use separate terminals for the two apps.", steps([
        ("Install the packages", "The reference uses ServerSide Pivot 0.4.8 and Streamlit Pivot 0.6.0.", command("python -m pip install -r requirements.txt streamlit-pivot==0.6.0")),
        ("Check the server results against SQL", "The checks cover the two column layouts, subtotals, grand totals and 5,000 account totals.", command("python verify.py")),
        ("Start Streamlit Pivot", "Expand a region and add Channel after Quarter in Columns.", command("python -m streamlit run official.py --server.port 8501")),
        ("Start ServerSide Pivot", "Repeat the same steps. Both layouts should show $504,361,176 in total revenue.", command("python -m streamlit run app.py --server.port 8502"))]), "run")
    + band("Which one fits your app?", "A compact input works well for known dimensions and additive measures. Choose a query-backed pivot when users need new dimensions or individual records.", '<div class="prose"><p>Try counting distinct accounts across quarters. A customer who buys in two quarters counts once for the year. Adding quarterly counts would count that customer twice.</p><p>We maintain ServerSide Pivot. These checks cover arithmetic and data access. Browser rendering, concurrent users and comparative speed require separate measurements.</p></div>')
    + end("Explore the examples", btn("{{ROOT}}streamlit/", "Streamlit guide"), btn("{{GH}}/tree/master/examples/streamlit_million_rows", "View the source", "line")))

AGENSI_GRID = "https://www.agensi.io/skills/ag-grid-server-side-row-model-backend-in-python"

COMPARE_AG = Page(
    "compare/ag-grid/", "Open-source AG Grid alternative for pivot tables | ServerSide Pivot",
    "ServerSide Pivot, AG Grid Community and AG Grid Enterprise side by side: pivoting, server-side backend, charts, Excel export, editing and licence.",
    "AG Grid alternative", "The open-source alternative to AG Grid Enterprise for pivoting",
    "AG Grid is a general-purpose data grid. ServerSide Pivot is an analytics engine with a pivot workspace on top. Many teams need only one of them, and some use both.",
    body=band("Side by side", 'Checked against AG Grid\'s <a href="https://www.ag-grid.com/javascript-data-grid/community-vs-enterprise/">feature list</a> and <a href="https://www.ag-grid.com/license-pricing/">licence page</a> in December 2026.', table(
        ["", "AG Grid Community", "AG Grid Enterprise", "ServerSide Pivot"], [
            ["Licence", "MIT", "Commercial, per developer", "MIT"], ["Row grouping and aggregation", "No", "Yes", "Yes"], ["Pivoting", "No", "Yes", "Yes"],
            ["Server-side data", "No Server-Side Row Model", "Server-Side Row Model. You write the backend.", "Backend included"],
            ["Database connections", "You write them", "You write them", "DuckDB, Oracle and any Ibis backend"],
            ["Charts", "No", "With the Enterprise Bundle", "23 types included"], ["Excel export", "No, CSV only", "Yes", "Yes, and CSV"],
            ["Cell editing", "Yes", "Yes", "No"], ["Streamlit and Dash", "Through separate projects", "Through separate projects", "Included"]], "cmp"))
    + band("Which one to choose", "", '''<div class="two"><div class="prose"><h3>Choose AG Grid when</h3><ul><li>Users edit cells.</li><li>You need a general data grid with custom cell components.</li><li>You want commercial support.</li></ul></div>
<div class="prose"><h3>Choose ServerSide Pivot when</h3><ul><li>The main job is grouping, pivoting and charting large tables.</li><li>Your app is in Streamlit or Dash.</li><li>You need the queries and access rules, as well as the grid.</li></ul></div></div>''')
    + band("Or use both", 'If you already have AG Grid Enterprise, keep it and use this engine as <a href="{{ROOT}}ag-grid/">its Server-Side Row Model backend</a>. The AG Grid licence still applies.', live("sales") + f'<p class="cap">The ServerSide Pivot component. {BROWSER_NOTE}</p>')
    + band("Test the backend with your own grid", "Replay a grouped request, a filtered pivot and a sorted page. Check each result against SQL using the same access rules.", btn("{{ROOT}}ag-grid/", "Free integration guide") + btn(AGENSI_GRID, "Python skill · $29", "line") + btn("{{ROOT}}ag-grid/pilot/", "Assisted pilot · $1,500", "line"))
    + end("Try it on your own data", btn("{{ROOT}}embed/file/", "Open a file"), btn("{{ROOT}}benchmarks/", "See the benchmarks", "line")))

COMPARE_PSP = Page(
    "compare/perspective/", "Perspective alternative for Dash and Streamlit | ServerSide Pivot",
    "ServerSide Pivot and Perspective compared: query engine, databases, Dash and Streamlit support, charts, Excel export, access rules and licence.",
    "Perspective alternative", "A Perspective alternative for Streamlit and Dash",
    "Both are open-source engines for live, pivoted data, and both can query a database without copying it. They fit different applications.",
    body=band("Side by side", 'Checked against <a href="https://perspective-dev.github.io/">Perspective\'s documentation</a> for version 5.13 in December 2026.', table(
        ["", "Perspective", "ServerSide Pivot"], [
            ["Licence", "Apache 2.0", "MIT"], ["Engine", "Its own C++ engine, in WebAssembly, Python, Node.js and Rust", "Your database, or DuckDB-WASM in the browser"],
            ["Databases queried in place", "DuckDB, ClickHouse and PostgreSQL, through virtual servers", "DuckDB, Oracle, Snowflake, BigQuery, PostgreSQL, ClickHouse, Databricks, Trino and other Ibis backends"],
            ["Hosts in the documentation", "JupyterLab and other notebooks, React, custom element", "Streamlit, Dash, React, AG Grid SSRM"],
            ["Live updates", "Yes", "Yes, with baselines"], ["Charts", "15 or more, drawn with WebGL", "23 types"], ["Cell editing", "Yes", "No"],
            ["Excel export", "Not built in", "Yes"], ["Access rules", "Left to a proxy or database role", "Row-level security included"]], "cmp"))
    + band("Which one to choose", "We have not benchmarked the two against each other.", '''<div class="two"><div class="prose"><h3>Choose Perspective when</h3><ul><li>You work in notebooks.</li><li>You stream data into an in-memory table and need WebGL charts.</li><li>Your server is in Rust or Node.js, or users edit cells.</li></ul></div>
<div class="prose"><h3>Choose ServerSide Pivot when</h3><ul><li>Your app is in Streamlit or Dash.</li><li>The data lives in a warehouse or in Oracle.</li><li>Each user may see different rows, or needs an Excel file at the end.</li></ul></div></div>''')
    + DEMO_BAND("trading", "Try it live", "", BROWSER_NOTE)
    + end("See it with your own data", btn("{{ROOT}}embed/file/", "Open a file"), btn("{{ROOT}}live-analytics/", "Live analytics", "line")))

PROMPTS = [
    ("Add a pivot to a Streamlit app", f"Read {SITE_URL}skill/SKILL.md first. Then add an interactive pivot table to this Streamlit app with serverside-pivot, over the data the app already loads. Mount pivot_routes() through st.App, cache the adapter with st.cache_resource, run the app and confirm the grand total matches a direct sum of the source data."),
    ("Put a pivot on my database", f"Read {SITE_URL}skill/SKILL.md first. Then build a Dash app that shows a pivot over a table in my database with serverside-pivot. Ask me for the connection URI and table, read the credentials from the environment, and choose sensible row, column and value fields from the schema."),
    ("Write my AG Grid backend", f"Read {SITE_URL}skill/SKILL.md first. Then replace this project's AG Grid server-side datasource backend with register_ssrm_api from serverside-pivot. Keep our authentication, write a RuntimeDatasetAuthorizer policy for each table, and keep the grid's columns as they are."),
]
AI = Page(
    "ai/", "Skill, prompts and llms.txt for coding agents | ServerSide Pivot",
    "Give Claude Code, Codex and other coding agents what they need to add a pivot table correctly: an integration skill, llms.txt and tested prompts.".replace("tested ", "ready-made "),
    "Coding agents", "Ask your coding agent. Get a working pivot.", "A short skill teaches the agent the right calls and the mistakes to avoid. It works with Claude Code, Codex and any agent that can read a web page.",
    actions=btn("#skill", "Install the skill") + btn("#prompts", "Copy a prompt", "line"),
    body=band("Install the skill", "", steps([
        ("In Claude Code", "Run this in your project, then ask for a pivot table.", code(f"mkdir -p .claude/skills/serverside-pivot\ncurl -o .claude/skills/serverside-pivot/SKILL.md {SITE_URL}skill/SKILL.md", "bash")),
        ("In any other agent", "Give it the address in your prompt. The prompts below already do.", command(f"{SITE_URL}skill/SKILL.md"))]), "skill")
    + band("Prompts to copy", "", steps([(t, "", f'<div class="code prompt"><button class="copy" type="button">Copy</button><pre tabindex="0"><code>{esc(p)}</code></pre></div>') for t, p in PROMPTS]), "prompts")
    + band("Files for language models", "", links([
        ("{{ROOT}}llms.txt", "llms.txt", "A short map of this website."), ("{{ROOT}}llms-full.txt", "llms-full.txt", "The README, the AG Grid guide and the operations guide in one file."), ("{{ROOT}}skill/SKILL.md", "SKILL.md", "The integration skill.")])
           + '<p class="note" style="margin-top:24px">To see a pivot inside a chat, use the <a href="{{ROOT}}chat-app/">app for Claude and ChatGPT</a>.</p>'))

# The plugin directories of Claude and OpenAI link to this page, so it shows no price and no offer.
SKILLS = "https://github.com/serversidepivot/serverside-pivot-skills"
PLUGIN = Page(
    "plugin/", "Pivot dashboard plugin for coding agents | ServerSide Pivot",
    "A free plugin for Claude Code and Codex: turn a CSV, Excel or Parquet file into a checked pivot dashboard on your computer. Install, privacy and support.",
    "Plugin", "Give your agent a file. Get a pivot dashboard.",
    "A free plugin for Claude Code and Codex. It asks about dates and numbers it could misread, then checks the pivot's totals against your file.",
    offer="Free and open source. Runs on your computer.",
    actions=btn(SKILLS, "View the code") + btn("#privacy", "Privacy", "line"),
    body=band("Install it, then ask", "It needs Python 3.10 or later.", steps([
        ("Install the command", "", command("python -m pip install serverside-pivot-apps")),
        ("In Claude Code", "", command("/plugin install serverside-pivot --marketplace serversidepivot/serverside-pivot-skills")),
        ("In Codex", "", code("codex plugin marketplace add serversidepivot/serverside-pivot-skills\ncodex plugin add serverside-pivot@serverside-pivot-skills", "bash")),
        ("Ask for a dashboard", "Name the file, the groups and the number that matters.", command("Make an interactive dashboard from orders.csv, by region and month."))]), "install")
    + band("Privacy", "The plugin runs on your computer. It has no server, no account and no analytics, and sends us nothing.", '''<ul class="facts">
<li><b>What it reads</b><span>The data file you name, to build your dashboard and check its totals.</span></li>
<li><b>What it keeps</b><span>A folder on your computer with the columns you chose, the settings and your file's location. Delete the folder to remove them.</span></li>
<li><b>Who else sees data</b><span>Your coding agent reads the column names, a few example values and the totals, under its own provider's terms.</span></li>
<li><b>What it runs</b><span>The plugin contains no code and installs nothing. Your agent runs the <code>pivot-app</code> command you installed.</span></li>
<li><b>Network</b><span>Installing the packages contacts PyPI. The dashboard contacts no outside address.</span></li></ul>''', "privacy")
    + band("Support", "", f'<div class="prose"><p><a href="{SKILLS}/issues">Open an issue on GitHub</a>. Please describe the problem with made-up data.</p></div>', "support")
    + band("Terms", "", '<div class="prose"><p>Free and open source, under the MIT licence, without warranty.</p></div>', "terms"))

# The app directories of Claude and OpenAI link to this page too: no price and no offer here either.
APP_URL = "https://serverside-pivot.serversidepivot.workers.dev/mcp"
APP_VIDEO = APP_URL.removesuffix("/mcp") + "/demo.mp4"


def first_pivot(client: str) -> str:
    return band("Did your first pivot open?", "Optional feedback for people who tried the example.",
                f'<div class="act" data-pivot-feedback="{client}">'
                '<button type="button" class="btn red" data-result="success">Yes, I could explore it</button>'
                '<button type="button" class="btn line" data-result="failure">No, it did not work</button>'
                '<span role="status"></span></div>'
                '<p class="note">Clicking sends your answer, guide and campaign code to a separate Cloudflare counter. '
                'We keep daily counts. No file, chat content or user ID is included. Cloudflare handles the connection.</p>')


def more_chat() -> str:
    return end("Explore the other guides", btn("{{ROOT}}chat-app/", "App and privacy"),
               btn("{{ROOT}}chatgpt-pivot-table/", "ChatGPT", "line"),
               btn("{{ROOT}}claude-pivot-table/", "Claude", "line"),
               btn("{{ROOT}}mcp-pivot-table/", "MCP server", "line"))


CHATGPT_PIVOT = Page(
    "chatgpt-pivot-table/", "ChatGPT pivot table for CSV and Excel | ServerSide Pivot",
    "Create a pivot table in ChatGPT from a local CSV or Excel file. Try a four-row sales example, check the totals and see how exports work.",
    "ChatGPT pivot table", "Explore a spreadsheet in ChatGPT.",
    "Open an empty pivot, choose a file inside it and explore the rows yourself. Try a small sales report before using a larger workbook.",
    card="Pivot tables in ChatGPT", offer="Open a CSV or Excel file in the pivot.",
    actions=btn("#setup", "Connect ChatGPT") + btn(APP_VIDEO, "Watch the demo", "line"),
    body=band("Add the MCP server to ChatGPT", "You need a workspace that allows custom MCP servers and interactive views.", steps([
        ("Open Plugins", 'Choose + and then Add custom MCP server. If this is missing, check your workspace permissions and the <a href="https://developers.openai.com/plugins/deploy/connect-chatgpt">OpenAI setup guide</a>.', ""),
        ("Connect ServerSide Pivot", "Review the address, select no authentication and save. Use the plugin in a new chat.", command(APP_URL)),
        ("Start with an empty table", "Send the prompt below. Choose Open a file inside the result. A file attached to the chat follows the chat provider’s upload process.", command("Use ServerSide Pivot to open an empty pivot so I can load my own file."))]), "setup")
    + band("Which shop sold more?", "Copy this into a text file named shops.csv. Choose it in the pivot, put Shop on rows, Month on columns and sum Sales.",
           code("Shop,Month,Sales\nEast,April,120\nWest,April,90\nEast,May,80\nWest,May,150", "text")
           + table(["Shop", "April", "May", "Total"], [["East","120","80","200"],["West","90","150","240"],["All shops","210","230","440"]]))
    + band("Check the range before exporting", "", grid([
        ("West leads by 40", "Filter to May. West now leads by 70. Clear the filter to restore the full total of 440."),
        ("Local file limits", "The view reads up to 100,000 data rows from the first sheet. A partial view excludes later rows from every calculation."),
        ("Excel export", "The download can pass through the chat client. Check the warning before confirming a partial export. Availability depends on the client.")]))
    + first_pivot("chatgpt") + more_chat())

CLAUDE_LISTING = "https://claude.ai/directory/serverside-pivot"

CLAUDE_PIVOT = Page(
    "claude-pivot-table/", "Claude pivot table with an MCP connector | ServerSide Pivot",
    "Connect an interactive pivot table to Claude. Group eight sales records, compare quarters and find a falling channel behind 10% revenue growth.",
    "Claude pivot table", "Find the drop behind a strong quarter.",
    "Revenue rose 10%, yet partner sales fell by half in one region. Ask Claude to arrange eight orders, then open the regions to find the drop.",
    card="Pivot tables in Claude", offer="Explore the next question with a click.",
    actions=btn(CLAUDE_LISTING, "Open in Claude Directory") + btn("#example", "Try the example", "line"),
    body=band("Connect the pivot to Claude", "Use a client that supports interactive connectors. Your organization may manage access.", steps([
        ("Connect from the directory", f'Open <a href="{CLAUDE_LISTING}">ServerSide Pivot in Claude Directory</a>. Connect it, then enable it in your conversation.', ""),
        ("Manual setup if needed", 'If your workspace allows custom connectors, open Customize, select Connectors and add this remote address without authentication. See <a href="https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp">Claude’s connector guide</a>.', command(APP_URL))]), "setup")
    + band("Give Claude the original rows", "Copy this entire example into a new conversation. The service receives the records supplied to the tool, up to 2,000 per call.",
           code("""Use ServerSide Pivot. Group by Region, then Channel.
Put Quarter across the top and sum Revenue. Keep all eight rows.

Region,Channel,Quarter,Revenue
North,Direct,Q1,60000
North,Partner,Q1,40000
South,Direct,Q1,50000
South,Partner,Q1,50000
North,Direct,Q2,75000
North,Partner,Q2,20000
South,Direct,Q2,65000
South,Partner,Q2,60000""", "text"), "example")
    + band("Expand North", "Partner sales in North fell from $40,000 to $20,000. Direct sales gained $15,000, so the region lost just $5,000 overall. Filter to Partner across both regions and the decline is 11.1%, from $90,000 to $80,000.",
           table(["Region or channel", "Q1", "Q2"], [["North","100,000","95,000"],["North → Direct","60,000","75,000"],["North → Partner","40,000","20,000"],["South","100,000","125,000"],["All regions","200,000","220,000"]]))
    + first_pivot("claude") + more_chat())

MCP_PIVOT = Page(
    "mcp-pivot-table/", "Pivot table MCP server and show_pivot example | ServerSide Pivot",
    "Test a remote Streamable HTTP MCP server with a JSON example. Verify show_pivot totals and check that your client renders the interactive pivot.",
    "Pivot table MCP server", "Test a pivot table MCP server.",
    "Connect over Streamable HTTP. Verify the tool response first, then check whether your MCP client can render the interactive view.",
    card="A pivot table over MCP", offer="One tool, a structured result and an interactive view.",
    actions=btn("#setup", "Configure a client") + btn("https://registry.modelcontextprotocol.io/v0.1/servers/io.github.serversidepivot%2Fserverside-pivot/versions/latest", "Registry record", "line"),
    body=band("Configure a remote server", "In your MCP client or Inspector, select Streamable HTTP and no authentication. Use this URL, connect and list tools. A browser GET request alone will return 405.",
              command(APP_URL), "setup")
    + band("Call show_pivot", "Select the tool and supply these arguments. The first column holds the queue, the second is a numeric time in minutes.",
           code(json.dumps({"title":"Response time","columns":["Queue","Minutes"],"rows":[["Billing",4],["Billing",8],["Support",15]],"group_by":["Queue"],"values":[{"field":"Minutes","agg":"avg"}]},indent=2),"json"))
    + band("Check the result in two places", "", steps([
        ("Structured response", "Expect three records. The overall mean is 9 minutes. Averaging the two group means would give an incorrect 10.5.", code('{"records":3,"totals":{"avg of Minutes":9}}',"json")),
        ("Interactive view", "Billing should average 6 minutes and Support 15. A text-only host may show the result without the table. Use an MCP Apps client for interaction.", ""),
        ("Data boundaries", 'Each call accepts up to 2,000 records. For a local file, send an empty pivot and let the user choose a file. For large database queries see the <a href="{{ROOT}}databases/">server-side engine</a>.', "")]))
    + first_pivot("mcp") + more_chat())
CHAT_APP = Page(
    "chat-app/", "Pivot table app for Claude and ChatGPT | ServerSide Pivot",
    "Show records as an interactive pivot table inside Claude or ChatGPT: open groups, sort, filter, chart and export to Excel. Setup, privacy, support and terms.",
    "Chat app", "A pivot table, inside your chat.",
    "Ask Claude or ChatGPT for a pivot. Open the groups, sort, filter, chart and export to Excel without leaving the conversation.",
    offer="Open source engine. Requires a compatible chat account.",
    actions=btn("#use", "Add the app") + btn("#privacy", "Privacy", "line"),
    body=band("Choose your starting point", "Follow a working example or watch the pivot in action.",
              '<div class="act">' + btn("{{ROOT}}chatgpt-pivot-table/", "ChatGPT and Excel")
              + btn("{{ROOT}}claude-pivot-table/", "Claude and sales data", "line")
              + btn("{{ROOT}}mcp-pivot-table/", "Test the MCP server", "line")
              + btn(APP_VIDEO, "Watch the demo", "line") + "</div>")
    + band("Add it, then ask", "You need a compatible chat account and permission to add connectors.", steps([
        ("Connect the app", f'In Claude, open <a href="{CLAUDE_LISTING}">ServerSide Pivot in the directory</a>. In ChatGPT, open Plugins, then Add custom MCP server. Use this address and choose no authentication.', command(APP_URL)),
        ("Give it records", "Paste them, or ask about records already in the chat. The limit is 2,000 records.", command("Show these sales as a pivot by region, then product, with the total amount.")),
        ("Or open a file", "Choose a CSV or Excel file in the pivot itself. It shows the first 100,000 rows.", command("Open an empty pivot so I can load my own file."))]), "use")
    + band("If something looks wrong", "", steps([
        ("A column cannot be added up", "It holds text, such as an amount with a currency sign. Ask for numbers only.", ""),
        ("The pivot does not appear", "Ask again and name ServerSide Pivot. The app needs a version of Claude or ChatGPT that shows interactive apps.", ""),
        ("Too many records", "Open the file in the pivot instead of pasting it.", "")]), "help")
    + band("Privacy", "The app has no account, no analytics and no database. It does not keep your records.", '''<ul class="facts">
<li><b>What our server receives</b><span>The title, the column names, the records and the settings that Claude or ChatGPT sends to show your pivot. It uses them to check the request and work out the totals.</span></li>
<li><b>Files you open</b><span>The pivot reads the first 100,000 data rows of the first sheet in your browser. Opening the file here does not send its rows to our MCP service. If you confirm an export, the chat host may receive the exported file to handle the download. Uploading files directly to a conversation is separate.</span></li>
<li><b>Optional website feedback</b><span>The example guides offer a voluntary success or failure report. A separate service counts answers by guide, day and campaign. It receives no file contents or chat data.</span></li>
<li><b>How long we keep it</b><span>We do not store your records. They are gone when the answer is sent.</span></li>
<li><b>Who else handles data</b><span>Cloudflare runs our server. Like any host, it handles connection data such as IP addresses to deliver and protect the service, under its own privacy policy, and shows us request counts. Claude or ChatGPT handles your conversation under its provider's terms. We sell and share nothing.</span></li>
<li><b>Your choices</b><span>Do not send records you do not want to share: open them as a file instead. Remove the app in Claude or ChatGPT to stop using it. Delete the conversation there to remove what it holds.</span></li>
<li><b>Questions</b><span>Write to <a href="mailto:serversidepivot@gmail.com">serversidepivot@gmail.com</a>. Policy of 24 December 2026.</span></li></ul>''', "privacy")
    + band("Support", "", f'<div class="prose"><p>Write to <a href="mailto:serversidepivot@gmail.com">serversidepivot@gmail.com</a>, or <a href="{GH}/issues">open an issue on GitHub</a>. Please describe the problem with made-up data.</p></div>', "support")
    + band("Terms", "", '<div class="prose"><p>The app is provided by ServerSide Pivot Labs as it is, without warranty. Check the figures before you rely on them. Do not use it to break the law or to disturb the service. The pivot engine is open source, under the MIT licence.</p></div>', "terms"))

# The skills on sale at Agensi. An empty address shows "Coming soon" and no button: fill it in once the skill can be bought.
AGENSI_FREE = "https://www.agensi.io/skills/file-to-pivot-dashboard-csv-excel-parquet"
AGENSI_COMPARE = "https://www.agensi.io/skills/compare-two-datasets-find-what-changed"
AGENSI_SQL = "https://www.agensi.io/skills/sql-to-bi-dashboard-for-postgresql"


def buy(href: str, name: str) -> str:
    return btn(href, f"Get {name}") if href else '<span class="soon">Coming soon</span>'


# Worked out from tests/fixtures/before.csv and after.csv in the serverside-pivot-skills repository.
COMPARE_ROWS = [
    ['East', '$15,000', '$8,000', '−$7,000', '$7,000'],
    ['North', '$42,000', '$50,000', '$8,000', '$8,000'],
    ['South', '$25,000', '$24,000', '−$1,000', '$9,000'],
    ['West', '$18,000', '$18,000', '$0', '$0'],
    ['<b>Total</b>', '<b>$100,000</b>', '<b>$100,000</b>', '<b>$0</b>', '<b>$24,000</b>'],
]

def lane(cls: str, name: str, note: str, items: list[tuple[str, str]], tag: str = "h2") -> str:
    return (f'<div class="lane {cls}"><div class="who"><{tag}>{name}</{tag}><p>{note}</p></div><ol>'
            + "".join(f"<li><b>{step}</b><span>{cost}</span></li>" for step, cost in items) + "</ol></div>")


# Why a skill costs less than letting the agent find its own way.
WHY_SKILLS = grid([
        ("Pay $5, not the learning curve", "Reading the docs, trying, failing, starting again: it all goes on your API bill. The skill skips it."),
        ("Made by the people behind the engine", "We know the architecture, so your agent takes the right path the first time."),
        ("Buy once, use it everywhere", "Your next feature starts from the skill, not from zero.")])


CHECK = ('<svg width="26" height="26" viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="12" fill="#df002a"/>'
         '<path d="m7 12.5 3.3 3.3L17 9" fill="none" stroke="#fff" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/></svg>')


def level(label: str, name: str, price: str, text: str, points: list[str], action: str, share: int = -1, flag: str = "") -> str:
    """One offer. share, from 0 to 3, is how much of the work is ours in the small meter; -1 leaves the meter out."""
    meter = "".join(f'<i{" class=" + chr(34) + "on" + chr(34) if n < share else ""}></i>' for n in range(3))
    meter = f'<div class="meter" aria-hidden="true"><span>You</span>{meter}<span>Us</span></div>' if share >= 0 else ""
    return (f'<div class="level{" pick" if flag else ""}">' + (f'<span class="flag">{flag}</span>' if flag else "")
            + f'<p class="num">{label}</p><h3>{name}</h3><p class="price">{price}</p><p class="what">{text}</p>'
            + f'{meter}<ul>'
            + "".join(f"<li>{x}</li>" for x in points) + f'</ul><div class="act">{action}</div></div>')


def promises(title: str, items: list[tuple[str, str]]) -> str:
    return (f'<section class="band always"><div class="wrap"><h2>{title}</h2><ul>'
            + "".join(f"<li>{CHECK}<b>{name}</b><span>{text}</span></li>" for name, text in items) + "</ul></div></section>")


def needs(items: list[tuple[str, str, str, str]]) -> str:
    return '<div class="needs">' + "".join(f'<a href="{h}"><b>{n}</b><span>{x}</span><em>{tag}</em></a>' for h, n, x, tag in items) + "</div>"


def skill(name: str, price: str, text: str, alone: list[str], ask: str, result: str, gets: list[str], action: str, cls: str = "") -> str:
    """One skill: the way there without it, where every step costs tokens, and the way there with it."""
    return (f'<div class="skill {cls}"><div class="top-row"><div><h3>{name}</h3><p>{text}</p></div><p class="price">{price}</p><div class="act">{action}</div></div>'
            + lane("alone", "Your agent alone", "It learns on your API bill.", [(step, "+ tokens") for step in alone] + [(result, "At last")], "h4")
            + lane("skilled", "With the skill", "It already knows the way.", [("Get the skill", "Free" if price == "Free" else f"{price}, once"), ("Ask", f"“{ask}”"), (result, "Done")], "h4")
            + '<ul class="gets">' + "".join(f"<li>{CHECK}{g}</li>" for g in gets) + "</ul></div>")


SKILLS_PAGE = Page(
    "skills/", "Agent skills to build pivot features and dashboards | ServerSide Pivot",
    "Skills for coding agents: develop pivot features in your own app, turn a file or a PostgreSQL view into a dashboard, and compare two exports.",
    "AI &amp; Skills", "Why buy a skill when AI can write the code?",
    "Your agent can develop the feature alone, but you pay for every token while it learns the engine. With a skill, it already knows the way.",
    offer="For Claude Code and Codex. They run on your computer.",
    actions=btn("#choose", "See the skills") + btn("{{ROOT}}ai/#skill", "Install the free one", "line"),
    body='<section class="band" id="choose"><div class="wrap"><div class="skills">'
    + skill("Build Features in Your App", "Free", "Add pivots, drill-downs and live analytics to the product you are developing.",
            ["Read the docs", "Try the wrong call", "Fix it", "Connect the data", "Add access rules"], "Add a sales pivot to our app", "Your feature",
            ["For Streamlit, Dash, React and AG Grid", "Works with your own database", "Knows the mistakes to avoid"],
            btn("{{ROOT}}ai/#skill", "Install it") + btn("{{ROOT}}ai/#prompts", "Copy a prompt", "line"))
    + skill("File to Pivot Dashboard", "Free", "Turn one data file into a pivot you can open, filter and chart.",
            ["Read the docs", "Write the app", "Dates are wrong", "Fix it", "Check the totals"], "orders.csv, by region and month", "Your dashboard",
            ["A dashboard from CSV, Excel or Parquet", "A question when a date or number is unclear", "Totals that match your file"],
            btn("{{ROOT}}plugin/", "Install it") + btn(AGENSI_FREE, "View on Agensi", "line"), "pick")
    + skill("Compare Two Datasets", "$5", "The totals are the same. Are the records? See exactly what moved.",
            ["Match the records", "Miss the moved ones", "Fix it", "Check the totals", "Build the report"], "What changed from May to June?", "Every difference",
            ["Added, removed, changed or moved", "The net change and the absolute change", "A full list, largest change first"],
            buy(AGENSI_COMPARE, "Compare Two Datasets"))
    + skill("SQL to BI Dashboard", "$5", "Turn one PostgreSQL view into a dashboard, without write access to your database.",
            ["Explore the tables", "Write the queries", "Totals are wrong", "Fix it", "Build the app"], "sales.monthly, by region and product", "Your dashboard",
            ["A dashboard from one view or table", "Only the columns you choose", "Totals that match your database"],
            buy(AGENSI_SQL, "SQL to BI Dashboard"))
    + skill("AG Grid SSRM Backend in Python", "$29", "Connect an AG Grid Enterprise app to PostgreSQL, DuckDB, Parquet or CSV.",
            ["Map the fields", "Write the route", "Wire the grid", "Set access rules", "Verify with SQL"], "Connect my grid to orders", "Python backend",
            ["FastAPI route and grid datasource", "Checks results against SQL and tests access rules", "Requires your own AG Grid Enterprise licence"],
            buy(AGENSI_GRID, "AG Grid SSRM Backend") + btn("{{ROOT}}ag-grid/pilot/", "Prefer a pilot?", "line")) + "</div></div></section>"
    + band("Buy the way there, not the detours", "", WHY_SKILLS)
    + band("Same total. Four orders changed.", "Two exports of the same orders, both at $100,000. This is what Compare Two Datasets shows you.", table(
        ["Region", "Before", "After", "Net change", "Absolute change"], COMPARE_ROWS, "diff"))
    + band("Up and running in three steps", "", '<div class="lane skilled steps3"><ol><li><b>Install</b><span>Add the skill to your agent</span></li>'
           "<li><b>Ask</b><span>Say what you want to build</span></li><li><b>Ship</b><span>Your feature or your dashboard</span></li></ol></div>")
    + promises("Good to know", [
        ("Your data stays in your folder", "The dashboards run on your computer. Your agent sees column names, a few values and the totals."),
        ("For Claude Code and Codex", "Install it once, then ask in plain words."),
        ("You need Python 3.10", "Or later. The skill asks before it installs anything.")])
    + end("Build your next feature with it", btn("{{ROOT}}ai/#skill", "Install the developer skill"), btn("{{ROOT}}services/", "Or let us build it", "line")))

SERVICES = Page(
    "services/", "Consultation and AG Grid pilot pricing | ServerSide Pivot",
    "The engine is free and MIT licensed. Get paid help from its maintainer: a 30-minute consultation, a fixed-price AG Grid pilot, or a feature built for you.",
    "Services", "Stuck? Work with the developer who built the engine.",
    "Bring the feature you need, your grid or your slow query. You know the price before we start.",
    offer="Consultation, fixed-price AG Grid pilot, or a project quote.",
    actions=btn(PILOT_CONTACT, "Get in touch") + btn("#offers", "See the prices", "line"),
    body=band("Three ways to work together", "", '<div class="levels three">'
              + level("One question", "Consultation", "$99", "30 minutes on the problem that blocks you.",
                      ["Architecture, a slow query or an integration", "You send the question before the call", "You leave with written next steps"], btn(PILOT_CONTACT, "Ask for a time", "line"))
              + level("One result", "AG Grid pilot", "$1,500", "Three of your grid's requests, returning the right rows.",
                      ["Compared cell by cell with your SQL", "On AG Grid 36.2 to 37.0", "The integration code is yours"], btn("{{ROOT}}ag-grid/pilot/", "See what is included"), flag="Fixed price")
              + level("One feature", "Feature development", "On quote", "We build the feature your product needs.",
                      ["In the engine or in your application", "Scope and price agreed in writing", "Runs in your infrastructure"], btn(PILOT_CONTACT, "Describe your feature", "line"))
              + '</div><p class="note" style="margin-top:24px">Round-the-clock support, guaranteed response times and hosting are not included today.</p>', "offers")
    + band("How it works", "", '<div class="lane skilled steps3"><ol><li><b>Write to us</b><span>Your framework, your database, your problem</span></li>'
           "<li><b>Agree</b><span>On the scope and the price</span></li><li><b>We do the work</b><span>With you, on made-up data</span></li><li><b>You keep the code</b><span>Yours to run and change</span></li></ol></div>")
    + band("Not ready to pay? Start free.", "", needs([
        ("{{ROOT}}docs/", "Build it myself", "Install the engine and follow the guides.", "Docs"),
        ("{{ROOT}}ai/", "Let my agent build it", "Start with the free developer skill.", "Skills"),
        ("{{GH}}/issues", "Report a bug or ask in public", "Open an issue on GitHub.", "Community")]))
    + promises("Before you write", [
        ("Keep real data at home", "Made-up rows show the problem just as well."),
        ("Keep your secrets", "We never need passwords or licence keys."),
        ("Two lines are enough", "Say what you use and what goes wrong.")])
    + end("Tell us what you are building", btn(PILOT_CONTACT, "Get in touch"), btn("{{ROOT}}docs/", "Start for free", "line")))

SUPPORT = Page(
    "support/", "Support and enterprise help | ServerSide Pivot",
    "Three ways to get help with ServerSide Pivot: the community, expert help at a price you know in advance, and enterprise projects built for your team.",
    "Support &amp; Enterprise", "You build the product. We handle the pivot.",
    "Start free with the open-source engine. Bring us in for one question, one grid or a whole feature.",
    offer="Community, expert help and enterprise projects.",
    actions=btn(PILOT_CONTACT, "Get in touch") + btn("#levels", "Compare support", "line"),
    body=band("Choose how much help you need", "The engine is the same everywhere. What changes is who does the work.", '<div class="levels three">'
           + level("On your own", "Community", "Free", "You build it with the docs.", ["The whole engine, MIT licensed", "Guides for Streamlit, Dash, React and AG Grid", "Public issues on GitHub"], btn("{{ROOT}}docs/", "Start building", "line"), 0)
           + level("Side by side", "Expert help", "From $99", "We solve it with you.", ["30-minute consultation, $99", "AG Grid pilot, $1,500 fixed", "Price known before work starts"], btn("{{ROOT}}services/", "See the services"), 2, "Start here")
           + level("Built for you", "Enterprise", "On quote", "We bring it into your application.", ["New features built for you", "Tuned to your own queries", "Runs in your infrastructure"], btn(PILOT_CONTACT, "Describe your project", "line"), 3)
           + "</div>", "levels")
    + band("What do you need today?", "", needs([
            ("{{ROOT}}services/", "A feature built for my team", "Tell us what you need and get a quote.", "Expert help"),
            ("{{ROOT}}services/", "An answer to one difficult question", "Spend 30 minutes with the developer of the engine.", "Expert help"),
            ("{{ROOT}}ag-grid/pilot/", "The right rows in my AG Grid", "Bring three requests to a fixed-price pilot.", "Expert help"),
            ("{{ROOT}}enterprise/", "One application for many teams", "See row-level security, limits per tenant and scaling.", "Enterprise"),
            ("{{GH}}/issues", "To report a bug", "Open an issue on GitHub.", "Community"),
            ("{{ROOT}}skills/", "To let my own agent build it", "Give it a skill that knows the engine.", "AI &amp; Skills")]))
    + promises("In every case", [
        ("No locked features", "The engine is complete and free."),
        ("Your data stays with you", "It runs on your computer or your servers."),
        ("You keep the code", "What you get is yours to run and change.")])
    + end("Not sure what you need?", btn(PILOT_CONTACT, "Ask us"), btn("{{ROOT}}docs/", "Start for free", "line")))

PAGES = [HOME, DATABASE_GUIDE, RUN_ANYWHERE, STREAMLIT, DASH, REACT, AGGRID, PILOT, BENCHMARKS, LIVE, ENTERPRISE, EXAMPLES_PAGE, DOCS, DUCKDB, CSV, COMPARE_STREAMLIT, COMPARE_AG, COMPARE_PSP, AI, PLUGIN, CHAT_APP, CHATGPT_PIVOT, CLAUDE_PIVOT, MCP_PIVOT, SUPPORT, SKILLS_PAGE, SERVICES]
