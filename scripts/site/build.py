"""Build the serverside-pivot website and the README visuals.

    python scripts/site/build.py readme            rewrite the SVG files in docs/assets
    python scripts/site/build.py readme --check    fail if those files are out of date
    python scripts/site/build.py site --out _site  write the website (index.html and assets/)
    python scripts/site/build.py social-card       redraw docs/assets/social-card.png (needs Chrome)

The site needs Pygments. Figures come from docs/BENCHMARK.md and tests/flagship_requirements.json.
"""
from __future__ import annotations

import argparse
import html
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from visuals import PALETTES, ROOT, connect, load_benchmark, load_figures, logo_path, readme_files

HERE = Path(__file__).resolve().parent
ASSETS = ROOT / "docs" / "assets"
SITE_URL = "https://ramzy22.github.io/serverside_pivot/"
GH = "https://github.com/Ramzy22/serverside_pivot"
BLOB = GH + "/blob/master/"
SITE_ASSETS = ("demo_live_updates.gif", "demo_expand_collapse.gif", "demo_graph_creation.gif",
               "demo_inline_cell_chart.gif", "logo-mark.svg", "social-card.png")


def code(src: str, lang: str = "python") -> str:
    from pygments import highlight
    from pygments.formatters import HtmlFormatter
    from pygments.lexers import get_lexer_by_name

    body = highlight(src.strip("\n"), get_lexer_by_name(lang), HtmlFormatter(nowrap=True))
    return f'<div class="code"><button class="copy" type="button">Copy</button><pre><code>{body}</code></pre></div>'


def logo(slug: str, size: int = 18) -> str:
    return (f'<svg width="{size}" height="{size}" viewBox="0 0 24 24" aria-hidden="true">'
            f'<path fill="currentColor" d="{logo_path(slug)}"/></svg>')


ICONS = {  # 24px line icons, stroke currentColor
    "db": '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 1.7 3.6 3 8 3s8-1.3 8-3V5M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3"/>',
    "users": '<circle cx="9" cy="8" r="3.5"/><path d="M2 21c0-4 3-6.5 7-6.5s7 2.5 7 6.5"/><path d="M16 4.5a3.5 3.5 0 0 1 0 7M18 14.8c2.4.8 4 2.9 4 6.2"/>',
    "speed": '<path d="M3 17a9 9 0 1 1 18 0"/><path d="m12 17 5-6"/><circle cx="12" cy="17" r="1.6"/>',
    "plug": '<rect x="3" y="3" width="18" height="18" rx="1"/><path d="M3 9h18M9 9v12M15 9v12"/>',
    "live": '<circle cx="12" cy="12" r="2"/><path d="M7.8 7.8a6 6 0 0 0 0 8.4M16.2 7.8a6 6 0 0 1 0 8.4M4.9 4.9a10 10 0 0 0 0 14.2M19.1 4.9a10 10 0 0 1 0 14.2"/>',
    "chart": '<path d="M3 21h18"/><path d="M6 17v-5M11 17V7M16 17v-8M21 17V4"/>',
}


def line_icon(name: str) -> str:
    return (f'<svg class="ico" width="28" height="28" viewBox="0 0 24 24" fill="none" stroke="currentColor" '
            f'stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">{ICONS[name]}</svg>')


def gif_size(name: str) -> tuple[int, int]:
    head = (ASSETS / name).read_bytes()[:10]
    if head[:4] != b"GIF8":
        raise SystemExit(f"{name} is not a GIF")
    return int.from_bytes(head[6:8], "little"), int.from_bytes(head[8:10], "little")


# ---------------------------------------------------------------- code samples, copied from the README, which is tested
THREE = '''
from pivot_engine import create_tanstack_adapter, register_pivot_app
adapter = create_tanstack_adapter("duckdb://analytics.db")  # or snowflake://, oracle:// ...
register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="pivot", dev_unauthenticated=True)
'''
DB_TABS = [
    ("duckdb", "DuckDB", "Pooled cursors serve reads in parallel. Writes and DDL take turns.", '''
from pivot_engine import create_tanstack_adapter

adapter = create_tanstack_adapter("duckdb://analytics.db")      # file next to your app
adapter = create_tanstack_adapter("duckdb:///absolute/path.db")  # absolute path
adapter = create_tanstack_adapter("md:database")                 # MotherDuck
'''),
    ("snowflake", "Snowflake", "Runs through the Ibis driver. The table never leaves the warehouse.", '''
# pip install "ibis-framework[snowflake]"
adapter = create_tanstack_adapter("snowflake://user:pass@account/db/schema")

# Or bring your own Ibis connection
con = ibis.snowflake.connect(user="...", password="...", account="...", database="FINOPS/PUBLIC", warehouse="COMPUTE_WH")
warehouse = create_tanstack_adapter()
warehouse.load_data(con.table("CLOUD_COSTS"), "cloud_costs")
'''),
    ("googlebigquery", "BigQuery", "Runs through the Ibis driver.", '''
# pip install "ibis-framework[bigquery]"
adapter = create_tanstack_adapter("bigquery://project/dataset")
'''),
    ("postgresql", "PostgreSQL", "Runs through the Ibis driver.", '''
# pip install "ibis-framework[postgres]"
adapter = create_tanstack_adapter("postgresql://user:pass@host:5432/db")
'''),
    ("db", "Oracle", "A managed session pool serves reads in parallel. Parameterized queries bind per request.", '''
# pip install "ibis-framework[oracle]"
oracle = create_tanstack_adapter("oracle://user:pass@host:1521/service")
oracle.controller.register_sql_dataset(
    "positions",
    "SELECT desk, cob_date, pnl FROM position_history WHERE cob_date = :cob_date",
    schema={"desk": "string", "cob_date": "date", "pnl": "decimal(20, 4)"},
    parameters={"cob_date": {"type": "date", "default": "2026-12-01"}},
)
'''),
    ("databricks", "Databricks", "Runs through the Ibis driver. Credentials come from the environment.", '''
# pip install "ibis-framework[databricks]"
# Set DATABRICKS_HTTP_PATH and DATABRICKS_TOKEN in the environment first
adapter = create_tanstack_adapter("databricks://host")
'''),
    ("clickhouse", "ClickHouse", "Runs through the Ibis driver.", '''
# pip install "ibis-framework[clickhouse]"
adapter = create_tanstack_adapter("clickhouse://user:pass@host:8123/db")
'''),
    ("trino", "Trino", "Runs through the Ibis driver.", '''
# pip install "ibis-framework[trino]"
adapter = create_tanstack_adapter("trino://user@host:8080/catalog/schema")
'''),
    ("apacheparquet", "Files and DataFrames", "Files and DataFrames are copied into DuckDB. Lazy Ibis tables are registered without copying.", '''
import pandas as pd

adapter = create_tanstack_adapter(":memory:")
adapter.load_data(pd.read_parquet("sales.parquet"), "sales")  # or pandas.read_csv, Polars, PyArrow

# SQLite tables are copied into DuckDB
adapter.load_data({"connection_string": "sqlite://app.sqlite", "table": "orders", "materialize": True}, "orders")
'''),
]
SSRM_PY = '''
from pivot_engine import PivotRuntimeService
from pivot_engine.runtime import register_ssrm_api
from pivot_engine.transport.ssrm import SsrmOptions

service = PivotRuntimeService(adapter_getter=lambda: adapter)

register_ssrm_api(
    app,
    lambda: service,
    current_user_dependency=current_user,  # your FastAPI auth dependency
    dataset_authorizer=authorizer,         # see "Built for many users"
    options=SsrmOptions(record_keys={"sales": ("order_id",)}),
)
'''
SSRM_JS = '''
const gridOptions = {
  rowModelType: 'serverSide',
  getRowId: p => p.data.__ssrmId,
  columnDefs: [
    { field: 'region', rowGroup: true, hide: true,
      valueFormatter: p => (p.data?.__ssrmLabels ? p.data.__ssrmLabels.region ?? '(Blank)' : p.value) },
    { field: 'amount', aggFunc: 'sum' },
  ],
  serverSideDatasource: {
    getRows: params => fetch('/v1/ssrm/sales/rows', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(params.request),
    })
      .then(r => (r.ok ? r.json() : Promise.reject(r)))
      .then(params.success, params.fail),
  },
}
'''
RLS = '''
from pivot_engine import RuntimeDatasetAuthorizer

authorizer = RuntimeDatasetAuthorizer({
    "sales": {
        "roles": {"analyst"},
        "operations": {"read", "export"},
        # A user with attributes={"regions": ["EMEA"]} only sees rows where region is EMEA
        "rowSecurity": {"mode": "claims", "claims": {"regions": "region"}},
    },
})
'''
LIVE = '''
DashTanstackPivot(
    id="pivot", table="orders", serverSide=True,
    rowFields=["region"], valConfigs=[{"field": "amount", "agg": "sum"}],
    streamingConfig={"enabled": True, "transport": "dash", "cadenceMs": 250},
)

# Call this from your Kafka consumer, database trigger or CDC job
adapter.push_stream_changes("orders", [{"order_id": 1, "amount": 99.0}], mode="update", key_fields=["order_id"])
'''
CLIENT = '''
from pivot_engine import configure_pivot_execution

execution = configure_pivot_execution(data=df, execution_mode="auto")
DashTanstackPivot(
    id="pivot", rowFields=["region", "country"], valConfigs=[{"field": "revenue", "agg": "sum"}],
    **{key: execution[key] for key in ("data", "table", "serverSide", "performanceConfig")},
)
'''
QS_DASH = '''
import pandas as pd
from dash import Dash, html
from pivot_engine import create_tanstack_adapter, register_pivot_app
from serverside_pivot import DashTanstackPivot

adapter = create_tanstack_adapter(":memory:")
adapter.load_data(pd.DataFrame({
    "region": ["Americas", "Americas", "Europe", "Europe"], "country": ["USA", "Canada", "Germany", "France"],
    "year": ["2024", "2025", "2024", "2025"], "revenue": [150000, 90000, 130000, 110000],
}), "sales")

app = Dash(__name__)
app.layout = html.Div(DashTanstackPivot(
    id="pivot", table="sales", serverSide=True,
    rowFields=["region", "country"], colFields=["year"],
    valConfigs=[{"field": "revenue", "agg": "sum", "format": "currency", "label": "Revenue"}],
    style={"height": "700px"},
))

# Local development only: use runtime_dataset_authorizer in production
register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="pivot", dev_unauthenticated=True)

if __name__ == "__main__":
    app.run(debug=True)
'''
QS_ST_APP = '''
# app.py (start it with: streamlit run app.py)
import streamlit as st
from streamlit_serverside_pivot import pivot_routes

app = st.App("dashboard.py", routes=pivot_routes())
'''
QS_ST_DASH = '''
# dashboard.py
import pandas as pd
import streamlit as st
from pivot_engine import create_tanstack_adapter
from streamlit_serverside_pivot import st_serverside_pivot

st.set_page_config(layout="wide")

@st.cache_resource
def get_adapter():
    adapter = create_tanstack_adapter(":memory:")
    adapter.load_data(pd.DataFrame({
        "region": ["Americas", "Americas", "Europe", "Europe"], "country": ["USA", "Canada", "Germany", "France"],
        "year": ["2024", "2025", "2024", "2025"], "revenue": [150000, 90000, 130000, 110000],
    }), "sales")
    return adapter

st_serverside_pivot(
    adapter=get_adapter(), table="sales",
    row_fields=["region", "country"], col_fields=["year"],
    val_configs=[{"field": "revenue", "agg": "sum", "label": "Revenue"}],
    key="sales-pivot",
)
'''
QS_REACT = '''
import { HttpPivotTransport, LatestViewportScheduler, PivotWorkspace } from 'serverside_pivot/react';

const transport = new LatestViewportScheduler(
  new HttpPivotTransport({ endpoint: 'http://localhost:8765/v1/runtime' })
);

export const Sales = () => (
  <div style={{ height: '700px' }}>
    <PivotWorkspace
      table="sales" serverSide transport={transport} defaultTheme="bloomberg"
      rowFields={['region', 'country']} colFields={['year']}
      valConfigs={[{ field: 'revenue', agg: 'sum', label: 'Revenue' }]}
    />
  </div>
);
'''

SHOW = [
    ("Expand and collapse", "demo_expand_collapse.gif", "Expand and collapse a hierarchy, with data bars in the columns.", "Bloomberg Black theme", "examples/demo_trader.py"),
    ("Build a chart", "demo_graph_creation.gif", "Build a chart from the toolbar and dock it next to the pivot.", "Dark theme", "examples/demo_saas.py"),
    ("Sparklines in cells", "demo_inline_cell_chart.gif", "Put sparklines in cells, then open the detail graph.", "Light theme", "examples/demo_hr.py"),
]
DEMOS = [
    ("python examples/demo_trader.py", "Trading risk with live ticks and a baseline comparison", "8051"),
    ("python examples/demo_showcase_hub.py", "Trading, HR and SaaS dashboards in one tabbed app", "8054"),
    ("python examples/demo_cloud_warehouse.py", "Warehouse pushdown and a dialect inspector", "8055"),
    ("python examples/demo_clientside_version.py", "Browser mode against server mode", "8056"),
]


def tabs(prefix: str, labels: list[str]) -> str:
    return "".join(
        f'<button role="tab" id="t-{prefix}-{i}" aria-controls="p-{prefix}-{i}" aria-selected="{str(i == 0).lower()}" '
        f'tabindex="{0 if i == 0 else -1}">{label}</button>' for i, label in enumerate(labels))


def render_page() -> str:
    f = load_figures()
    pillars = [
        ("db", "Connect any database", "DuckDB, Snowflake, BigQuery, Oracle, PostgreSQL, ClickHouse, Databricks, Trino, MotherDuck, MySQL and SQL Server, plus Parquet, CSV, SQLite, pandas, Polars and Arrow.", "#databases"),
        ("users", "Built for many users", "Pooled DuckDB and Oracle connections, memory and query budgets per tenant, more workers through Redis, and row-level security.", "#users"),
        ("speed", "Faster than AG Grid SSRM", f"Wins {f['wins'].replace('/', ' of ')} benchmark scenarios at 200k, 1M and 10M rows, with all {f['cells']} compared cells identical.", "#performance"),
        ("plug", "Drop-in AG Grid SSRM backend", "Keep your AG Grid Enterprise 36.2 grid. register_ssrm_api answers its grouping, pivoting, sorting, filtering and paging requests.", "#aggrid"),
        ("live", "Real-time live updates", "Snapshot-to-live handoff with no missed changes, over SSE, WebSockets or Dash, with push or poll CDC, Pause Live and Freeze Snapshot.", "#live"),
        ("chart", "A complete BI suite", "Pivot, tree, table and report views, 23 chart types, sparklines, formulas, a DuckDB-WASM browser mode, 11 themes and cancellable exports.", "#more"),
    ]
    more = [
        ("Views", "Pivot, parent-child tree (balanced or ragged), flat table, and report mode with custom period axes."),
        ("Large grids", "Row and column virtualization, prefetching, and cancellation of outdated requests."),
        ("Charts", "23 types in 11 families, from bar, waterfall and Sankey to 3D. Dock or float them beside the grid."),
        ("In cells", "Sparklines (line, area, column), data bars and color scales."),
        ("Formulas", "Calculated measures such as [revenue] - [cost], plus percent of row, column, parent and grand total."),
        ("Sort and layout", "Multi-column, absolute and tenor sorting (1M, 3M, 1Y), row and column pinning, drag and drop fields."),
        ("Filter and drill", "Date, numeric and multi-select filters, and drill-through to source rows in a modal, drawer, side panel or inline."),
        ("Themes", "11 built in, with --sp-* CSS variables for your own."),
        ("Saved views", "Layouts and reports persist across reloads."),
        ("Exports", "CSV and XLSX downloads with progress and cancel. The clipboard carries TSV and HTML."),
        ("Code quality", f"Strict TypeScript across the frontend, checkJs on every JavaScript file, and {f['cases']} browser cases."),
    ]
    quick = [
        ("dash", "Dash", 'pip install "serverside-pivot[dash]"', code(QS_DASH),
         "<p>Without <code>dev_unauthenticated=True</code>, reads are denied until you pass a dataset policy. Use it for local development only.</p>"),
        ("streamlit", "Streamlit", 'pip install "serverside-pivot[streamlit]"',
         '<p class="note">Create two files. <code>app.py</code> adds the pivot\'s API to the Streamlit server, so there is no second server to run.</p>'
         + code(QS_ST_APP) + code(QS_ST_DASH),
         "<ul><li>Needs Streamlit 1.57 or later. Streamlit marks <code>st.App</code> as experimental.</li>"
         "<li>Scrolling and expanding do not rerun your script.</li>"
         "<li>Each browser session can read and export only the tables its script rendered. Everyone who can open the page sees the whole table, so give users different tables or databases to show them different rows.</li>"
         "<li><code>\":memory:\"</code> adapters share one database, so name them apart, for example <code>\":memory:team_a\"</code>.</li>"
         "<li>Call <code>st.session_state.clear()</code> when logging a user out.</li></ul>"),
        ("react", "React", "npm install serverside_pivot", code(QS_REACT, "tsx"),
         f'<p>The endpoint is a FastAPI app with <code>register_runtime_http_transport</code> (<code>pip install "serverside-pivot[api]"</code>). '
         f'<a href="{BLOB}examples/flagship_runtime_server.py">flagship_runtime_server.py</a> is a complete example.</p>'),
        ("aggrid", "AG Grid SSRM", 'pip install "serverside-pivot[api]"', code(SSRM_PY) + code(SSRM_JS, "js"),
         f'<p>The <a href="{BLOB}docs/architecture/AG_GRID_SSRM.md">SSRM guide</a> covers Set Filters, pivot mode, custom column IDs and paging.</p>'),
    ]
    hosts = [("dash", "plotly", "Dash"), ("streamlit", "streamlit", "Streamlit"), ("react", "react", "React"), ("aggrid", "grid", "AG Grid SSRM")]
    mark = ('<svg width="28" height="28" viewBox="0 0 24 24" aria-hidden="true"><rect width="24" height="24" rx="5" fill="var(--red)"/>'
            '<path transform="translate(2.4 2.4) scale(.8)" fill="#fff" d="M13.5 2 5 13.2h5.6L9.4 22 19 10.2h-5.8L13.5 2z"/></svg>')
    live_w, live_h = gif_size("demo_live_updates.gif")
    subs = {
        "SITE_URL": SITE_URL, "GH": GH, "BLOB": BLOB, "MARK": mark,
        "F_WINS": f["wins"], "F_BEST": f["best"], "F_CELLS": f["cells"], "F_CASES": f["cases"],
        "HOST_CHIPS": "".join(f'<a class="chip" href="#quickstart" data-qs="{k}">{logo(s)}<span>{n}</span></a>' for k, s, n in hosts),
        "PILLARS": "".join(f'<a class="pillar" href="{h}">{line_icon(i)}<h3>{t}</h3><p>{html.escape(d)}</p></a>' for i, t, d, h in pillars),
        "DB_TABS": tabs("db", [f"{logo(s, 16)}{n}" for s, n, _, _ in DB_TABS]),
        "DB_PANELS": "".join(
            f'<div role="tabpanel" id="p-db-{i}" aria-labelledby="t-db-{i}"{"" if i == 0 else " hidden"}>'
            f'<p class="note">{html.escape(note)}</p>{code(src)}</div>' for i, (_, _, note, src) in enumerate(DB_TABS)),
        "CONNECT": connect(PALETTES["inline"], inline=True),
        "THREE": code(THREE), "SSRM_PY": code(SSRM_PY), "SSRM_JS": code(SSRM_JS, "js"), "RLS": code(RLS),
        "LIVE": code(LIVE), "CLIENT": code(CLIENT),
        "SHOW_TABS": tabs("sh", [f"<b>{t}</b><span>{html.escape(d)}</span>" for t, _, d, _, _ in SHOW]),
        "SHOW_PANELS": "".join(
            f'<figure role="tabpanel" id="p-sh-{i}" aria-labelledby="t-sh-{i}"{"" if i == 0 else " hidden"}>'
            f'<div class="frame"><img {"src" if i == 0 else "data-src"}="assets/{g}" width="{gif_size(g)[0]}" '
            f'height="{gif_size(g)[1]}" alt="{html.escape(d)}" loading="lazy"></div>'
            f'<figcaption>{th}, recorded from <a href="{BLOB}{src}">{src.split("/")[-1]}</a></figcaption></figure>'
            for i, (_, g, d, th, src) in enumerate(SHOW)),
        "MORE": "".join(f'<div><h3>{t}</h3><p>{html.escape(d)}</p></div>' for t, d in more),
        "QS_TABS": "".join(
            f'<button role="tab" id="t-qs-{k}" aria-controls="p-qs-{k}" aria-selected="{str(i == 0).lower()}" '
            f'tabindex="{0 if i == 0 else -1}">{n}</button>' for i, (k, n, _, _, _) in enumerate(quick)),
        "QS_PANELS": "".join(
            f'<div role="tabpanel" id="p-qs-{k}" aria-labelledby="t-qs-{k}"{"" if i == 0 else " hidden"}>'
            f'<div class="cmd"><code>{html.escape(inst)}</code><button class="copy" type="button" data-text="{html.escape(inst)}">Copy</button></div>'
            f'{body}<div class="after">{after}</div></div>' for i, (k, n, inst, body, after) in enumerate(quick)),
        "DEMOS": "".join(f'<tr><td><code>{c}</code></td><td>{d}</td><td>{p}</td></tr>' for c, d, p in DEMOS),
        "BENCH": json.dumps(load_benchmark(), ensure_ascii=False).replace("</", "<\\/"),
        "LIVE_W": str(live_w), "LIVE_H": str(live_h),
    }
    page = (HERE / "template.html").read_text(encoding="utf-8")
    for key, value in subs.items():
        page = page.replace("{{" + key + "}}", value)
    left = sorted(set(re.findall(r"\{\{[A-Z_0-9]+\}\}", page)))
    if left:
        raise SystemExit(f"template.html has placeholders that build.py does not fill: {left}")
    return page


def build_site(out: Path) -> None:
    if out.exists():
        shutil.rmtree(out)
    (out / "assets").mkdir(parents=True)
    (out / "index.html").write_text(render_page(), encoding="utf-8", newline="\n")
    for name in SITE_ASSETS:
        shutil.copyfile(ASSETS / name, out / "assets" / name)
    print(f"website written to {out}")


def build_readme(check: bool) -> int:
    stale = []
    for name, text in readme_files().items():
        path = ASSETS / name
        if path.exists() and path.read_text(encoding="utf-8") == text:
            continue
        if check:
            stale.append(name)
        else:
            path.write_text(text, encoding="utf-8", newline="\n")
            print(f"wrote docs/assets/{name}")
    if stale:
        print("Out of date, run `python scripts/site/build.py readme`: " + ", ".join(stale), file=sys.stderr)
        return 1
    return 0


def find_chrome() -> str:
    candidates = [os.environ.get("CHROME", ""), shutil.which("google-chrome") or "", shutil.which("chromium") or "",
                  shutil.which("chrome") or "", r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"]
    for c in candidates:
        if c and Path(c).exists():
            return c
    raise SystemExit("Chrome not found: set CHROME to its path")


def build_social_card() -> None:
    from visuals import social_card

    with tempfile.TemporaryDirectory() as tmp:
        page = Path(tmp) / "card.html"
        page.write_text("<!DOCTYPE html><style>html,body{margin:0;background:#0e0e0e}svg{display:block}</style>"
                        + social_card(), encoding="utf-8")
        subprocess.run([find_chrome(), "--headless=new", "--disable-gpu", "--hide-scrollbars",
                        "--force-device-scale-factor=1", "--window-size=1200,630",
                        f"--user-data-dir={Path(tmp) / 'profile'}", f"--screenshot={ASSETS / 'social-card.png'}",
                        page.as_uri()], check=True, capture_output=True, timeout=60)
    print("wrote docs/assets/social-card.png")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    readme = sub.add_parser("readme", help="rewrite the README visuals in docs/assets")
    readme.add_argument("--check", action="store_true", help="fail instead of writing when a file is out of date")
    site = sub.add_parser("site", help="build the website")
    site.add_argument("--out", type=Path, default=ROOT / "_site")
    sub.add_parser("social-card", help="redraw docs/assets/social-card.png with Chrome")
    args = parser.parse_args()
    if args.command == "readme":
        return build_readme(args.check)
    if args.command == "site":
        build_site(args.out.resolve())
    else:
        build_social_card()
    return 0


if __name__ == "__main__":
    sys.exit(main())
