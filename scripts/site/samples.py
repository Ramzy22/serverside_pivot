"""Code samples of the website, llms.txt and the agent skill. The Python ones also appear in the README or were run as shown."""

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
from fastapi import FastAPI
from pivot_engine import PivotRuntimeService, create_tanstack_adapter
from pivot_engine.runtime import register_ssrm_api
from pivot_engine.transport.ssrm import SsrmOptions

app = FastAPI()
adapter = create_tanstack_adapter("duckdb://analytics.db")
service = PivotRuntimeService(adapter_getter=lambda: adapter)

register_ssrm_api(
    app,
    lambda: service,
    current_user_dependency=current_user,  # your FastAPI auth dependency
    dataset_authorizer=authorizer,         # a RuntimeDatasetAuthorizer policy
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
# The pilot page. The case was run as shown on 20,000 made-up orders, and the report is its output.
PILOT_CASE = '''{
  "name": "Second page inside South, one quarter",
  "request": {
    "startRow": 10, "endRow": 20,
    "rowGroupCols": [
      {"id": "region", "field": "region"},
      {"id": "customer", "field": "customer"}
    ],
    "groupKeys": ["South"],
    "valueCols": [
      {"id": "amount", "field": "amount", "aggFunc": "sum"}
    ],
    "filterModel": {
      "quarter": {"filterType": "set", "values": ["2026-Q1"]}
    },
    "sortModel": [{"colId": "amount", "sort": "desc"}]
  }
}'''
PILOT_SQL = '''SELECT customer, sum(amount) AS amount
FROM data
WHERE region = 'South' AND quarter = '2026-Q1'
GROUP BY customer
ORDER BY amount DESC, customer'''
PILOT_REPORT = [["Second page inside South, one quarter", "pass", "6"],
                ["The same, with the SQL one cent off", "FAIL: row 0, amount: got 24275.00, expected 24275.01", "1"]]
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
    "region": ["Americas", "Americas", "Europe", "Europe"],
    "country": ["USA", "Canada", "Germany", "France"],
    "year": ["2024", "2025", "2024", "2025"],
    "revenue": [150000, 90000, 130000, 110000],
}), "sales")

app = Dash(__name__)
app.layout = html.Div(DashTanstackPivot(
    id="pivot", table="sales", serverSide=True,
    rowFields=["region", "country"], colFields=["year"],
    valConfigs=[{"field": "revenue", "agg": "sum",
                 "format": "currency", "label": "Revenue"}],
    style={"height": "700px"},
))

# Local development only: use runtime_dataset_authorizer in production
register_pivot_app(
    app, adapter_getter=lambda: adapter,
    pivot_id="pivot", dev_unauthenticated=True,
)

if __name__ == "__main__":
    app.run()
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
QS_REACT_BROWSER = '''
import { ClientPivotTransport, PivotWorkspace } from 'serverside_pivot/react';

const orders = [
  { region: 'Americas', country: 'USA', year: '2025', revenue: 150000 },
  { region: 'Europe', country: 'Germany', year: '2025', revenue: 130000 },
];
const transport = new ClientPivotTransport({ tableName: 'orders', data: orders });

export const Orders = () => (
  <div style={{ height: '700px' }}>
    <PivotWorkspace
      table="orders" transport={transport}
      rowFields={['region', 'country']} colFields={['year']}
      valConfigs={[{ field: 'revenue', agg: 'sum', label: 'Revenue', format: 'currency' }]}
    />
  </div>
);
'''
LIVE_REACT = '''
<PivotWorkspace
  table="positions" transport={transport} rowFields={['desk']}
  valConfigs={[{ field: 'pnl', agg: 'sum' }]}
  streamingConfig={{ enabled: true, transport: 'client', keyFields: ['id'] }}
/>

// Whenever your feed sends changed rows (whole rows, matched by id)
transport.applyStreamUpdates({ mode: 'update', keyFields: ['id'], rows: [{ id: 7, desk: 'Power', pnl: 1250 }] });
'''
DUCKDB_MAKE = '''
# make_db.py
import duckdb

with duckdb.connect("analytics.db") as con:
    con.sql("""
        CREATE OR REPLACE TABLE orders AS
        SELECT i AS order_id,
               ['Americas', 'Europe', 'Asia Pacific'][1 + i % 3] AS region,
               ['Online', 'Retail', 'Partner'][1 + (i // 3) % 3] AS channel,
               CAST(2024 + (i // 9) % 3 AS VARCHAR) AS year,
               round(20 + (i * 7919) % 500, 2) AS amount
        FROM range(1000000) t(i)
    """)
'''
DUCKDB_APP = '''
# app.py
from dash import Dash, html
from pivot_engine import create_tanstack_adapter, register_pivot_app
from serverside_pivot import DashTanstackPivot

adapter = create_tanstack_adapter("duckdb://analytics.db")

app = Dash(__name__)
app.layout = html.Div(DashTanstackPivot(
    id="pivot", table="orders", serverSide=True,
    rowFields=["region", "channel"], colFields=["year"],
    valConfigs=[{"field": "amount", "agg": "sum", "format": "currency", "label": "Amount"}],
    style={"height": "700px"},
))
# Local development only: use runtime_dataset_authorizer in production
register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="pivot", dev_unauthenticated=True)

if __name__ == "__main__":
    app.run()
'''
DEMOS = [
    ("python examples/demo_trader.py", "Trading risk with live ticks and a baseline comparison", "8051"),
    ("python examples/demo_showcase_hub.py", "Trading, HR and SaaS dashboards in one tabbed app", "8054"),
    ("python examples/demo_cloud_warehouse.py", "Warehouse pushdown and a dialect inspector", "8055"),
    ("python examples/demo_clientside_version.py", "Browser mode against server mode", "8056"),
]

# Complete one-file apps for the "Run it on your PC" windows. Each one runs as written with serverside-pivot[dash].
# app.run() has no debug=True: version 0.4.4 leaves the grid blank in Dash's debug mode.
_RUN_END = '''
app = Dash(__name__)
app.layout = DashTanstackPivot(
    id="pivot", table="{table}", serverSide=True, defaultTheme="dark",
{options}
    themeOverrides={{"primary": "#FF2E48", "select": "rgba(255,46,72,0.18)"}}, viewState={{"sidebarOpen": True}},
    style={{"height": "95vh"}},
)

# Fine on your own PC. Set access rules before you share the app.
register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="pivot", dev_unauthenticated=True)
{before}
if __name__ == "__main__":
    app.run()
'''
_RUN_IMPORTS = '''import numpy as np
import pandas as pd
from dash import Dash
from pivot_engine import create_tanstack_adapter, register_pivot_app
from serverside_pivot import DashTanstackPivot
'''
RUN_TRADING = "import threading\nimport time\nfrom types import SimpleNamespace\n\n" + _RUN_IMPORTS.replace(
    "import create_tanstack_adapter, register_pivot_app", "import RuntimeDatasetAuthorizer, create_tanstack_adapter, register_pivot_app") + '''
# 4,000 simulated positions
rng = np.random.default_rng(7)
desks = {"Power": "Energy", "Gas": "Energy", "Oil": "Energy", "Base": "Metals", "Precious": "Metals",
         "Delta One": "Equities", "Volatility": "Equities", "Swaps": "Rates", "Govies": "Rates"}
positions = pd.DataFrame({
    "id": range(4000),
    "desk": rng.choice(list(desks), 4000),
    "region": rng.choice(["Americas", "APAC", "EMEA"], 4000),
    "exposure": rng.lognormal(9.9, 1.1, 4000).round(),
})
positions["asset_class"] = positions["desk"].map(desks)
positions["pnl"] = (positions["exposure"] * rng.normal(0.005, 0.02, 4000)).round()

adapter = create_tanstack_adapter(":memory:")
adapter.load_data(positions, "positions")
# Live updates are only sent to a known user. Return your signed-in user here before you share the app.
me = SimpleNamespace(id="me", role="trader", attributes={})
opening = adapter.capture_baseline("positions", label="App started", principal=me)
''' + _RUN_END.format(table="positions", options='''    rowFields=["asset_class", "desk"], colFields=["region"],
    valConfigs=[{"field": "exposure", "agg": "sum", "label": "Exposure", "format": "currency"},
                {"field": "pnl", "agg": "sum", "label": "PnL", "format": "currency"}],
    expanded={"Energy": True, "Metals": True},
    streamingConfig={"enabled": True, "transport": "dash", "cadenceMs": 250},
    diffConfig={"enabled": True, "baselineId": opening.snapshot_id, "baselineLabel": opening.label, "displayMode": "split"},''',
    before='''

def feed():
    """Move twelve positions every second. Replace this with your own feed."""
    while True:
        time.sleep(1)
        moved = positions.sample(12).index
        positions.loc[moved, "pnl"] += (positions.loc[moved, "exposure"] * rng.normal(0, 0.012, 12)).round()
        adapter.push_stream_changes("positions", positions.loc[moved].to_dict("records"), mode="update", key_fields=["id"])

''').replace('if __name__ == "__main__":\n', 'if __name__ == "__main__":\n    threading.Thread(target=feed, daemon=True).start()\n').replace(
    '''# Fine on your own PC. Set access rules before you share the app.
register_pivot_app(app, adapter_getter=lambda: adapter, pivot_id="pivot", dev_unauthenticated=True)
''', '''register_pivot_app(
    app, adapter_getter=lambda: adapter, pivot_id="pivot",
    runtime_principal_getter=lambda request: me,
    runtime_dataset_authorizer=RuntimeDatasetAuthorizer({
        "positions": {"roles": {"trader"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}},
    }),
)
''')
RUN_SALES = _RUN_IMPORTS + '''
# 20,000 simulated orders over eight quarters
rng = np.random.default_rng(11)
size = {"Enterprise": 5200, "Mid-market": 1900, "Small business": 420}
margin = {"Platform": 0.62, "Analytics": 0.71, "Integrations": 0.55, "Support": 0.38}
orders = pd.DataFrame({
    "segment": rng.choice(list(size), 20000),
    "product": rng.choice(list(margin), 20000),
    "region": rng.choice(["Americas", "Europe", "Asia Pacific"], 20000),
    "quarter": rng.choice([f"{year} Q{q}" for year in (2025, 2026) for q in (1, 2, 3, 4)], 20000),
})
orders["revenue"] = (orders["segment"].map(size) * rng.lognormal(0, 0.5, 20000)).round()
orders["cost"] = (orders["revenue"] * (1 - orders["product"].map(margin))).round()

adapter = create_tanstack_adapter(":memory:")
adapter.load_data(orders, "orders")
''' + _RUN_END.format(table="orders", options='''    rowFields=["segment", "product"], colFields=["quarter"],
    valConfigs=[{"field": "revenue", "agg": "sum", "label": "Revenue", "format": "currency"},
                {"field": "cost", "agg": "sum", "label": "Cost", "format": "currency"},
                {"field": "margin", "agg": "formula", "label": "Margin", "format": "percent",
                 "formula": "([revenue] - [cost]) / [revenue]"}],
    expanded={"Enterprise": True},''', before="")
RUN_CLOUD = _RUN_IMPORTS + '''
# 20,000 simulated billing lines
rng = np.random.default_rng(23)
price = {("Snowflake", "Compute"): 90, ("Snowflake", "Storage"): 14, ("BigQuery", "Analysis"): 70,
         ("BigQuery", "Storage"): 11, ("Databricks", "Jobs"): 62, ("Databricks", "SQL warehouse"): 55}
lines = pd.DataFrame([list(price)[i] for i in rng.integers(0, len(price), 20000)], columns=["provider", "service"])
lines["team"] = rng.choice(["Finance", "Marketing", "Risk", "Product"], 20000)
lines["month"] = rng.choice([f"2026-{month:02}" for month in range(1, 7)], 20000)
lines["spend"] = [price[key] for key in zip(lines["provider"], lines["service"])] * rng.lognormal(0, 0.7, 20000)

adapter = create_tanstack_adapter(":memory:")
adapter.load_data(lines, "costs")
''' + _RUN_END.format(table="costs", options='''    rowFields=["provider", "service"], colFields=["month"],
    valConfigs=[{"field": "spend", "agg": "sum", "label": "Spend", "format": "currency"}],
    expanded={"Snowflake": True},''', before="")
RUN_FILE = _RUN_IMPORTS.replace("import numpy as np\n", "") + '''
# Put your file next to app.py and write its name here.
# For Parquet, use pd.read_parquet. For Excel, use pd.read_excel and run: pip install openpyxl
data = pd.read_csv("your_file.csv")

numbers = list(data.select_dtypes("number").columns)
texts = [column for column in data.columns if column not in numbers]

adapter = create_tanstack_adapter(":memory:")
adapter.load_data(data, "data")
''' + _RUN_END.format(table="data", options='''    rowFields=texts[:2], colFields=[],
    valConfigs=[{"field": column, "agg": "sum", "label": column} for column in numbers[:3]],''', before="")
