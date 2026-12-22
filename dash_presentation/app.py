"""
app.py - Enterprise Grade Server-Side Pivot Table
Integrates DashTanstackPivot (serverside-pivot) with pivot-engine backend.
"""
import json
import os
import sys
import threading
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

# Ensure the local pivot_engine package takes priority over any stale installs.
_PE_DIR = _REPO_ROOT / "serverside_pivot" / "pivot_engine"
if _PE_DIR.is_dir() and str(_PE_DIR) not in sys.path:
    sys.path.insert(0, str(_PE_DIR))

import pyarrow as pa
import pyarrow.parquet as pq
from dash import Dash, Input, Output, dcc, html, no_update

from serverside_pivot import DashTanstackPivot
from pivot_engine import create_tanstack_adapter, register_pivot_app

_DEBUG_OUTPUT = os.environ.get("PIVOT_DEBUG_OUTPUT", "0").lower() in {"1", "true", "yes"}
_DASH_DEBUG = os.environ.get("PIVOT_DASH_DEBUG", "0").lower() in {"1", "true", "yes"}
_EAGER_LOAD_ON_START = os.environ.get("PIVOT_EAGER_LOAD", "1").lower() in {"1", "true", "yes"}
try:
    _PROFILER_SLOW_REQUEST_MS = max(
        1.0,
        float(os.environ.get("PIVOT_PROFILER_SLOW_REQUEST_MS", "250") or 250),
    )
except (TypeError, ValueError):
    _PROFILER_SLOW_REQUEST_MS = 250.0
_DATA_DIR = Path(__file__).resolve().parent / "data"
_TRADER_HISTORY_PATH = _DATA_DIR / "nasdaq_trader_demo_history.parquet"
_TRADER_SNAPSHOT_PATH = _DATA_DIR / "nasdaq_trader_demo_snapshot.parquet"
_TRADER_METADATA_PATH = _DATA_DIR / "nasdaq_trader_demo_metadata.json"


def _load_trader_dataset_metadata():
    if not _TRADER_METADATA_PATH.exists():
        return {}
    try:
        return json.loads(_TRADER_METADATA_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}


_TRADER_AVAILABLE_FIELDS = [
    "trade_date",
    "desk",
    "strategy",
    "asset_class",
    "instrument_type",
    "sector",
    "symbol",
    "underlier",
    "instrument",
    "expiry",
    "option_right",
    "strike",
    "multiplier",
    "position_qty",
    "price",
    "prev_price",
    "day_return",
    "price_norm_20d",
    "volume",
    "adv20_shares",
    "realized_vol_20d",
    "market_value",
    "gross_exposure",
    "net_exposure",
    "day_pnl",
    "mtd_pnl",
    "cum_pnl_20d",
    "price_20d",
    "day_pnl_20d",
    "volume_20d",
    "market_value_20d",
    "pnl_20d",
    "delta_usd",
    "gamma_usd",
    "vega_usd",
    "theta_usd",
    "beta_adj_exposure",
    "adv_pct",
    "scenario_pnl_1pct",
]
_TRADER_LOOKBACK_DAYS = 20
_TRADER_LATEST_DATE = "latest"
_TRADER_TIMELINE_META = f"Frozen Yahoo snapshot · {_TRADER_LOOKBACK_DAYS} sessions ending {_TRADER_LATEST_DATE}"
_TRADER_CURRENT_META = f"Latest book snapshot · {_TRADER_LATEST_DATE}"

_TRADER_SERIES_POINT_FIELDS = [
    ("price_20d", "price"),
    ("day_pnl_20d", "day_pnl"),
    ("volume_20d", "volume"),
    ("market_value_20d", "market_value"),
    ("pnl_20d", "cum_pnl_20d"),
]

_TRADER_SPARKLINE_FIELDS = {
    "price_20d": {"source": "field", "displayMode": "trend", "type": "line", "metric": "last", "showCurrentValue": True, "showDelta": True},
    "pnl_20d": {"source": "field", "displayMode": "trend", "type": "area", "metric": "last", "showCurrentValue": True, "showDelta": True},
    "volume_20d": {"source": "field", "displayMode": "trend", "type": "column", "metric": "sum", "showCurrentValue": True, "showDelta": True},
    "market_value_20d": {"source": "field", "displayMode": "value", "type": "line", "metric": "last", "showCurrentValue": True, "showDelta": True},
    "day_pnl_20d": {"source": "field", "displayMode": "trend", "type": "area", "metric": "last", "showCurrentValue": True, "showDelta": True},
}

_TRADER_PRIMARY_CHART_PANES = [
    {
        "id": "chart-pane-momentum",
        "name": "Momentum Board",
        "chartTitle": "Momentum Board",
        "source": "pivot",
        "chartType": "sparkline",
        "barLayout": "grouped",
        "axisMode": "vertical",
        "orientation": "rows",
        "hierarchyLevel": "all",
        "rowLimit": 14,
        "columnLimit": 10,
        "width": 450,
        "chartHeight": 260,
        "sortMode": "natural",
        "interactionMode": "focus",
        "serverScope": "viewport",
        "size": 1,
        "floating": True,
        "floatingRect": {"left": 36, "top": 34, "width": 470, "height": 430},
    },
    {
        "id": "chart-pane-risk-tree",
        "name": "Risk Tree",
        "chartTitle": "Risk Tree",
        "source": "pivot",
        "chartType": "icicle",
        "barLayout": "grouped",
        "axisMode": "vertical",
        "orientation": "rows",
        "hierarchyLevel": "all",
        "rowLimit": 18,
        "columnLimit": 12,
        "width": 470,
        "chartHeight": 260,
        "sortMode": "natural",
        "interactionMode": "focus",
        "serverScope": "viewport",
        "size": 1,
        "floating": True,
        "floatingRect": {"left": 532, "top": 34, "width": 500, "height": 430},
    },
    {
        "id": "chart-pane-pnl-drivers",
        "name": "PnL Drivers",
        "chartTitle": "PnL Drivers",
        "source": "pivot",
        "chartType": "waterfall",
        "barLayout": "grouped",
        "axisMode": "vertical",
        "orientation": "rows",
        "hierarchyLevel": "all",
        "rowLimit": 12,
        "columnLimit": 10,
        "width": 520,
        "chartHeight": 250,
        "sortMode": "natural",
        "interactionMode": "focus",
        "serverScope": "viewport",
        "size": 1,
        "floating": True,
        "floatingRect": {"left": 220, "top": 458, "width": 560, "height": 400},
    },
]


# --- 2. Data Loading (Simulation) ---
def load_initial_data(adapter):
    if _DEBUG_OUTPUT:
        print(f"Loading frozen trader datasets from {_DATA_DIR}...")
    if not _TRADER_HISTORY_PATH.exists() or not _TRADER_SNAPSHOT_PATH.exists():
        raise FileNotFoundError(
            "Missing trader presentation datasets. Run "
            "`pip install yfinance` and `python scripts/generate_nasdaq_trader_demo_dataset.py` first."
        )

    trader_history_table = pq.read_table(_TRADER_HISTORY_PATH)
    trader_snapshot_table = pq.read_table(_TRADER_SNAPSHOT_PATH)
    trader_series_table = trader_history_table.sort_by([("symbol", "ascending"), ("trade_date", "ascending")])
    sparkline_point_type = pa.struct([("x", pa.string()), ("y", pa.float64())])
    for series_field, value_field in _TRADER_SERIES_POINT_FIELDS:
        series_points = pa.array(
            [
                {"x": row.get("trade_date"), "y": row.get(value_field)}
                for row in trader_series_table.select(["trade_date", value_field]).to_pylist()
            ],
            type=sparkline_point_type,
        )
        trader_series_table = trader_series_table.append_column(series_field, series_points)
    adapter.controller.load_data_from_arrow("nasdaq_trader_demo_history", trader_history_table)
    adapter.controller.load_data_from_arrow("nasdaq_trader_demo_pnl_series", trader_series_table)
    adapter.controller.load_data_from_arrow("nasdaq_trader_demo_snapshot", trader_snapshot_table)
    # Keep the original example table name for the sparkline contract/demo surface.
    adapter.controller.load_data_from_arrow("sparkline_demo_data", trader_history_table)
    if _DEBUG_OUTPUT:
        print(
            "Trader datasets loaded: "
            f"{trader_history_table.num_rows} history rows, "
            f"{trader_snapshot_table.num_rows} snapshot rows."
        )

    tenor_table = pa.Table.from_pydict(
        {
            "book": ["FI", "FI", "FI", "FI", "FI", "FX", "FX", "FX", "FX", "FX"],
            "tenor": ["1M", "2W", "1D", "6Y", "3M", "1M", "2W", "1D", "6Y", "10Y"],
            "rate": [0.0310, 0.0280, 0.0250, 0.0450, 0.0340, 0.0290, 0.0270, 0.0240, 0.0430, 0.0510],
            "notional": [120.0, 80.0, 150.0, 60.0, 100.0, 90.0, 110.0, 130.0, 70.0, 50.0],
        }
    )
    adapter.controller.load_data_from_arrow("tenor_data", tenor_table)

    curve_pillar_table = pa.Table.from_pydict(
        {
            "desk": ["Rates", "Rates", "Rates", "Rates", "Rates", "Credit", "Credit", "Credit", "Credit", "Credit"],
            "Curve Pillar": ["1M", "2W", "1D", "6Y", "3M", "1M", "2W", "1D", "6Y", "10Y"],
            "__sortkey__Curve Pillar": [30, 14, 1, 2190, 90, 30, 14, 1, 2190, 3650],
            "pv01": [0.12, 0.05, 0.01, 1.80, 0.35, 0.10, 0.04, 0.02, 1.60, 2.10],
            "dv01": [0.08, 0.03, 0.005, 1.20, 0.22, 0.07, 0.025, 0.01, 1.05, 1.40],
        }
    )
    adapter.controller.load_data_from_arrow("curve_data", curve_pillar_table)

    # The field-array sparkline demos use nasdaq_trader_demo_pnl_series.
    # *_20d fields are point structs; agg="array_agg" returns [{x, y}, ...].


_adapter = None
_adapter_lock = threading.Lock()


def get_adapter():
    global _adapter
    if _adapter is not None:
        return _adapter

    with _adapter_lock:
        if _adapter is None:
            adapter = create_tanstack_adapter(backend_uri=":memory:")
            load_initial_data(adapter)
            _adapter = adapter
    return _adapter


# --- 3. Dash App ---
app = Dash(
    __name__,
    suppress_callback_exceptions=False,  # Fix L5: catch future layout mistakes
    external_stylesheets=[
        "https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap"
    ],
)

_PAGE_STYLE = {
    "fontFamily": "'Inter', ui-sans-serif, system-ui, sans-serif",
    "background": "#0A0D12",
    "minHeight": "100vh",
    "margin": 0,
    "padding": 0,
    "color": "#F3F4F6",
}

_HEADER_STYLE = {
    "background": "linear-gradient(135deg, #161B22 0%, #0D1117 100%)",
    "borderBottom": "1px solid #21262D",
    "padding": "20px 32px",
    "display": "flex",
    "alignItems": "center",
    "justifyContent": "space-between",
    "gap": "24px",
}

_APP_TITLE_STYLE = {
    "fontSize": "22px",
    "fontWeight": "700",
    "color": "#F3F4F6",
    "letterSpacing": "-0.02em",
    "margin": 0,
}

_APP_SUBTITLE_STYLE = {
    "fontSize": "12px",
    "color": "#7D8590",
    "fontWeight": "400",
}

_SECTION_HEADER_STYLE = {
    "fontSize": "11px",
    "fontWeight": "700",
    "letterSpacing": "0.08em",
    "textTransform": "uppercase",
    "color": "#7D8590",
    "padding": "0 0 10px 4px",
}

_SECTION_CARD_STYLE = {"padding": "0"}

_MAIN_CONTENT_STYLE = {
    "padding": "24px 32px",
    "display": "flex",
    "flexDirection": "column",
    "gap": "32px",
    "maxWidth": "1800px",
    "margin": "0 auto",
}

_PANEL_STYLE = {
    "background": "#111827",
    "border": "1px solid #1F2937",
    "borderRadius": "12px",
    "boxShadow": "0 20px 25px -5px rgba(0, 0, 0, 0.2), 0 10px 10px -5px rgba(0, 0, 0, 0.1)",
    "padding": "20px",
    "overflow": "hidden",
}

_PANEL_HEADER_STYLE = {
    "display": "flex",
    "alignItems": "center",
    "justifyContent": "space-between",
    "gap": "12px",
    "marginBottom": "18px",
}

_PANEL_TITLE_STYLE = {
    "fontSize": "16px",
    "fontWeight": "600",
    "color": "#F9FAFB",
}

_PANEL_META_STYLE = {
    "fontSize": "11px",
    "fontWeight": "500",
    "color": "#9CA3AF",
    "background": "#1F2937",
    "border": "1px solid #374151",
    "borderRadius": "6px",
    "padding": "4px 10px",
}

_LAZY_PLACEHOLDER_STYLE = {
    "display": "flex",
    "flexDirection": "column",
    "alignItems": "flex-start",
    "gap": "14px",
    "padding": "24px 8px",
}

_LAZY_COPY_STYLE = {
    "fontSize": "13px",
    "lineHeight": "1.6",
    "color": "#9CA3AF",
    "maxWidth": "720px",
}

_LAZY_LOAD_BTN_STYLE = {
    "display": "inline-flex",
    "alignItems": "center",
    "justifyContent": "center",
    "gap": "8px",
    "minHeight": "36px",
    "padding": "0 16px",
    "borderRadius": "8px",
    "border": "1px solid #374151",
    "background": "#1F2937",
    "color": "#F3F4F6",
    "fontSize": "12px",
    "fontWeight": "600",
    "cursor": "pointer",
    "transition": "all 0.2s ease",
}

_PROFILER_PANEL_STYLE = {
    "position": "fixed",
    "right": "18px",
    "bottom": "18px",
    "zIndex": 20000,
    "width": "min(920px, calc(100vw - 36px))",
    "maxHeight": "68vh",
    "overflow": "hidden",
    "background": "rgba(10, 13, 18, 0.97)",
    "border": "1px solid #374151",
    "borderRadius": "10px",
    "boxShadow": "0 20px 48px rgba(0, 0, 0, 0.5)",
    "color": "#D1D5DB",
}

_PROFILER_SUMMARY_STYLE = {
    "cursor": "pointer",
    "padding": "10px 14px",
    "fontSize": "12px",
    "fontWeight": "700",
    "letterSpacing": "0.04em",
    "color": "#F9FAFB",
    "background": "#111827",
    "borderBottom": "1px solid #1F2937",
}

_PROFILER_OUTPUT_STYLE = {
    "margin": 0,
    "padding": "12px 14px 14px",
    "maxHeight": "58vh",
    "overflow": "auto",
    "whiteSpace": "pre",
    "fontFamily": "'Cascadia Mono', 'SFMono-Regular', Consolas, monospace",
    "fontSize": "11px",
    "lineHeight": "1.55",
    "color": "#D1D5DB",
}


def build_panel(section_label, title, meta, component):
    return html.Div(
        style=_SECTION_CARD_STYLE,
        children=[
            html.Div(section_label, style=_SECTION_HEADER_STYLE),
            html.Div(
                style=_PANEL_STYLE,
                children=[
                    html.Div(
                        style=_PANEL_HEADER_STYLE,
                        children=[
                            html.Div(title, style=_PANEL_TITLE_STYLE),
                            html.Div(meta, style=_PANEL_META_STYLE),
                        ],
                    ),
                    component,
                ],
            ),
        ],
    )


def build_lazy_panel_content(button_id, button_label, description):
    return html.Div(
        style=_LAZY_PLACEHOLDER_STYLE,
        children=[
            html.Div(description, style=_LAZY_COPY_STYLE),
            html.Button(button_label, id=button_id, style=_LAZY_LOAD_BTN_STYLE),
        ],
    )


app.layout = html.Div(
    style=_PAGE_STYLE,
    children=[
        dcc.Store(id="saved-view-store"),
        
        # New Header
        html.Header(
            style=_HEADER_STYLE,
            children=[
                html.Div(
                    children=[
                        html.H1("Server-Side Pivot Engine", style=_APP_TITLE_STYLE),
                        html.Div("Enterprise Financial Analytics · DuckDB · TanStack", style=_APP_SUBTITLE_STYLE),
                    ],
                ),
                html.Div(
                    style={"display": "flex", "alignItems": "center", "gap": "16px"},
                    children=[
                        html.Div(
                            style={
                                "background": "rgba(245, 158, 11, 0.1)",
                                "color": "#F59E0B",
                                "border": "1px solid rgba(245, 158, 11, 0.2)",
                                "padding": "4px 12px",
                                "borderRadius": "6px",
                                "fontSize": "11px",
                                "fontWeight": "700",
                            },
                            children="BLOOMBERG THEME",
                        ),
                        html.Div(
                            style={
                                "background": "rgba(16, 185, 129, 0.1)",
                                "color": "#10B981",
                                "border": "1px solid rgba(16, 185, 129, 0.2)",
                                "padding": "4px 12px",
                                "borderRadius": "6px",
                                "fontSize": "11px",
                                "fontWeight": "700",
                            },
                            children="LIVE DATA",
                        ),
                    ],
                ),
            ],
        ),

        html.Main(
            style=_MAIN_CONTENT_STYLE,
            children=[
                build_panel(
                    "Trader Monitor",
                    "NASDAQ 20D PnL Series",
                    "Each value is a 20-session {x, y} series. Open Sparkline Column settings and switch Cell display.",
                    DashTanstackPivot(
                        id="pivot-grid",
                        style={"height": "860px", "width": "100%"},
                        table="nasdaq_trader_demo_pnl_series",
                        serverSide=True,
                        rowFields=["instrument"],
                        colFields=[],
                        valConfigs=[
                            {
                                "field": "price_20d",
                                "agg": "array_agg",
                                "format": "fixed:2",
                                "label": "Price 20D",
                                "sparkline": {
                                    "source": "field",
                                    "displayMode": "trend",
                                    "type": "line",
                                    "metric": "last",
                                    "header": "Price 20D",
                                    "showCurrentValue": True,
                                    "showDelta": True,
                                },
                            },
                            {
                                "field": "pnl_20d",
                                "agg": "array_agg",
                                "format": "fixed:0",
                                "label": "PnL 20D",
                                "sparkline": {
                                    "source": "field",
                                    "displayMode": "trend",
                                    "type": "area",
                                    "metric": "last",
                                    "header": "PnL 20D",
                                    "showCurrentValue": True,
                                    "showDelta": True,
                                },
                            },
                            {
                                "field": "volume_20d",
                                "agg": "array_agg",
                                "format": "fixed:0",
                                "label": "Volume 20D",
                                "sparkline": {
                                    "source": "field",
                                    "displayMode": "trend",
                                    "type": "column",
                                    "metric": "sum",
                                    "header": "Volume 20D",
                                    "showCurrentValue": True,
                                    "showDelta": True,
                                },
                            },
                            {
                                "field": "market_value_20d",
                                "agg": "array_agg",
                                "format": "fixed:0",
                                "label": "Market Value 20D",
                                "sparkline": {
                                    "source": "field",
                                    "displayMode": "value",
                                    "type": "line",
                                    "metric": "last",
                                    "header": "Market Value 20D",
                                    "showCurrentValue": True,
                                    "showDelta": True,
                                },
                            },
                        ],
                        filters={},
                        sorting=[],
                        expanded={},
                        showRowTotals=False,
                        showColTotals=False,
                        availableFieldList=_TRADER_AVAILABLE_FIELDS,
                        sparklineFields=_TRADER_SPARKLINE_FIELDS,
                        defaultTheme="bloomberg",
                        data=[],
                    ),
                ),
                build_panel(
                    "Performance Baseline",
                    "NASDAQ Snapshot — No Trendlines",
                    "Plain numeric pivot with a displayed-column formula: Cash Equity Day PnL minus ETF Day PnL.",
                    html.Div(
                        id="perf-baseline-demo-slot",
                        children=build_lazy_panel_content(
                            "load-perf-baseline-btn",
                            "Load Numeric Baseline",
                            "Deferred so the first screen can paint the primary trader monitor without competing backend work.",
                        ),
                    ),
                ),
                build_panel(
                    "Linked Sparkline Columns",
                    "Values Plus Trend",
                    "Numeric value columns stay available; each metric also gets a linked trend column.",
                    html.Div(
                        id="sparkline-demo-slot",
                        style={"overflowY": "auto"},
                        children=build_lazy_panel_content(
                            "load-sparkline-demo-btn",
                            "Load Linked Trend Demo",
                            "Adds linked trend columns for price, PnL, and volume while keeping the date value columns numeric.",
                        ),
                    ),
                ),
                build_panel(
                    "Field-Array Sparkline Demo",
                    "Symbol PnL History - no column pivot",
                    "Each instrument stores its full 20-day PnL series as an array. "
                    "Switch the series column between trendline and value in the sidebar.",
                    html.Div(
                        id="field-sparkline-demo-slot",
                        style={"overflowY": "auto"},
                        children=build_lazy_panel_content(
                            "load-field-sparkline-btn",
                            "Load Field-Array Sparkline Demo",
                            "Shows price, PnL, and volume as series-valued columns. Open Sparkline Column settings and use Cell display.",
                        ),
                    ),
                ),
                build_panel(
                    "Curve Demo",
                    "Curve Pillar",
                    "Custom backend sort key",
                    html.Div(
                        id="curve-demo-slot",
                        children=build_lazy_panel_content(
                            "load-curve-demo-btn",
                            "Load Curve Demo",
                            "Deferred to keep the first page load focused on the primary pivot. Load this panel only when you need the custom sort-key example.",
                        ),
                    ),
                ),
                build_panel(
                    "Rates Demo",
                    "Tenor Sort · Weighted Average",
                    "Semantic tenor ordering",
                    html.Div(
                        id="tenor-demo-slot",
                        children=build_lazy_panel_content(
                            "load-tenor-demo-btn",
                            "Load Rates Demo",
                            "Deferred to keep the initial app responsive. Load this panel when you want the weighted-average and semantic tenor sort example.",
                        ),
                    ),
                ),
            ],
        ),
        html.Details(
            open=True,
            style=_PROFILER_PANEL_STYLE,
            children=[
                html.Summary(
                    f"Live Request Profiler · slow ≥ {_PROFILER_SLOW_REQUEST_MS:g} ms",
                    style=_PROFILER_SUMMARY_STYLE,
                ),
                html.Pre(
                    "Waiting for the first pivot request…",
                    id="request-profiler-output",
                    style=_PROFILER_OUTPUT_STYLE,
                ),
                dcc.Interval(
                    id="request-profiler-refresh",
                    interval=500,
                    n_intervals=0,
                ),
            ],
        ),
    ],
)


_PROFILER_CLIENTSIDE_CALLBACK = r"""
function (_tick) {
    const profiler = window.__pivotProfiler;
    if (!profiler || typeof profiler.getHistory !== 'function') {
        return 'Profiler enabled; waiting for the pivot component to initialize…';
    }

    const history = profiler.getHistory();
    if (!Array.isArray(history) || history.length === 0) {
        return 'Profiler active. Interact with a pivot table to record a request.';
    }

    const slowThresholdMs = __SLOW_THRESHOLD_MS__;
    const numeric = (value) => {
        const parsed = Number(value);
        return Number.isFinite(parsed) ? parsed : null;
    };
    const milliseconds = (value) => {
        const parsed = numeric(value);
        return parsed === null ? '-' : parsed.toFixed(parsed >= 100 ? 0 : 1);
    };
    const duration = (value) => numeric(value) === null ? '-' : `${milliseconds(value)}ms`;
    const clip = (value, width) => {
        const text = value === undefined || value === null ? '-' : String(value);
        return (text.length > width ? `${text.slice(0, Math.max(0, width - 1))}…` : text).padEnd(width);
    };
    const collectTimings = (node, prefix = '', output = []) => {
        if (!node || typeof node !== 'object' || Array.isArray(node)) return output;
        Object.entries(node).forEach(([key, value]) => {
            const path = prefix ? `${prefix}.${key}` : key;
            if (value && typeof value === 'object' && !Array.isArray(value)) {
                collectTimings(value, path, output);
                return;
            }
            if (/Ms$/.test(key) && numeric(value) !== null) {
                output.push({ path, value: numeric(value) });
            }
        });
        return output;
    };
    const meaningfulPhases = (entry) => {
        const timings = collectTimings(entry && entry.profile);
        return timings
            .filter((item) => !item.path.endsWith('.totalMs') && item.path !== 'callback.serviceMs')
            .sort((left, right) => right.value - left.value);
    };
    const diagnosticPhases = (entry) => {
        const derived = (entry && entry.derived) || {};
        const profile = (entry && entry.profile) || {};
        const callbackMs = numeric(profile.callback && profile.callback.totalMs);
        const responseMs = numeric(derived.responseMs);
        const transportOverheadMs = responseMs !== null
            ? Math.max(0, responseMs - (callbackMs || 0))
            : null;
        return [
            { path: 'client.render/commitMs', value: numeric(derived.renderMs) },
            { path: 'client.responseHandoffMs', value: numeric(derived.responseHandoffMs) },
            { path: 'client.reactCommitMs', value: numeric(derived.reactCommitMs) },
            { path: 'client.queueMs', value: numeric(derived.queueMs) },
            { path: 'transport.overheadMs', value: transportOverheadMs },
            ...meaningfulPhases(entry),
        ]
            .filter((item) => item.value !== null)
            .sort((left, right) => right.value - left.value);
    };
    const bottleneck = (entry) => {
        const phase = diagnosticPhases(entry)[0];
        if (!phase) return '-';
        const shortPath = phase.path.split('.').slice(-2).join('.');
        return `${shortPath} ${milliseconds(phase.value)}ms`;
    };
    const totalFor = (entry) => numeric(entry && entry.derived && entry.derived.totalMs) || 0;
    const slowest = history.reduce(
        (current, entry) => (!current || totalFor(entry) > totalFor(current) ? entry : current),
        null
    );
    const recent = history.slice(-12).reverse();
    const summary = typeof profiler.summary === 'function' ? profiler.summary() : null;
    const lines = [];

    lines.push(
        `Recorded ${history.length} request(s)`
        + (summary ? ` · averages: total ${milliseconds(summary.avgTotalMs)}ms, server/transport ${milliseconds(summary.avgResponseMs)}ms, render ${milliseconds(summary.avgRenderMs)}ms` : '')
    );
    lines.push('');
    lines.push(
        `${clip('flag', 5)} ${clip('total', 8)} ${clip('roundtrip', 10)} ${clip('callback', 9)} `
        + `${clip('service', 9)} ${clip('render', 8)} ${clip('kind', 12)} ${clip('component', 23)} bottleneck`
    );
    lines.push('-'.repeat(112));
    recent.forEach((entry) => {
        const derived = entry.derived || {};
        const profile = entry.profile || {};
        const total = totalFor(entry);
        lines.push(
            `${clip(total >= slowThresholdMs ? 'SLOW' : 'ok', 5)} `
            + `${clip(duration(total), 8)} `
            + `${clip(duration(derived.responseMs), 10)} `
            + `${clip(duration(profile.callback && profile.callback.totalMs), 9)} `
            + `${clip(duration(profile.service && profile.service.totalMs), 9)} `
            + `${clip(duration(derived.renderMs), 8)} `
            + `${clip(entry.kind, 12)} ${clip(entry.componentId, 23)} ${bottleneck(entry)}`
        );
    });

    if (slowest) {
        const request = (slowest.profile && slowest.profile.request) || {};
        const clientProfile = (slowest.profile && slowest.profile.client) || {};
        const serverPayloadProfile = (slowest.profile && slowest.profile.payload) || {};
        const payloadBytes = numeric(clientProfile.payloadBytes) || numeric(serverPayloadProfile.bytes);
        const payloadRawBytes = numeric(clientProfile.payloadUncompressedBytes) || numeric(serverPayloadProfile.uncompressedBytes);
        const payloadMode = serverPayloadProfile.externalized === true ? ' ref' : '';
        lines.push('');
        lines.push(`SLOWEST RECORDED REQUEST · ${milliseconds(totalFor(slowest))}ms total`);
        lines.push(
            `  id=${slowest.requestId || '-'} · component=${slowest.componentId || '-'} · status=${slowest.status || '-'} `
            + `· table=${request.table || (slowest.meta && slowest.meta.table) || '-'} · intent=${request.intent || '-'} `
            + `· rows=${request.startRow === undefined || request.startRow === null ? '-' : request.startRow}`
            + `..${request.endRow === undefined || request.endRow === null ? '-' : request.endRow}`
            + ` · cols=${request.colStart === undefined || request.colStart === null ? '-' : request.colStart}`
            + `..${request.colEnd === undefined || request.colEnd === null ? '-' : request.colEnd}`
            + ` · payload=${payloadBytes ? Math.round(payloadBytes / 1024) + 'KB' + payloadMode : '-'}`
            + `${payloadRawBytes && payloadRawBytes !== payloadBytes ? '/' + Math.round(payloadRawBytes / 1024) + 'KB raw' : ''}`
        );
        const phases = diagnosticPhases(slowest).slice(0, 10);
        if (phases.length > 0) {
            lines.push('  Largest measured phases (nested phases can overlap):');
            phases.forEach((phase) => {
                lines.push(`    ${clip(phase.path, 48)} ${milliseconds(phase.value)}ms`);
            });
        } else {
            lines.push('  No nested server phases were returned for this request.');
        }
    }

    lines.push('');
    lines.push('Complete request objects are available in DevTools: window.__pivotProfiler.getHistory()');
    return lines.join('\n');
}
""".replace("__SLOW_THRESHOLD_MS__", json.dumps(_PROFILER_SLOW_REQUEST_MS))

app.clientside_callback(
    _PROFILER_CLIENTSIDE_CALLBACK,
    Output("request-profiler-output", "children"),
    Input("request-profiler-refresh", "n_intervals"),
)


# Capture saved view emitted by the component into Dash state (Store).
@app.callback(
    Output("saved-view-store", "data"),
    Input("pivot-grid", "savedView"),
    prevent_initial_call=True,
)
def persist_saved_view(saved_view):
    if not saved_view:
        return no_update
    return saved_view


@app.callback(
    Output("perf-baseline-demo-slot", "children"),
    Input("load-perf-baseline-btn", "n_clicks"),
    prevent_initial_call=True,
)
def mount_perf_baseline_demo(_clicks):
    return DashTanstackPivot(
        id="perf-baseline-grid",
        style={"height": "860px", "width": "100%"},
        table="nasdaq_trader_demo_snapshot",
        serverSide=True,
        rowFields=["desk", "strategy"],
        colFields=["asset_class"],
        valConfigs=[
            {"field": "day_pnl", "agg": "sum", "format": "fixed:0", "label": "Day PnL"},
            {"field": "market_value", "agg": "sum", "format": "fixed:0", "label": "Mkt Val"},
            {"field": "net_exposure", "agg": "sum", "format": "fixed:0", "label": "Net Exp"},
            {"field": "position_qty", "agg": "sum", "format": "fixed:0", "label": "Qty"},
            {
                "field": "formula_1",
                "agg": "formula",
                "format": "fixed:0",
                "label": "Cash - ETF PnL",
                "formula": "[Cash Equity_day_pnl_sum] - [ETF_day_pnl_sum]",
                "formulaRef": "cash_vs_etf_pnl",
                "formulaScope": "columns",
            },
        ],
        filters={},
        sorting=[],
        expanded={},
        showRowTotals=True,
        showColTotals=True,
        availableFieldList=_TRADER_AVAILABLE_FIELDS,
        defaultTheme="bloomberg",
        data=[],
    )


@app.callback(
    Output("sparkline-demo-slot", "children"),
    Input("load-sparkline-demo-btn", "n_clicks"),
    prevent_initial_call=True,
)
def mount_sparkline_demo(_clicks):
    """Load linked trend columns without replacing the numeric pivot value cells."""
    return DashTanstackPivot(
        id="sparkline-modes-pivot-grid",
        style={"height": "560px", "width": "100%"},
        table="nasdaq_trader_demo_history",
        serverSide=True,
        rowFields=["desk", "sector", "symbol"],
        colFields=["trade_date"],
        valConfigs=[
            {
                "field": "price_norm_20d",
                "agg": "avg",
                "format": "fixed:1",
                "sparkline": {
                    "type": "line",
                    "header": "20D Price Trend",
                    "showCurrentValue": True,
                    "showDelta": True,
                    "hideColumns": False,
                    "placement": "before",
                },
            },
            {
                "field": "day_pnl",
                "agg": "sum",
                "format": "fixed:0",
                "sparkline": {
                    "type": "area",
                    "header": "20D PnL Trend",
                    "showCurrentValue": True,
                    "showDelta": True,
                    "hideColumns": False,
                    "placement": "before",
                },
            },
            {
                "field": "volume",
                "agg": "sum",
                "format": "fixed:0",
                "sparkline": {
                    "type": "column",
                    "header": "20D Volume Trend",
                    "showCurrentValue": True,
                    "showDelta": True,
                    "hideColumns": False,
                    "placement": "before",
                },
            },
        ],
        filters={},
        sorting=[],
        expanded={},
        showRowTotals=False,
        showColTotals=False,
        availableFieldList=_TRADER_AVAILABLE_FIELDS,
        defaultTheme="bloomberg",
        data=[],
    )


@app.callback(
    Output("field-sparkline-demo-slot", "children"),
    Input("load-field-sparkline-btn", "n_clicks"),
    prevent_initial_call=True,
)
def mount_field_sparkline_demo(_clicks):
    # array_agg collects each point struct into [{x, y}, ...].
    # The frontend reads that field as a series with source="field".
    return DashTanstackPivot(
        id="field-sparkline-pivot",
        style={"height": "520px", "width": "100%"},
        table="nasdaq_trader_demo_pnl_series",
        serverSide=True,
        rowFields=["instrument"],
        colFields=[],
        valConfigs=[
            {
                "field": "price_20d",
                "agg": "array_agg",
                "format": "fixed:2",
                "label": "Price 20D",
                "sparkline": {
                    "source": "field",
                    "displayMode": "value",
                    "type": "line",
                    "metric": "last",
                    "header": "Price 20D",
                    "showCurrentValue": True,
                    "showDelta": True,
                },
            },
            {
                "field": "day_pnl_20d",
                "agg": "array_agg",
                "format": "fixed:0",
                "label": "Day PnL 20D",
                "sparkline": {
                    "source": "field",
                    "displayMode": "trend",
                    "type": "area",
                    "metric": "sum",
                    "header": "Day PnL 20D",
                    "showCurrentValue": True,
                    "showDelta": True,
                },
            },
            {
                "field": "volume_20d",
                "agg": "array_agg",
                "format": "fixed:0",
                "label": "Volume 20D",
                "sparkline": {
                    "source": "field",
                    "displayMode": "trend",
                    "type": "column",
                    "metric": "sum",
                    "header": "Volume 20D",
                    "showCurrentValue": True,
                    "showDelta": True,
                },
            },
            {
                "field": "pnl_20d",
                "agg": "array_agg",
                "format": "fixed:0",
                "label": "PnL 20D",
                "sparkline": {
                    "source": "field",
                    "displayMode": "trend",
                    "type": "area",
                    "metric": "last",
                    "header": "PnL 20D",
                    "showCurrentValue": True,
                    "showDelta": True,
                },
            },
        ],
        filters={},
        sorting=[],
        expanded={},
        showRowTotals=False,
        showColTotals=False,
        availableFieldList=[
            "desk", "sector", "asset_class", "symbol", "instrument",
            "price_20d", "day_pnl_20d", "volume_20d", "pnl_20d",
        ],
        defaultTheme="bloomberg",
        data=[],
    )


@app.callback(
    Output("curve-demo-slot", "children"),
    Input("load-curve-demo-btn", "n_clicks"),
    prevent_initial_call=True,
)
def mount_curve_demo(_clicks):
    return DashTanstackPivot(
        id="curve-pivot-grid",
        style={"height": "420px", "width": "100%"},
        table="curve_data",
        serverSide=True,
        rowFields=["Curve Pillar"],
        colFields=[],
        valConfigs=[
            {"field": "pv01", "agg": "sum", "format": "fixed:4"},
            {"field": "dv01", "agg": "sum", "format": "fixed:4"},
        ],
        sorting=[{"id": "Curve Pillar", "desc": False}],
        sortOptions={
            "columnOptions": {
                "Curve Pillar": {
                    "sortKeyField": "__sortkey__Curve Pillar",
                }
            }
        },
        filters={},
        expanded={},
        showRowTotals=False,
        showColTotals=False,
        availableFieldList=["desk", "Curve Pillar", "pv01", "dv01"],
        defaultTheme="bloomberg",
        data=[],
    )


@app.callback(
    Output("tenor-demo-slot", "children"),
    Input("load-tenor-demo-btn", "n_clicks"),
    prevent_initial_call=True,
)
def mount_tenor_demo(_clicks):
    return DashTanstackPivot(
        id="tenor-pivot-grid",
        style={"height": "420px", "width": "100%"},
        table="tenor_data",
        serverSide=True,
        rowFields=["tenor"],
        colFields=[],
        valConfigs=[
            {"field": "notional", "agg": "sum", "format": "fixed:2"},
            {
                "field": "rate",
                "agg": "weighted_avg",
                "weightField": "notional",
                "format": "fixed:4",
            },
        ],
        sorting=[{"id": "tenor", "desc": False, "semanticType": "tenor"}],
        filters={},
        expanded={},
        showRowTotals=False,
        showColTotals=False,
        availableFieldList=["book", "tenor", "rate", "notional"],
        defaultTheme="bloomberg",
        data=[],
    )


app.validation_layout = html.Div(
    children=[
        app.layout,
        html.Div(
            style={"display": "none"},
            children=[
                mount_perf_baseline_demo(None),
                mount_sparkline_demo(None),
                mount_field_sparkline_demo(None),
                mount_curve_demo(None),
                mount_tenor_demo(None),
            ],
        ),
    ]
)


# Local development only: use runtime_dataset_authorizer in production
register_pivot_app(app, adapter_getter=get_adapter, pivot_id="pivot-grid", dev_unauthenticated=True)
register_pivot_app(app, adapter_getter=get_adapter, pivot_id="perf-baseline-grid", dev_unauthenticated=True)
register_pivot_app(app, adapter_getter=get_adapter, pivot_id="sparkline-modes-pivot-grid", dev_unauthenticated=True)
register_pivot_app(app, adapter_getter=get_adapter, pivot_id="curve-pivot-grid", dev_unauthenticated=True)
register_pivot_app(app, adapter_getter=get_adapter, pivot_id="tenor-pivot-grid", dev_unauthenticated=True)
register_pivot_app(app, adapter_getter=get_adapter, pivot_id="field-sparkline-pivot", dev_unauthenticated=True)

if __name__ == "__main__":
    if _EAGER_LOAD_ON_START:
        if _DEBUG_OUTPUT:
            print("Preloading pivot datasets before starting Dash...")
        get_adapter()
    app.run(debug=_DASH_DEBUG, use_reloader=False, port=8050)
