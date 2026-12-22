"""
app_sensi.py — Sensitivity Explain Dashboard
Demonstrates measureAxis rows + colFields period pivot.
Run: python app_sensi.py
"""
import random
import sys
import threading
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

_PE_DIR = _REPO_ROOT / "serverside_pivot" / "pivot_engine"
if _PE_DIR.is_dir() and str(_PE_DIR) not in sys.path:
    sys.path.insert(0, str(_PE_DIR))

import pandas as pd
import pyarrow as pa
from dash import Dash, html

from serverside_pivot import DashTanstackPivot
from pivot_engine import create_tanstack_adapter, register_pivot_app
import pivot_engine.tanstack_adapter as _ta

_ta._LOCAL_CACHE_TTL_SECONDS = 120.0

# ---------------------------------------------------------------------------
# Data generation — wide format
# ---------------------------------------------------------------------------

random.seed(42)

_DESKS      = ["Equity L/S", "Equity Deriv", "Rates", "Credit", "FX", "Commodity"]
_STRATEGIES = ["Market Making", "Relative Value", "Directional", "Statistical Arb"]
_BOOKS      = ["Book A", "Book B", "Book C"]
_SECTORS    = ["Technology", "Financials", "Energy", "Healthcare", "Industrials"]
_CURRENCIES = ["USD", "EUR", "GBP", "JPY"]


def _rn(mu: float, sigma: float) -> float:
    return random.gauss(mu, sigma)


def _generate_wide(n: int = 2000) -> pa.Table:
    """Generate wide-format sensi data: one row per position, 15 measure×period cols."""
    rows = []
    for _ in range(n):
        desk     = random.choice(_DESKS)
        strategy = random.choice(_STRATEGIES)
        book     = random.choice(_BOOKS)
        sector   = random.choice(_SECTORS)
        currency = random.choice(_CURRENCIES)

        # Simulate correlated today/mtd/ytd for each measure
        delta_today = _rn(0, 5_000)
        gamma_today = _rn(0, 800)
        theta_today = _rn(-200, 100)
        vega_today  = _rn(0, 1_200)
        total_today = delta_today + gamma_today + theta_today + vega_today
        sensi_today = total_today * random.uniform(0.85, 1.15)

        def mtd(x): return x * random.uniform(4, 8)
        def ytd(x): return x * random.uniform(15, 35)

        rows.append({
            "desk":     desk,
            "strategy": strategy,
            "book":     book,
            "sector":   sector,
            "currency": currency,

            "delta_explain_today": round(delta_today, 2),
            "delta_explain_mtd":   round(mtd(delta_today), 2),
            "delta_explain_ytd":   round(ytd(delta_today), 2),

            "gamma_explain_today": round(gamma_today, 2),
            "gamma_explain_mtd":   round(mtd(gamma_today), 2),
            "gamma_explain_ytd":   round(ytd(gamma_today), 2),

            "theta_explain_today": round(theta_today, 2),
            "theta_explain_mtd":   round(mtd(theta_today), 2),
            "theta_explain_ytd":   round(ytd(theta_today), 2),

            "vega_explain_today":  round(vega_today, 2),
            "vega_explain_mtd":    round(mtd(vega_today), 2),
            "vega_explain_ytd":    round(ytd(vega_today), 2),

            "total_explain_today": round(total_today, 2),
            "total_explain_mtd":   round(mtd(total_today), 2),
            "total_explain_ytd":   round(ytd(total_today), 2),

            "sensi_pnl_today":     round(sensi_today, 2),
            "sensi_pnl_mtd":       round(mtd(sensi_today), 2),
            "sensi_pnl_ytd":       round(ytd(sensi_today), 2),
        })

    return pa.Table.from_pydict({k: [r[k] for r in rows] for k in rows[0]})


# ---------------------------------------------------------------------------
# One row per position and period
# ---------------------------------------------------------------------------

# Each measure is one column, and each period one set of rows. The pivot's
# measure axis stacks the measures, so labels must not reuse a column name.
_MEASURES = [
    ("delta_explain", "Delta Explain"),
    ("gamma_explain", "Gamma Explain"),
    ("theta_explain", "Theta Explain"),
    ("vega_explain",  "Vega Explain"),
    ("total_explain", "Total Explain"),
    ("sensi_pnl",     "Sensi PnL"),
]
_PERIODS = [("today", "Today"), ("mtd", "MTD"), ("ytd", "YTD")]

_DIM_COLS = ["desk", "strategy", "book", "sector", "currency"]


def periods_to_rows(wide: pa.Table) -> pa.Table:
    df = wide.to_pandas()
    chunks = []
    for suffix, period_label in _PERIODS:
        chunk = df[_DIM_COLS].copy()
        chunk["period"] = period_label
        for measure, _ in _MEASURES:
            chunk[measure] = df[f"{measure}_{suffix}"]
        chunks.append(chunk)

    return pa.Table.from_pandas(pd.concat(chunks, ignore_index=True), preserve_index=False)


# ---------------------------------------------------------------------------
# Adapter singleton
# ---------------------------------------------------------------------------

_adapter = None
_adapter_lock = threading.Lock()


def get_adapter():
    global _adapter
    if _adapter is not None:
        return _adapter
    with _adapter_lock:
        if _adapter is None:
            a = create_tanstack_adapter(backend_uri=":memory:")
            wide = _generate_wide(2000)
            a.controller.load_data_from_arrow("sensi", periods_to_rows(wide))
            _adapter = a
    return _adapter


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = Dash(
    __name__,
    suppress_callback_exceptions=False,
    external_stylesheets=[
        "https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap"
    ],
)

_PAGE = {
    "fontFamily": "'Inter', ui-sans-serif, system-ui, sans-serif",
    "background": "#0D1117",
    "minHeight": "100vh",
    "color": "#E6EDF3",
    "display": "flex",
    "flexDirection": "column",
}

_HEADER = {
    "background": "linear-gradient(135deg, #161B22 0%, #0D1117 100%)",
    "borderBottom": "1px solid #21262D",
    "padding": "18px 24px",
    "display": "flex",
    "alignItems": "center",
    "gap": "16px",
}

_TITLE = {
    "fontSize": "20px",
    "fontWeight": "700",
    "color": "#E6EDF3",
    "letterSpacing": "-0.02em",
    "margin": 0,
}

_SUBTITLE = {"fontSize": "12px", "color": "#7D8590"}

_MAIN = {"padding": "20px 16px", "flex": "1"}

_CARD = {
    "background": "#161B22",
    "border": "1px solid #21262D",
    "borderRadius": "12px",
    "overflow": "hidden",
}

_CARD_HEADER = {
    "padding": "12px 18px",
    "borderBottom": "1px solid #21262D",
    "background": "#0D1117",
    "display": "flex",
    "flexDirection": "column",
    "gap": "2px",
}

_ALL_FIELDS = [*_DIM_COLS, "period", *(field for field, _ in _MEASURES)]

app.layout = html.Div(
    style=_PAGE,
    children=[
        html.Header(
            style=_HEADER,
            children=[
                html.Div([
                    html.H1("Sensitivity Explain", style=_TITLE),
                    html.Div(
                        "Desk · Strategy · Book  ×  Delta / Gamma / Theta / Vega / Total / Sensi  ×  Today / MTD / YTD",
                        style=_SUBTITLE,
                    ),
                ]),
            ],
        ),

        html.Main(
            style=_MAIN,
            children=[
                html.Div(
                    style=_CARD,
                    children=[
                        html.Div(
                            style=_CARD_HEADER,
                            children=[
                                html.Div("PnL Explain by Desk × Strategy",
                                         style={"fontSize": "14px", "fontWeight": "600", "color": "#E6EDF3"}),
                                html.Div("Drag 'period' between rows/columns to flip the layout",
                                         style={"fontSize": "11px", "color": "#7D8590"}),
                            ],
                        ),
                        DashTanstackPivot(
                            id="pivot-sensi",
                            style={"height": "820px", "width": "100%"},
                            table="sensi",
                            serverSide=True,

                            # Row dimensions
                            rowFields=["desk", "strategy", "Explain Line"],

                            # Period becomes the column pivot — Today | MTD | YTD
                            colFields=["period"],

                            # Measures stack as sub-rows under each desk/strategy
                            measureAxis={
                                "placement": "rows",
                                "labelField": "Explain Line",
                                "valueField": "Amount",
                            },

                            valConfigs=[
                                {"field": field, "agg": "sum", "format": "fixed:0", "label": label}
                                for field, label in _MEASURES
                            ],

                            filters={},
                            sorting=[],
                            expanded={},
                            showRowTotals=True,
                            showColTotals=False,
                            availableFieldList=_ALL_FIELDS,
                            defaultTheme="bloomberg",
                            data=[],
                        ),
                    ],
                ),
            ],
        ),
    ],
)

# Local development only: use runtime_dataset_authorizer in production
register_pivot_app(app, adapter_getter=get_adapter, pivot_id="pivot-sensi", dev_unauthenticated=True)

if __name__ == "__main__":
    print("Preloading sensi data...")
    get_adapter()
    print("Ready. Open http://localhost:8050")
    app.run(debug=True, use_reloader=False, port=8050)
