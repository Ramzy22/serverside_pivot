"""The trading example alone on the page, in the website's red theme. record.mjs films it.

    python scripts/site/recording/app.py --port 8061
"""
import argparse
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2]))

from dash import Dash, html  # noqa: E402

import examples.demo_trader as trader  # noqa: E402
from pivot_engine import RuntimeDatasetAuthorizer, register_pivot_app  # noqa: E402
from serverside_pivot import DashTanstackPivot  # noqa: E402

GAIN = "#3DDC97"
RED = json.loads((HERE / "red_theme.json").read_text(encoding="utf-8"))
config = dict(trader._TRADER_PIVOT_CONFIG)
config["id"] = "trader-recording"
config["chartCanvasPanes"] = []
config["conditionalFormatting"] = []
config["expanded"] = {"Equities": True, "Equities|||Global Macro": True}
config["viewState"] = {**config["viewState"], "chartPanelOpen": False, "themeOverrides": RED}
config["valConfigs"] = [{**v, **({"sparkline": {**v["sparkline"], "color": GAIN, "positiveColor": GAIN, "negativeColor": RED["negativeText"]}} if "sparkline" in v else {})}
                        for v in config["valConfigs"]]
config["diffConfig"] = {**config["diffConfig"], "explainCell": {"row": "Equities", "column": "1M_daily_pnl_sum", "rowLabel": "Equities", "columnLabel": "Daily PnL"}}
config["style"] = {"height": "100vh", "width": "100%"}

app = Dash(__name__)
app.index_string = app.index_string.replace("</head>", "<style>body{margin:0;background:#0b0a0b}</style></head>")
app.layout = html.Div(DashTanstackPivot(**config))
register_pivot_app(
    app, adapter_getter=trader.get_trader_adapter, pivot_id=config["id"],
    runtime_dataset_authorizer=RuntimeDatasetAuthorizer({
        trader.TRADER_TABLE_NAME: {"roles": {"trader"}, "operations": {"read"}, "rowSecurity": {"mode": "global"}}}),
    runtime_principal_getter=lambda _request: trader._DEMO_PRINCIPAL)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8061)
    port = parser.parse_args().port
    trader._start_market_tick_simulator(interval_seconds=0.4)
    app.run(debug=False, port=port)
