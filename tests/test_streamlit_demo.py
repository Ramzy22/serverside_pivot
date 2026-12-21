"""The public Streamlit demo: every view loads, and its headline figures match its pivot."""

import importlib
import itertools
import sys
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.testclient import TestClient

_ROOT = Path(__file__).resolve().parents[1]
_DEMO = _ROOT / "examples" / "streamlit_app"
if str(_ROOT / "serverside_pivot") not in sys.path:
    sys.path.insert(0, str(_ROOT / "serverside_pivot"))

pytest.importorskip("streamlit", minversion="1.57")

import streamlit_serverside_pivot as host  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402
from streamlit_serverside_pivot import app_runtime  # noqa: E402


@pytest.fixture
def view(monkeypatch):
    """Open the page on a view; return its metrics, its pivot options, and a function that reads its pivot."""
    # As Streamlit does, but only for this test: other tests import another ``app``.
    monkeypatch.syspath_prepend(str(_DEMO))
    # No live trades, so the figures and the pivot are read on the same data.
    monkeypatch.setattr(importlib.import_module("showcases"), "LIVE_FOR", 0)
    client = TestClient(Starlette(routes=app_runtime.pivot_routes()))
    monkeypatch.setattr(app_runtime, "_is_connected", lambda session: True)
    monkeypatch.setattr(app_runtime, "_start_sweeper", lambda: None)
    mounted = {}
    monkeypatch.setattr(host, "_mount_workspace", lambda options: mounted.update(options["data"]))
    monkeypatch.setattr(host, "_registered_presenter", lambda context, key: None)

    def open_view(name):
        page = AppTest.from_file(str(_DEMO / "dashboard.py"))
        page.session_state["view"] = name
        page.run(timeout=120)
        assert not page.exception
        options = mounted["configuration"]
        fields = ("rowFields", "colFields", "valConfigs", "expanded")
        # A new layout takes a new epoch, as in the browser, or the server answers "stale".
        requests = itertools.count(1)

        def read(**changes):
            """The pivot's first rows by path, with ``changes`` to its state."""
            number = next(requests)
            response = client.post(
                f"{app_runtime.ROUTE_PREFIX}/v1/runtime",
                headers=mounted["transportHeaders"],
                json={
                    "schemaVersion": 1, "kind": "data", "requestId": str(number), "table": options["table"],
                    "stateEpoch": number, "windowSeq": number,
                    "state": {**{field: options[field] for field in fields}, **changes},
                    "payload": {"intent": "viewport", "start": 0, "end": 100, "include_grand_total": True},
                },
            ).json()
            assert response["status"] == "data", response
            return {row["_path"]: row for row in response["payload"]["data"]}

        return {metric.label: metric.value for metric in page.metric}, options, read

    yield open_view
    app_runtime._views.clear()
    app_runtime._grants.clear()


@pytest.mark.parametrize("name, metric, column, shown", [
    ("Revenue", "Revenue", "2026 Q4_revenue_sum", lambda value: f"${value / 1e6:,.1f}M"),
    ("Trading", "Profit and loss", "2026-12_pnl_sum", lambda value: f"${value / 1e6:,.1f}M"),
    ("People", "Employees", "2026_headcount_sum", lambda value: f"{value:,.0f}"),
])
def test_view(view, name, metric, column, shown):
    metrics, options, read = view(name)
    showcase = importlib.import_module("showcases").SHOWCASES[name]
    by_path = read()

    # The figures add up the latest period, which a pivot may not be split by.
    assert metrics[metric] == shown(read(colFields=[showcase["period"]])["__grand_total__"][column])
    assert set(options["viewState"]["dataBarsColumns"]) <= by_path["__grand_total__"].keys()
    for group in options["expanded"]:
        assert any(path.startswith(f"{group}|||") for path in by_path), f"{group} opens on nothing"
    if "live" in showcase:
        # The explain panel opens on a cell the pivot has, against the table before the live trades.
        explained = options["diffConfig"]["explainCell"]
        assert explained["column"] in by_path[explained["row"]]
        assert options["diffConfig"]["baselineId"]
