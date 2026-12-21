"""The public Streamlit demo: every view loads, and its headline figures match its pivot."""

import importlib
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
    """Open the page on a view; return its metrics, its pivot options and the rows its pivot loads."""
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
        response = client.post(
            f"{app_runtime.ROUTE_PREFIX}/v1/runtime",
            headers=mounted["transportHeaders"],
            json={
                "schemaVersion": 1, "kind": "data", "requestId": "1", "table": options["table"],
                "state": {field: options[field] for field in fields},
                "payload": {"intent": "viewport", "start": 0, "end": 100, "include_grand_total": True},
            },
        ).json()
        assert response["status"] == "data", response
        return {metric.label: metric.value for metric in page.metric}, options, response["payload"]["data"]

    yield open_view
    app_runtime._views.clear()
    app_runtime._grants.clear()


@pytest.mark.parametrize("name, metric, column, shown", [
    ("Revenue", "Revenue", "2026 Q4_revenue_sum", lambda value: f"${value / 1e6:,.1f}M"),
    ("Trading", "Profit and loss", "2026-12_pnl_sum", lambda value: f"${value / 1e6:,.1f}M"),
    ("People", "Employees", "2026_headcount_sum", lambda value: f"{value:,.0f}"),
])
def test_view(view, name, metric, column, shown):
    metrics, options, rows = view(name)
    by_path = {row["_path"]: row for row in rows}

    assert metrics[metric] == shown(by_path["__grand_total__"][column])
    assert set(options["viewState"]["dataBarsColumns"]) <= rows[0].keys()
    for group in options["expanded"]:
        assert any(path.startswith(f"{group}|||") for path in by_path), f"{group} opens on nothing"
