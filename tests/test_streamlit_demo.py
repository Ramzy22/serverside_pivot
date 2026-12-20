"""The public Streamlit demo: every question loads, and its text matches the data."""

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
def answer(monkeypatch):
    """Open the page on a question and return the rows its pivot loads."""
    # As Streamlit does, but only for this test: other tests import another ``app``.
    monkeypatch.syspath_prepend(str(_DEMO))
    client = TestClient(Starlette(routes=app_runtime.pivot_routes()))
    monkeypatch.setattr(app_runtime, "_is_connected", lambda session: True)
    monkeypatch.setattr(app_runtime, "_start_sweeper", lambda: None)
    mounted = {}
    monkeypatch.setattr(host, "_mount_workspace", lambda options: mounted.update(options["data"]))
    monkeypatch.setattr(host, "_registered_presenter", lambda context, key: None)

    def ask(question):
        page = AppTest.from_file(str(_DEMO / "dashboard.py"))
        page.session_state["question"] = question
        page.run(timeout=60)
        assert not page.exception
        options = mounted["configuration"]
        fields = ("rowFields", "colFields", "valConfigs", "filters", "sorting", "expanded")
        response = client.post(
            f"{app_runtime.ROUTE_PREFIX}/v1/runtime",
            headers=mounted["transportHeaders"],
            json={
                "schemaVersion": 1, "kind": "data", "requestId": "1", "table": options["table"],
                "state": {field: options[field] for field in fields if field in options},
                "payload": {"intent": "viewport", "start": 0, "end": 100},
            },
        ).json()
        assert response["status"] == "data", response
        rows = response["payload"]["data"]
        look = options["viewState"]
        styled = {*look.get("dataBarsColumns", ()), *look.get("colorScaleColumns", ())}
        assert styled <= rows[0].keys()
        return rows

    yield ask
    app_runtime._views.clear()
    app_runtime._grants.clear()


def _row(rows, **values):
    return next(row for row in rows if values.items() <= row.items())


def test_traffic(answer):
    rows = answer("When is traffic worst?")
    speeds = {
        (row["hour"], column[2:5]): value
        for row in rows if row.get("hour") in {f"{hour:02}:00" for hour in range(24)}
        for column, value in row.items() if column.endswith("_mph_weighted_avg")
    }

    assert len(speeds) == 24 * 7
    slowest = speeds["15:00", "Thu"]
    assert slowest == min(speeds.values())
    assert round(slowest) == 8
    assert 2.8 < speeds["04:00", "Tue"] / slowest < 3


def test_tips(answer):
    rows = answer("Who tips best?")
    zones = [row["pickup_zone"] for row in rows if row.get("pickup_zone")]

    assert zones[0].startswith("Upper East Side")


def test_airports(answer):
    manhattan = _row(answer("What does the airport cost?"), pickup_borough="Manhattan", depth=0)

    assert round(manhattan["JFK Airport_total_avg"]) == 96
    assert round(manhattan["JFK Airport_minutes_avg"]) == 54


def test_september(answer):
    manhattan = _row(answer("How did September go?"), dropoff_borough="Manhattan", depth=0)
    trips = [manhattan[f"Sep {day:02}_trips_sum"] for day in range(1, 31)]

    assert min(trips) == trips[6]


def test_build_your_own(answer):
    assert answer("Build your own")
