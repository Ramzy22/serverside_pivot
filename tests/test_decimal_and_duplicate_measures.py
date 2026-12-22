"""Over HTTP: decimal measures are numbers, labels stay exact, and measures on one field keep their own column."""

import asyncio
import gzip
import json
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.runtime import PivotRuntimeService
from pivot_engine.runtime.dataset_authorization import RuntimeDatasetAuthorizer
from pivot_engine.runtime.http_transport import RuntimeHttpGateway
from pivot_engine.runtime.measure_identity import measure_id, with_unique_measure_ids

D = Decimal


@pytest.fixture(scope="module")
def ask():
    table = pa.table({
        "r": ["A", "A", "B"],
        "price": pa.array([D("10.50"), D("2.00"), D("10.50")], pa.decimal128(10, 2)),
        "amount": pa.array([D("1234.50"), D("0.25"), None], pa.decimal128(20, 2)),
        "v": [1, 2, 3],
    })
    adapter = create_tanstack_adapter(backend_uri=":memory:")
    adapter.controller.load_data_from_arrow("t", table)
    service = PivotRuntimeService(adapter_getter=lambda: adapter)
    policy = {"t": {"permissions": ["*"], "rowSecurity": {"mode": "global"}, "roles": ["reader"]}}
    principal = SimpleNamespace(id="user", role="reader", attributes={})
    sequence = iter(range(1, 1000))

    def request(state, kind="data", payload=None, **options):
        gateway = RuntimeHttpGateway(
            lambda: service, dataset_authorizer=RuntimeDatasetAuthorizer(policy), **options
        )
        number = next(sequence)
        response = asyncio.run(gateway.process({
            "schemaVersion": 1, "kind": kind, "requestId": str(number), "table": "t", "sessionId": "s",
            "clientInstance": "c", "stateEpoch": 1, "windowSeq": number, "abortGeneration": 1, "state": state,
            "payload": payload or {"table": "t", "start": 0, "end": 50, "needs_col_schema": True, "intent": "viewport"},
        }, principal=principal))
        request.gateway = gateway
        return response

    request.adapter = adapter
    yield request
    adapter.controller.close()


def by_path(response):
    assert response["status"] == "data", response
    return {row["_path"]: row for row in response["payload"]["data"]}


MONEY = [{"field": "amount", "agg": "sum"}, {"field": "amount", "agg": "avg"}, {"field": "price", "agg": "max"}]


def test_decimal_measures_are_json_numbers(ask):
    rows = by_path(ask({"rowFields": ["r"], "valConfigs": MONEY}))
    assert (rows["A"]["amount_sum"], rows["A"]["amount_avg"], rows["A"]["price_max"]) == (1234.75, 617.375, 10.5)
    assert rows["B"]["amount_sum"] is None
    assert rows["__grand_total__"]["amount_sum"] == 1234.75


def test_decimal_labels_keep_their_exact_text(ask):
    rows = by_path(ask({"rowFields": ["price"], "valConfigs": [{"field": "amount", "agg": "sum"}]}))
    assert rows["10.50"]["price"] == "10.50"
    assert rows["10.50"]["amount_sum"] == 1234.5


def test_a_large_payload_holds_the_same_values_as_an_inline_one(ask):
    state = {"rowFields": ["price"], "valConfigs": MONEY}
    inline = ask(state)["payload"]
    reference = ask(state, inline_payload_bytes=10)["payload"]["payloadRef"]
    stored = ask.gateway.payload_store.get(reference["id"])
    assert json.loads(gzip.decompress(stored.body))["data"] == inline["data"]


def test_chart_rows_hold_numbers(ask):
    response = ask({"rowFields": ["r"], "valConfigs": MONEY}, "chart", {"table": "t", "paneId": "chart"})
    rows = [row for row in response["payload"]["rows"] if row.get("r") == "A"]
    assert rows and rows[0]["amount_sum"] == 1234.75


def test_colour_scale_ranges_are_numbers_on_first_and_cached_reads(ask):
    state = {"rowFields": ["price"], "valConfigs": [{"field": "amount", "agg": "sum"}]}
    reads = [ask(state)["payload"]["colorScaleStats"] for _ in range(3)]
    assert reads[0]["byCol"]["amount_sum"] == {"min": 0.25, "max": 1234.5}
    assert reads[0]["table"] == {"min": 0.25, "max": 1234.5}
    assert reads[1] == reads[2] == reads[0]


@pytest.mark.parametrize("case", json.loads((Path(__file__).parent / "fixtures" / "measure_identity.json").read_text()))
def test_measure_identifiers_follow_the_shared_rule(case):
    unique = with_unique_measure_ids(case["measures"])
    assert [measure_id(config) for config in unique] == case.get("serverIds", case["ids"])
    assert with_unique_measure_ids(unique) == unique


def test_two_measures_on_one_field(ask):
    rows = by_path(ask({"rowFields": ["r"], "valConfigs": [
        {"field": "v", "agg": "sum"},
        {"field": "v", "agg": "sum", "windowFn": "percent_of_grand_total"},
        {"field": "p", "agg": "formula", "formula": "[v] * 2"},
    ]}))
    assert [rows["A"][column] for column in ("v_sum", "v_sum_2", "p")] == [3, 0.5, 6]
    assert [rows["__grand_total__"][column] for column in ("v_sum", "v_sum_2", "p")] == [6, 1, 12]


def test_a_failed_drill_is_an_error_not_an_empty_result(ask, monkeypatch):
    async def fail(*_args, **_kwargs):
        raise RuntimeError("password=secret")

    drill = {"rowPath": "A", "rowFields": ["r"]}
    state = {"rowFields": ["r"], "valConfigs": [{"field": "v", "agg": "sum"}]}
    assert len(ask(state, "drill", drill)["payload"]["rows"]) == 2
    for owner in (ask.adapter, ask.adapter.controller):
        for name in [name for name in dir(owner) if "drill" in name.lower() and callable(getattr(owner, name))]:
            monkeypatch.setattr(owner, name, fail)
    response = ask(state, "drill", drill)
    assert response["status"] == "error"
    assert response["message"] and "secret" not in json.dumps(response)
