from contextlib import contextmanager
from unittest.mock import Mock

import pyarrow as pa
import pytest
from pivot_engine import ScalablePivotController
from pivot_engine.backends.capabilities import resolve_backend_capabilities
from pivot_engine.editing import DatabaseMutationExecutor, MutationController


@pytest.mark.asyncio
async def test_executor_only_needs_the_mutation_contract():
    controller = Mock(spec_set=MutationController)
    controller.backend_capabilities = resolve_backend_capabilities(None, connection_uri="duckdb://:memory:")
    controller.con = Mock(spec_set=["execute"])
    controller.get_table_columns.return_value = ["id", "amount"]
    controller.fetch_matching_rows.return_value = [{"id": 1, "amount": 5}]
    events = []

    @contextmanager
    def transaction():
        events.append("begin")
        yield
        events.append("commit")

    controller.mutation_transaction.side_effect = transaction
    controller.con.execute.side_effect = lambda *_: events.append("write")
    controller.invalidate_mutation_caches.side_effect = lambda *a, **kw: events.append("invalidate")
    executor = DatabaseMutationExecutor(controller)
    result = await executor.apply_row_transaction(
        "sales", {"update": [{"key_columns": {"id": 1}, "updates": {"amount": 8}}]}
    )
    assert result["applied"]["update"] == 1
    assert events == ["begin", "write", "commit", "invalidate"]
    controller.invalidate_mutation_caches.assert_called_once_with("sales", structural=False)
    controller.con.execute.assert_called_once_with("UPDATE sales SET amount = ? WHERE id = ?", [8, 1])


@pytest.fixture
def sales(monkeypatch):
    controller = ScalablePivotController(backend_uri=":memory:")
    try:
        controller.load_data_from_arrow("sales", pa.table({"id": [1, 2, 3], "amount": [10, 20, 30]}))
        invalidate = Mock(wraps=controller.invalidate_mutation_caches)
        monkeypatch.setattr(controller, "invalidate_mutation_caches", invalidate)
        yield controller
    finally:
        controller.close()


@pytest.mark.asyncio
async def test_mixed_transaction_invalidates_once_and_captures_history(sales):
    result = await sales.apply_row_transaction("sales", {
        "remove": [{"key_columns": {"id": 1}}],
        "update": [{"key_columns": {"id": 2}, "updates": {"amount": 21}}],
        "upsert": [
            {"key_columns": {"id": 3}, "row_data": {"amount": 31}},
            {"key_columns": {"id": 4}, "row_data": {"amount": 40}},
        ],
        "add": [{"key_columns": {"id": 5}, "row_data": {"id": 5, "amount": 50}}],
    })
    assert result["applied"] == {"remove": 1, "update": 1, "upsertUpdated": 1, "upsertInserted": 1, "add": 1}
    assert result["rowCountDelta"] == 1
    assert result["history"]["captureable"]
    assert result["inverseTransaction"]["add"] == [{"id": 1, "amount": 10}]
    assert result["redoTransaction"]["add"] == [{"id": 5, "amount": 50}]
    assert sales.resolve_table("sales").order_by("id").to_pyarrow()["amount"].to_pylist() == [21, 31, 40, 50]
    sales.invalidate_mutation_caches.assert_called_once_with("sales", structural=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(("strategy", "expected"), [("equal", [15, 24]), ("proportional", [13, 26])])
async def test_integer_aggregate_distributes_the_exact_sum(sales, strategy, expected):
    result = await sales.apply_row_transaction("sales", {
        "update": [{
            "key_columns": {"id": [1, 2]},
            "aggregate_edit": {
                "rowId": "pair",
                "columnId": "amount_sum",
                "column": "amount",
                "aggregationFn": "sum",
                "newValue": 39,
                "propagationStrategy": strategy,
            },
        }],
    })
    assert result["applied"]["update"] == 2
    assert sales.resolve_table("sales").order_by("id").to_pyarrow()["amount"].to_pylist() == [*expected, 30]
    sales.invalidate_mutation_caches.assert_called_once_with("sales", structural=False)


@pytest.mark.asyncio
async def test_failed_and_empty_transactions_leave_cache_intact(sales, monkeypatch):
    execute = sales.mutation_executor.execute_parameterized_mutation

    def fail_after_write(sql, params):
        execute(sql, params)
        raise RuntimeError("after write")

    monkeypatch.setattr(sales.mutation_executor, "execute_parameterized_mutation", fail_after_write)
    with pytest.raises(RuntimeError, match="after write"):
        await sales.apply_row_transaction("sales", {"remove": [{"key_columns": {"id": 1}}]})
    assert sales.count_matching_rows("sales", {"id": 1}) == 1
    await sales.apply_row_transaction("sales", {})
    sales.invalidate_mutation_caches.assert_not_called()
