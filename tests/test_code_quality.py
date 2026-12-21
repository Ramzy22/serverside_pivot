"""
Regression tests for code quality issues QUAL-03 and QUAL-04.

QUAL-03: PivotController had duplicate run_pivot_arrow() method (method shadowing bug).
QUAL-04: update_cell and update_record used string interpolation of values into SQL (injection risk).
"""
import inspect
import os
import sys
from unittest.mock import patch

import pyarrow as pa
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'pivot_engine'))


def test_no_duplicate_run_pivot_arrow():
    """QUAL-03: PivotController must define run_pivot_arrow exactly once."""
    from pivot_engine import PivotController
    methods = [name for name, _ in inspect.getmembers(PivotController, predicate=inspect.isfunction)
               if name == 'run_pivot_arrow']
    assert len(methods) == 1, f"Expected 1 run_pivot_arrow, found {len(methods)}"


@pytest.fixture
def editable_controller():
    from pivot_engine import PivotController

    controller = PivotController(backend_uri=":memory:")
    try:
        controller.load_data_from_arrow("items", pa.table({"uuid": ["a'1"], "label": ["original"]}))
        yield controller
    finally:
        controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["update_cell", "update_record"])
async def test_updates_bind_values_and_keys(editable_controller, method):
    controller = editable_controller
    executor = controller.mutation_executor
    with patch.object(executor, "execute_parameterized_mutation", wraps=executor.execute_parameterized_mutation) as write:
        if method == "update_cell":
            result = await controller.update_cell("items", "a'1", "label", "O'Brien")
            assert result == {"status": "success", "updated": 1}
        else:
            assert await controller.update_record("items", {"uuid": "a'1"}, {"label": "O'Brien"})
    write.assert_called_once_with("UPDATE items SET label = ? WHERE uuid = ?", ["O'Brien", "a'1"])
    assert controller.fetch_matching_rows("items", {"uuid": "a'1"})[0]["label"] == "O'Brien"
