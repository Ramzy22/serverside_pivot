"""Live results equal the independent reference over the same committed revision (REQ-LIVE-002).

The reactive coordinator maintains aggregates incrementally (Tier A) with
targeted (Tier B) and full (Tier C) re-queries.  After every committed batch
its visible tree must equal a fresh core evaluation of the current table:
same nodes (by canonical typed identity) and the same values.
"""

from __future__ import annotations

from decimal import Decimal

import pyarrow as pa
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pivot_engine.core.identity import CanonicalPathCodec
from pivot_engine.core.ir import MeasureRef, PivotQuery
from pivot_engine.streaming.exact_measure_engine import (
    ExactMeasureEngine,
    GroupSufficientStats,
    SufficientStatCell,
    _add_exact,
    _mul_exact,
    _sub_exact,
    values_equal,
)
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from ..oracle.equivalence import equivalent as _same
from ..oracle.ir_adapter import oracle_rows
from ..test_streaming_diff_correctness import _make_stack

DIM = st.sampled_from(["A", "B", "a", "", None])
VAL = st.one_of(st.none(), st.integers(-9, 9).map(float))
ROW = st.fixed_dictionaries({"r": DIM, "c": DIM, "v": VAL})
AGGS = ["sum", "count", "avg", "min", "max"]

MUTATION = st.one_of(
    st.tuples(st.just("insert"), ROW),
    st.tuples(st.just("update"), st.integers(0, 9), st.sampled_from(["r", "c", "v"]), st.one_of(DIM, VAL)),
    st.tuples(st.just("delete"), st.integers(0, 9)),
)


def _table(rows):
    return pa.table({
        "id": pa.array([r["id"] for r in rows], pa.int64()),
        "r": pa.array([r["r"] for r in rows], pa.string()),
        "c": pa.array([r["c"] for r in rows], pa.string()),
        "v": pa.array([r["v"] for r in rows], pa.float64()),
    })


def _reference_nodes(rows, aggs):
    q = PivotQuery(dataset="lt", rows=("r", "c"), measures=tuple(MeasureRef(f"v_{a}", a, "v") for a in aggs))
    return {CanonicalPathCodec.encode(path): values for path, values in oracle_rows(q, rows) if path}


def _live_nodes(live, aggs):
    rows, _ = live.materialize_hierarchy_rows()
    return {r["_canonicalPath"]: {f"v_{a}": r.get(f"v_{a}") for a in aggs} for r in rows if not r.get("_isTotal")}


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(initial=st.lists(ROW, min_size=1, max_size=8), mutations=st.lists(MUTATION, max_size=6),
       aggs=st.lists(st.sampled_from(AGGS), min_size=1, max_size=3, unique=True))
def test_live_tree_equals_core_after_every_batch(initial, mutations, aggs):  # REQ-LIVE-002
    rows = [{"id": i, **r} for i, r in enumerate(initial)]
    adapter, source, _, _, coordinator, _ = _make_stack(_table(rows), "lt")
    spec = PivotSpec(table="lt", rows=["r", "c"], measures=[Measure(field="v", agg=a, alias=f"v_{a}") for a in aggs])
    live = coordinator.acquire_live_query(spec)
    next_id = len(rows)
    previous_batch = None
    for step, m in enumerate(mutations):
        live_ids = [r["id"] for r in rows]
        if m[0] == "insert":
            payload, mode = [{"id": next_id, **m[1]}], "insert"
            rows.append(dict(payload[0]))
            next_id += 1
        elif not live_ids:
            continue
        elif m[0] == "update":
            target = live_ids[m[1] % len(live_ids)]
            field, value = m[2], m[3]
            if field == "v" and isinstance(value, str) or field != "v" and isinstance(value, float):
                continue  # keep column types
            payload, mode = [{"id": target, field: value}], "update"
            next(r for r in rows if r["id"] == target)[field] = value
        else:
            target = live_ids[m[1] % len(live_ids)]
            payload, mode = [{"id": target}], "delete"
            rows = [r for r in rows if r["id"] != target]
        batch = source.apply_mutation_batch("lt", payload, mode=mode, key_fields=["id"])
        live.apply_batch(batch)
        # An already committed revision can be redelivered after reconnection.
        live.apply_batch(batch)
        if previous_batch is not None:
            live.apply_batch(previous_batch)
        previous_batch = batch
        current = adapter.controller.resolve_table("lt").to_pyarrow()
        assert sorted(current.to_pylist(), key=lambda r: r["id"]) == sorted(rows, key=lambda r: r["id"])
        expected, got = _reference_nodes(rows, aggs), _live_nodes(live, aggs)
        assert set(got) == set(expected), f"step {step}: live nodes differ from the reference"
        for key, values in expected.items():
            bad = {k: (got[key][k], v) for k, v in values.items() if not _same(got[key][k], v)}
            assert not bad, f"step {step} {CanonicalPathCodec.decode(key)}: (live, reference) {bad}"


def test_live_tree_orders_null_members_last():
    rows = [{"id": 0, "r": None, "c": "x", "v": 1.0},
            {"id": 1, "r": "A", "c": "x", "v": 2.0},
            {"id": 2, "r": "a", "c": "x", "v": 3.0}]
    _, _, _, _, coordinator, _ = _make_stack(_table(rows), "lt")
    live = coordinator.acquire_live_query(
        PivotSpec(table="lt", rows=["r"], measures=[Measure(field="v", agg="sum", alias="v_sum")]))
    order = [r.get("r") for r in live.materialize_hierarchy_rows()[0] if not r.get("_isTotal")]
    assert order == ["A", "a", None]
    descending, _ = live.materialize_hierarchy_rows(sort_specs=[{"field": "r", "order": "desc"}])
    assert [r["r"] for r in descending] == ["a", "A", None]


def test_parent_change_invalidates_untouched_sibling_share():
    rows = [{"id": 0, "r": "Bond", "c": "A", "v": 2.0},
            {"id": 1, "r": "Bond", "c": "B", "v": 6.0}]
    _, source, snapshots, _, coordinator, _ = _make_stack(_table(rows), "lt")
    measure = Measure(field="v", agg="sum", alias="share", window_func="percent_of_parent")
    baseline = snapshots.capture_snapshot("lt", label="Initial parent shares")
    live = coordinator.acquire_live_query(PivotSpec(table="lt", rows=["r", "c"], measures=[measure]))
    sibling = CanonicalPathCodec.encode(("Bond", "A"))

    def share():
        return next(r["share"] for r in live.materialize_hierarchy_rows()[0] if r["_canonicalPath"] == sibling)

    assert share() == 0.25
    batch = source.apply_mutation_batch("lt", [{"id": 1, "v": 2.0}], mode="update", key_fields=["id"])
    assert sibling in live.apply_batch(batch).dirty_paths
    assert share() == 0.5
    comparison = coordinator.compute_comparison_for_live_query(live, baseline_id=baseline.snapshot_id)
    child = next(row for row in comparison.rows if row.path_values == ("Bond", "A"))
    assert child.diffs["share"].delta == 0.25


def test_live_diff_cannot_merge_adjacent_large_integers():
    assert not values_equal(2**53, 2**53 + 1)
    assert not values_equal(2**53 + 1, float(2**53 + 1))


def test_live_decimal_sum_and_retraction_keep_low_digits():
    amount = Decimal("12345678901234567890123456789012.123456")
    cent = Decimal("0.000001")
    state = SufficientStatCell(agg="sum", total=amount, nn_count=1)
    state.apply_row_delta(new_val=cent, has_new=True)
    assert state.value() == Decimal("12345678901234567890123456789012.123457")
    state.apply_row_delta(old_val=cent, has_old=True)
    assert state.value() == amount


@pytest.mark.parametrize(("operator", "a", "b", "expected"), [
    (_add_exact, Decimal("1.5"), Decimal("NaN"), "NaN"),
    (_add_exact, Decimal(1), float("inf"), "Infinity"),
    (_sub_exact, Decimal("Infinity"), Decimal("Infinity"), "NaN"),
    (_mul_exact, Decimal("NaN"), Decimal("NaN"), "NaN"),
    (_mul_exact, Decimal("sNaN"), Decimal(2), "NaN"),
    (_mul_exact, Decimal(0), Decimal("Infinity"), "NaN"),
])
def test_live_decimal_arithmetic_propagates_non_finite_values(operator, a, b, expected):
    assert str(operator(a, b)) == expected


@pytest.mark.parametrize("window", [
    "percent_of_total", "percent_of_grand_total", "percent_of_col", "percent_of_row", "percent_of_parent",
])
@pytest.mark.parametrize(("other_value", "expected"), [(Decimal("0.2"), 0.1 / 0.3), (Decimal("-0.1"), None)])
def test_live_percent_denominators_use_double_arithmetic(window, other_value, expected):
    engine = ExactMeasureEngine([Measure(field="v", agg="sum", alias="share", window_func=window)])
    raw = Decimal("0.1")
    group = GroupSufficientStats('["Bond","A"]', ("Bond", "A"), 0, cells={
        ("x", "share"): SufficientStatCell(agg="sum", total=raw, nn_count=1),
        ("y", "share"): SufficientStatCell(agg="sum", total=other_value, nn_count=1),
    })
    parent = GroupSufficientStats('["Bond"]', ("Bond",), 0, cells={
        ("x", "share"): SufficientStatCell(agg="sum", total=raw + other_value, nn_count=2),
    })
    result = engine.materialize_row_scalars(group, col_keys=["x", "y"], grand_total_group=parent, parent_group=parent)
    actual = result["x_share"]
    if expected is None:
        assert actual is None
    else:
        assert isinstance(actual, float)
        assert actual == expected
