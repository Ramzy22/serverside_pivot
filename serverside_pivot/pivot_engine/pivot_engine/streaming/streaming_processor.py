"""
StreamAggregationProcessor - Real-time stream processing for pivot aggregations
"""
import asyncio
from dataclasses import dataclass
import hashlib
import json
import threading
import time
from typing import Dict, Any, Optional, Callable, List, Mapping
import pyarrow as pa
import ibis
from pivot_engine.types.pivot_spec import PivotSpec
from pivot_engine.cdc.models import Change
from pivot_engine.core.connection import exclusive, lookup, read
from pivot_engine.core.literals import exact_decimals
from pivot_engine.streaming.exact_state import (
    CDCJobSnapshot,
    CDCStateBudgetExceeded,
    CDCStateLimits,
    CDCStateStore,
    CanonicalScalarCodec,
    ExactCDCStateError,
    ExactGroupState,
    MemoryCDCStateStore,
    StateVersionConflict,
    validate_cdc_snapshot_limits,
)
from pivot_engine.resource_governor import SYSTEM_ACCOUNT, current_workload_account
from ibis.expr.api import Table as IbisTable


@dataclass(frozen=True)
class StreamingJobResult:
    """A freshness-bearing streaming result that remains mapping-friendly."""

    status: str
    values: Dict[str, Any]
    reason: Optional[str] = None

    def __getitem__(self, key: str) -> Any:
        return self.values[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self.values.get(key, default)


class StreamAggregationProcessor:
    def __init__(
        self,
        kafka_config: Optional[Dict[str, Any]] = None,
        state_store: Optional[Any] = None,
        cdc_state_limits: Optional[CDCStateLimits] = None,
    ):
        self.kafka_config = kafka_config or {}
        self.cdc_state_limits = cdc_state_limits or CDCStateLimits()
        self.aggregation_jobs = {}
        self.stream_clients = {}
        self.job_tasks = {}
        self.job_results = {}
        self.job_callbacks = {}
        
        self.cdc_state_store: CDCStateStore
        if isinstance(state_store, CDCStateStore):
            # Exact state is a separate, narrow persistence domain.  Retain an
            # in-memory legacy store only for compatibility callbacks that have
            # not moved to process_change yet.
            from pivot_engine.streaming.state_store import MemoryStateStore

            self.state_store = MemoryStateStore()
            self.cdc_state_store = state_store
        # Initialize legacy State Store
        elif state_store:
            self.state_store = state_store
            self.cdc_state_store = MemoryCDCStateStore(self.cdc_state_limits)
        else:
            # Check if we can use Redis from config
            if self.kafka_config.get('redis_host'):
                from pivot_engine.cache.redis_cache import RedisCache
                from pivot_engine.streaming.state_store import RedisStateStore
                try:
                    redis_cache = RedisCache(
                        host=self.kafka_config.get('redis_host', 'localhost'),
                        port=self.kafka_config.get('redis_port', 6379)
                    )
                    self.state_store = RedisStateStore(redis_cache)
                except Exception:
                    from pivot_engine.streaming.state_store import MemoryStateStore
                    self.state_store = MemoryStateStore()
            else:
                from pivot_engine.streaming.state_store import MemoryStateStore
                self.state_store = MemoryStateStore()
            self.cdc_state_store = MemoryCDCStateStore(self.cdc_state_limits)

    async def create_real_time_aggregation_job(self, pivot_spec: PivotSpec):
        """Create a stream processing job for real-time aggregations"""
        stable_spec = json.dumps(
            pivot_spec.to_dict(),
            ensure_ascii=False,
            sort_keys=True,
            default=str,
            separators=(",", ":"),
        )
        accounting_account = current_workload_account.get()
        fingerprint_input = stable_spec
        if accounting_account.tenant_id is not None:
            fingerprint_input += "\0account:" + accounting_account.tenant_id
        job_id = f"agg_job_{pivot_spec.table}_{hashlib.sha256(fingerprint_input.encode('utf-8')).hexdigest()[:16]}"

        # Create the streaming job configuration
        job_config = {
            'job_id': job_id,
            'table': pivot_spec.table,
            'rows': pivot_spec.rows,
            'measures': [{'field': m.field, 'agg': m.agg, 'alias': m.alias} for m in pivot_spec.measures],
            'filters': pivot_spec.filters,
            'window_size': 60,  # 60 seconds default window
            'last_update': time.time(),
            'accounting_account': accounting_account,
            # 'current_state': {}  REMOVED: State is now managed by state_store
        }

        # Initialize current state with empty aggregations
        initial_state = {}
        self._init_current_state_dict(initial_state, pivot_spec.measures)
        await self.state_store.save_state(job_id, initial_state)

        # Store job configuration
        self.aggregation_jobs[job_id] = job_config

        # Start background processing task
        task = asyncio.create_task(self._process_job_stream(job_id))
        self.job_tasks[job_id] = task

        return job_id

    def _init_current_state_dict(self, state_dict: Dict[str, Any], measures):
        """Initialize the current state dict with proper aggregation types"""
        for measure in measures:
            alias = measure.alias
            if measure.agg in ['sum', 'avg', 'count']:
                state_dict[alias] = 0
            elif measure.agg in ['min', 'max']:
                state_dict[alias] = None

    # kept for backward compatibility if needed, but redirects to new method
    def _init_current_state(self, job_config: Dict[str, Any], measures):
        # This was modifying job_config['current_state'] directly. 
        # Since we removed it, this is no-op or we create a temp dict
        return None

    async def _process_job_stream(self, job_id: str):
        """Background task to process stream updates"""
        while job_id in self.aggregation_jobs:
            await asyncio.sleep(0.1)  # Yield control to other tasks

    async def maintain_incremental_views(self, pivot_specs):
        """Maintain pre-computed views that update incrementally"""
        job_ids = []
        for spec in pivot_specs:
            job_id = await self.create_real_time_aggregation_job(spec)
            job_ids.append(job_id)
        return job_ids

    async def process_stream_update(self, table_name: str, record: Dict[str, Any], operation: str = 'INSERT'):
        """Compatibility entry point that never fabricates an exact event."""
        normalized_operation = str(operation or "INSERT").upper()
        change = Change(
            table=table_name,
            type=normalized_operation,
            new_row=record if normalized_operation in {"INSERT", "UPDATE"} else None,
            old_row=record if normalized_operation == "DELETE" else None,
            invalidation_reason="legacy_stream_record_without_cdc_metadata",
        )
        return await self.process_change(change)

    def _matches_filters(self, record: Dict[str, Any], filters: list) -> bool:
        """Check if a record matches the specified filters"""
        if not filters:
            return True

        for f in filters:
            field = f.get('field')
            op = f.get('op', '=')
            value = f.get('value')

            if field not in record:
                return False

            record_value = record[field]

            try:
                if op == '=' or op == '==':
                    if record_value != value:
                        return False
                elif op == '!=':
                    if record_value == value:
                        return False
                elif op == '>':
                    if record_value <= value:
                        return False
                elif op == '>=':
                    if record_value < value:
                        return False
                elif op == '<':
                    if record_value >= value:
                        return False
                elif op == '<=':
                    if record_value > value:
                        return False
                elif op == 'in':
                    if not isinstance(value, (list, tuple, set)) or record_value not in value:
                        return False
                elif op == 'between':
                    if (
                        not isinstance(value, (list, tuple))
                        or len(value) != 2
                        or not value[0] <= record_value <= value[1]
                    ):
                        return False
                else:
                    return False
            except TypeError:
                return False

        return True

    def _jobs_for_table(self, table_name: str) -> List[Dict[str, Any]]:
        return [
            job for job in self.aggregation_jobs.values()
            if job.get("table") == table_name
        ]

    @staticmethod
    def _group_key(job: Mapping[str, Any], row: Mapping[str, Any]) -> str:
        values = [
            CanonicalScalarCodec.encode(row.get(str(field)))
            for field in list(job.get("rows") or [])
        ]
        return json.dumps(values, ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _group_label(group_key: str) -> Any:
        values = [CanonicalScalarCodec.decode(value) for value in json.loads(group_key)]
        if len(values) == 1:
            return str(values[0])
        return tuple(values)

    def _apply_row(
        self,
        snapshot: CDCJobSnapshot,
        job: Mapping[str, Any],
        row: Mapping[str, Any],
        sign: int,
    ) -> None:
        if not self._matches_filters(dict(row), list(job.get("filters") or [])):
            return
        group_key = self._group_key(job, row)
        group = snapshot.groups.get(group_key)
        new_group = group is None
        if group is None:
            if sign < 0:
                raise ExactCDCStateError("CDC group removal has no matching state.")
            if len(snapshot.groups) >= self.cdc_state_limits.max_groups:
                raise CDCStateBudgetExceeded(
                    "CDC group state exceeds its configured budget."
                )
            group = ExactGroupState()
        self._ensure_extrema_capacity(snapshot, group, job, row, sign)
        if new_group:
            snapshot.groups[group_key] = group
        group.apply(row, sign, list(job.get("measures") or []))
        if group.row_count == 0:
            snapshot.groups.pop(group_key, None)
        validate_cdc_snapshot_limits(snapshot, self.cdc_state_limits)

    def _ensure_extrema_capacity(
        self,
        snapshot: CDCJobSnapshot,
        group: ExactGroupState,
        job: Mapping[str, Any],
        row: Mapping[str, Any],
        sign: int,
    ) -> None:
        """Reject a distinct min/max value before mutating cloned state."""

        if sign < 0:
            return
        existing_values = sum(
            len(accumulator.value_counts)
            for current_group in snapshot.groups.values()
            for accumulator in current_group.measures.values()
            if accumulator.aggregation in {"min", "max"}
        )
        additions: set[tuple[str, str]] = set()
        for measure in list(job.get("measures") or []):
            field_name = ExactGroupState._measure_value(measure, "field")
            aggregation = str(
                ExactGroupState._measure_value(measure, "agg") or ""
            ).lower()
            if (
                aggregation not in {"min", "max"}
                or not field_name
                or field_name not in row
                or row[field_name] is None
            ):
                continue
            alias = str(
                ExactGroupState._measure_value(measure, "alias") or field_name
            )
            accumulator = group.measures.get(alias)
            encoded = CanonicalScalarCodec.encode(row[field_name])
            if accumulator is None or encoded not in accumulator.value_counts:
                additions.add((alias, encoded))
        if existing_values + len(additions) > self.cdc_state_limits.max_extrema_values:
            raise CDCStateBudgetExceeded(
                "CDC extrema state exceeds its configured budget."
            )

    def _apply_exact_transition(
        self,
        snapshot: CDCJobSnapshot,
        job: Mapping[str, Any],
        change: Change,
    ) -> CDCJobSnapshot:
        next_snapshot = snapshot.clone()
        next_snapshot.status = "fresh"
        next_snapshot.invalidation_reason = None
        operation = str(change.type or "").upper()
        if operation == "INSERT":
            self._apply_row(next_snapshot, job, change.new_row or {}, 1)
        elif operation == "DELETE":
            self._apply_row(next_snapshot, job, change.old_row or {}, -1)
        elif operation == "UPDATE":
            self._apply_row(next_snapshot, job, change.old_row or {}, -1)
            self._apply_row(next_snapshot, job, change.new_row or {}, 1)
        else:
            raise ExactCDCStateError("CDC operation is not supported for exact state.")
        advanced = next_snapshot.advance(change)
        validate_cdc_snapshot_limits(advanced, self.cdc_state_limits)
        return advanced

    @staticmethod
    def _normalized_checkpoints(
        checkpoints: Mapping[str, tuple[int, str]],
    ) -> Dict[str, tuple[int, str]]:
        normalized: Dict[str, tuple[int, str]] = {}
        for partition, checkpoint in checkpoints.items():
            if not isinstance(checkpoint, tuple) or len(checkpoint) != 2:
                raise ExactCDCStateError(
                    "CDC snapshot checkpoints must be (sequence, event_id) pairs."
                )
            sequence, event_id = checkpoint
            if (
                not isinstance(sequence, int)
                or isinstance(sequence, bool)
                or not str(event_id or "").strip()
            ):
                raise ExactCDCStateError("CDC snapshot checkpoint is invalid.")
            normalized[str(partition or "0")] = (int(sequence), str(event_id))
        if not normalized:
            raise ExactCDCStateError(
                "CDC bootstrap requires an authoritative source checkpoint."
            )
        return normalized

    def _account_for_job(self, job_id: str):
        job = self.aggregation_jobs.get(str(job_id)) or {}
        return job.get("accounting_account", SYSTEM_ACCOUNT)

    async def _load_exact_job(self, job_id: str) -> CDCJobSnapshot:
        token = current_workload_account.set(self._account_for_job(job_id))
        try:
            return await self.cdc_state_store.load(str(job_id))
        finally:
            current_workload_account.reset(token)

    async def _save_exact_job(
        self, job_id: str, expected_version: int, snapshot: CDCJobSnapshot
    ) -> CDCJobSnapshot:
        token = current_workload_account.set(self._account_for_job(job_id))
        try:
            return await self.cdc_state_store.compare_and_swap(
                str(job_id), expected_version, snapshot
            )
        finally:
            current_workload_account.reset(token)

    async def bootstrap_job(
        self,
        job_id: str,
        rows: List[Mapping[str, Any]],
        *,
        checkpoints: Mapping[str, tuple[int, str]],
    ) -> None:
        """Build exact state from one source-consistent snapshot and watermark.

        A producer must obtain the rows and checkpoints atomically from its
        source.  Without that watermark, later events cannot prove that none
        were missed between the scan and subscription.
        """
        job = self.aggregation_jobs.get(str(job_id))
        if job is None:
            raise KeyError(f"Unknown streaming job: {job_id}")
        normalized_checkpoints = self._normalized_checkpoints(checkpoints)
        for _ in range(2):
            current = await self._load_exact_job(str(job_id))
            if current.status == "fresh" and current.checkpoints:
                # A recreated worker recovered durable exact state.  Never
                # rescan and overwrite it with a later, uncoordinated source
                # read.
                return
            bootstrapped = CDCJobSnapshot.empty(str(job_id))
            bootstrapped.status = "fresh"
            bootstrapped.invalidation_reason = None
            bootstrapped.checkpoints = dict(normalized_checkpoints)
            try:
                for row in rows:
                    if not isinstance(row, Mapping):
                        raise ExactCDCStateError("CDC bootstrap rows must be mappings.")
                    self._apply_row(bootstrapped, job, row, 1)
                await self._save_exact_job(
                    str(job_id), current.version, bootstrapped
                )
                return
            except CDCStateBudgetExceeded:
                await self._invalidate_job(
                    str(job_id), CDCStateBudgetExceeded.code, discard_state=True
                )
                return
            except StateVersionConflict:
                continue
        raise ExactCDCStateError("CDC source snapshot could not be installed safely.")

    async def _invalidate_job(
        self, job_id: str, reason: str, *, discard_state: bool = False
    ) -> None:
        for _ in range(2):
            snapshot = await self._load_exact_job(job_id)
            invalidated = (
                CDCJobSnapshot.empty(job_id) if discard_state else snapshot.clone()
            )
            invalidated.status = "invalidated"
            invalidated.invalidation_reason = reason
            try:
                await self._save_exact_job(
                    job_id, snapshot.version, invalidated
                )
                return
            except StateVersionConflict:
                continue
        raise ExactCDCStateError("CDC state could not be invalidated safely.")

    async def invalidate_table(self, table_name: str, reason: str) -> int:
        jobs = self._jobs_for_table(table_name)
        for job in jobs:
            await self._invalidate_job(str(job["job_id"]), reason)
        return len(jobs)

    async def _notify_callback(self, job_id: str) -> None:
        callback = self.job_callbacks.get(job_id)
        if callback is None:
            return
        try:
            result = await self.get_job_result(job_id)
            outcome = callback(result)
            if asyncio.iscoroutine(outcome):
                await outcome
        except Exception:
            # Callbacks are notifications only; state has already been
            # persisted and a callback cannot make it stale.
            return

    async def process_change(self, change: Change) -> Dict[str, int]:
        """Apply one trusted event or invalidate jobs that cannot be updated."""
        if change.is_invalidating():
            return {
                "exact": 0,
                "invalidated": await self.invalidate_table(
                    change.table,
                    change.invalidation_reason or "incomplete_change",
                ),
                "ignored": 0,
            }

        exact = invalidated = ignored = 0
        for job in self._jobs_for_table(change.table):
            job_id = str(job["job_id"])
            for _ in range(2):
                snapshot = await self._load_exact_job(job_id)
                decision = snapshot.accept(
                    change.partition, int(change.sequence), str(change.event_id)
                )
                if decision == "replay":
                    ignored += 1
                    break
                if decision == "out_of_order":
                    await self._invalidate_job(job_id, "out_of_order_source_event")
                    invalidated += 1
                    break
                if decision == "gap":
                    await self._invalidate_job(job_id, "missed_source_event")
                    invalidated += 1
                    break
                if snapshot.status != "fresh" or not snapshot.checkpoints:
                    # A prior incomplete event invalidated this job.  We must
                    # not resume from an unknown baseline using later deltas.
                    invalidated += 1
                    break
                try:
                    next_snapshot = self._apply_exact_transition(snapshot, job, change)
                    await self._save_exact_job(
                        job_id, snapshot.version, next_snapshot
                )
                except StateVersionConflict:
                    continue
                except CDCStateBudgetExceeded:
                    await self._invalidate_job(
                        job_id,
                        CDCStateBudgetExceeded.code,
                        discard_state=True,
                    )
                    invalidated += 1
                    break
                except ExactCDCStateError:
                    await self._invalidate_job(job_id, "invalid_exact_transition")
                    invalidated += 1
                    break
                else:
                    job["last_update"] = time.time()
                    exact += 1
                    await self._notify_callback(job_id)
                    break
            else:
                await self._invalidate_job(job_id, "state_conflict")
                invalidated += 1
        return {"exact": exact, "invalidated": invalidated, "ignored": ignored}

    async def get_job_result(self, job_id: str) -> Optional[StreamingJobResult]:
        """Return a fresh exact result or an explicit invalidated status."""
        job = self.aggregation_jobs.get(job_id)
        if job is None:
            return None
        snapshot = await self._load_exact_job(job_id)
        if snapshot.status == "uninitialized" or (
            snapshot.status == "fresh" and not snapshot.checkpoints
        ):
            return StreamingJobResult(
                status="unavailable",
                values={},
                reason="authoritative_snapshot_required",
            )
        if snapshot.status != "fresh":
            return StreamingJobResult(
                status="invalidated",
                values={},
                reason=snapshot.invalidation_reason,
            )
        row_fields = list(job.get("rows") or [])
        if not row_fields:
            group = snapshot.groups.get("[]")
            return StreamingJobResult(
                status="fresh",
                values=group.result() if group is not None else {},
            )
        grouped_values = {
            self._group_label(group_key): group.result()
            for group_key, group in snapshot.groups.items()
        }
        return StreamingJobResult(status="fresh", values={"groups": grouped_values})

    def register_callback(self, job_id: str, callback: Callable):
        """Register a callback to be called when job results update"""
        self.job_callbacks[job_id] = callback


class IncrementalMaterializedViewManager:
    """Manages incremental materialized views that update in real-time"""

    def __init__(self, database: ibis.BaseBackend):
        self.database = database  # This should be an Ibis connection
        self.views = {}  # Store view metadata
        self.dependencies = {}  # Store table dependencies
        self.view_data = {}  # Cache for view data

    def _view_expression(self, view_info: Dict[str, Any]):
        base_table = lookup(self.database, view_info['source_table'])
        filtered_table = base_table
        filters = view_info.get('filters') or []
        if filters:
            filter_expr = self._build_ibis_filter_expression(base_table, filters)
            if filter_expr is not None:
                filtered_table = filtered_table.filter(filter_expr)
        aggregations = [
            getattr(filtered_table[measure.field], measure.agg)().name(measure.alias)
            for measure in view_info['measures']
        ]
        if view_info['grouping_cols']:
            return filtered_table.group_by(view_info['grouping_cols']).aggregate(aggregations)
        return filtered_table.aggregate(aggregations)

    async def _refresh_view(self, view_name: str) -> None:
        view_info = self.views[view_name]
        expression = self._view_expression(view_info)
        with exclusive(self.database), exact_decimals():
            self.database.create_table(view_name, expression, overwrite=True)
        table = read(expression)
        self.view_data[view_name] = table.to_pylist()
        view_info['freshness'] = 'fresh'
        view_info['last_updated'] = time.time()

    async def invalidate_table(self, table_name: str, reason: str) -> int:
        names = [
            name for name, info in self.views.items()
            if info.get('source_table') == table_name
        ]
        for view_name in names:
            self.views[view_name]['freshness'] = 'invalidated'
            self.views[view_name]['invalidation_reason'] = reason
            self.view_data.pop(view_name, None)
            await self._refresh_view(view_name)
        return len(names)

    async def process_change(self, change: Change) -> None:
        """Refresh the portable physical-view path from authoritative Ibis data."""
        await self.invalidate_table(change.table, 'exact_event_refresh')

    async def create_incremental_view(self, pivot_spec: PivotSpec):
        """Create an incremental materialized view in the database using Ibis."""
        view_name = f"mv_{pivot_spec.table}_{abs(hash(str(pivot_spec.to_dict()))):x}"

        # Store view metadata
        self.views[view_name] = {
            'name': view_name,
            'spec': pivot_spec,
            'source_table': pivot_spec.table,
            'grouping_cols': pivot_spec.rows,
            'measures': pivot_spec.measures,
            'filters': pivot_spec.filters,
            'last_updated': 0.0,
            'dependencies': [pivot_spec.table],
            'refresh_interval': 300,  # 5 minutes default
            'freshness': 'initializing',
        }

        await self._refresh_view(view_name)

        return view_name

    def _build_ibis_filter_expression(self, table: IbisTable, filters: List[Dict[str, Any]]) -> Optional[ibis.Expr]:
        """Builds an Ibis filter expression from a list of filter dictionaries."""
        ibis_filters = []
        for f in filters:
            field = f.get('field')
            op = f.get('op', '=')
            value = f.get('value')

            if field not in table.columns:
                print(f"Warning: Filter field '{field}' not found in table.")
                continue

            col = table[field]

            if op in ['=', '==']:
                ibis_filters.append(col == value)
            elif op == '!=':
                ibis_filters.append(col != value)
            elif op == '<':
                ibis_filters.append(col < value)
            elif op == '<=':
                ibis_filters.append(col <= value)
            elif op == '>':
                ibis_filters.append(col > value)
            elif op == '>=':
                ibis_filters.append(col >= value)
            elif op == 'in':
                if isinstance(value, list):
                    ibis_filters.append(col.isin(value))
            elif op == 'between':
                if isinstance(value, (list, tuple)) and len(value) == 2:
                    ibis_filters.append(col.between(value[0], value[1]))
            # Add other operators as needed

        if not ibis_filters:
            return None
        
        # Combine all filters with AND
        combined_filter = ibis_filters[0]
        for f_expr in ibis_filters[1:]:
            combined_filter &= f_expr
        return combined_filter

    async def update_view_incrementally(self, view_name: str, changes: list):
        """Refresh a legacy materialized-view batch from its authoritative source.

        This compatibility entry point accepts unversioned dictionaries and does
        not have the durable group state required to reverse min/max (or an
        average after a delete) exactly.  Applying the old row-by-row cache
        arithmetic could therefore publish stale aggregate values.  Rebuild the
        physical view once for the entire batch instead.
        """
        if view_name not in self.views:
            return
        if not changes:
            return

        view_info = self.views[view_name]
        view_info['freshness'] = 'invalidated'
        view_info['invalidation_reason'] = 'legacy_batch_refresh'
        self.view_data.pop(view_name, None)
        await self._refresh_view(view_name)

    async def get_view_data(self, view_name: str) -> Optional[list]:
        """Get the current data from a materialized view"""
        if view_name in self.view_data:
            return self.view_data[view_name]
        if self.views.get(view_name, {}).get('freshness') == 'invalidated':
            return None
        # If not in cache, try to load from database
        if view_name in self.views:
            try:
                # Query the view using Ibis
                query_result = read(lookup(self.database, view_name))
                
                if query_result is not None:
                    self.view_data[view_name] = query_result.to_pylist()
                    return self.view_data[view_name]
            except Exception as e:
                print(f"Error loading view '{view_name}' from database: {e}")
                pass  # View may not exist in DB yet
        return None
