"""DuckDB storage and page construction for scoped sibling blocks.

DuckDB sources use native INSERT SELECT. Oracle sources supply Arrow batches.
Bound parent lists restrict visible reads in both cases.
Explicit physical strategies continue to execute the reference paths.
"""

from __future__ import annotations

import hashlib
import threading
import uuid
from collections import OrderedDict
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Dict, FrozenSet, Iterator, List, Optional, Sequence, Set, Tuple

from ..authority.level_binding import SCHEMA_PREFIX, register, unregister
from ..authority.verifier import PlanVerificationError, verify_scoped
from ..cache import CacheKey, CacheManager, key_for
from ..frame import DEPTH
from ..ir import ColumnOrder, PivotQuery, PredicateGroup, Window
from ..logical import plan as logical_plan
from . import long_form as lf
from .parameters import BoundStatement, ParentPaths, parent_bindings, used_parameters


def _type_family(dtype: Any) -> str:
    from ..registry import type_family

    return type_family(dtype)

__all__ = ["BoundStatement", "LevelTableStore", "store_for"]

_ADDITIVE_AGGS = frozenset({"sum", "min", "max", "count"})


@dataclass
class Block:
    key: CacheKey
    name: str
    relation: Any
    insert: Optional[BoundStatement]
    source: Any
    meaning_query: PivotQuery
    depth: int
    include_total: bool
    insert_excluding: Optional[BoundStatement] = None
    insert_single: Optional[BoundStatement] = None
    parents: Set[Tuple[Any, ...]] = field(default_factory=set)
    complete: bool = False
    nbytes: int = 4096
    tried_unfiltered: bool = False
    rows_loaded: int = 0

    def account_rows(self, inserted: int) -> None:
        """Estimate resident DuckDB column storage across incremental inserts."""
        import duckdb

        self.rows_loaded += inserted
        if not self.rows_loaded:
            return
        columns = len(self.relation.columns)
        # DuckDB 1.5 in-memory levels have a small initial vector, then
        # allocate a 256 KiB segment per column above one vector and a
        # second above eight vectors. Keep the row estimate for large levels.
        vector = duckdb.__standard_vector_size__
        per_column = 12 * 1024
        if self.rows_loaded > vector:
            per_column += 256 * 1024
        if self.rows_loaded > 8 * vector:
            per_column += 256 * 1024
        payload = self.rows_loaded * max(64, columns * 16)
        self.nbytes = max(self.nbytes, columns * per_column, payload)


@dataclass
class SiblingTable:
    key: CacheKey
    name: str
    relation: Any
    source: Any
    depth: int
    parents: Set[Tuple[Any, ...]] = field(default_factory=set)
    complete: bool = False
    nbytes: int = 4096


@dataclass
class MemberKeyTable:
    key: CacheKey
    name: str
    relation: Any
    nbytes: int = 4096


_store_lock = threading.Lock()
_controller_lock: ContextVar[Any] = ContextVar("level_controller_lock", default=None)


@contextmanager
def controller_read(backend: Any, table: str, lock: Any) -> Iterator[None]:
    """Identify the table lock owned by this worker for a local level read."""
    token = _controller_lock.set((backend, table, lock))
    try:
        yield
    finally:
        _controller_lock.reset(token)


def store_for(backend: Any) -> LevelTableStore:
    store = getattr(backend, "_pivot_level_store", None)
    if store is None:
        with _store_lock:
            store = getattr(backend, "_pivot_level_store", None)
            if store is None:
                store = LevelTableStore(backend)
                object.__setattr__(backend, "_pivot_level_store", store)
    return store


def _filter_fields(pred: Any) -> Set[str]:
    if isinstance(pred, PredicateGroup):
        out: Set[str] = set()
        for item in pred.items:
            out |= _filter_fields(item)
        return out
    return {str(pred.field)}


def _proof_expr(tables: Dict[int, Any], mk_relations: Sequence[Any] = ()) -> Any:
    """Tiny Ibis expression referencing every level/member-key table so verify_scoped checks all bindings."""
    unique: List[Any] = []
    seen = set()
    for t in (*tables.values(), *mk_relations):
        if t.op() not in seen:
            seen.add(t.op())
            unique.append(t)
    if len(unique) == 1:
        return unique[0]
    if not mk_relations:
        # Level blocks for the same query share an identical schema; union directly without select/cast overhead.
        out = unique[0]
        for t in unique[1:]:
            out = out.union(t, distinct=False)
        return out
    first_col = unique[0].columns[0]
    out = unique[0].select(**{"__p": unique[0][first_col].cast("string")})
    for t in unique[1:]:
        col = t.columns[0]
        out = out.union(t.select(**{"__p": t[col].cast("string")}), distinct=False)
    return out


class LevelTableStore:
    def __init__(self, backend: Any, budget: int = 256 * 1024 * 1024) -> None:
        from .capabilities import level_tables

        if not level_tables(backend):
            raise ValueError("native level tables require a writable, local DuckDB connection")
        self.backend = backend
        options = getattr(backend, "_con_kwargs", {})
        args = getattr(backend, "_con_args", ())
        database = str(options.get("database", args[0] if args else ":memory:"))
        self.catalog = "memory" if database.startswith(":memory:") or database == ":default:" else Path(database).stem
        self.schema = SCHEMA_PREFIX + uuid.uuid4().hex
        self.lock = threading.RLock()
        self._readers: Dict[str, Set[threading.Event]] = {}
        self._building: Dict[CacheKey, threading.Event] = {}
        self._budget = budget
        self.blocks: Dict[CacheKey, Block] = {}
        self.mk_tables: Dict[CacheKey, MemberKeyTable] = {}
        self.siblings: Dict[CacheKey, SiblingTable] = {}
        self.revisions: Dict[str, int] = {}
        self.views: OrderedDict[Any, Tuple[Any, str, Any]] = OrderedDict()
        self._orphan_tables: List[Tuple[str, Any]] = []
        self.cache = CacheManager(budgets={"level": budget}, on_evict=self._drop)
        self._created = False

    def _wait_for_readers(self, name: str) -> None:
        """Called under the store lock, before modifying or dropping a table."""
        for done in self._readers.get(name, ()):
            done.wait()

    def _table_lock(self, dataset: str) -> Any:
        owner = _controller_lock.get()
        if owner is not None and owner[0] is self.backend and owner[1] == dataset:
            return owner[2]
        return None

    @contextmanager
    def _independent_read(self, dataset: str, items: Sequence[Block | SiblingTable],
                          member_keys: Sequence[Any] = ()) -> Iterator[None]:
        """Run a page or private aggregate on its own cursor with pinned inputs.

        Only published tables may be shared. A writer holds the store lock while
        waiting, so a reader must signal completion *before* retaking locks.
        """
        lock = self._table_lock(dataset)
        if lock is None or any(self.cache.peek(item.key) is not item for item in items):
            yield
            return
        done = threading.Event()
        names = {item.name for item in items}
        # Member-key tables are published by _member_key_tables itself.
        names.update(relation.op().name for relation in member_keys)
        for name in names:
            self._readers.setdefault(name, set()).add(done)
        self.lock.release()
        lock.release()
        try:
            yield
        finally:
            done.set()
            lock.acquire()
            self.lock.acquire()
            for name in names:
                pending = self._readers[name]
                pending.remove(done)
                if not pending:
                    del self._readers[name]

    def _drain_orphans(self) -> None:
        from ..exec import materialize

        while self._orphan_tables:
            name, relation = self._orphan_tables[0]
            target = self._table_ref(name)
            materialize(BoundStatement(relation, f'DROP TABLE IF EXISTS {target}',
                                       kind="drop", verified_capabilities=True, target=self.backend))
            self._orphan_tables.pop(0)

    def _drop(self, key: CacheKey, item: Any) -> None:
        from ..exec import materialize

        with self.lock:
            self._wait_for_readers(item.name)
            target = f'{lf.quote(self.catalog)}.{lf.quote(self.schema)}.{lf.quote(item.name)}'
            try:
                materialize(BoundStatement(item.relation, f'DROP TABLE IF EXISTS {target}',
                                           kind="drop", verified_capabilities=True, target=self.backend))
            except BaseException:
                self._orphan_tables.append((item.name, item.relation))
                raise
            finally:
                unregister(item.relation)
                if self.blocks.get(key) is item:
                    self.blocks.pop(key, None)
                if self.mk_tables.get(key) is item:
                    self.mk_tables.pop(key, None)
                if self.siblings.get(key) is item:
                    self.siblings.pop(key, None)
                self.views.clear()

    def invalidate(self, dataset: Optional[str] = None) -> None:
        with self.lock:
            for name in ([dataset] if dataset is not None
                         else {k.dataset for k in (*self.blocks, *self.mk_tables, *self.siblings, *self._building)}):
                self.revisions[name] = self.revisions.get(name, 0) + 1
            self.cache.invalidate(dataset=dataset, tiers=("level",))
            if self._created:
                self._drain_orphans()

    def _meaning(self, query: PivotQuery) -> PivotQuery:
        return lf.meaning(query)

    def _table_ref(self, name: str) -> str:
        return f'{lf.quote(self.catalog)}.{lf.quote(self.schema)}.{lf.quote(name)}'

    def _ensure_schema(self, expr: Any) -> None:
        from ..exec import materialize

        if not self._created:
            schema_ref = f'{lf.quote(self.catalog)}.{lf.quote(self.schema)}'
            materialize(BoundStatement(expr, f'CREATE SCHEMA IF NOT EXISTS {schema_ref}',
                                       kind="create", verified_capabilities=True, target=self.backend))
            self._created = True

    def distinct_values_for_field(self, dataset: str, source_op: Any, field: str) -> Optional[List[Dict[str, Any]]]:
        """Fast distinct `(field, LOWER(field))` from an already-complete unfiltered depth-1 block."""
        from ..exec import materialize

        with self.lock:
            rev = str(self.revisions.get(dataset, 0))
            for block in self.blocks.values():
                if (block.depth == 1 and block.complete and block.key.dataset == dataset
                        and block.key.revision == rev and block.source == source_op
                        and block.meaning_query.rows and block.meaning_query.rows[0] == field
                        and not block.meaning_query.filters and not block.meaning_query.measure_filters
                        and not block.meaning_query.categories and block.meaning_query.unpivot is None
                        and block.meaning_query.ragged is None):
                    scoped = True
                    try:
                        verify_scoped(block.relation)
                    except PlanVerificationError:
                        scoped = False
                    if not scoped:
                        continue
                    qfield = lf.quote(field)
                    target = self._table_ref(block.name)
                    sql = (
                        f'SELECT DISTINCT {qfield}, LOWER({qfield}) AS "__fold" '  # noqa: S608  # nosec B608
                        f'FROM {target} WHERE {lf.quote(DEPTH)} = 1 AND NOT {lf.quote(lf.CELL)}'
                    )
                    res = materialize(BoundStatement(block.relation, sql, kind="meta", verified_capabilities=True))
                    return list(res.to_pylist())
        return None

    def _find_unfiltered_lv1(self, query: PivotQuery, source_op: Any) -> Optional[Block]:
        """Locate a complete unfiltered depth-1 block matching `query` except for `filters`."""
        if (not query.filters or not query.rows or query.measure_filters or query.ragged is not None
                or query.categories or query.unpivot is not None):
            return None
        row0 = query.rows[0]
        if any(_filter_fields(p) != {row0} for p in query.filters):
            return None
        from ..exec import canonical

        base_meaning = replace(self._meaning(query), filters=())
        rev = str(self.revisions.get(query.dataset, 0))
        for include_total in (True, False):
            identity = hashlib.sha256(
                f"{canonical(base_meaning)}|{hash(source_op)}|1|{include_total}".encode()).hexdigest()
            key = key_for("level", query.dataset, identity, rev)
            candidate = self.blocks.get(key)
            if candidate is not None and candidate.complete and candidate.source == source_op:
                try:
                    verify_scoped(candidate.relation)
                except PlanVerificationError:
                    candidate = None
                if candidate is not None:
                    return candidate
        return None

    def _try_fill_from_unfiltered_lv1(self, block: Block, query: PivotQuery, relation: Any,
                                      base: Optional[Block] = None) -> bool:
        """Populate a filtered depth-1 block directly from an in-memory unfiltered depth-1 block (0 fact scans)."""
        from ..exec import materialize
        from .parameters import filters as build_filters
        from .parameters import parameter_sql

        if base is None:
            base = self._find_unfiltered_lv1(query, relation.op())
        if base is None:
            return False
        q_filtered = self._meaning(query)
        params: Dict[str, Any] = {}
        where_sql = lf.direct_filter_sql(q_filtered.filters, base.relation.schema(), params)
        if where_sql is not None:
            base_ref = self._table_ref(base.name)
            extra_where = f' AND ({where_sql})' if where_sql else ''
            select_sql = f'SELECT * FROM {base_ref} WHERE {lf.quote(DEPTH)} = 1{extra_where}'  # noqa: S608  # nosec B608
        else:
            filtered_rel, params = build_filters(base.relation.filter(base.relation[DEPTH] == 1), q_filtered.filters)
            select_sql = parameter_sql(self.backend, filtered_rel)
        target = self._table_ref(block.name)
        proof = _proof_expr({1: base.relation, 2: block.relation})
        # Single-statement depth-1 filter + depth-0 rollup when all measures are strictly additive.
        if block.include_total and all(m.agg in _ADDITIVE_AGGS for m in q_filtered.measures):
            agg_map = {"sum": "SUM", "min": "MIN", "max": "MAX", "count": "SUM"}
            col_exprs = []
            for c in block.relation.columns:
                if c in q_filtered.rows:
                    col_exprs.append('NULL')
                elif c in q_filtered.columns:
                    col_exprs.append(lf.quote(c))
                elif c == DEPTH:
                    col_exprs.append('0::SMALLINT')
                elif c == lf.CELL:
                    col_exprs.append(lf.quote(lf.CELL))
                else:
                    m = next(x for x in q_filtered.measures if x.alias == c)
                    col_exprs.append(f'{agg_map[m.agg]}({lf.quote(c)})')
            gb = ', '.join([*(lf.quote(c) for c in q_filtered.columns), lf.quote(lf.CELL)])
            ins_sql = (
                f'INSERT INTO {target} WITH __m AS MATERIALIZED ({select_sql}) '  # noqa: S608  # nosec B608
                f'SELECT * FROM __m UNION ALL '
                f'SELECT {", ".join(col_exprs)} FROM __m GROUP BY {gb}'
            )
            ins_res = materialize(BoundStatement(
                proof, ins_sql, used_parameters(ins_sql, params), kind="insert", verified_capabilities=True,
            ))
            inserted = int(ins_res.column(0)[0].as_py()) if ins_res.num_rows else 0
            if inserted == 0:
                return False
            block.account_rows(inserted)
            block.complete = True
            return True

        ins_sql = f'INSERT INTO {target} {select_sql}'  # noqa: S608  # nosec B608
        ins_res = materialize(BoundStatement(
            proof,
            ins_sql,
            used_parameters(ins_sql, params),
            kind="insert",
            verified_capabilities=True,
        ))
        inserted = int(ins_res.column(0)[0].as_py()) if ins_res.num_rows else 0
        if block.include_total:
            if inserted == 0:
                matched_groups = 0
            elif not q_filtered.columns:
                matched_groups = inserted
            else:
                cnt_sql = f'SELECT COUNT(*) FROM {target} WHERE {lf.quote(DEPTH)} = 1 AND NOT {lf.quote(lf.CELL)}'  # noqa: S608  # nosec B608
                cnt_res = materialize(BoundStatement(
                    block.relation,
                    cnt_sql,
                    kind="meta",
                    verified_capabilities=True,
                ))
                matched_groups = int(cnt_res.column(0)[0].as_py()) if cnt_res.num_rows else 0
            del_sql = f'DELETE FROM {target}'  # noqa: S608  # nosec B608
            if matched_groups == 0:
                # Empty filtered result: fall back to facts so empty-group defaults match exactly.
                materialize(BoundStatement(block.relation, del_sql, kind="meta", verified_capabilities=True))
                return False
            if matched_groups == 1:
                # Single matching group: depth-0 matches depth-1 even for holistic measures.
                cols = [
                    'NULL' if c == q_filtered.rows[0] else (
                        '0::SMALLINT' if c == DEPTH else lf.quote(c)
                    )
                    for c in block.relation.columns
                ]
                gt_sql = (
                    f'INSERT INTO {target} SELECT {", ".join(cols)} FROM {target} '  # noqa: S608  # nosec B608
                    f'WHERE {lf.quote(DEPTH)} = 1'
                )
                gt_res = materialize(BoundStatement(block.relation, gt_sql, kind="insert", verified_capabilities=True))
                inserted += int(gt_res.column(0)[0].as_py()) if gt_res.num_rows else 0
            else:
                materialize(BoundStatement(block.relation, del_sql, kind="meta", verified_capabilities=True))
                return False
        block.account_rows(inserted)
        block.complete = True
        return True

    def _block(self, query: PivotQuery, relation: Any, depth: int, include_total: bool = True) -> Block:
        from ..exec import canonical

        meaning = self._meaning(query)
        canon_meaning = canonical(meaning)
        rel_hash = hash(relation.op())
        identity = hashlib.sha256(
            f"{canon_meaning}|{rel_hash}|{depth}|{include_total}".encode()).hexdigest()
        # Level one is requested first, before this request holds any other
        # blocks. Its new table stays private until the fact scan completes.
        parallel = depth == 1 and bool(query.filters) and self._table_lock(query.dataset) is not None
        while True:
            key = key_for("level", query.dataset, identity, str(self.revisions.get(query.dataset, 0)))
            block = self.blocks.get(key)
            if block is not None and block.source == relation.op():
                self.cache.get(key)
                return block
            if not parallel or block is not None:
                # A hash collision with a different source needs the normal
                # serialized replacement path, not repeated speculative builds.
                block = self._create_block(query, relation, depth, include_total, key, meaning, False)
                self.blocks[key] = block
                return block
            pending = self._building.get(key)
            if pending is not None:
                # Never wait for a builder while holding locks it needs to publish.
                with self._independent_read(query.dataset, ()):
                    pending.wait()
                continue
            self._building[key] = ready = threading.Event()
            try:
                block = self._create_block(query, relation, depth, include_total, key, meaning, True)
                # An edit, load or direct core read may have won the race.
                if key.revision != str(self.revisions.get(query.dataset, 0)) or key in self.blocks:
                    self._drop(key, block)
                    # Bound retries even on a dataset with continuous writes.
                    parallel = False
                    continue
                self.blocks[key] = block
                if block.complete and block.nbytes <= self._budget:
                    self.cache.put(key, block)
                return block
            finally:
                del self._building[key]
                ready.set()

    def _create_block(self, query: PivotQuery, relation: Any, depth: int, include_total: bool,
                      key: CacheKey, meaning: PivotQuery, parallel: bool) -> Block:
        from ibis.expr.operations import DatabaseTable, Namespace

        from ..exec import canonical, materialize

        base_identity = hashlib.sha256(
            f"{canonical(meaning)}|{hash(relation.op())}|1|{include_total}".encode()).hexdigest()
        base = self.blocks.get(key_for("level", query.dataset, base_identity, key.revision)) if depth > 1 else None
        lowered = None
        unfiltered_base = None
        if depth > 1 and base is not None:
            block_schema = base.relation.schema()
            proof = base.relation
        else:
            # Check if depth-1 filtered block can reuse an existing unfiltered lv1 schema without compiling!
            unfiltered_base = self._find_unfiltered_lv1(query, relation.op()) if depth == 1 else None
            if unfiltered_base is not None:
                block_schema = unfiltered_base.relation.schema()
                proof = relation
            else:
                lowered = self._lower(query, relation, depth, include_total)
                block_schema = lowered.schema
                proof = lowered.expr
        self._ensure_schema(proof)
        name = "l_" + uuid.uuid4().hex
        target = self._table_ref(name)

        # Single-statement CTAS fast path when populating a filtered additive depth-1 block
        # from an already-complete unfiltered depth-1 block (saves separate CREATE TABLE + INSERT).
        ctas_complete = False
        ctas_tried = False
        ctas_rows = 0
        try:
            if (depth == 1 and unfiltered_base is not None
                    and (not include_total or all(m.agg in _ADDITIVE_AGGS for m in meaning.measures))):
                params: Dict[str, Any] = {}
                where_sql = lf.direct_filter_sql(meaning.filters, unfiltered_base.relation.schema(), params)
                if where_sql is not None:
                    ctas_tried = True
                    base_ref = self._table_ref(unfiltered_base.name)
                    extra_where = f' AND ({where_sql})' if where_sql else ''
                    select_sql = f'SELECT * FROM {base_ref} WHERE {lf.quote(DEPTH)} = 1{extra_where}'  # noqa: S608  # nosec B608
                    if not include_total:
                        ctas_sql = f'CREATE TABLE {target} AS {select_sql}'  # noqa: S608
                    else:
                        agg_map = {"sum": "SUM", "min": "MIN", "max": "MAX", "count": "SUM"}
                        col_exprs = []
                        for c in unfiltered_base.relation.columns:
                            if c in meaning.rows:
                                col_exprs.append(f'CAST(NULL AS {lf.duck_type(block_schema[c])})')
                            elif c in meaning.columns:
                                col_exprs.append(lf.quote(c))
                            elif c == DEPTH:
                                col_exprs.append('0::SMALLINT')
                            elif c == lf.CELL:
                                col_exprs.append(lf.quote(lf.CELL))
                            else:
                                m = next(x for x in meaning.measures if x.alias == c)
                                cast_type = lf.storage_type(meaning, c, block_schema[c])
                                col_exprs.append(f'CAST({agg_map[m.agg]}({lf.quote(c)}) AS {cast_type})')
                        gb = ', '.join([*(lf.quote(c) for c in meaning.columns), lf.quote(lf.CELL)])
                        ctas_sql = (
                            f'CREATE TABLE {target} AS WITH __m AS MATERIALIZED ({select_sql}) '  # noqa: S608  # nosec B608
                            f'SELECT * FROM __m UNION ALL '
                            f'SELECT {", ".join(col_exprs)} FROM __m GROUP BY {gb}'
                        )
                    with self._independent_read(query.dataset, [unfiltered_base]):
                        ctas_res = materialize(BoundStatement(
                            unfiltered_base.relation, ctas_sql, used_parameters(ctas_sql, params),
                            kind="insert", verified_capabilities=True,
                        ))
                    inserted = int(ctas_res.column(0)[0].as_py()) if ctas_res.num_rows else 0
                    if inserted > 0 or not include_total:
                        ctas_complete = True
                        ctas_rows = inserted
                else:
                    columns = ", ".join(f'{lf.quote(k)} {lf.storage_type(meaning, k, t)}'
                                        for k, t in block_schema.items())
                    materialize(BoundStatement(proof, f'CREATE TABLE {target} ({columns})', kind="create",
                                               target=self.backend, verified_capabilities=True))
            else:
                columns = ", ".join(f'{lf.quote(k)} {lf.storage_type(meaning, k, t)}'
                                    for k, t in block_schema.items())
                materialize(BoundStatement(proof, f'CREATE TABLE {target} ({columns})', kind="create",
                                           target=self.backend, verified_capabilities=True))
        except BaseException:
            self._orphan_tables.append((name, proof))
            raise

        table = DatabaseTable(name, block_schema, self.backend,
                              Namespace(catalog=self.catalog, database=self.schema)).to_expr()
        register(table, query.dataset)
        block = Block(key, name, table, None, relation.op(), meaning, depth, include_total,
                      complete=ctas_complete, tried_unfiltered=ctas_tried)
        if ctas_rows:
            block.account_rows(ctas_rows)
        try:
            if parallel and unfiltered_base is not None and not block.tried_unfiltered:
                # A single matching group can supply even a non-additive total.
                with self._independent_read(query.dataset, [unfiltered_base]):
                    self._try_fill_from_unfiltered_lv1(block, query, relation, unfiltered_base)
                block.tried_unfiltered = True
            if parallel and not block.complete and lowered is None:
                lowered = self._lower(query, relation, depth, include_total)
            if lowered is not None and lowered.sql:
                block.insert = self._insert(block, lowered)
            if parallel and not block.complete:
                with self._independent_read(query.dataset, ()):
                    self._load(block, None, depth, query, relation)
                block.complete = True
            return block
        except BaseException:
            unregister(table)
            self._orphan_tables.append((name, proof))
            raise

    def _lower(self, query: PivotQuery, relation: Any, depth: int, include_total: bool) -> lf.LongBlock:
        return lf.block(query, relation, depth, native=True, include_total=include_total)

    def _insert(self, block: Block, lowered: lf.LongBlock) -> BoundStatement:
        target = self._table_ref(block.name)
        sql = f'INSERT INTO {target} BY NAME {lowered.sql}'  # noqa: S608
        return BoundStatement(lowered.expr, sql, lowered.params, kind="insert", verified_capabilities=True)

    def _fill(self, block: Block, parents: Optional[FrozenSet[Tuple[Any, ...]]], depth: int,
              query: PivotQuery, relation: Any) -> None:
        if block.complete:
            return
        missing = None if parents is None else parents - block.parents
        if missing == frozenset():
            return
        self._wait_for_readers(block.name)
        try:
            if (depth == 1 and missing is None and not block.tried_unfiltered
                    and self._try_fill_from_unfiltered_lv1(block, query, relation)):
                return
            self._load(block, missing, depth, query, relation)
            if missing is None:
                block.complete = True
            else:
                block.parents.update(missing)
        except BaseException:
            # A cancelled or failed INSERT may still have committed before cancellation was
            # observed; retire the block and queue its table for deferred DROP on the next
            # healthy operation so no rows are duplicated and no orphan tables leak.
            if self.blocks.get(block.key) is block:
                self.blocks.pop(block.key, None)
            self._orphan_tables.append((block.name, block.relation))
            unregister(block.relation)
            self.views.clear()
            raise

    def _load(self, block: Block, missing: Optional[FrozenSet[Tuple[Any, ...]]], depth: int,
              query: PivotQuery, relation: Any) -> None:
        from ..exec import materialize

        need_exclude = depth > 1 and missing is None and bool(block.parents)
        use_single = depth == 2 and missing is not None and len(missing) == 1
        if need_exclude:
            if block.insert_excluding is None:
                lowered = lf.block(query, relation, depth, native=True, parents=ParentPaths(depth, exclude=True),
                                   include_total=block.include_total)
                block.insert_excluding = self._insert(block, lowered)
            stmt = block.insert_excluding
        elif use_single:
            if block.insert_single is None:
                lowered = lf.block(query, relation, depth, native=True, parents=ParentPaths(depth, exclude=False),
                                   include_total=block.include_total, single_parent=True)
                block.insert_single = self._insert(block, lowered)
            stmt = block.insert_single
        else:
            if block.insert is None:
                parent_spec = ParentPaths(depth, exclude=False) if depth > 1 else None
                lowered = lf.block(query, relation, depth, native=True, parents=parent_spec,
                                   include_total=block.include_total)
                block.insert = self._insert(block, lowered)
            stmt = block.insert
        raw_params: Dict[str, Any] = dict(stmt.params)
        if depth > 1:
            raw_params.update(parent_bindings("parents", depth, missing, depth - 1))
            if use_single and missing is not None:
                raw_params[f"parent_{depth}"] = next(iter(missing))[0]
            if need_exclude:
                raw_params.update(parent_bindings("exclude", depth, block.parents, depth - 1))
        params = used_parameters(stmt.sql, raw_params)
        result = materialize(replace(stmt, params=params))
        inserted = int(result.column(0)[0].as_py()) if result.num_rows else 0
        block.account_rows(inserted)

    def _member_key_tables(self, query: PivotQuery, relation: Any) -> Tuple[Dict[Tuple[int, str], str], List[Any]]:
        """Lazily build and cache small `(keys..., __mk)` tables ONLY when `SortKey.by` is requested."""
        needed = sorted({(query.rows.index(s.field) + 1, s.by)
                         for s in query.sort if s.by and s.field in query.rows})
        if not needed:
            return {}, []
        from ibis.expr.operations import DatabaseTable, Namespace

        from ..exec import canonical, materialize
        from . import union_all as ua
        from .parameters import filters as build_filters
        from .parameters import parameter_sql

        meaning = self._meaning(query)
        rev = str(self.revisions.get(query.dataset, 0))
        prepared = ua.prepared(relation, meaning)
        e0, fparams = build_filters(prepared, meaning.filters)
        plan = logical_plan(meaning)
        eligible = ua._eligible(e0, plan)
        source = eligible if plan.values_from == "E" else e0

        out_refs: Dict[Tuple[int, str], str] = {}
        out_rels: List[Any] = []
        for depth, by in needed:
            identity = hashlib.sha256(
                f"mk:{canonical(meaning)}|{hash(relation.op())}|{depth}|{by}".encode()).hexdigest()
            key = key_for("level", query.dataset, identity, rev)
            mk = self.mk_tables.get(key)
            if mk is not None:
                self.cache.get(key)
                out_refs[(depth, by)] = self._table_ref(mk.name)
                out_rels.append(mk.relation)
                continue
            keys = list(query.rows[:depth])
            agg = source.group_by(keys).aggregate(**{"__mk": source[by].min()})
            verify_scoped(agg)
            agg_sql = parameter_sql(self.backend, agg)
            mk_schema = agg.schema()
            self._ensure_schema(agg)
            name = "mk_" + uuid.uuid4().hex
            columns = ", ".join(f'{lf.quote(k)} {lf.duck_type(t)}'
                                for k, t in mk_schema.items())
            target = self._table_ref(name)
            try:
                materialize(BoundStatement(agg, f'CREATE TABLE {target} ({columns})', kind="create",
                                           target=self.backend, verified_capabilities=True))
                res = materialize(BoundStatement(
                    agg, f'INSERT INTO {target} {agg_sql}',  # noqa: S608
                    used_parameters(agg_sql, fparams), kind="insert", verified_capabilities=True,
                ))
            except BaseException:
                self._orphan_tables.append((name, agg))
                raise
            inserted = int(res.column(0)[0].as_py()) if res.num_rows else 0
            table = DatabaseTable(name, mk_schema, self.backend,
                                  Namespace(catalog=self.catalog, database=self.schema)).to_expr()
            register(table, query.dataset)
            mk = MemberKeyTable(key, name, table, max(64, inserted * 64))
            self.mk_tables[key] = mk
            self.cache.put(key, mk)
            out_refs[(depth, by)] = target
            out_rels.append(table)
        return out_refs, out_rels

    def column_members_from_levels(
        self,
        query: PivotQuery,
        relation: Any,
        order: Sequence[ColumnOrder] = (),
    ) -> Optional[Tuple[Tuple[Any, ...], ...]]:
        """Populate (or reuse) depth-1 level block once and read ordered column members directly from it."""
        if (not query.columns or not query.rows or query.measure_filters or query.ragged is not None
                or query.unpivot is not None or query.categories):
            return None
        measure_aliases = {m.alias for m in query.measures}
        by_field = {o.field: o for o in order if o.field in query.columns}
        for o in by_field.values():
            if o.by is not None:
                return None
            if o.total is not None and (len(query.columns) > 1 or o.total not in measure_aliases):
                return None
        from ..exec import materialize
        from . import native_view

        with self.lock:
            if self._created:
                self._drain_orphans()
            block = self._block(query, relation, 1, include_total=True)
            try:
                self._fill(block, None, 1, query, relation)
                schema = block.relation.schema()
                quote = lf.quote
                target = self._table_ref(block.name)
                col_list = ', '.join(quote(c) for c in query.columns)
                order_terms: List[str] = []
                for c in query.columns:
                    col_order: Optional[ColumnOrder] = by_field.get(c)
                    if col_order is None:
                        order_terms.append(f'{quote(c)} ASC NULLS LAST')
                        continue
                    if col_order.total is not None:
                        val = quote(col_order.total)
                        if col_order.absolute:
                            val = native_view.magnitude_sql(val, schema[col_order.total])
                        direction = 'DESC' if col_order.desc else 'ASC'
                        nulls = 'NULLS FIRST' if col_order.nulls_first else 'NULLS LAST'
                        order_terms.append(f'{val} {direction} {nulls}')
                        order_terms.append(f'{quote(c)} ASC NULLS LAST')
                    elif col_order.semantic == 'tenor':
                        t_expr = native_view.tenor(c).replace('n.', '')
                        direction = 'DESC' if col_order.desc else 'ASC'
                        nulls = 'NULLS FIRST' if col_order.nulls_first else 'NULLS LAST'
                        order_terms.append(f'{t_expr} {direction} {nulls}')
                        order_terms.append(f'{quote(c)} ASC NULLS LAST')
                    else:
                        val = quote(c)
                        if col_order.absolute:
                            val = native_view.magnitude_sql(val, schema[c])
                        direction = 'DESC' if col_order.desc else 'ASC'
                        nulls = 'NULLS FIRST' if col_order.nulls_first else 'NULLS LAST'
                        order_terms.append(f'{val} {direction} {nulls}')
                        if col_order.absolute:  # -v and v tie on magnitude (REQ-SORT-002)
                            order_terms.append(f'{quote(c)} ASC NULLS LAST')
                sql = (
                    f'SELECT {col_list} FROM {target} '  # noqa: S608  # nosec B608
                    f'WHERE {quote(DEPTH)} = 0 AND {quote(lf.CELL)} '
                    f'ORDER BY {", ".join(order_terms)}'
                )
                res = materialize(BoundStatement(block.relation, sql, kind="meta", verified_capabilities=True))
                col_lists = [res.column(i).to_pylist() for i in range(len(query.columns))]
                return tuple(zip(*col_lists, strict=True)) if col_lists and col_lists[0] is not None else ()
            finally:
                if self.blocks.get(block.key) is block:
                    self.cache.put(block.key, block)

    def _sibling_blocks(self, query: PivotQuery, relation: Any, depth: int,
                        parents: Optional[FrozenSet[Tuple[Any, ...]]]) -> Dict[int, Block]:
        """The blocks a sibling table of ``depth`` reads, filled for ``parents`` and their ancestors."""
        from . import sibling_index as si

        if not query.rows:
            block = self._block(query, relation, 0, include_total=True)
            self._fill(block, None, 0, query, relation)
            return {1: block}
        flat = si.is_flat(query, depth)
        blocks: Dict[int, Block] = {}
        for d in range(1, max(depth, 1) + 1):
            block = blocks[d] = self._block(query, relation, d, include_total=True)
            need = None if parents is None or flat or d == 1 else frozenset(p[:d - 1] for p in parents)
            self._fill(block, need, d, query, relation)
        return blocks

    def _sibling_table(self, query: PivotQuery, relation: Any, depth: int,
                       parents: Optional[FrozenSet[Tuple[Any, ...]]], blocks: Dict[int, Block]) -> SiblingTable:
        """The sibling table of ``depth`` holding at least ``parents``' children (``None``: every node)."""
        from ibis.expr.operations import DatabaseTable, Namespace

        from ..exec import canonical, materialize
        from . import sibling_index as si

        if depth <= 1 or si.is_flat(query, depth):
            parents = None
        identity = hashlib.sha256(
            f"sib:{canonical(si.identity_query(query, depth))}|{hash(relation.op())}|{depth}".encode()).hexdigest()
        key = key_for("level", query.dataset, identity, str(self.revisions.get(query.dataset, 0)))
        table = self.siblings.get(key)
        block_schema = blocks[max(depth, 1)].relation.schema()
        if table is None or table.source != relation.op():
            self._ensure_schema(blocks[max(depth, 1)].relation)
            name = "s_" + uuid.uuid4().hex
            out_schema = si.schema(query, block_schema)
            columns = ", ".join(f'{lf.quote(k)} {lf.storage_type(query, k, t)}' for k, t in out_schema.items())
            proof = blocks[max(depth, 1)].relation
            try:
                materialize(BoundStatement(proof, f'CREATE TABLE {self._table_ref(name)} ({columns})',
                                           kind="create", target=self.backend, verified_capabilities=True))
            except BaseException:
                self._orphan_tables.append((name, proof))
                raise
            relation_expr = DatabaseTable(name, out_schema, self.backend,
                                          Namespace(catalog=self.catalog, database=self.schema)).to_expr()
            register(relation_expr, query.dataset)
            table = SiblingTable(key, name, relation_expr, relation.op(), depth)
            self.siblings[key] = table
        if table.complete:
            return table
        missing = None if parents is None else frozenset(parents) - table.parents
        if missing == frozenset():
            return table
        self._wait_for_readers(table.name)
        mk_refs, mk_rels = self._member_key_tables(query, relation)
        refs = {d: self._table_ref(b.name) for d, b in blocks.items()}
        source_schema = None
        if mk_refs:
            from .union_all import prepared

            source_schema = prepared(relation, query).schema()
        select = si.sql(query, depth, refs, block_schema, defaults=lf.empty_cells(query, relation),
                        member_key_tables=mk_refs, restricted=missing is not None, source_schema=source_schema)
        target = self._table_ref(table.name)
        proof = _proof_expr({d: b.relation for d, b in blocks.items()}, mk_rels)
        try:
            if missing is None and table.parents:
                materialize(BoundStatement(table.relation, f'DELETE FROM {target}', kind="meta",  # noqa: S608  # nosec B608
                                           verified_capabilities=True))
            statement = f'INSERT INTO {target} BY NAME {select}'  # noqa: S608  # nosec B608
            result = materialize(BoundStatement(
                proof, statement, used_parameters(statement, si.bind(query, depth, missing)),
                kind="insert", verified_capabilities=True))
        except BaseException:
            if self.siblings.get(key) is table:
                self.siblings.pop(key, None)
            self._orphan_tables.append((table.name, table.relation))
            unregister(table.relation)
            raise
        inserted = int(result.column(0)[0].as_py()) if result.num_rows else 0
        table.nbytes += max(64, inserted * max(64, len(table.relation.columns) * 16))
        if missing is None:
            table.complete = True
        else:
            table.parents.update(missing)
        return table

    def sibling_rows(self, query: PivotQuery, relation: Any, depth: int,
                     parents: Optional[FrozenSet[Tuple[Any, ...]]] = None) -> Any:
        """Every row of the sibling table of ``depth`` (``parents``: at least their children), as Arrow."""
        from ..exec import materialize

        with self.lock:
            if self._created:
                self._drain_orphans()
            query.validate({name: _type_family(dtype) for name, dtype in relation.schema().items()})
            blocks: Dict[int, Block] = {}
            table: Optional[SiblingTable] = None
            try:
                blocks = self._sibling_blocks(query, relation, depth, parents)
                table = self._sibling_table(query, relation, depth, parents, blocks)
                sql = f'SELECT * FROM {self._table_ref(table.name)}'  # noqa: S608  # nosec B608
                return materialize(BoundStatement(table.relation, sql, kind="meta", verified_capabilities=True))
            finally:
                for block in blocks.values():
                    if self.blocks.get(block.key) is block:
                        self.cache.put(block.key, block)
                if table is not None and self.siblings.get(table.key) is table:
                    self.cache.put(table.key, table)

    def children(self, query: PivotQuery, relation: Any, grand_total: bool, *, build_table: bool = True) -> Any:
        """REQ-PAGE-006: a window of ``query.window.parent``'s children from the sibling index, with their
        count (``TOTAL``) and, asked, the grand total (``ORD`` -1, so it is never a window row)."""
        from ..exec import materialize
        from ..frame import ORD, TOTAL, pivot_long_with_data
        from . import native_view
        from . import sibling_index as si

        parent = tuple(query.window.parent or ())
        depth = len(parent) + 1
        flat = query.subtotals == "none" and bool(query.rows)
        if flat:
            depth = len(query.rows)
        none = depth > len(query.rows) or (flat and parent != ())
        parents = frozenset({parent}) if depth > 1 and not flat and not none else None
        quote = lf.quote
        with self.lock:
            if self._created:
                self._drain_orphans()
            blocks: Dict[int, Block] = {}
            tables: List[SiblingTable] = []
            try:
                blocks = self._sibling_blocks(query, relation, 0 if none else depth, parents)
                child = None if none else self._sibling_table(query, relation, depth, parents, blocks)
                grand = self._sibling_table(query, relation, 0, None, blocks) if grand_total or child is None else None
                tables = [t for t in (child, grand) if t is not None]
                block_schema = blocks[1].relation.schema()
                fields = [*query.rows, *(m.alias for m in query.measures), *(d.alias for d in query.derived), DEPTH]
                cols = ", ".join(f"x.{quote(f)}" for f in fields)
                params: Dict[str, Any] = {"offset": query.window.offset, "limit": query.window.limit}
                if child is None:
                    count = "SELECT 0::BIGINT AS n"
                    page = ""
                else:
                    keys = [] if flat else list(query.rows[:len(parent)])
                    match = " AND ".join(
                        f"s.{quote(k)} IS NOT DISTINCT FROM CAST($cp_{i} AS {lf.duck_type(block_schema[k])})"
                        for i, k in enumerate(keys)) or "TRUE"
                    params.update({f"cp_{i}": parent[i] for i in range(len(keys))})
                    source = f"(SELECT * FROM {self._table_ref(child.name)} s WHERE {match})"  # noqa: S608  # nosec B608
                    count = f"SELECT count(*)::BIGINT AS n FROM {source} c"  # noqa: S608  # nosec B608
                    page = (f"SELECT {cols}, x.{quote(si.SIB)} AS {quote(ORD)}, t.n AS {quote(TOTAL)} "  # noqa: S608  # nosec B608
                            f"FROM {source} x, t WHERE x.{quote(si.SIB)} = 0 OR (x.{quote(si.SIB)} >= $offset "
                            f"AND ($limit IS NULL OR x.{quote(si.SIB)} < $offset + $limit))")
                parts = [page] if page else []
                if grand is not None and (grand_total or not parts):
                    parts.append(f"SELECT {cols}, -1::BIGINT AS {quote(ORD)}, t.n AS {quote(TOTAL)} "  # noqa: S608  # nosec B608
                                 f"FROM {self._table_ref(grand.name)} x, t")
                body = f"WITH t AS ({count}), p AS ({' UNION ALL '.join(parts)}) "
                out = ", ".join(f"p.{quote(f)}" for f in (*fields, ORD, TOTAL))
                if query.columns:
                    window = native_view._column_window_sql(query.columns, "b", block_schema)
                    sources = {blocks[1].name} | ({blocks[depth].name} if child is not None else set())
                    cells = " UNION ALL ".join(f"SELECT * FROM {self._table_ref(name)} b "  # noqa: S608  # nosec B608
                                               f"WHERE b.{quote(lf.CELL)} AND {window}" for name in sorted(sources))
                    match = " AND ".join([f"p.{quote(DEPTH)} = c.{quote(DEPTH)}",
                                          *(f"p.{quote(k)} IS NOT DISTINCT FROM c.{quote(k)}" for k in query.rows)])
                    out += ", " + ", ".join([f"c.{quote(lf.CELL)}", *(f"c.{quote(k)}" for k in query.columns),
                                             *(f"c.{quote(m.alias)} AS {quote('__value_' + m.alias)}"
                                               for m in query.measures)])
                    sql = body + f"SELECT {out} FROM p LEFT JOIN ({cells}) c ON {match} ORDER BY p.{quote(ORD)}"  # noqa: S608  # nosec B608
                    params.update(parent_bindings("parents", 0, frozenset(query.column_members), len(query.columns)))
                else:
                    sql = body + f"SELECT {out} FROM p ORDER BY p.{quote(ORD)}"  # noqa: S608  # nosec B608
                out_schema = native_view.output_schema(query, block_schema)
                proof = _proof_expr({d: b.relation for d, b in blocks.items()}, [t.relation for t in tables])
                verify_scoped(proof)
                statement = BoundStatement(proof, sql, used_parameters(sql, params), kind="read",
                                           schema=out_schema, verified_capabilities=True)
                defaults = lf.empty_cells(query, relation)
                with self._independent_read(query.dataset, [*blocks.values(), *tables]):
                    result = materialize(statement)
                    return pivot_long_with_data(result, query, defaults, build_table=build_table)
            finally:
                for block in blocks.values():
                    if self.blocks.get(block.key) is block:
                        self.cache.put(block.key, block)
                for table in tables:
                    if self.siblings.get(table.key) is table:
                        self.cache.put(table.key, table)

    def read(self, query: PivotQuery, relation: Any, grand_total: bool, *,
             prune_total: bool = False, build_table: bool = True) -> Any:
        from ..exec import canonical, materialize
        from ..frame import pivot_long_with_data
        from . import native_view

        with self.lock:
            if self._created:
                self._drain_orphans()
            prune_total = prune_total and bool(query.rows) and not any(
                d.func in {"percent_of_total", "percent_of_parent"} for d in query.derived)
            full = logical_plan(replace(query, expanded=None, window=Window()))
            depths = [level.depth for level in full.levels if level.depth != 0 or
                      not (prune_total or any(x.depth == 1 for x in full.levels))]
            visible = {level.depth: level.visible_parents for level in logical_plan(query).levels}
            blocks: Dict[int, Block] = {}
            try:
                for d in depths:
                    block = blocks[d] = self._block(query, relation, d, include_total=not prune_total)
                    if d in visible:
                        self._fill(block, visible[d], d, query, relation)
                mk_refs, mk_rels = self._member_key_tables(query, relation)
                view_query = replace(query, expanded=None, collapsed=frozenset(), window=Window(),
                                     column_members=(), sort=())
                sort_sig = native_view.sort_signature(query)
                view_key = (
                    canonical(view_query),
                    tuple(sorted(query.collapsed_by_depth())),
                    sort_sig,
                    tuple(b.name for b in blocks.values()),
                    tuple(sorted(mk_refs.items())),
                )
                cached = self.views.get(view_key)
                defaults = lf.empty_cells(query, relation)
                if cached is None:
                    tables = {d: b.relation for d, b in blocks.items()}
                    if 1 in tables:
                        tables[0] = tables[1]
                    if 0 not in tables:
                        tables[0] = next(iter(tables.values()))
                    proof = _proof_expr(tables, mk_rels)
                    verify_scoped(proof)
                    source_schema = None
                    if mk_refs:
                        from .union_all import prepared

                        source_schema = prepared(relation, query).schema()
                    table_schema = next(iter(tables.values())).schema()
                    sql = native_view.sql(
                        query,
                        tables,
                        synthetic_total=prune_total,
                        defaults=defaults,
                        member_key_tables=mk_refs,
                        source_schema=source_schema,
                    )
                    out_schema = native_view.output_schema(query, table_schema)
                    cached = (proof, sql, out_schema)
                    self.views[view_key] = cached
                    if len(self.views) > 256:
                        self.views.popitem(last=False)
                self.views.move_to_end(view_key)
                proof, sql, out_schema = cached
                raw_params = {
                    **lf.bindings(query, depths),
                    **native_view.sort_params(query),
                    **native_view.collapse_params(query),
                }
                params = used_parameters(sql, raw_params)
                statement = BoundStatement(
                    proof, sql, params, kind="read", schema=out_schema, verified_capabilities=True,
                )
                with self._independent_read(query.dataset, list(blocks.values()), mk_rels):
                    result = materialize(statement)
                    return pivot_long_with_data(result, query, defaults, build_table=build_table)
            finally:
                # Tables stay pinned through the whole read; eviction drops
                # complete tables only after the statement relinquishes them.
                for block in blocks.values():
                    if self.blocks.get(block.key) is block:
                        self.cache.put(block.key, block)
