"""Single execution boundary of the core.

resolve (Authority-scoped relation) → validate IR → logical plan → physical
strategy → verify scope on the final expression → execute → ResultFrame.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple, TypeVar

import ibis

from .authority.scope import current_scope, run_in_executor_scoped
from .authority.verifier import verify_scoped
from .cache import CacheKey, CacheManager, key_for
from .frame import ResultFrame, split_window_with_data
from .identity import CanonicalPathCodec, CanonicalScalarCodec
from .ir import ColumnOrder, DetailQuery, DistinctQuery, MeasureRef, PivotQuery, PredicateGroup, Window, expr_to_wire
from .logical import plan as logical_plan
from .physical import STRATEGIES, check_capabilities, choose
from .physical.capabilities import refusing_untranslatable
from .physical.oracle_parameters import bind_values, binding
from .registry import type_family
from .rejection import RequestRejected

__all__ = ["CatalogTooLarge", "canonical", "clear_compile_cache", "compile_query", "compiled_sql",
           "execute", "execute_async", "fingerprint", "locate_row", "materialize",
           "measure_expr", "record_predicate", "records", "scope_fingerprint", "source_relation", "statement_runner"]

Resolver = Callable[[str], Any]
StatementRunner = Callable[[Any], Any]

_RUNNER: ContextVar[Optional[StatementRunner]] = ContextVar("pivot_core_statement_runner", default=None)


def materialize(expr: Any) -> Any:
    """Run one verified core statement: the only place the core touches the database.

    A request binds a runner (``statement_runner``) that owns cancellation, the
    query deadline and the physical lease; without one the statement runs on
    the expression's own backend.  Returns what ``expr.to_pyarrow()`` returns
    (an Arrow table, or a scalar for a scalar expression).  A statement the
    backend cannot compile is a typed ``BackendCapabilityError`` before it runs.
    """
    from .physical.level_tables import BoundStatement

    if isinstance(expr, BoundStatement):
        if expr.kind != "drop":
            verify_scoped(expr.expr)
        if not expr.verified_capabilities and expr.kind not in {"create", "drop"}:
            check_capabilities(expr.expr)
        runner = _RUNNER.get()
        result = runner(expr) if runner is not None else expr.to_pyarrow()
        # A native cursor reports SQL literal widths (e.g. INTEGER depth),
        # whereas Ibis applies the expression's public Arrow schema.
        if expr.kind == "read":
            target_schema = expr.schema if expr.schema is not None else expr.expr.schema().to_pyarrow()
            if result.schema != target_schema:
                return result.cast(target_schema)
        return result
    check_capabilities(expr)
    runner = _RUNNER.get()
    from .literals import exact_decimals

    with refusing_untranslatable(expr), exact_decimals():
        if runner is not None:
            return runner(expr)
        from .physical.fetch import to_pyarrow
        return to_pyarrow(expr)


@contextmanager
def statement_runner(runner: Optional[StatementRunner]) -> Iterator[None]:
    """Bind the runner every ``materialize`` in this context uses."""
    token = _RUNNER.set(runner)
    try:
        yield
    finally:
        _RUNNER.reset(token)


def canonical(query: PivotQuery) -> str:
    """Deterministic encoding of a query's meaning (stable across processes)."""

    def scalar(value: Any) -> Any:
        if isinstance(value, (list, tuple, set, frozenset)):
            items = [CanonicalScalarCodec.encode(v) for v in value]
            return sorted(items) if isinstance(value, (set, frozenset)) else items
        return CanonicalScalarCodec.encode(value)

    body = {
        "dataset": query.dataset,
        "rows": list(query.rows),
        "measures": [[m.alias, m.agg, m.field, m.weight, m.q, *([m.order_by] if m.order_by is not None else []),
                      *([expr_to_wire(m.expr)] if m.expr is not None else [])]
                     for m in query.measures],
        "filters": [_canonical_filter(f, scalar) for f in query.filters],
        "measureFilters": [[f.level, f.measure, f.op, scalar(f.value), *([True] if f.cells else [])]
                           for f in query.measure_filters],
        "sort": [[k.field, k.desc, k.absolute, *([k.by] if k.by else []),
                  *([CanonicalPathCodec.encode(list(k.member))] if k.member is not None else []),
                  *([{"semantic": k.semantic}] if k.semantic else []),
                  *([{"nullsFirst": True}] if k.nulls_first else [])]
                 for k in query.sort],
        "totals": query.totals,
        "expanded": None if query.expanded is None
        else sorted(CanonicalPathCodec.encode(list(p)) for p in query.expanded),
        "window": [query.window.offset, query.window.limit,
                   *([] if query.window.parent is None else [CanonicalPathCodec.encode(list(query.window.parent))])],
        "columns": list(query.columns),
        "derived": [[d.alias, d.func, d.of, d.of2, d.desc, None if d.frame is None else list(d.frame), d.null_value]
                    for d in query.derived],
        "columnMembers": [CanonicalPathCodec.encode(list(m)) for m in query.column_members],
    }
    if query.subtotals != "before":  # default omitted: existing plan identities are unchanged
        body["subtotals"] = query.subtotals
    if query.collapsed:
        body["collapsed"] = sorted(CanonicalPathCodec.encode(path) for path in query.collapsed)
    if query.result_filters:
        body["resultFilters"] = [_canonical_filter(f, scalar) for f in query.result_filters]
    if query.categories:  # REQ-DIM-001: the rules are part of the query's meaning
        body["categories"] = [[c.name, [[_canonical_filter(r.when, scalar), CanonicalScalarCodec.encode(r.label)]
                                        for r in c.rules], CanonicalScalarCodec.encode(c.fallback)]
                              for c in query.categories]
    if query.ragged is not None:  # REQ-DIM-005
        body["ragged"] = [list(query.ragged.fields),
                          None if query.ragged.missing is None else [scalar(v) for v in query.ragged.missing]]
    if query.unpivot is not None:  # REQ-DIM-002
        u = query.unpivot
        body["unpivot"] = [u.label, u.value, u.key, u.drop_nulls,
                           [[m.label, m.field, m.order, *([m.agg, m.weight, m.q, m.order_by] if m.agg else []),
                             *([expr_to_wire(m.expr)] if m.expr is not None else [])]
                            for m in u.members]]
    return json.dumps(body, sort_keys=True, separators=(",", ":"))


def _canonical_filter(f: Any, scalar: Callable[[Any], Any]) -> Any:
    if isinstance(f, PredicateGroup):
        return [f.op, [_canonical_filter(item, scalar) for item in f.items]]
    return [f.field, f.op, scalar(f.value), f.case_sensitive]


def scope_fingerprint(dataset: str) -> str:
    grant = current_scope().grant_for(dataset)
    return str(getattr(grant, "scope_fingerprint", None) or "global")


def fingerprint(query: PivotQuery) -> str:
    """Plan identity: query meaning + the grant it runs under (REQ-SEC-004)."""
    return hashlib.sha256(f"{canonical(query)}|{scope_fingerprint(query.dataset)}".encode()).hexdigest()[:32]


# The plan tier of the core cache (REQ-SEC-004): the key holds the query's meaning, the scope
# fingerprint and the policy version of the active grant; the entry holds the operation it was built
# from (the resolved relation, or the final expression) and its backend, and a hit requires that
# operation to be structurally equal to the current one (same table, schema and scope filter) on the
# very same backend object: Ibis compares connections by their parameters, so two in-memory DuckDB
# connections holding different data compare equal.  The entry keeps its backend alive, so an
# identity match can never be a reused address.  Building the
# same input twice gives the same expression, so a hit is exact.  Counted in entries.
_COMPILED = CacheManager(budgets={"plan": 512}, sizeof=lambda _entry: 1)


def clear_compile_cache() -> None:
    _COMPILED.invalidate(tiers=("plan",))


def _backends(op: Any) -> Tuple[int, ...]:
    return tuple(sorted({id(t.source) for t in op.find(_database_table())}))


def _cached(key: CacheKey, source: Any) -> Any:
    entry = _COMPILED.get(key)
    if entry is None or entry[0] != source or entry[1] != _backends(source):
        return None
    return entry[3]


def _remember(key: CacheKey, source: Any, value: Any) -> None:
    sources = tuple({id(t.source): t.source for t in source.find(_database_table())}.values())
    _COMPILED.put(key, (source, _backends(source), sources, value))


def _database_table() -> Any:
    from ibis.expr.operations import DatabaseTable

    return DatabaseTable


def compiled_sql(backend: Any, expr: Any) -> str:
    """``backend.compile(expr)``, memoized on the expression's structure."""
    from ibis.expr.operations import InMemoryTable

    from .literals import exact_decimals

    op = expr.op()
    if op.find(InMemoryTable):
        # Request-owned Arrow buffers must never escape into the entry-counted compile tier.
        with exact_decimals():
            return str(backend.compile(expr))
    key = key_for("plan", "", f"sql:{backend.name}:{hash(op)}")
    sql = _cached(key, op)
    if sql is None:
        with exact_decimals():
            sql = str(backend.compile(expr))
        _remember(key, op, sql)
    return str(sql)


def compile_query(query: PivotQuery, resolve: Resolver, *, strategy: Optional[str] = None,
                  grand_total: bool = False) -> Any:
    """The read's one statement: the window, the tree's row count and (``grand_total``) the grand total.

    ``strategy=None`` lets the physical planner choose.  An unwindowed read
    without the grand total is the ordered tree (with its ``__ord`` column).
    """
    from .physical.union_all import windowed

    if query.window.parent is not None:
        raise ValueError("a children window (REQ-PAGE-006) is read with execute(), not compiled to one statement.")
    tree = _tree(query, resolve, strategy)
    expr = windowed(tree, query.window, grand_total=grand_total)
    if expr is not tree:
        verify_scoped(expr)
    return expr


def _tree(query: PivotQuery, resolve: Resolver, strategy: Optional[str]) -> Any:
    """The whole ordered tree of ``query`` (any window), from the plan tier of the compile cache."""
    from .physical.union_all import prepared

    relation = source_relation(resolve, query.dataset)
    query = _checked(query, relation.schema())
    whole = replace(query, window=Window())
    source = relation.op()
    backends, _ = relation._find_backends()
    restrict_leaf = any(getattr(backend, "_pivot_restrict_leaf_partials", False) for backend in backends)
    key = key_for("plan", query.dataset,
                  hashlib.sha256(f"{canonical(whole)}|{strategy}|{binding.get()}|{restrict_leaf}".encode()).hexdigest())
    tree = _cached(key, source)
    if tree is None:
        relation = prepared(relation, query)  # REQ-DIM-001/002: strategies see the category and measure-axis columns
        plan = logical_plan(whole)
        strategy = strategy or choose(plan, relation.schema(), restrict_leaf=restrict_leaf)
        tree = STRATEGIES[strategy](plan, relation)
        verify_scoped(tree)
        _remember(key, source, tree)
    return tree


def _holds_nan(relation: Any) -> bool:
    """Whether the backend can hold a NaN: one that cannot also has no ``isnan`` (SQLite stores NaN as NULL)."""
    import ibis.expr.operations as ops

    try:
        has = getattr(relation._find_backend(), "has_operation", None)
    except Exception:  # noqa: BLE001 - an unbound expression (memtables only): Arrow holds NaN
        return True
    return has is None or bool(has(ops.IsNan))


def source_relation(resolve: Resolver, dataset: str) -> Any:
    """``dataset`` as every core read sees it: a floating-point NaN is a missing value, NULL (REQ-NULL-005), so
    it is the NULL member, matches what NULL matches and is skipped by aggregations, on every strategy."""
    relation = resolve(dataset)
    floats = {name: dtype for name, dtype in relation.schema().items() if dtype.is_floating()}
    if not floats or not _holds_nan(relation):
        return relation
    return relation.mutate(**{name: relation[name].isnan().ifelse(ibis.null().cast(dtype), relation[name])
                              for name, dtype in floats.items()})


Q = TypeVar("Q", PivotQuery, DetailQuery, DistinctQuery)


def _checked(query: Q, schema: Any) -> Q:
    """``query`` validated against the resolved relation's schema, its literals fitted to the column types
    (REQ-TOT-009): what every physical strategy reads."""
    from .literals import fit_literals

    query.validate({name: type_family(dtype) for name, dtype in schema.items()})
    return fit_literals(query, schema)


def locate_row(query: PivotQuery, resolve: Resolver, path: Tuple[Any, ...]) -> Optional[int]:
    """Return one zero-based grid position, excluding the synthetic total."""
    from .frame import ORD
    from .physical.union_all import locate

    if not 0 < len(path) <= len(query.rows):
        return None
    backend = source_relation(resolve, query.dataset)._find_backend()
    enabled = getattr(backend, "name", None) == "oracle" and getattr(backend, "_pivot_bind_values", True)
    with bind_values(enabled):
        from .literals import fit_literals

        node = replace(query, window=Window(parent=tuple(path)))
        fit_literals(node, source_relation(resolve, query.dataset).schema())  # the path must name a node
        ordered = _tree(query, resolve, None)
        statement = locate(ordered, list(query.rows[:len(path)]), path)
        verify_scoped(statement)
        result = materialize(statement)
        if not result.num_rows:
            return None
        return int(result[ORD][0].as_py()) - int(query.subtotals == "before")


def execute(query: PivotQuery, resolve: Resolver, *, strategy: Optional[str] = None,
            grand_total: bool = False, prune_total: bool = False, _need_arrow: bool = True,
            _level_store: Any = None) -> ResultFrame:
    """The window's rows, with ``total`` and (``grand_total``) the grand total: one statement on a backend
    with window functions, else the window, the count and the grand total read from the same tree."""
    relation = source_relation(resolve, query.dataset)
    backend = relation._find_backend()
    enabled = getattr(backend, "name", None) == "oracle" and getattr(backend, "_pivot_bind_values", True)
    with bind_values(enabled):
        return _execute_resolved(query, relation, strategy, grand_total, prune_total, _need_arrow, _level_store)


def _execute_resolved(query: PivotQuery, relation: Any, strategy: Optional[str],
                      grand_total: bool, prune_total: bool, _need_arrow: bool, level_store: Any) -> ResultFrame:
    from .physical.union_all import windowed

    if strategy is None:
        from .physical.capabilities import level_tables
        from .physical.level_tables import store_for

        query = _checked(query, relation.schema())
        backend = relation._find_backend()
        if level_store is None and level_tables(backend):
            level_store = store_for(backend)
        if level_store is not None:
            if query.window.parent is not None:
                table, col_data = level_store.children(query, relation, grand_total, build_table=_need_arrow)
            else:
                table, col_data = level_store.read(
                    query, relation, grand_total, prune_total=prune_total, build_table=_need_arrow
                )
            return _frame([table], query, grand_total, col_data=col_data, build_table=_need_arrow)
        if query.window.parent is not None:
            return _children_reference(query, relation, strategy, grand_total)
        if query.columns:
            from .physical.long_form import read

            return _frame([read(query, relation, grand_total, prune_total=prune_total)], query, grand_total)

    if query.window.parent is not None:
        return _children_reference(query, relation, strategy, grand_total)
    tree = _tree(query, lambda _: relation, strategy)
    statements = _statements(tree, windowed(tree, query.window, grand_total=grand_total), query, grand_total)
    return _frame([materialize(s) for s in statements], query, grand_total)


def _children_reference(query: PivotQuery, relation: Any, strategy: Optional[str], grand_total: bool) -> ResultFrame:
    """REQ-PAGE-006 on any strategy: the parent's children, cut from the whole ordered tree.

    The conformance reference for the sibling index; it reads the fully expanded tree, so it is never the
    fast path.
    """
    import pyarrow as pa

    from .frame import DEPTH, ORD, TOTAL

    parent = tuple(query.window.parent or ())
    flat = query.subtotals == "none" and bool(query.rows)
    whole = replace(query, window=Window(), expanded=None, collapsed=frozenset())
    tree = _tree(whole, lambda _: relation, strategy)
    if ORD in tree.columns:
        op = tree.op()
        tree = (op.parent.to_expr() if isinstance(op, _sort_op()) else tree).order_by(ORD)
    table = materialize(tree)
    table = table.drop_columns([c for c in (ORD, TOTAL) if c in table.column_names])
    depths = table.column(DEPTH).to_pylist()
    keys = [table.column(k).to_pylist() for k in query.rows[:len(parent)]] if not flat else []
    if flat:
        hits = [i for i, d in enumerate(depths) if d == len(query.rows)] if parent == () else []
    else:
        hits = [i for i, d in enumerate(depths)
                if d == len(parent) + 1 and all(_same_member(keys[j][i], parent[j]) for j in range(len(parent)))]
    end = None if query.window.limit is None else query.window.offset + query.window.limit
    window = hits[query.window.offset:end]
    grand = [i for i, d in enumerate(depths) if d == 0]
    return ResultFrame(
        table=table.take(pa.array(window, type=pa.int64())),
        rows=tuple(query.rows),
        measures=tuple(query.value_columns()),
        fingerprint=fingerprint(query),
        window=(query.window.offset, query.window.limit),
        total=len(hits),
        grand_total=table.take(pa.array(grand, type=pa.int64())) if grand_total else None,
    )


def _same_member(value: Any, member: Any) -> bool:
    """Typed member identity (REQ-ID-002): NULL is only NULL; a bool is never a number."""
    if value is None or member is None:
        return value is None and member is None
    if isinstance(value, bool) or isinstance(member, bool):
        return type(value) is type(member) and value == member
    return bool(value == member)


def _sort_op() -> Any:
    from ibis.expr.operations import Sort

    return Sort


async def execute_async(query: PivotQuery, resolve: Resolver, *, strategy: Optional[str] = None,
                        grand_total: bool = False, prune_total: bool = False) -> ResultFrame:
    from .physical.union_all import windowed

    if strategy is None or query.window.parent is not None:
        # The tier owns its lock, missing-block writes and read as one unit.
        # Scope and the bound cancellable runner propagate to the worker.
        loop = asyncio.get_running_loop()
        result: ResultFrame = await run_in_executor_scoped(loop, None, lambda: execute(
            query, resolve, strategy=strategy, grand_total=grand_total, prune_total=prune_total))
        return result

    tree = _tree(query, resolve, strategy)  # resolve + verify on the caller's context
    statements = _statements(tree, windowed(tree, query.window, grand_total=grand_total), query, grand_total)
    loop = asyncio.get_running_loop()
    return _frame([await run_in_executor_scoped(loop, None, materialize, s) for s in statements], query, grand_total)


def _statements(tree: Any, page: Any, query: PivotQuery, grand_total: bool) -> List[Any]:
    """The verified statements of one read: the page, then (a backend without window functions, windowed)
    the tree's row count and its grand total."""
    from .frame import DEPTH, ORD

    statements = [page]
    windowed = query.window.limit is not None or bool(query.window.offset)
    if ORD not in tree.columns and windowed:
        statements.append(tree.count())
        if grand_total:
            statements.append(tree.filter(tree[DEPTH] == 0))
    for statement in statements:
        if statement is not tree:
            verify_scoped(statement)
    return statements


def _frame(
    results: List[Any],
    query: PivotQuery,
    grand_total: bool,
    *,
    col_data: Optional[Dict[str, List[Any]]] = None,
    build_table: bool = True,
) -> ResultFrame:
    window = (query.window.offset, query.window.limit)
    body, total, grand, body_data, gt_data = split_window_with_data(
        results[0], col_data, window, build_table=build_table
    )
    if len(results) > 1:  # the count and grand total statements of a backend without window functions
        body, total = results[0], int(results[1].as_py())
        grand = results[2] if len(results) > 2 else grand
        body_data, gt_data = None, None
    return ResultFrame(
        table=body,
        rows=tuple(query.rows),
        measures=tuple(query.value_columns()),
        fingerprint=fingerprint(query),
        window=window,
        total=total,
        grand_total=grand if grand_total else None,
        _data=body_data,
        _gt_data=gt_data if grand_total else None,
    )


class CatalogTooLarge(RequestRejected):
    """The column catalog has more than ``at_most`` members (``column_members(at_most=...)``)."""

    def __init__(self, at_most: int) -> None:
        super().__init__(f"the column catalog has more than {at_most} members.")
        self.at_most = at_most


def column_members(query: PivotQuery, resolve: Resolver, *, limit: Optional[int] = None,
                   offset: int = 0, order: Sequence[ColumnOrder] = (),
                   at_most: Optional[int] = None) -> Tuple[Tuple[Any, ...], ...]:
    """Slice the catalog shared by all viewports of this filtered, scoped revision.

    ``at_most`` bounds the work for a consumer that needs the whole catalog (no column window, e.g. AG Grid
    SSRM): a catalog not yet cached is probed for ``at_most + 1`` members in the engine, never more; past the
    bound, ``CatalogTooLarge``, and nothing is cached. A catalog within it is complete and cached as usual."""
    from .catalog import catalog_meaning, store_for
    from .physical.capabilities import level_tables
    from .physical.level_tables import store_for as level_store_for

    relation = source_relation(resolve, query.dataset)
    query = _checked(query, relation.schema())
    if not query.columns:
        return ()
    backend = relation._find_backend()
    identity = f"members:{canonical(catalog_meaning(query))}|{tuple(order)}"

    def compute() -> Tuple[Tuple[Any, ...], ...]:
        if level_tables(backend):
            from_levels = level_store_for(backend).column_members_from_levels(query, relation, order)
            if from_levels is not None:
                return from_levels
        return _column_members(query, lambda _name: relation, order=order)

    if at_most is None:
        members = store_for(backend).get(query, relation, identity, compute)
    else:
        def probe() -> Tuple[Tuple[Any, ...], ...]:
            return _column_members(query, lambda _name: relation, limit=at_most + 1, order=order)

        # Fewer members than the probe asked for is the complete catalog: only that is cached.
        members = store_for(backend).get(query, relation, identity, probe, keep=lambda m: len(m) <= at_most)
        if len(members) > at_most:
            raise CatalogTooLarge(at_most)
    return tuple(members[offset:None if limit is None else offset + limit])


def _column_members(query: PivotQuery, resolve: Resolver, *, limit: Optional[int] = None,
                   offset: int = 0, order: Sequence[ColumnOrder] = ()) -> Tuple[Tuple[Any, ...], ...]:
    """The ordered column catalog (REQ-PIV-001, REQ-PIV-002): distinct members over E0.

    Members are ordered column by column: by the field's ``ColumnOrder``
    when ``order`` names it, else by value NULLS LAST; a measure-axis label by
    its member order (REQ-DIM-006).  ``offset``/``limit`` select a column
    window.  The result feeds ``PivotQuery.column_members``.
    """
    from .physical.union_all import DEPTH, filtered, magnitude_ties, sort_terms, tenor_days

    relation = source_relation(resolve, query.dataset)
    schema = relation.schema()
    query = _checked(query, schema)
    if not query.columns:
        return ()
    axis = query.unpivot
    keyed = axis is not None and axis.label in query.columns  # REQ-DIM-006: the label orders by member order
    extra = [axis.key] if keyed and axis is not None else []
    e0 = filtered(relation, query)
    source = e0.select(*query.columns, *extra).distinct()
    by_field: Dict[str, ColumnOrder] = {o.field: o for o in order if o.field in query.columns}
    aliases = {m.alias for m in query.measures} | {d.alias for d in query.derived}

    def attach(source: Any, lookup: Any, field: str, name: str) -> Any:
        lookup = lookup.select(**{f"{name}_k": lookup[field], name: lookup[name]})
        joined = source.left_join(lookup, source[field].identical_to(lookup[f"{name}_k"]))
        return joined.select(*[joined[c] for c in source.columns], joined[name])

    keys: List[Tuple[str, Optional[str], ColumnOrder]] = []  # (field, key column or None, its order)
    for i, c in enumerate(query.columns):
        o = by_field.get(c)
        if o is None or (keyed and axis is not None and c == axis.label):
            continue
        name: Optional[str] = None
        if o.total is not None and o.total in aliases:
            # The member's own value: a one-level tree over E0 (no measure filters, no column pivot).
            one_level = replace(query, rows=(c,), columns=(), column_members=(), measure_filters=(), sort=(),
                                expanded=None, collapsed=frozenset(), window=Window(), subtotals="before", ragged=None)
            tree = compile_query(one_level, resolve)
            name = f"__corder{i}"
            source = attach(source, tree.filter(tree[DEPTH] == 1).select(c, **{name: tree[o.total]}), c, name)
        elif o.by is not None and o.by in e0.columns:  # REQ-SORT-003; an unknown key column is ignored
            name = f"__corder{i}"
            source = attach(source, e0.group_by(c).aggregate(**{name: e0[o.by].min()}), c, name)
        elif o.semantic == "tenor":  # REQ-SORT-005
            name = f"__corder{i}"
            source = source.mutate(**{name: tenor_days(source[c])})
        keys.append((c, name, o))

    by_key = {c: (name, o) for c, name, o in keys}
    expr_order: List[Any] = []
    for c in query.columns:
        if keyed and axis is not None and c == axis.label:
            expr_order += [source[axis.key].isnull().ifelse(1, 0), source[axis.key].asc(), source[c].asc()]
            continue
        if c not in by_key:
            expr_order += [source[c].isnull().ifelse(1, 0), source[c].asc()]
            continue
        name, o = by_key[c]
        value = source[name] if name is not None else source[c]
        expr_order += sort_terms(value, desc=o.desc, absolute=o.absolute, nulls_first=o.nulls_first)
        if name is not None:  # ties: the member value ascending, NULLS LAST
            expr_order += [source[c].isnull().ifelse(1, 0), source[c].asc()]
        elif o.absolute and magnitude_ties(source[c]):  # -v and v tie (REQ-SORT-002); NULLs are placed
            expr_order.append(source[c].asc())
    expr = source.order_by(expr_order)
    if limit is not None or offset:
        expr = expr.limit(limit, offset=offset)
    verify_scoped(expr)
    return tuple(tuple(r[c] for c in query.columns) for r in materialize(expr).to_pylist())


def detail(query: DetailQuery, resolve: Resolver) -> Tuple[Any, int]:
    """(Arrow page, total matching records) for a drill-through / detail query."""
    from .physical.detail import lower_detail

    relation = source_relation(resolve, query.dataset)
    schema = relation.schema()
    query = _checked(query, schema)
    page, count = lower_detail(query, relation)
    verify_scoped(page)
    verify_scoped(count)
    return materialize(page), int(materialize(count).as_py())


def records(query: DetailQuery, resolve: Resolver) -> Any:
    """The (unmaterialized) relation of the records a detail query selects, for record-level consumers
    (live aggregation): the same E0 the reads see, never a looser filter."""
    from .physical.detail import lower_records

    relation = source_relation(resolve, query.dataset)
    query = _checked(query, relation.schema())
    out = lower_records(query, relation)
    verify_scoped(out)
    return out


def record_predicate(relation: Any, f: Any) -> Any:
    """The boolean expression of one IR filter over ``relation`` (exact core semantics: NULLs, case, sets)."""
    from .physical.union_all import _predicate

    return _predicate(relation, f)


def measure_expr(relation: Any, m: MeasureRef, condition: Any = None) -> Any:
    """One registry aggregation over ``relation`` (records where ``condition`` holds), named by its alias."""
    from .physical.lowering import lower

    return lower(m, relation, condition).name(m.alias)


def distinct_values(query: DistinctQuery, resolve: Resolver) -> Tuple[List[Any], int]:
    """(page of distinct values, total distinct values) for filter options."""
    from .physical.detail import lower_distinct

    relation = source_relation(resolve, query.dataset)
    schema = relation.schema()
    query = _checked(query, schema)
    page, count = lower_distinct(query, relation)
    verify_scoped(page)
    verify_scoped(count)
    return materialize(page).column(query.column).to_pylist(), int(materialize(count).as_py())


def dataset_fingerprint(relation: Any) -> Tuple[Any, ...]:
    """(row count, per-column hash sums) of a relation: changes when its committed contents change.

    Used to stamp a comparison of two reads (shadow mode) so a write landing
    between them is detected instead of being mistaken for a semantic diff.
    """
    columns = list(relation.columns)
    expr = relation.aggregate(
        __n=relation.count(), **{f"__h{i}": (relation[c].hash() % 1000000007).sum() for i, c in enumerate(columns)}
    )
    verify_scoped(expr)
    row = materialize(expr).to_pylist()[0]
    return tuple(row[k] for k in ["__n", *(f"__h{i}" for i in range(len(columns)))])
