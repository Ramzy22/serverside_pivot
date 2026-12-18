"""Sibling tables over native level blocks (docs/architecture/AG_GRID_SSRM.md).

A sibling table holds the nodes of one depth with their values, their derived measures and ``__sib``,
their 0-based rank among their siblings under the query's sort (REQ-SORT-001, REQ-PAGE-001's total order
restricted to one parent). None of these depend on the expansion state (REQ-PAGE-005), so a table is built
once per (block meaning, sort identity) and extended parent by parent, like its block.

Under ``subtotals="none"`` the deepest level is one list under the root, in REQ-LAYOUT-002 order;
derived measures still partition by the real parent, as in the flat view.
"""
# SQL comes only from compiler types, quoted identifiers and bound parameters.
# ruff: noqa: S608
from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import ibis
import sqlglot as sg

from ..frame import DEPTH
from ..ir import PivotQuery
from . import long_form as lf
from . import native_view as nv

SIB = "__sib"
_ORDER = "__o"


def is_flat(query: PivotQuery, depth: int) -> bool:
    return query.subtotals == "none" and bool(query.rows) and depth == len(query.rows)


def derived_type(query: PivotQuery, func: str, of: str, block_schema: Any) -> Any:
    """The output type of one derived measure, as the flat view declares it."""
    if func in {"rank", "dense_rank"}:
        return ibis.dtype("int64")
    if func == "cumulative":
        src = block_schema[of]
        return ibis.dtype("int64") if src.is_integer() else (ibis.dtype("float64") if src.is_floating() else src)
    return ibis.dtype("float64")


def schema(query: PivotQuery, block_schema: Any) -> Any:
    fields: Dict[str, Any] = {k: block_schema[k] for k in query.rows}
    fields.update({m.alias: block_schema[m.alias] for m in query.measures})
    fields.update({d.alias: derived_type(query, d.func, d.of, block_schema) for d in query.derived})
    fields[DEPTH] = ibis.dtype("int16")
    fields[SIB] = ibis.dtype("int64")
    return ibis.schema(fields)


def _match(keys: Sequence[str], left: str, right: str) -> str:
    return " AND ".join(f"{left}.{lf.quote(k)} IS NOT DISTINCT FROM {right}.{lf.quote(k)}" for k in keys) or "TRUE"


def _partition(keys: Sequence[str], alias: str) -> str:
    return ("PARTITION BY " + ", ".join(f"{alias}.{lf.quote(k)}" for k in keys) + " ") if keys else ""


def sql(query: PivotQuery, depth: int, tables: Dict[int, str], block_schema: Any, *,
        defaults: Dict[Any, Any], member_key_tables: Dict[Tuple[int, str], str],
        restricted: bool, source_schema: Any = None) -> str:
    """The sibling rows of ``depth`` (restricted to ``$parents_<depth>`` when ``restricted``).

    ``tables`` maps a depth to its block's table reference; depth 0 reads the depth-1 block.
    """
    q = query
    quote = lf.quote
    measures = {m.alias: m for m in q.measures}
    keys = list(q.rows[:depth])
    parent_keys = list(q.rows[:max(depth - 1, 0)])
    flat = is_flat(q, depth)
    source = tables[max(depth, 1)]
    num = block_schema

    where = [f"b.{quote(DEPTH)} = {depth}", f"NOT b.{quote(lf.CELL)}"]
    if restricted and depth > 1:
        where.append(nv._parent_filter_sql(parent_keys, "b", depth, block_schema))
    columns = [*(quote(k) for k in q.rows), *(quote(m.alias) for m in q.measures), quote(DEPTH)]
    ctes = ["n AS (SELECT " + ", ".join(f"b.{c}" for c in columns) + f" FROM {source} b WHERE "  # nosec B608
            + " AND ".join(where) + ")"]

    joins: List[str] = []
    order: List[str] = []
    plain_sorted: Set[str] = set()
    joined_mk: Set[Tuple[int, str]] = set()
    for idx, s in enumerate(q.sort if depth else ()):
        own_level = not flat and s.field == q.rows[depth - 1]
        if s.field in measures and s.member is not None:
            m = measures[s.field]
            member = " AND ".join(
                f"b.{quote(col)} IS NOT DISTINCT FROM CAST($sm{idx}_{j} AS {nv.dtype(block_schema[col])})"
                for j, col in enumerate(q.columns)) or "TRUE"
            cell_where = [f"b.{quote(DEPTH)} = {depth}", f"b.{quote(lf.CELL)}", member]
            ctes.append(f"sc{idx} AS (SELECT " + ", ".join([*(f"b.{quote(k)}" for k in keys),  # nosec B608
                                                             f"b.{quote(s.field)} AS __cv", "TRUE AS __hit"])
                        + f" FROM {source} b WHERE " + " AND ".join(cell_where) + ")")
            joins.append(f"LEFT JOIN sc{idx} ON {_match(keys, 'n', f'sc{idx}')}")
            fallback = nv._cell_fallback(m, q, defaults, idx, "n")
            value = f"CASE WHEN sc{idx}.__hit IS NULL THEN {fallback} ELSE sc{idx}.__cv END"
            order.append(nv._order_term(value, desc=s.desc, absolute=s.absolute, nulls_first=s.nulls_first,
                                        dtype=num[s.field]))
        elif s.field in measures:
            order.append(nv._order_term(f"n.{quote(s.field)}", desc=s.desc, absolute=s.absolute,
                                        nulls_first=s.nulls_first, dtype=num[s.field]))
        elif s.by and s.field in q.rows and (flat or own_level):
            level = q.rows.index(s.field) + 1
            ref = member_key_tables.get((level, s.by))
            if ref is None:
                continue
            alias = f"mk_{level}_{len(joined_mk)}"
            if (level, s.by) not in joined_mk:
                joined_mk.add((level, s.by))
                joins.append(f"LEFT JOIN {ref} {quote(alias)} ON {_match(q.rows[:level], 'n', quote(alias))}")
            by_type = source_schema[s.by] if source_schema is not None and s.by in source_schema else None
            order.append(nv._order_term(f"{quote(alias)}.__mk", desc=s.desc, absolute=s.absolute,
                                        nulls_first=s.nulls_first, dtype=by_type))
        elif s.semantic == "tenor" and s.field in q.rows and (flat or own_level):
            order.append(nv._order_term(nv.tenor(s.field), desc=s.desc, absolute=False,
                                        nulls_first=s.nulls_first, dtype=None))
        elif s.field in q.rows and (flat or own_level):
            if not s.absolute and not s.by and not s.semantic:
                plain_sorted.add(s.field)
            order.append(nv._order_term(f"n.{quote(s.field)}", desc=s.desc, absolute=s.absolute,
                                        nulls_first=s.nulls_first, dtype=num[s.field]))
    if flat:
        order += [f"n.{quote(k)} ASC NULLS LAST" for k in q.rows if k not in plain_sorted]
    elif depth and q.rows[depth - 1] not in plain_sorted:  # by magnitude, -v and v tie (REQ-SORT-002)
        order.append(f"n.{quote(q.rows[depth - 1])} ASC NULLS LAST")

    list_keys = [] if flat else parent_keys
    order_sql = ("ORDER BY " + ", ".join(order)) if order else ""
    ctes.append("o AS (SELECT " + ", ".join(f"n.{c}" for c in columns)  # nosec B608
                + f", row_number() OVER ({_partition(list_keys, 'n')}{order_sql}) - 1 AS {_ORDER} FROM n"
                + ("".join(" " + j for j in joins)) + ")")
    last = "o"

    if q.derived:
        siblings = _partition(parent_keys, "o")
        grand = f"(SELECT {{of}} FROM {tables[1]} g WHERE g.{quote(DEPTH)} = 0 AND NOT g.{quote(lf.CELL)})"  # nosec B608
        parent_of = sorted({d.of for d in q.derived if d.func == "percent_of_parent"})
        derived_join = ""
        if parent_of and depth >= 2:
            ctes.append("pp AS (SELECT " + ", ".join([*(f"p.{quote(k)}" for k in parent_keys),  # nosec B608
                                                      *(f"p.{quote(f)} AS {quote('__pp_' + f)}" for f in parent_of)])
                        + f" FROM {tables[depth - 1]} p WHERE p.{quote(DEPTH)} = {depth - 1}"
                        + f" AND NOT p.{quote(lf.CELL)})")
            derived_join = f" LEFT JOIN pp ON {_match(parent_keys, 'o', 'pp')}"

        def number(v: Any) -> str:
            return str(sg.exp.convert(v).sql(dialect="duckdb"))

        expressions = []
        for d in q.derived:
            v = f"o.{quote(d.of)}"
            if d.func == "ratio":
                den = f"o.{quote(d.of2 or '')}"
                val = (f"CASE WHEN {den} IS NULL OR {den} = 0 THEN {number(d.null_value)} "
                       f"ELSE {v}::DOUBLE / {den}::DOUBLE END")
            elif d.func == "percent_of_total":
                den = grand.format(of=f"g.{quote(d.of)}")
                val = f"CASE WHEN {den} IS NULL OR {den} = 0 THEN NULL ELSE {v}::DOUBLE / {den}::DOUBLE END"
            elif d.func == "percent_of_parent":
                if depth == 0:
                    val = "NULL"
                else:
                    den = (grand.format(of=f"g.{quote(d.of)}") if depth == 1
                           else f"pp.{quote('__pp_' + d.of)}")
                    val = f"{v}::DOUBLE / NULLIF({den}::DOUBLE, 0)"
            elif d.func in {"rank", "dense_rank"}:
                direction = "DESC" if d.desc else "ASC"
                val = (f"CASE WHEN {v} IS NULL THEN NULL ELSE {d.func}() OVER "
                       f"({siblings}ORDER BY {v} {direction} NULLS LAST) END")
            else:
                lo, hi = d.frame if d.frame is not None else (None, 0)

                def bound(bv: Any, lower: bool) -> str:
                    if bv is None:
                        return "UNBOUNDED PRECEDING" if lower else "UNBOUNDED FOLLOWING"
                    return "CURRENT ROW" if bv == 0 else f"{abs(bv)} {'PRECEDING' if bv < 0 else 'FOLLOWING'}"

                aggregate = f"sum({v})" if d.func == "cumulative" else f"avg({v}::DOUBLE)"
                val = (f"{aggregate} OVER ({siblings}ORDER BY o.{_ORDER} ROWS BETWEEN "
                       f"{bound(lo, True)} AND {bound(hi, False)})")
            out_type = lf.duck_type(derived_type(q, d.func, d.of, block_schema))
            expressions.append(f"CAST({val} AS {out_type}) AS {quote(d.alias)}")
        ctes.append("d AS (SELECT o.*, " + ", ".join(expressions) + f" FROM o{derived_join})")  # nosec B608
        last = "d"

    if q.result_filters and depth == len(q.rows) and depth:
        checks = " AND ".join(
            f"{quote(p.field)} {'<>' if p.op == '!=' else p.op} {sg.exp.convert(p.value).sql(dialect='duckdb')}"
            for p in q.result_filters)
        ctes.append(f"f AS (SELECT * FROM {last} WHERE {checks})")  # nosec B608
        last = "f"

    out = [*(f"x.{quote(k)}" for k in q.rows), *(f"x.{quote(m.alias)}" for m in q.measures),
           *(f"x.{quote(d.alias)}" for d in q.derived), f"x.{quote(DEPTH)}"]
    return ("WITH " + ", ".join(ctes) + " SELECT " + ", ".join(out)  # nosec B608
            + f", (row_number() OVER ({_partition(list_keys, 'x')}ORDER BY x.{_ORDER}) - 1)::BIGINT AS {SIB}"
            + f" FROM {last} x")


def identity_query(query: PivotQuery, depth: int) -> PivotQuery:
    """What a sibling table's contents depend on, besides its block and dataset revision."""
    from dataclasses import replace

    from ..ir import Window

    return replace(query, expanded=None, collapsed=frozenset(), window=Window(), column_members=(),
                   subtotals="none" if is_flat(query, depth) else "before")


def bind(query: PivotQuery, depth: int, parents: Optional[Any]) -> Dict[str, Any]:
    from .parameters import parent_bindings

    params = dict(nv.sort_params(query))
    if depth > 1 and parents is not None:
        params.update(parent_bindings("parents", depth, parents, depth - 1))
    return params
