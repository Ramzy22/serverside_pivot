"""Scoped Oracle sibling blocks, paged on a controller's private DuckDB."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal
from typing import Any, FrozenSet, Optional, Sequence, Tuple

import ibis

from ..ir import PivotQuery
from . import long_form as lf
from .capabilities import backend_name
from .level_tables import Block, LevelTableStore
from .oracle_parameters import OracleParentMatch, binding
from .parameters import BoundStatement, ParentPaths

Paths = FrozenSet[Tuple[Any, ...]]


def _json_scalar(value: Any) -> str:
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Non-finite Oracle parent key")
        return str(value)  # preserve all digits without converting through float
    if isinstance(value, date):
        value = value.isoformat()
    return json.dumps(value, allow_nan=False)


@dataclass(frozen=True)
class OracleParents(ParentPaths):
    paths: Paths = frozenset()

    def restrict(self, relation: Any, keys: Sequence[str], schema: Any) -> Any:
        if not binding.get() and backend_name(relation) != "oracle":
            # The offline parity fixture uses DuckDB as the upstream source.
            from .union_all import _path_predicate

            match = _path_predicate(relation, list(keys), list(self.paths), schema).fill_null(False)
            return relation.filter(~match if self.exclude else match)

        rows = ("[" + ",".join(map(_json_scalar, path)) + "]" for path in sorted(self.paths, key=repr))
        predicate = OracleParentMatch(
            keys=tuple(relation[k].op() for k in keys),
            null_keys=tuple(any(path[i] is None for path in self.paths) for i in range(len(keys))),
            payload="[" + ",".join(rows) + "]", exclude=self.exclude,
        )
        return relation.filter(predicate.to_expr())


class OracleLevelStore(LevelTableStore):
    def __init__(self, budget: int) -> None:
        backend = ibis.duckdb.connect(memory_limit=f"{budget}B", threads=2)
        super().__init__(backend, budget)
        object.__setattr__(backend, "_pivot_level_store", self)

    def _lower(self, query: PivotQuery, relation: Any, depth: int, include_total: bool) -> lf.LongBlock:
        lowered = lf.block(query, relation, depth, native=False, include_total=include_total)
        # Oracle 19c projects a small integer for the grouping flag.
        return replace(lowered, schema=ibis.schema({**dict(lowered.schema), lf.CELL: "boolean"}))

    def _load(self, block: Block, missing: Optional[Paths], depth: int,
              query: PivotQuery, relation: Any) -> None:
        from ..exec import materialize

        paths = frozenset(block.parents) if missing is None else missing
        parents = OracleParents(depth, missing is None, paths) if paths else None
        source = lf.block(query, relation, depth, native=False, parents=parents,
                          include_total=block.include_total)
        data = materialize(source.expr)
        expected = block.relation.columns
        if len(data.column_names) != len(expected) or set(data.column_names) != set(expected):
            raise ValueError("Oracle level columns do not match the destination schema")
        if data.num_rows:
            sql = f'INSERT INTO {self._table_ref(block.name)} BY NAME SELECT * FROM "__pivot_input"'  # noqa: S608  # nosec B608
            materialize(BoundStatement(block.relation, sql, kind="insert", verified_capabilities=True,
                                       arrow_input=data))
            block.nbytes += max(data.get_total_buffer_size(), data.num_rows * 64)
