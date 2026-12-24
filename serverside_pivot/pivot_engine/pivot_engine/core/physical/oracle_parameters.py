"""Bind literals introduced by the pivot planner, leaving the input relation opaque."""

from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Any, Iterator, Literal

import ibis
import ibis.expr.datashape as ds
import ibis.expr.datatypes as dt
import ibis.expr.operations as ops
from ibis.backends.sql.compilers.oracle import OracleCompiler
from sqlglot import exp, parse_one

from ..literals import float_literal
from ..temporal import parse_date, parse_timestamp

binding: ContextVar[bool] = ContextVar("pivot_bind_oracle_values", default=False)
OracleCteMode = Literal["auto", "inline", "materialize"]
_cte_modes: ContextVar[Mapping[str, OracleCteMode] | None] = ContextVar("pivot_oracle_cte_modes", default=None)
_dataset_binds: ContextVar[Mapping[str, Mapping[str, Any]] | None] = ContextVar(
    "pivot_oracle_dataset_binds", default=None
)
_MISSING = object()
_PARAMETER_TYPES = {"date", "timestamp", "string", "integer", "number", "decimal"}


def _parameter_value(kind: str, value: Any) -> Any:
    if value is None:
        return None
    if kind == "string" and isinstance(value, str):
        return value
    if kind == "integer" and type(value) is int:
        return value
    if kind == "number" and type(value) in (int, float) and isfinite(value):
        return value
    if kind == "date":
        if type(value) is date:
            return value
        if isinstance(value, str):
            return parse_date(value)
    if kind == "timestamp":
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return parse_timestamp(value)
    if kind == "decimal" and type(value) in (Decimal, int, str):
        decimal = Decimal(value)
        if decimal.is_finite():
            return decimal
    raise ValueError("Invalid dataset parameter value.")


@dataclass(frozen=True)
class OracleDatasetParameters:
    definitions: tuple[tuple[str, str, Any], ...]
    queries: tuple[tuple[str, tuple[str, ...]], ...]

    @classmethod
    def register(cls, relation: Any, options: Mapping[str, Any] | None) -> "OracleDatasetParameters | None":
        if options is None:
            return None
        if not isinstance(options, Mapping) or not options:
            raise ValueError("Dataset parameter declarations must be a non-empty mapping.")
        queries = []
        for op in relation.op().find(ops.SQLQueryResult):
            names = {node.name for node in parse_one(op.query, read="oracle").find_all(exp.Placeholder)}
            if names:
                queries.append((op.query, tuple(sorted(names))))
        names = {name for _, placeholders in queries for name in placeholders}
        if names != set(options) or not all(name and name.isidentifier() and name.isascii() for name in names):
            raise ValueError("Dataset parameter declarations must match the SQL named placeholders.")
        definitions = []
        for name in sorted(names):
            config = options[name]
            kind = config.get("type") if isinstance(config, Mapping) else None
            if not isinstance(kind, str) or kind not in _PARAMETER_TYPES:
                raise ValueError("Unsupported dataset parameter type.")
            default = _parameter_value(kind, config["default"]) if "default" in config else _MISSING
            definitions.append((name, kind, default))
        return cls(tuple(definitions), tuple(queries))

    def resolve(self, values: Any) -> dict[str, Any]:
        if values is None:
            values = {}
        if not isinstance(values, Mapping) or set(values) - {name for name, _, _ in self.definitions}:
            raise ValueError("Invalid dataset parameters.")
        try:
            result = {name: _parameter_value(kind, values[name]) if name in values else default
                      for name, kind, default in self.definitions}
            if any(value is _MISSING for value in result.values()):
                raise ValueError("Missing required value.")
            return result
        except (ValueError, InvalidOperation, OverflowError) as exc:
            raise ValueError("Invalid dataset parameters.") from exc


@contextmanager
def dataset_binds(parameters: OracleDatasetParameters | None, values: Mapping[str, Any] | None) -> Iterator[None]:
    bindings = {}
    if parameters is not None:
        resolved = parameters.resolve(values)
        bindings = {query: {name: resolved[name] for name in names} for query, names in parameters.queries}
    token = _dataset_binds.set(bindings)
    try:
        yield
    finally:
        _dataset_binds.reset(token)


@contextmanager
def oracle_cte_modes(modes: Mapping[str, OracleCteMode]) -> Iterator[None]:
    token = _cte_modes.set(modes)
    try:
        yield
    finally:
        _cte_modes.reset(token)


def registered_cte_modes(
    relation: Any, mode: OracleCteMode | None, partition_keys: Sequence[str],
) -> dict[str, OracleCteMode]:
    """Select hints for the opaque SQL fragments of one registered dataset."""
    if mode not in (None, "auto", "inline", "materialize"):
        raise ValueError("oracle_cte must be 'auto', 'inline', or 'materialize'.")
    if mode == "auto" or (mode is None and not partition_keys):
        return {}
    queries = {source.query for source in relation.op().find(ops.SQLQueryResult)}
    if mode is not None:
        return dict.fromkeys(queries, mode)

    keys = {field.casefold() for field in partition_keys}
    return {
        query: "inline"
        for query in queries
        if any(column.name.casefold() in keys
               for predicate in parse_one(query, read="oracle").find_all(exp.Where)
               for column in predicate.find_all(exp.Column))
    }


@contextmanager
def bind_values(enabled: bool) -> Iterator[None]:
    token = binding.set(enabled)
    try:
        yield
    finally:
        binding.reset(token)


class ParentClob(str):
    """JSON parent paths to bind as a temporary CLOB on the executing lease."""


class OracleParentMatch(ops.Value):  # type: ignore[misc]
    keys: tuple[ops.Value, ...]
    null_keys: tuple[bool, ...]
    payload: str
    exclude: bool
    dtype = dt.boolean
    shape = ds.columnar


def _json_type(dtype: Any) -> str:
    if dtype.is_string():
        return "VARCHAR2(4000)"
    if dtype.is_numeric():
        return "NUMBER"
    if dtype.is_date():
        return "DATE"
    if dtype.is_timestamp():
        return "TIMESTAMP WITH TIME ZONE" if dtype.timezone else "TIMESTAMP"
    raise ValueError(f"Unsupported Oracle parent type {dtype}")


def _parent_value(value: Any, dtype: Any) -> Any:
    # Paired with a separate null flag, so real zeroes and sentinel values never collide.
    default: exp.Expression
    if dtype.is_string():
        default = exp.Literal.string("!")
    elif dtype.is_numeric():
        default = exp.Literal.number(0)
    elif dtype.is_date():
        default = exp.Var(this="DATE '1970-01-01'")
    elif dtype.timezone:
        default = exp.Var(this="TIMESTAMP '1970-01-01 00:00:00 +00:00'")
    else:
        default = exp.Var(this="TIMESTAMP '1970-01-01 00:00:00'")
    return exp.Anonymous(this="NVL", expressions=[value, default])


def _null_flag(value: Any) -> Any:
    return exp.case().when(value.is_(exp.Null()), exp.Literal.number(1)).else_(exp.Literal.number(0))


class OracleBind(ops.Scalar):  # type: ignore[misc]  # Ibis does not ship type information.
    shape = ops.Literal.shape
    value: Any
    dtype: dt.DataType
    slot: str


def literal(value: Any, dtype: Any = None, *, slot: str = "") -> Any:
    if dtype is None and isinstance(value, int) and abs(value) >= 2**63:  # a sum of integers can be this wide
        value = Decimal(value)
    if dtype is None and isinstance(value, Decimal) and value.is_finite():
        exp = value.as_tuple().exponent
        scale = -exp if isinstance(exp, int) and exp < 0 else 0
        if max(len(value.as_tuple().digits), scale) <= 38:
            dtype = dt.Decimal(38, scale)
    expr = ibis.literal(value, type=dtype)
    op = expr.op()
    if binding.get() and value is not None and (op.dtype.is_string() or op.dtype.is_numeric()):
        return OracleBind(value=op.value, dtype=op.dtype, slot=slot).to_expr()
    if isinstance(value, float) and isfinite(value) and op.dtype.is_floating():
        return float_literal(value, op.dtype)
    return expr


def membership(column: Any, values: list[Any], *, negate: bool = False, slot: str = "", dtype: Any = None) -> Any:
    if not binding.get():
        # Typed like every other literal: an untyped decimal would compile to the engine's default
        # DECIMAL(18, 3) and truncate the member it names (1.123456789012345678 → 1.123).
        values = [literal(v, dtype) for v in values]
        return column.notin(values) if negate else column.isin(values)
    terms = []
    for start in range(0, len(values), 1000):
        chunk = values[start:start + 1000]
        size = min(1000, 1 << (len(chunk) - 1).bit_length())
        chunk = chunk + [chunk[-1]] * (size - len(chunk))
        args = [literal(v, dtype, slot=f"{slot}:{start + i}") for i, v in enumerate(chunk)]
        terms.append(column.notin(args) if negate else column.isin(args))
    if not terms:
        return column.notin([]) if negate else column.isin([])
    result = terms[0]
    for term in terms[1:]:
        result = (result & term) if negate else (result | term)
    return result


class _Compiler(OracleCompiler):  # type: ignore[misc]
    def __init__(self) -> None:
        super().__init__()
        self.params: dict[str, Any] = {}
        self._dataset_names: dict[tuple[str, str], str] = {}
        self._parent_names: dict[str, str] = {}

    def visit_OracleParentMatch(self, op: Any, *, keys: Any, null_keys: tuple[bool, ...],
                                payload: str, exclude: bool) -> Any:
        name = self._parent_names.setdefault(payload, f"pivot_parents_{len(self._parent_names) + 1}")
        self.params[name] = ParentClob(payload)
        columns = []
        conditions = []
        for i, (field, key) in enumerate(zip(op.keys, keys, strict=True)):
            columns.append(f"k{i} {_json_type(field.dtype)} PATH '$[{i}]'")
            item = exp.column(f"k{i}", table="pivot_j")
            # OR inside or outside EXISTS can cause a JSON scan per fact row.
            # Keep every join condition an equality, even on nullable paths.
            if null_keys[i]:
                conditions.append(_null_flag(key.copy()).eq(_null_flag(item.copy())))
                key = _parent_value(key, field.dtype)
                item = _parent_value(item, field.dtype)
            conditions.append(key.eq(item))
        # SQLGlot cannot parse Oracle's ERROR ON ERROR clause. Only fixed
        # types and generated ordinals go into this grammar fragment.
        clause = exp.Var(this="'$[*]' ERROR ON ERROR COLUMNS (" + ", ".join(columns) + ")")
        rows = exp.Anonymous(this="JSON_TABLE", expressions=[exp.Placeholder(this=name), clause])
        table = exp.Table(this=rows, alias=exp.TableAlias(this=exp.to_identifier("pivot_j")))
        match = exp.Exists(this=exp.select("1").from_(table).where(*conditions))
        return exp.not_(match) if exclude else match

    def visit_OracleBind(self, op: Any, *, value: Any, dtype: Any, slot: str) -> Any:
        name = f"pivot_p{len(self.params) + 1}"
        self.params[name] = value
        return exp.Placeholder(this=name)

    def visit_SQLQueryResult(self, op: Any, *, query: str, schema: Any, source: Any) -> Any:
        result = super().visit_SQLQueryResult(op, query=query, schema=schema, source=source)
        values = (_dataset_binds.get() or {}).get(query)
        if values:
            for placeholder in result.find_all(exp.Placeholder):
                field = placeholder.name
                key = query, field
                name = self._dataset_names.setdefault(key, f"pivot_dataset_{len(self._dataset_names) + 1}")
                self.params[name] = values[field]
                placeholder.set("this", name)
        if isinstance(result.this, (exp.Select, exp.SetOperation)) and not result.this.find(exp.With):
            result.this.meta["pivot_opaque_base"] = query
        return result


def _share_base_queries(query: Any, modes: Mapping[str, OracleCteMode]) -> None:
    """Give repeated opaque relations one definition before the planner's CTEs."""
    occurrences: dict[str, list[Any]] = {}
    for subquery in query.find_all(exp.Subquery):
        key = subquery.this.meta.get("pivot_opaque_base")
        if key is not None:
            occurrences.setdefault(key, []).append(subquery)
    existing = query.args.get("with_")
    identifiers = {node.name.casefold() for node in query.find_all(exp.Identifier)}
    bases = []
    counter = 0
    for raw_sql, copies in occurrences.items():
        if len(copies) < 2:
            continue
        while True:
            counter += 1
            name = f"pivot_base_{counter}"
            if name not in identifiers:
                break
        alias = exp.to_identifier(name, quoted=True)
        body = copies[0].this.copy()
        mode = modes.get(raw_sql, "auto")
        if mode != "auto":
            if not isinstance(body, exp.Select) or body.args.get("hint") is not None:
                body = exp.select("*").from_(exp.Subquery(this=body))
            body.set("hint", exp.Hint(expressions=[exp.Var(this=mode.upper())]))
        bases.append(exp.CTE(this=body, alias=exp.TableAlias(this=alias.copy())))
        for subquery in copies:
            subquery.replace(exp.Table(this=alias.copy(), alias=subquery.args.get("alias")))
    if bases:
        if existing is None:
            query.set("with_", exp.With(expressions=bases))
        else:
            existing.set("expressions", [*bases, *existing.expressions])


def compile_statement(expr: Any) -> tuple[str, dict[str, Any]]:
    compiler = _Compiler()
    # Ibis can reuse a SQLGlot subtree under several parents. A copy gives each
    # occurrence its own parent before we replace repeated subqueries.
    query = compiler.to_sqlglot(expr)
    if expr.op().find(ops.SQLQueryResult):
        query = query.copy()
        _share_base_queries(query, _cte_modes.get() or {})
    used = {node.name for node in query.find_all(exp.Placeholder)}
    if len(used) > 65_535:
        raise ValueError("Oracle statement exceeds the bind variable limit")
    return query.sql(dialect="oracle"), {key: value for key, value in compiler.params.items() if key in used}
