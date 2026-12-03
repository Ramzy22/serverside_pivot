"""Bind literals introduced by the pivot planner, leaving the input relation opaque."""

from contextlib import contextmanager
from contextvars import ContextVar
from decimal import Decimal
from typing import Any, Iterator

import ibis
import ibis.expr.datatypes as dt
import ibis.expr.operations as ops
from ibis.backends.sql.compilers.oracle import OracleCompiler
from sqlglot import exp

binding: ContextVar[bool] = ContextVar("pivot_bind_oracle_values", default=False)


@contextmanager
def bind_values(enabled: bool) -> Iterator[None]:
    token = binding.set(enabled)
    try:
        yield
    finally:
        binding.reset(token)


class OracleBind(ops.Scalar):  # type: ignore[misc]  # Ibis does not ship type information.
    shape = ops.Literal.shape
    value: Any
    dtype: dt.DataType
    slot: str


def literal(value: Any, dtype: Any = None, *, slot: str = "") -> Any:
    if dtype is None and isinstance(value, Decimal) and value.is_finite():
        exp = value.as_tuple().exponent
        scale = -exp if isinstance(exp, int) and exp < 0 else 0
        if max(len(value.as_tuple().digits), scale) <= 38:
            dtype = dt.Decimal(38, scale)
    expr = ibis.literal(value, type=dtype)
    op = expr.op()
    if binding.get() and value is not None and (op.dtype.is_string() or op.dtype.is_numeric()):
        return OracleBind(value=op.value, dtype=op.dtype, slot=slot).to_expr()
    return expr


def membership(column: Any, values: list[Any], *, negate: bool = False, slot: str = "", dtype: Any = None) -> Any:
    if not binding.get():
        if dtype is not None:
            values = [ibis.literal(v, type=dtype) for v in values]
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

    def visit_OracleBind(self, op: Any, *, value: Any, dtype: Any, slot: str) -> Any:
        name = f"pivot_p{len(self.params) + 1}"
        self.params[name] = value
        return exp.Placeholder(this=name)

    def visit_SQLQueryResult(self, op: Any, *, query: str, schema: Any, source: Any) -> Any:
        result = super().visit_SQLQueryResult(op, query=query, schema=schema, source=source)
        if isinstance(result.this, exp.Select) and not result.this.find(exp.With):
            result.this.meta["pivot_opaque_base"] = query
        return result


def _share_base_queries(query: Any) -> None:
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
    for copies in occurrences.values():
        if len(copies) < 2:
            continue
        while True:
            counter += 1
            name = f"pivot_base_{counter}"
            if name not in identifiers:
                break
        alias = exp.to_identifier(name, quoted=True)
        bases.append(exp.CTE(this=copies[0].this.copy(), alias=exp.TableAlias(this=alias.copy())))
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
        _share_base_queries(query)
    used = {node.name for node in query.find_all(exp.Placeholder)}
    return query.sql(dialect="oracle"), {key: value for key, value in compiler.params.items() if key in used}
