"""Per-read viewport inputs and materialization decisions. Caches stay on the adapter."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional, Union

from .column_layout import PivotColumnIdentity
from .security import User
from .transport.contracts import TanStackRequest
from .types.pivot_spec import PivotSpec

Expansion = Optional[Union[list[list[str]], bool]]
ColumnMembers = tuple[tuple[Any, ...], ...]


def hierarchy_paths(expansion: Expansion, order: str) -> list[list[str]]:
    """Tabular footers require every descendant, even with collapse overrides."""
    if expansion is True or order == "after":
        return [["__ALL__"]]
    return expansion or []


@dataclass(frozen=True)
class ViewportRead:
    request: TanStackRequest
    start_row: int
    end_row: int
    expanded_paths: Expansion
    user: Optional[User]
    row_scope: Any
    col_start: int
    col_end: Optional[int]
    needs_col_schema: bool
    include_grand_total: bool
    requested_center_ids: Optional[list[str]]
    allow_prefetch: bool
    profiling: bool
    cache_key: str
    started_at: float
    cache_ms: Optional[float]


@dataclass(frozen=True)
class ViewportLayout:
    spec: PivotSpec
    center_ids: Optional[list[str]] = None
    columns: Optional[dict[str, PivotColumnIdentity]] = None
    pinned: list[str] = field(default_factory=list)
    revision: Optional[str] = None
