"""Controller services required by the database mutation executor."""

from __future__ import annotations

from contextlib import AbstractContextManager
from typing import Any, Protocol

from ..backends.capabilities import BackendCapabilities


class MutationController(Protocol):
    """Provide live backend resources, scoped reads and cache invalidation."""

    @property
    def con(self) -> Any: ...

    @property
    def backend_capabilities(self) -> BackendCapabilities: ...

    def mutation_transaction(self) -> AbstractContextManager[Any]:
        """Keep the transaction on the worker thread performing the writes."""
        ...

    def get_table_columns(self, table_name: str) -> list[str]: ...

    def get_table_column_dtype(self, table_name: str, column_name: str) -> Any: ...

    def count_matching_rows(self, table_name: str, key_columns: dict[str, Any]) -> int: ...

    def fetch_matching_rows(
        self,
        table_name: str,
        key_columns: dict[str, Any],
        table_columns: list[str] | None = None,
    ) -> list[dict[str, Any]]: ...

    def invalidate_mutation_caches(
        self, table_name: str | None = None, structural: bool = False
    ) -> None:
        """Invalidate affected caches after a successful write releases the connection."""
        ...
