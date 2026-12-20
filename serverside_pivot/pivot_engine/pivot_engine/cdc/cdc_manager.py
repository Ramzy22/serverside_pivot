import asyncio
import logging
import time
from typing import AsyncGenerator, Any, Dict, List, Optional, Union
import ibis
from pivot_engine.streaming.streaming_processor import IncrementalMaterializedViewManager
from pivot_engine.cdc.database_change_detector import TableSnapshot, PollingCDCProvider, PushCDCProvider, CDCProvider
from pivot_engine.cdc.models import Change
from pivot_engine.core.connection import exclusive


class CDCProcessingError(RuntimeError):
    """A registered CDC consumer failed after the event reached routing."""


class PivotCDCManager:
    def __init__(self, database, change_stream: Optional[AsyncGenerator[Change, None]] = None):
        """
        Initialize CDC Manager.
        
        Args:
            database: An Ibis connection object
            change_stream: Optional stream of changes for testing or external source
        """
        self.database = database
        self.change_stream = change_stream
        self.checkpoints = {}
        self.running = False
        self.change_processors = []
        self.materialized_view_managers = {}
        self.change_consumers = {}
        
        # Default to polling provider
        self.provider: CDCProvider = PollingCDCProvider(database)
        self.provider_type = "polling"

    def use_push_provider(self):
        """Switch to Push-based CDC provider"""
        self.provider = PushCDCProvider()
        self.provider_type = "push"
        print("Switched to Push-based CDC provider")

    async def push_change(self, table_name: str, change: Change):
        """Push a change into the system (only works if Push provider is active)"""
        if isinstance(self.provider, PushCDCProvider):
            await self.provider.push_change(table_name, change)
        else:
            print(f"Warning: Cannot push change, current provider is {self.provider_type}")

    async def setup_cdc(self, table_name: str, stream_override=None):
        """Set up CDC for a specific table"""
        # Create a changes tracking table if it doesn't exist
        changes_table_name = f"{table_name}_changes_tracking"
        
        # Define the schema for the tracking table using Ibis types
        schema = ibis.schema([
            ('id', 'int64'),
            ('operation', 'string'),
            ('timestamp', 'timestamp'),
            ('processed', 'boolean')
        ])
        
        try:
            with exclusive(self.database):
                if changes_table_name not in self.database.list_tables():
                    self.database.create_table(changes_table_name, schema)
        except Exception as e:  # nosec B110
            # Some backends might raise if table exists or permission issues
            pass

        # Initialize checkpoint data
        self.checkpoints[table_name] = {
            'setup_time': asyncio.get_event_loop().time(),
            'last_processed': 0,
            'active': True,
            'tracking_table': changes_table_name
        }
        
        # Start provider for this table
        await self.provider.start_tracking_table(table_name)
        
        # If an override stream is provided (e.g. for testing), we can use it?
        # The original code returned self from this method, let's keep that API.
        return self

    def register_materialized_view_manager(self, table_name: str, manager: IncrementalMaterializedViewManager):
        """Register a typed materialized-view CDC consumer.

        The historic ``process_incremental_change`` callback had no complete
        source images or reversible extrema state. It is deliberately not a
        supported registration path.
        """
        if not (
            callable(getattr(type(manager), "process_change", None))
            and callable(getattr(type(manager), "invalidate_table", None))
        ):
            raise TypeError(
                "CDC materialized views must implement process_change and invalidate_table."
            )
        self.materialized_view_managers.setdefault(table_name, []).append(manager)
        self.register_change_consumer(table_name, manager)

    def register_change_consumer(self, table_name: str, consumer) -> None:
        """Register a consumer with explicit exact/invalidation operations."""
        self.change_consumers.setdefault(table_name, []).append(consumer)

    def _record_consumer_failure(self, table_name: str, exc: Exception) -> None:
        checkpoint = self.checkpoints.setdefault(table_name, {})
        checkpoint["last_error"] = "cdc_consumer_failed"
        logging.getLogger(__name__).error(
            "CDC consumer failed table=%s code=cdc_consumer_failed type=%s",
            table_name,
            type(exc).__name__,
        )

    async def _route_change(self, change: Change) -> None:
        for consumer in tuple(self.change_consumers.get(change.table, ())):
            try:
                if change.is_invalidating():
                    await consumer.invalidate_table(
                        change.table,
                        change.invalidation_reason or "incomplete_change",
                    )
                else:
                    await consumer.process_change(change)
            except Exception as exc:
                self._record_consumer_failure(change.table, exc)
                raise CDCProcessingError("cdc_consumer_failed") from exc

    def register_change_processor(self, processor_func):
        """Register a function to process changes"""
        self.change_processors.append(processor_func)

    async def track_changes(self, table_name: str):
        """Track and process data changes in real-time"""
        if not self.running:
            self.running = True

        stream_source = self.change_stream if self.change_stream else self.provider.get_change_stream(table_name)

        async for change in stream_source:
            if not self.running:
                break
                
            if self.checkpoints.get(table_name, {}).get('active', False):
                await self._process_change(change)
                await self._update_affected_cache_keys(change)
                for processor in self.change_processors:
                    try:
                        await processor(change)
                    except Exception as e:
                        print(f"Error in change processor: {e}")

    async def _process_change(self, change: Change):
        """Process individual changes and update pivot structures"""
        if self.change_consumers.get(change.table):
            await self._route_change(change)

    async def _update_affected_cache_keys(self, change: Change):
        """Update affected cache keys by identifying and invalidating specific cached queries"""
        if hasattr(self.database, 'cache') and self.database.cache:
            cache = self.database.cache
            # The cache object must implement _find_and_invalidate_affected_cache_keys
            if hasattr(cache, '_find_and_invalidate_affected_cache_keys'):
                await cache._find_and_invalidate_affected_cache_keys(change.table)
            else:
                # Fallback to clearing table cache if granular invalidation is not supported
                if hasattr(cache, 'clear_table_cache'):
                    if asyncio.iscoroutinefunction(cache.clear_table_cache):
                        await cache.clear_table_cache(change.table)
                    else:
                        cache.clear_table_cache(change.table)

    def stop_tracking(self):
        """Stop the CDC tracking"""
        self.running = False
        if self.provider:
            # We would need to stop all tracked tables on provider, but provider API is per-table
            # For now, just setting running=False stops the loop in track_changes
            pass

    def get_cdc_status(self, table_name: str) -> Dict[str, Any]:
        """Get the status of CDC for a specific table"""
        return self.checkpoints.get(table_name, {})
