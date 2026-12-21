import type { ServerSideRowModelOptions } from './rowModel/options';
import { useRowVirtualization } from './rowModel/useRowVirtualization';
import { useRowSynchronization } from './rowModel/useRowSynchronization';
import { useViewportDispatch } from './rowModel/useViewportDispatch';
import { useViewportQueue } from './rowModel/useViewportQueue';
import { useViewportScheduling } from './rowModel/useViewportScheduling';
import { useRenderedRows } from './rowModel/useRenderedRows';

/**
 * Hook to manage server-side virtualization with caching.
 */
export const useServerSideRowModel = ({
    parentRef,
    serverSide,
    rowCount,
    rowHeight,
    data, // The window of data received from backend
    dataOffset = 0, // The starting index of that window
    dataVersion = 0, // Data version from backend to prevent stale updates
    dataStateEpoch = null, // State epoch echoed by the backend for this data window
    setProps,
    blockSize = 48,
    maxBlocksInCache = 500,
    blockLoadDebounceMs = null,
    rowOverscan = null,
    prefetchColumns = null,
    estimateRowHeight,
    keyMapper, // function to get a key from a row, if needed
    cacheKey,
    excludeGrandTotal = false,
    immersiveMode = false,
    stateEpoch = 0,
    sessionId = 'anonymous',
    clientInstance = 'default',
    tableName = null,
    abortGeneration = 0,
    structuralInFlight = false,
    stateEpochRef = null,
    structuralPendingVersionRef = null,
    pendingExpansionRef = null,
    requestVersionRef = null,
    colStart = null,
    colEnd = null,
    responseColStart = null,
    responseColEnd = null,
    needsColSchema = false,
    columnRangeUrgencyToken = 0,
    onViewportRequest = null,
    layoutMode = 'hierarchy',
    showSubtotals = true,
    layoutRequestFields = null,
    rowOverlayRef = null,
}: ServerSideRowModelOptions) => {
    const options = {
        parentRef, serverSide, rowCount, rowHeight, data, dataOffset, dataVersion, dataStateEpoch, setProps,
        blockSize, maxBlocksInCache, blockLoadDebounceMs, rowOverscan, prefetchColumns, estimateRowHeight,
        keyMapper, cacheKey, excludeGrandTotal, immersiveMode, stateEpoch, sessionId, clientInstance,
        tableName, abortGeneration, structuralInFlight, stateEpochRef, structuralPendingVersionRef,
        pendingExpansionRef, requestVersionRef, colStart, colEnd, responseColStart, responseColEnd,
        needsColSchema, columnRangeUrgencyToken, onViewportRequest, layoutMode, showSubtotals,
        layoutRequestFields, rowOverlayRef,
    };
    const virtualization = useRowVirtualization(options);
    useRowSynchronization(options, virtualization);
    const dispatch = useViewportDispatch(options, virtualization);
    const queue = useViewportQueue(options, virtualization, dispatch);
    useViewportScheduling(options, virtualization, dispatch, queue);
    const rows = useRenderedRows(options, virtualization, queue);

    return {
        rowVirtualizer: virtualization.rowVirtualizer,
        getRow: rows.getRowInEpoch,
        clearCache: virtualization.clearCache,
        invalidateFromBlock: rows.invalidateFromCurrentEpoch,
        softInvalidateFromBlock: rows.softInvalidateFromCurrentEpoch,
        patchRowsByKey: rows.patchRowsInCurrentEpoch,
        grandTotalRow: virtualization.grandTotalRow,
        loadedRows: rows.loadedRows,
        renderedData: rows.renderedDataInfo.data,
        renderedOffset: rows.renderedDataInfo.offset,
        requestUrgentColumnViewport: queue.requestUrgentColumnViewport,
        requestVisibleViewportRefresh: queue.requestVisibleViewportRefresh,
        refreshLoadedRows: rows.refreshLoadedRows,
    };
};
