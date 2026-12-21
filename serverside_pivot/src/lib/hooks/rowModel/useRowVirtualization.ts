import { useVirtualizer } from '@tanstack/react-virtual';
import { useEffect, useLayoutEffect, useRef, useState, useCallback } from 'react';
import { useRowCache } from '../useRowCache';
import type { PivotRuntimeRow } from '../../runtime/runtimeDomains';
import type { ResolvedRowOptions, InflightViewport, QueuedViewport, RowWindow } from './options';
import { getServerSideRowOverscan, VIEWPORT_BLOCK_STALE_MS } from './shared';

export function useRowVirtualization(
    options: ResolvedRowOptions,
) {
    const {
        parentRef, serverSide, rowCount, rowHeight, data, dataOffset, dataVersion, dataStateEpoch, blockSize,
        maxBlocksInCache, rowOverscan, estimateRowHeight, cacheKey, excludeGrandTotal, stateEpoch,
        abortGeneration, structuralInFlight, stateEpochRef, structuralPendingVersionRef, pendingExpansionRef,
        requestVersionRef: externalRequestVersionRef, colStart, colEnd, rowOverlayRef
    } = options;
    // 1. Initialize Cache
    const {
        setCurrentEpoch,
        getRow,
        setBlockLoading,
        setBlockLoaded,
        getBlock,
        clearCache,
        invalidateFromBlock,
        softInvalidateFromBlock,
        softInvalidateRange,
        patchRowsByKey,
        pruneToRange,
        setPinnedRange,
        cacheVersion,
        blockStructureVersion,
        getLoadedBlocks
    } = useRowCache({ blockSize, maxBlocks: maxBlocksInCache, rowOverlayRef });

    // Request Version Tracking
    const internalRequestVersionRef = useRef(0);
    const requestVersionRef = externalRequestVersionRef || internalRequestVersionRef;
    const hasPendingStructuralTransition = useCallback(() => Boolean(
        structuralInFlight
        || (structuralPendingVersionRef && structuralPendingVersionRef.current)
        || (pendingExpansionRef && pendingExpansionRef.current)
        || (stateEpochRef && Number.isFinite(Number(stateEpochRef.current)) && stateEpochRef.current !== stateEpoch)
    ), [structuralInFlight, structuralPendingVersionRef, pendingExpansionRef, stateEpochRef, stateEpoch]);

    const inflightRequestRef = useRef<InflightViewport | null>(null);
    const pendingViewportRef = useRef<RowWindow | null>(null);
    const viewportAbortControllerRef = useRef<AbortController | null>(
        typeof AbortController !== 'undefined' ? new AbortController() : null
    );

    const isMountedRef = useRef(true);
    const [grandTotalRow, setGrandTotalRow] = useState<PivotRuntimeRow | null>(null);
    useEffect(() => {
        if (!excludeGrandTotal) {
            setGrandTotalRow(null);
        }
    }, [excludeGrandTotal]);
    // Incremented whenever inflight is cleared so the viewport effect re-runs
    // even when virtualRows hasn't changed (e.g. after a stale/dropped response).
    const [inflightClearedAt, setInflightClearedAt] = useState(0);
    // Track what col range was requested so the data-sync effect can stamp blocks correctly
    // without needing dataColStart/dataColEnd as props (which would cascade on every response).
    const lastRequestedColStartRef = useRef<number | null>(null);
    const lastRequestedColEndRef = useRef<number | null>(null);
    const queuedViewportRef = useRef<QueuedViewport | null>(null);
    const viewportFlushTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
    const viewportRetryTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
    const lastViewportDispatchAtRef = useRef(0);
    const lastViewportAnchorRowRef = useRef<number | null>(null);
    const lastObservedScrollTopRef = useRef(0);
    const lastFastScrollDispatchRef = useRef({ startBlock: -1, endBlock: -1, dispatchedAt: 0 });
    const lastImmediateViewportRef = useRef<{ startBlock: number; endBlock: number; colStart: number | null; colEnd: number | null; dispatchedAt: number }>({
        startBlock: -1,
        endBlock: -1,
        colStart: null,
        colEnd: null,
        dispatchedAt: 0,
    });

    const lastHandledColumnRangeUrgencyRef = useRef(0);
    // Throttle pruneToRange: only run when the viewport block range shifts by ≥1 block.
    const lastPrunedRangeRef = useRef({ startBlock: -1, endBlock: -1 });
    const lifecycleResetRef = useRef<{
        initialized: boolean;
        serverSide: boolean;
        stateEpoch: number | null;
        cacheKey: string | null;
        blockSize: number;
        abortGeneration: number | null;
    }>({
        initialized: false,
        serverSide: false,
        stateEpoch: null,
        cacheKey: null,
        blockSize,
        abortGeneration: null,
    });

    const resetViewportRequestState = useCallback(({
        resetColumnWindow = false,
        abort = false,
        urgencyToken = 0,
    } = {}) => {
        inflightRequestRef.current = null;
        pendingViewportRef.current = null;
        queuedViewportRef.current = null;
        if (resetColumnWindow) {
            lastRequestedColStartRef.current = null;
            lastRequestedColEndRef.current = null;
        }
        lastViewportDispatchAtRef.current = 0;
        lastViewportAnchorRowRef.current = null;
        lastObservedScrollTopRef.current = parentRef.current ? parentRef.current.scrollTop : 0;
        lastFastScrollDispatchRef.current = { startBlock: -1, endBlock: -1, dispatchedAt: 0 };
        lastImmediateViewportRef.current = {
            startBlock: -1,
            endBlock: -1,
            colStart: null,
            colEnd: null,
            dispatchedAt: 0,
        };
        lastHandledColumnRangeUrgencyRef.current = urgencyToken;
        lastPrunedRangeRef.current = { startBlock: -1, endBlock: -1 };
        if (viewportFlushTimerRef.current) {
            clearTimeout(viewportFlushTimerRef.current);
            viewportFlushTimerRef.current = null;
        }
        if (viewportRetryTimerRef.current) {
            clearTimeout(viewportRetryTimerRef.current);
            viewportRetryTimerRef.current = null;
        }
        if (abort && viewportAbortControllerRef.current) {
            viewportAbortControllerRef.current.abort();
            viewportAbortControllerRef.current = new AbortController();
        }
    }, [parentRef]);

    const scheduleViewportRetry = useCallback((delayMs: number) => {
        if (viewportRetryTimerRef.current) {
            clearTimeout(viewportRetryTimerRef.current);
        }
        viewportRetryTimerRef.current = setTimeout(() => {
            viewportRetryTimerRef.current = null;
            setInflightClearedAt(value => value + 1);
        }, Math.max(25, Math.floor(Number(delayMs) || 0)));
    }, []);

    const resolveRetentionBufferBlocks = useCallback((base = 2) => {
        const now = Date.now();
        const recentFastScroll = lastFastScrollDispatchRef.current.dispatchedAt > 0
            && (now - lastFastScrollDispatchRef.current.dispatchedAt) < 650;

        const hasFreshInflight = inflightRequestRef.current
            && (now - inflightRequestRef.current.timestamp) < VIEWPORT_BLOCK_STALE_MS;
        return recentFastScroll || hasFreshInflight ? Math.max(base, 8) : base;
    }, []);

    useEffect(() => {
        isMountedRef.current = true;
        return () => {
            isMountedRef.current = false;
        };
    }, []);

    // 2. Initialize Virtualizer
    // Hold the virtualizer rowCount synchronized with the cached blocks across the single
    // render pass before useLayoutEffect writes incoming response rows into useRowCache.
    // Without this, shrinking rowCount on collapse unmounts rows below the collapsed parent
    // for 1 render before setBlockLoaded runs, breaking FLIP continuity and causing flicker.
    const incomingDataSyncKey = serverSide && data
        ? `${dataStateEpoch ?? stateEpoch}:${dataVersion}:${dataOffset}:${data.length}:${rowCount ?? ''}`
        : null;
    const [syncedRowCount, setSyncedRowCount] = useState(rowCount);
    const lastSyncedDataKeyRef = useRef(incomingDataSyncKey);
    const hasUnsyncedIncomingData = Boolean(
        serverSide
        && incomingDataSyncKey !== null
        && incomingDataSyncKey !== lastSyncedDataKeyRef.current
        && Number.isFinite(Number(syncedRowCount))
        && Number(syncedRowCount) > 0
    );
    const effectiveVirtualizerRowCount = serverSide
        ? ((hasUnsyncedIncomingData ? syncedRowCount : rowCount) || 0)
        : (data ? data.length : 0);

    const rowVirtualizer = useVirtualizer({
        count: effectiveVirtualizerRowCount,
        getScrollElement: () => parentRef.current,
        estimateSize: estimateRowHeight || (() => rowHeight),
        overscan: serverSide
            ? (
                rowOverscan !== null
                && rowOverscan !== undefined
                && Number.isFinite(Number(rowOverscan))
                    ? Math.max(0, Math.floor(Number(rowOverscan)))
                    : getServerSideRowOverscan(effectiveVirtualizerRowCount)
            )
            : 12
    });

    const virtualRows = rowVirtualizer.getVirtualItems();

    // Force a synchronous re-measure after mount so the virtualizer gets the real
    // container height before the first paint. Without this, getScrollElement() returns
    // null on the first render pass (refs commit after render), leaving the virtualizer
    // with height=0 and rendering only overscan rows — causing the top and last rows
    // to be invisible until the user first interacts.
    useLayoutEffect(() => {
        rowVirtualizer.measure();
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, []);

    // Re-measure when server-side row count changes from bootstrap/initial load.
    // This prevents an initial 0-count measurement from leaving the first/last
    // rows out of the visible range until user interaction triggers another pass.
    useLayoutEffect(() => {
        if (!serverSide) return;
        rowVirtualizer.measure();
    }, [serverSide, effectiveVirtualizerRowCount, rowHeight, rowVirtualizer]);

    const previousLifecycle = lifecycleResetRef.current;
    const cacheKeyChangedThisRender = Boolean(
        serverSide
        && (
            !previousLifecycle.initialized
            || !previousLifecycle.serverSide
            || previousLifecycle.cacheKey !== cacheKey
            || previousLifecycle.blockSize !== blockSize
        )
    );
    return {
        setCurrentEpoch, getRow, setBlockLoading, setBlockLoaded, getBlock, clearCache,
        invalidateFromBlock, softInvalidateFromBlock, softInvalidateRange, patchRowsByKey, pruneToRange,
        setPinnedRange, cacheVersion, blockStructureVersion, getLoadedBlocks, requestVersionRef,
        hasPendingStructuralTransition, inflightRequestRef, pendingViewportRef,
        viewportAbortControllerRef, isMountedRef, grandTotalRow, setGrandTotalRow, inflightClearedAt,
        setInflightClearedAt, lastRequestedColStartRef, lastRequestedColEndRef, queuedViewportRef,
        viewportFlushTimerRef, viewportRetryTimerRef, lastViewportDispatchAtRef, lastViewportAnchorRowRef,
        lastObservedScrollTopRef, lastFastScrollDispatchRef, lastImmediateViewportRef,
        lastHandledColumnRangeUrgencyRef, lastPrunedRangeRef, lifecycleResetRef,
        resetViewportRequestState, scheduleViewportRetry, resolveRetentionBufferBlocks,
        incomingDataSyncKey, setSyncedRowCount, lastSyncedDataKeyRef, rowVirtualizer, virtualRows,
        cacheKeyChangedThisRender,
    };
}
