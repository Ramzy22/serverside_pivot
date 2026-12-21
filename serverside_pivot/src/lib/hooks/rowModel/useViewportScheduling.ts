import { useEffect } from 'react';
import type { useRowVirtualization } from './useRowVirtualization';
import type { useViewportDispatch } from './useViewportDispatch';
import type { useViewportQueue } from './useViewportQueue';
import type { ResolvedRowOptions } from './options';
import {
    columnWindowCovers, blockMatchesColumnWindow, getUrgentJumpRowOverscan, VIEWPORT_BLOCK_STALE_MS,
    VIEWPORT_FAST_SCROLL_DEBOUNCE_MS, VIEWPORT_FAST_COLUMN_DEBOUNCE_MS,
} from './shared';

export function useViewportScheduling(
    options: ResolvedRowOptions,
    virtualization: ReturnType<typeof useRowVirtualization>,
    dispatch: ReturnType<typeof useViewportDispatch>,
    queue: ReturnType<typeof useViewportQueue>,
) {
    const {
        parentRef, serverSide, rowCount, rowHeight, setProps, blockSize, stateEpoch, abortGeneration,
        structuralInFlight, colStart, colEnd, columnRangeUrgencyToken
    } = options;
    const {
        getBlock, clearCache, pruneToRange, setPinnedRange, blockStructureVersion,
        hasPendingStructuralTransition, inflightRequestRef, pendingViewportRef, viewportAbortControllerRef,
        inflightClearedAt, lastRequestedColStartRef, lastRequestedColEndRef, queuedViewportRef,
        viewportFlushTimerRef, viewportRetryTimerRef, lastObservedScrollTopRef, lastFastScrollDispatchRef,
        lastImmediateViewportRef, lastHandledColumnRangeUrgencyRef, lastPrunedRangeRef,
        resolveRetentionBufferBlocks, virtualRows, cacheKeyChangedThisRender
    } = virtualization;
    const { collectBlocksNeeded, requestViewport } = dispatch;
    const { enqueueViewportRequest } = queue;
    const viewportSchedulingEnabled = true;

    useEffect(() => {
        if (!viewportSchedulingEnabled || !serverSide || !parentRef.current) return;

        const scrollEl = parentRef.current;
        lastObservedScrollTopRef.current = scrollEl.scrollTop;

        const handleScroll = () => {
            if (hasPendingStructuralTransition() || cacheKeyChangedThisRender) {
                lastObservedScrollTopRef.current = scrollEl.scrollTop;
                return;
            }

            const nextScrollTop = scrollEl.scrollTop;
            const scrollDelta = Math.abs(nextScrollTop - lastObservedScrollTopRef.current);
            lastObservedScrollTopRef.current = nextScrollTop;

            const bigJumpThreshold = rowHeight * blockSize * 4;
            if (scrollDelta < bigJumpThreshold) return;

            const estimatedFirstRow = Math.max(0, Math.floor(nextScrollTop / Math.max(rowHeight, 1)));
            const estimatedVisibleRows = Math.max(1, Math.ceil(scrollEl.clientHeight / Math.max(rowHeight, 1)));
            const urgentJumpOverscanRows = getUrgentJumpRowOverscan(estimatedVisibleRows);
            const estimatedLastRow = Math.max(
                estimatedFirstRow,
                Math.min(
                    Math.max((rowCount || 0) - 1, estimatedFirstRow),
                    estimatedFirstRow + estimatedVisibleRows + urgentJumpOverscanRows
                )
            );

            const { startBlock, endBlock, blocksNeeded } = collectBlocksNeeded(estimatedFirstRow, estimatedLastRow);
            if (blocksNeeded.length === 0) return;

            const previousFastDispatch = lastFastScrollDispatchRef.current;
            const now = Date.now();
            if (
                previousFastDispatch.startBlock === startBlock
                && previousFastDispatch.endBlock === endBlock
                && (now - previousFastDispatch.dispatchedAt) < 180
            ) {
                return;
            }

            lastFastScrollDispatchRef.current = {
                startBlock,
                endBlock,
                dispatchedAt: now,
            };

            enqueueViewportRequest(estimatedFirstRow, estimatedLastRow, blocksNeeded, {
                immediate: false,
                replace: true,
                debounceMs: VIEWPORT_FAST_SCROLL_DEBOUNCE_MS,
            });
        };

        scrollEl.addEventListener('scroll', handleScroll, { passive: true });
        return () => {
            scrollEl.removeEventListener('scroll', handleScroll);
        };
    }, [
        viewportSchedulingEnabled,
        serverSide,
        parentRef,
        structuralInFlight,
        cacheKeyChangedThisRender,
        rowHeight,
        blockSize,
        rowCount,
        collectBlocksNeeded,
        enqueueViewportRequest,
    ]);

    useEffect(() => {
        if (!viewportSchedulingEnabled || !serverSide || !setProps || virtualRows.length === 0) return;

        const firstRow = virtualRows[0].index;
        const lastRow = virtualRows[virtualRows.length - 1].index;
        const retentionBufferBlocks = resolveRetentionBufferBlocks(2);
        const { startBlock, endBlock, blocksNeeded } = collectBlocksNeeded(firstRow, lastRow);
        const previousRange = lastPrunedRangeRef.current;
        const blockJumpDistance = previousRange.startBlock >= 0
            ? Math.max(
                Math.abs(startBlock - previousRange.startBlock),
                Math.abs(endBlock - previousRange.endBlock)
            )
            : 0;

        const columnJumpDistance = (
            colStart !== null
            && colStart !== undefined
            && colEnd !== null
            && colEnd !== undefined
            && lastRequestedColStartRef.current !== null
            && lastRequestedColStartRef.current !== undefined
            && lastRequestedColEndRef.current !== null
            && lastRequestedColEndRef.current !== undefined
        )
            ? Math.max(
                Math.abs(colStart - lastRequestedColStartRef.current),
                Math.abs(colEnd - lastRequestedColEndRef.current)
            )
            : 0;

        const columnRangeUrgent = columnRangeUrgencyToken > lastHandledColumnRangeUrgencyRef.current;
        const shouldDispatchImmediately = blockJumpDistance >= 4 || columnJumpDistance >= 12 || columnRangeUrgent;
        const recentImmediateViewport = lastImmediateViewportRef.current;
        const recentViewportPendingOrInflight = Boolean(
            (queuedViewportRef.current
                && queuedViewportRef.current.stateEpoch === stateEpoch
                && queuedViewportRef.current.abortGeneration === abortGeneration
                && queuedViewportRef.current.overrideColStart === colStart
                && queuedViewportRef.current.overrideColEnd === colEnd)
            || (inflightRequestRef.current
                && inflightRequestRef.current.stateEpoch === stateEpoch
                && inflightRequestRef.current.abortGeneration === abortGeneration
                && columnWindowCovers(
                    inflightRequestRef.current.colStart,
                    inflightRequestRef.current.colEnd,
                    colStart,
                    colEnd
                ))
        );
        const matchesRecentImmediateViewport = (
            recentViewportPendingOrInflight
            && recentImmediateViewport.startBlock === startBlock
            && recentImmediateViewport.endBlock === endBlock
            && recentImmediateViewport.colStart === colStart
            && recentImmediateViewport.colEnd === colEnd
            && (Date.now() - recentImmediateViewport.dispatchedAt) < 180
        );

        setPinnedRange(startBlock, endBlock, retentionBufferBlocks + 1, stateEpoch);

        const lpr = lastPrunedRangeRef.current;
        if (startBlock !== lpr.startBlock || endBlock !== lpr.endBlock) {
            pruneToRange(startBlock, endBlock, retentionBufferBlocks, stateEpoch);
            lastPrunedRangeRef.current = { startBlock, endBlock };
        }

        if (hasPendingStructuralTransition() || cacheKeyChangedThisRender) {
            const existingPending = pendingViewportRef.current;
            pendingViewportRef.current = existingPending
                ? {
                    firstRow,
                    lastRow,
                    blocksNeeded: [...new Set([...(existingPending.blocksNeeded || []), ...blocksNeeded])].sort((left, right) => left - right),
                }
                : { firstRow, lastRow, blocksNeeded };
            return;
        }

        if (blocksNeeded.length > 0) {
            if (matchesRecentImmediateViewport) {
                if (columnRangeUrgent) {
                    lastHandledColumnRangeUrgencyRef.current = columnRangeUrgencyToken;
                }
                return;
            }

            const coalesceBlockJumpRequest = blockJumpDistance >= 4 && !columnRangeUrgent;
            const coalesceColumnJumpRequest = columnRangeUrgent || columnJumpDistance >= 12;
            const coalesceJumpRequest = coalesceBlockJumpRequest || coalesceColumnJumpRequest;
            enqueueViewportRequest(firstRow, lastRow, blocksNeeded, {
                immediate: shouldDispatchImmediately && !coalesceJumpRequest,
                replace: coalesceJumpRequest,
                debounceMs: coalesceColumnJumpRequest
                    ? VIEWPORT_FAST_COLUMN_DEBOUNCE_MS
                    : (coalesceBlockJumpRequest ? VIEWPORT_FAST_SCROLL_DEBOUNCE_MS : null),
            });
            if (columnRangeUrgent) {
                lastHandledColumnRangeUrgencyRef.current = columnRangeUrgencyToken;
            }
        } else {
            // The current visible range is already satisfied. Clear any deferred
            // target for this column window, but do not cancel a pending urgent
            // jump queued for a different column range before React commits its
            // new colStart/colEnd props.
            const queued = queuedViewportRef.current;
            const queuedForDifferentColumns = Boolean(
                queued
                && queued.stateEpoch === stateEpoch
                && queued.abortGeneration === abortGeneration
                && (queued.overrideColStart !== colStart || queued.overrideColEnd !== colEnd)
            );
            if (!queuedForDifferentColumns) {
                queuedViewportRef.current = null;
            }
            if (columnRangeUrgent) {
                lastHandledColumnRangeUrgencyRef.current = columnRangeUrgencyToken;
            }
        }
    }, [
        virtualRows,
        serverSide,
        setProps,
        pruneToRange,
        stateEpoch,
        structuralInFlight,
        inflightClearedAt,
        cacheKeyChangedThisRender,
        blockStructureVersion,
        collectBlocksNeeded,
        enqueueViewportRequest,
        resolveRetentionBufferBlocks,
        setPinnedRange,
        colStart,
        colEnd,
        columnRangeUrgencyToken,
    ]);

    useEffect(() => {
        if (!viewportSchedulingEnabled || !serverSide || hasPendingStructuralTransition() || cacheKeyChangedThisRender || !pendingViewportRef.current || virtualRows.length === 0) return;

        const pending = pendingViewportRef.current;
        pendingViewportRef.current = null;

        const retentionBufferBlocks = resolveRetentionBufferBlocks(2);
        const pendingColStart = pending.colStart !== undefined ? pending.colStart : colStart;
        const pendingColEnd = pending.colEnd !== undefined ? pending.colEnd : colEnd;
        const { startBlock, endBlock, blocksNeeded } = collectBlocksNeeded(
            pending.firstRow,
            pending.lastRow,
            inflightRequestRef.current,
            pendingColStart,
            pendingColEnd
        );

        setPinnedRange(startBlock, endBlock, retentionBufferBlocks + 1, stateEpoch);
        pruneToRange(startBlock, endBlock, retentionBufferBlocks, stateEpoch);

        if (blocksNeeded.length > 0) {
            enqueueViewportRequest(pending.firstRow, pending.lastRow, blocksNeeded, {
                immediate: true,
                overrideColStart: pendingColStart,
                overrideColEnd: pendingColEnd,
            });
        }
    }, [viewportSchedulingEnabled, serverSide, structuralInFlight, cacheKeyChangedThisRender, virtualRows, pruneToRange, stateEpoch, colStart, colEnd, collectBlocksNeeded, enqueueViewportRequest, resolveRetentionBufferBlocks, setPinnedRange, hasPendingStructuralTransition]);

    // 4. Check Viewport & Trigger Fetch (with Debounce)
    useEffect(() => {
        if (!serverSide || !setProps || virtualRows.length === 0 || viewportSchedulingEnabled) return;

        // Use a small timeout to debounce rapid scrolling/viewport changes
        const timer = setTimeout(() => {
            const firstRow = virtualRows[0].index;
            const lastRow = virtualRows[virtualRows.length - 1].index;

            // Identify missing blocks
            const blocksNeeded: number[] = [];
            const startBlock = Math.floor(firstRow / blockSize);
            const endBlock = Math.floor(lastRow / blockSize);
            const retentionBufferBlocks = resolveRetentionBufferBlocks(2);

            // Only prune when the visible block range actually shifts — avoids redundant
            // cache churn on every debounced pass while the viewport hasn't moved a full block.
            const lpr = lastPrunedRangeRef.current;
            if (startBlock !== lpr.startBlock || endBlock !== lpr.endBlock) {
                pruneToRange(startBlock, endBlock, retentionBufferBlocks, stateEpoch);
                lastPrunedRangeRef.current = { startBlock, endBlock };
            }

            const currentInflight = inflightRequestRef.current;
            for (let b = startBlock; b <= endBlock; b++) {
                const block = getBlock(b, stateEpoch);
                const isStale = block && block.status === 'loading' && (Date.now() - block.timestamp > VIEWPORT_BLOCK_STALE_MS);
                const isPartial = block && block.status === 'partial';
                // A loading block is "orphaned" when the current inflight no longer covers
                // it (e.g. user scrolled away to a different range). Re-request it so it
                // doesn't stay stuck for the full stale timeout.
                const blockStart = b * blockSize;
                const blockEnd = (b + 1) * blockSize - 1;
                const isOrphaned = block && block.status === 'loading' && !isStale && !(
                    currentInflight &&
                    currentInflight.abortGeneration === abortGeneration &&
                    currentInflight.stateEpoch === stateEpoch &&
                    currentInflight.start <= blockStart &&
                    currentInflight.end >= blockEnd
                );
                // Column window mismatch only matters for blocks that were already loaded
                // as a specific window. Full-data blocks remain valid for any narrower
                // window in the same epoch.
                const isColMismatch = block && block.status === 'loaded' && !blockMatchesColumnWindow(block, colStart, colEnd);
                const inflightColMismatch = block && block.status === 'loading' && currentInflight && !columnWindowCovers(
                    currentInflight.colStart,
                    currentInflight.colEnd,
                    colStart,
                    colEnd
                );
                if (!block || block.status === 'error' || isStale || isPartial || isOrphaned || isColMismatch || inflightColMismatch) {
                    blocksNeeded.push(b);
                }
            }

            if (hasPendingStructuralTransition() || cacheKeyChangedThisRender) {
                pendingViewportRef.current = { firstRow, lastRow };
                return;
            }

            // Prevent orphan ping-pong: when we're about to send a new request
            // covering only a subset of the viewport blocks, any loading block
            // outside that new inflight range would immediately become "orphaned"
            // on the very next viewport-effect tick, triggering another request
            // that orphans the first block, and so on forever.
            // Fix: extend blocksNeeded to absorb any loading blocks in the
            // viewport that the new inflight would leave uncovered.
            if (blocksNeeded.length > 0) {
                const newInflightMinBlock = Math.min(...blocksNeeded);
                const newInflightMaxBlock = Math.max(...blocksNeeded);
                for (let b = startBlock; b <= endBlock; b++) {
                    if (b >= newInflightMinBlock && b <= newInflightMaxBlock) continue;

                    const bBlock = getBlock(b, stateEpoch);
                    if (bBlock && bBlock.status === 'loading') {
                        blocksNeeded.push(b);
                    }
                }
                requestViewport(firstRow, lastRow, blocksNeeded);
            }
        }, 50);

        return () => clearTimeout(timer);

    }, [virtualRows, serverSide, getBlock, setProps, blockSize, pruneToRange, stateEpoch, structuralInFlight, requestViewport, inflightClearedAt, blockStructureVersion, colStart, colEnd, resolveRetentionBufferBlocks]);

    useEffect(() => {
        if (!serverSide || hasPendingStructuralTransition() || !pendingViewportRef.current || virtualRows.length === 0 || viewportSchedulingEnabled) return;

        const pending = pendingViewportRef.current;
        pendingViewportRef.current = null;
        const pendingColStart = pending.colStart !== undefined ? pending.colStart : colStart;
        const pendingColEnd = pending.colEnd !== undefined ? pending.colEnd : colEnd;
        const startBlock = Math.floor(pending.firstRow / blockSize);
        const endBlock = Math.floor(pending.lastRow / blockSize);
        const retentionBufferBlocks = resolveRetentionBufferBlocks(2);

        pruneToRange(startBlock, endBlock, retentionBufferBlocks, stateEpoch);

        const blocksNeeded: number[] = [];
        const currentInflight = inflightRequestRef.current;
        for (let b = startBlock; b <= endBlock; b++) {
            const block = getBlock(b, stateEpoch);
            const isStale = block && block.status === 'loading' && (Date.now() - block.timestamp > VIEWPORT_BLOCK_STALE_MS);
            const isPartial = block && block.status === 'partial';
            const blockStart = b * blockSize;
            const blockEnd = (b + 1) * blockSize - 1;
            const isOrphaned = block && block.status === 'loading' && !isStale && !(
                currentInflight &&
                currentInflight.abortGeneration === abortGeneration &&
                currentInflight.stateEpoch === stateEpoch &&
                currentInflight.start <= blockStart &&
                currentInflight.end >= blockEnd
            );

            const isColMismatch = block && block.status === 'loaded' && !blockMatchesColumnWindow(block, pendingColStart, pendingColEnd);
            const inflightColMismatch = block && block.status === 'loading' && currentInflight && !columnWindowCovers(
                currentInflight.colStart,
                currentInflight.colEnd,
                pendingColStart,
                pendingColEnd
            );
            if (!block || block.status === 'error' || isStale || isPartial || isOrphaned || isColMismatch || inflightColMismatch) {
                blocksNeeded.push(b);
            }
        }

        // Same orphan-extension as the main viewport effect.
        if (blocksNeeded.length > 0) {
            const newInflightMinBlock = Math.min(...blocksNeeded);
            const newInflightMaxBlock = Math.max(...blocksNeeded);
            for (let b = startBlock; b <= endBlock; b++) {
                if (b >= newInflightMinBlock && b <= newInflightMaxBlock) continue;

                const bBlock = getBlock(b, stateEpoch);
                if (bBlock && bBlock.status === 'loading') {
                    blocksNeeded.push(b);
                }
            }
            requestViewport(pending.firstRow, pending.lastRow, blocksNeeded, pendingColStart, pendingColEnd);
        }
    }, [serverSide, structuralInFlight, viewportSchedulingEnabled, hasPendingStructuralTransition, virtualRows, blockSize, getBlock, pruneToRange, requestViewport, stateEpoch, colStart, colEnd, abortGeneration, resolveRetentionBufferBlocks]);

    // 5. Cleanup Effect
    useEffect(() => {
        if (!viewportAbortControllerRef.current || viewportAbortControllerRef.current.signal.aborted) {
            viewportAbortControllerRef.current = typeof AbortController !== 'undefined' ? new AbortController() : null;
        }
        return () => {
            // Clear cache when hook unmounts to prevent memory leaks
            if (clearCache) clearCache();
            inflightRequestRef.current = null;
            pendingViewportRef.current = null;
            queuedViewportRef.current = null;
            if (viewportFlushTimerRef.current) {
                clearTimeout(viewportFlushTimerRef.current);
                viewportFlushTimerRef.current = null;
            }
            if (viewportRetryTimerRef.current) {
                clearTimeout(viewportRetryTimerRef.current);
                viewportRetryTimerRef.current = null;
            }
            if (viewportAbortControllerRef.current) {
                viewportAbortControllerRef.current.abort();
            }
        };
    }, [clearCache]);
}
