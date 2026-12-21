import { useCallback } from 'react';
import type { useRowVirtualization } from './useRowVirtualization';
import type { useViewportDispatch } from './useViewportDispatch';
import type { ResolvedRowOptions } from './options';
import { getUrgentJumpRowOverscan, VIEWPORT_FAST_COLUMN_DEBOUNCE_MS } from './shared';

export interface ViewportRefreshOptions {
    retry?: {
        windowSeq: number;
        stateEpoch: number;
        clientInstance: string;
        requestId?: string;
    };
}

export function useViewportQueue(
    options: ResolvedRowOptions,
    virtualization: ReturnType<typeof useRowVirtualization>,
    dispatch: ReturnType<typeof useViewportDispatch>,
) {
    const {
        parentRef, serverSide, rowCount, rowHeight, blockSize, blockLoadDebounceMs, prefetchColumns,
        stateEpoch, clientInstance, abortGeneration, structuralInFlight, colStart, colEnd,
        columnRangeUrgencyToken
    } = options;
    const {
        softInvalidateRange, setPinnedRange, requestVersionRef, hasPendingStructuralTransition,
        inflightRequestRef, pendingViewportRef, queuedViewportRef, viewportFlushTimerRef,
        lastViewportDispatchAtRef, lastImmediateViewportRef, lastHandledColumnRangeUrgencyRef,
        resetViewportRequestState, resolveRetentionBufferBlocks, virtualRows
    } = virtualization;
    const { collectBlocksNeeded, requestViewport } = dispatch;
    const flushQueuedViewport = useCallback((forceImmediate = false) => {
        if (viewportFlushTimerRef.current) {
            clearTimeout(viewportFlushTimerRef.current);
            viewportFlushTimerRef.current = null;
        }
        const queued = queuedViewportRef.current;
        if (!queued || queued.blocksNeeded.length === 0) return false;
        queuedViewportRef.current = null;

        const sent = requestViewport(
            queued.firstRow,
            queued.lastRow,
            queued.blocksNeeded,
            queued.overrideColStart,
            queued.overrideColEnd,
            queued.enqueuedAt
        );
        if (sent || forceImmediate) {
            lastViewportDispatchAtRef.current = Date.now();
        }
        return sent;
    }, [requestViewport]);

    const enqueueViewportRequest = useCallback((
        firstRow: number,
        lastRow: number,
        blocksNeeded: number[],
        {
            immediate = false,
            replace = false,
            debounceMs = null,
            overrideColStart = colStart,
            overrideColEnd = colEnd,
        }: { immediate?: boolean; replace?: boolean; debounceMs?: number | null; overrideColStart?: number | null; overrideColEnd?: number | null } = {}
    ) => {
        if (!blocksNeeded || blocksNeeded.length === 0) return false;

        const normalizedBlocks = [...new Set(blocksNeeded)].sort((left, right) => left - right);
        const existing = queuedViewportRef.current;

        if (
            !replace &&
            existing &&
            existing.stateEpoch === stateEpoch &&
            existing.abortGeneration === abortGeneration
        ) {
            queuedViewportRef.current = {
                ...existing,
                firstRow,
                lastRow,
                overrideColStart,
                overrideColEnd,
                blocksNeeded: [...new Set([...existing.blocksNeeded, ...normalizedBlocks])].sort((left, right) => left - right),
                enqueuedAt: existing.enqueuedAt || Date.now(),
                updatedAt: Date.now(),
            };
        } else {
            queuedViewportRef.current = {
                firstRow,
                lastRow,
                overrideColStart,
                overrideColEnd,
                blocksNeeded: normalizedBlocks,
                stateEpoch,
                abortGeneration,
                enqueuedAt: Date.now(),
                updatedAt: Date.now(),
            };
        }

        const queued = queuedViewportRef.current;
        if (queued && queued.blocksNeeded.length > 0) {
            setPinnedRange(queued.blocksNeeded[0], queued.blocksNeeded[queued.blocksNeeded.length - 1], resolveRetentionBufferBlocks(2), stateEpoch);
        }

        if (viewportFlushTimerRef.current) {
            clearTimeout(viewportFlushTimerRef.current);
            viewportFlushTimerRef.current = null;
        }

        if (immediate) {
            lastImmediateViewportRef.current = {
                startBlock: normalizedBlocks[0],
                endBlock: normalizedBlocks[normalizedBlocks.length - 1],
                colStart: overrideColStart,
                colEnd: overrideColEnd,
                dispatchedAt: Date.now(),
            };
            lastHandledColumnRangeUrgencyRef.current = columnRangeUrgencyToken;
            lastViewportDispatchAtRef.current = Date.now();
            return flushQueuedViewport(true);
        }

        const elapsed = Date.now() - lastViewportDispatchAtRef.current;
        const resolvedDebounceMs = Number.isFinite(Number(debounceMs))
            ? Math.max(0, Math.floor(Number(debounceMs)))
            : null;

        const effectiveDebounceMs = immediate
            ? 0
            : (resolvedDebounceMs !== null
                ? resolvedDebounceMs
                : (
                    blockLoadDebounceMs !== null
                    && blockLoadDebounceMs !== undefined
                    && Number.isFinite(Number(blockLoadDebounceMs))
                        ? Math.max(0, Math.floor(Number(blockLoadDebounceMs)))
                        : (elapsed >= 80 ? 16 : 48)
                ));
        viewportFlushTimerRef.current = setTimeout(() => {
            viewportFlushTimerRef.current = null;
            flushQueuedViewport(immediate);
        }, effectiveDebounceMs);
        return true;
    }, [abortGeneration, blockLoadDebounceMs, colEnd, colStart, columnRangeUrgencyToken, flushQueuedViewport, prefetchColumns, resolveRetentionBufferBlocks, setPinnedRange, stateEpoch]);

    const requestUrgentColumnViewport = useCallback((overrideColStart: number | null, overrideColEnd: number | null) => {
        if (!serverSide || !parentRef.current) return false;

        const scrollEl = parentRef.current;
        const estimatedFirstRow = Math.max(0, Math.floor(scrollEl.scrollTop / Math.max(rowHeight, 1)));
        const estimatedVisibleRows = Math.max(1, Math.ceil(scrollEl.clientHeight / Math.max(rowHeight, 1)));
        const urgentJumpOverscanRows = getUrgentJumpRowOverscan(estimatedVisibleRows);
        const estimatedLastRow = Math.max(
            estimatedFirstRow,
            Math.min(
                Math.max((rowCount || 0) - 1, estimatedFirstRow),
                estimatedFirstRow + estimatedVisibleRows + urgentJumpOverscanRows
            )
        );

        if (hasPendingStructuralTransition()) {
            const existingPending = pendingViewportRef.current;
            const nextColStart = overrideColStart !== undefined
                ? overrideColStart
                : existingPending?.colStart;
            const nextColEnd = overrideColEnd !== undefined
                ? overrideColEnd
                : existingPending?.colEnd;
            pendingViewportRef.current = existingPending
                ? {
                    firstRow: Math.min(existingPending.firstRow, estimatedFirstRow),
                    lastRow: Math.max(existingPending.lastRow, estimatedLastRow),
                    ...(nextColStart !== undefined ? { colStart: nextColStart } : {}),
                    ...(nextColEnd !== undefined ? { colEnd: nextColEnd } : {}),
                }
                : {
                    firstRow: estimatedFirstRow,
                    lastRow: estimatedLastRow,
                    ...(nextColStart !== undefined ? { colStart: nextColStart } : {}),
                    ...(nextColEnd !== undefined ? { colEnd: nextColEnd } : {}),
                };
            return false;
        }

        const { blocksNeeded } = collectBlocksNeeded(
            estimatedFirstRow,
            estimatedLastRow,
            inflightRequestRef.current,
            overrideColStart,
            overrideColEnd
        );
        if (blocksNeeded.length === 0) {
            lastHandledColumnRangeUrgencyRef.current = columnRangeUrgencyToken;
            return false;
        }

        lastImmediateViewportRef.current = {
            startBlock: Math.min(...blocksNeeded),
            endBlock: Math.max(...blocksNeeded),
            colStart: overrideColStart,
            colEnd: overrideColEnd,
            dispatchedAt: Date.now(),
        };

        return enqueueViewportRequest(estimatedFirstRow, estimatedLastRow, blocksNeeded, {
            immediate: false,
            replace: true,
            debounceMs: VIEWPORT_FAST_COLUMN_DEBOUNCE_MS,
            overrideColStart,
            overrideColEnd,
        });
    }, [
        blockSize,
        collectBlocksNeeded,
        columnRangeUrgencyToken,
        enqueueViewportRequest,
        parentRef,
        rowCount,
        rowHeight,
        serverSide,
        structuralInFlight,
    ]);

    const requestVisibleViewportRefresh = useCallback((overrideColStart = colStart, overrideColEnd = colEnd, options: ViewportRefreshOptions = {}) => {
        const failed = options.retry;
        const inflight = inflightRequestRef.current;
        const retryIsCurrent = Boolean(failed && Number.isFinite(failed.windowSeq)
            && failed.windowSeq === requestVersionRef.current && failed.stateEpoch === stateEpoch
            && failed.clientInstance === clientInstance
            && !(inflight && inflight.version === failed.windowSeq && failed.requestId
                && inflight.requestId !== failed.requestId));
        if (failed && !retryIsCurrent) return false;
        if (!serverSide || !parentRef.current || (hasPendingStructuralTransition() && !retryIsCurrent)) return false;

        // Explicit recovery retires the failed request and any queued stale
        // window, then goes through normal current-viewport request generation.
        if (retryIsCurrent) resetViewportRequestState({ urgencyToken: columnRangeUrgencyToken });

        const scrollEl = parentRef.current;
        const estimatedFirstRow = virtualRows.length > 0
            ? virtualRows[0].index
            : Math.max(0, Math.floor(scrollEl.scrollTop / Math.max(rowHeight, 1)));

        const estimatedLastRow = virtualRows.length > 0
            ? virtualRows[virtualRows.length - 1].index
            : Math.max(
                estimatedFirstRow,
                Math.min(
                    Math.max((rowCount || 0) - 1, estimatedFirstRow),
                    estimatedFirstRow + Math.max(1, Math.ceil(scrollEl.clientHeight / Math.max(rowHeight, 1)))
                )
            );

        const startBlock = Math.floor(estimatedFirstRow / blockSize);
        const endBlock = Math.floor(estimatedLastRow / blockSize);
        softInvalidateRange(startBlock, endBlock, stateEpoch);

        const { blocksNeeded } = collectBlocksNeeded(
            estimatedFirstRow,
            estimatedLastRow,
            inflightRequestRef.current,
            overrideColStart,
            overrideColEnd
        );
        if (blocksNeeded.length === 0) return false;

        return requestViewport(
            estimatedFirstRow,
            estimatedLastRow,
            blocksNeeded,
            overrideColStart,
            overrideColEnd,
            Date.now(),
            { silent: !retryIsCurrent, allowRetry: retryIsCurrent }
        );
    }, [
        blockSize,
        colEnd,
        colStart,
        columnRangeUrgencyToken,
        clientInstance,
        collectBlocksNeeded,
        parentRef,
        requestViewport,
        requestVersionRef,
        resetViewportRequestState,
        rowCount,
        rowHeight,
        serverSide,
        softInvalidateRange,
        stateEpoch,
        structuralInFlight,
        virtualRows,
    ]);
    return { enqueueViewportRequest, requestUrgentColumnViewport, requestVisibleViewportRefresh };
}
