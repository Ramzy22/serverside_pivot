import { useCallback } from 'react';
import type { useRowVirtualization } from './useRowVirtualization';
import type { ResolvedRowOptions } from './options';
import {
    columnWindowCovers, blockMatchesColumnWindow, resolveBufferedColumnWindow, debugLog,
    VIEWPORT_BLOCK_STALE_MS, VIEWPORT_DUPLICATE_REQUEST_WINDOW_MS, VIEWPORT_INFLIGHT_SERIALIZE_MS,
    VIEWPORT_DIRECTIONAL_PREFETCH_BLOCKS,
} from './shared';

export function useViewportDispatch(
    options: ResolvedRowOptions,
    virtualization: ReturnType<typeof useRowVirtualization>,
) {
    const {
        rowCount, data, setProps, blockSize, prefetchColumns, cacheKey, excludeGrandTotal, immersiveMode,
        stateEpoch, sessionId, clientInstance, tableName, abortGeneration, colStart, colEnd, needsColSchema,
        onViewportRequest, layoutMode, showSubtotals, layoutRequestFields
    } = options;
    const {
        setBlockLoading, getBlock, setPinnedRange, requestVersionRef, hasPendingStructuralTransition,
        inflightRequestRef, viewportAbortControllerRef, isMountedRef, lastRequestedColStartRef,
        lastRequestedColEndRef, queuedViewportRef, lastViewportAnchorRowRef, scheduleViewportRetry,
        resolveRetentionBufferBlocks
    } = virtualization;

    const blockNeedsViewportRequest = useCallback((
        blockIndex: number,
        currentInflight = inflightRequestRef.current,
        overrideColStart = colStart,
        overrideColEnd = colEnd,
        now = Date.now(),
    ) => {
        const block = getBlock(blockIndex, stateEpoch);
        if (!block || block.status === 'error') return true;

        const isStale = block.status === 'loading' && (now - block.timestamp > VIEWPORT_BLOCK_STALE_MS);
        const isPartial = block.status === 'partial';
        const blockStart = blockIndex * blockSize;
        const blockEnd = (blockIndex + 1) * blockSize - 1;
        const isOrphaned = block.status === 'loading' && !isStale && !(
            currentInflight &&
            currentInflight.abortGeneration === abortGeneration &&
            currentInflight.stateEpoch === stateEpoch &&
            currentInflight.start <= blockStart &&
            currentInflight.end >= blockEnd
        );

        const isColMismatch = block.status === 'loaded' && !blockMatchesColumnWindow(block, overrideColStart, overrideColEnd);
        const inflightColMismatch = block.status === 'loading' && currentInflight && !columnWindowCovers(
            currentInflight.colStart,
            currentInflight.colEnd,
            overrideColStart,
            overrideColEnd
        );

        return isStale || isPartial || isOrphaned || isColMismatch || inflightColMismatch;
    }, [abortGeneration, blockSize, colEnd, colStart, getBlock, stateEpoch]);

    const collectBlocksNeeded = useCallback((
        firstRow: number,
        lastRow: number,
        currentInflight = inflightRequestRef.current,
        overrideColStart = colStart,
        overrideColEnd = colEnd
    ) => {
        const startBlock = Math.floor(firstRow / blockSize);
        const endBlock = Math.floor(lastRow / blockSize);
        const blocksNeeded: number[] = [];
        const now = Date.now();

        for (let b = startBlock; b <= endBlock; b++) {
            if (blockNeedsViewportRequest(b, currentInflight, overrideColStart, overrideColEnd, now)) {
                blocksNeeded.push(b);
            }
        }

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
        }

        return {
            startBlock,
            endBlock,
            blocksNeeded: [...new Set(blocksNeeded)].sort((left, right) => left - right),
        };
    }, [blockNeedsViewportRequest, blockSize, colEnd, colStart, getBlock, stateEpoch]);

    const requestViewport = useCallback((
        firstRow: number,
        lastRow: number,
        blocksNeeded: number[],
        overrideColStart = colStart,
        overrideColEnd = colEnd,
        queuedAt = Date.now(),
        options: { allowRetry?: boolean; silent?: boolean } = {}
    ) => {
        if (!isMountedRef.current || !setProps || blocksNeeded.length === 0 || (hasPendingStructuralTransition() && !options.allowRetry)) return false;

        const abortSignal = viewportAbortControllerRef.current ? viewportAbortControllerRef.current.signal : null;
        if (abortSignal && abortSignal.aborted) return false;

        const dispatchCheckStartedAt = Date.now();
        const dispatchBlocksNeeded = [...new Set(blocksNeeded)]
            .filter(blockIndex => blockNeedsViewportRequest(
                blockIndex,
                inflightRequestRef.current,
                overrideColStart,
                overrideColEnd,
                dispatchCheckStartedAt
            ))
            .sort((left, right) => left - right);
        if (dispatchBlocksNeeded.length === 0) {
            debugLog('skip-obsolete-viewport', {
                firstRow,
                lastRow,
                blocksNeeded,
                visibleColStart: overrideColStart,
                visibleColEnd: overrideColEnd,
                stateEpoch,
                abortGeneration
            });
            return false;
        }

        let minBlock = Math.min(...dispatchBlocksNeeded);

        let maxBlock = Math.max(...dispatchBlocksNeeded);
        const inflight = inflightRequestRef.current;

        let reqStart = minBlock * blockSize;

        let reqEnd = (maxBlock + 1) * blockSize - 1;

        const inflightAgeMs = inflight ? Date.now() - inflight.timestamp : Number.POSITIVE_INFINITY;
        const inflightIsFresh = inflight && inflightAgeMs <= VIEWPORT_DUPLICATE_REQUEST_WINDOW_MS;
        const {
            requestedColStart,
            requestedColEnd,
            visibleColumnCount,
            requestedColumnCount,
            prefetchColumnCount,
        } = resolveBufferedColumnWindow(overrideColStart, overrideColEnd, prefetchColumns);

        if (
            inflightIsFresh &&
            inflight.start === reqStart &&
            inflight.end === reqEnd &&
            columnWindowCovers(inflight.colStart, inflight.colEnd, overrideColStart, overrideColEnd) &&
            inflight.abortGeneration === abortGeneration &&
            inflight.stateEpoch === stateEpoch
        ) {
            debugLog('skip-duplicate-viewport', {
                firstRow,
                lastRow,
                reqStart,
                reqEnd,
                requestedColStart,
                requestedColEnd,
                visibleColStart: overrideColStart,
                visibleColEnd: overrideColEnd,
                inflightVersion: inflight.version,
                stateEpoch,
                abortGeneration
            });
            return false;
        }

        if (
            inflight
            && inflight.abortGeneration === abortGeneration
            && inflight.stateEpoch === stateEpoch
            && inflightAgeMs < VIEWPORT_INFLIGHT_SERIALIZE_MS
        ) {
            // Replace, rather than merge, so fast scrolling retains only the most
            // recent visible range while the current uncancellable query finishes.
            queuedViewportRef.current = {
                firstRow,
                lastRow,
                overrideColStart,
                overrideColEnd,
                blocksNeeded: dispatchBlocksNeeded,
                stateEpoch,
                abortGeneration,
                enqueuedAt: queuedAt || Date.now(),
                updatedAt: Date.now(),
            };
            scheduleViewportRetry(VIEWPORT_INFLIGHT_SERIALIZE_MS - inflightAgeMs + 25);
            debugLog('defer-behind-inflight', {
                inflightStart: inflight.start,
                inflightEnd: inflight.end,
                pendingStart: reqStart,
                pendingEnd: reqEnd,
                inflightVersion: inflight.version,
                inflightAgeMs,
                stateEpoch,
                abortGeneration,
            });
            return false;
        }

        // Fetch one block in the current scroll direction. Hierarchy construction
        // is shared across row windows, so including the adjacent slice is much
        // cheaper than making the user wait for a second serialized callback at
        // the next block boundary.
        const previousAnchorRow = lastViewportAnchorRowRef.current;
        const scrollDirection = previousAnchorRow !== null && firstRow < previousAnchorRow ? -1 : 1;
        const numericRowCount = Number(rowCount);
        const lastAvailableBlock = Number.isFinite(numericRowCount) && numericRowCount > 0
            ? Math.max(0, Math.ceil(numericRowCount / blockSize) - 1)
            : null;
        for (let offset = 1; offset <= VIEWPORT_DIRECTIONAL_PREFETCH_BLOCKS; offset += 1) {
            const candidateBlock = scrollDirection < 0 ? minBlock - offset : maxBlock + offset;
            if (candidateBlock < 0 || (lastAvailableBlock !== null && candidateBlock > lastAvailableBlock)) break;
            if (!blockNeedsViewportRequest(
                candidateBlock,
                null,
                overrideColStart,
                overrideColEnd,
                dispatchCheckStartedAt
            )) break;
            minBlock = Math.min(minBlock, candidateBlock);
            maxBlock = Math.max(maxBlock, candidateBlock);
        }
        reqStart = minBlock * blockSize;
        reqEnd = (maxBlock + 1) * blockSize - 1;

        const newVersion = requestVersionRef.current + 1;
        const requestId = `viewport:${sessionId}:${clientInstance}:${newVersion}`;
        requestVersionRef.current = newVersion;
        lastViewportAnchorRowRef.current = firstRow;
        const previousColStart = lastRequestedColStartRef.current;
        const previousColEnd = lastRequestedColEndRef.current;
        const hasColumnWindow = requestedColStart !== null && requestedColEnd !== null;
        const columnRangeChanged = hasColumnWindow && (
            previousColStart !== requestedColStart ||
            previousColEnd !== requestedColEnd
        );

        const overlapStart = hasColumnWindow && previousColStart !== null && previousColEnd !== null
            ? Math.max(previousColStart, requestedColStart)
            : null;

        const overlapEnd = hasColumnWindow && previousColStart !== null && previousColEnd !== null
            ? Math.min(previousColEnd, requestedColEnd)
            : null;

        const overlapCount = overlapStart !== null && overlapEnd !== null && overlapEnd >= overlapStart
            ? overlapEnd - overlapStart + 1
            : 0;

        const columnDeltaCount = columnRangeChanged
            ? Math.max(1, requestedColumnCount - overlapCount)
            : 0;

        // Always update the block version, even when it is already loading.
        // If we skip setBlockLoading for loading blocks, the block retains its
        // OLD request version.  A stale response for that old version then passes
        // the `block.version > requestVersion` guard (equal, not strictly greater)
        // and is accepted, clearing the inflight and triggering yet another cascade
        // of orphan-detected re-requests.  setBlockLoading preserves existing rows
        // (stale-while-revalidate) so calling it again is safe.
        for (let b = minBlock; b <= maxBlock; b++) {
            setBlockLoading(b, newVersion, stateEpoch);
        }
        setPinnedRange(minBlock, maxBlock, resolveRetentionBufferBlocks(2), stateEpoch);

        const reqCount = reqEnd - reqStart + 1;
        inflightRequestRef.current = {
            requestId,
            start: reqStart,
            end: reqEnd,
            colStart: requestedColStart,
            colEnd: requestedColEnd,
            version: newVersion,
            timestamp: Date.now(),
            abortGeneration,
            stateEpoch
        };
        if (typeof onViewportRequest === 'function') {
            onViewportRequest({
                requestId,
                version: newVersion,
                reqStart,
                reqEnd,
                colStart: requestedColStart,
                colEnd: requestedColEnd,
                hasColumnWindow,
                columnRangeChanged,
                columnDeltaCount,
                visibleColumnCount,
                requestedColumnCount,
                prefetchColumnCount,
                queuedAt,
                emittedAt: Date.now(),
                stateEpoch,
                abortGeneration,
                silent: Boolean(options && options.silent),
            });
        }

        // Stamp the col range into refs BEFORE setProps so the data-sync effect
        // always reads the correct range even if the response arrives synchronously.
        lastRequestedColStartRef.current = requestedColStart;
        lastRequestedColEndRef.current = requestedColEnd;

        if (!isMountedRef.current) return false;
        setProps({
            runtimeRequest: {
                kind: 'data',
                requestId,
                payload: {
                    requestId,
                    table: tableName || undefined,
                    start: reqStart,
                    end: reqEnd,
                    count: reqCount,
                    version: newVersion,
                    window_seq: newVersion,
                    state_epoch: stateEpoch,
                    cache_key: cacheKey || undefined,
                    session_id: sessionId,
                    client_instance: clientInstance,
                    abort_generation: abortGeneration,
                    intent: 'viewport',
                    col_start: requestedColStart !== null ? requestedColStart : undefined,
                    col_end: requestedColEnd !== null ? requestedColEnd : undefined,
                    needs_col_schema: needsColSchema || undefined,
                    include_grand_total: excludeGrandTotal || undefined,
                    immersive_mode: immersiveMode || undefined,
                    layout_mode: layoutMode,
                    show_subtotal_footers: showSubtotals,
                    ...(typeof layoutRequestFields === 'function' ? layoutRequestFields(false, true) : layoutRequestFields || {}),
                },
            },
        });

        debugLog('request-viewport', {
            firstRow,
            lastRow,
            blocksNeeded: dispatchBlocksNeeded,
            reqStart,
            reqEnd,
            previousColStart,
            previousColEnd,
            visibleColStart: overrideColStart,
            visibleColEnd: overrideColEnd,
            requestedColStart,
            requestedColEnd,
            columnRangeChanged,
            columnDeltaCount,
            visibleColumnCount,
            requestedColumnCount,
            prefetchColumnCount,
            needsColSchema,
            version: newVersion,
            stateEpoch,
            abortGeneration
        });
        return true;
    }, [
        setProps,
        blockNeedsViewportRequest,
        blockSize,
        abortGeneration,
        stateEpoch,
        requestVersionRef,
        setBlockLoading,
        sessionId,
        clientInstance,
        tableName,
        colStart,
        colEnd,
        needsColSchema,
        excludeGrandTotal,
        onViewportRequest,
        prefetchColumns,
        resolveRetentionBufferBlocks,
        setPinnedRange,
        immersiveMode,
        layoutMode,
        showSubtotals,
        layoutRequestFields,
        scheduleViewportRetry,
        hasPendingStructuralTransition,
        rowCount,
    ]);
    return { collectBlocksNeeded, requestViewport };
}
