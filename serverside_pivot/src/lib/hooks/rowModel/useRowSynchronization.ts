import { useEffect, useLayoutEffect, useRef } from 'react';
import { isGrandTotalRow } from '../usePivotNormalization';
import type { useRowVirtualization } from './useRowVirtualization';
import type { ResolvedRowOptions, InflightViewport } from './options';
import { columnWindowCovers, debugLog } from './shared';

export function useRowSynchronization(
    options: ResolvedRowOptions,
    virtualization: ReturnType<typeof useRowVirtualization>,
) {
    const {
        parentRef, serverSide, rowCount, rowHeight, data, dataOffset, dataVersion, dataStateEpoch, blockSize,
        cacheKey, excludeGrandTotal, stateEpoch, abortGeneration, requestVersionRef: externalRequestVersionRef,
        responseColStart, responseColEnd, columnRangeUrgencyToken, rowOverlayRef
    } = options;
    const {
        setCurrentEpoch, setBlockLoaded, clearCache, requestVersionRef, inflightRequestRef, setGrandTotalRow,
        setInflightClearedAt, lastRequestedColStartRef, lastRequestedColEndRef, queuedViewportRef,
        viewportFlushTimerRef, viewportRetryTimerRef, lifecycleResetRef, resetViewportRequestState,
        incomingDataSyncKey, setSyncedRowCount, lastSyncedDataKeyRef, rowVirtualizer
    } = virtualization;
    const grandTotalVersion = useRef<number | null>(null);
    const cacheGeneration = useRef(0);

    // Reset before the delivery effect below. A passive effect would erase
    // rows that arrived in the same commit as the new query.
    useLayoutEffect(() => {
        const previous = lifecycleResetRef.current;
        if (!serverSide) {
            lifecycleResetRef.current = {
                initialized: false,
                serverSide: false,
                stateEpoch,
                cacheKey,
                blockSize,
                abortGeneration,
            };
            return;
        }

        const firstRun = !previous.initialized || !previous.serverSide;
        const epochChanged = firstRun || previous.stateEpoch !== stateEpoch;
        const cacheKeyChanged = firstRun || previous.cacheKey !== cacheKey;
        const blockSizeChanged = previous.blockSize !== blockSize;
        const abortGenerationChanged = firstRun || previous.abortGeneration !== abortGeneration;

        if (epochChanged) {
            setCurrentEpoch(stateEpoch);
        }
        if (epochChanged || cacheKeyChanged) {
            grandTotalVersion.current = null;
            setGrandTotalRow(null);
        }

        if (cacheKeyChanged || blockSizeChanged) clearCache();
        if (cacheKeyChanged) {
            cacheGeneration.current += 1;
            if (!externalRequestVersionRef) {
                requestVersionRef.current = 0;
            }
        }

        if (epochChanged || cacheKeyChanged || blockSizeChanged || abortGenerationChanged) {
            resetViewportRequestState({
                resetColumnWindow: epochChanged || cacheKeyChanged,
                abort: epochChanged || blockSizeChanged || abortGenerationChanged,
                urgencyToken: columnRangeUrgencyToken,
            });
        }

        lifecycleResetRef.current = {
            initialized: true,
            serverSide: true,
            stateEpoch,
            cacheKey,
            blockSize,
            abortGeneration,
        };
    }, [
        abortGeneration,
        blockSize,
        cacheKey,
        clearCache,
        columnRangeUrgencyToken,
        externalRequestVersionRef,
        requestVersionRef,
        resetViewportRequestState,
        serverSide,
        setCurrentEpoch,
        stateEpoch,
    ]);

    useEffect(() => {
        if (!serverSide || !parentRef.current) return;
        // Clamp scroll when row count shrinks after collapse to avoid out-of-range virtual windows.
        const maxScrollTop = Math.max(
            0,
            (rowCount || 0) * rowHeight - parentRef.current.clientHeight
        );
        if (parentRef.current.scrollTop > maxScrollTop) {
            parentRef.current.scrollTop = maxScrollTop;
            if (rowVirtualizer.scrollToOffset) {
                rowVirtualizer.scrollToOffset(maxScrollTop);
            }
        }
    }, [serverSide, rowCount, rowHeight, rowVirtualizer, parentRef]);

    // Bind each delivery to its original query, including legacy deliveries
    // without an epoch. Resizing a block can replay it only within that query.
    const lastDelivery = useRef<{
        data: typeof data; version: number; offset: number; epoch: number; generation: number;
    } | null>(null);

    // 3. Sync incoming data to Cache before browser paint so expand/collapse updates
    // rowCount and cached rows atomically without a 1-frame skeleton flash.
    useLayoutEffect(() => {
        if (!serverSide) {
            lastDelivery.current = null;
            return;
        }
        if (!data) {
            lastSyncedDataKeyRef.current = incomingDataSyncKey;
            setSyncedRowCount(rowCount);
            return;
        }

        const previous = lastDelivery.current;
        const sameDelivery = previous?.data === data && previous.version === dataVersion && previous.offset === dataOffset;
        const responseStateEpoch = Number(dataStateEpoch ?? (sameDelivery ? previous.epoch : stateEpoch));
        const targetStateEpoch = Number.isFinite(responseStateEpoch)
            ? responseStateEpoch
            : stateEpoch;
        const generation = sameDelivery ? previous.generation : cacheGeneration.current;
        lastDelivery.current = {data, version: dataVersion, offset: dataOffset, epoch: targetStateEpoch, generation};
        if (targetStateEpoch < stateEpoch || generation !== cacheGeneration.current) {
            debugLog('drop-stale-delivery', {
                dataStateEpoch,
                targetStateEpoch,
                stateEpoch,
                dataVersion,
            });
            lastSyncedDataKeyRef.current = incomingDataSyncKey;
            setSyncedRowCount(rowCount);
            return;
        }

        let normalizedData = data;
        const normalizedOffset = dataOffset;

        const retireQueuedBlocksCoveredByResponse = (inflight: InflightViewport | null, responseStart: number, responseEnd: number) => {
            const queued = queuedViewportRef.current;
            if (
                !inflight
                || !queued
                || queued.stateEpoch !== inflight.stateEpoch
                || queued.abortGeneration !== inflight.abortGeneration
            ) {
                return;
            }

            const availableColStart = responseColStart !== null && responseColStart !== undefined
                ? responseColStart
                : inflight.colStart;

            const availableColEnd = responseColEnd !== null && responseColEnd !== undefined
                ? responseColEnd
                : inflight.colEnd;
            if (!columnWindowCovers(
                availableColStart,
                availableColEnd,
                queued.overrideColStart,
                queued.overrideColEnd
            )) {
                return;
            }

            const numericRowCount = Number(rowCount);
            const lastDataRow = Number.isFinite(numericRowCount) && numericRowCount > 0
                ? numericRowCount - 1
                : null;

            const remainingBlocks = queued.blocksNeeded.filter((blockIndex: number) => {
                const blockStart = blockIndex * blockSize;
                const fullBlockEnd = (blockIndex + 1) * blockSize - 1;
                const blockEnd = lastDataRow === null
                    ? fullBlockEnd
                    : Math.min(fullBlockEnd, lastDataRow);
                return responseStart > blockStart || responseEnd < blockEnd;
            });

            if (remainingBlocks.length === queued.blocksNeeded.length) return;

            queuedViewportRef.current = remainingBlocks.length > 0
                ? { ...queued, blocksNeeded: remainingBlocks }
                : null;
            if (remainingBlocks.length === 0 && viewportFlushTimerRef.current) {
                clearTimeout(viewportFlushTimerRef.current);
                viewportFlushTimerRef.current = null;
            }
            debugLog('retire-satisfied-queued-viewport', {
                requestVersion: inflight.version,
                responseStart,
                responseEnd,
                retiredBlocks: queued.blocksNeeded.filter((blockIndex: number) => !remainingBlocks.includes(blockIndex)),
                remainingBlocks,
            });
        };

        if (excludeGrandTotal) {
            const rawFoundGrandTotal = data.find(isGrandTotalRow) || null;
            const foundGrandTotal = rawFoundGrandTotal && typeof rawFoundGrandTotal === 'object'
                ? (() => {
                    const { __virtualIndex: _ignoredVirtualIndex, ...rest } = rawFoundGrandTotal;
                    return rest;
                })()
                : rawFoundGrandTotal;
            normalizedData = data.filter(row => !isGrandTotalRow(row));
            // Blocks reject late versions individually. The pinned total lives
            // outside those blocks and needs the same protection.
            if (foundGrandTotal && (grandTotalVersion.current === null || dataVersion >= grandTotalVersion.current)) {
                grandTotalVersion.current = dataVersion;
                // Responses may include only a windowed column slice.
                // Merge with previous values so pinned grand total cells don't
                // transiently blank when horizontal windows shift.
                const overlay = rowOverlayRef ? rowOverlayRef.current : null;
                const heldGrandTotal = overlay ? overlay(foundGrandTotal) : foundGrandTotal;
                setGrandTotalRow((prev) => (prev ? { ...prev, ...heldGrandTotal } : heldGrandTotal));
            }
        }

        const clearInflightForResponse = () => {
            const inflight = inflightRequestRef.current;
            if (!inflight) return;

            // Use raw response coverage, not the grand-total-filtered row count:
            // the grand total is transport metadata for the pinned total row, not
            // a cache row. For the last block, clamp the expected end to the known
            // regular row count so a short final response can still retire inflight.
            const responseStart = dataOffset;
            const rawResponseEnd = data.length > 0 ? dataOffset + data.length - 1 : dataOffset - 1;
            const numericRowCount = Number(rowCount);
            const rowCountEnd = Number.isFinite(numericRowCount) && numericRowCount > 0
                ? numericRowCount - 1
                : null;

            const requiredResponseEnd = rowCountEnd !== null
                ? Math.min(inflight.end, rowCountEnd)
                : inflight.end;

            const coversEmptyDataset = Number.isFinite(numericRowCount)
                && numericRowCount === 0
                && normalizedData.length === 0
                && responseStart <= inflight.start;

            if (
                responseStart <= inflight.start &&
                (rawResponseEnd >= requiredResponseEnd || coversEmptyDataset) &&
                dataVersion >= inflight.version
            ) {
                retireQueuedBlocksCoveredByResponse(inflight, responseStart, rawResponseEnd);
                inflightRequestRef.current = null;
                if (viewportRetryTimerRef.current) {
                    clearTimeout(viewportRetryTimerRef.current);
                    viewportRetryTimerRef.current = null;
                }
                setInflightClearedAt(t => t + 1);
                debugLog('clear-inflight', {
                    requestStart: inflight.start,
                    requestEnd: inflight.end,
                    requestVersion: inflight.version,
                    responseStart,
                    responseEnd: rawResponseEnd,
                    requiredResponseEnd,
                    dataVersion
                });
            }
        };

        if (normalizedData.length === 0) {
            lastSyncedDataKeyRef.current = incomingDataSyncKey;
            setSyncedRowCount(rowCount);
            clearInflightForResponse();
            debugLog('sync-empty', {
                dataOffset,
                dataVersion,
                excludeGrandTotal
            });
            return;
        }

        // Calculate which blocks this data covers
        // We assume data is a contiguous chunk starting at dataOffset
        const startBlock = Math.floor(normalizedOffset / blockSize);
        const endBlock = Math.floor((normalizedOffset + normalizedData.length - 1) / blockSize);

        for (let b = startBlock; b <= endBlock; b++) {
            const blockStart = b * blockSize;

            // Calculate slice indices relative to the 'data' array
            // Overlap start: Max(block start, data start)
            const absStart = Math.max(blockStart, normalizedOffset);
            const relStart = absStart - normalizedOffset;

            // Overlap end: Min(block end, data end)
            // Block end (exclusive) = (b+1)*blockSize
            const absEnd = Math.min((b + 1) * blockSize, normalizedOffset + normalizedData.length);
            const relEnd = absEnd - normalizedOffset;

            if (relStart < relEnd) {
                const blockRows = normalizedData
                    .slice(relStart, relEnd)
                    .map((row, index) => ({
                        ...row,
                        __virtualIndex: absStart + index
                    }));

                const effectiveRowCount = rowCount || (normalizedOffset + normalizedData.length);
                const expectedRowsForBlock = Math.max(
                    0,
                    Math.min((b + 1) * blockSize, effectiveRowCount) - blockStart
                );

                // Stamp cached rows with the column range this response actually
                // carries: the server may clamp or narrow the requested window, and
                // claiming the requested range would cache columns never delivered.
                // Without a response window, use the request that produced this
                // response (same version); the last requested window is the last resort.
                const matchingInflight = inflightRequestRef.current?.version === dataVersion
                    ? inflightRequestRef.current : null;

                const hasResponseWindow = responseColEnd !== null && responseColEnd !== undefined;
                const effectiveResponseColStart = hasResponseWindow
                    ? responseColStart
                    : (matchingInflight ? matchingInflight.colStart : lastRequestedColStartRef.current);

                const effectiveResponseColEnd = hasResponseWindow
                    ? responseColEnd
                    : (matchingInflight ? matchingInflight.colEnd : lastRequestedColEndRef.current);
                setBlockLoaded(b, blockRows, dataVersion, {
                    offset: absStart - blockStart,
                    expectedRows: expectedRowsForBlock,
                    generation: abortGeneration,
                    colStart: effectiveResponseColStart,
                    colEnd: effectiveResponseColEnd,
                }, targetStateEpoch);
                debugLog('sync-block', {
                    blockIndex: b,
                    stateEpoch: targetStateEpoch,
                    renderStateEpoch: stateEpoch,
                    normalizedOffset,
                    dataOffset,
                    dataVersion,
                    blockRows: blockRows.length,
                    expectedRowsForBlock
                });
            }
        }

        lastSyncedDataKeyRef.current = incomingDataSyncKey;
        setSyncedRowCount(rowCount);
        clearInflightForResponse();
        const inflight = inflightRequestRef.current;
        if (inflight) {
            // Use the original (pre-grand-total-filter) offset and length so that
            // a response containing a filtered-out grand total row still fully
            // covers the inflight range and clears it.  Using normalizedData.length
            // would give responseEnd = inflight.end - 1 whenever a grand total was
            // removed, leaving the inflight stuck and blocking the next request for
            // the same block range.
            const responseStart = dataOffset;
            const responseEnd = dataOffset + data.length - 1;
            // dataVersion is the client's window_seq echoed back by the server, so
            // it equals the inflight.version that was sent with the request.
            // Only clear the inflight when the response version is >= the inflight
            // version — this prevents a stale response (old window_seq) from
            // prematurely clearing the inflight for a newer in-progress request,
            // which would cause vertical scroll blocks to appear "orphaned" and
            // trigger an infinite re-request cascade.
            if (
                responseStart <= inflight.start &&
                responseEnd >= inflight.end &&
                dataVersion >= inflight.version
            ) {
                inflightRequestRef.current = null;
                if (viewportRetryTimerRef.current) {
                    clearTimeout(viewportRetryTimerRef.current);
                    viewportRetryTimerRef.current = null;
                }
                // Signal to the viewport effect that it should re-run and look for
                // orphaned loading blocks (blocks whose inflight was superseded by
                // a faster request and whose stale backend response was dropped).
                setInflightClearedAt(t => t + 1);
                debugLog('clear-inflight', {
                    requestStart: inflight.start,
                    requestEnd: inflight.end,
                    requestVersion: inflight.version,
                    responseStart,
                    responseEnd,
                    dataVersion
                });
            }
        }
    }, [data, dataOffset, dataVersion, dataStateEpoch, excludeGrandTotal, serverSide, blockSize, rowCount, setBlockLoaded, stateEpoch, cacheKey, responseColStart, responseColEnd, incomingDataSyncKey]);
}
