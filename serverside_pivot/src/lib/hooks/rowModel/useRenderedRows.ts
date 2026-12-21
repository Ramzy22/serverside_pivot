import type { PivotRuntimeRow } from '../../runtime/runtimeDomains';
import { useMemo, useCallback } from 'react';
import type { useRowVirtualization } from './useRowVirtualization';
import type { useViewportQueue } from './useViewportQueue';
import type { ResolvedRowOptions } from './options';
import { blockMatchesColumnWindow, debugLog } from './shared';

export function useRenderedRows(
    options: ResolvedRowOptions,
    virtualization: ReturnType<typeof useRowVirtualization>,
    queue: ReturnType<typeof useViewportQueue>,
) {
    const { serverSide, data, blockSize, stateEpoch, colStart, colEnd } = options;
    const {
        getRow, getBlock, invalidateFromBlock, softInvalidateFromBlock, softInvalidateRange, patchRowsByKey,
        cacheVersion, getLoadedBlocks, setGrandTotalRow, virtualRows
    } = virtualization;
    const { requestVisibleViewportRefresh } = queue;

    // 6. Construct Data for Render (The "Window")
    const renderedDataInfo = useMemo(() => {
        if (!serverSide) return { data: data || [], offset: 0 };
        if (virtualRows.length === 0) return { data: [], offset: 0 };

        const firstIndex = virtualRows[0].index;
        const lastIndex = virtualRows[virtualRows.length - 1].index;
        const startBlock = Math.floor(firstIndex / blockSize);
        const endBlock = Math.floor(lastIndex / blockSize);
        const startOffset = startBlock * blockSize;
        // Total length needed to cover from start of startBlock to end of endBlock
        const totalLen = (endBlock - startBlock + 1) * blockSize;

        // Missing blocks and undelivered slots both render as null.
        const merged = new Array(totalLen).fill(null);

        for (let b = startBlock; b <= endBlock; b++) {
            const block = getBlock(b, stateEpoch);
            if (block && block.rows) {
                const offsetInMerged = (b - startBlock) * blockSize;
                const blockColMismatch = !blockMatchesColumnWindow(block, colStart, colEnd);
                const blockPendingColumns = (
                    block.status === 'loading' ||
                    block.status === 'partial' ||
                    blockColMismatch
                );
                for (let i = 0; i < block.rows.length; i++) {
                    const row = block.rows[i];
                    if (row && typeof row === 'object' && (blockPendingColumns || block.softStale)) {
                        merged[offsetInMerged + i] = {
                            ...row,
                            ...(blockPendingColumns ? { __colPending: true } : {}),
                            ...(block.softStale ? { __softStale: true } : {}),
                        };
                    } else {
                        merged[offsetInMerged + i] = row;
                    }
                }
            }
        }

        debugLog('render-window', {
            firstIndex,
            lastIndex,
            startBlock,
            endBlock,
            startOffset,
            totalLen,
            blockStates: Array.from({ length: endBlock - startBlock + 1 }, (_, idx) => {
                const blockIndex = startBlock + idx;
                const block = getBlock(blockIndex, stateEpoch);
                return {
                    blockIndex,
                    status: block ? block.status : 'missing',
                    rows: block && block.rows ? block.rows.length : 0,
                    version: block ? block.version : null
                };
            })
        });

        return { data: merged, offset: startOffset };
    }, [virtualRows, getBlock, serverSide, blockSize, data, cacheVersion, stateEpoch, colStart, colEnd]);

    const loadedRows = useMemo(() => {
        if (!serverSide) return Array.isArray(data) ? data : [];

        const blocks = getLoadedBlocks(stateEpoch);
        if (blocks.length === 0) return [];

        const mergedRows: PivotRuntimeRow[] = [];
        const seenVirtualIndexes = new Set();

        blocks.forEach((block) => {
            const blockColMismatch = !blockMatchesColumnWindow(block, colStart, colEnd);
            if (blockColMismatch) return;

            block.rows?.forEach((row, index) => {
                if (!row) return;
                const virtualIndex = typeof row.__virtualIndex === 'number'
                    ? row.__virtualIndex
                    : (block.blockIndex * blockSize) + index;
                if (seenVirtualIndexes.has(virtualIndex)) return;
                seenVirtualIndexes.add(virtualIndex);
                mergedRows.push(row);
            });
        });

        mergedRows.sort((left, right) => {
            const leftIndex = left && typeof left.__virtualIndex === 'number' ? left.__virtualIndex : 0;
            const rightIndex = right && typeof right.__virtualIndex === 'number' ? right.__virtualIndex : 0;
            return leftIndex - rightIndex;
        });

        return mergedRows;
    }, [serverSide, data, getLoadedBlocks, stateEpoch, cacheVersion, colStart, colEnd, blockSize]);

    const refreshLoadedRows = useCallback((indexes: number[]) => {
        const blocks = new Set(indexes.filter((index: number) => Number.isInteger(index) && index >= 0)
            .map((index: number) => Math.floor(index / blockSize)));
        for (const block of blocks) softInvalidateRange(block, block, stateEpoch);
        if (virtualRows.some(row => blocks.has(Math.floor(row.index / blockSize)))) {
            requestVisibleViewportRefresh();
        }
    }, [blockSize, requestVisibleViewportRefresh, softInvalidateRange, stateEpoch, virtualRows]);

    const getRowInEpoch = useCallback((rowIndex: number) => getRow(rowIndex, stateEpoch), [getRow, stateEpoch]);
    const invalidateFromCurrentEpoch = useCallback(
        (blockIndex: number) => invalidateFromBlock(blockIndex, stateEpoch),
        [invalidateFromBlock, stateEpoch]
    );

    const softInvalidateFromCurrentEpoch = useCallback(
        (blockIndex: number) => softInvalidateFromBlock(blockIndex, stateEpoch),
        [softInvalidateFromBlock, stateEpoch]
    );

    const patchRowsInCurrentEpoch = useCallback(
        (patchesByRowKey: ReadonlyMap<string, PivotRuntimeRow>, sourceRevision: number | null = null, visibleRowKeys: Set<string> | null = null) => {
            if (patchesByRowKey && typeof patchesByRowKey.get === 'function') {
                const gtPatch = patchesByRowKey.get('__GRAND_TOTAL__') || patchesByRowKey.get('Grand Total');
                if (gtPatch) {
                    setGrandTotalRow((prev) => (
                        prev && typeof prev === 'object' ? { ...prev, ...gtPatch } : prev
                    ));
                }
            }
            return patchRowsByKey(patchesByRowKey, sourceRevision, visibleRowKeys, stateEpoch);
        },
        [patchRowsByKey, stateEpoch]
    );
    return {
        renderedDataInfo, loadedRows, refreshLoadedRows, getRowInEpoch, invalidateFromCurrentEpoch,
        softInvalidateFromCurrentEpoch, patchRowsInCurrentEpoch,
    };
}
