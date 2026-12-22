import type { PivotRuntimeRow } from '../runtime/runtimeDomains';
import { canonicalRowKey } from '../runtime/rowIdentity';
import { mergeRowWindow, type BlockContents, type BlockWindow } from './rowModel/mergeRowWindow';
import { useRef, useCallback, useState } from 'react';

export interface RowBlock extends BlockContents {
    status: 'loaded' | 'loading' | 'partial' | 'error';
    blockIndex: number;
    timestamp: number;
    version: number;
    epoch: number;
    softStale?: boolean;
    dataRevision?: number;
}

/**
 * Manages client-side caching of server-side rows using a block-based strategy.
 */

export interface RowCacheOptions {
    blockSize?: number;
    maxBlocks?: number;
    rowOverlayRef?: React.MutableRefObject<((row: PivotRuntimeRow) => PivotRuntimeRow) | null> | null;
}

export const useRowCache = ({ blockSize = 100, maxBlocks = 500, rowOverlayRef = null }: RowCacheOptions = {}) => {
    // Cache Structure: Map<`${epoch}:${blockIndex}`, { status, rows, timestamp, version, epoch, blockIndex }>
    // We use a Map which preserves insertion order, so keys() is an iterator from oldest to newest.
    const cacheRef = useRef(new Map<string, RowBlock>());
    const currentEpochRef = useRef(0);
    const pinnedWindowRef = useRef<{ epoch: number; startBlock: number | null; endBlock: number | null; buffer: number }>({
        epoch: 0,
        startBlock: null,
        endBlock: null,
        buffer: 0
    });

    // Version to force re-renders when cache updates
    const [cacheVersion, setCacheVersion] = useState(0);
    const [blockStructureVersion, setBlockStructureVersion] = useState(0);
    const bumpStructureAndDataVersion = useCallback(() => {
        setCacheVersion(v => v + 1);
        setBlockStructureVersion(v => v + 1);
    }, []);

    // Current request version to handle race conditions
    const requestVersionRef = useRef(0);

    /**
     * Get a block from the cache
     */
    const makeKey = useCallback((epoch: number, blockIndex: number) => `${epoch}:${blockIndex}`, []);
    const parseKey = useCallback((key: string) => {
        const sepIndex = key.indexOf(':');
        if (sepIndex < 0) return { epoch: 0, blockIndex: Number(key) || 0 };

        const epoch = Number(key.slice(0, sepIndex));
        const blockIndex = Number(key.slice(sepIndex + 1));
        return {
            epoch: Number.isFinite(epoch) ? epoch : 0,
            blockIndex: Number.isFinite(blockIndex) ? blockIndex : 0
        };
    }, []);

    const setCurrentEpoch = useCallback((epoch: number) => {
        const normalizedEpoch = Number(epoch);
        if (!Number.isFinite(normalizedEpoch)) return;
        if (normalizedEpoch === currentEpochRef.current) return;

        currentEpochRef.current = normalizedEpoch;
        pinnedWindowRef.current = {
            epoch: normalizedEpoch,
            startBlock: null,
            endBlock: null,
            buffer: 0
        };

        // Strict GC: old epochs are never reused, so purge immediately.
        let changed = false;
        for (const key of Array.from(cacheRef.current.keys())) {
            const { epoch: keyEpoch } = parseKey(String(key));
            if (keyEpoch < normalizedEpoch) {
                cacheRef.current.delete(key);
                changed = true;
            }
        }
        if (changed) bumpStructureAndDataVersion();
    }, [bumpStructureAndDataVersion, parseKey]);

    const getBlock = useCallback((blockIndex: number, epoch = currentEpochRef.current) => {
        // Simple read - no LRU re-ordering on read to prevent excessive state updates/map operations during render loops
        return cacheRef.current.get(makeKey(epoch, blockIndex));
    }, [makeKey]);

    const setPinnedRange = useCallback((minBlock: number, maxBlock: number, buffer = 0, epoch = currentEpochRef.current) => {
        if (!Number.isFinite(minBlock) || !Number.isFinite(maxBlock)) return;
        pinnedWindowRef.current = {
            epoch,
            startBlock: Math.min(minBlock, maxBlock),
            endBlock: Math.max(minBlock, maxBlock),
            buffer: Math.max(0, buffer)
        };
    }, []);

    const blockDistanceFromPinned = useCallback((blockIndex: number, epoch = currentEpochRef.current) => {
        const pinned = pinnedWindowRef.current;
        if (
            !pinned ||
            pinned.epoch !== epoch ||
            pinned.startBlock === null ||
            pinned.endBlock === null
        ) {
            return Number.MAX_SAFE_INTEGER;
        }

        const pinnedStart = Math.max(0, pinned.startBlock - pinned.buffer);
        const pinnedEnd = pinned.endBlock + pinned.buffer;
        if (blockIndex < pinnedStart) return pinnedStart - blockIndex;
        if (blockIndex > pinnedEnd) return blockIndex - pinnedEnd;
        return 0;
    }, []);

    const evictOverflow = useCallback((epoch = currentEpochRef.current) => {
        let changed = false;
        while (cacheRef.current.size > maxBlocks) {
            // The Map preserves insertion order and every setBlockLoading/setBlockLoaded
            // moves its entry to the end via delete+set, so the front is always the
            // oldest (least-recently-used) entry. Scan from the front and evict the
            // first non-pinned block — O(k) where k = pinned blocks near the front,
            // typically 0, never more than a handful.

            let evictionKey = null;
            for (const [key, _block] of cacheRef.current.entries()) {
                const { epoch: keyEpoch, blockIndex: keyBlockIndex } = parseKey(String(key));
                if (blockDistanceFromPinned(keyBlockIndex, keyEpoch) !== 0) {
                    evictionKey = key;
                    break;
                }
            }
            if (evictionKey === null) break; // All remaining blocks are pinned
            cacheRef.current.delete(evictionKey);
            changed = true;
        }
        return changed;
    }, [blockDistanceFromPinned, maxBlocks, parseKey]);

    /**
     * Mark a block as loading
     * Returns the version of this request
     */
    const setBlockLoading = useCallback((blockIndex: number, requestVersion: number | null = null, epoch = currentEpochRef.current) => {
        const version = (requestVersion !== null && requestVersion !== undefined) ? requestVersion : (requestVersionRef.current + 1);
        requestVersionRef.current = version;

        const cacheKey = makeKey(epoch, blockIndex);

        const existingBlock = cacheRef.current.get(cacheKey);
        cacheRef.current.delete(cacheKey);

        // Preserve existing rows for smooth transition (Stale-While-Revalidate)
        cacheRef.current.set(cacheKey, {
            ...existingBlock,
            status: 'loading',
            rows: existingBlock?.rows ?? null,
            timestamp: Date.now(),
            version,
            epoch,
            blockIndex
        });

        evictOverflow(epoch);

        // Force an immediate repaint so loading placeholders appear as soon as
        // a request is queued (not only when the response arrives).
        bumpStructureAndDataVersion();

        return version;
    }, [bumpStructureAndDataVersion, evictOverflow, makeKey]);

    /**
     * Store loaded rows into a block
     */
    const setBlockLoaded = useCallback((
        blockIndex: number, rows: PivotRuntimeRow[], requestVersion: number,
        window: BlockWindow = { offset: 0, expectedRows: rows.length, generation: 0, colStart: null, colEnd: null },
        epoch = currentEpochRef.current,
    ) => {
        const cacheKey = makeKey(epoch, blockIndex);
        const block = cacheRef.current.get(cacheKey);

        // Stale check: never allow an older response to overwrite a newer block.
        if (block && block.version > requestVersion) {
            return;
        }

        const merged = mergeRowWindow(block, rows, window, rowOverlayRef?.current);

        // Move to end (most recently used/updated)
        cacheRef.current.delete(cacheKey);
        cacheRef.current.set(cacheKey, {
            status: merged.complete ? 'loaded' : 'partial',
            rows: merged.rows,
            generation: window.generation,
            timestamp: Date.now(),
            version: requestVersion || (block ? block.version : 0),
            epoch,
            blockIndex,
            colStart: window.colStart,
            colEnd: window.colEnd,
        });

        evictOverflow(epoch);

        // Trigger update
        bumpStructureAndDataVersion();
    }, [bumpStructureAndDataVersion, evictOverflow, makeKey, rowOverlayRef]);

    /**
     * Clear the entire cache (e.g. on filter/sort change)
     */
    const clearCache = useCallback(() => {
        cacheRef.current.clear();
        pinnedWindowRef.current = {
            epoch: currentEpochRef.current,
            startBlock: null,
            endBlock: null,
            buffer: 0
        };
        bumpStructureAndDataVersion();
    }, [bumpStructureAndDataVersion]);

    /**
     * Hard-delete all blocks at or after blockIndex.
     * Used after the expansion response has already updated the anchor block so
     * only the subsequent blocks (whose row indices shifted) need re-fetching.
     */
    const invalidateFromBlock = useCallback((blockIndex: number, epoch = currentEpochRef.current) => {
        let changed = false;
        for (const key of Array.from(cacheRef.current.keys())) {
            const { epoch: keyEpoch, blockIndex: keyBlockIndex } = parseKey(String(key));
            if (keyEpoch === epoch && keyBlockIndex >= blockIndex) {
                cacheRef.current.delete(key);
                changed = true;
            }
        }
        if (changed) bumpStructureAndDataVersion();
    }, [bumpStructureAndDataVersion, parseKey]);

    /**
     * Soft-invalidate all blocks at or after blockIndex: mark them as 'partial'
     * while keeping their existing rows (stale-while-revalidate).  The viewport
     * effect's `isPartial` check will immediately queue a background refresh for
     * visible blocks, so users never see a skeleton flash — they see slightly stale
     * data for the duration of one network round-trip, then the correct rows appear.
     */
    const softInvalidateFromBlock = useCallback((blockIndex: number, epoch = currentEpochRef.current) => {
        let changed = false;
        for (const [key, block] of Array.from(cacheRef.current.entries())) {
            const { epoch: keyEpoch, blockIndex: keyBlockIndex } = parseKey(String(key));
            if (keyEpoch === epoch && keyBlockIndex >= blockIndex && block.generation !== undefined) {
                cacheRef.current.set(key, { ...block, status: 'partial', generation: undefined });
                changed = true;
            }
        }
        if (changed) bumpStructureAndDataVersion();
    }, [bumpStructureAndDataVersion, parseKey]);

    /**
     * Soft-invalidate a specific contiguous block range while preserving rows.
     */
    const softInvalidateRange = useCallback((startBlock: number, endBlock: number, epoch = currentEpochRef.current) => {
        if (!Number.isFinite(startBlock) || !Number.isFinite(endBlock)) return;

        const normalizedStart = Math.min(startBlock, endBlock);
        const normalizedEnd = Math.max(startBlock, endBlock);
        let changed = false;
        for (const [key, block] of Array.from(cacheRef.current.entries())) {
            const { epoch: keyEpoch, blockIndex: keyBlockIndex } = parseKey(String(key));
            if (
                keyEpoch === epoch
                && keyBlockIndex >= normalizedStart
                && keyBlockIndex <= normalizedEnd
                && block.generation !== undefined
            ) {
                cacheRef.current.set(key, { ...block, status: 'partial', generation: undefined });
                changed = true;
            }
        }
        if (changed) bumpStructureAndDataVersion();
    }, [bumpStructureAndDataVersion, parseKey]);

    /**
     * Keep only blocks within a sliding window around the viewport.
     */
    const pruneToRange = useCallback((minBlock: number, maxBlock: number, buffer = 1, epoch = currentEpochRef.current) => {
        const keepFrom = Math.max(0, minBlock - buffer);
        const keepTo = maxBlock + buffer;
        let changed = false;

        for (const key of Array.from(cacheRef.current.keys())) {
            const { epoch: keyEpoch, blockIndex: keyBlockIndex } = parseKey(String(key));
            if (keyEpoch !== epoch) continue;

            const isPinned = blockDistanceFromPinned(keyBlockIndex, keyEpoch) === 0;
            if (!isPinned && (keyBlockIndex < keepFrom || keyBlockIndex > keepTo)) {
                cacheRef.current.delete(key);
                changed = true;
            }
        }

        const overflowChanged = evictOverflow(epoch);

        if (changed || overflowChanged) {
            bumpStructureAndDataVersion();
        }
    }, [blockDistanceFromPinned, bumpStructureAndDataVersion, evictOverflow, parseKey]);

    /**
     * Get a specific row from the cache
     */
    const getRow = useCallback((rowIndex: number, epoch = currentEpochRef.current) => {
        const blockIndex = Math.floor(rowIndex / blockSize);
        const block = cacheRef.current.get(makeKey(epoch, blockIndex));

        // Allow returning rows even if status is 'loading' (Stale-While-Revalidate)
        if (!block || !block.rows) {
            return null;
        }

        return block.rows[rowIndex % blockSize] ?? null;
    }, [blockSize, makeKey]);

    const getLoadedBlocks = useCallback((epoch = currentEpochRef.current) => {
        const blocks: RowBlock[] = [];
        for (const [key, block] of cacheRef.current.entries()) {
            const { epoch: keyEpoch } = parseKey(String(key));
            if (keyEpoch !== epoch) continue;
            if (!block || !Array.isArray(block.rows) || block.rows.length === 0) continue;
            blocks.push(block);
        }
        blocks.sort((left, right) => left.blockIndex - right.blockIndex);
        return blocks;
    }, [parseKey]);

    /**
     * Patch matching rows in-place across loaded blocks (Single Value Truth) and mark
     * unpatched out-of-viewport blocks with older `dataRevision` as `softStale`.
     */
    const patchRowsByKey = useCallback((patchesByRowKey: ReadonlyMap<string, PivotRuntimeRow>, sourceRevision: number | null = null, visibleRowKeys: Set<string> | null = null, epoch = currentEpochRef.current, rowKeyOf = canonicalRowKey) => {
        if (!patchesByRowKey || typeof patchesByRowKey.get !== 'function' || patchesByRowKey.size === 0) {
            return false;
        }
        let changed = false;
        for (const [key, block] of Array.from(cacheRef.current.entries())) {
            const { epoch: keyEpoch } = parseKey(String(key));
            if (keyEpoch !== epoch || !block || !Array.isArray(block.rows)) continue;

            let blockTouched = false;
            let blockInViewport = false;
            const nextRows = block.rows.map(row => {
                if (!row || typeof row !== 'object') return row;
                const canonical = rowKeyOf(row);
                const candidates = canonical ? [canonical] : [row._path, row._id, row.id].filter(Boolean).map(String);
                if (visibleRowKeys && candidates.some((c) => visibleRowKeys.has(c))) {
                    blockInViewport = true;
                }
                let patch = null;
                for (let i = 0; i < candidates.length; i += 1) {
                    const hit = patchesByRowKey.get(candidates[i]);
                    if (hit) {
                        patch = hit;
                        break;
                    }
                }
                if (!patch) return row;
                blockTouched = true;
                return {
                    ...row,
                    ...patch,
                    __softStale: false,
                    ...(sourceRevision !== null ? { __dataRevision: sourceRevision } : {}),
                };
            });

            if (blockTouched) {
                cacheRef.current.set(key, {
                    ...block,
                    rows: nextRows,
                    softStale: false,
                    ...(sourceRevision !== null ? { dataRevision: sourceRevision } : {}),
                });
                changed = true;
            } else if (
                sourceRevision !== null
                && !blockInViewport
                && blockDistanceFromPinned(block.blockIndex, keyEpoch) !== 0
                && (block.dataRevision === undefined || block.dataRevision < sourceRevision)
                && !block.softStale
            ) {
                cacheRef.current.set(key, {
                    ...block,
                    softStale: true,
                });
                changed = true;
            }
        }
        if (changed) setCacheVersion(v => v + 1);
        return changed;
    }, [blockDistanceFromPinned, parseKey]);

    return {
        setCurrentEpoch,
        getBlock,
        setBlockLoading,
        setBlockLoaded,
        clearCache,
        invalidateFromBlock,
        softInvalidateFromBlock,
        softInvalidateRange,
        patchRowsByKey,
        pruneToRange,
        setPinnedRange,
        getRow,
        getLoadedBlocks,
        cacheVersion,
        blockStructureVersion,
        blockSize,
        currentEpochRef
    };
};
