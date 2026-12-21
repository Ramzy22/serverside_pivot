import type { RowBlock } from '../useRowCache';

type ColumnBound = number | null | undefined;

export const columnWindowCovers = (availableStart: ColumnBound, availableEnd: ColumnBound, requiredStart: ColumnBound, requiredEnd: ColumnBound) => {
    if (requiredEnd === null || requiredEnd === undefined) return true;
    if (availableEnd === null || availableEnd === undefined) return true;
    return Number(availableStart) <= Number(requiredStart) && availableEnd >= requiredEnd;
};

export const blockMatchesColumnWindow = (block: RowBlock | null | undefined, colStart: number | null, colEnd: number | null) => {
    if (!block || colEnd === null || colEnd === undefined) return true;

    const blockHasColMeta = block.colEnd !== null && block.colEnd !== undefined;
    // Blocks loaded without column metadata come from an unwindowed/full-data
    // response. That payload is a superset of any later narrower column window,
    // so it should stay valid instead of triggering an immediate shrink refetch
    // that blanks cells after the first structural paint.
    if (!blockHasColMeta) return true;
    // A wider loaded window should satisfy any narrower visible window. Exact
    // equality is too strict for a virtualized table because tiny layout
    // re-measures can shift the visible leaf range by one column and trigger a
    // self-canceling cascade of viewport requests.
    return columnWindowCovers(block.colStart, block.colEnd, colStart, colEnd);
};

export const resolveBufferedColumnWindow = (colStart: number | null, colEnd: number | null, prefetchColumnCountOverride: number | null = null) => {
    if (colStart === null || colStart === undefined || colEnd === null || colEnd === undefined) {
        return {
            requestedColStart: colStart ?? null,
            requestedColEnd: colEnd ?? null,
            visibleColumnCount: 0,
            requestedColumnCount: 0,
            prefetchColumnCount: 0,
        };
    }

    const visibleColumnCount = Math.max(0, colEnd - colStart + 1);
    const prefetchColumnCount = (prefetchColumnCountOverride !== null && prefetchColumnCountOverride !== undefined && Number.isFinite(Number(prefetchColumnCountOverride)))
        ? Math.max(0, Math.floor(Number(prefetchColumnCountOverride)))
        : Math.max(2, Math.min(4, Math.ceil(Math.max(visibleColumnCount, 1) / 2)));

    const requestedColStart = Math.max(0, colStart - prefetchColumnCount);
    const requestedColEnd = Math.max(requestedColStart, colEnd + prefetchColumnCount);

    return {
        requestedColStart,
        requestedColEnd,
        visibleColumnCount,
        requestedColumnCount: Math.max(0, requestedColEnd - requestedColStart + 1),
        prefetchColumnCount,
    };
};

export const debugLog = (...args: unknown[]) => {
    const buildDebugEnabled = process.env.NODE_ENV !== 'production';
    let runtimeDebugEnabled = false;

    if (typeof window !== 'undefined') {
        try {
            runtimeDebugEnabled = window.__PIVOT_DEBUG__ === true || window.localStorage.getItem('pivot-debug') === '1';
        } catch (error) {
            runtimeDebugEnabled = window.__PIVOT_DEBUG__ === true;
        }
    }

    if (!buildDebugEnabled && !runtimeDebugEnabled) return;
    console.log('[pivot-client]', ...args);
};

export const getServerSideRowOverscan = (rowCount: number) => {
    const numericRowCount = Number.isFinite(Number(rowCount)) ? Number(rowCount) : 0;
    if (numericRowCount >= 100000) return 4;
    if (numericRowCount >= 25000) return 5;
    return 6;
};

export const getUrgentJumpRowOverscan = (visibleRows: number) => {
    const numericVisibleRows = Number.isFinite(Number(visibleRows)) ? Number(visibleRows) : 0;
    return Math.max(8, Math.min(32, Math.ceil(Math.max(numericVisibleRows, 1) / 2)));
};

export const VIEWPORT_BLOCK_STALE_MS = 1500;
export const VIEWPORT_DUPLICATE_REQUEST_WINDOW_MS = 5000;
// DuckDB work runs in a worker thread, so briefly retain only the latest pending
// viewport while a query starts. Do not serialize behind the full Dash roundtrip:
// once the short grace period expires the database is usually idle while the old
// response is still crossing Dash/React. Version checks safely reject that older
// response if it arrives after the newer viewport.
export const VIEWPORT_INFLIGHT_SERIALIZE_MS = 450;
export const VIEWPORT_DIRECTIONAL_PREFETCH_BLOCKS = 1;
export const VIEWPORT_FAST_SCROLL_DEBOUNCE_MS = 140;
export const VIEWPORT_FAST_COLUMN_DEBOUNCE_MS = 96;
