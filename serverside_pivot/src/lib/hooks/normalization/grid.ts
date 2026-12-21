import type { InteropValue } from '../interop';
import { formatDisplayLabel } from '../../utils/helpers';
import { SOFT_CENTER_COLUMN_WARNING_THRESHOLD, HARD_CENTER_COLUMN_WARNING_THRESHOLD } from './constants';
import { clampOptionalInteger } from './views';

export const normalizePerformanceConfigValue = (value: InteropValue) => {
    const source = value && typeof value === 'object' ? value : {};
    return {
        cacheBlockSize: clampOptionalInteger(source.cacheBlockSize, 16, 1024),
        maxBlocksInCache: clampOptionalInteger(source.maxBlocksInCache, 8, 5000),
        blockLoadDebounceMs: clampOptionalInteger(source.blockLoadDebounceMs, 0, 500),
        rowOverscan: clampOptionalInteger(source.rowOverscan, 0, 64),
        columnOverscan: clampOptionalInteger(source.columnOverscan, 0, 16),
        prefetchColumns: clampOptionalInteger(source.prefetchColumns, 0, 32),
        executionMode: typeof source.executionMode === 'string' && ['auto', 'client', 'server'].includes(source.executionMode.trim().toLowerCase()) ? source.executionMode.trim().toLowerCase() : undefined,
        clientEngine: typeof source.clientEngine === 'string' && ['auto', 'duckdb-wasm', 'memory'].includes(source.clientEngine.trim().toLowerCase()) ? source.clientEngine.trim().toLowerCase() : undefined,
        duckdbWasmThreshold: clampOptionalInteger(source.duckdbWasmThreshold, 0, 10000000),
        clientRowThreshold: clampOptionalInteger(source.clientRowThreshold, 1, 10000000),
        dataUrl: typeof source.dataUrl === 'string' && source.dataUrl.trim() ? source.dataUrl.trim() : undefined,
        duckdbWasmCdnUrl: typeof source.duckdbWasmCdnUrl === 'string' && source.duckdbWasmCdnUrl.trim() ? source.duckdbWasmCdnUrl.trim() : undefined,
        duckdbWasmInstance: source.duckdbWasmInstance || undefined,
        legacyClientTable: Boolean(source.legacyClientTable),
    };
};

// ─── Advisory/Filter Utilities ─────────────────────────────────────────────

export const buildLargeColumnAdvisory = ({ serverSide, totalCenterCols, colFields }: { serverSide?: boolean; totalCenterCols?: InteropValue; colFields?: string[] }) => {
    const normalizedCount = Number(totalCenterCols);
    if (!serverSide || !Number.isFinite(normalizedCount) || normalizedCount < SOFT_CENTER_COLUMN_WARNING_THRESHOLD) {
        return null;
    }

    const safeCount = Math.max(0, Math.floor(normalizedCount));
    const tone = safeCount >= HARD_CENTER_COLUMN_WARNING_THRESHOLD ? 'warning' : 'info';
    const formattedCount = new Intl.NumberFormat().format(safeCount);
    const fieldLabel = Array.isArray(colFields) && colFields.length > 0
        ? colFields.map((field) => formatDisplayLabel(field)).join(' × ')
        : 'the current column shape';

    return {
        tone,
        label: tone === 'warning' ? `Wide pivot: ${formattedCount} cols` : `${formattedCount} cols`,
        detail: `${fieldLabel} creates ${formattedCount} center columns. Bucket numeric fields, roll up dates, or move one field to Rows or Filters for smoother interaction.`,
        notification: `${fieldLabel} creates ${formattedCount} center columns. For smoother interaction, bucket numeric fields, roll up dates, or move one field to Rows or Filters.`,
    };
};

export const hasActiveFilterValue = (value: unknown) => {
    if (value === null || value === undefined) return false;
    if (typeof value === 'string') return value.trim().length > 0;
    if (Array.isArray(value)) return value.length > 0;
    if (typeof value === 'object') {
        return Object.keys(value).length > 0;
    }
    return true;
};

export const countActiveFilters = (filters: unknown) => {
    if (!filters || typeof filters !== 'object') return 0;
    return Object.values(filters).reduce<number>(
        (count, value) => count + (hasActiveFilterValue(value) ? 1 : 0),
        0
    );
};

// ─── Row Pinning Utilities ─────────────────────────────────────────────────

export const normalizeRowPinningState = (value: InteropValue) => ({
    top: Array.isArray(value && value.top) ? value.top : [],
    bottom: Array.isArray(value && value.bottom) ? value.bottom : [],
});

export const getPinnedSideForRow = (rowPinning: InteropValue, rowId: InteropValue) => {
    const normalized = normalizeRowPinningState(rowPinning);
    if (normalized.top.includes(rowId)) return 'top';
    if (normalized.bottom.includes(rowId)) return 'bottom';
    return null;
};

export const sanitizeGrandTotalPinOverride = (value: unknown) => (
    value === 'top' || value === 'bottom' || value === false ? value : null
);

export const resolveGrandTotalPinState = (showColTotals: boolean, grandTotalPosition: InteropValue, grandTotalPinOverride: InteropValue) => {
    if (!showColTotals) return false;
    if (grandTotalPinOverride === false || grandTotalPinOverride === 'top' || grandTotalPinOverride === 'bottom') {
        return grandTotalPinOverride;
    }
    return grandTotalPosition === 'bottom' ? 'bottom' : 'top';
};

export const applyRowPinning = (rowPinning: InteropValue, rowId: InteropValue, pinState: InteropValue) => {
    const normalized = normalizeRowPinningState(rowPinning);
    const next = {
        ...normalized,
        top: normalized.top.filter((id: InteropValue) => id !== rowId),
        bottom: normalized.bottom.filter((id: InteropValue) => id !== rowId),
    };
    if (pinState === 'top') next.top.push(rowId);
    if (pinState === 'bottom') next.bottom.push(rowId);
    return next;
};
