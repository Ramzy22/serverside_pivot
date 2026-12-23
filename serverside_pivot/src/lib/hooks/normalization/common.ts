import type { InteropValue } from '../interop';
import { SUPPORTED_DEFAULT_NUMBER_FORMATS } from './constants';

// ─── Chart Utilities ───────────────────────────────────────────────────────

/**
 * Rows are the categories by default; with column fields the series are the
 * column members of the selected measure(s), which keeps the series count small.
 */
export const getPreferredChartOrientation = (_columnFields: InteropValue) => 'rows';

/** 'all', 'auto' (first measure) or a non-empty list of measure keys.
 */
export const isValidChartMeasureIds = (value: unknown) => (
    value === 'all' || value === 'auto'
    || (Array.isArray(value) && value.length > 0 && value.every((entry) => typeof entry === 'string' && entry.trim() !== ''))
);

export const sanitizeChartDefinitionName = (value: unknown, fallback = 'Chart') => {
    const text = typeof value === 'string' ? value.trim() : '';
    return text || fallback;
};

export const createChartDefinitionId = (prefix = 'chart') => `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;

export const cloneSerializable = (value: InteropValue, fallback: InteropValue | null = null) => {
    if (value === undefined) return fallback;
    try {
        return JSON.parse(JSON.stringify(value));
    } catch (error) {
        return fallback;
    }
};

// ─── Session/ID Utilities ──────────────────────────────────────────────────

export const getOrCreateSessionId = (componentId = 'pivot-grid') => {
    if (typeof window === 'undefined') return `${componentId}-anonymous`;
    const storageKey = `pivot-session-${componentId}`;
    try {
        const existing = window.sessionStorage.getItem(storageKey);
        if (existing) return existing;
    } catch (_ignored) { /* storage unavailable */ }
    const newId = `${componentId}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
    try {
        window.sessionStorage.setItem(storageKey, newId);
    } catch (_ignored) { /* storage full or unavailable */ }
    return newId;
};

export const createClientInstanceId = (componentId = 'pivot-grid') => (
    `${componentId}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`
);

// ─── UI Helper Utilities ───────────────────────────────────────────────────

export const clampSidebarWidth = (value: unknown, fallback = 288) => {
    const normalized = Number(value);
    if (!Number.isFinite(normalized)) return fallback;
    return Math.max(200, Math.min(600, Math.floor(normalized)));
};

export const clampDecimalPlaces = (value: unknown, fallback = 0) => {
    const normalized = Number(value);
    if (!Number.isFinite(normalized)) return fallback;
    return Math.max(0, Math.min(6, Math.floor(normalized)));
};

/** The workspace setting, or null when the host leaves the decimals to each measure's format. */
export const normalizeDecimalPlaces = (value: unknown): number | null => (
    value === undefined || value === null || value === '' || !Number.isFinite(Number(value)) ? null : clampDecimalPlaces(value)
);

export const normalizeDefaultValueFormat = (value: unknown) => {
    const normalized = typeof value === 'string' ? value.trim() : '';
    if (normalized.startsWith('currency:') || normalized.startsWith('accounting:')) return normalized;
    return SUPPORTED_DEFAULT_NUMBER_FORMATS.has(normalized) ? normalized : '';
};
