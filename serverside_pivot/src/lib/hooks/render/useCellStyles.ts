import type { InteropValue } from '../interop';
import { useCallback, useMemo, useRef } from 'react';
import { withAlpha, resolveGridLineBorders, toCssPx } from '../../utils/styles';
import type { RenderHelpersOptions } from './options';

export function useCellStyles(
    options: RenderHelpersOptions,
) {
    const { theme, isDarkTheme, styles, rowHeight, headerHeight, fontFamily, fontSize, getLocaleText } = options;
    const localize = useCallback((key: InteropValue, fallback: InteropValue, values: Record<string, unknown> = {}) => {
        const rawText = typeof getLocaleText === 'function'
            ? getLocaleText(key, fallback, values)
            : fallback;

        const text = rawText === null || rawText === undefined ? '' : String(rawText);
        if (!values || typeof values !== 'object') return text;
        return text.replace(/\{([A-Za-z0-9_]+)\}/g,  (match, valueKey) => (
            Object.prototype.hasOwnProperty.call(values, valueKey)
                ? String(values[valueKey])
                : match
        ));
    }, [getLocaleText]);

    const effectiveHeaderHeight = headerHeight || rowHeight;
    const gridBorders = useMemo(() => resolveGridLineBorders(theme), [theme]);

    // --- Stable style objects extracted from the per-cell hot path ---
    // These are recreated only when theme/styles change, not per cell per scroll frame.
    const baseCellStyle = useMemo(() => ({
        ...styles.cell,
        height: '100%',
        display: 'flex',
        alignItems: 'center',
        fontFamily: theme.fontFamily || "var(--sp-font-sans, 'Inter', ui-sans-serif, system-ui, sans-serif)",
        fontSize: theme.fontSize !== undefined && theme.fontSize !== null
            ? `var(--sp-font-size, ${toCssPx(theme.fontSize, '13px')})`
            : 'var(--sp-font-size, inherit)',
        userSelect: 'none',
    }), [styles.cell, theme.fontFamily, theme.fontSize]);

    const selectedOverlayRef = useMemo(() => ({
        background: theme.select,
        boxShadow: `inset 0 0 0 1px ${theme.primary}`,
    }), [theme.select, theme.primary]);

    const selectedEditedOverlayRef = useMemo(() => ({
        boxShadow: `inset 0 0 0 1px ${theme.primary}`,
    }), [theme.primary]);

    const focusOverlayRef = useMemo(() => ({
        outline: `1px solid ${theme.primary}`,
        outlineOffset: '-1px',
    }), [theme.primary]);

    const fillOverlayRef = useMemo(() => ({
        boxShadow: `inset 0 0 0 1px ${theme.primary}`,
    }), [theme.primary]);

    const fillHandleStyle = useMemo<React.CSSProperties>(() => ({
        position: 'absolute' as const,
        right: 0,
        bottom: 0,
        width: '8px',
        height: '8px',
        background: theme.primary,
        cursor: 'crosshair',
        zIndex: 100,
        border: `1px solid ${isDarkTheme(theme) ? '#000' : '#fff'}`,
        borderRadius: '1px',
    }), [theme, isDarkTheme]);

    const grandTotalBorderStyle = useMemo(() => {
        const rightBorderColor = gridBorders.columnBorderColor === 'transparent'
            ? 'transparent'
            : (withAlpha(theme.primary, 0.4) || theme.primary);
        if (theme.totalBorder) {
            const borderVal = String(theme.totalBorder).includes(' ') ? theme.totalBorder : `2px solid ${theme.totalBorder}`;
            return {
                borderTop: borderVal,
                borderBottom: 'none',
                borderRight: `1px solid ${rightBorderColor}`,
            };
        }
        return {
            borderTop: `2px solid ${theme.primary}`,
            borderBottom: 'none',
            borderRight: `1px solid ${rightBorderColor}`,
        };
    }, [theme.primary, theme.totalBorder, gridBorders.columnBorderColor]);

    // Pre-computed theme backgrounds — avoids repeated ternary chains per cell.
    const themeBgs = useMemo(() => ({
        total: theme.totalBg || theme.select || theme.background,
        grandTotal: theme.totalBg || theme.select || theme.background,
        hierarchy: theme.hierarchyBg || theme.surfaceInset || theme.surfaceBg || theme.background || '#fff',
        normal: theme.leafBg || theme.surfaceBg || theme.background || '#fff',
        totalText: theme.totalText || theme.text || theme.primary,
        // The grand-total row sits on the subtle total background, so it pairs with totalText;
        // the strong pair (totalBgStrong/totalTextStrong) belongs to total headers.
        grandTotalText: theme.totalText || theme.text || theme.primary,
    }), [theme]);

    const EMPTY_STYLE = useMemo(() => ({}), []);
    const DATA_BAR_SPAN_STYLE = useMemo<React.CSSProperties>(() => ({ position: 'relative', zIndex: 1 }), []);
    const lastResizeEndedAtRef = useRef(0);
    const SKELETON_CELL_STYLE = useMemo(() => ({
        width: '70%',
        maxWidth: '120px',
        height: '10px',
        borderRadius: '999px',
        background: 'var(--pivot-loading-cell-gradient, linear-gradient(90deg, rgba(148,163,184,0.14) 0%, rgba(148,163,184,0.28) 45%, rgba(148,163,184,0.14) 100%))',
        backgroundSize: '220% 100%',
        animation: 'pivot-skeleton-shimmer var(--pivot-loading-shimmer-duration, 1.6s) linear infinite',
    }), []);
    return {
        localize, effectiveHeaderHeight, gridBorders, baseCellStyle, selectedOverlayRef,
        selectedEditedOverlayRef, focusOverlayRef, fillOverlayRef, fillHandleStyle, grandTotalBorderStyle,
        themeBgs, EMPTY_STYLE, DATA_BAR_SPAN_STYLE, lastResizeEndedAtRef, SKELETON_CELL_STYLE,
    };
}
