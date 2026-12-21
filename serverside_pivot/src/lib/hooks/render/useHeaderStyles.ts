import type { InteropValue } from '../interop';
import { useCallback, useEffect, useMemo, useRef } from 'react';
import React from 'react';
import { toFiniteNumber } from '../../utils/styles';
import { isAbsoluteSortSpecifier } from '../../utils/sorting';
import { createTextWidthMeasurer, HEADER_ITEM_GAP } from '../../utils/pivotLayoutUtils';
import {
    HEADER_STYLE_CONFIG_KEYS, addHeaderCandidate, hasHeaderStyleKeys, headerRuleKindMatches,
    headerRuleTargetMatches, normalizeHeaderStyle,
} from '../../presentation/headerFormatting';
import type { RenderHelpersOptions } from './options';
import { HEADER_FORMATTING_RESERVED_KEYS, resolveHeaderRowSpan } from './shared';

export function useHeaderStyles(
    options: RenderHelpersOptions,
) {
    const {
        theme, rowFields, tableRef, leftCols, centerCols, rightCols, sorting, fontFamily, fontSize,
        activeFilterCol, filterAnchorEl, headerFormatting, wrapHeaders, table
    } = options;

    // Pre-compute section leaf ID sets so renderHeaderCell doesn't rebuild them per call.
    const leftColIdSet = useMemo(() => new Set(leftCols.map(c => c.id)), [leftCols]);
    const rightColIdSet = useMemo(() => new Set(rightCols.map(c => c.id)), [rightCols]);
    const centerColIdSet = useMemo(() => new Set(centerCols.map(c => c.id)), [centerCols]);
    // Cache getLeafColumns() results by column id to avoid repeated tree walks.
    // Cleared when column structure changes (tracked via the section sets above).
    const leafColumnsCacheRef = useRef(new Map());
    useEffect(() => { leafColumnsCacheRef.current = new Map(); }, [leftColIdSet, rightColIdSet, centerColIdSet]);

    // Stable header style objects — rebuilt only on theme change.
    const headerContentBaseStyle = useMemo(() => ({
        display: 'flex',
        alignItems: 'center',
        gap: HEADER_ITEM_GAP,
        width: '100%',
        padding: 0,
        overflow: 'hidden',
        minWidth: 0,
    }), []);

    const effectiveHeaderWrap = theme.headerWrap !== undefined ? Boolean(theme.headerWrap) : wrapHeaders;
    const headerTextStyle = useMemo<React.CSSProperties>(() => effectiveHeaderWrap ? ({
        flex: 1,
        minWidth: 0,
        whiteSpace: 'normal',
        wordBreak: 'normal',
        overflowWrap: 'normal',
        lineHeight: theme.headerLineHeight !== undefined && theme.headerLineHeight !== null ? theme.headerLineHeight : 1.3,
    }) : ({
        overflow: 'hidden',
        textOverflow: 'ellipsis',
        whiteSpace: 'nowrap',
        flex: 1,
        minWidth: 0,
        ...(theme.headerLineHeight !== undefined && theme.headerLineHeight !== null ? { lineHeight: theme.headerLineHeight } : {}),
    }), [effectiveHeaderWrap, theme.headerLineHeight]);

    const measureHeaderLabelWidth = useMemo(() => {
        const headerPx = toFiniteNumber(
            theme.headerFontSize !== undefined && theme.headerFontSize !== null ? theme.headerFontSize : theme.fontSize,
            toFiniteNumber(fontSize, 13)
        ) ?? 13;

        const family = theme.fontFamily || fontFamily || "'Inter', system-ui, sans-serif";
        return createTextWidthMeasurer(`600 ${headerPx}px ${family}`, headerPx * 0.58);
    }, [theme.headerFontSize, theme.fontSize, fontSize, theme.fontFamily, fontFamily]);

    const moreVertStyle = useMemo(() => ({
        display: 'flex',
        alignItems: 'center',
        padding: '2px',
        borderRadius: '4px',
        cursor: 'pointer',
        color: theme.textSec,
        opacity: 0.6,
    }), [theme.textSec]);

    const sortPriorityBadgeStyle = useMemo(() => ({
        display: 'inline-flex',
        alignItems: 'center',
        justifyContent: 'center',
        minWidth: '16px',
        height: '16px',
        padding: '0 4px',
        borderRadius: '8px',
        fontSize: '10px',
        lineHeight: 1,
        fontWeight: 800,
        color: '#fff',
        background: theme.sortedHeaderBorder || theme.primary,
        flexShrink: 0,
    }), [theme.primary, theme.sortedHeaderBorder]);

    const absoluteSortBadgeStyle = useMemo(() => ({
        display: 'inline-flex',
        alignItems: 'center',
        justifyContent: 'center',
        height: '16px',
        padding: '0 4px',
        borderRadius: '6px',
        border: `1px solid ${theme.sortedHeaderBorder || theme.primary}`,
        color: theme.sortedHeaderText || theme.primary,
        fontSize: '9px',
        lineHeight: 1,
        fontWeight: 800,
        flexShrink: 0,
    }), [theme.primary, theme.sortedHeaderBorder, theme.sortedHeaderText]);

    const sortingSignature = Array.isArray(sorting)
        ? sorting.map((sortSpec) => `${sortSpec && sortSpec.id}:${sortSpec && sortSpec.desc ? 'desc' : 'asc'}:${isAbsoluteSortSpecifier(sortSpec) ? 'abs' : ''}`).join('|')
        : '';

    const normalizedHeaderFormatting = useMemo(() => {
        const normalized = {
            defaultStyle: {},
            columnStyles: new Map(),
            rules: [] as InteropValue[],
        };

        const mergeDefault = (style: InteropValue) => {
            const normalizedStyle = normalizeHeaderStyle(style);
            if (Object.keys(normalizedStyle).length > 0) {
                normalized.defaultStyle = { ...normalized.defaultStyle, ...normalizedStyle };
            }
        };

        const addColumnStyle = (key: InteropValue, style: InteropValue) => {
            if (key === undefined || key === null) return;

            const normalizedStyle = normalizeHeaderStyle(style);
            if (Object.keys(normalizedStyle).length === 0) return;

            const rawKey = String(key).trim();
            if (!rawKey) return;
            normalized.columnStyles.set(rawKey, {
                ...(normalized.columnStyles.get(rawKey) || {}),
                ...normalizedStyle,
            });
            normalized.columnStyles.set(rawKey.toLowerCase(), {
                ...(normalized.columnStyles.get(rawKey.toLowerCase()) || {}),
                ...normalizedStyle,
            });
        };

        if (Array.isArray(headerFormatting)) {
            normalized.rules = headerFormatting.filter(rule => rule && typeof rule === 'object');
            return normalized;
        }
        if (!headerFormatting || typeof headerFormatting !== 'object') {
            return normalized;
        }

        mergeDefault(headerFormatting.default);
        mergeDefault(headerFormatting.defaultStyle);
        mergeDefault(headerFormatting.all);
        mergeDefault(headerFormatting['*']);

        const explicitColumnMap = headerFormatting.columns || headerFormatting.byColumn || headerFormatting.columnStyles;
        if (explicitColumnMap && typeof explicitColumnMap === 'object' && !Array.isArray(explicitColumnMap)) {
            Object.entries(explicitColumnMap).forEach(([key, style]) => addColumnStyle(key, style));
        }

        const explicitRules = Array.isArray(headerFormatting.rules)
            ? headerFormatting.rules
            : (Array.isArray(headerFormatting.headerRules) ? headerFormatting.headerRules : []);
        normalized.rules = explicitRules.filter((rule: InteropValue) => rule && typeof rule === 'object');

        if (hasHeaderStyleKeys(headerFormatting)) {
            mergeDefault(headerFormatting);
        }

        if (!explicitColumnMap) {
            Object.entries(headerFormatting).forEach(([key, style]) => {
                if (HEADER_FORMATTING_RESERVED_KEYS.has(key) || HEADER_STYLE_CONFIG_KEYS.has(key)) return;
                addColumnStyle(key, style);
            });
        }

        return normalized;
    }, [headerFormatting]);

    const resolveHeaderFormatStyle = useCallback((header: InteropValue, level: number, headerKind: InteropValue) => {
        const style = {};
        const mergeStyle = (candidateStyle: InteropValue) => {
            const normalizedStyle = normalizeHeaderStyle(candidateStyle);
            if (Object.keys(normalizedStyle).length > 0) {
                Object.assign(style, normalizedStyle);
            }
        };

        const columnDef = header && header.column ? header.column.columnDef || {} : {};
        const candidates = new Set<string>();
        if (header) addHeaderCandidate(candidates, header.id);
        if (header && header.column) {
            addHeaderCandidate(candidates, header.column.id);
            addHeaderCandidate(candidates, header.column.accessorKey);
        }
        addHeaderCandidate(candidates, columnDef.id);
        addHeaderCandidate(candidates, columnDef.accessorKey);
        addHeaderCandidate(candidates, columnDef.headerVal);
        addHeaderCandidate(candidates, columnDef.groupValue);
        if (typeof columnDef.header === 'string') {
            addHeaderCandidate(candidates, columnDef.header);
        }

        mergeStyle(normalizedHeaderFormatting.defaultStyle);
        candidates.forEach((candidateKey) => {
            const candidateStyle = normalizedHeaderFormatting.columnStyles.get(candidateKey);
            if (candidateStyle) mergeStyle(candidateStyle);
        });
        normalizedHeaderFormatting.rules.forEach((rule) => {
            if (headerRuleTargetMatches(rule, candidates) && headerRuleKindMatches(rule, level, headerKind)) {
                mergeStyle(rule);
            }
        });
        if (columnDef.meta && columnDef.meta.headerStyle) {
            mergeStyle(columnDef.meta.headerStyle);
        }
        if (columnDef.headerStyle) {
            mergeStyle(columnDef.headerStyle);
        }
        return style;
    }, [normalizedHeaderFormatting]);

    // A context-menu anchor is a virtual rectangle, not a DOM filter button.
    // Give it one canonical real leaf owner across the split header groups.
    const activeFilterOwner = useMemo(() => {
        if (!activeFilterCol || !filterAnchorEl) return null;

        const clickedOwner = filterAnchorEl.getAttribute?.('data-pivot-filter-owner');
        if (clickedOwner) return clickedOwner;

        const currentTable = tableRef?.current || table;
        for (const [section, getter] of [['left', 'getLeftHeaderGroups'],
            ['center', 'getCenterHeaderGroups'], ['right', 'getRightHeaderGroups']] as const) {
            const coveredColIds = new Set<string>();
            for (const group of currentTable?.[getter]?.() || []) {
                for (const candidate of group.headers) {
                    if (candidate.column.columns?.length) continue;

                    const span = resolveHeaderRowSpan(candidate);
                    if (coveredColIds.has(candidate.column.id)) continue;
                    if (candidate.isPlaceholder && span <= 1) continue;
                    if (candidate.isPlaceholder && span > 1) {
                        coveredColIds.add(candidate.column.id);
                    }

                    const field = candidate.column.id === 'hierarchy' ? rowFields?.[0] : candidate.column.id;
                    if (field === activeFilterCol) return `${section}:${candidate.id}`;
                }
            }
        }
        return null;
    }, [activeFilterCol, filterAnchorEl, tableRef, table, rowFields, leftCols, centerCols, rightCols]);
    return {
        leftColIdSet, rightColIdSet, centerColIdSet, leafColumnsCacheRef, headerContentBaseStyle,
        effectiveHeaderWrap, headerTextStyle, measureHeaderLabelWidth, moreVertStyle,
        sortPriorityBadgeStyle, absoluteSortBadgeStyle, sortingSignature, resolveHeaderFormatStyle,
        activeFilterOwner,
    };
}
