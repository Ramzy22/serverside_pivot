import type { Column, Header } from '@tanstack/react-table';
import type { PivotRuntimeRow } from '../runtime/runtimeDomains';
import { useMemo, useCallback } from 'react';

type StickyColumn = Column<PivotRuntimeRow>;
type PinnedSide = 'left' | 'right';

interface StickyTheme {
    pinnedBoundaryShadow?: string;
    border: string;
    surfaceBg?: string;
    background: string;
    headerBg: string;
}

const TRANSLUCENT_BG_RE = /rgba\(|hsla\(|\btransparent\b/i;
const resolveOpaqueStickyBg = (bg?: string, opaqueFallback?: string) => {
    const base = (typeof opaqueFallback === 'string' && opaqueFallback.trim()) ? opaqueFallback.trim() : '#FFFFFF';
    if (typeof bg !== 'string' || !bg.trim()) return base;
    const trimmed = bg.trim();
    if (TRANSLUCENT_BG_RE.test(trimmed) && !trimmed.includes('gradient(')) {
        return `linear-gradient(${trimmed}, ${trimmed}), ${base}`;
    }
    return trimmed;
};

const BODY_PINNED_Z_INDEX = 60;
const BODY_PINNED_EDGE_Z_INDEX = 61;
const HEADER_PINNED_Z_INDEX = 110;
const HEADER_PINNED_EDGE_Z_INDEX = 111;
const getLeafColumns = (column: StickyColumn): StickyColumn[] => {
    if (!column) return [];
    if (typeof column.getLeafColumns === 'function') {
        return column.getLeafColumns();
    }
    if (Array.isArray(column.columns) && column.columns.length > 0) {
        return column.columns.flatMap((child) => getLeafColumns(child));
    }
    return [column];
};

const getPinnedLeafColumns = (column: StickyColumn, side: PinnedSide) =>
    getLeafColumns(column).filter((leaf) => (leaf && typeof leaf.getIsPinned === 'function' ? leaf.getIsPinned() : undefined) === side);

const getOffsetLeaf = (column: StickyColumn, side: PinnedSide) => {
    const pinnedLeaves = getPinnedLeafColumns(column, side);
    if (pinnedLeaves.length === 0) return null;
    return side === 'left' ? pinnedLeaves[0] : pinnedLeaves[pinnedLeaves.length - 1];
};

const getBoundaryLeaf = (column: StickyColumn, side: PinnedSide) => {
    const pinnedLeaves = getPinnedLeafColumns(column, side);
    if (pinnedLeaves.length === 0) return null;
    return side === 'left' ? pinnedLeaves[pinnedLeaves.length - 1] : pinnedLeaves[0];
};

const useStickyStyles = (theme: StickyTheme, leftCols: StickyColumn[], rightCols: StickyColumn[]) => {
    const stickyOffsets = useMemo(() => {
        const offsets: Record<string, number> = {};
        let leftAcc = 0;
        leftCols.forEach((col) => {
            offsets[col.id] = leftAcc;
            leftAcc += col.getSize();
        });

        let rightAcc = 0;
        // Slice and reverse to calculate right offsets from the edge
        [...rightCols].reverse().forEach(col => {
            offsets[col.id] = rightAcc;
            rightAcc += col.getSize();
        });

        return offsets;
    }, [leftCols, rightCols]);

    const resolvePinnedSide = useCallback((column: StickyColumn, renderSection?: string) => {
        const pinState = column && typeof column.getIsPinned === 'function' ? column.getIsPinned() : undefined;
        if (pinState === 'left' || pinState === 'right') {
            return pinState;
        }
        if (renderSection === 'left' || renderSection === 'right') {
            return getPinnedLeafColumns(column, renderSection).length > 0 ? renderSection : false;
        }
        return false;
    }, []);

    const hasBoundary = useCallback((column: StickyColumn, side: PinnedSide) => {
        const boundaryLeaf = getBoundaryLeaf(column, side);
        if (!boundaryLeaf) return false;

        const boundaryByApi = side === 'left'
            ? (typeof boundaryLeaf.getIsLastColumn === 'function' ? boundaryLeaf.getIsLastColumn('left') : undefined)
            : (typeof boundaryLeaf.getIsFirstColumn === 'function' ? boundaryLeaf.getIsFirstColumn('right') : undefined);
        if (typeof boundaryByApi === 'boolean') return boundaryByApi;

        return side === 'left'
            ? (leftCols[leftCols.length - 1] ? leftCols[leftCols.length - 1].id === boundaryLeaf.id : false)
            : (rightCols[0] ? rightCols[0].id === boundaryLeaf.id : false);
    }, [leftCols, rightCols]);

    const getBoundaryStyle = useCallback((side: PinnedSide) => ({
        boxShadow: side === 'left'
            ? `2px 0 5px -2px ${theme.pinnedBoundaryShadow || 'rgba(0,0,0,0.2)'}`
            : `-2px 0 5px -2px ${theme.pinnedBoundaryShadow || 'rgba(0,0,0,0.2)'}`,
        borderRight: side === 'left' ? `1px solid ${theme.border}` : undefined,
        borderLeft: side === 'right' ? `1px solid ${theme.border}` : undefined
    }), [theme.border, theme.pinnedBoundaryShadow]);

    const getStickyStyle = useCallback((column: StickyColumn, bg?: string): React.CSSProperties => {
        const pinnedSide = resolvePinnedSide(column);
        if (!pinnedSide) return { background: bg || theme.surfaceBg || theme.background };

        const offsetLeaf = getOffsetLeaf(column, pinnedSide) || column;
        const offset = stickyOffsets[offsetLeaf.id] || 0;
        return {
            position: 'sticky',
            left: pinnedSide === 'left' ? `${offset}px` : undefined,
            right: pinnedSide === 'right' ? `${offset}px` : undefined,
            zIndex: hasBoundary(column, pinnedSide) ? BODY_PINNED_EDGE_Z_INDEX : BODY_PINNED_Z_INDEX,
            background: resolveOpaqueStickyBg(bg, theme.surfaceBg || theme.background || '#FFFFFF'),
            ...(hasBoundary(column, pinnedSide) ? getBoundaryStyle(pinnedSide) : {})
        };
    }, [stickyOffsets, theme, resolvePinnedSide, hasBoundary, getBoundaryStyle]);

    const getHeaderStickyStyle = useCallback((header: Header<PivotRuntimeRow, unknown>, level: number, renderSection = 'center', backgroundOverride?: string): React.CSSProperties => {
        const column = header.column;
        const pinnedSide = resolvePinnedSide(column, renderSection);
        const background = resolveOpaqueStickyBg(backgroundOverride || theme.headerBg, theme.surfaceBg || theme.background || '#FFFFFF');

        if (!pinnedSide) return { background };

        const offsetLeaf = getOffsetLeaf(column, pinnedSide) || column;
        const offset = stickyOffsets[offsetLeaf.id] || 0;
        const edgeBoundary = hasBoundary(column, pinnedSide);
        const style: React.CSSProperties = {
            position: 'sticky',
            left: pinnedSide === 'left' ? `${offset}px` : undefined,
            right: pinnedSide === 'right' ? `${offset}px` : undefined,
            zIndex: edgeBoundary ? HEADER_PINNED_EDGE_Z_INDEX : HEADER_PINNED_Z_INDEX,
            background
        };

        if (edgeBoundary) {
            Object.assign(style, getBoundaryStyle(pinnedSide));
        }

        return style;
    }, [stickyOffsets, theme, resolvePinnedSide, hasBoundary, getBoundaryStyle]);

    return { getHeaderStickyStyle, getStickyStyle };
};

export default useStickyStyles;
