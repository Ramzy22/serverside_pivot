import type { RenderHelpersOptions } from './render/options';
import { useCellStyles } from './render/useCellStyles';
import { useCellRenderers } from './render/useCellRenderers';
import { useHeaderStyles } from './render/useHeaderStyles';
import { useHeaderRenderer } from './render/useHeaderRenderer';
export { resolveHeaderRowSpan } from './render/shared';

/**
 * useRenderHelpers — extracts renderCell and renderHeaderCell from DashTanstackPivot.
 *
 * CODE-03 stale closure audit for renderHeaderCell:
 *   - renderHeaderCell is a useCallback whose dependency list includes the
 *     values that can change between renders.
 *   - handleHeaderContextMenu, autoSizeColumn, autoSizeBounds, setHoveredHeaderId,
 *     setFocusedHeaderId, onDragStart, handleFilterClick, handleHeaderFilter,
 *     onHeaderDrop, onHeaderDragOver, onHeaderKeyboardMove, onHeaderKeyboardPin,
 *     activeFilterCol, filterAnchorEl, closeFilterPopover, activeFilterOptions,
 *     filters, selectedCols, leftCols, rightCols, centerCols, headerFormatting,
 *     styles, rowHeight,
 *     hoveredHeaderId, focusedHeaderId, theme — all are read synchronously when
 *     renderHeaderCell is called, capturing the value from the current render pass.
 */
export function useRenderHelpers(options: RenderHelpersOptions) {
    const cellStyles = useCellStyles(options);
    const { renderCell, renderVirtualColumnCell } = useCellRenderers(options, cellStyles);
    const headerStyles = useHeaderStyles(options);
    const { renderHeaderCell } = useHeaderRenderer(options, cellStyles, headerStyles);

    return { renderCell, renderVirtualColumnCell, renderHeaderCell };
}
