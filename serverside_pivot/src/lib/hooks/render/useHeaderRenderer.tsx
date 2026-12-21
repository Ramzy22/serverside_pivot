import type { InteropValue } from '../interop';
import { useCallback } from 'react';
import React from 'react';
import Icons from '../../utils/Icons';
import FilterPopover from '../../components/Filters/FilterPopover';
import { flexRender } from '@tanstack/react-table';
import { mergeStateStyles, toCssPx, toFiniteNumber } from '../../utils/styles';
import { formatDisplayLabel } from '../../utils/helpers';
import { findSortSpecifier, isAbsoluteSortSpecifier, shouldUseAbsoluteSort } from '../../utils/sorting';
import { HEADER_ITEM_GAP, measureLongestHeaderWord, SORT_ARROW_SIZE } from '../../utils/pivotLayoutUtils';
import { CellErrorBoundary, SafeCellContent } from '../../presentation/safeCellContent';
import type { useCellStyles } from './useCellStyles';
import type { useHeaderStyles } from './useHeaderStyles';
import type { RenderHelpersOptions } from './options';
import { resolveHeaderRowSpan } from './shared';

export function useHeaderRenderer(
    options: RenderHelpersOptions,
    cellStyles: ReturnType<typeof useCellStyles>,
    headerStyles: ReturnType<typeof useHeaderStyles>,
) {
    const {
        serverSide, theme, isDarkTheme, publicRowPresentation, styles, rowHeight, rowFields, sorting,
        sortOptions, fontSize, handleHeaderContextMenu, getPivotColumnSortField, getPivotColumnSortState,
        autoSizeColumn, hoveredHeaderIdRef, setHoveredHeaderId, focusedHeaderIdRef, setFocusedHeaderId,
        onDragStart, onHeaderDrop, onHeaderDragOver, onHeaderDragEnd, onHeaderKeyboardMove,
        onHeaderKeyboardPin, dragOverHeaderId, dragOverSide, handleFilterClick, handleHeaderFilter,
        activeFilterCol, filterAnchorEl, closeFilterPopover, activeFilterOptions, activeFilterOptionMeta,
        requestFilterOptions, filters, selectedCols, getHeaderStickyStyle, wrapHeaders, table,
        selectedRowKeys, toggleRowCheckbox, rowCheckboxMode
    } = options;
    const { localize, effectiveHeaderHeight, gridBorders, lastResizeEndedAtRef } = cellStyles;
    const {
        leftColIdSet, rightColIdSet, centerColIdSet, leafColumnsCacheRef, headerContentBaseStyle,
        effectiveHeaderWrap, headerTextStyle, measureHeaderLabelWidth, moreVertStyle, sortPriorityBadgeStyle,
        absoluteSortBadgeStyle, sortingSignature, resolveHeaderFormatStyle, activeFilterOwner
    } = headerStyles;

    // Render Header Cell for Split Sections
    // overrideWidth: when set, replaces the computed section width (used for partially-visible
    // group headers during center-column virtualization so the width matches only the visible leaves).
    // Wrapped in useCallback so PivotTableBody's React.memo can skip re-renders
    // when only unrelated parent state (sidebar, charts, context menus) changes.
    const renderHeaderCell = useCallback((header: InteropValue, level: number, renderSection = 'center', overrideWidth: number | null = null, disableSticky = false, headerRenderMeta: { coveredByPlaceholder?: boolean; spanHeight?: number } | null = null) => {
        // A leaf column also occurs in placeholder groups and pinned sections.
        // Only the header whose filter button opened the popover owns its state.
        const filterOwner = `${renderSection}:${header.id}`;
        const isGroupHeader = header.column.columns && header.column.columns.length > 0;
        const headerRowSpan = resolveHeaderRowSpan(header);
        const isSpanningLeaf = Boolean(header.isPlaceholder && headerRowSpan > 1 && !isGroupHeader);
        const isEmptyPlaceholder = Boolean(header.isPlaceholder && !isSpanningLeaf);
        const isReportConfigGutter = Boolean(header.column.columnDef && header.column.columnDef.meta && header.column.columnDef.meta.reportConfigGutter);
        const isHierarchyHeader = header.column.id === 'hierarchy';
        const filterColumnId = isHierarchyHeader
            ? (Array.isArray(rowFields) && rowFields.length ? rowFields[0] : null)
            : header.column.id;

        const isMeasureSubHeader = !isGroupHeader && !isHierarchyHeader && !isReportConfigGutter && header.column.id !== '__row_number__';
        const headerText = typeof header.column.columnDef.header === 'string' ? header.column.columnDef.header : '';
        const parentText = header.column.parent && typeof header.column.parent.columnDef?.header === 'string' ? header.column.parent.columnDef.header : '';
        const isTotalGroupHeader = isGroupHeader && (headerText === 'Grand Total' || headerText.startsWith('Grand Total'));
        const isUnderTotalGroup = isMeasureSubHeader && (parentText === 'Grand Total' || parentText.startsWith('Grand Total'));
        const headerKind = isHierarchyHeader
            ? 'hierarchy'
            : (isTotalGroupHeader || isUnderTotalGroup)
                ? 'total'
                : isGroupHeader
                    ? 'group'
                    : isMeasureSubHeader
                        ? 'measure'
                        : 'leaf';

        const headerFormatStyle = resolveHeaderFormatStyle(header, level, headerKind);
        const isSorted = !isEmptyPlaceholder && header.column.getIsSorted();
        const sortIndex = header.column.getSortIndex();
        const sortSpecifier = findSortSpecifier(sorting, header.column.id);
        const isAbsoluteSort = isAbsoluteSortSpecifier(sortSpecifier) || shouldUseAbsoluteSort(sorting, sortOptions, header.column.id);
        const hasSortPriority = !isGroupHeader && !isEmptyPlaceholder && isSorted && Number.isFinite(Number(sortIndex)) && Number(sortIndex) >= 0;
        const multiSortActive = Array.isArray(sorting) && sorting.length > 1;
        const shouldShowSortPriorityBadge = hasSortPriority && multiSortActive;
        const isResizingColumn = header.column.getIsResizing();
        const isHoveredHeader = hoveredHeaderIdRef.current === header.column.id;
        const isFocusedHeader = focusedHeaderIdRef.current === header.column.id;
        const isResizeHandleVisible = isResizingColumn || isHoveredHeader || isFocusedHeader;
        const isPinned = header.column.getIsPinned();
        // Use cached leaf columns to avoid O(n) tree walk per header per render

        let leafColumns = leafColumnsCacheRef.current.get(header.column.id);
        if (!leafColumns) {
            leafColumns = header.column.getLeafColumns ? header.column.getLeafColumns() : [header.column];
            leafColumnsCacheRef.current.set(header.column.id, leafColumns);
        }

        const sectionLeafIds = renderSection === 'left' ? leftColIdSet
            : renderSection === 'right' ? rightColIdSet : centerColIdSet;

        const sectionWidth = leafColumns
            .filter((column: InteropValue) => sectionLeafIds.has(column.id))
            .reduce((sum: InteropValue, column: InteropValue) => sum + column.getSize(), 0);

        const headerWidth = overrideWidth !== null ? overrideWidth : (sectionWidth || header.getSize());
        if (header.column.id === '__row_checkbox__') {
            const isMulti = rowCheckboxMode === 'multiple';
            const allDataRows = table ? table.getRowModel().rows.filter(
                 (r: InteropValue) => r.original && !r.original._isTotal && r.original._path !== '__grand_total__'
            ) : [];

            const allKeys = allDataRows.map((r: InteropValue) => r.original._path || r.id);
            const allChecked = allKeys.length > 0 && allKeys.every((k: InteropValue) => selectedRowKeys && selectedRowKeys.has(k));
            const someChecked = allKeys.some((k: InteropValue) => selectedRowKeys && selectedRowKeys.has(k));
            const cbBg = theme.headerBg || theme.surfaceBg || '#fff';
            const checkboxStickyStyle: React.CSSProperties = disableSticky ? { background: cbBg } : getHeaderStickyStyle(header, level, renderSection, cbBg);
            return (
                <div
                    key={header.id}
                    style={{
                        ...styles.headerCell,
                        ...checkboxStickyStyle,
                        width: headerWidth,
                        minWidth: headerWidth,
                        flexShrink: 0,
                        height: effectiveHeaderHeight,
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'center',
                        cursor: isMulti ? 'pointer' : 'default',
                        borderBottom: `1px solid ${gridBorders.headerBorderBottomColor}`,
                        position: checkboxStickyStyle.position || 'relative',
                    }}
                    data-header-column-id="__row_checkbox__"
                    role="columnheader"
                    aria-label={isMulti ? localize('selectAllRows', 'Select all rows') : localize('rowSelection', 'Row selection')}
                >
                    {isMulti && allKeys.length > 0 && (
                        <input
                            type="checkbox"
                            checked={allChecked}
                            ref={(el) => { if (el) el.indeterminate = someChecked && !allChecked; }}
                            onChange={() => {
                                if (typeof toggleRowCheckbox === 'function') {
                                    allKeys.forEach((k: InteropValue) => {
                                        const shouldSelect = !allChecked;
                                        const isSelected = selectedRowKeys && selectedRowKeys.has(k);
                                        if (shouldSelect !== isSelected) toggleRowCheckbox(k);
                                    });
                                }
                            }}
                            style={{ cursor: 'pointer', width: 14, height: 14 }}
                            aria-label={localize('selectAllRows', 'Select all rows')}
                        />
                    )}
                </div>
            );
        }

        if (isReportConfigGutter) {
            const gutterBackground = theme.background || theme.surfaceBg || '#fff';
            const gutterStickyStyle: React.CSSProperties = disableSticky
                ? { background: gutterBackground }
                : getHeaderStickyStyle(header, level, renderSection, gutterBackground);
            return (
                <div
                    key={header.id}
                    style={{
                        ...styles.headerCell,
                        ...gutterStickyStyle,
                        width: headerWidth,
                        minWidth: headerWidth,
                        flexShrink: 0,
                        height: effectiveHeaderHeight,
                        padding: 0,
                        cursor: 'default',
                        background: gutterBackground,
                        borderLeft: 'none',
                        borderRight: 'none',
                        borderBottom: `1px solid ${gridBorders.headerBorderBottomColor}`,
                        boxShadow: 'none',
                        color: theme.textSec,
                        position: gutterStickyStyle.position || 'relative',
                    }}
                    data-header-column-id={String(header.column.id)}
                    data-report-config-gutter="true"
                    role="columnheader"
                    aria-label="Line settings"
                    title="Line settings"
                ><Icons.Settings /></div>
            );
        }

        const sortIndicatorMode = theme.sortIndicator || 'arrow';
        const showSortPriorityBadge = theme.showSortPriority !== false;
        const pivotOrder = isGroupHeader && getPivotColumnSortField && getPivotColumnSortState
            ? getPivotColumnSortState(getPivotColumnSortField(header, level)) : null;
        const headerControlsMode = theme.headerControls || 'hover';
        const showAbsoluteSortBadgeOpt = theme.showAbsoluteSortBadge;
        const shouldShowAbsoluteSortBadge = Boolean(
            !isGroupHeader
            && isSorted
            && isAbsoluteSort
            && showAbsoluteSortBadgeOpt !== false
            && (showAbsoluteSortBadgeOpt === true || headerControlsMode !== 'never')
        );

        const absoluteSortBadgeHoverOnly = shouldShowAbsoluteSortBadge
            && headerControlsMode === 'hover'
            && showAbsoluteSortBadgeOpt !== true;
        const headerMeasureField = header.column.columnDef?.meta?.measureField;
        const rawHeaderAlign = typeof theme.headerAlign === 'string'
            ? theme.headerAlign
            : (theme.headerAlign && typeof theme.headerAlign === 'object'
                ? (theme.headerAlign[header.column.id] ?? (headerMeasureField ? theme.headerAlign[headerMeasureField] : undefined) ?? theme.headerAlign.default ?? null)
                : null);

        const resolvedHeaderJustify = rawHeaderAlign === 'left'
            ? 'flex-start'
            : rawHeaderAlign === 'center'
                ? 'center'
                : rawHeaderAlign === 'right'
                    ? 'flex-end'
                    : (header.column.id === 'hierarchy' ? 'flex-start' : isMeasureSubHeader ? 'flex-end' : 'center');

        const resolvedHeaderTextAlign = rawHeaderAlign === 'left'
            ? 'left'
            : rawHeaderAlign === 'center'
                ? 'center'
                : rawHeaderAlign === 'right'
                    ? 'right'
                    : (header.column.id === 'hierarchy' ? 'left' : isMeasureSubHeader ? 'right' : 'center');

        const sortedHeaderStyle = !isGroupHeader && isSorted ? {
            background: theme.sortedHeaderBg || theme.select,
            borderBottom: `${sortIndicatorMode === 'underline' ? '2px' : '1px'} solid ${theme.sortedHeaderBorder || theme.primary}`,
            color: theme.sortedHeaderText || theme.primary,
            fontWeight: 700
        } : {};

        const isHeaderSelected = !isGroupHeader && selectedCols.has(header.column.id);
        const interactionOverlayStyle = !isGroupHeader && (isFocusedHeader || isHeaderSelected || isResizingColumn)
            ? { boxShadow: `inset 0 0 0 1px ${theme.primary}` }
            : {};

        const sortIconColor = isSorted ? (theme.sortedHeaderText || theme.primary) : theme.textSec;
        const headerBaseBackground = isHierarchyHeader
            ? (theme.hierarchyBg || theme.headerSubtleBg || theme.headerBg)
            : theme.headerBg;

        const headerLabel = typeof header.column.columnDef.header === 'string'
            ? (header.column.columnDef.meta?.preserveHeaderLabel
                ? header.column.columnDef.header
                : formatDisplayLabel(header.column.columnDef.header))
            : String(header.column.id);

        const sortAriaDescription = isSorted
            ? ` Sorted ${isSorted === 'desc' ? 'descending' : 'ascending'}${hasSortPriority ? ` with priority ${sortIndex + 1}` : ''}${isAbsoluteSort ? ' by absolute value' : ''}.`
            : '';

        const sortInstruction = localize('headerSortInstruction', 'Click or press Alt+Up/Down to sort.');
        const moveInstruction = localize('headerMoveInstruction', 'Press Ctrl+Left or Ctrl+Right to move. Press Alt+Shift+Left or Alt+Shift+Right to pin.');
        const headerAriaLabel = localize('headerAriaLabel', '{label}.{sort} {sortInstruction} {moveInstruction}', {
            label: headerLabel,
            sort: sortAriaDescription,
            sortInstruction,
            moveInstruction,
        });

        // Calculate sticky style for pinned headers using the hook
        const stickyStyle = disableSticky
            ? { background: mergeStateStyles({ background: headerBaseBackground }, sortedHeaderStyle, headerFormatStyle).background }
            : getHeaderStickyStyle(
                header,
                level,
                renderSection,
                mergeStateStyles({ background: headerBaseBackground }, sortedHeaderStyle, headerFormatStyle).background
            );

        const headerStateStyle = mergeStateStyles(
            styles.headerCell,
            sortedHeaderStyle,
            stickyStyle,
            interactionOverlayStyle
        );

        if (headerRenderMeta && headerRenderMeta.coveredByPlaceholder) {
            return (
                <div
                    key={header.id}
                    aria-hidden="true"
                    data-header-spacer="true"
                    style={{
                        width: headerWidth,
                        minWidth: headerWidth,
                        flexShrink: 0,
                        pointerEvents: 'none',
                        borderBottom: 'none',
                    }}
                />
            );
        }

        const spanTargetHeight = (headerRenderMeta && headerRenderMeta.spanHeight !== undefined && Number.isFinite(headerRenderMeta.spanHeight) && headerRenderMeta.spanHeight > 0)
            ? headerRenderMeta.spanHeight
            : (effectiveHeaderHeight * headerRowSpan);

        const isSpanningHeaderCell = isSpanningLeaf && headerRowSpan > 1;
        const computedHeaderHeight = isSpanningHeaderCell ? spanTargetHeight : effectiveHeaderHeight;
        const headerPadding = toFiniteNumber(theme.headerPaddingX, toFiniteNumber(theme.cellPaddingX, 12)) ?? 12;
        const compactHeaderControls = headerControlsMode === 'hover' && !isGroupHeader && !isEmptyPlaceholder
            && headerWidth < headerPadding * 2 + 92;
        const compactActionsHeight = Math.max(0, Math.min(16, Math.floor(computedHeaderHeight / 2) - 1));
        // The whole header is draggable; the grip is only an affordance. It sits
        // in the left padding, out of the label's flow, and appears on hover, so
        // it never costs label width.
        const dragControl = headerControlsMode !== 'never' && !isEmptyPlaceholder && !isGroupHeader && header.column.id !== '__row_number__' && header.column.id !== 'hierarchy' && (
            <span
                className="sp-header-drag-handle"
                style={{ color: theme.textSec }}
                title="Drag to reorder"
                aria-hidden="true"
            >⠿</span>
        );
        const isColumnFilterActive = Boolean(filterColumnId && filters[filterColumnId]);
        const filterControl = headerControlsMode !== 'never' && !isGroupHeader && filterColumnId && header.column.id !== '__row_number__' && !isEmptyPlaceholder && (
            <div
                className="sp-header-control"
                onClick={(e) => {
                    e.stopPropagation();
                    handleFilterClick(e, filterColumnId);
                }}
                onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        e.stopPropagation();
                        handleFilterClick(e, filterColumnId);
                    }
                }}
                role="button"
                tabIndex={0}
                data-pivot-filter-owner={filterOwner}
                style={{
                    display:'flex',
                    alignItems: 'center',
                    padding: '2px',
                    borderRadius: '4px',
                    background: filters[filterColumnId] ? theme.select : 'transparent',
                    color: filters[filterColumnId] ? theme.primary : 'inherit'
                }}
                aria-label={localize('filterColumn', 'Filter Column')}
                title={localize('filterColumn', 'Filter Column')}
            >
                <Icons.Filter/>
            </div>
        );
        const absoluteSortBadge = shouldShowAbsoluteSortBadge && (
            <span
                className={absoluteSortBadgeHoverOnly ? 'sp-header-control sp-header-badge' : 'sp-header-badge'}
                style={absoluteSortBadgeStyle}
                title="Absolute value sort"
            >|x|</span>
        );
        const columnMenu = headerControlsMode !== 'never' && !isEmptyPlaceholder && !isGroupHeader && (
            <div
                className="sp-header-control"
                onClick={(e) => { e.stopPropagation(); handleHeaderContextMenu(e, header.column.id, header, level); }}
                onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        e.stopPropagation();
                        handleHeaderContextMenu(e, header.column.id, header, level);
                    }
                }}
                role="button"
                tabIndex={0}
                style={moreVertStyle}
                aria-label={localize('moreColumnOptions', 'More Column Options')}
                title={localize('moreColumnOptions', 'More Column Options')}
            >
                <Icons.MoreVert/>
            </div>
        );
        // Control placement. 'always': controls sit inline after the label.
        // 'hover': they live in an overlay cluster that appears over the
        // label's far end, so revealing them never reflows or re-truncates the
        // label. An active filter stays visible inline in every mode.
        const usesHoverCluster = headerControlsMode === 'hover' && !compactHeaderControls && !isGroupHeader && !isEmptyPlaceholder;
        const inlineFilterControl = compactHeaderControls
            ? (isColumnFilterActive ? filterControl : null)
            : (headerControlsMode === 'always' || isColumnFilterActive ? filterControl : null);
        const inlineAbsoluteSortBadge = absoluteSortBadgeHoverOnly ? null : absoluteSortBadge;
        const inlineColumnMenu = headerControlsMode === 'always' ? columnMenu : null;
        const hoverActionCluster = usesHoverCluster && (columnMenu || (!isColumnFilterActive && filterControl) || (absoluteSortBadgeHoverOnly && absoluteSortBadge)) ? (
            <div
                className="sp-header-actions"
                data-side={resolvedHeaderJustify === 'flex-end' ? 'left' : 'right'}
            >
                {!isColumnFilterActive && filterControl}
                {absoluteSortBadgeHoverOnly && absoluteSortBadge}
                {columnMenu}
            </div>
        ) : null;
        const headerCellElement = (
            <div key={isSpanningHeaderCell ? undefined : header.id} style={{
                ...headerStateStyle,
                width: headerWidth,
                minWidth: headerWidth,
                flexShrink: 0,
                height: isSpanningHeaderCell
                    ? computedHeaderHeight
                    : (effectiveHeaderWrap ? 'auto' : computedHeaderHeight),
                minHeight: computedHeaderHeight,
                cursor: isEmptyPlaceholder ? 'default' : 'pointer',
                // Position is handled by getHeaderStickyStyle or spanning wrapper
                position: isSpanningHeaderCell ? 'absolute' : (headerStateStyle.position || 'relative'),
                ...(isSpanningHeaderCell ? {
                    top: 0,
                    left: 0,
                    zIndex: Math.max(Number(headerStateStyle.zIndex || 0), 6),
                } : {}),
                ...(theme.headerFontSize !== undefined && theme.headerFontSize !== null ? { fontSize: toCssPx(theme.headerFontSize, undefined) } : {}),
                ...(theme.headerFontWeight !== undefined && theme.headerFontWeight !== null ? { fontWeight: theme.headerFontWeight } : {}),
                ...(theme.headerTextTransform !== undefined && theme.headerTextTransform !== null ? { textTransform: theme.headerTextTransform } : {}),
                ...(theme.headerLetterSpacing !== undefined && theme.headerLetterSpacing !== null ? {
                    letterSpacing: typeof theme.headerLetterSpacing === 'number' ? `${theme.headerLetterSpacing}px` : theme.headerLetterSpacing,
                } : {}),
                ...(isTotalGroupHeader ? {
                    background: theme.totalBgStrong || (theme.totalBg || theme.select),
                    color: theme.totalTextStrong || theme.totalText || theme.primary,
                    fontWeight: theme.totalFontWeight ?? 700,
                } : isHierarchyHeader ? {
                    background: theme.hierarchyBg || theme.headerSubtleBg || theme.headerBg,
                    color: theme.text,
                } : isGroupHeader && !isSorted ? {
                    background: theme.headerGroupBg || (isDarkTheme(theme) ? theme.headerBg : (theme.headerSubtleBg || '#F9FAFB')),
                    ...(theme.headerGroupText ? { color: theme.headerGroupText } : {}),
                    ...(theme.headerGroupFontSize !== undefined && theme.headerGroupFontSize !== null ? { fontSize: toCssPx(theme.headerGroupFontSize, undefined) } : {}),
                } : {}),
                ...(isMeasureSubHeader ? {
                    fontWeight: theme.headerFontWeight !== undefined ? theme.headerFontWeight : (isUnderTotalGroup ? 700 : 500),
                    textTransform: theme.headerTextTransform !== undefined ? theme.headerTextTransform : 'uppercase',
                    letterSpacing: theme.headerLetterSpacing !== undefined && theme.headerLetterSpacing !== null
                        ? (typeof theme.headerLetterSpacing === 'number' ? `${theme.headerLetterSpacing}px` : theme.headerLetterSpacing)
                        : '0.04em',
                    color: isUnderTotalGroup ? (theme.totalTextStrong || theme.primary) : (theme.textSec || theme.text),
                    background: isUnderTotalGroup ? (theme.totalBgStrong || theme.totalBg || theme.select) : undefined,
                } : {}),
                ...(isEmptyPlaceholder ? { borderBottom: 'none', cursor: 'default' } : {}),
                ...headerFormatStyle
            }}
            data-header-column-id={String(header.column.id)}
            data-header-row-span={headerRowSpan > 1 ? headerRowSpan : undefined}
            data-pinned={isPinned || undefined}
            role="columnheader"
            aria-sort={isSorted || 'none'}
            aria-label={headerAriaLabel}
            tabIndex={0}
            onKeyDown={(e) => {
                if (isEmptyPlaceholder) return;
                if (e.altKey && !e.shiftKey && (e.key === 'ArrowUp' || e.key === 'ArrowDown')) {
                    e.preventDefault();
                    header.column.toggleSorting(e.key === 'ArrowDown', e.shiftKey);
                    return;
                }
                if (!isGroupHeader && (e.ctrlKey || e.metaKey) && !e.altKey && (e.key === 'ArrowLeft' || e.key === 'ArrowRight')) {
                    e.preventDefault();
                    if (typeof onHeaderKeyboardMove === 'function') {
                        onHeaderKeyboardMove(header.column.id, e.key === 'ArrowLeft' ? -1 : 1);
                    }
                    return;
                }
                if (!isGroupHeader && e.altKey && e.shiftKey && (e.key === 'ArrowLeft' || e.key === 'ArrowRight' || e.key === 'ArrowDown')) {
                    e.preventDefault();
                    if (typeof onHeaderKeyboardPin === 'function') {
                        const side = e.key === 'ArrowLeft' ? 'left' : (e.key === 'ArrowRight' ? 'right' : false);
                        onHeaderKeyboardPin(header.column.id, side);
                    }
                }
            }}
            draggable={!isEmptyPlaceholder && !isGroupHeader && header.column.id !== '__row_number__' && !header.column.getIsResizing()}
            onDragStart={(e) => {
                // Prevent drag when resizing
                if (header.column.getIsResizing()) {
                    e.preventDefault();
                    return;
                }
                if (!isGroupHeader && header.column.id !== '__row_number__') {
                    onDragStart(e, header.column.id, 'cols', -1);
                }
            }}
            onDragOver={(e) => {
                if (typeof onHeaderDragOver === 'function') {
                    onHeaderDragOver(e, header.column.id, header);
                }
            }}
            onDrop={(e) => {
                if (typeof onHeaderDrop === 'function') {
                    onHeaderDrop(e, header.column.id, header);
                }
            }}
            onDragEnd={(e) => {
                if (typeof onHeaderDragEnd === 'function') {
                    onHeaderDragEnd(e, header.column.id, header);
                }
            }}
            onContextMenu={(e) => handleHeaderContextMenu(e, header.column.id, header, level)}
            onMouseEnter={() => setHoveredHeaderId(header.column.id)}
            onMouseLeave={() => setHoveredHeaderId((current: InteropValue) => (current === header.column.id ? null : current))}
            onFocus={() => setFocusedHeaderId(header.column.id)}
            onBlur={(e) => {
                if (!e.currentTarget.contains(e.relatedTarget)) {
                    setFocusedHeaderId((current: InteropValue) => (current === header.column.id ? null : current));
                }
            }}
            onClick={isEmptyPlaceholder ? undefined : (e) => {
                if (Date.now() - lastResizeEndedAtRef.current < 180) return;
                const toggleSort = header.column.getToggleSortingHandler();
                if (typeof toggleSort === 'function') toggleSort(e);
            }}>
                <div style={{
                    ...headerContentBaseStyle,
                    justifyContent: resolvedHeaderJustify,
                    textAlign: resolvedHeaderTextAlign,
                }}
                data-header-content="true"
                data-header-column-id={String(header.column.id)}>
                {(() => {
                    const rawHeaderLabel = typeof header.column.columnDef.header === 'string'
                        ? header.column.columnDef.header
                        : null;

                    const fullHeaderLabel = rawHeaderLabel === null
                        ? null
                        : (header.column.columnDef.meta?.preserveHeaderLabel
                            ? rawHeaderLabel
                            : formatDisplayLabel(rawHeaderLabel));

                    const configuredShortLabel = header.column.columnDef.meta?.shortLabel || null;
                    const headerPadPx = headerPadding * 2 + 8;
                    const visibleControlsReserve = (
                        (!isGroupHeader && isSorted && sortIndicatorMode === 'arrow' ? SORT_ARROW_SIZE + HEADER_ITEM_GAP : 0)
                        + (shouldShowSortPriorityBadge && showSortPriorityBadge ? 18 : 0)
                        + (shouldShowAbsoluteSortBadge && !absoluteSortBadgeHoverOnly && !compactHeaderControls ? 26 : 0)
                        + (headerControlsMode === 'always' && !isGroupHeader && !isEmptyPlaceholder ? 34 : 0)
                    );

                    const availableHeaderTextWidth = Math.max(0, headerWidth - headerPadPx - visibleControlsReserve);
                    const useShortHeaderLabel = Boolean(
                        fullHeaderLabel !== null
                        && configuredShortLabel
                        && (
                            headerWidth < 80
                            || (effectiveHeaderWrap
                                ? (
                                    measureLongestHeaderWord(fullHeaderLabel, measureHeaderLabelWidth) > availableHeaderTextWidth
                                    || measureHeaderLabelWidth(fullHeaderLabel) > availableHeaderTextWidth * 2
                                )
                                : measureHeaderLabelWidth(fullHeaderLabel) > availableHeaderTextWidth)
                        )
                    );

                    const displayedHeaderLabel = useShortHeaderLabel ? configuredShortLabel : fullHeaderLabel;
                    const customHeader = publicRowPresentation?.headerRenderer;
                    return (
                        <span
                            style={{ ...headerTextStyle, textAlign: resolvedHeaderTextAlign }}
                            title={useShortHeaderLabel && fullHeaderLabel ? fullHeaderLabel : undefined}
                            data-header-text="true"
                        >
                            {isEmptyPlaceholder ? null : (displayedHeaderLabel !== null
                                ? (customHeader
                                    ? <CellErrorBoundary resetKey={header.id}>
                                        <SafeCellContent render={() => customHeader({ colId: String(header.column.id), label: displayedHeaderLabel })} />
                                      </CellErrorBoundary>
                                    : displayedHeaderLabel)
                                : flexRender(header.column.columnDef.header, customHeader ? {
                                    ...header.getContext(), publicHeaderRenderer: customHeader,
                                } : header.getContext()))}
                        </span>
                    );
                })()}

                {pivotOrder && <span data-pivot-column-order={pivotOrder.direction} title={`Column order: ${pivotOrder.mode} ${pivotOrder.direction}`} style={{ color: theme.primary, fontSize: '12px' }}>{pivotOrder.direction === 'asc' ? '↑' : '↓'}</span>}
                {inlineFilterControl}

                {!isGroupHeader && isSorted && sortIndicatorMode === 'arrow' && (
                    <span style={{display: 'inline-flex', alignItems: 'center', color: sortIconColor, flexShrink: 0}}>
                        {isSorted === 'asc' ? <Icons.SortAsc/> : <Icons.SortDesc/>}
                    </span>
                )}
                {shouldShowSortPriorityBadge && showSortPriorityBadge && (
                    <span style={sortPriorityBadgeStyle} title={`Sort priority ${sortIndex + 1}`}>{sortIndex + 1}</span>
                )}
                {inlineAbsoluteSortBadge}

                {inlineColumnMenu}
                </div>

                {dragControl}

                {hoverActionCluster}

                {compactHeaderControls && (
                    <div className="sp-header-compact-actions" style={{ height: compactActionsHeight }}>
                        {!isColumnFilterActive && filterControl}
                        {absoluteSortBadgeHoverOnly && absoluteSortBadge}
                        {columnMenu}
                    </div>
                )}

                {!isGroupHeader && !isEmptyPlaceholder && activeFilterCol === filterColumnId
                    && activeFilterOwner === filterOwner && (
                    <FilterPopover
                    column={isHierarchyHeader ? { id: filterColumnId, header: headerText } : header.column}
                    anchorEl={filterAnchorEl}
                    onClose={closeFilterPopover}
                    onFilter={ (type: InteropValue, val: InteropValue) => handleHeaderFilter(filterColumnId, type, val)}
                    currentFilter={filters[filterColumnId]}
                    options={activeFilterCol === filterColumnId ? activeFilterOptions : []}
                    optionMeta={activeFilterCol === filterColumnId ? activeFilterOptionMeta : null}
                    onSearchOptions={serverSide ?  (search: InteropValue) => requestFilterOptions && requestFilterOptions(filterColumnId, { search, offset: 0 }) : undefined}
                    onLoadMoreOptions={serverSide ?  (search: InteropValue, offset: number) => requestFilterOptions && requestFilterOptions(filterColumnId, { search, offset }) : undefined}
                    theme={theme}
                    />
                )}
                {!isGroupHeader && filterColumnId && filters[filterColumnId] && filters[filterColumnId].conditions && (
                <div style={{fontSize: '10px', color: theme.primary, paddingTop: '2px', textAlign: 'center'}}>
                    {filters[filterColumnId].conditions.map((c: InteropValue) => `${c.type}: ${c.value}${c.caseSensitive ? ' (Match Case)' : ''}`).join(` ${filters[filterColumnId].operator} `)}
                </div>
                )}

                {dragOverHeaderId === header.column.id && (
                    <div style={{
                        position: 'absolute' as const,
                        top: 0, bottom: 0,
                        [dragOverSide === 'before' ? 'left' : 'right']: 0,
                        width: '2px',
                        background: theme.primary,
                        zIndex: 200,
                        pointerEvents: 'none',
                    }} />
                )}

                {header.column.getCanResize() && <div
                    className="sp-resize-handle"
                    data-resizing={isResizeHandleVisible ? 'true' : undefined}
                    onMouseDown={(e) => {
                        e.preventDefault();
                        e.stopPropagation();
                        if (typeof window !== 'undefined') {
                            const markResizeDone = () => {
                                lastResizeEndedAtRef.current = Date.now();
                            };
                            window.addEventListener('mouseup', markResizeDone, { once: true, capture: true });
                        }
                        header.getResizeHandler()(e);
                    }}
                    onTouchStart={(e) => {
                        e.stopPropagation();
                        e.preventDefault();
                        header.getResizeHandler()(e);
                    }}
                    onClick={(e) => e.stopPropagation()}
                    onDoubleClick={(e) => {
                        e.stopPropagation();
                        autoSizeColumn(header.column.id);
                    }}
                    style={{
                        position: 'absolute' as const,
                        right: -6,
                        top: 0,
                        bottom: 0,
                        width: 14,
                        cursor: 'col-resize',
                        touchAction: 'none',
                        zIndex: 4,
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'center',
                        background: 'transparent',
                    }}
                >
                    <span
                        className="sp-resize-pill"
                        aria-hidden="true"
                        style={{
                            width: '2px',
                            height: isResizeHandleVisible ? '100%' : '58%',
                            borderRadius: '999px',
                            background: isResizeHandleVisible ? theme.primary : theme.border,
                            opacity: isResizeHandleVisible ? 1 : 0.35,
                            pointerEvents: 'none',
                        }}
                    />
                </div>}
            </div>
        );

        if (isSpanningHeaderCell) {
            return (
                <div
                    key={header.id}
                    data-header-span-slot="true"
                    style={{
                        width: headerWidth,
                        minWidth: headerWidth,
                        flexShrink: 0,
                        position: 'relative',
                        height: '100%',
                    }}
                >
                    {headerCellElement}
                </div>
            );
        }

        return headerCellElement;
    }, [
        theme,
        isDarkTheme,
        styles.headerCell,
        rowHeight,
        effectiveHeaderHeight,
        effectiveHeaderWrap,
        gridBorders,
        rowFields,
        // tableRef, hoveredHeaderIdRef, focusedHeaderIdRef are stable refs —
        // read at call time, not listed as deps (identity never changes).
        selectedCols,
        filters,
        activeFilterCol,
        activeFilterOwner,
        filterAnchorEl,
        activeFilterOptions,
        activeFilterOptionMeta,
        autoSizeColumn,
        handleHeaderContextMenu,
        getPivotColumnSortField,
        getPivotColumnSortState,
        handleFilterClick,
        handleHeaderFilter,
        requestFilterOptions,
        closeFilterPopover,
        setHoveredHeaderId,
        setFocusedHeaderId,
        onDragStart,
        onHeaderDrop,
        onHeaderDragOver,
        onHeaderDragEnd,
        onHeaderKeyboardMove,
        onHeaderKeyboardPin,
        dragOverHeaderId,
        dragOverSide,
        localize,
        getHeaderStickyStyle,
        leftColIdSet,
        rightColIdSet,
        centerColIdSet,
        leafColumnsCacheRef,
        headerContentBaseStyle,
        headerTextStyle,
        moreVertStyle,
        publicRowPresentation?.headerRenderer,
        sortPriorityBadgeStyle,
        absoluteSortBadgeStyle,
        measureHeaderLabelWidth,
        resolveHeaderFormatStyle,
        sortOptions,
        sortingSignature,
        wrapHeaders,
        table,
        selectedRowKeys,
        toggleRowCheckbox,
        rowCheckboxMode,
    ]);
    return { renderHeaderCell };
}
