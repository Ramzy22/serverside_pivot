import type { InteropValue } from '../interop';
import { useCallback } from 'react';
import React from 'react';
import { flexRender } from '@tanstack/react-table';
import { buildEditedCellVisualStyle, mergeStateStyles, withAlpha, resolveDepthToken } from '../../utils/styles';
import { formatDisplayLabel } from '../../utils/helpers';
import { EDITED_CELL_FORMAT_KEY } from '../../utils/formatting';
import { CellErrorBoundary, SafeCellContent } from '../../presentation/safeCellContent';
import { normalizeDataBarVariant, resolveDataBarMaximum } from '../../utils/dataBars';
import type { useCellStyles } from './useCellStyles';
import type { RenderHelpersOptions } from './options';

const LazyLiveCellDisplay = React.lazy(() =>
    import(/* webpackChunkName: "pivot-live" */ '../../components/LiveCellDisplay')
        .then(module => ({ default: module.LiveCellDisplay }))
);

export interface CellRenderOptions {
    disableSticky?: boolean;
    rowSpan?: { rowSpan: number; height?: number; hidden?: boolean } | null;
}

export function useCellRenderers(
    options: RenderHelpersOptions,
    cellStyles: ReturnType<typeof useCellStyles>,
) {
    const {
        serverSide, selectedCells, fillRange, dragStart, theme, getStickyStyle, isDarkTheme,
        handleCellMouseDown, handleCellMouseEnter, onApiCellClick, publicSelectedRowIds, rowApiRenderRevision,
        publicRowPresentation, handleContextMenu, handleFillMouseDown, visibleLeafColIndexMap, lastSelected,
        getConditionalStyle, tableRef, fontFamily, dataBarsColumns, dataBarMaximums, dataBarVariant,
        colorScaleStats, cellFormatRules, resolveEditedCellMarker, resolveCellDisplayValue, editedCellEpoch,
        table, selectedRowKeys, liveSubscriptionStore = null
    } = options;
    const {
        baseCellStyle, selectedOverlayRef, selectedEditedOverlayRef, focusOverlayRef, fillOverlayRef,
        fillHandleStyle, grandTotalBorderStyle, themeBgs, EMPTY_STYLE, DATA_BAR_SPAN_STYLE,
        SKELETON_CELL_STYLE
    } = cellStyles;

    const renderResolvedCell = useCallback((cellLike: InteropValue, virtualRowIndex: number, isVirtualRow = false, renderOptions: CellRenderOptions = {}) => {
        if (!cellLike) return null;
        const disableSticky = !!renderOptions.disableSticky;
        const row = cellLike.row;
        const col = cellLike.column;
        const isPublicRowSelected = publicSelectedRowIds?.has(String(row.id));
        const rowSpanState = renderOptions.rowSpan || null;
        const rowSpanHeight = rowSpanState && rowSpanState.rowSpan > 1 && Number(rowSpanState.height) > 0
            ? Number(rowSpanState.height)
            : null;
        if (rowSpanState && rowSpanState.hidden) {
            return (
                <div
                    key={cellLike.id}
                    role="gridcell"
                    aria-hidden="true"
                    data-rowid={row.id}
                    data-colid={col.id}
                    data-rowspan-hidden="true"
                    style={{
                        ...baseCellStyle,
                        width: col.getSize(),
                        height: '100%',
                        visibility: 'hidden',
                        pointerEvents: 'none',
                    }}
                />
            );
        }

        const colIndex = visibleLeafColIndexMap.get(col.id) ?? -1;
        const isReportConfigGutter = Boolean(col.columnDef && col.columnDef.meta && col.columnDef.meta.reportConfigGutter);
        const isHierarchy = col.id === 'hierarchy';
        const colParentHeader = col.parent && typeof col.parent.columnDef?.header === 'string' ? col.parent.columnDef.header : '';
        const isTotalCol = !isHierarchy && !isReportConfigGutter && (colParentHeader === 'Grand Total' || colParentHeader.startsWith('Grand Total'));
        const isSelected = !isReportConfigGutter && Object.prototype.hasOwnProperty.call(
            selectedCells || {},
            `${row.id}:${col.id}`
        );

        const isLastSelected = lastSelected && (lastSelected.rowId === undefined ? lastSelected.rowIndex === virtualRowIndex : lastSelected.rowId === row.id) && (lastSelected.colId === undefined ? lastSelected.colIndex === colIndex : lastSelected.colId === col.id);
        let isFillSelected = false;
        if (fillRange && dragStart) {
             if (virtualRowIndex >= fillRange.rStart && virtualRowIndex <= fillRange.rEnd && colIndex >= fillRange.cStart && colIndex <= fillRange.cEnd) {
                 isFillSelected = true;
             }
        }

        const rowPath = row.original && row.original._path ? row.original._path : row.id;
        const cellKey = `${rowPath}:::${col.id}`;
        const rawCellValue = cellLike.getValue();
        const preserveAccessorDisplayValue = Boolean(
            col.columnDef
            && col.columnDef.meta
            && col.columnDef.meta.preserveAccessorDisplayValue
        );

        const resolvedCellValue = preserveAccessorDisplayValue
            ? rawCellValue
            : (
                typeof resolveCellDisplayValue === 'function'
                    ? resolveCellDisplayValue(rowPath, col.id, rawCellValue)
                    : rawCellValue
            );
        const node = publicRowPresentation?.nodes.get(String(row.id));
        const customCellClass = node && !isReportConfigGutter && !col.columnDef?.meta?.isSchemaPlaceholder
            ? publicRowPresentation?.getCellClass?.(node, col.id, resolvedCellValue)
            : undefined;

        const displayCellLike = {
            ...cellLike,
            getValue: () => resolvedCellValue,
            renderValue: () => (resolvedCellValue ?? null),
        };

        const baseCellContext = typeof cellLike.getContext === 'function'
            ? cellLike.getContext()
            : {};

        const displayCellContext = {
            ...baseCellContext,
            cell: displayCellLike,
            getValue: displayCellLike.getValue,
            renderValue: displayCellLike.renderValue,
            ...(node && (publicRowPresentation?.cellRenderers || publicRowPresentation?.hierarchyInnerRenderer) ? {
                publicCell: { node, cellRenderers: publicRowPresentation.cellRenderers, hierarchyInnerRenderer: publicRowPresentation.hierarchyInnerRenderer },
            } : {}),
        };
        displayCellLike.getContext = () => displayCellContext;

        const cellFmt = cellFormatRules && cellFormatRules[cellKey];
        const editedCellFmt = cellFormatRules && cellFormatRules[EDITED_CELL_FORMAT_KEY];
        const editedMarker = typeof resolveEditedCellMarker === 'function'
            ? resolveEditedCellMarker(rowPath, col.id)
            : null;

        const isGrandTotalRow = !!(row.original && row.original._isTotal);
        const reportFormat = row.original
            && row.original._reportFormat
            && typeof row.original._reportFormat === 'object'
            && !isReportConfigGutter
            ? row.original._reportFormat
            : null;

        const reportCellStyle: React.CSSProperties = reportFormat ? {} : EMPTY_STYLE;
        if (reportFormat && reportFormat.rowColor) {
            reportCellStyle.background = reportFormat.rowColor;
        }
        if (reportFormat && reportFormat.borderStyle) {
            const reportBorderWidth = Number.isFinite(Number(reportFormat.borderWidth))
                ? Math.max(1, Number(reportFormat.borderWidth))
                : 1;
            reportCellStyle.border = `${reportBorderWidth}px ${reportFormat.borderStyle} ${reportFormat.borderColor || theme.border}`;
        }

        const depth = Number(row.original && row.original.depth !== undefined ? row.original.depth : (row.depth || 0));
        const isGroupRow = !isGrandTotalRow && (Boolean(row.original && row.original._has_children) || (typeof row.getIsGrouped === 'function' && row.getIsGrouped()) || Boolean(row.subRows && row.subRows.length > 0) || (typeof row.getCanExpand === 'function' && row.getCanExpand()));
        const groupRowBg = isGroupRow ? resolveDepthToken(theme.groupBg, depth, null) : null;
        const groupRowText = isGroupRow ? resolveDepthToken(theme.groupText, depth, null) : null;
        const groupRowWeight = isGroupRow ? resolveDepthToken(theme.groupFontWeight, depth, null) : null;
        const themeBackground = isGrandTotalRow
            ? themeBgs.grandTotal
            : isTotalCol
                ? themeBgs.total
                : isReportConfigGutter
                    ? (theme.background || theme.surfaceBg || '#fff')
                    : groupRowBg
                        ? groupRowBg
                        : (!isGroupRow && theme.leafBg)
                            ? theme.leafBg
                            : (isHierarchy ? themeBgs.hierarchy : themeBgs.normal);

        const isSparklineCol = Boolean(col.columnDef?.meta?.isSparklineSummary);
        const condStyle = (isReportConfigGutter || isSparklineCol) ? EMPTY_STYLE : getConditionalStyle(col.id, resolvedCellValue, row.original, row.id);
        const editedVisualStyle = editedMarker
            ? buildEditedCellVisualStyle(theme, editedCellFmt, editedMarker, { emphasizeText: true })
            : null;

        const editedBaseStyle = editedVisualStyle || EMPTY_STYLE;
        const hasExplicitCellBg = Boolean(
            (cellFmt && cellFmt.bg)
            || condStyle?.background
            || condStyle?.backgroundColor
            || editedVisualStyle
            || isSelected
            || isGrandTotalRow
            || isTotalCol
            || reportCellStyle.background
        );

        const stickyBaseStyle = cellFmt && cellFmt.bg
            ? mergeStateStyles({ background: themeBackground }, reportCellStyle, condStyle, editedBaseStyle, { background: cellFmt.bg })
            : mergeStateStyles({ background: themeBackground }, reportCellStyle, condStyle, editedBaseStyle);

        const resolvedStickyBg = (!hasExplicitCellBg && !isReportConfigGutter)
            ? `var(--sp-row-current-bg, ${stickyBaseStyle.background || stickyBaseStyle.backgroundColor || themeBackground})`
            : (stickyBaseStyle.background || stickyBaseStyle.backgroundColor);

        const stickyStyle = disableSticky
            ? { background: resolvedStickyBg }
            : getStickyStyle(cellLike.column, resolvedStickyBg);

        const selectionOverlayStyle = isSelected
            ? (editedMarker ? selectedEditedOverlayRef : selectedOverlayRef)
            : EMPTY_STYLE;

        const cellStateStyle = mergeStateStyles(
            stickyBaseStyle,
            stickyStyle,
            selectionOverlayStyle,
            isLastSelected ? focusOverlayRef : EMPTY_STYLE,
            isFillSelected ? fillOverlayRef : EMPTY_STYLE,
        );

        const shouldUseHoverTint = Boolean(
            hasExplicitCellBg
            && !isSelected
            && !isReportConfigGutter
            && (!cellStateStyle.background || (
                typeof cellStateStyle.background === 'string'
                && !cellStateStyle.background.includes('gradient(')
                && !cellStateStyle.background.includes('url(')
            ))
        );

        let finalCellStateStyle = cellStateStyle;
        if (shouldUseHoverTint && typeof cellStateStyle.background === 'string') {
            const { background: bgValue, ...restCellStateStyle } = cellStateStyle;
            finalCellStateStyle = { ...restCellStateStyle, backgroundColor: bgValue };
        }

        const cellTextAlign = cellFmt && ['left', 'center', 'right'].includes(cellFmt.textAlign)
            ? cellFmt.textAlign
            : null;

        const cellJustifyContent = cellTextAlign === 'left'
            ? 'flex-start'
            : (cellTextAlign === 'center' ? 'center' : (cellTextAlign === 'right' ? 'flex-end' : null));

        const cellBorderStyle = cellFmt && cellFmt.borderStyle
            ? {
                border: `${Math.max(1, Math.min(5, Number(cellFmt.borderWidth) || 1))}px ${cellFmt.borderStyle} ${cellFmt.borderColor || theme.border}`,
            }
            : EMPTY_STYLE;

        let cellContent;
        if (col.id === '__row_number__' && isVirtualRow) {
            cellContent = (row.original && typeof row.original.__virtualIndex === 'number')
                ? row.original.__virtualIndex + 1
                : (typeof row.index === 'number' ? row.index + 1 : virtualRowIndex + 1);
        } else {
            const rowData = row.original || {};
            const hasFetchedColumn = Object.prototype.hasOwnProperty.call(rowData, col.id);
            const showPendingColumnPlaceholder = (
                serverSide &&
                !!rowData.__colPending &&
                !isHierarchy &&
                !isReportConfigGutter &&
                col.id !== '__row_number__' &&
                !hasFetchedColumn
            );

            if (showPendingColumnPlaceholder) {
                cellContent = <span aria-hidden="true" style={SKELETON_CELL_STYLE} />;
            } else {
                const resetValue = resolvedCellValue === null || typeof resolvedCellValue !== 'object'
                    ? String(resolvedCellValue)
                    : '';
                const renderTemplate = col.columnDef.cell;
                cellContent = (
                    <CellErrorBoundary resetKey={`${cellLike.id}:${editedCellEpoch}:${resetValue}`}>
                        <SafeCellContent render={() => {
                            const context = displayCellLike.getContext();
                            // A selection update can rebuild the column templates during mousedown.
                            // Keep the rendered target mounted until the browser dispatches click.
                            return onApiCellClick && typeof renderTemplate === 'function'
                                ? renderTemplate(context)
                                : flexRender(renderTemplate, context);
                        }} />
                    </CellErrorBoundary>
                );
                if (
                    liveSubscriptionStore
                    && liveSubscriptionStore.getStatus().active
                    && !isReportConfigGutter
                    && col.id !== '__row_number__'
                    && col.id !== '__row_checkbox__'
                ) {
                    const liveRowKey = String(liveSubscriptionStore.getRowKey(rowData) || row.id || '');
                    if (liveRowKey) {
                        const liveRowLabel = String(rowData._path || rowData._id || row.id || '').replace(/\|\|\|/g, ' › ');
                        const liveColLabel = typeof col.columnDef?.header === 'string' && col.columnDef.header.trim()
                            ? col.columnDef.header.trim()
                            : formatDisplayLabel(col.id);
                        cellContent = (
                            <React.Suspense fallback={cellContent}>
                                <LazyLiveCellDisplay
                                    store={liveSubscriptionStore}
                                    rowKey={liveRowKey}
                                    colId={col.id}
                                    rowLabel={liveRowLabel}
                                    colLabel={liveColLabel}
                                    isHierarchy={isHierarchy}
                                    softStale={Boolean(rowData.__softStale)}
                                    isDark={isDarkTheme(theme)}
                                    theme={theme}
                                    fallbackContent={cellContent}
                                />
                            </React.Suspense>
                        );
                    }
                }
            }
        }

        // Data bars
        const rawNumValue = resolvedCellValue;
        const dataMeasureAttr = (!isHierarchy && !isReportConfigGutter && col.id !== '__row_number__' && col.id !== '__row_checkbox__')
            ? (col.columnDef?.meta?.measureField || col.id)
            : undefined;

        const hasConfiguredDataBar = Boolean(
            (dataBarsColumns && (
                dataBarsColumns.has(col.id)
                || (dataMeasureAttr && dataBarsColumns.has(dataMeasureAttr))
            ))
            || col.columnDef?.meta?.dataBars
        );

        const isDataBar = !isHierarchy
            && !isReportConfigGutter
            && hasConfiguredDataBar
            && typeof rawNumValue === 'number'
            && !Number.isNaN(rawNumValue)
            && !(row.original && row.original._isTotal);

        const resolvedDataBarVariant = normalizeDataBarVariant(dataBarVariant || theme.dataBarStyle);

        let dataBarEl = null;
        if (isDataBar) {
            const stats = colorScaleStats && colorScaleStats.byCol && colorScaleStats.byCol[col.id];
            const explicitBarMax = dataBarMaximums && (
                dataBarMaximums[col.id] ?? (dataMeasureAttr ? dataBarMaximums[dataMeasureAttr] : undefined)
            );

            const absMax = resolveDataBarMaximum(explicitBarMax, stats);
            if (absMax !== null) {
                const pct = Math.min(1, Math.abs(rawNumValue) / absMax);
                const isNeg = rawNumValue < 0;
                const barOpacity = theme.dataBarOpacity !== undefined && theme.dataBarOpacity !== null ? Number(theme.dataBarOpacity) : null;
                const rawPosColor = theme.dataBarPositive || (isDarkTheme(theme) ? 'rgba(100,180,255,0.22)' : 'rgba(37,99,235,0.13)');
                const rawNegColor = theme.dataBarNegative || (isDarkTheme(theme) ? 'rgba(255,100,100,0.18)' : 'rgba(220,38,38,0.12)');
                const barColor = isNeg
                    ? ((theme.dataBarNegative && Number.isFinite(barOpacity)) ? (withAlpha(rawNegColor, barOpacity, rawNegColor) || rawNegColor) : rawNegColor)
                    : ((theme.dataBarPositive && Number.isFinite(barOpacity)) ? (withAlpha(rawPosColor, barOpacity, rawPosColor) || rawPosColor) : rawPosColor);

                const barBorder = isNeg
                    ? (theme.dataBarNegative ? (withAlpha(rawNegColor, 0.55, rawNegColor) || rawNegColor) : (isDarkTheme(theme) ? 'rgba(255,100,100,0.5)' : 'rgba(220,38,38,0.35)'))
                    : (theme.dataBarPositive ? (withAlpha(rawPosColor, 0.65, rawPosColor) || rawPosColor) : (isDarkTheme(theme) ? 'rgba(100,180,255,0.6)' : 'rgba(37,99,235,0.45)'));
                if (resolvedDataBarVariant === 'underbar') {
                    dataBarEl = (
                        <div
                            aria-hidden="true"
                            data-databar-track="underbar"
                            style={{
                                position: 'absolute' as const,
                                left: '10px',
                                right: '10px',
                                bottom: '4px',
                                height: '3px',
                                borderRadius: '999px',
                                background: isDarkTheme(theme) ? 'rgba(255,255,255,0.09)' : 'rgba(15,23,42,0.08)',
                                overflow: 'hidden',
                                pointerEvents: 'none',
                                zIndex: 0,
                            }}
                        >
                            <div
                                style={{
                                    width: '100%',
                                    height: '100%',
                                    borderRadius: '999px',
                                    transform: `scaleX(${pct})`,
                                    transformOrigin: 'left center',
                                    background: isNeg
                                        ? (theme.dataBarNegative ? barBorder : (isDarkTheme(theme) ? '#FB7185' : '#DC2626'))
                                        : (theme.dataBarPositive ? barBorder : (theme.primary || 'var(--sp-primary, #4F46E5)')),
                                    transition: 'transform var(--sp-dur-base, 200ms) var(--sp-ease-apple, cubic-bezier(0.22, 1, 0.36, 1))',
                                }}
                            />
                        </div>
                    );
                } else {
                    dataBarEl = (
                        <div style={{
                            position: 'absolute' as const,
                            left: 0,
                            top: 0,
                            bottom: 0,
                            width: `${pct * 100}%`,
                            background: barColor,
                            borderRight: pct > 0.01 ? `2px solid ${barBorder}` : 'none',
                            transition: 'opacity var(--sp-dur-fast, 140ms) ease',
                            pointerEvents: 'none',
                            zIndex: 0,
                        }} />
                    );
                }
            }
        }

        const resolvedCellFontFamily = (!isHierarchy && !isReportConfigGutter && col.id !== '__row_number__' && theme.numericFontFamily)
            ? theme.numericFontFamily
            : undefined;

        return (
            <div
                key={cellLike.id}
                role="gridcell"
                aria-selected={isSelected || isPublicRowSelected}
                className={customCellClass}
                data-rowid={row.id}
                data-colid={col.id}
                data-selected-row={isPublicRowSelected ? 'true' : undefined}
                data-measure={dataMeasureAttr}
                data-databar={dataBarEl ? 'true' : undefined}
                data-databar-variant={dataBarEl ? resolvedDataBarVariant : undefined}
                data-grid-cell-tint={shouldUseHoverTint ? 'true' : undefined}
                data-rowspan={rowSpanHeight ? rowSpanState?.rowSpan : undefined}
                data-report-row-selected={isReportConfigGutter && selectedRowKeys?.has(rowPath) ? 'true' : undefined}
                data-report-config-gutter={isReportConfigGutter ? 'true' : undefined}
                onMouseDown={isReportConfigGutter ? undefined : (e) => handleCellMouseDown(e, virtualRowIndex, colIndex, row.id, col.id, resolvedCellValue)}
                // Not onMouseEnter: React skips it when the cell the pointer left was redrawn, so a fast drag kept only its first cell.
                onMouseOver={isReportConfigGutter ? undefined : () => handleCellMouseEnter(virtualRowIndex, colIndex)}
                onClick={!onApiCellClick || isReportConfigGutter ? undefined : (e) => {
                    if (!e.defaultPrevented && window.getSelection?.()?.isCollapsed !== false) {
                        onApiCellClick(String(row.id), col.id, resolvedCellValue, e.nativeEvent);
                    }
                }}
                style={{
                    ...baseCellStyle,
                    ...(resolvedCellFontFamily ? { fontFamily: resolvedCellFontFamily } : {}),
                    width: col.getSize(),
                    height: rowSpanHeight || '100%',
                    minHeight: rowSpanHeight || undefined,
                    alignSelf: rowSpanHeight ? 'flex-start' : undefined,
                    justifyContent: isReportConfigGutter ? 'center' : (cellJustifyContent || (isHierarchy ? 'flex-start' : 'flex-end')),
                    textAlign: cellTextAlign || (isHierarchy ? 'left' : 'right'),
                    fontVariantNumeric: (isHierarchy || isReportConfigGutter) ? undefined : (theme.tabularNums === false ? 'normal' : 'tabular-nums'),
                    fontWeight: cellFmt && cellFmt.bold
                        ? 'bold'
                        : (editedVisualStyle && editedVisualStyle.fontWeight)
                            ? editedVisualStyle.fontWeight
                            : (reportFormat && reportFormat.bold)
                                ? 700
                                : (isGrandTotalRow
                                    ? (theme.totalFontWeight ?? 700)
                                    : isTotalCol
                                        ? 600
                                        : (isGroupRow
                                            ? (groupRowWeight ?? (isHierarchy ? 500 : (theme.leafFontWeight ?? 400)))
                                            : (theme.leafFontWeight ?? 400))),
                    fontStyle: cellFmt && cellFmt.italic
                        ? 'italic'
                        : (editedVisualStyle && editedVisualStyle.fontStyle ? editedVisualStyle.fontStyle : undefined),
                    color: cellFmt && cellFmt.color
                        ? cellFmt.color
                        : (editedVisualStyle && editedVisualStyle.color)
                            ? editedVisualStyle.color
                            : (dataBarEl && theme.dataBarText && theme.dataBarText !== 'inherit')
                                ? theme.dataBarText
                                : isGrandTotalRow
                                    ? themeBgs.grandTotalText
                                    : (isGroupRow && groupRowText)
                                        ? groupRowText
                                        : ((isHierarchy || isReportConfigGutter)
                                            ? (theme.text || undefined)
                                            : (isTotalCol ? themeBgs.totalText : (theme.textSec || theme.text))),
                    ...finalCellStateStyle,
                    ...(isPublicRowSelected && !isSelected ? {
                        backgroundColor: theme.selectedRowBg || theme.select,
                        boxShadow: `inset 0 1px ${theme.selectedRowBorder || theme.primary}, inset 0 -1px ${theme.selectedRowBorder || theme.primary}`,
                    } : {}),
                    position: !disableSticky && cellStateStyle.position === 'sticky' ? 'sticky' : 'relative',
                    zIndex: rowSpanHeight
                        ? Math.max(Number(cellStateStyle.zIndex) || 0, 6)
                        : cellStateStyle.zIndex,
                    ...(isGrandTotalRow ? grandTotalBorderStyle : {}),
                    ...cellBorderStyle,
                    ...(isReportConfigGutter ? {
                        padding: 0,
                        borderLeft: 'none',
                        borderRight: 'none',
                        borderBottom: `1px solid ${theme.border}`,
                        background: theme.background || theme.surfaceBg || '#fff',
                        boxShadow: 'none',
                        color: theme.textSec,
                    } : {}),
                }}
                onContextMenu={isReportConfigGutter ? undefined : e => handleContextMenu(e, resolvedCellValue, col.id, row)}
            >
                {dataBarEl}
                <span style={dataBarEl ? (resolvedDataBarVariant === 'underbar' ? { ...DATA_BAR_SPAN_STYLE, marginBottom: '4px' } : DATA_BAR_SPAN_STYLE) : undefined}>{cellContent}</span>
                {isLastSelected && Object.keys(selectedCells).length === 1 && isSelected && (
                    <div onMouseDown={handleFillMouseDown} style={fillHandleStyle} />
                )}
            </div>
        );
    }, [
        serverSide,
        selectedCells,
        fillRange,
        dragStart,
        theme,
        getStickyStyle,
        isDarkTheme,
        handleCellMouseDown,
        handleCellMouseEnter,
        onApiCellClick,
        publicSelectedRowIds,
        rowApiRenderRevision,
        publicRowPresentation,
        handleContextMenu,
        handleFillMouseDown,
        visibleLeafColIndexMap,
        lastSelected,
        getConditionalStyle,
        dataBarsColumns,
        dataBarMaximums,
    dataBarVariant,
        colorScaleStats,
        cellFormatRules,
        resolveEditedCellMarker,
        resolveCellDisplayValue,
        editedCellEpoch,
        baseCellStyle,
        selectedOverlayRef,
        selectedEditedOverlayRef,
        focusOverlayRef,
        fillOverlayRef,
        fillHandleStyle,
        themeBgs,
        grandTotalBorderStyle,
        EMPTY_STYLE,
        DATA_BAR_SPAN_STYLE,
        SKELETON_CELL_STYLE,
        liveSubscriptionStore,
    ]);

    // --- Helper to Render a single real TanStack Cell with useCallback ---
    const renderCell = useCallback((cell: InteropValue, virtualRowIndex: number, isVirtualRow = false, renderOptions: CellRenderOptions = {}) => {
        if (!cell) return null;
        return renderResolvedCell(cell, virtualRowIndex, isVirtualRow, renderOptions);
    }, [renderResolvedCell]);

    // Render a lightweight pseudo-cell for the currently visible columns only.
    // This avoids forcing TanStack to materialize cells for every leaf column in a row.
    const renderVirtualColumnCell = useCallback((row: InteropValue, column: InteropValue, virtualRowIndex: number, isVirtualRow = false, renderOptions: CellRenderOptions = {}) => {
        if (!row || !column) return null;

        const getValue = () => row.getValue(column.id);
        const pseudoCell = {
            getContext: (): Record<string, unknown> => ({
                table: tableRef.current, column, row, cell: pseudoCell, getValue, renderValue: pseudoCell.renderValue,
            }),
            id: `${row.id}_${column.id}`,
            row,
            column,
            getValue,
            renderValue: () => getValue() ?? null,
        };
        return renderResolvedCell(pseudoCell, virtualRowIndex, isVirtualRow, renderOptions);
    }, [renderResolvedCell, tableRef]);
    return { renderCell, renderVirtualColumnCell };
}
