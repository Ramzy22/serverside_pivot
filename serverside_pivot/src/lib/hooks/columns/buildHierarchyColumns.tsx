import type { InteropValue } from '../interop';
import React from 'react';
import Icons from '../../utils/Icons';
import { getReportHeaderLabel, isGrandTotalRow } from '../usePivotNormalization';
import { isBlankHierarchyValue } from '../../utils/layoutRows';
import type { createMeasureConfig } from './createMeasureConfig';
import type { createCellRenderers } from './createCellRenderers';
import type { createSorting } from './createSorting';
import type { ColumnDefsOptions } from './options';
import { debugLog } from './shared';

export function buildHierarchyColumns(
    options: ColumnDefsOptions,
    measures: ReturnType<typeof createMeasureConfig>,
    cells: ReturnType<typeof createCellRenderers>,
    sort: ReturnType<typeof createSorting>,
) {
    const {
        serverSide, showRowNumbers, viewMode, rowFields, isRowSelecting, rowDragStart, rowCount, theme,
        defaultColumnWidths, renderRowEditActions, handleRowSelect, handleRowRangeSelect, setIsRowSelecting,
        setRowDragStart, renderedOffset, pendingRowTransitions, pendingRowTransitionsRef, pivotMode,
        reportDef, showReportConfigColumn = true, onConfigureReportLine, rowCheckboxSelection,
        selectedRowKeys, toggleRowCheckbox, rowHeaderLabel
    } = options;
    const {
        effectiveLayoutMode, getFieldLabel, getTabularPathFieldValue, getTabularRowFieldValue,
        getChevronColor, resolveDepthFontWeight
    } = measures;
    const {
        getTreeHeaderLabel, getTreeLevelLabel, treeDisplayMode, maxTreeDepth, renderDetailToggle,
        getReportRowFormat, getReportRowDisplayLabel, renderHierarchyLabel, getReportIndentPx
    } = cells;
    const { sortingFn } = sort;
    const hierarchyCols: InteropValue[] = [];
    const canConfigureReportLine = pivotMode === 'report' && showReportConfigColumn !== false && typeof onConfigureReportLine === 'function';

    if (rowCheckboxSelection) {
        const getRowKey = (row: InteropValue) => (row.original && row.original._path) ? row.original._path : row.id;
        const isDataRow = (row: InteropValue) => !!(row.original && !row.original._isTotal && row.original._path !== '__grand_total__');
        hierarchyCols.push({
            id: '__row_checkbox__',
            header: '__row_checkbox_header__',
            size: 36,
            minSize: 36,
            maxSize: 36,
            enableSorting: false,
            enableColumnFilter: false,
            enableResizing: false,
            enableHiding: false,
            enablePinning: false,
            meta: { rowCheckbox: true },

            cell: ({ row }: { row?: InteropValue }) => {
                if (!isDataRow(row)) return null;

                const key = getRowKey(row);
                const checked = Boolean(selectedRowKeys && selectedRowKeys.has(key));
                return (
                    <div style={{
                        width: '100%', height: '100%',
                        display: 'flex', alignItems: 'center', justifyContent: 'center',
                        cursor: 'pointer',
                    }}
                    onClick={(e) => { e.stopPropagation(); if (typeof toggleRowCheckbox === 'function') toggleRowCheckbox(key); }}
                    onKeyDown={(e) => { if (e.key === ' ' || e.key === 'Enter') { e.preventDefault(); if (typeof toggleRowCheckbox === 'function') toggleRowCheckbox(key); } }}
                    role="checkbox"
                    aria-checked={checked}
                    tabIndex={0}
                    >
                        <input
                            type="checkbox"
                            checked={checked}
                            onChange={() => {}}
                            onClick={(e) => { e.stopPropagation(); if (typeof toggleRowCheckbox === 'function') toggleRowCheckbox(key); }}
                            style={{ cursor: 'pointer', width: 14, height: 14 }}
                            tabIndex={-1}
                            aria-hidden="true"
                        />
                    </div>
                );
            },
        });
    }

    if (showRowNumbers) {
            hierarchyCols.push({
                id: '__row_number__',
                header: '#',
                size: defaultColumnWidths.rowNumber,
                enableSorting: false,
                enableColumnFilter: false,
                enablePinning: false, // User Request: Cannot be changed

            cell: ({ row }: { row?: InteropValue }) => (
                <div
                    style={{
                        width: '100%',
                        height: '100%',
                        display: 'flex',
                        alignItems: 'center',
                        justifyContent: 'center',
                        background: theme.headerSubtleBg || '#f5f5f5',
                        cursor: 'pointer',
                        fontSize: '11px',
                        color: theme.textSec,
                        borderRight: `1px solid ${theme.border}`,
                        userSelect: 'none'
                    }}
                    onMouseDown={(e) => {
                        if (e.button !== 0) return;
                        e.stopPropagation();
                        setIsRowSelecting(true);
                        setRowDragStart(row.index);
                        handleRowSelect(row, e.shiftKey, e.ctrlKey || e.metaKey);
                    }}
                    onMouseEnter={() => {
                        if (isRowSelecting && rowDragStart !== null) {
                            handleRowRangeSelect(rowDragStart, row.index);
                        }
                    }}
                >
                    {isGrandTotalRow(row)
                        ? (rowCount != null ? rowCount : '∑')
                        : (row.index + 1 + (serverSide ? (renderedOffset || 0) : 0))}
                </div>
            )
        });
    }

    if (canConfigureReportLine) {
        hierarchyCols.push({
            id: '__report_config__',
            header: () => <span title="Line settings" aria-label="Line settings"><Icons.Settings /></span>,
            size: 42,
            minSize: 42,
            maxSize: 42,
            enableSorting: false,
            enableColumnFilter: false,
            enableResizing: false,
            enableHiding: false,
            enablePinning: false,
            meta: {
                reportConfigGutter: true,
            },

            cell: ({ row }: { row?: InteropValue }) => {
                const rowData = row.original || null;
                const isConfigurable = !!(
                    rowData
                    && !rowData._isTotal
                    && !rowData._isOther
                    && rowData._path !== '__grand_total__'
                    && rowData._id !== 'Grand Total'
                );
                return (
                    <div
                        style={{
                            width: '100%',
                            height: '100%',
                            display: 'flex',
                            alignItems: 'center',
                            justifyContent: 'center',
                            paddingRight: '8px',
                        }}
                    >
                        {isConfigurable ? (
                            <button
                                type="button"
                                className="sp-btn sp-btn-ghost sp-report-row-settings"
                                data-row-selected={Boolean(row.getIsSelected?.()) || undefined}
                                onClick={(e) => {
                                    e.stopPropagation();
                                    onConfigureReportLine(rowData);
                                }}
                                onMouseDown={(e) => {
                    e.preventDefault();
                    e.stopPropagation();
                }}
                                title="Configure this report line"
                                aria-label="Configure this report line"
                                style={{
                                    border: 'none',
                                    background: 'transparent',
                                    cursor: 'pointer',
                                    padding: 0,
                                    width: '26px',
                                    height: '26px',
                                    borderRadius: '7px',
                                    color: theme.textSec,
                                    display: 'inline-flex',
                                    alignItems: 'center',
                                    justifyContent: 'center',
                                    flexShrink: 0,
                                }}
                            >
                                <Icons.Settings />
                            </button>
                        ) : null}
                    </div>
                );
            },
        });
    }

    const renderExpanderButton = (row: InteropValue, modeLabel: InteropValue) => {
        const expanded = row.getIsExpanded();
        const rowPath = (row.original && row.original._path) || row.id;
        const activeTransitions = (pendingRowTransitionsRef && pendingRowTransitionsRef.current) || pendingRowTransitions;
        const transitionPhase = activeTransitions && typeof activeTransitions.get === 'function'
            ? activeTransitions.get(rowPath)
            : null;
        const isFetching = Boolean(transitionPhase);
        return (
            <button
                type="button"
                className={`sp-expander-btn${isFetching ? ' sp-expander-fetching' : ''}`}
                aria-expanded={expanded}
                data-row-transition-phase={transitionPhase || undefined}
                onClick={(e) => {
                    e.stopPropagation();
                    debugLog(`Toggling expansion (${modeLabel}) for`, row.id);
                    row.toggleExpanded(!expanded);
                }}
                onMouseDown={(e) => {
                    e.preventDefault();
                    e.stopPropagation();
                }}
                style={{
                    border: 'none',
                    background: 'transparent',
                    cursor: 'pointer',
                    padding: '2px',
                    marginRight: '4px',
                    color: getChevronColor(),
                    display: 'inline-flex',
                    alignItems: 'center',
                    justifyContent: 'center',
                }}
            >
                <span
                    style={{
                        display: 'inline-flex',
                        alignItems: 'center',
                        transform: expanded ? 'rotate(90deg)' : 'rotate(0deg)',
                        transition: 'transform 220ms var(--sp-ease-apple, cubic-bezier(0.22, 1, 0.36, 1))',
                    }}
                >
                    <Icons.ChevronRight />
                </span>
            </button>
        );
    };

    if (viewMode === 'tree' && treeDisplayMode === 'multipleColumns') {
        Array.from({ length: Math.max(maxTreeDepth + 1, 1) }).forEach((_, level) => {
            hierarchyCols.push({
                id: `__tree_level__${level}`,

                accessorFn: (row: InteropValue) => {
                    const depth = Number.isFinite(Number(row && row._depth))
                        ? Number(row._depth)
                        : (Number.isFinite(Number(row && row.depth)) ? Number(row.depth) : 0);
                    return depth === level ? getReportRowDisplayLabel(row) : '';
                },
                header: getTreeLevelLabel(level),
                size: level === 0 ? defaultColumnWidths.hierarchy : defaultColumnWidths.dimension,
                sortingFn,

                cell: ({ row, publicCell }: { row?: InteropValue; publicCell?: InteropValue }) => {
                    const depth = (row.original.depth !== undefined) ? row.original.depth : (row.depth || 0);
                    const reportFormat = getReportRowFormat(row.original);
                    const showValue = depth === level;
                    const showExpander = showValue && row.getCanExpand() && !(row.original && row.original._isTotal);
                    return (
                        <div
                            style={{
                                display: 'flex',
                                alignItems: 'center',
                                width: '100%',
                                height: '100%',
                                fontWeight: reportFormat && reportFormat.bold ? 700 : resolveDepthFontWeight(row),
                            }}
                        >
                            {showExpander ? renderExpanderButton(row, 'tree-multi') : <span style={{width:'18px', flexShrink: 0}}/>}
                            {showValue ? renderHierarchyLabel(getReportRowDisplayLabel(row.original), publicCell) : ''}
                            {showValue && renderDetailToggle(row)}
                            {showValue && typeof renderRowEditActions === 'function' ? renderRowEditActions(row) : null}
                        </div>
                    );
                }
            });
        });
    } else if (effectiveLayoutMode === 'hierarchy') {
        if (rowFields.length > 0 || viewMode === 'tree') {
            const resolvedRowHeaderLabel = typeof rowHeaderLabel === 'function'
                ? rowHeaderLabel(rowFields)
                : (rowHeaderLabel !== undefined && rowHeaderLabel !== null && String(rowHeaderLabel) !== ''
                    ? String(rowHeaderLabel)
                    : null);
            hierarchyCols.push({
                id: 'hierarchy',

                accessorFn: (row: InteropValue) => row._id,
                header: resolvedRowHeaderLabel !== null
                    ? resolvedRowHeaderLabel
                    : (pivotMode === 'report'
                        ? getReportHeaderLabel(reportDef)
                        : (viewMode === 'tree'
                            ? getTreeHeaderLabel()
                            : rowFields.map(getFieldLabel).join(' > '))),
                meta: resolvedRowHeaderLabel !== null ? { preserveHeaderLabel: true } : undefined,
                size: defaultColumnWidths.hierarchy,
                sortingFn, // Apply sort

                cell: ({ row, publicCell }: { row?: InteropValue; publicCell?: InteropValue }) => {
                    const depth = (row.original.depth !== undefined) ? row.original.depth : (row.depth || 0);
                    const rowData = row.original || {};
                    const reportFormat = getReportRowFormat(rowData);
                    // Note: We removed selectedCells from this dependency to avoid unnecessary re-renders
                    // isSelected is calculated dynamically in the renderCell function instead
                    return (
                        <div
                            style={{
                                paddingLeft: `${getReportIndentPx(rowData, depth)}px`,
                                display: 'flex',
                                alignItems: 'center',
                                width: '100%',
                                height: '100%'
                                // isSelected styling will be applied in renderCell
                            }}
                        >
                             {row.getCanExpand() && !(row.original && row.original._isTotal)
                                ? renderExpanderButton(row, 'hierarchy')
                                : <span style={{width:'18px'}}/>}
                            <span style={{ fontWeight: reportFormat && reportFormat.bold ? 700 : resolveDepthFontWeight(row) }}>
                                {renderHierarchyLabel(getReportRowDisplayLabel(row.original), publicCell)}
                            </span>
                            {renderDetailToggle(row)}
                            {typeof renderRowEditActions === 'function' ? renderRowEditActions(row) : null}
                            {/* Report mode: Top N of M indicator */}
                            {pivotMode === 'report' && row.original && row.original._levelTopN && (
                                <span style={{
                                    fontSize: '9px',
                                    fontWeight: 500,
                                    color: theme.textSec,
                                    marginLeft: '4px',
                                    whiteSpace: 'nowrap',
                                    flexShrink: 0,
                                }}>
                                    Top {row.original._levelTopN}{row.original._groupTotalCount ? ` of ${row.original._groupTotalCount}` : ''}
                                </span>
                            )}
                        </div>
                    );
                }
            });
        }
    } else {
        rowFields.forEach((field, i) => {
            hierarchyCols.push({
                id: field,

                accessorFn: (rowData: InteropValue) => getTabularRowFieldValue(rowData, field, i),
                header: getFieldLabel(field),
                size: defaultColumnWidths.dimension,
                enablePinning: true,
                sortingFn,
                meta: {
                    rowSpan: false,
                    rowSpanGroupIndex: i,
                    rowSpanScope: 'rowFields',
                    preserveAccessorDisplayValue: effectiveLayoutMode === 'tabular',
                },

                cell: ({ row, getValue, publicCell }: { row?: InteropValue; getValue: () => InteropValue; publicCell?: InteropValue }) => {
                    const val = getTabularRowFieldValue(row.original, field, i, getValue());
                    // Note: We removed selectedCells from this dependency to avoid unnecessary re-renders
                    // isSelected is calculated dynamically in the renderCell function instead
                    const depth = (row.original.depth !== undefined) ? row.original.depth : (row.depth || 0);
                    const pathFallbackValue = getTabularPathFieldValue(row.original, field, i, depth);
                    const displayValue = isBlankHierarchyValue(val)
                        ? (
                            effectiveLayoutMode === 'tabular' && i <= depth && !isBlankHierarchyValue(pathFallbackValue)
                                ? pathFallbackValue
                                : (i === 0 && row.original && row.original._isTotal ? row.original._id : val)
                        )
                        : val;

                    // Outline: Show only if current column matches depth (step layout)
                    // Tabular: Always show every dimension column so labels repeat on every row.
                    let showValue = true;
                    if (effectiveLayoutMode === 'outline') {
                        if (i !== depth) showValue = false;
                    } else {
                        // Tabular: suppress non-first columns only on the grand total row
                        const isGrandTotal = isGrandTotalRow(row);
                        if (isGrandTotal && i > 0) showValue = false;
                    }

                    // Expander only on the active level column; never on subtotal/footer rows
                    const isSubtotalFooter = row.original && row.original._isSubtotalFooter;
                    const isTabularSubtotal = row.original && row.original._isTabularSubtotal;
                    const isSubtotalRow = isSubtotalFooter || isTabularSubtotal;
                    const showExpander = (i === depth) && row.getCanExpand()
                        && !(row.original && row.original._isTotal)
                        && !isSubtotalRow;

                    return (
                        <div
                            style={{
                                display: 'flex',
                                alignItems: 'center',
                                width: '100%',
                                height: '100%',
                                fontWeight: isSubtotalRow ? 600 : resolveDepthFontWeight(row),
                                fontStyle: isSubtotalRow ? 'italic' : undefined,
                                // isSelected styling will be applied in renderCell
                            }}
                        >
                            {showExpander && renderExpanderButton(row, 'mode')}
                            {showValue ? (i === depth ? renderHierarchyLabel(displayValue, publicCell) : displayValue) : ''}
                            {/* Report mode: Top N indicator */}
                            {pivotMode === 'report' && showValue && row.original && row.original._levelTopN && (
                                <span style={{
                                    fontSize: '9px',
                                    fontWeight: 500,
                                    color: theme.textSec,
                                    marginLeft: '4px',
                                    whiteSpace: 'nowrap',
                                    flexShrink: 0,
                                }}>
                                    Top {row.original._levelTopN}{row.original._groupTotalCount ? ` of ${row.original._groupTotalCount}` : ''}
                                </span>
                            )}
                            {showValue && renderDetailToggle(row)}
                            {showValue && i === 0 && typeof renderRowEditActions === 'function' ? renderRowEditActions(row) : null}
                        </div>
                    );
                }
            });
        });
    }
    return { hierarchyCols };
}
