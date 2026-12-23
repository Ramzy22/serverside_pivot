import type { InteropValue } from './interop';
import type { ColumnDefsOptions } from './columns/options';
import { useMemo } from 'react';
import React from 'react';
import { formatDisplayLabel } from '../utils/helpers';
import { getServerMeasureIds } from '../utils/measureIdentity';
import {
    buildPivotSparklinePoints, buildSparklineHeader, normalizeSparklinePoints,
    resolveSparklineMetricValue,
} from '../utils/sparklines';
import { createMeasureConfig } from './columns/createMeasureConfig';
import { createCellRenderers } from './columns/createCellRenderers';
import { createSorting } from './columns/createSorting';
import { buildHierarchyColumns } from './columns/buildHierarchyColumns';
import { createServerColumns } from './columns/createServerColumns';
import { applyMeasureHeaderGroups } from './columns/shared';
export { applyMeasureHeaderGroups } from './columns/shared';

/**
 * useColumnDefs — extracts the columns useMemo from DashTanstackPivot.
 *
 * Closed-over values that are NOT in the dep array (intentionally excluded or
 * come from stable refs) are listed below for CODE-03 stale-closure audit:
 *   - renderedOffset: used inside a cell render fn (executes at render time,
 *     not at useMemo compute time), so the value seen is always fresh
 *   - handleContextMenu, handleRowSelect, handleRowRangeSelect,
 *     setIsRowSelecting, setRowDragStart: stable callbacks (useCallback)
 *     — not included in dep array but do not cause stale behaviour because
 *     the cell functions re-run every render pass from flexRender
 *   - defaultColumnWidths, debugLog, theme, validationRules, onCellEdit,
 *     isColExpanded, toggleCol, pendingRowTransitions: read at render time
 *     from current scope; same stable-ref / render-time-read pattern
 */
// Column renderers close over theme and edit helpers, so the dependency list
// below must stay complete or edited-cell styling can go stale.
export function useColumnDefs(options: ColumnDefsOptions) {
    const {
        sortOptions,
        sorting,
        serverSide,
        showRowNumbers,
        layoutMode,
        viewMode,
        rowFields,
        colFields,
        valConfigs,
        customDimensions,
        treeConfig,
        minMax,
        colorScaleMode,
        colExpanded,
        isRowSelecting,
        rowDragStart,
        props,
        measureAxis,
        cachedColSchema,
        responseColumns,
        filteredData,
        rowCount,
        // Render-time closures (not in dep array — stable refs or render-time reads)
        theme,
        defaultColumnWidths,
        validationRules,
        onCellEdit,
        onEditBlocked,
        resolveEditorPresentation,
        rowEditMode,
        getRowEditSession,
        onRequestRowStart,
        onRowDraftChange,
        onRequestRowSave,
        onRequestRowCancel,
        requestEditorOptions,
        renderRowEditActions,
        handleContextMenu,
        handleRowSelect,
        handleRowRangeSelect,
        setIsRowSelecting,
        setRowDragStart,
        renderedOffset,
        isColExpanded,
        toggleCol,
        pendingRowTransitionsRef,
        decimalPlaces,
        defaultValueFormat,
        numberGroupSeparator,
        columnDecimalOverrides,
        columnFormatOverrides,
        columnGroupSeparatorOverrides,
        cellFormatRules,
        pivotMode,
        reportDef,
        showReportConfigColumn = true,
        onConfigureReportLine,
        detailMode,
        isDetailOpenForRow,
        onToggleDetail,
        resolveCellDisplayValue,
        editValueDisplayMode,
        // Stable ref — not in dep array; read at cell render time
        openSparklineDataModalRef,
        // Row checkbox selection
        rowCheckboxSelection,
        selectedRowKeys,
        toggleRowCheckbox,
        // Boost styling & formatting options
        rowHeaderLabel,
        measureGroups,
        valueScale,
        unitSuffix,
    } = options;
    return useMemo(() => {
        const measures = createMeasureConfig(options);
        const {
            getConfigDisplayFormat, getSparklineConfig, extractColumnHeaderText, getNumericPaddingRight,
            getValKey, getValHeader, resolveMeasureHeaderGroupLabel, measureAxisPlacement,
            measureAxisValueField, getConfigForColumnId, getMeasureAxisRowValueConfig,
            buildMeasureHeaderStyle, isSparklineHiddenColumn
        } = measures;
        const cells = createCellRenderers(options, measures);
        const {
            isEditableMeasureConfig, getCellRowId, getResolvedCellValue, getFieldSparklineRawValue,
            renderSparklineCellContent, renderConfiguredInlineSparkline, resolveSparklineSourceColumnIds,
            renderEditableCell, getMeasureRenderer, renderNumericCell, renderSparklineValueCellContent
        } = cells;
        const sort = createSorting(options);
        const {
            sortingFn
        } = sort;
        const { hierarchyCols } = buildHierarchyColumns(options, measures, cells, sort);

        let dataCols: InteropValue[] = [];
        if (viewMode === 'tree') {
            const ignoreKeys = new Set([
                '_rowKey',
                '_parentKey',
                '_path',
                '_pathFields',
                '_sourceRow',
                '_depth',
                'depth',
                '_has_children',
                '_is_expanded',
                '_can_detail',
                '_detail_kind',
                '_label',
                '_id',
                '_reportFormat',
                '_reportDisplayLabel',
                '_reportDebug',
                '__virtualIndex',
                '__col_schema',
                treeConfig && treeConfig.idField,
                treeConfig && treeConfig.parentIdField,
                treeConfig && treeConfig.pathField,
                treeConfig && treeConfig.childrenField,
                treeConfig && treeConfig.labelField,
            ].filter(Boolean));

            const orderedIds: InteropValue[] = [];
            const seenIds = new Set();
            const pushId = (rawId: InteropValue) => {
                const id = typeof rawId === 'string' ? rawId : null;
                if (!id || ignoreKeys.has(id) || seenIds.has(id)) return;
                seenIds.add(id);
                orderedIds.push(id);
            };

            const configuredIds = [
                ...(treeConfig && Array.isArray(treeConfig.valueFields) ? treeConfig.valueFields : []),
                ...(treeConfig && Array.isArray(treeConfig.extraFields) ? treeConfig.extraFields : []),
            ];
            configuredIds.forEach(pushId);
            if (props.columns && props.columns.length > 0) {
                props.columns.forEach((column: InteropValue) => pushId(column && column.id));
            } else if (filteredData.length > 0) {
                filteredData.forEach((row: InteropValue) => Object.keys(row || {}).forEach(pushId));
            }

            dataCols = applyMeasureHeaderGroups(orderedIds.filter(columnId => !isSparklineHiddenColumn(columnId)).map((columnId) => {
                const matchedCfg = getConfigForColumnId(columnId);
                return {
                    id: columnId,

                    accessorFn: (row: InteropValue) => row[columnId],
                    header: matchedCfg ? getValHeader(matchedCfg) : formatDisplayLabel(columnId),
                    size: defaultColumnWidths.measure,
                    enablePinning: true,
                    sortingFn,
                    meta: {
                        ...(matchedCfg ? { headerStyle: buildMeasureHeaderStyle(matchedCfg), measureField: matchedCfg.field } : {}),
                        preserveHeaderLabel: Boolean(matchedCfg && matchedCfg.label),
                        shortLabel: matchedCfg && matchedCfg.shortLabel ? String(matchedCfg.shortLabel) : null,
                        headerGroup: resolveMeasureHeaderGroupLabel(matchedCfg, columnId),
                        dataBars: Boolean(matchedCfg && matchedCfg.dataBars),
                    },

                    cell: (info: InteropValue) => {
                        const sparklineCell = renderConfiguredInlineSparkline(info, matchedCfg);
                        if (sparklineCell) {
                            return sparklineCell;
                        }

                        const editableCell = renderEditableCell(info, null, false);
                        if (editableCell) {
                            return editableCell;
                        }

                        const value = getResolvedCellValue(info);
                        const rowPath = getCellRowId(info);
                        const customRenderer = getMeasureRenderer(info.publicCell, matchedCfg);
                        if (typeof value === 'number' || customRenderer) {
                            if (Number.isNaN(value) && !customRenderer) {
                                return <div style={{ width:'100%', height:'100%' }} />;
                            }

                            const {
                                contentStyle, renderedNode,
                            } = renderNumericCell(value, matchedCfg ? getConfigDisplayFormat(matchedCfg) : null, rowPath, info.column.id, info.row && info.row.original, matchedCfg, info.publicCell);
                            return (
                                <div style={{ width:'100%', height:'100%', display:'flex', alignItems:'center', justifyContent:'flex-end', paddingRight:getNumericPaddingRight(), ...contentStyle }}>
                                    {renderedNode}
                                </div>
                            );
                        }
                        return (
                            <div style={{ width:'100%', height:'100%', display:'flex', alignItems:'center', paddingRight:getNumericPaddingRight() }}>
                                {value !== undefined && value !== null && String(value) !== 'NaN' ? String(value) : ''}
                            </div>
                        );
                    },
                };
            }));
        } else if (colFields.length === 0) {
            if (measureAxisPlacement === 'rows' && measureAxisValueField) {
                dataCols = [{
                    id: measureAxisValueField,

                    accessorFn: (row: InteropValue) => row[measureAxisValueField],
                    header: measureAxisValueField,
                    size: defaultColumnWidths.measure,
                    enablePinning: true,
                    sortingFn,
                    enableSorting: true,

                    cell: (info: InteropValue) => {
                        const rowConfig = getMeasureAxisRowValueConfig(info.row && info.row.original);
                        const sparklineCell = renderConfiguredInlineSparkline(info, rowConfig);
                        if (sparklineCell) {
                            return sparklineCell;
                        }

                        const value = getResolvedCellValue(info);
                        const rowPath = getCellRowId(info);
                        const {
                            contentStyle, renderedNode,
                        } = renderNumericCell(value, getConfigDisplayFormat(rowConfig), rowPath, info.column.id, info.row && info.row.original, rowConfig, info.publicCell);
                        return (
                            <div style={{width:'100%', height:'100%', display:'flex', alignItems:'center', justifyContent:'flex-end', paddingRight:getNumericPaddingRight(), ...contentStyle}} onContextMenu={e => handleContextMenu(e, value, info.column.id, info.row)}>
                                {renderedNode}
                            </div>
                        );
                    }
                }];
            } else {
                const serverIds = serverSide ? getServerMeasureIds(valConfigs) : null;
                dataCols = applyMeasureHeaderGroups(valConfigs.filter(c => !isSparklineHiddenColumn(getValKey(c))).map(c => {
                const fsc = getSparklineConfig(c);
                const isFieldSpark = Boolean(fsc && fsc.source === 'field');
                const isFieldSparkValueMode = Boolean(isFieldSpark && fsc.displayMode === 'value');
                // Use the agg-suffixed key so it matches what the backend returns
                // (e.g. price_norm_history_last). Fall back to bare field name when
                // data is passed directly without a backend aggregation step.
                const ownId = getValKey(c);
                const colId = (serverIds && serverIds[valConfigs.indexOf(c)]) || ownId;
                return {
                    id: colId,

                    accessorFn: (row: InteropValue) => {
                        let v = row && row[colId] !== undefined ? row[colId] : (row ? row[ownId] : undefined);
                        if (v === undefined && row && c.agg === 'formula' && !c.id && !c.alias && c.field) {
                            v = row[`${c.field}_formula`] !== undefined ? row[`${c.field}_formula`] : row[c.field];
                        }

                        const rawFieldValue = row && c.field !== undefined ? row[c.field] : undefined;
                        const rawValue = (isFieldSpark && (v === undefined || v === null)) ? rawFieldValue : v;
                        return isFieldSparkValueMode
                            ? resolveSparklineMetricValue(normalizeSparklinePoints(rawValue), fsc.metric)
                            : rawValue;
                    },
                    header: isFieldSpark
                        ? (isFieldSparkValueMode ? (c.label || getValHeader(c)) : buildSparklineHeader(c, c.field))
                        : getValHeader(c),
                    size: isFieldSpark && !isFieldSparkValueMode ? defaultColumnWidths.measure + 64 : defaultColumnWidths.measure,
                    enablePinning: true,
                    sortingFn,
                    enableSorting: !isFieldSpark || isFieldSparkValueMode,
                    meta: {
                        headerStyle: buildMeasureHeaderStyle(c),
                        measureField: c.field,
                        preserveHeaderLabel: Boolean(c.label),
                        shortLabel: c.shortLabel ? String(c.shortLabel) : null,
                        headerGroup: resolveMeasureHeaderGroupLabel(c, colId),
                        dataBars: Boolean(c && c.dataBars),
                    },

                    cell: (info: InteropValue) => {
                        if (isFieldSpark) {
                            const points = normalizeSparklinePoints(getFieldSparklineRawValue(info, c, colId));
                            if (points.length > 0) {
                                const openDataModal = (event: InteropValue) => {
                                    if (event && typeof event.stopPropagation === 'function') {
                                        event.stopPropagation();
                                    }
                                    if (openSparklineDataModalRef && openSparklineDataModalRef.current) {
                                        openSparklineDataModalRef.current({
                                            points,
                                            headerLabel: buildSparklineHeader(c, c.field),
                                            config: c,
                                            sparklineConfig: fsc,
                                        });
                                    }
                                };
                                if (isFieldSparkValueMode) {
                                    return renderSparklineValueCellContent({
                                        info,
                                        points,
                                        config: c,
                                        sparklineConfig: fsc,
                                        columnId: colId,
                                        onDoubleClick: openDataModal,
                                    });
                                }
                                return (
                                    <div
                                        style={{ width: '100%', height: '100%', display: 'flex', alignItems: 'center' }}
                                        onDoubleClick={openDataModal}
                                        title="Double-click to view data"
                                    >
                                        {renderSparklineCellContent({
                                            info, points, config: c, sparklineConfig: fsc,
                                            columnId: colId, compact: false,
                                        })}
                                    </div>
                                );
                            }
                            return null;
                        }

                        const sparklineCell = renderConfiguredInlineSparkline(info, c);
                        if (sparklineCell) {
                            return sparklineCell;
                        }

                        const editableCell = renderEditableCell(info, c, isEditableMeasureConfig(c, info.column.id));
                        if (editableCell) {
                            return editableCell;
                        }

                        const value = getResolvedCellValue(info);
                        const rowPath = getCellRowId(info);
                        const {
                            contentStyle, renderedNode,
                        } = renderNumericCell(value, getConfigDisplayFormat(c), rowPath, info.column.id, info.row && info.row.original, c, info.publicCell);
                        return (
                            <div style={{width:'100%', height:'100%', display:'flex', alignItems:'center', justifyContent:'flex-end', paddingRight:getNumericPaddingRight(), ...contentStyle}} onContextMenu={e => handleContextMenu(e, value, info.column.id, info.row)}>
                                {renderedNode}
                            </div>
                        );
                    }
                };
            }));
            }
        } else if (serverSide) {
            const {
                buildServerValueColumn, buildPlaceholderColumn, buildRecursiveTree,
                decorateRowTotalColumn,
            } = createServerColumns(options, measures, cells, sort);
            const auxiliaryIds: InteropValue[] = [];
            const seenAuxiliaryIds = new Set();
            const isRowTotalColumnId = (columnId: string) => (
                typeof columnId === 'string' && columnId.startsWith('__RowTotal__')
            );

            const pushAuxiliaryId = (rawId: InteropValue) => {
                const id = typeof rawId === 'string' ? rawId : null;
                if (!id || id === '__col_schema' || id.startsWith('_report') || seenAuxiliaryIds.has(id)) return;
                seenAuxiliaryIds.add(id);
                auxiliaryIds.push(id);
            };

            if (serverSide && Array.isArray(responseColumns) && responseColumns.length > 0) {
                responseColumns.forEach(c => pushAuxiliaryId(c && c.id));
            } else if (props.columns && props.columns.length > 0) {
                props.columns.forEach((c: InteropValue) => pushAuxiliaryId(c && c.id));
            } else if (filteredData.length > 0) {
                filteredData.forEach((row: InteropValue) => Object.keys(row || {}).forEach(pushAuxiliaryId));
            }

            const rowTotalCols = auxiliaryIds
                .filter(isRowTotalColumnId)
                .map(columnId => decorateRowTotalColumn(buildServerValueColumn(columnId)))
                .filter(Boolean);

            const schemaColumns = cachedColSchema && Array.isArray(cachedColSchema.columns)
                ? cachedColSchema.columns
                : [];

            const sparklineColumnLabelById = new Map();
            schemaColumns.forEach((entry: InteropValue) => {
                if (entry && entry.id) {
                    sparklineColumnLabelById.set(entry.id, extractColumnHeaderText(entry, entry.id));
                }
            });
            if (props.columns && props.columns.length > 0) {
                props.columns.forEach((entry: InteropValue) => {
                    if (entry && entry.id && !sparklineColumnLabelById.has(entry.id)) {
                        sparklineColumnLabelById.set(entry.id, extractColumnHeaderText(entry, entry.id));
                    }
                });
            }

            const totalSchemaColumns = cachedColSchema && Number.isFinite(Number(cachedColSchema.total_center_cols))
                ? Math.max(0, Math.floor(Number(cachedColSchema.total_center_cols)))
                : schemaColumns.length;

            const hasSparseSchemaCatalog = totalSchemaColumns > 0 && schemaColumns.length >= totalSchemaColumns;
            const buildSparklineSummaryColumns = () => {
                const summaryColumns: InteropValue[] = [];
                (Array.isArray(valConfigs) ? valConfigs : []).forEach((config) => {
                    const sparklineConfig = getSparklineConfig(config);
                    if (!sparklineConfig) return;
                    // Field-array sparklines render inline from cell value — no pivot collection needed
                    if (sparklineConfig.source === 'field') return;
                    // Pivot-source sparklines are linked summary columns. hideColumns only
                    // controls whether the numeric source columns remain visible.
                    const sourceColumnIds = resolveSparklineSourceColumnIds(config, schemaColumns, auxiliaryIds);
                    if (sourceColumnIds.length === 0) return;
                    const sparklineColumnId = `__sparkline__${getValKey(config)}`;
                    const headerLabel = buildSparklineHeader(config, config && config.field ? config.field : sparklineColumnId);
                    const col = {
                        id: sparklineColumnId,
                        header: headerLabel,

                        accessorFn: (row: InteropValue) => resolveSparklineMetricValue(
                            buildPivotSparklinePoints({
                                rowData: row,
                                columnIds: sourceColumnIds,

                                resolveValue: (sourceColumnId: InteropValue, rawValue: InteropValue) => {
                                    const rowPath = row && row._path ? row._path : null;
                                    return typeof resolveCellDisplayValue === 'function'
                                        ? resolveCellDisplayValue(rowPath, sourceColumnId, rawValue)
                                        : rawValue;
                                },

                                resolveLabel: (sourceColumnId: InteropValue) => sparklineColumnLabelById.get(sourceColumnId) || extractColumnHeaderText(sourceColumnId, sourceColumnId),
                            }),
                            sparklineConfig.metric,
                        ),
                        size: defaultColumnWidths.subtotal + 64,
                        enablePinning: true,
                        enableSorting: false,
                        meta: {
                            isSparklineSummary: true,
                            sparklineSourceColumnIds: sourceColumnIds,
                            sparklineConfig,
                            sparklineValueConfig: config,
                            headerStyle: buildMeasureHeaderStyle(config),
                        },

                        cell: (info: InteropValue) => {
                            const rowData = info && info.row ? info.row.original : null;
                            const rowPath = getCellRowId(info);
                            const points = buildPivotSparklinePoints({
                                rowData,
                                columnIds: sourceColumnIds,

                                resolveValue: (sourceColumnId: InteropValue, rawValue: InteropValue) => (
                                    typeof resolveCellDisplayValue === 'function'
                                        ? resolveCellDisplayValue(rowPath, sourceColumnId, rawValue)
                                        : rawValue
                                ),

                                resolveLabel: (sourceColumnId: InteropValue) => sparklineColumnLabelById.get(sourceColumnId) || extractColumnHeaderText(sourceColumnId, sourceColumnId),
                            });

                            const content = renderSparklineCellContent({
                                info,
                                points,
                                config,
                                sparklineConfig,
                                columnId: sparklineColumnId,
                                compact: false,
                            });
                            return (
                                <div
                                    style={{ width: '100%', height: '100%', display: 'flex', alignItems: 'center' }}
                                    onDoubleClick={(event) => {
                                        if (event && typeof event.stopPropagation === 'function') {
                                            event.stopPropagation();
                                        }
                                        if (openSparklineDataModalRef && openSparklineDataModalRef.current) {
                                            openSparklineDataModalRef.current({
                                                points,
                                                headerLabel,
                                                config,
                                                sparklineConfig,
                                            });
                                        }
                                    }}
                                    title="Double-click to view data"
                                >
                                    {content}
                                </div>
                            );
                        },
                    };
                    summaryColumns.push(col);
                });
                return summaryColumns;
            };

            const sparklineSummaryCols = buildSparklineSummaryColumns();
            const sparklineSummaryMap = new Map(sparklineSummaryCols.map(col => [col.id, col]));

            // Build trigger maps so column-building loops can inject sparklines at the right slot.
            // placement='before' -> inject immediately before the first matching source column
            // placement='after'  -> legacy saved views; normalized configs no longer emit it
            // placement='end'    -> legacy fallback for configs without matching source columns
            const sparklineBeforeTriggers = new Map(); // firstMatchId -> [sparklineColumnId, ...]

            const sparklineAfterTriggers  = new Map(); // lastMatchId  -> [sparklineColumnId, ...]

            const sparklineEndList: InteropValue[]        = [];        // placement='end' or no source columns found
            sparklineSummaryMap.forEach((col, sparklineColumnId) => {
                const sparklineConfig = col.meta && col.meta.sparklineConfig;
                if (!sparklineConfig) return;

                const sourceColumnIds = col.meta && col.meta.sparklineSourceColumnIds ? col.meta.sparklineSourceColumnIds : [];
                const placement = sparklineConfig.placement || 'before';
                const firstMatchId = sourceColumnIds.length > 0 ? sourceColumnIds[0] : null;
                const lastMatchId  = sourceColumnIds.length > 0 ? sourceColumnIds[sourceColumnIds.length - 1] : null;
                if (placement === 'before' && firstMatchId) {
                    if (!sparklineBeforeTriggers.has(firstMatchId)) sparklineBeforeTriggers.set(firstMatchId, []);
                    sparklineBeforeTriggers.get(firstMatchId).push(sparklineColumnId);
                } else if (placement === 'after' && lastMatchId) {
                    if (!sparklineAfterTriggers.has(lastMatchId)) sparklineAfterTriggers.set(lastMatchId, []);
                    sparklineAfterTriggers.get(lastMatchId).push(sparklineColumnId);
                } else {
                    sparklineEndList.push(sparklineColumnId);
                }
            });

            if (hasSparseSchemaCatalog) {
                const sparseDataCols: InteropValue[] = [];

                let loadedSegment: InteropValue[] = [];

                const flushLoadedSegment = () => {
                    if (loadedSegment.length === 0) return;
                    sparseDataCols.push(...buildRecursiveTree(loadedSegment));
                    loadedSegment = [];
                };

                const injectedSparklines = new Set();
                const injectSparklineCols = (sparklineColumnIds: InteropValue) => {
                    (sparklineColumnIds || []).forEach((sparklineColumnId: InteropValue) => {
                        if (injectedSparklines.has(sparklineColumnId)) return;

                        const sparklineCol = sparklineSummaryMap.get(sparklineColumnId);
                        if (sparklineCol) {
                            sparseDataCols.push(sparklineCol);
                            injectedSparklines.add(sparklineColumnId);
                        }
                    });
                };

                for (let index = 0; index < totalSchemaColumns; index += 1) {
                    const schemaEntry = schemaColumns[index];
                    const schemaSize = schemaEntry && Number.isFinite(Number(schemaEntry.size))
                        ? Number(schemaEntry.size)
                        : defaultColumnWidths.schemaFallback;
                    if (schemaEntry && typeof schemaEntry.id === 'string' && schemaEntry.id) {
                        const entryId = schemaEntry.id;
                        // Skip sparkline-hidden columns entirely — no placeholder slot
                        if (isSparklineHiddenColumn(entryId)) continue;
                        // Row totals are rendered as auxiliary columns after the pivot tree.
                        // If they fall through here they become blank schema placeholders
                        // immediately before the real total columns.
                        if (isRowTotalColumnId(entryId)) {
                            flushLoadedSegment();
                            continue;
                        }
                        // Inject 'before' sparklines immediately before the first matching column
                        if (sparklineBeforeTriggers.has(entryId)) {
                            flushLoadedSegment();
                            injectSparklineCols(sparklineBeforeTriggers.get(entryId));
                        }

                        const valueColumn = buildServerValueColumn(entryId, schemaSize);
                        if (valueColumn && !isRowTotalColumnId(valueColumn.id)) {
                            loadedSegment.push(valueColumn);
                            // Inject 'after' sparklines immediately after the last matching column
                            if (sparklineAfterTriggers.has(entryId)) {
                                flushLoadedSegment();
                                injectSparklineCols(sparklineAfterTriggers.get(entryId));
                            }
                            continue;
                        }
                    }
                    flushLoadedSegment();
                    sparseDataCols.push(buildPlaceholderColumn(index, schemaSize));
                }

                flushLoadedSegment();
                // Inject 'end' sparklines and any not yet placed (e.g. hideColumns=true with no visible source)
                injectSparklineCols(sparklineEndList);
                sparklineSummaryMap.forEach((sparklineCol, sparklineColumnId) => {
                    if (!injectedSparklines.has(sparklineColumnId)) {
                        sparseDataCols.push(sparklineCol);
                        injectedSparklines.add(sparklineColumnId);
                    }
                });

                dataCols = [...sparseDataCols, ...rowTotalCols];
            } else {
                const orderedIds: InteropValue[] = [];
                const seenIds = new Set();
                const pushId = (rawId: InteropValue) => {
                    const id = typeof rawId === 'string' ? rawId : null;
                    if (!id || id === '__col_schema' || id.startsWith('_report') || seenIds.has(id)) return;
                    seenIds.add(id);
                    orderedIds.push(id);
                };

                if (serverSide && Array.isArray(responseColumns) && responseColumns.length > 0) {
                    responseColumns.forEach(c => pushId(c && c.id));
                } else if (props.columns && props.columns.length > 0) {
                    props.columns.forEach((c: InteropValue) => pushId(c && c.id));
                } else if (filteredData.length > 0) {
                    filteredData.forEach((row: InteropValue) => Object.keys(row || {}).forEach(pushId));
                }

                if (orderedIds.length > 0) {
                    // Weave sparkline column IDs into orderedIds at their placement positions
                    const injectedSparklines = new Set();
                    const orderedIdsWithSparklines: InteropValue[] = [];
                    orderedIds.forEach(id => {
                        if (sparklineBeforeTriggers.has(id)) {
                            sparklineBeforeTriggers.get(id).forEach((sparklineId: InteropValue) => {
                                if (!injectedSparklines.has(sparklineId)) {
                                    orderedIdsWithSparklines.push(sparklineId);
                                    injectedSparklines.add(sparklineId);
                                }
                            });
                        }
                        orderedIdsWithSparklines.push(id);
                        if (sparklineAfterTriggers.has(id)) {
                            sparklineAfterTriggers.get(id).forEach((sparklineId: InteropValue) => {
                                if (!injectedSparklines.has(sparklineId)) {
                                    orderedIdsWithSparklines.push(sparklineId);
                                    injectedSparklines.add(sparklineId);
                                }
                            });
                        }
                    });
                    // 'end' sparklines + any not yet placed
                    sparklineEndList.forEach(sparklineId => {
                        if (!injectedSparklines.has(sparklineId)) {
                            orderedIdsWithSparklines.push(sparklineId);
                            injectedSparklines.add(sparklineId);
                        }
                    });
                    sparklineSummaryMap.forEach((_, sparklineId) => {
                        if (!injectedSparklines.has(sparklineId)) {
                            orderedIdsWithSparklines.push(sparklineId);
                            injectedSparklines.add(sparklineId);
                        }
                    });

                    const flatCols = orderedIdsWithSparklines
                        .map(columnId => {
                            if (sparklineSummaryMap.has(columnId)) return sparklineSummaryMap.get(columnId);
                            return buildServerValueColumn(columnId);
                        })
                        .filter(Boolean);

                    const pivotCols = flatCols.filter(c => !isRowTotalColumnId(c.id));
                    const fallbackRowTotalCols = flatCols
                        .filter(c => isRowTotalColumnId(c.id))
                        .map(decorateRowTotalColumn)
                        .filter(Boolean);
                    dataCols = [...buildRecursiveTree(pivotCols), ...fallbackRowTotalCols];
                }
            }
        }
        if (hierarchyCols.length === 0 && dataCols.length === 0) {
             dataCols.push({ id: 'no_data', header: 'No Data', cell: () => 'No Data' });
        }

        const buildColumns = (cols: InteropValue) => {
            return cols.map((col: InteropValue) => {
                if (col.columns) {
                    return {
                        ...col,
                        columns: buildColumns(col.columns)
                    };
                }
                return col;
            });
        };

        return buildColumns([...hierarchyCols, ...dataCols]);
    }, [
        sortOptions,
        sorting,
        serverSide,
        showRowNumbers,
        layoutMode,
        viewMode,
        rowFields,
        colFields,
        valConfigs,
        customDimensions,
        treeConfig,
        minMax,
        colorScaleMode,
        colExpanded,
        isRowSelecting,
        rowDragStart,
        props.columns,
        measureAxis,
        props.measureAxis,
        rowCount,
        cachedColSchema,
        responseColumns,
        filteredData,
        theme,
        defaultColumnWidths,
        validationRules,
        onCellEdit,
        onEditBlocked,
        resolveEditorPresentation,
        rowEditMode,
        getRowEditSession,
        onRequestRowStart,
        onRowDraftChange,
        onRequestRowSave,
        onRequestRowCancel,
        requestEditorOptions,
        renderRowEditActions,
        handleContextMenu,
        handleRowSelect,
        handleRowRangeSelect,
        setIsRowSelecting,
        setRowDragStart,
        renderedOffset,
        isColExpanded,
        toggleCol,
        pendingRowTransitionsRef,
        decimalPlaces,
        defaultValueFormat,
        numberGroupSeparator,
        columnDecimalOverrides,
        columnFormatOverrides,
        columnGroupSeparatorOverrides,
        cellFormatRules,
        pivotMode,
        reportDef,
        showReportConfigColumn,
        onConfigureReportLine,
        detailMode,
        isDetailOpenForRow,
        onToggleDetail,
        resolveCellDisplayValue,
        editValueDisplayMode,
        rowCheckboxSelection,
        selectedRowKeys,
        toggleRowCheckbox,
        rowHeaderLabel,
        measureGroups,
        valueScale,
        unitSuffix,
    ]);
}
