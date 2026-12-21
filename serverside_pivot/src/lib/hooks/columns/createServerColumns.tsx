import type { InteropValue } from '../interop';
import React from 'react';
import Icons from '../../utils/Icons';
import { formatDisplayLabel } from '../../utils/helpers';
import { buildSparklineHeader, normalizeSparklinePoints, resolveSparklineMetricValue } from '../../utils/sparklines';
import type { createMeasureConfig } from './createMeasureConfig';
import type { createCellRenderers } from './createCellRenderers';
import type { createSorting } from './createSorting';
import type { ColumnDefsOptions } from './options';
import { applyMeasureHeaderGroups } from './shared';

export function createServerColumns(
    options: ColumnDefsOptions,
    measures: ReturnType<typeof createMeasureConfig>,
    cells: ReturnType<typeof createCellRenderers>,
    sort: ReturnType<typeof createSorting>,
) {
    const {
        rowFields, colFields, valConfigs, defaultColumnWidths, handleContextMenu, isColExpanded, toggleCol,
        openSparklineDataModalRef
    } = options;
    const {
        getConfigDisplayFormat, getSparklineConfig, getNumericPaddingRight, getValKey, getValHeader,
        resolveMeasureHeaderGroupLabel, measureAxisValueField, isMeasureAxisValueColumnId,
        getConfigForColumnId, getMeasureAxisRowValueConfig, buildMeasureHeaderStyle, isSparklineHiddenColumn
    } = measures;
    const {
        isEditableMeasureConfig, getCellRowId, getResolvedCellValue, getFieldSparklineRawValue,
        renderSparklineCellContent, renderConfiguredInlineSparkline, resolveEditableCellState,
        renderEditableCell, renderNumericCell, renderSparklineValueCellContent
    } = cells;
    const { sortingFn } = sort;
    const ignoreKeys = new Set(['_id', 'depth', '_isTotal', '_path', '_pathFields', '_rowMeta', '_sourceRow', 'uuid', ...rowFields, ...colFields]);
    const measureIds = new Set(valConfigs.map(v => getValKey(v)));
    const isRelevantColumnId = (columnId: string) => {
        if (!columnId || ignoreKeys.has(columnId)) return false;
        if (isMeasureAxisValueColumnId(columnId)) return true;
        if (measureIds.has(columnId)) return true;
        if (columnId.startsWith('__RowTotal__')) return true;
        return Boolean(getConfigForColumnId(columnId));
    };

    const buildServerValueColumn = (columnId: string, sizeOverride = defaultColumnWidths.subtotal) => {
        if (!isRelevantColumnId(columnId)) return null;
        if (isSparklineHiddenColumn(columnId)) return null;

        const columnConfig = getConfigForColumnId(columnId);
        const columnSparklineConfig = columnConfig && getSparklineConfig(columnConfig);
        const isColumnFieldSparkline = Boolean(columnSparklineConfig && columnSparklineConfig.source === 'field');
        const isColumnFieldSparklineValueMode = Boolean(isColumnFieldSparkline && columnSparklineConfig.displayMode === 'value');
        // Use a wider default for field-array sparkline columns
        const effectiveSize = isColumnFieldSparkline && !isColumnFieldSparklineValueMode && sizeOverride === defaultColumnWidths.subtotal
            ? defaultColumnWidths.subtotal + 64
            : sizeOverride;
        return {
            id: columnId,

            accessorFn: (row: InteropValue) => {
                const rawValue = row && row[columnId] !== undefined ? row[columnId] : undefined;
                return isColumnFieldSparklineValueMode
                    ? resolveSparklineMetricValue(normalizeSparklinePoints(rawValue), columnSparklineConfig.metric)
                    : rawValue;
            },
            header: columnConfig
                ? (isColumnFieldSparkline
                    ? (isColumnFieldSparklineValueMode ? (columnConfig.label || getValHeader(columnConfig)) : buildSparklineHeader(columnConfig, columnConfig.field))
                    : getValHeader(columnConfig))
                : columnId,
            size: Number.isFinite(Number(effectiveSize)) ? Number(effectiveSize) : defaultColumnWidths.subtotal,
            sortingFn,
            enableSorting: !isColumnFieldSparkline || isColumnFieldSparklineValueMode,
            meta: {
                headerStyle: buildMeasureHeaderStyle(columnConfig),
                measureField: columnConfig && columnConfig.field ? columnConfig.field : undefined,
                preserveHeaderLabel: Boolean(columnConfig && columnConfig.label),
                shortLabel: columnConfig && columnConfig.shortLabel ? String(columnConfig.shortLabel) : null,
                headerGroup: resolveMeasureHeaderGroupLabel(columnConfig, columnId),
                dataBars: Boolean(columnConfig && columnConfig.dataBars),
            },

            cell: (info: InteropValue) => {
                const matchedConfig = getMeasureAxisRowValueConfig(info.row && info.row.original) || columnConfig;
                const fieldSparklineConfig = matchedConfig && getSparklineConfig(matchedConfig);
                const isFieldSparkline = Boolean(fieldSparklineConfig && fieldSparklineConfig.source === 'field');
                const isFieldSparklineValueMode = Boolean(isFieldSparkline && fieldSparklineConfig.displayMode === 'value');
                // Field-array sparkline: cell value IS the series, render full-size
                if (isFieldSparkline) {
                    const points = normalizeSparklinePoints(getFieldSparklineRawValue(info, matchedConfig, columnId));
                    if (points.length > 0) {
                        const openDataModal = (event: InteropValue) => {
                            if (event && typeof event.stopPropagation === 'function') {
                                event.stopPropagation();
                            }
                            if (openSparklineDataModalRef && openSparklineDataModalRef.current) {
                                openSparklineDataModalRef.current({
                                    points,
                                    headerLabel: buildSparklineHeader(matchedConfig, columnId),
                                    config: matchedConfig,
                                    sparklineConfig: fieldSparklineConfig,
                                });
                            }
                        };
                        if (isFieldSparklineValueMode) {
                            return renderSparklineValueCellContent({
                                info,
                                points,
                                config: matchedConfig,
                                sparklineConfig: fieldSparklineConfig,
                                columnId,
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
                                    info,
                                    points,
                                    config: matchedConfig,
                                    sparklineConfig: fieldSparklineConfig,
                                    columnId,
                                    compact: false,
                                })}
                            </div>
                        );
                    }
                    return null;
                }

                const sparklineCell = renderConfiguredInlineSparkline(info, matchedConfig);
                if (sparklineCell) {
                    return sparklineCell;
                }

                const value = getResolvedCellValue(info);
                const editableCell = renderEditableCell(info, matchedConfig, isEditableMeasureConfig(matchedConfig, columnId));
                if (editableCell) {
                    return editableCell;
                }

                const fmt = getConfigDisplayFormat(matchedConfig);
                const rowPath = getCellRowId(info);
                const {
                    contentStyle, renderedNode,
                } = renderNumericCell(value, fmt, rowPath, info.column.id, info.row && info.row.original, matchedConfig, info.publicCell);
                return (
                    <div style={{width:'100%', height:'100%', display:'flex', alignItems:'center', justifyContent:'flex-end', paddingRight:getNumericPaddingRight(), ...contentStyle}} onContextMenu={e => handleContextMenu(e, value, info.column.id, info.row)}>
                        {renderedNode}
                    </div>
                );
            }
        };
    };

    const buildPlaceholderColumn = (schemaIndex: InteropValue, sizeOverride = defaultColumnWidths.schemaFallback) => ({
        id: `__schema_placeholder__${schemaIndex}`,
        header: '',
        headerVal: '',
        accessorFn: () => '',
        size: Number.isFinite(Number(sizeOverride)) ? Number(sizeOverride) : defaultColumnWidths.schemaFallback,
        enableSorting: false,
        enableResizing: false,
        meta: {
            isSchemaPlaceholder: true,
            schemaIndex,
        },
        cell: () => <div style={{width:'100%', height:'100%'}} />,
    });

    const buildRecursiveTree = (cols: InteropValue) : InteropValue => {
        const root: { columns: InteropValue[] } = { columns: [] };
        cols.forEach((col: InteropValue) => {
            const key = col.id;
            if (!key) return;
            // Sparkline summary columns are independent leaves — bypass hierarchy parsing
            if (key.startsWith('__sparkline__')) {
                root.columns.push({ ...col, enablePinning: true });
                return;
            }
            let dimStr = key;
            let measureStr: string | null = "";

            const matchedConfig = getConfigForColumnId(key);
            if (matchedConfig) {
                const matchedSparklineConfig = getSparklineConfig(matchedConfig);
                const exactKeys = matchedConfig.agg === 'formula'
                    ? [
                        matchedConfig.alias,
                        matchedConfig.id,
                        matchedConfig.field ? `${matchedConfig.field}_formula` : null,
                        matchedConfig.field,
                      ].filter(Boolean)
                    : [
                        matchedConfig.alias,
                        matchedConfig.id,
                        matchedConfig.field ? `${matchedConfig.field}_${matchedConfig.agg}` : null,
                      ].filter(Boolean);

                const candidateSuffixes = exactKeys.map((entry) => `_${entry}`);
                if (
                    matchedConfig.formulaScope === 'columns' ||
                    exactKeys.some((entry) => key.toLowerCase() === String(entry).toLowerCase())
                ) {
                    dimStr = '';
                } else {
                    const matchedSuffix = candidateSuffixes.find((s) => key.toLowerCase().endsWith(s.toLowerCase()));
                    if (matchedSuffix) {
                        dimStr = key.substring(0, key.length - matchedSuffix.length);
                    }
                }
                measureStr = matchedSparklineConfig && matchedSparklineConfig.source === 'field'
                    ? (matchedSparklineConfig.displayMode === 'value'
                        ? (matchedConfig.label || formatDisplayLabel(matchedConfig.field))
                        : buildSparklineHeader(matchedConfig, matchedConfig.field))
                    : getValHeader(matchedConfig);
            } else if (isMeasureAxisValueColumnId(key)) {
                const suffix = `_${measureAxisValueField}`;
                if (key.endsWith(suffix)) {
                    dimStr = key.substring(0, key.length - suffix.length);
                }
                measureStr = measureAxisValueField;
            }
            if (!matchedConfig) {
                 const parts = key.split('_');
                 if (parts.length > 1 && !isMeasureAxisValueColumnId(key)) {
                     dimStr = parts.slice(0, parts.length - 2).join('_');
                     measureStr = parts.slice(parts.length - 2).join(' ');
                     if (!dimStr) dimStr = "Total";
                 }
            }

            const dimPath = dimStr ? dimStr.split('|') : [];
            let current = root;
            let pathKey = '';
            let parentCollapsed = false;
            for (let idx = 0; idx < dimPath.length; idx++) {
                const val = dimPath[idx].trim();
                if (idx > 0 && !isColExpanded(pathKey)) {
                    parentCollapsed = true;
                    break;
                }

                const currentPathKey = pathKey ? `${pathKey}|||${val}` : val;
                pathKey = currentPathKey;

                let node = current.columns.find(c => c.groupValue === val);
                if (!node) {
                    node = {
                        id: `group_${currentPathKey}`,
                        groupValue: val,
                        headerVal: formatDisplayLabel(val),
                        header: ( { publicHeaderRenderer }: { publicHeaderRenderer?: InteropValue }) => (
                            <div style={{display:'flex', alignItems:'center', gap:4, width:'100%', overflow:'hidden'}}>
                                <span style={{flex:1, overflow:'hidden', textOverflow:'ellipsis', whiteSpace:'nowrap'}} title={formatDisplayLabel(val)}>
                                    {publicHeaderRenderer ? publicHeaderRenderer({ colId: `group_${currentPathKey}`, label: formatDisplayLabel(val) }) : formatDisplayLabel(val)}
                                </span>
                                <span onClick={(e) => { e.stopPropagation(); toggleCol(currentPathKey); }} style={{cursor:'pointer', display:'flex', opacity:0.6, flexShrink:0}}>
                                    {isColExpanded(currentPathKey) ? <Icons.ColCollapse/> : <Icons.ColExpand/>}
                                </span>
                            </div>
                        ),
                        columns: [],
                        enablePinning: true
                    };
                    current.columns.push(node);
                }
                current = node;
            }
            if (parentCollapsed) {
                 if (current.columns.length === 0) {
                     current.columns.push({
                        id: pathKey + "_collapsed",
                        header: "...",
                        size: defaultColumnWidths.collapsedPlaceholder,
                        accessorFn: () => "",
                        cell: () => <div style={{color:'#999', textAlign:'center'}}>...</div>
                    });
                 }
                 return;
            }
            if (isColExpanded(pathKey) || dimPath.length === 0) {
                const newCol = { ...col, header: measureStr || col.header, enablePinning: true };
                if (resolveEditableCellState({ column: { id: key }, getValue: () => undefined }, matchedConfig, isEditableMeasureConfig(matchedConfig, key))) {
                    newCol.cell =  (info: InteropValue) => {
                        const editableCell = renderEditableCell(info, matchedConfig, isEditableMeasureConfig(matchedConfig, key));
                        if (editableCell) return editableCell;
                        return col.cell ? col.cell(info) : null;
                    };
                }
                current.columns.push(newCol);
            } else if (current.columns.length === 0) {
                 current.columns.push({
                    id: pathKey + "_collapsed",
                    header: "...",
                    size: defaultColumnWidths.collapsedPlaceholder,
                    accessorFn: () => "",
                    cell: () => <div style={{color:'#999', textAlign:'center'}}>...</div>
                });
            }
        });

        const applyGroupsRecursively = (colsList: InteropValue, prefix: InteropValue) => {
            const withSubGroups: InteropValue[] = (Array.isArray(colsList) ? colsList : []).map((node) : InteropValue => (
                node && Array.isArray(node.columns)
                    ? { ...node, columns: applyGroupsRecursively(node.columns, node.id || prefix) }
                    : node
            ));
            return applyMeasureHeaderGroups(withSubGroups, prefix);
        };
        return applyGroupsRecursively(root.columns, 'pivot');
    };

    const decorateRowTotalColumn = (column: InteropValue) => {
        if (!column) return null;

        const decorated = { ...column };
        if (typeof decorated.header === 'string' && decorated.header.startsWith('__RowTotal__')) {
            decorated.header = decorated.header.replace('__RowTotal__', 'Total ');
        }
        decorated.cell =  (info: InteropValue) => {
            const config = getConfigForColumnId(decorated.id)
                || valConfigs.find(v => v && v.field && decorated.id.includes(v.field));

            const value = getResolvedCellValue(info);
            const rowPath = getCellRowId(info);
            const {
                contentStyle, renderedNode,
            } = renderNumericCell(value, getConfigDisplayFormat(config), rowPath, info.column.id, info.row && info.row.original, config, info.publicCell);
            return (
                <div style={{width:'100%', height:'100%', display:'flex', alignItems:'center', justifyContent:'flex-end', paddingRight:getNumericPaddingRight(), fontWeight:'bold', ...contentStyle}} onContextMenu={e => handleContextMenu(e, value, info.column.id, info.row)}>
                    {renderedNode}
                </div>
            );
        };
        return decorated;
    };
    return { buildServerValueColumn, buildPlaceholderColumn, buildRecursiveTree, decorateRowTotalColumn };
}
