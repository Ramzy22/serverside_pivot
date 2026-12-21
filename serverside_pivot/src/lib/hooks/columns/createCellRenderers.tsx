import type { InteropValue } from '../interop';
import React from 'react';
import Icons from '../../utils/Icons';
import SparklineCell from '../../components/Table/SparklineCell';
import {
    formatValue, formatDisplayLabel, isDisplayNegative, resolveNumericDisplayValue,
    unwrapNumericDisplayFormat,
} from '../../utils/helpers';
import { CELL_CONTENT_RESET_STYLE, isDarkTheme } from '../../utils/styles';
import {
    buildSparklineHeader, normalizeSparklinePoints, resolveSparklineDeltaValue,
    resolveSparklineMetricValue,
} from '../../utils/sparklines';
import type { createMeasureConfig } from './createMeasureConfig';
import type { ColumnDefsOptions } from './options';
import { HIERARCHY_INDENT_PX } from './shared';

// Keep the editor with the optional edit panel. Read-only grids never load either.
const EditableCell = React.lazy(() => import(/* webpackChunkName: "pivot-edit-panel" */ '../../components/Table/EditableCell'));

export function createCellRenderers(
    options: ColumnDefsOptions,
    measures: ReturnType<typeof createMeasureConfig>,
) {
    const {
        viewMode, treeConfig, filteredData, theme, validationRules, onCellEdit, onEditBlocked,
        resolveEditorPresentation, rowEditMode, getRowEditSession, onRequestRowStart, onRowDraftChange,
        onRequestRowSave, onRequestRowCancel, requestEditorOptions, handleContextMenu, decimalPlaces,
        defaultValueFormat, numberGroupSeparator, columnDecimalOverrides, columnFormatOverrides,
        columnGroupSeparatorOverrides, cellFormatRules, pivotMode, detailMode, isDetailOpenForRow,
        onToggleDetail, resolveCellDisplayValue, dataBarsColumnsRef, valueScale, unitSuffix
    } = options;
    const {
        getConfigDisplayFormat, getSparklineConfig, formatSparklineMetricValue, formatSparklineDeltaValue,
        buildSparklineCellTitle, getCurrentTheme, getNumericPaddingRight, getValKey,
        matchesValueConfigColumnId, getConfigForColumnId
    } = measures;

    const isEditableMeasureConfig = (config: InteropValue, columnId: string) => {
        if (!config || typeof config !== 'object') return false;
        if (typeof columnId === 'string' && columnId.startsWith('__RowTotal__')) return false;

        const normalizedAgg = String(config.agg || '').trim().toLowerCase();
        if (!normalizedAgg || normalizedAgg === 'formula') return false;
        if (config.windowFn) return false;
        return !['count', 'count_distinct', 'distinct_count'].includes(normalizedAgg);
    };

    const getCellRowId = (info: InteropValue) => {
        const row = info && info.row;
        if (!row) return null;
        return row.original && row.original._path ? row.original._path : row.id;
    };

    const getResolvedCellValue = (info: InteropValue) => {
        if (!info) return undefined;

        const rawValue = info.getValue();
        if (typeof resolveCellDisplayValue !== 'function') return rawValue;
        return resolveCellDisplayValue(getCellRowId(info), info.column && info.column.id, rawValue);
    };

    const getFieldSparklineRawValue = (info: InteropValue, config: InteropValue, columnId: string) => {
        const rowData = info && info.row ? info.row.original : null;
        if (!rowData) return getResolvedCellValue(info);

        const rawColumnValue = columnId ? rowData[columnId] : undefined;
        const rawFieldValue = config && config.field ? rowData[config.field] : undefined;
        const rawValue = rawColumnValue !== undefined && rawColumnValue !== null
            ? rawColumnValue
            : rawFieldValue;
        if (typeof resolveCellDisplayValue !== 'function') return rawValue;
        return resolveCellDisplayValue(getCellRowId(info), columnId, rawValue);
    };

    const renderSparklineCellContent = ({
        info,
        points,
        config,
        sparklineConfig,
        columnId,
        compact = false,
    }: { info?: InteropValue; points?: InteropValue; config?: InteropValue; sparklineConfig?: InteropValue; columnId?: InteropValue; compact?: InteropValue }) => {
        if (!Array.isArray(points) || points.length === 0) return null;

        const summaryMetric = resolveSparklineMetricValue(points, sparklineConfig.metric);
        const deltaMetric = resolveSparklineDeltaValue(points);
        const headerLabel = buildSparklineHeader(config, config && config.field ? config.field : columnId);
        return (
            <SparklineCell
                points={points}
                type={sparklineConfig.type}
                theme={theme}
                color={sparklineConfig.color}
                positiveColor={sparklineConfig.positiveColor}
                negativeColor={sparklineConfig.negativeColor}
                areaOpacity={sparklineConfig.areaOpacity}
                showCurrentValue={compact ? false : sparklineConfig.showCurrentValue}
                showDelta={compact ? false : sparklineConfig.showDelta}
                currentLabel={formatSparklineMetricValue(summaryMetric, config, columnId)}
                deltaLabel={formatSparklineDeltaValue(deltaMetric, config, columnId)}
                deltaValue={deltaMetric}
                compact={compact || sparklineConfig.compact}
                title={buildSparklineCellTitle(
                    headerLabel,
                    points,
                    formatSparklineMetricValue(summaryMetric, config, columnId),
                    formatSparklineDeltaValue(deltaMetric, config, columnId),
                )}
            />
        );
    };

    const renderConfiguredInlineSparkline = (info: InteropValue, config: InteropValue) => {
        if (getMeasureRenderer(info.publicCell, config)) return null;

        const sparklineConfig = getSparklineConfig(config);
        if (!sparklineConfig || sparklineConfig.source !== 'field') return null;

        const columnId = info && info.column ? info.column.id : null;
        const points = normalizeSparklinePoints(getFieldSparklineRawValue(info, config, columnId));
        if (points.length === 0) return null;
        if (sparklineConfig.displayMode === 'value') {
            return renderSparklineValueCellContent({
                info,
                points,
                config,
                sparklineConfig,
                columnId,
            });
        }
        return renderSparklineCellContent({
            info,
            points,
            config,
            sparklineConfig,
            columnId,
            compact: true,
        });
    };
    /**
     * resolveSparklineSourceColumnIds — finds all source column IDs that
     * match a sparkline-configured metric. Lifted to this scope so both
     * source-column hiding and buildSparklineSummaryColumns can use it.
     */
    const resolveSparklineSourceColumnIds = (config: InteropValue, colSchema: InteropValue, auxIds: InteropValue) => {
        if (!config) return [];

        const collected: InteropValue[] = [];
        const seen = new Set();
        const schemaCols = colSchema || [];
        const aux = auxIds || [];
        const pushId = (rawId: InteropValue) => {
            const candidateId = typeof rawId === 'string' ? rawId : null;
            if (
                !candidateId
                || seen.has(candidateId)
                || candidateId.startsWith('__RowTotal__')
                || candidateId.startsWith('__sparkline__')
                || !matchesValueConfigColumnId(candidateId, config)
            ) {
                return;
            }
            seen.add(candidateId);
            collected.push(candidateId);
        };
        schemaCols.forEach((entry: InteropValue) => pushId(entry && entry.id));
        aux.forEach(pushId);
        return collected;
    };

    const resolveEditableCellState = (info: InteropValue, config: InteropValue, defaultEditable = false) => {
        if (typeof resolveEditorPresentation !== 'function') return null;
        return resolveEditorPresentation(
            getCellRowId(info),
            info && info.column ? info.column.id : null,
            config,
            getResolvedCellValue(info),
            defaultEditable,
        );
    };

    const renderEditableCell = (info: InteropValue, config: InteropValue, defaultEditable = false) => {
        const editableState = resolveEditableCellState(info, config, defaultEditable);
        if (!editableState || !editableState.editorConfig || editableState.editorConfig.editable === false) {
            return null;
        }
        return (
            <React.Suspense fallback={String(getResolvedCellValue(info) ?? '')}>
                <EditableCell
                    getValue={info.getValue}
                    row={info.row}
                    column={info.column}
                    columnConfig={config}
                    displayValue={getResolvedCellValue(info)}
                    format={getConfigDisplayFormat(config)}
                    numberGroupSeparator={numberGroupSeparator}
                    validationRules={validationRules}
                    onCellEdit={onCellEdit}
                    onEditBlocked={onEditBlocked}
                    handleContextMenu={handleContextMenu}
                    editingDisabled={Boolean(editableState.editingDisabled)}
                    editingDisabledReason={editableState.editingDisabledReason || null}
                    rowEditMode={rowEditMode}
                    editorConfig={editableState.editorConfig}
                    rowEditSession={typeof getRowEditSession === 'function' ? getRowEditSession(getCellRowId(info)) : null}
                    onRequestRowStart={onRequestRowStart}
                    onRowDraftChange={onRowDraftChange}
                    onRequestRowSave={onRequestRowSave}
                    onRequestRowCancel={onRequestRowCancel}
                    requestEditorOptions={requestEditorOptions}
                    editorOptions={editableState.options}
                    editorOptionsLoading={editableState.loading}
                />
            </React.Suspense>
        );
    };

    const getTreeHeaderLabel = () => {
        const labelField = treeConfig && typeof treeConfig === 'object' && typeof treeConfig.labelField === 'string'
            ? treeConfig.labelField
            : '';
        return labelField ? formatDisplayLabel(labelField) : 'Tree';
    };

    const getTreeDisplayMode = () => (
        treeConfig && typeof treeConfig === 'object' && treeConfig.displayMode === 'multipleColumns'
            ? 'multipleColumns'
            : 'singleColumn'
    );

    const getTreeLevelLabel = (level: number) => {
        const configuredLabels = treeConfig && Array.isArray(treeConfig.levelLabels)
            ? treeConfig.levelLabels
            : [];
        if (configuredLabels[level]) return configuredLabels[level];
        if (level === 0) return getTreeHeaderLabel();
        return `${getTreeHeaderLabel()} ${level + 1}`;
    };

    const treeDisplayMode = getTreeDisplayMode();
    const maxTreeDepth = viewMode === 'tree'
        ? filteredData.reduce((maxDepth: InteropValue, row: InteropValue) => {
            if (!row || typeof row !== 'object') return maxDepth;

            const depth = Number.isFinite(Number(row._depth))
                ? Number(row._depth)
                : (Number.isFinite(Number(row.depth)) ? Number(row.depth) : 0);
            return Math.max(maxDepth, depth);
        }, 0)
        : 0;

    const canShowDetailButton = detailMode && detailMode !== 'none' && typeof onToggleDetail === 'function';
    const renderDetailToggle = (row: InteropValue) => {
        if (!canShowDetailButton || !row || !row.original) return null;

        const rowPath = row.original._path || row.id;
        const canDetail = row.original._can_detail !== false;
        if (!canDetail) return null;

        const isOpen = typeof isDetailOpenForRow === 'function' ? isDetailOpenForRow(rowPath, row.id) : false;
        return (
            <button
                type="button"
                onClick={(e) => {
                    e.stopPropagation();
                    onToggleDetail(row);
                }}
                onMouseDown={(e) => {
                    e.preventDefault();
                    e.stopPropagation();
                }}
                style={{
                    border: 'none',
                    background: isOpen ? 'rgba(59, 130, 246, 0.14)' : 'transparent',
                    color: isOpen ? (theme.primary || '#2563EB') : theme.textSec,
                    cursor: 'pointer',
                    padding: '2px',
                    marginLeft: '8px',
                    borderRadius: '6px',
                    display: 'inline-flex',
                    alignItems: 'center',
                    justifyContent: 'center',
                    flexShrink: 0,
                }}
                title={isOpen ? 'Hide detail' : 'Show detail'}
            >
                <Icons.Visibility />
            </button>
        );
    };

    const getReportRowFormat = (rowData: InteropValue) => (
        pivotMode === 'report'
        && rowData
        && rowData._reportFormat
        && typeof rowData._reportFormat === 'object'
            ? rowData._reportFormat
            : null
    );

    const getReportRowDisplayLabel = (rowData: InteropValue) => {
        if (!rowData) return '';
        return rowData._reportDisplayLabel || rowData._label || rowData._id || '';
    };

    const renderHierarchyLabel = (label: InteropValue, publicCell: InteropValue) => publicCell?.hierarchyInnerRenderer
        ? publicCell.hierarchyInnerRenderer({ node: publicCell.node, label: String(label ?? '') })
        : label;

    const getMeasureRenderer = (publicCell: InteropValue, config: InteropValue) => config && publicCell?.cellRenderers?.get(String(getValKey(config)));
    const getReportIndentPx = (rowData: InteropValue, depth: number) => {
        const t = getCurrentTheme();
        const hasCustomIndent = t.treeIndent !== undefined && t.treeIndent !== null && Number.isFinite(Number(t.treeIndent)) && Number(t.treeIndent) >= 0;
        const reportFormat = getReportRowFormat(rowData);
        const indent = reportFormat && Number(reportFormat.indent);
        if (hasCustomIndent) {
            return (depth * Number(t.treeIndent)) + (Number.isFinite(indent) ? Math.max(0, indent) : 0);
        }
        return (depth * HIERARCHY_INDENT_PX) + (Number.isFinite(indent) ? Math.max(0, indent) : 0);
    };

    // Helper: render a numeric cell value with decimal precision, scaling, data-bar text priority, and negative/positive coloring
    const renderNumericCell = (value: InteropValue, fmt: InteropValue, rowPath: InteropValue, colId: string, rowData: InteropValue | null = null, colConfig: InteropValue | null = null, publicCell: InteropValue) => {
        const t = getCurrentTheme();
        const matchedColConfig = colConfig || (colId ? getConfigForColumnId(colId) : null);
        const reportFormat = getReportRowFormat(rowData);
        const reportNumberFormat = reportFormat && typeof reportFormat.numberFormat === 'string' && reportFormat.numberFormat.trim()
            ? reportFormat.numberFormat.trim()
            : null;

        const cellDec = colId !== undefined && columnDecimalOverrides && columnDecimalOverrides[colId] !== undefined
            ? columnDecimalOverrides[colId]
            : decimalPlaces;

        const effectiveGroupSeparator = colId !== undefined && columnGroupSeparatorOverrides && columnGroupSeparatorOverrides[colId] !== undefined
            ? columnGroupSeparatorOverrides[colId]
            : numberGroupSeparator;

        const effectiveFormat = colId !== undefined && columnFormatOverrides && Object.prototype.hasOwnProperty.call(columnFormatOverrides, colId)
            ? columnFormatOverrides[colId]
            : (reportNumberFormat || fmt || defaultValueFormat || null);
        const unwrappedFormat = unwrapNumericDisplayFormat(effectiveFormat);
        const isPillVariant = Boolean(
            (matchedColConfig && matchedColConfig.displayVariant === 'pill') || unwrappedFormat.isPill
        );

        const effectiveScale = matchedColConfig && matchedColConfig.valueScale !== undefined
            ? matchedColConfig.valueScale
            : valueScale;

        const effectiveSuffix = matchedColConfig && matchedColConfig.unitSuffix !== undefined
            ? matchedColConfig.unitSuffix
            : unitSuffix;

        const formatOptions = {
            valueScale: effectiveScale,
            unitSuffix: effectiveSuffix,
        };

        const formatted = formatValue(value, effectiveFormat, cellDec, effectiveGroupSeparator, formatOptions);
        const isNegative = isDisplayNegative(value, effectiveFormat, cellDec, formatOptions);
        const displayNumeric = resolveNumericDisplayValue(value, effectiveFormat, cellDec, formatOptions);
        const isPositive = typeof displayNumeric === 'number' && Number.isFinite(displayNumeric) && displayNumeric > 0;
        const cellKey = rowPath && colId ? `${rowPath}:::${colId}` : null;
        const cellFmt = cellFormatRules && cellKey ? cellFormatRules[cellKey] : null;
        const activeDataBars = dataBarsColumnsRef && dataBarsColumnsRef.current;
        const hasDataBar = Boolean(
            activeDataBars && typeof activeDataBars.has === 'function'
            && colId && activeDataBars.has(colId)
            && typeof value === 'number' && !Number.isNaN(value)
            && !(rowData && rowData._isTotal)
        );

        let colorOverride = null;
        if (cellFmt && cellFmt.color) {
            colorOverride = null;
        } else if (hasDataBar && t.dataBarText !== undefined && t.dataBarText !== null) {
            colorOverride = t.dataBarText === 'inherit' ? null : t.dataBarText;
        } else if (isNegative) {
            colorOverride = t.negativeText || 'red';
        } else if (isPositive && t.positiveText) {
            colorOverride = t.positiveText;
        }

        const contentStyle = colorOverride
            ? { ...CELL_CONTENT_RESET_STYLE, color: colorOverride }
            : CELL_CONTENT_RESET_STYLE;
        const renderer = getMeasureRenderer(publicCell, matchedColConfig);
        if (renderer) {
            return { formatted, contentStyle, renderedNode: renderer({ node: publicCell.node, value, formatted }) };
        }
        const hasNumericValue = typeof value === 'number' && Number.isFinite(value) && formatted !== '';
        if (isPillVariant && hasNumericValue && !(rowData && rowData._isTotal)) {
            const darkMode = isDarkTheme(t);
            const innerFmtStr = unwrappedFormat.innerFormat || '';
            const isPercentLike = innerFmtStr.includes('percent');
            const isStrongPositive = !isNegative && isPositive && (isPercentLike ? displayNumeric >= 0.2 : true);
            let pillBg = darkMode ? 'rgba(148, 163, 184, 0.14)' : 'rgba(100, 116, 139, 0.10)';
            let pillFg = t.textSec || '#475569';
            let pillBorder = darkMode ? 'rgba(148, 163, 184, 0.25)' : 'rgba(100, 116, 139, 0.20)';
            if (isNegative) {
                pillBg = darkMode ? 'rgba(244, 63, 94, 0.18)' : 'rgba(220, 38, 38, 0.10)';
                pillFg = t.negativeText || (darkMode ? '#FDA4AF' : '#DC2626');
                pillBorder = darkMode ? 'rgba(244, 63, 94, 0.32)' : 'rgba(220, 38, 38, 0.22)';
            } else if (isStrongPositive) {
                pillBg = darkMode ? 'rgba(52, 211, 153, 0.16)' : 'rgba(5, 150, 105, 0.11)';
                pillFg = darkMode ? '#34D399' : '#059669';
                pillBorder = darkMode ? 'rgba(52, 211, 153, 0.30)' : 'rgba(5, 150, 105, 0.24)';
            } else if (isPositive) {
                pillBg = darkMode ? 'rgba(96, 165, 250, 0.16)' : (t.select || 'rgba(79, 70, 229, 0.10)');
                pillFg = darkMode ? '#93C5FD' : (t.primary || '#4F46E5');
                pillBorder = darkMode ? 'rgba(96, 165, 250, 0.30)' : 'rgba(79, 70, 229, 0.22)';
            }
            const renderedNode = (
                <span
                    data-pivot-pill="true"
                    style={{
                        display: 'inline-flex',
                        alignItems: 'center',
                        justifyContent: 'center',
                        padding: '2px 8px',
                        borderRadius: '999px',
                        fontSize: '0.88em',
                        fontWeight: 600,
                        lineHeight: 1.35,
                        letterSpacing: '-0.01em',
                        background: pillBg,
                        color: (cellFmt && cellFmt.color) ? cellFmt.color : pillFg,
                        border: `1px solid ${pillBorder}`,
                        fontVariantNumeric: 'tabular-nums',
                    }}
                >
                    {formatted}
                </span>
            );
            return { formatted, contentStyle, renderedNode };
        }
        return { formatted, contentStyle, renderedNode: formatted };
    };

    const renderSparklineValueCellContent = ({
        info,
        points,
        config,
        sparklineConfig,
        columnId,
        onDoubleClick = null,
    }: { info?: InteropValue; points?: InteropValue; config?: InteropValue; sparklineConfig?: InteropValue; columnId?: InteropValue; onDoubleClick?: React.MouseEventHandler | null }) => {
        const metricValue = resolveSparklineMetricValue(points, sparklineConfig.metric);
        const deltaMetric = resolveSparklineDeltaValue(points);
        const rowPath = getCellRowId(info);
        const {
            contentStyle, renderedNode,
        } = renderNumericCell(metricValue, getConfigDisplayFormat(config), rowPath, columnId, info.row && info.row.original, config, info.publicCell);
        const headerLabel = buildSparklineHeader(config, config && config.field ? config.field : columnId);
        return (
            <div
                data-pivot-sparkline-value-cell="true"
                data-pivot-sparkline-display="value"
                data-pivot-sparkline-points={Array.isArray(points) ? points.length : 0}
                style={{ width:'100%', height:'100%', display:'flex', alignItems:'center', justifyContent:'flex-end', paddingRight:getNumericPaddingRight(), ...contentStyle }}
                onDoubleClick={onDoubleClick || undefined}
                title={buildSparklineCellTitle(
                    headerLabel,
                    points,
                    formatSparklineMetricValue(metricValue, config, columnId),
                    formatSparklineDeltaValue(deltaMetric, config, columnId),
                )}
            >
                {renderedNode}
            </div>
        );
    };
    return {
        isEditableMeasureConfig, getCellRowId, getResolvedCellValue, getFieldSparklineRawValue,
        renderSparklineCellContent, renderConfiguredInlineSparkline, resolveSparklineSourceColumnIds,
        resolveEditableCellState, renderEditableCell, getTreeHeaderLabel, getTreeLevelLabel,
        treeDisplayMode, maxTreeDepth, renderDetailToggle, getReportRowFormat, getReportRowDisplayLabel,
        renderHierarchyLabel, getMeasureRenderer, getReportIndentPx, renderNumericCell,
        renderSparklineValueCellContent,
    };
}
