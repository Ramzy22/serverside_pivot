import type { InteropValue } from '../interop';
import {
    DEFAULT_CHART_PANEL_ROW_LIMIT, DEFAULT_CHART_PANEL_COLUMN_LIMIT, DEFAULT_CHART_GRAPH_HEIGHT,
    DEFAULT_FLOATING_CHART_PANEL_HEIGHT, MIN_CHART_PANEL_WIDTH, MAX_CHART_PANEL_WIDTH,
    MIN_FLOATING_CHART_PANEL_HEIGHT, MIN_TABLE_PANEL_WIDTH, VALID_CHART_DOCK_POSITIONS, VALID_CHART_TYPES,
    VALID_CHART_SORT_MODES, VALID_CHART_INTERACTION_MODES, VALID_CHART_SERVER_SCOPES,
} from './constants';
import { isValidChartMeasureIds, sanitizeChartDefinitionName, createChartDefinitionId, cloneSerializable } from './common';

// ─── Chart Definition Normalization ────────────────────────────────────────

export const clampFloatingChartRect = (rect: InteropValue, containerRect: InteropValue) => {
    const source = rect && typeof rect === 'object' ? rect : {};
    const rawWidth = Number(source.width);
    const rawHeight = Number(source.height);
    const rawLeft = Number(source.left);
    const rawTop = Number(source.top);
    const width = Number.isFinite(rawWidth) ? Math.max(MIN_CHART_PANEL_WIDTH, Math.floor(rawWidth)) : 430;
    const height = Number.isFinite(rawHeight) ? Math.max(MIN_FLOATING_CHART_PANEL_HEIGHT, Math.floor(rawHeight)) : DEFAULT_FLOATING_CHART_PANEL_HEIGHT;
    const left = Number.isFinite(rawLeft) ? Math.floor(rawLeft) : 24;
    const top = Number.isFinite(rawTop) ? Math.floor(rawTop) : 24;

    if (!containerRect || !Number.isFinite(containerRect.width) || !Number.isFinite(containerRect.height)) {
        return { left: Math.max(0, left), top: Math.max(0, top), width, height };
    }

    const maxWidth = Math.max(MIN_CHART_PANEL_WIDTH, Math.floor(containerRect.width) - 12);
    const maxHeight = Math.max(MIN_FLOATING_CHART_PANEL_HEIGHT, Math.floor(containerRect.height) - 12);
    const safeWidth = Math.max(MIN_CHART_PANEL_WIDTH, Math.min(maxWidth, width));
    const safeHeight = Math.max(MIN_FLOATING_CHART_PANEL_HEIGHT, Math.min(maxHeight, height));
    const maxLeft = Math.max(0, Math.floor(containerRect.width) - safeWidth);
    const maxTop = Math.max(0, Math.floor(containerRect.height) - safeHeight);

    return {
        left: Math.max(0, Math.min(maxLeft, left)),
        top: Math.max(0, Math.min(maxTop, top)),
        width: safeWidth,
        height: safeHeight,
    };
};

export const normalizeChartDefinition = (value: InteropValue, fallback: Record<string, InteropValue> = {}) => {
    const source = value && typeof value === 'object' ? value : {};
    const fallbackSource = fallback && typeof fallback === 'object' ? fallback : {};
    const chartType = VALID_CHART_TYPES.has(source.chartType) ? source.chartType : (VALID_CHART_TYPES.has(fallbackSource.chartType) ? fallbackSource.chartType : 'bar');
    const barLayout = source.barLayout === 'stacked' || source.barLayout === 'grouped'
        ? source.barLayout
        : (fallbackSource.barLayout === 'stacked' ? 'stacked' : 'grouped');

    const axisMode = source.axisMode === 'horizontal' || source.axisMode === 'vertical'
        ? source.axisMode
        : (fallbackSource.axisMode === 'horizontal' ? 'horizontal' : 'vertical');

    const orientation = source.orientation === 'columns' || source.orientation === 'rows'
        ? source.orientation
        : (fallbackSource.orientation === 'columns' ? 'columns' : 'rows');

    const interactionMode = VALID_CHART_INTERACTION_MODES.has(source.interactionMode)
        ? source.interactionMode
        : (VALID_CHART_INTERACTION_MODES.has(fallbackSource.interactionMode) ? fallbackSource.interactionMode : 'focus');

    const sortMode = VALID_CHART_SORT_MODES.has(source.sortMode)
        ? source.sortMode
        : (VALID_CHART_SORT_MODES.has(fallbackSource.sortMode) ? fallbackSource.sortMode : 'natural');

    const measureIds = isValidChartMeasureIds(source.measureIds)
        ? (Array.isArray(source.measureIds) ? [...source.measureIds] : source.measureIds)
        : (isValidChartMeasureIds(fallbackSource.measureIds)
            ? (Array.isArray(fallbackSource.measureIds) ? [...fallbackSource.measureIds] : fallbackSource.measureIds)
            : 'all');

    const serverScope = VALID_CHART_SERVER_SCOPES.has(source.serverScope)
        ? source.serverScope
        : (VALID_CHART_SERVER_SCOPES.has(fallbackSource.serverScope) ? fallbackSource.serverScope : 'viewport');

    const hierarchyLevel = source.hierarchyLevel === 'all' || (typeof source.hierarchyLevel === 'number' && source.hierarchyLevel >= 1)
        ? source.hierarchyLevel
        : (fallbackSource.hierarchyLevel === 'all' || (typeof fallbackSource.hierarchyLevel === 'number' && fallbackSource.hierarchyLevel >= 1)
            ? fallbackSource.hierarchyLevel
            : 'all');

    const rowLimit = Number.isFinite(Number(source.rowLimit))
        ? Math.max(1, Math.floor(Number(source.rowLimit)))
        : (Number.isFinite(Number(fallbackSource.rowLimit)) ? Math.max(1, Math.floor(Number(fallbackSource.rowLimit))) : DEFAULT_CHART_PANEL_ROW_LIMIT);

    const columnLimit = Number.isFinite(Number(source.columnLimit))
        ? Math.max(1, Math.floor(Number(source.columnLimit)))
        : (Number.isFinite(Number(fallbackSource.columnLimit)) ? Math.max(1, Math.floor(Number(fallbackSource.columnLimit))) : DEFAULT_CHART_PANEL_COLUMN_LIMIT);

    const width = Number.isFinite(Number(source.width))
        ? Math.max(MIN_CHART_PANEL_WIDTH, Math.min(MAX_CHART_PANEL_WIDTH, Math.floor(Number(source.width))))
        : (Number.isFinite(Number(fallbackSource.width))
            ? Math.max(MIN_CHART_PANEL_WIDTH, Math.min(MAX_CHART_PANEL_WIDTH, Math.floor(Number(fallbackSource.width))))
            : 430);

    const chartHeight = Number.isFinite(Number(source.chartHeight))
        ? Math.max(180, Math.floor(Number(source.chartHeight)))
        : (Number.isFinite(Number(fallbackSource.chartHeight))
            ? Math.max(180, Math.floor(Number(fallbackSource.chartHeight)))
            : DEFAULT_CHART_GRAPH_HEIGHT);

    return {
        id: sanitizeChartDefinitionName(source.id || fallbackSource.id || createChartDefinitionId('chart'), 'chart'),
        name: sanitizeChartDefinitionName(source.name || fallbackSource.name || 'Live Chart', 'Live Chart'),
        chartTitle: sanitizeChartDefinitionName(source.chartTitle || fallbackSource.chartTitle || source.name || fallbackSource.name || 'Chart', 'Chart'),
        source: source.source === 'selection' || source.source === 'pivot'
            ? source.source
            : (fallbackSource.source === 'selection' ? 'selection' : 'pivot'),
        chartType,
        barLayout,
        axisMode,
        orientation,
        hierarchyLevel,
        rowLimit,
        columnLimit,
        width,
        chartHeight,
        sortMode,
        measureIds,
        interactionMode,
        serverScope,
        chartLayers: cloneSerializable(
            Array.isArray(source.chartLayers)
                ? source.chartLayers
                : (Array.isArray(fallbackSource.chartLayers) ? fallbackSource.chartLayers : []),
            []
        ),
    };
};

export const sanitizeChartDefinitions = (definitions: InteropValue, fallbackDefinition: InteropValue) => {
    const sourceDefinitions = Array.isArray(definitions) ? definitions : [];
    const normalized = sourceDefinitions
        .filter((item) => item && typeof item === 'object')
        .map((item, index) => normalizeChartDefinition(item, {
            ...fallbackDefinition,
            id: item.id || `chart-${index + 1}`,
            name: item.name || `Chart ${index + 1}`,
        }));

    if (normalized.length > 0) return normalized;
    return [normalizeChartDefinition(fallbackDefinition, fallbackDefinition)];
};

// ─── Chart Column Utilities ────────────────────────────────────────────────

export const serializeChartColumn = (column: InteropValue): Record<string, InteropValue> | null => {
    if (!column || typeof column !== 'object') return null;

    const columnMeta = (column.columnDef && column.columnDef.meta) || column.meta || null;
    if (columnMeta && columnMeta.isSparklineSummary) return null;
    return {
        id: column.id || null,
        headerVal: column.headerVal !== undefined ? column.headerVal : null,
        columnDef: column.columnDef
            ? {
                header: typeof column.columnDef.header === 'string' ? column.columnDef.header : null,
                headerVal: column.columnDef.headerVal !== undefined ? column.columnDef.headerVal : null,
            }
            : null,
        parent: column.parent ? serializeChartColumn(column.parent) : null,
    };
};

export const serializeChartColumns = (columns: InteropValue) => (
    Array.isArray(columns)
        ? columns.map((column) => serializeChartColumn(column)).filter((column) => column !== null)
        : []
);

export const getRequestedChartSeriesColumnIds = (chartType: InteropValue, chartLayers: InteropValue) => (
    chartType === 'combo'
        ? Array.from(new Set(
            (Array.isArray(chartLayers) ? chartLayers : [])
                .map((layer) => (layer && typeof layer.columnId === 'string' ? layer.columnId.trim() : ''))
                .filter(Boolean)
        ))
        : []
);

export const normalizeChartResponseColumn = (column: InteropValue, fallbackId: string | null = null): Record<string, InteropValue> | null => {
    const source = column && typeof column === 'object' ? column : {};
    const columnId = source.id || (typeof column === 'string' ? column : fallbackId) || null;
    if (!columnId) return null;

    const headerVal = source.headerVal !== undefined
        ? source.headerVal
        : (source.header !== undefined ? source.header : null);

    const header = source.columnDef && typeof source.columnDef === 'object'
        ? (typeof source.columnDef.header === 'string'
            ? source.columnDef.header
            : (typeof source.header === 'string' ? source.header : (headerVal !== null && headerVal !== undefined ? String(headerVal) : String(columnId))))
        : (typeof source.header === 'string' ? source.header : (headerVal !== null && headerVal !== undefined ? String(headerVal) : String(columnId)));
    return {
        id: columnId,
        headerVal,
        columnDef: {
            header,
            headerVal: source.columnDef && source.columnDef.headerVal !== undefined
                ? source.columnDef.headerVal
                : headerVal,
        },
        parent: source.parent ? normalizeChartResponseColumn(source.parent) : null,
    };
};

export const normalizeChartResponseColumns = (columns: InteropValue) => (
    Array.isArray(columns)
        ? columns.map((column) => normalizeChartResponseColumn(column)).filter((column) => column !== null)
        : []
);

export const buildChartColumnsFromSchema = (colSchema: InteropValue) => (
    colSchema && Array.isArray(colSchema.columns)
        ? colSchema.columns
            .map((column: InteropValue) => normalizeChartResponseColumn({
                id: column && column.id ? column.id : null,
                header: column && typeof column.header === 'string' ? column.header : null,
                headerVal: column && column.headerVal !== undefined ? column.headerVal : (column && column.id ? column.id : null),
            }))
            .filter(Boolean)
        : []
);

export const resolveChartModelColumns = (chartDataEntry: InteropValue, fallbackColumns: InteropValue[] = []) => {
    const responseColumns = normalizeChartResponseColumns(chartDataEntry && chartDataEntry.columns);
    const gridColumns = serializeChartColumns(fallbackColumns);
    if (responseColumns.length === 0) return gridColumns;
    // Keep the response order and use the grid's measure and pivot labels when available.
    const gridById = new Map(gridColumns.map(column => [column.id, column]));
    return responseColumns.map(column => gridById.get(column.id) ?? column);
};

export const resolveChartAvailableColumns = (chartDataEntry: InteropValue, fallbackColumns: InteropValue[] = []) => {
    const responseColumns = normalizeChartResponseColumns(chartDataEntry && chartDataEntry.columns);
    const schemaColumns = buildChartColumnsFromSchema(chartDataEntry && chartDataEntry.colSchema);
    const fallbackSerialized = serializeChartColumns(fallbackColumns);
    if (schemaColumns.length === 0) {
        return responseColumns.length > 0 ? responseColumns : fallbackSerialized;
    }

    const responseById = new Map(responseColumns.map((column) => [column.id, column]));
    const fallbackById = new Map(fallbackSerialized.map((column) => [column.id, column]));
    const merged = schemaColumns.map((column: InteropValue) => responseById.get(column.id) || fallbackById.get(column.id) || column);
    const knownIds = new Set(merged.map((column: InteropValue) => column.id));
    responseColumns.forEach((column) => {
        if (!knownIds.has(column.id)) {
            merged.push(column);
            knownIds.add(column.id);
        }
    });
    fallbackSerialized.forEach((column) => {
        if (!knownIds.has(column.id)) {
            merged.push(column);
            knownIds.add(column.id);
        }
    });
    return merged;
};

// ─── Chart Canvas/Pane Normalization ───────────────────────────────────────

export const normalizeLockedChartRequest = (value: InteropValue) => {
    if (!value || typeof value !== 'object') return null;
    return {
        request: value.request && typeof value.request === 'object' ? cloneSerializable(value.request, null) : null,
        stateOverride: value.stateOverride && typeof value.stateOverride === 'object' ? cloneSerializable(value.stateOverride, null) : null,
        visibleColumns: Array.isArray(value.visibleColumns) ? cloneSerializable(value.visibleColumns, []) : [],
        requestSignature: typeof value.requestSignature === 'string' ? value.requestSignature : null,
    };
};

export const normalizeChartDockPosition = (value: InteropValue, fallback = 'right') => (
    typeof value === 'string' && VALID_CHART_DOCK_POSITIONS.has(value) ? value : fallback
);

const VALID_MARKER_SHAPES = new Set(['none', 'circle', 'square', 'diamond', 'triangle', 'cross']);
const VALID_TRENDLINE_MODES = new Set(['linear', 'moving_avg', 'exponential']);
const VALID_LEGEND_POSITIONS = new Set(['bottom', 'top', 'none']);
const VALID_LABEL_POSITIONS = new Set(['outside', 'inside', 'center']);
const VALID_VALUE_FORMATS = new Set(['auto', 'number', 'compact', 'percent', 'currency']);
const VALID_SERIES_SORT_MODES = new Set(['none', 'value_desc', 'value_asc', 'alpha_asc', 'alpha_desc']);

export const normalizeChartSettings = (value: unknown) => {
    const s = value && typeof value === 'object' ? value as Record<string, unknown> : {};
    const yAxisMin = s.yAxisMin !== undefined ? String(s.yAxisMin) : '';
    const yAxisMax = s.yAxisMax !== undefined ? String(s.yAxisMax) : '';
    const yAxisMinRight = s.yAxisMinRight !== undefined ? String(s.yAxisMinRight) : '';
    const yAxisMaxRight = s.yAxisMaxRight !== undefined ? String(s.yAxisMaxRight) : '';
    return {
        chartSubtitle: typeof s.chartSubtitle === 'string' ? s.chartSubtitle : '',
        yAxisTitle: typeof s.yAxisTitle === 'string' ? s.yAxisTitle : '',
        yAxisMin,
        yAxisMax,
        yAxisMinRight,
        yAxisMaxRight,
        tickCount: Number.isFinite(Number(s.tickCount)) ? Math.max(2, Math.min(20, Math.floor(Number(s.tickCount)))) : 5,
        labelAngle: Number.isFinite(Number(s.labelAngle)) ? Math.max(0, Math.min(90, Math.floor(Number(s.labelAngle)))) : 0,
        colorPalette: typeof s.colorPalette === 'string' && s.colorPalette ? s.colorPalette : 'default',
        valueFormat: typeof s.valueFormat === 'string' && VALID_VALUE_FORMATS.has(s.valueFormat) ? s.valueFormat : 'auto',
        showDataLabels: Boolean(s.showDataLabels),
        decimalPlaces: Number.isFinite(Number(s.decimalPlaces)) ? Math.max(-1, Math.floor(Number(s.decimalPlaces))) : -1,
        labelPosition: typeof s.labelPosition === 'string' && VALID_LABEL_POSITIONS.has(s.labelPosition) ? s.labelPosition : 'outside',
        legendPosition: typeof s.legendPosition === 'string' && VALID_LEGEND_POSITIONS.has(s.legendPosition) ? s.legendPosition : 'bottom',
        markerShape: typeof s.markerShape === 'string' && VALID_MARKER_SHAPES.has(s.markerShape) ? s.markerShape : 'circle',
        markerSize: Number.isFinite(Number(s.markerSize)) ? Math.max(1, Math.min(20, Math.floor(Number(s.markerSize)))) : 4,
        showGradient: Boolean(s.showGradient),
        gradientDirection: s.gradientDirection === 'horizontal' ? 'horizontal' : 'vertical',
        gradientOpacity: Number.isFinite(Number(s.gradientOpacity)) ? Math.max(0, Math.min(100, Math.floor(Number(s.gradientOpacity)))) : 70,
        showAnimations: s.showAnimations !== false,
        showCalloutLabels: Boolean(s.showCalloutLabels),
        showTrendline: Boolean(s.showTrendline),
        trendlineMode: typeof s.trendlineMode === 'string' && VALID_TRENDLINE_MODES.has(s.trendlineMode) ? s.trendlineMode : 'linear',
        trendlinePeriod: Number.isFinite(Number(s.trendlinePeriod)) ? Math.max(2, Math.min(50, Math.floor(Number(s.trendlinePeriod)))) : 3,
        trendlineColor: typeof s.trendlineColor === 'string' ? s.trendlineColor : '',
        trendlineWidth: Number.isFinite(Number(s.trendlineWidth)) ? Math.max(1, Math.min(8, Math.floor(Number(s.trendlineWidth)))) : 2,
        seriesSort: typeof s.seriesSort === 'string' && VALID_SERIES_SORT_MODES.has(s.seriesSort) ? s.seriesSort : 'none',
        seriesColors: cloneSerializable(s.seriesColors && typeof s.seriesColors === 'object' && !Array.isArray(s.seriesColors) ? s.seriesColors : {}, {}),
        customPaletteColors: cloneSerializable(Array.isArray(s.customPaletteColors) ? s.customPaletteColors : [], []),
        lineDashStyles: cloneSerializable(s.lineDashStyles && typeof s.lineDashStyles === 'object' && !Array.isArray(s.lineDashStyles) ? s.lineDashStyles : {}, {}),
        referenceLines: cloneSerializable(Array.isArray(s.referenceLines) ? s.referenceLines : [], []),
    };
};

export const normalizeChartCanvasPane = (value: InteropValue, fallbackDefinition: InteropValue, index = 0) => {
    const source = value && typeof value === 'object' ? value : {};
    const normalizedDefinition = normalizeChartDefinition(source, {
        ...fallbackDefinition,
        id: source.id || `chart-pane-${index + 1}`,
        name: source.name || `Chart Pane ${index + 1}`,
    });

    const numericSize = Number(source.size);
    const rawSettingsPanelWidth = Number(source.settingsPanelWidth);
    return {
        ...normalizedDefinition,
        size: Number.isFinite(numericSize) && numericSize > 0 ? numericSize : 1,
        dockPosition: normalizeChartDockPosition(source.dockPosition || source.dock_position, 'right'),
        floating: Boolean(source.floating),
        floatingRect: clampFloatingChartRect(source.floatingRect, null),
        locked: Boolean(source.locked),
        lockedModel: cloneSerializable(source.lockedModel, null),
        lockedRequest: normalizeLockedChartRequest(source.lockedRequest),
        immersiveMode: Boolean(source.immersiveMode),
        chartSettings: normalizeChartSettings(source.chartSettings),
        settingsPanelWidth: Number.isFinite(rawSettingsPanelWidth) && rawSettingsPanelWidth >= 300
            ? Math.min(680, Math.floor(rawSettingsPanelWidth))
            : null,
    };
};

export const sanitizeChartCanvasPanes = (panes: InteropValue, fallbackDefinition: InteropValue) => (
    Array.isArray(panes)
        ? panes
            .filter((pane) => pane && typeof pane === 'object')
            .map((pane, index) => normalizeChartCanvasPane(pane, fallbackDefinition, index))
        : []
);

export const getChartPanelWidthBounds = (layoutWidth: InteropValue) => {
    if (!Number.isFinite(layoutWidth) || layoutWidth <= 0) {
        return { minWidth: MIN_CHART_PANEL_WIDTH, maxWidth: MAX_CHART_PANEL_WIDTH };
    }

    const minWidth = Math.min(320, Math.max(MIN_CHART_PANEL_WIDTH, Math.floor(layoutWidth * 0.3)));
    const maxWidth = Math.min(
        MAX_CHART_PANEL_WIDTH,
        Math.max(minWidth, Math.floor(layoutWidth - Math.min(MIN_TABLE_PANEL_WIDTH, layoutWidth * 0.45)))
    );

    return { minWidth, maxWidth };
};

export const normalizeChartServerWindowConfig = (value: InteropValue) => {
    if (!value || typeof value !== 'object') {
        return { enabled: false, rows: null, columns: null, scope: 'viewport' };
    }
    return {
        enabled: value.enabled !== false,
        rows: Number.isFinite(Number(value.rows)) ? Math.max(1, Math.floor(Number(value.rows))) : null,
        columns: Number.isFinite(Number(value.columns)) ? Math.max(1, Math.floor(Number(value.columns))) : null,
        scope: VALID_CHART_SERVER_SCOPES.has(value.scope) ? value.scope : 'viewport',
    };
};
