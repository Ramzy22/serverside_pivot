import type { InteropValue } from '../interop';
import { formatValue, formatAggLabel, getKey } from '../../utils/helpers';
import { normalizeSparklineConfig } from '../../utils/sparklines';
import { formatCustomAwareFieldLabel } from '../usePivotNormalization';
import { resolveTabularPathFieldValue, resolveTabularRowFieldValue } from '../../utils/layoutRows';
import type { ColumnDefsOptions } from './options';

export function createMeasureConfig(
    options: ColumnDefsOptions,
) {
    const {
        layoutMode, viewMode, valConfigs, customDimensions, props, measureAxis, theme, decimalPlaces,
        defaultValueFormat, numberGroupSeparator, columnDecimalOverrides, columnFormatOverrides,
        columnGroupSeparatorOverrides, pivotMode, themeRef, measureGroups
    } = options;

    const effectiveLayoutMode = (pivotMode === 'report' || viewMode === 'tree') ? 'hierarchy' : layoutMode;
    const getFieldLabel = (field: InteropValue) => formatCustomAwareFieldLabel(field, customDimensions);
    const getTabularPathFieldValue = resolveTabularPathFieldValue;
    const getTabularRowFieldValue = (rowData: InteropValue, field: InteropValue, index: number, fallbackValue = undefined) => {
        return resolveTabularRowFieldValue(
            rowData,
            field,
            index,
            effectiveLayoutMode,
            fallbackValue,
        );
    };

    const getConfigDisplayFormat = (config: InteropValue) => {
        if (!config) return null;
        if (config.format) return config.format;
        if (config.windowFn && String(config.windowFn).startsWith('percent_')) return 'percent';
        return null;
    };

    const getSparklineConfig = (config: InteropValue) => normalizeSparklineConfig(config && config.sparkline);
    const extractColumnHeaderText = (columnEntry: InteropValue, fallbackId: string | null = null) => {
        const fallbackText = fallbackId ? getFieldLabel(fallbackId) : '';
        if (!columnEntry) return fallbackText;
        if (typeof columnEntry === 'string') return getFieldLabel(columnEntry);
        if (columnEntry.columnDef && typeof columnEntry.columnDef === 'object') {
            if (typeof columnEntry.columnDef.header === 'string' && columnEntry.columnDef.header.trim()) {
                return columnEntry.columnDef.header.trim();
            }
            if (columnEntry.columnDef.headerVal !== undefined && columnEntry.columnDef.headerVal !== null) {
                return String(columnEntry.columnDef.headerVal);
            }
        }
        if (typeof columnEntry.header === 'string' && columnEntry.header.trim()) {
            return columnEntry.header.trim();
        }
        if (columnEntry.headerVal !== undefined && columnEntry.headerVal !== null) {
            return String(columnEntry.headerVal);
        }
        if (columnEntry.id) return getFieldLabel(columnEntry.id);
        return fallbackText;
    };

    const formatSparklineMetricValue = (value: InteropValue, config: InteropValue, columnId: string) => {
        const numericValue = Number(value);
        if (!Number.isFinite(numericValue)) return '';

        const cellDec = columnId !== undefined && columnDecimalOverrides && columnDecimalOverrides[columnId] !== undefined
            ? columnDecimalOverrides[columnId]
            : decimalPlaces;

        const effectiveGroupSeparator = columnId !== undefined && columnGroupSeparatorOverrides && columnGroupSeparatorOverrides[columnId] !== undefined
            ? columnGroupSeparatorOverrides[columnId]
            : numberGroupSeparator;

        const effectiveFormat = columnId !== undefined && columnFormatOverrides && Object.prototype.hasOwnProperty.call(columnFormatOverrides, columnId)
            ? columnFormatOverrides[columnId]
            : (getConfigDisplayFormat(config) || defaultValueFormat || null);
        return formatValue(numericValue, effectiveFormat, cellDec, effectiveGroupSeparator);
    };
    /** A change always carries its sign: "+48", "-12", "0".
 */
    const formatSparklineDeltaValue = (value: InteropValue, config: InteropValue, columnId: string) => {
        const label = formatSparklineMetricValue(value, config, columnId);
        return label && Number(value) > 0 && !label.startsWith('+') ? `+${label}` : label;
    };

    const buildSparklineCellTitle = (headerLabel: InteropValue, points: InteropValue, currentLabel: InteropValue, deltaLabel: InteropValue) => {
        if (!Array.isArray(points) || points.length === 0) return headerLabel || '';
        const firstPoint = points[0];
        const lastPoint = points[points.length - 1];
        const firstLabel = firstPoint && firstPoint.label ? String(firstPoint.label) : 'Start';
        const lastLabel = lastPoint && lastPoint.label ? String(lastPoint.label) : 'End';
        const currentSuffix = currentLabel ? ` • ${currentLabel}` : '';
        const deltaSuffix = deltaLabel ? ` (${deltaLabel})` : '';
        return `${headerLabel || 'Trend'}: ${firstLabel} → ${lastLabel}${currentSuffix}${deltaSuffix}`;
    };

    const getCurrentTheme = () => (themeRef && themeRef.current) || theme || {};
    const getNumericPaddingRight = () => {
        const v = getCurrentTheme().numericPaddingRight;
        return v !== undefined && v !== null ? (typeof v === 'number' ? `${v}px` : String(v)) : '8px';
    };

    const getChevronColor = () => {
        const t = getCurrentTheme();
        return t.chevronColor || t.primary || t.textSec;
    };

    const resolveDepthFontWeight = (row: InteropValue) => {
        const t = getCurrentTheme();
        if (row && row.original && row.original._isTotal) {
            return t.totalFontWeight !== undefined && t.totalFontWeight !== null ? t.totalFontWeight : 700;
        }

        const depth = (row && row.original && row.original.depth !== undefined)
            ? Number(row.original.depth)
            : ((row && typeof row.depth === 'number') ? row.depth : 0);

        const hasChildren = Boolean(
            (row && row.original && row.original._has_children)
            || (row && Array.isArray(row.subRows) && row.subRows.length > 0)
            // Server-side rows advertise children only through the row model's expandability.
            || (row && typeof row.getCanExpand === 'function' && row.getCanExpand())
        );
        if (hasChildren) {
            if (Array.isArray(t.groupFontWeight) && t.groupFontWeight.length > 0) {
                const idx = Math.min(Math.max(0, Math.floor(depth || 0)), t.groupFontWeight.length - 1);
                return t.groupFontWeight[idx];
            }
            if (t.groupFontWeight !== undefined && t.groupFontWeight !== null && !Array.isArray(t.groupFontWeight)) {
                return t.groupFontWeight;
            }
            // Parent rows read as group headings by default so the hierarchy scans at a glance.
            return 600;
        }
        return t.leafFontWeight !== undefined && t.leafFontWeight !== null ? t.leafFontWeight : 400;
    };

    // Helper: return the data key for a valConfig
    const getValKey = (c: InteropValue) => (c && c.agg === 'formula' ? (c.alias || c.id || c.field) : (c.alias || c.id || getKey('', c.field, c.agg)));
    // Helper: return display header for a valConfig
    const getValHeader = (c: InteropValue) => {
        if (c && c.label) return String(c.label);
        return c && c.agg === 'formula'
            ? String(c.field)
            : `${getFieldLabel(c.field)} (${formatAggLabel(c.agg, c.weightField)})`;
    };

    const matchesValueConfigColumnId = (columnId: string, config: InteropValue) => {
        if (!config || typeof columnId !== 'string') return false;

        const normalizedId = columnId.toLowerCase();
        if (config.agg === 'formula') {
            const candidates = [
                config.alias,
                config.id,
                config.field,
                config.field ? `${config.field}_formula` : null,
            ].filter(Boolean).map((entry) => String(entry).toLowerCase());
            return candidates.some((candidate) => (
                normalizedId === candidate || normalizedId.endsWith(`_${candidate}`)
            ));
        }
        if (!config.field) return false;

        const measureId = getValKey(config).toLowerCase();
        const measureSuffix = `_${config.field}_${config.agg}`.toLowerCase();
        return normalizedId === measureId || normalizedId.endsWith(`_${measureId}`) || normalizedId.endsWith(measureSuffix);
    };

    const resolveMeasureHeaderGroupLabel = (config: InteropValue, colId: string | null = null) => {
        if (config && typeof config.headerGroup === 'string' && config.headerGroup.trim()) {
            return config.headerGroup.trim();
        }
        if (Array.isArray(measureGroups) && measureGroups.length > 0) {
            const candidateKeys = [
                colId,
                config && getValKey(config),
                config && config.id,
                config && config.alias,
                config && config.field,
                config && config.label,
            ].filter(Boolean).map((v) => String(v));
            for (const group of measureGroups) {
                if (!group || typeof group.label !== 'string' || !group.label.trim()) continue;

                const members = Array.isArray(group.members) ? group.members : (Array.isArray(group.fields) ? group.fields : []);
                if (members.some((m: InteropValue) => candidateKeys.includes(String(m)))) {
                    return group.label.trim();
                }
            }
        }
        return null;
    };

    const measureAxisConfig = measureAxis && typeof measureAxis === 'object'
        ? measureAxis
        : props && props.measureAxis && typeof props.measureAxis === 'object'
            ? props.measureAxis
            : null;

    const measureAxisPlacement = measureAxisConfig && typeof measureAxisConfig.placement === 'string'
        ? measureAxisConfig.placement.toLowerCase()
        : 'none';

    const measureAxisValueField = measureAxisConfig && (measureAxisConfig.valueField || measureAxisConfig.value_field)
        ? String(measureAxisConfig.valueField || measureAxisConfig.value_field)
        : null;

    const isMeasureAxisValueColumnId = (columnId: string) => {
        if (!measureAxisValueField || !['rows', 'columns'].includes(measureAxisPlacement) || typeof columnId !== 'string') {
            return false;
        }
        return columnId === measureAxisValueField
            || columnId.endsWith(`_${measureAxisValueField}`)
            || columnId.startsWith(`__RowTotal__${measureAxisValueField}`);
    };
    // Field-source sparkline configs: the field's cell value IS the series array.
    // These are matched by exact field name, not by pivot-suffix pattern.
    const fieldSparklineConfigs = (Array.isArray(valConfigs) ? valConfigs : []).filter(c => {
        const sc = normalizeSparklineConfig(c && c.sparkline);
        return sc && sc.source === 'field';
    });

    const getConfigForColumnId = (columnId: string) => {
        if (!Array.isArray(valConfigs)) return null;

        const byAgg = valConfigs.find(config => matchesValueConfigColumnId(columnId, config));
        if (byAgg) return byAgg;
        // Field-source sparklines: match by exact field name (no agg suffix)
        const sparkMatch = fieldSparklineConfigs.find(c => c.field === columnId);
        if (sparkMatch) return sparkMatch;
        if (typeof columnId === 'string') {
            const normalized = columnId.toLowerCase();
            const fieldMatches = valConfigs.filter(c => c && c.field && String(c.field).toLowerCase() === normalized);
            if (fieldMatches.length === 1) return fieldMatches[0];
        }
        return null;
    };

    const getMeasureAxisRowValueConfig = (rowData: InteropValue) => {
        if (
            measureAxisPlacement !== 'rows'
            || !measureAxisConfig
            || !rowData
            || typeof rowData !== 'object'
            || !Array.isArray(valConfigs)
        ) {
            return null;
        }

        const labelField = String(measureAxisConfig.labelField || measureAxisConfig.label_field || 'Measure Name');
        const rowLabel = rowData[labelField];
        if (rowLabel === undefined || rowLabel === null || rowLabel === '') return null;

        const rowLabelText = String(rowLabel);
        const members = Array.isArray(measureAxisConfig.members) ? measureAxisConfig.members : [];
        const member = members.find((candidate: InteropValue) => {
            if (!candidate || typeof candidate !== 'object') return false;
            return String(candidate.label || candidate.name || '') === rowLabelText
                || String(candidate.measureAlias || candidate.measure_alias || candidate.alias || candidate.id || '') === rowLabelText;
        });

        const memberAlias = member
            ? String(member.measureAlias || member.measure_alias || member.alias || member.id || '')
            : '';

        const memberSource = member
            ? String(member.sourceField || member.source_field || member.field || '')
            : '';

        const memberAgg = member
            ? String(member.agg || member.aggregation || '').toLowerCase()
            : '';
        return valConfigs.find((config) => {
            if (!config || typeof config !== 'object') return false;

            const configKey = getValKey(config);
            if (memberAlias && (config.alias === memberAlias || config.id === memberAlias || configKey === memberAlias)) return true;
            if (memberSource && config.field === memberSource) {
                return !memberAgg || String(config.agg || '').toLowerCase() === memberAgg;
            }
            return String(config.label || '') === rowLabelText;
        }) || null;
    };

    const buildMeasureHeaderStyle = (config: InteropValue) => {
        if (!config || typeof config !== 'object') return undefined;

        const explicit = config.headerStyle && typeof config.headerStyle === 'object' && !Array.isArray(config.headerStyle)
            ? { ...config.headerStyle }
            : {};

        const background = config.headerBg
            || config.headerBackground
            || config.headerBackgroundColor
            || config.headerFill
            || config.headerColor;

        const color = config.headerTextColor
            || config.headerText
            || config.headerForeground
            || config.headerFg;
        if (background !== undefined && background !== null && background !== '') {
            explicit.background = background;
        }
        if (color !== undefined && color !== null && color !== '') {
            explicit.color = color;
        }
        return Object.keys(explicit).length > 0 ? explicit : undefined;
    };
    // Pre-compute sparkline-hidden set; used in all column-building paths
    const sparklineHideValConfigs = (Array.isArray(valConfigs) ? valConfigs : [])
        .filter(c => {  const sc = normalizeSparklineConfig(c && c.sparkline); return sc && sc.hideColumns; });

    const isSparklineHiddenColumn = (columnId: string) => (
        sparklineHideValConfigs.length > 0 &&
        sparklineHideValConfigs.some(config => matchesValueConfigColumnId(columnId, config))
    );
    return {
        effectiveLayoutMode, getFieldLabel, getTabularPathFieldValue, getTabularRowFieldValue,
        getConfigDisplayFormat, getSparklineConfig, extractColumnHeaderText, formatSparklineMetricValue,
        formatSparklineDeltaValue, buildSparklineCellTitle, getCurrentTheme, getNumericPaddingRight,
        getChevronColor, resolveDepthFontWeight, getValKey, getValHeader, matchesValueConfigColumnId,
        resolveMeasureHeaderGroupLabel, measureAxisPlacement, measureAxisValueField,
        isMeasureAxisValueColumnId, getConfigForColumnId, getMeasureAxisRowValueConfig,
        buildMeasureHeaderStyle, isSparklineHiddenColumn,
    };
}
