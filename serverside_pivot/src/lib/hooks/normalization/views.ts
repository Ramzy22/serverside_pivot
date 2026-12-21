import type { InteropValue } from '../interop';
import { VALID_VIEW_MODES, VALID_DETAIL_MODES, VALID_DETAIL_REFRESH_STRATEGIES } from './constants';

// ─── View/Detail Mode Normalization ────────────────────────────────────────

export const normalizeViewModeValue = (value: unknown) => (
    typeof value === 'string' && VALID_VIEW_MODES.has(value) ? value as 'pivot' | 'table' | 'tree' | 'report' : null
);

export const normalizeDetailModeValue = (value: unknown) => (
    typeof value === 'string' && VALID_DETAIL_MODES.has(value) ? value : null
);

export const normalizeTreeSourceTypeValue = (value: unknown) => {
    const normalized = typeof value === 'string' ? value.trim().toLowerCase() : '';
    if (normalized === 'path' || normalized === 'data_path' || normalized === 'datapath') return 'path';
    if (normalized === 'parentid' || normalized === 'parent_id' || normalized === 'adjacency') return 'adjacency';
    if (normalized === 'nested' || normalized === 'children') return 'nested';
    return 'adjacency';
};

export const normalizeTreeDisplayModeValue = (value: unknown) => {
    if (typeof value !== 'string') return 'singleColumn';

    const normalized = value.trim().toLowerCase();
    if (normalized === 'multiplecolumns' || normalized === 'multiple_columns' || normalized === 'multiple' || normalized === 'tabular' || normalized === 'outline') {
        return 'multipleColumns';
    }
    return 'singleColumn';
};

export const normalizeTreeGroupDefaultExpandedValue = (value: unknown) => {
    const normalized = Number(value);
    if (!Number.isFinite(normalized)) return 0;

    const rounded = Math.floor(normalized);
    if (rounded < -1) return -1;
    return rounded;
};

export const normalizeTreeDefaultOpenPathsValue = (value: unknown) => {
    if (!Array.isArray(value)) return [];

    const normalizedPaths: string[] = [];
    value.forEach((entry) => {
        if (typeof entry === 'string' && entry.trim()) {
            normalizedPaths.push(entry.trim());
            return;
        }
        if (Array.isArray(entry)) {
            const normalizedEntry = entry
                .map((part) => (part === undefined || part === null ? '' : String(part).trim()))
                .filter(Boolean)
                .join('|||');
            if (normalizedEntry) normalizedPaths.push(normalizedEntry);
        }
    });
    return Array.from(new Set(normalizedPaths));
};

export const normalizeTreeLevelLabelsValue = (value: unknown) => (
    Array.isArray(value)
        ? value
            .map((label) => (typeof label === 'string' ? label.trim() : ''))
            .filter(Boolean)
        : []
);

export const normalizeDetailRefreshStrategyValue = (value: unknown) => {
    const normalized = typeof value === 'string' ? value.trim().toLowerCase() : '';
    return VALID_DETAIL_REFRESH_STRATEGIES.has(normalized) ? normalized : 'rows';
};

// ─── Tree Config Normalization ─────────────────────────────────────────────

export const normalizeTreeConfigValue = (value: InteropValue) => {
    const source = value && typeof value === 'object' ? value : {};
    const sourceType = normalizeTreeSourceTypeValue(
        source.sourceType
        || source.source_type
        || source.mode
        || source.treeDataMode
        || source.tree_data_mode
    );

    const valueFields = Array.isArray(source.valueFields)
        ? source.valueFields.filter((field: InteropValue) => typeof field === 'string' && field)
        : [];

    const extraFields = Array.isArray(source.extraFields)
        ? source.extraFields.filter((field: InteropValue) => typeof field === 'string' && field)
        : [];

    const defaultOpenValue = Object.prototype.hasOwnProperty.call(source, 'openByDefault')
        ? source.openByDefault
        : source.open_by_default;

    const groupDefaultExpandedSource = Array.isArray(defaultOpenValue)
        ? undefined
        : (
            defaultOpenValue !== undefined
                ? defaultOpenValue
                : (
                    source.groupDefaultExpanded !== undefined
                        ? source.groupDefaultExpanded
                        : (
                            source.group_default_expanded !== undefined
                                ? source.group_default_expanded
                                : source.defaultOpenDepth
                        )
                )
        );

    const defaultOpenPaths = normalizeTreeDefaultOpenPathsValue(
        Array.isArray(defaultOpenValue)
            ? defaultOpenValue
            : (source.defaultOpenPaths || source.default_open_paths)
    );
    return {
        sourceType,
        idField: typeof (source.idField || source.id_field) === 'string' && (source.idField || source.id_field) ? (source.idField || source.id_field) : 'id',
        parentIdField: typeof (source.parentIdField || source.parent_id_field || source.treeDataParentIdField) === 'string' && (source.parentIdField || source.parent_id_field || source.treeDataParentIdField)
            ? (source.parentIdField || source.parent_id_field || source.treeDataParentIdField)
            : 'parent_id',
        pathField: typeof (source.pathField || source.path_field || source.treeDataPathField || source.dataPathField) === 'string' && (source.pathField || source.path_field || source.treeDataPathField || source.dataPathField)
            ? (source.pathField || source.path_field || source.treeDataPathField || source.dataPathField)
            : 'path',
        pathSeparator: typeof (source.pathSeparator || source.path_separator) === 'string' && (source.pathSeparator || source.path_separator) ? (source.pathSeparator || source.path_separator) : '|||',
        childrenField: typeof (source.childrenField || source.children_field || source.treeDataChildrenField) === 'string' && (source.childrenField || source.children_field || source.treeDataChildrenField)
            ? (source.childrenField || source.children_field || source.treeDataChildrenField)
            : 'children',
        labelField: typeof (source.labelField || source.label_field) === 'string' && (source.labelField || source.label_field) ? (source.labelField || source.label_field) : 'name',
        sortBy: typeof (source.sortBy || source.sort_by) === 'string' && (source.sortBy || source.sort_by) ? (source.sortBy || source.sort_by) : null,
        sortDir: (source.sortDir || source.sort_dir) === 'desc' ? 'desc' : 'asc',
        valueFields,
        extraFields,
        displayMode: normalizeTreeDisplayModeValue(source.displayMode || source.display_mode || source.treeDataDisplayType || source.tree_data_display_type),
        groupDefaultExpanded: normalizeTreeGroupDefaultExpandedValue(groupDefaultExpandedSource),
        defaultOpenPaths,
        suppressGroupRowsSticky: Boolean(
            source.suppressGroupRowsSticky
            || source.suppress_group_rows_sticky
            || source.disableStickyGroups
            || source.disable_sticky_groups
        ),
        levelLabels: normalizeTreeLevelLabelsValue(source.levelLabels || source.level_labels),
    };
};

// ─── Detail Config Normalization ───────────────────────────────────────────

export const clampOptionalInteger = (value: unknown, min: number, max: number) => {
    if (value == null || (typeof value === 'string' && !value.trim())) return null;
    const normalized = Number(value);
    if (!Number.isFinite(normalized)) return null;
    return Math.max(min, Math.min(max, Math.floor(normalized)));
};

export const normalizeDetailConfigValue = (value: InteropValue) => {
    const source = value && typeof value === 'object' ? value : {};
    const defaultKind = typeof source.defaultKind === 'string' && source.defaultKind.trim()
        ? source.defaultKind.trim().toLowerCase()
        : 'records';
    return {
        enabled: source.enabled !== false,
        defaultKind,
        allowPerRowKind: (source.allowPerRowKind !== false) && (source.allow_per_row_kind !== false),
        inlineHeight: Number.isFinite(Number(source.inlineHeight || source.inline_height)) ? Math.max(220, Math.floor(Number(source.inlineHeight || source.inline_height))) : 280,
        sidepanelWidth: Number.isFinite(Number(source.sidepanelWidth || source.sidepanel_width)) ? Math.max(320, Math.floor(Number(source.sidepanelWidth || source.sidepanel_width))) : 480,
        drawerHeight: Number.isFinite(Number(source.drawerHeight || source.drawer_height)) ? Math.max(240, Math.floor(Number(source.drawerHeight || source.drawer_height))) : 320,
        keepDetailRows: Boolean(source.keepDetailRows || source.keep_detail_rows),
        keepDetailRowsCount: clampOptionalInteger(
            source.keepDetailRowsCount !== undefined
                ? source.keepDetailRowsCount
                : source.keep_detail_rows_count,
            1,
            1000
        ) || 10,
        refreshStrategy: normalizeDetailRefreshStrategyValue(source.refreshStrategy || source.refresh_strategy),
    };
};

export const hasTreeDefaultExpansionConfig = (treeConfig: InteropValue) => {
    if (!treeConfig || typeof treeConfig !== 'object') return false;
    if (Number.isFinite(Number(treeConfig.groupDefaultExpanded)) && Number(treeConfig.groupDefaultExpanded) !== 0) {
        return true;
    }
    return Array.isArray(treeConfig.defaultOpenPaths) && treeConfig.defaultOpenPaths.length > 0;
};

// ─── Report Normalization ──────────────────────────────────────────────────

export const normalizeLegacyPivotModeValue = (value: InteropValue) => (
    value === 'report' || value === 'pivot' ? value : null
);
