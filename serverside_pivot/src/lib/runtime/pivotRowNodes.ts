import type { JsonObject, JsonValue } from './runtimeContract';
import type { ReactNode } from 'react';
import { decodeWireNumeric } from './streamingTypes';

export type PivotRowPath = (string | null)[];

export interface PivotAggregateFilter {
    field: string;
    type?: string;
    op?: string;
    value?: JsonValue;
    values?: JsonValue[];
    caseSensitive?: boolean;
}

export interface PivotAggregateQuery {
    rowId?: string;
    path?: readonly (string | null)[];
    measures: readonly string[];
    groupBy?: readonly string[];
    filters?: readonly PivotAggregateFilter[];
}

export interface PivotAggregateResult {
    columns: string[];
    rows: (string | number | null)[][];
}

export interface PivotCellHistoryOptions {
    from?: string | number;
    to?: string | number;
}

export interface PivotCellHistory {
    t: (string | number)[];
    v: (number | null)[];
}

export interface PivotRowNode {
    readonly id: string;
    readonly path: PivotRowPath;
    readonly field: string | null;
    readonly key: string | null;
    readonly level: number;
    readonly group: boolean;
    readonly leaf: boolean;
    readonly total: boolean;
    readonly expanded: boolean;
    readonly parent: PivotRowNode | null;
    readonly aggData: Record<string, unknown>;
    readonly data?: Record<string, unknown>;
    readonly meta?: JsonObject;
}

export interface PivotApi {
    getRowNode(id: string): PivotRowNode | undefined;
    forEachNode(fn: (node: PivotRowNode) => void): void;
    setRowExpanded(idOrPath: string | PivotRowPath, expanded: boolean): void;
    expandAll(): void;
    collapseAll(): void;
    ensureRowVisible(idOrPath: string | PivotRowPath): void;
    selectRows(ids: string[]): void;
    getSelectedRows(): PivotRowNode[];
    refreshCells(ids?: string[]): void;
    aggregate(query: PivotAggregateQuery): Promise<PivotAggregateResult>;
    cellHistory(rowId: string, colId: string, options?: PivotCellHistoryOptions): Promise<PivotCellHistory>;
}

export interface PivotRowClickedEvent {
    node: PivotRowNode;
    event: MouseEvent;
}

export interface PivotCellClickedEvent extends PivotRowClickedEvent {
    colId: string;
    value: unknown;
}

export interface PivotRowGroupOpenedEvent {
    node: PivotRowNode;
    expanded: boolean;
}

export interface PivotRowEvents {
    onCellClicked?: (event: PivotCellClickedEvent) => void;
    onRowClicked?: (event: PivotRowClickedEvent) => void;
    onSelectionChanged?: (nodes: PivotRowNode[]) => void;
    onRowGroupOpened?: (event: PivotRowGroupOpenedEvent) => void;
    selectedRowIds?: readonly string[];
}

export interface PivotRowExpansionDefaults {
    isGroupOpenByDefault?: (node: PivotRowNode) => boolean;
    groupDefaultExpanded?: number;
}

export interface PivotMeasureRendererParams {
    node: PivotRowNode;
    value: unknown;
    formatted: string;
}

export interface PivotHierarchyRendererParams {
    node: PivotRowNode;
    label: string;
}

export interface PivotHeaderRendererParams {
    colId: string;
    label: string;
}

export interface PivotCellClassParams {
    node: PivotRowNode;
    colId: string;
    value: unknown;
    row: Record<string, number>;
}

export type PivotMeasureRenderer = (params: PivotMeasureRendererParams) => ReactNode;

export interface PivotRowPresentationOptions {
    hierarchyInnerRenderer?: (params: PivotHierarchyRendererParams) => ReactNode;
    headerRenderer?: (params: PivotHeaderRendererParams) => ReactNode;
    getRowClass?: (node: PivotRowNode) => string | string[] | undefined;
    getRowAttributes?: (node: PivotRowNode) => Record<`data-${string}`, string> | undefined;
    getCellClass?: (params: PivotCellClassParams) => string | undefined;
}

export interface PivotSidePanelContext {
    api: PivotApi;
    selected: PivotRowNode[];
}

export interface PivotSidePanel {
    id: string;
    label: string;
    icon?: ReactNode;
    render: (context: PivotSidePanelContext) => ReactNode;
    width?: number | string;
    position?: 'right' | 'bottom';
}

export interface PivotSidePanelResponsive {
    below: number;
    mode: 'bottom' | 'drawer';
}

export interface PivotSidePanelOptions {
    sidePanels?: readonly PivotSidePanel[];
    openSidePanel?: string | null;
    sidePanelResponsive?: PivotSidePanelResponsive;
    detailRenderer?: (node: PivotRowNode) => ReactNode;
}

export interface PivotRowOptions extends PivotRowEvents, PivotRowExpansionDefaults, PivotRowPresentationOptions, PivotSidePanelOptions {
    selectOnClick?: boolean;
    cellRenderers?: ReadonlyMap<string, PivotMeasureRenderer>;
    analysis?: import('./pivotAnalysis').PivotAnalysis;
}

export function numericRowAggregates(node: PivotRowNode): Record<string, number> {
    return Object.fromEntries(Object.entries(node.aggData).flatMap(([key, value]) => {
        const numeric = decodeWireNumeric(value);
        return numeric === null ? [] : [[key, numeric]];
    }));
}

export interface PivotRowEntry {
    id: string;
    row: Record<string, unknown>;
    group?: boolean;
    expanded?: boolean;
}

const ROW_METADATA = new Set([
    'depth', 'subRows', '_id', '_label', '_path', '_pathFields', '_pivotPath', '_parentPath',
    '_rowKey', '_canonicalPath', '_isTotal', '_has_children', '_is_expanded', '_sourceRow', '_measureId',
    '_rowMeta', '_isTabularSubtotal', '_reportFormat', '_reportDisplayLabel', '_reportPath',
    '__isGrandTotal__', '__isSubtotal__', '__virtualIndex',
]);

const isRecord = (value: unknown): value is Record<string, unknown> => (
    Boolean(value) && typeof value === 'object' && !Array.isArray(value)
);

/** Build snapshots from a single viewport state, with parent references to the same snapshots. */
export function buildPivotRowIndex(
    entries: readonly PivotRowEntry[],
    rowFields: readonly string[],
    groupAllowUnbalanced = false,
): Map<string, PivotRowNode> {
    const dimensionFields = new Set(rowFields);
    const seen = new Map<string, PivotRowNode>();
    const byPath = new Map<string, PivotRowNode>();
    // Ragged groups are keyed by compacted values. An ancestor may have
    // chosen a different representative field than one of its children.
    const pathKey = (fields: string[], parts: (string | null)[]) =>
        JSON.stringify(groupAllowUnbalanced ? parts : [fields, parts]);
    const ordered = entries.map(entry => {
        const { row } = entry;
        const total = Boolean(row._isTotal || row.__isGrandTotal__ || row.__isSubtotal__);
        const grand = total && !row.__isSubtotal__ && !row._isTabularSubtotal;
        const level = grand ? 0 : Math.max(0, Number(row.depth) || 0);
        const fields = grand ? [] : Array.isArray(row._pathFields)
            ? row._pathFields.filter((field): field is string => typeof field === 'string')
            : rowFields.slice(0, level + 1);
        const raw = Array.isArray(row._pivotPath) && row._pivotPath.length === fields.length
            ? row._pivotPath : fields.map(field => row[field]);
        const parts = fields.length ? raw.map(value => value == null ? null : String(value)) : [];
        return { entry, total, level, fields, parts };
    });

    for (const { entry, total, level, fields, parts } of [...ordered].sort((a, b) => a.level - b.level)) {
        if (seen.has(entry.id)) continue;
        const { row } = entry;
        const group = !total && (entry.group ?? Boolean(row._has_children));
        const field = fields[fields.length - 1] ?? null;
        const fieldIndex = field === null ? -1 : rowFields.indexOf(field);
        const path = groupAllowUnbalanced && fieldIndex >= 0
            ? rowFields.slice(0, fieldIndex + 1).map(name => parts[fields.indexOf(name)] ?? null)
            : parts;
        const parent = fields.length > 1
            ? byPath.get(pathKey(fields.slice(0, -1), parts.slice(0, -1))) ?? null
            : null;
        const source = !group && !total && isRecord(row._sourceRow) ? row._sourceRow : undefined;
        const node: PivotRowNode = Object.freeze({
            id: entry.id, path, level, field, key: parts[parts.length - 1] ?? null,
            group, leaf: !group && !total, total, expanded: group && (entry.expanded ?? Boolean(row._is_expanded)), parent,
            aggData: Object.fromEntries(Object.entries(row).filter(([key]) => !ROW_METADATA.has(key) && !dimensionFields.has(key))),
            ...(source ? { data: { ...source } } : {}),
            ...(isRecord(row._rowMeta) ? { meta: { ...row._rowMeta } as JsonObject } : {}),
        });
        seen.set(entry.id, node);
        if (!total) byPath.set(pathKey(fields, parts), node);
    }
    return new Map(ordered.map(({ entry }) => [entry.id, seen.get(entry.id)!]));
}

export type PivotExpansion = boolean | Record<string, unknown>;

export function updatePivotExpansion(
    current: PivotExpansion, paths: readonly string[], opened: boolean,
): Record<string, unknown> {
    const next: Record<string, unknown> = current === true ? { __ALL__: true } : { ...(current || {}) };
    for (const path of opened ? paths : paths.slice(-1)) {
        if ((opened && next.__ALL__ === true) || (!opened && next.__ALL__ !== true)) {
            delete next[path];
        } else {
            Object.defineProperty(next, path, { value: opened, enumerable: true, configurable: true, writable: true });
        }
    }
    return next;
}
