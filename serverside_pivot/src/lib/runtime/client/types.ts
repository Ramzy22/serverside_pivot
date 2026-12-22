import type { PivotTransport } from '../httpTransport';
import type { RuntimeRequestV1 } from '../runtimeContract';

export type ExecutionMode = 'auto' | 'client' | 'server';
export type ClientEngineKind = 'auto' | 'duckdb-wasm' | 'memory';
export type PivotViewMode = 'pivot' | 'tree' | 'report' | 'table';
export type PivotLayoutMode = 'hierarchy' | 'outline' | 'tabular';

export interface ClientRuntimeConfig {
    executionMode?: ExecutionMode;
    clientEngine?: ClientEngineKind;
    duckdbWasmThreshold?: number;
    clientRowThreshold?: number;
    dataUrl?: string;
    duckdbWasmCdnUrl?: string;
    duckdbBundleUrl?: string;
    duckdbWasmInstance?: unknown;
    duckdbLoader?: () => Promise<unknown>;
    legacyClientTable?: boolean;
    tableName?: string;
    showGrandTotal?: boolean;
    xlsxLoader?: () => Promise<unknown>;
}

export interface ClientEngineTelemetry {
    activeMode: 'client' | 'server';
    activeEngine: 'duckdb-wasm' | 'memory' | 'server';
    wasmReady: boolean;
    lastQuerySql: string;
    lastExecutionMs: number;
    rowCount: number;
    networkRoundtrips: number;
    lastUpdatedAt: number;
    /** 'core' when the semantic core (emitted SQL on DuckDB) answered; else why the legacy path did. */
    coreServed?: boolean;
    coreFallbackReason?: string;
}

export interface NormalizedValConfig {
    field: string;
    agg: string;
    id: string;
    label: string;
    shortLabel?: string;
    weightField?: string;
    orderBy?: string; // first / last (REQ-AGG-008)
    windowFn?: string;
    formula?: string;
    formulaScope?: 'measures' | 'columns';
    percentile?: number;
    separator?: string;
    format?: string;
}

export interface NormalizedCustomDimension {
    id: string;
    field: string;
    name: string;
    defaultBucket: string;
    rules: Array<{
        label: string;
        op: string;
        value: unknown;
        value2?: unknown;
    }>;
}

export interface NormalizedFilterClause {
    type: string;
    value?: unknown;
    values?: unknown[];
    caseSensitive?: boolean;
}

export interface NormalizedFieldFilter {
    field: string;
    operator: 'AND' | 'OR';
    clauses: NormalizedFilterClause[];
}

export interface NormalizedSortRule {
    id: string;
    desc: boolean;
    sortType?: string;
    sortKeyField?: string;
    absoluteSort?: boolean;
}

export interface LogicalPivotPlan {
    kind: 'data' | 'filter_options' | 'chart' | 'detail' | 'drill' | 'update' | 'export' | 'transaction';
    table: string;
    viewMode: PivotViewMode;
    layoutMode: PivotLayoutMode;
    showSubtotalFooters: boolean;
    includeGrandTotal: boolean;
    showGrandTotal?: boolean;
    groupAllowUnbalanced?: boolean;
    unbalancedValues?: unknown[] | null;
    showRowTotals: boolean;
    showColTotals: boolean;
    grandTotalPosition: 'top' | 'bottom';
    rowFields: string[];
    colFields: string[];
    valConfigs: NormalizedValConfig[];
    customDimensions: NormalizedCustomDimension[];
    filters: NormalizedFieldFilter[];
    sorting: NormalizedSortRule[];
    sortOptions: {
        columnSortBy?: string;
        columnSortOrder?: string;
        nulls?: string;
        naturalSort?: boolean;
        fieldOptions?: { [key: string]: { sortType?: string; sortKeyField?: string; absoluteSort?: boolean } };
        columnOptions?: { [key: string]: { sortType?: string; sortKeyField?: string; absoluteSort?: boolean } };
    };
    /**
     * Attach each single-record leaf's source record as ``_sourceRow`` (opt-in, as on the server).
     * Part of the retained tree's key, since the in-memory fallback builds it into the tree.
     */
    includeSourceRows: boolean;
    expandedAll: boolean;
    /** An expanded/collapsed display path has an empty member (NULL vs "" cannot be told apart). */
    expandedAmbiguous?: boolean;
    expandedPaths: string[][];
    collapsedPaths: string[][];
    measureAxis: {
        placement: 'columns' | 'rows';
        position?: number;
        measureColId?: string;
        valueColId?: string;
        label?: string;
        valueLabel?: string;
    };
    treeConfig: { [key: string]: unknown } | null;
    reportDef: { [key: string]: unknown } | null;
    detailConfig: { [key: string]: unknown } | null;
    layoutManifest: Array<{ id?: string; layoutId?: string }> | null;
    start: number;
    end: number;
    colStart: number | null;
    colEnd: number | null;
    needsColSchema: boolean;
    version: number;
    windowSeq: number;
    stateEpoch: number;
    abortGeneration: number;
    sessionId: string;
    clientInstance: string;
    intent: string;
    rawRequest: RuntimeRequestV1;
    sql: {
        baseFilteredSql: string;
        groupingSql: string;
        colValuesSql: string;
        grandTotalSql: string;
        filterOptionsSql: string;
        drillSql: string;
    };
}

export interface AggregatedCellMetrics {
    sum: number;
    count: number;
    /** Rows whose value is not blank, as SQL's COUNT(field). */
    nonNullCount: number;
    numericCount: number;
    min: number | null;
    max: number | null;
    /** The bounds of values that are not numbers, such as text and dates. */
    otherMin: unknown;
    otherMax: unknown;
    weightedNumer: number;
    weightedDenom: number;
    values: unknown[];
    firstValue: unknown;
    lastValue: unknown;
}

export interface ClientExecutedDataset {
    filteredRows: Array<{ [key: string]: unknown }>;
    allRows: Array<{ [key: string]: unknown }>;
    availableFields?: string[];
    colCombinations: string[];
    engineUsed: 'duckdb-wasm' | 'memory';
    executionMs: number;
    lastSql: string;
}

export interface DrillThroughQuery {
    table?: string;
    rowPath: string;
    pathValues?: (string | null)[];
    /** The row's typed key. It decides over `rowPath`; a malformed key is an error. */
    rowKey?: string;
    rowFields: string[];
    colField?: string;
    colVal?: string;
    filters?: { [key: string]: unknown };
    customDimensions?: unknown[];
    page?: number;
    pageSize?: number;
    sortCol?: string;
    sortDir?: 'asc' | 'desc';
    filterText?: string;
}

export interface DrillThroughResult {
    rows: Array<{ [key: string]: unknown }>;
    totalRows: number;
    page: number;
    pageSize: number;
    columns: string[];
}

export interface ClientPivotTransportInterface extends PivotTransport {
    setData: (rows: Array<{ [key: string]: unknown }>) => void;
    getAvailableFields?: () => string[];
    updateConfig: (config: Partial<ClientRuntimeConfig>) => void;
    getTelemetry: () => ClientEngineTelemetry;
    queryDrillThrough: (query: DrillThroughQuery) => Promise<DrillThroughResult>;
}
