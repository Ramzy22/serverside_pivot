import type { PayloadReference, PivotTransport, RuntimeTransportRequestOptions } from './httpTransport';
import type { PivotAggregateFilter, PivotAggregateQuery, PivotAggregateResult, PivotCellHistory, PivotCellHistoryOptions, PivotExpansion, PivotRowPath } from './pivotRowNodes';
import { encodedGridRowId, readGridPathKey } from './rowIdentity';
import { decodeWireNumeric, isWireDecimal } from './streamingTypes';
import { createRuntimeRequest, type JsonObject, type JsonValue, type PivotViewStateSnapshot, type RuntimeRequestV1 } from './runtimeContract';

type TimeValue = string | number;
const PAGE_SIZE = 256;
const MAX_ANALYSIS_PAGES = 64;
const MAX_ANALYSIS_ROWS = 10_000;

/** One budget covers all subqueries, including history fallback snapshots. */
class AnalysisBudget {
    private pages = 0;
    private rows = 0;

    requirePages(count: number) {
        if (this.pages + count > MAX_ANALYSIS_PAGES) {
            throw new RangeError(`Pivot analysis exceeds ${MAX_ANALYSIS_PAGES} pages. Narrow the range or filters.`);
        }
    }

    beginPage() {
        this.requirePages(1);
        this.pages++;
    }

    consumeRows(count: number, remaining = 0) {
        this.rows += count;
        if (this.rows + remaining > MAX_ANALYSIS_ROWS) {
            throw new RangeError(`Pivot analysis exceeds ${MAX_ANALYSIS_ROWS} rows. Narrow the query or use export.`);
        }
    }
}

const isRecord = (value: unknown): value is Record<string, JsonValue> => Boolean(value) && typeof value === 'object' && !Array.isArray(value);
const isTime = (value: unknown): value is TimeValue => typeof value === 'string' || (typeof value === 'number' && Number.isFinite(value));
const isGrandTotal = (row: JsonObject) => Boolean(
    row.__isGrandTotal__ || (row._path === '__grand_total__' && !(Array.isArray(row._pathFields) && row._pathFields.length)) || (row._isTotal && !row._isTabularSubtotal && !row.__isSubtotal__)
);

function fieldValue(row: JsonObject, field: string): JsonValue | undefined {
    const index = Array.isArray(row._pathFields) ? row._pathFields.indexOf(field) : -1;
    return index >= 0 && Array.isArray(row._pivotPath) ? row._pivotPath[index] : row[field];
}

function outputValue(value: JsonValue | undefined): string | number | null {
    if (isTime(value)) return value;
    if (isWireDecimal(value)) return value.__decimal__;
    if (typeof value === 'boolean') return String(value);
    return value == null ? null : decodeWireNumeric(value) ?? JSON.stringify(value);
}

function withFilters(state: PivotViewStateSnapshot, filters: readonly PivotAggregateFilter[]): PivotViewStateSnapshot {
    if (!filters.length) return state;
    const combined = { ...state.filters };
    let index = 0;
    for (const filter of filters) {
        if (!filter.field?.trim()) throw new Error('A pivot query filter requires a field.');
        let key: string;
        do { key = `__pivot_query_filter_${index++}`; } while (Object.prototype.hasOwnProperty.call(combined, key));
        combined[key] = { conditions: [{
            field: filter.field,
            type: filter.type ?? filter.op ?? 'eq',
            value: filter.value ?? filter.values ?? null,
            caseSensitive: filter.caseSensitive ?? false,
        }] };
    }
    return { ...state, filters: combined };
}

function dimensionState(state: PivotViewStateSnapshot, field: string, descending = false): PivotViewStateSnapshot {
    return {
        rowFields: [field],
        colFields: [],
        valConfigs: [{ field, agg: 'count', alias: '__pivot_time_count' }],
        sorting: [{ id: field, desc: descending }],
        sortOptions: { naturalSort: false },
        customDimensions: state.customDimensions,
        showColTotals: false,
        showGrandTotal: false,
        showSubtotals: false,
        viewMode: 'pivot',
    };
}

const equalToTime = (field: string, value: TimeValue | null): PivotAggregateFilter => value === null
    ? { field, type: 'is_not_null' }
    : { field, type: 'eq', value, caseSensitive: true };

const pathForId = (id: string) => id === '__grand_total__' ? [] : readGridPathKey(id) ?? id.split('|||');

function pathFilters(state: PivotViewStateSnapshot, path: readonly (string | null)[]): PivotAggregateFilter[] {
    const dimensions = state.rowFields ?? [];
    if (path.length > dimensions.length) throw new Error('The aggregate path exceeds the row hierarchy.');
    return path.map((value, index) => {
        const field = dimensions[index];
        if (value !== null) return { field, type: 'eq', value, caseSensitive: true };
        if (!state.groupAllowUnbalanced) return { field, type: 'is_null' };
        return state.unbalancedValues?.length
            ? { field, type: 'in', values: [null, ...state.unbalancedValues], caseSensitive: true }
            : { field, type: 'empty' };
    });
}

/** Builds ordinary, authorized pivot reads for analysis outside the visible viewport. */
export class PivotAnalysis {
    private viewport?: RuntimeRequestV1;
    private latestTime?: { key: string; value: Promise<TimeValue | null> };
    private locationSequence = 0;

    constructor(private readonly transport: PivotTransport) {}

    async request(request: RuntimeRequestV1, options?: RuntimeTransportRequestOptions) {
        if (request.kind === 'data') this.viewport = request;
        if (request.kind === 'update' || request.kind === 'transaction' || request.payload.intent === 'structural') {
            this.latestTime = undefined;
        }
        // Dispatch ordinary reads synchronously so cleanup can abort in-flight work.
        const scoped = 'timeField' in request.payload || 'asOf' in request.payload
            ? await this.withTimeSlice(request) : request;
        if (options?.signal?.aborted) throw new DOMException('Request aborted', 'AbortError');
        return this.transport.request(scoped, options);
    }

    private async withTimeSlice(request: RuntimeRequestV1): Promise<RuntimeRequestV1> {
        const { timeField, asOf, ...payload } = request.payload;
        const scope = { ...request, payload } as RuntimeRequestV1;
        if (typeof timeField !== 'string' || !timeField || request.kind === 'update' || request.kind === 'transaction'
            || (request.kind === 'export' && ['status', 'cancel'].includes(String(payload.action)))) {
            return scope;
        }
        const time = isTime(asOf) ? asOf : await this.maxTime(request, timeField);
        const state = withFilters(request.state ?? {}, [equalToTime(timeField, time)]);
        return { ...scope, state };
    }

    async locateRow(target: string | PivotRowPath, expansion: PivotExpansion, signal: AbortSignal): Promise<number | undefined> {
        const base = this.viewport;
        if (!base) return undefined;
        const scoped = await this.withTimeSlice(base);
        const state = { ...scoped.state, expanded: expansion as PivotViewStateSnapshot['expanded'] };
        const path = typeof target === 'string' ? pathForId(target) : [...target];
        if (!path.length || signal.aborted) return undefined;
        const request = createRuntimeRequest({
            ...scoped, requestId: `locate:${base.requestId}:${++this.locationSequence}`, state,
            payload: {
                ...scoped.payload, intent: 'analysis', locatePath: path, start: 0, end: 0,
                col_start: 0, col_end: 0, needs_col_schema: false, includeSourceRows: false,
            },
        });
        const { rows } = await this.readData(request, { signal });
        const index = rows[0]?._rowIndex;
        return typeof index === 'number' && Number.isSafeInteger(index) && index >= 0 ? index : undefined;
    }

    private maxTime(request: RuntimeRequestV1, field: string, budget?: AnalysisBudget) {
        const revision = this.transport.getDataRevision?.();
        const key = JSON.stringify([revision, request.table, request.sessionId, request.clientInstance, request.stateEpoch,
            request.abortGeneration, field, request.payload.datasetParameters, request.state?.customDimensions]);
        if (this.latestTime?.key === key) return this.latestTime.value;
        const state = withFilters(dimensionState({ customDimensions: request.state?.customDimensions }, field, true),
            [{ field, type: 'is_not_null' }]);
        budget?.beginPage();
        const value = this.readPage(request, state, 0, 1).then(({ rows }) => {
            budget?.consumeRows(rows.length);
            const first = rows[0] && fieldValue(rows[0], field);
            return isTime(first) ? first : null;
        });
        const clear = () => {
            if (this.latestTime?.value === value) this.latestTime = undefined;
        };
        // Without a revision only concurrent requests can safely share a lookup.
        void value.then(revision === undefined ? clear : undefined, clear);
        this.latestTime = { key, value };
        return value;
    }

    private async readPage(
        base: RuntimeRequestV1, state: PivotViewStateSnapshot, offset: number, count = PAGE_SIZE, includeGrandTotal = false,
        layout?: JsonValue,
    ): Promise<{ rows: JsonObject[]; total: number }> {
        const request = createRuntimeRequest({
            kind: 'data', table: base.table, sessionId: base.sessionId, clientInstance: base.clientInstance,
            stateEpoch: base.stateEpoch, abortGeneration: base.abortGeneration,
            state,
            payload: {
                intent: 'analysis', start: offset, end: offset + count - 1, include_grand_total: includeGrandTotal,
                ...(base.payload.datasetParameters ? { datasetParameters: base.payload.datasetParameters } : {}),
                ...(layout ? { layoutMode: layout, show_subtotal_footers: base.payload.show_subtotal_footers } : {}),
            },
        });
        return this.readData(request);
    }

    private async readData(request: RuntimeRequestV1, options?: RuntimeTransportRequestOptions): Promise<{ rows: JsonObject[]; total: number }> {
        const response = await this.transport.request(request, options);
        if (response.status !== 'data') throw new Error(response.message ?? `Pivot query returned ${response.status}.`);
        let payload = response.payload;
        if (isRecord(payload.payloadRef) && typeof payload.payloadRef.url === 'string') {
            payload = { ...payload, ...await this.transport.fetchPayload(payload.payloadRef as unknown as PayloadReference, options) };
        }
        if (!Array.isArray(payload.data)) throw new Error('The pivot query returned no row payload.');
        const rows = payload.data.filter(isRecord).filter(row => row._path !== '__color_scale_stats__');
        return { rows, total: Number(payload.rowCount ?? rows.length) - (rows.some(isGrandTotal) ? 1 : 0) };
    }

    private async *pages(
        budget: AnalysisBudget, base: RuntimeRequestV1, state: PivotViewStateSnapshot,
        snapshot?: { includeGrandTotal: boolean; layout?: JsonValue },
    ) {
        let offset = 0;
        do {
            budget.beginPage();
            const page = await this.readPage(base, state, offset, PAGE_SIZE, snapshot?.includeGrandTotal, snapshot?.layout);
            const count = page.rows.filter(row => !isGrandTotal(row)).length;
            offset += count;
            // Snapshot reads can finish on the first match even in a large view.
            budget.consumeRows(page.rows.length, snapshot ? 0 : Math.max(0, page.total - offset));
            yield page.rows;
            if (offset >= page.total) break;
            if (!count) throw new Error('Incomplete pivot analysis response. A page was empty before the reported total.');
        } while (true);
    }

    async aggregate(query: PivotAggregateQuery): Promise<PivotAggregateResult> {
        const base = this.viewport;
        if (!base) throw new Error('The workspace must finish its first pivot request before querying aggregates.');
        const state = base.state ?? {};
        const budget = new AnalysisBudget();
        const groups = [...(query.groupBy ?? [])];
        const measures = [...query.measures];
        const aliases = new Set((state.valConfigs ?? []).map(config => config.alias || config.id
            || (config.agg === 'formula' ? config.field : `${config.field}_${config.agg}`)));
        if (!measures.length || measures.some(measure => !aliases.has(measure))) {
            throw new Error('Pivot aggregate measures must use configured measure IDs.');
        }
        const path = query.path ?? (query.rowId ? pathForId(query.rowId) : []);
        const filters = [...pathFilters(state, path), ...(query.filters ?? [])];
        const { timeField, asOf } = base.payload;
        if (typeof timeField === 'string' && timeField) {
            filters.push(equalToTime(timeField, isTime(asOf) ? asOf : await this.maxTime(base, timeField, budget)));
        }
        const scoped = withFilters({ ...state, rowFields: groups, colFields: [], expanded: true, measureAxis: {},
            groupAllowUnbalanced: groups.length > 0 && state.groupAllowUnbalanced,
            sorting: [], viewMode: 'pivot', showColTotals: false, showGrandTotal: false, showRowTotals: false, showSubtotals: false,
        }, filters);
        const rows: PivotAggregateResult['rows'] = [];
        for await (const page of this.pages(budget, base, scoped)) {
            for (const row of page) {
                if (isGrandTotal(row) || row._has_children || (!state.groupAllowUnbalanced && groups.length > 0 && Number(row.depth) !== groups.length - 1)) continue;
                rows.push([...groups.map(group => outputValue(fieldValue(row, group))), ...measures.map(measure => outputValue(row[measure]))]);
            }
        }
        return { columns: [...groups, ...measures], rows };
    }

    async cellHistory(
        rowId: string, colId: string, options: PivotCellHistoryOptions = {}, path = pathForId(rowId),
    ): Promise<PivotCellHistory> {
        const base = this.viewport;
        const field = base?.payload.timeField;
        if (!base || typeof field !== 'string' || !field) throw new Error('cellHistory requires a timeField and a loaded workspace.');
        const state = base.state ?? {};
        const budget = new AnalysisBudget();
        // All transports support equality. Range comparisons on string timestamps
        // vary by engine, so keep the inclusive range check below for those.
        const timeFilter: PivotAggregateFilter = isTime(options.from) && options.from === options.to
            ? equalToTime(field, options.from) : { field, type: 'is_not_null' };
        const timeState = withFilters(dimensionState(state, field), [timeFilter]);
        const inRange = (time: TimeValue) => {
            const bound = typeof time === 'number' ? Number : String;
            return (options.from === undefined || time >= bound(options.from))
                && (options.to === undefined || time <= bound(options.to));
        };
        const times: TimeValue[] = [];
        for await (const page of this.pages(budget, base, timeState)) {
            for (const row of page) {
                const time = fieldValue(row, field);
                if (isTime(time) && inRange(time)) times.push(time);
            }
        }
        const preservesGrain = !state.groupAllowUnbalanced && state.viewMode === 'pivot'
            && state.measureAxis?.placement !== 'rows' && !state.colFields?.includes(field)
            && path.length <= (state.rowFields?.length ?? 0) && !Object.keys(state.filters ?? {}).length
            && !state.valConfigs?.some(config => config.windowFn || config.showAs || config.show_as || config.resultFilters || config.formula);
        if (times.length && preservesGrain) {
            // For ordinary measures the target row can be aggregated by time in one pivot.
            const historyState = withFilters({ ...state, rowFields: [field], expanded: {}, sorting: [],
                showGrandTotal: false, showColTotals: false, showSubtotals: false,
            }, [...pathFilters(state, path), timeFilter]);
            const values = new Map<TimeValue, number | null>();
            for await (const page of this.pages(budget, base, historyState)) {
                for (const row of page) {
                    const time = fieldValue(row, field);
                    if (isTime(time)) values.set(time, decodeWireNumeric(row[colId]));
                }
            }
            return { t: times, v: times.map(time => values.get(time) ?? null) };
        }
        const values: PivotCellHistory['v'] = [];
        const total = rowId === '__grand_total__';
        const layout = base.payload.layoutMode ?? base.payload.layout_mode;
        budget.requirePages(times.length);
        for (const time of times) {
            const snapshot = withFilters(state, [equalToTime(field, time)]);
            let value: number | null = null;
            for await (const page of this.pages(budget, base, snapshot, { includeGrandTotal: total, layout })) {
                const row = page.find(record => total ? isGrandTotal(record)
                    : String(encodedGridRowId(record) ?? record._path ?? record.id ?? '') === rowId);
                if (!row) continue;
                value = decodeWireNumeric(row[colId]);
                break;
            }
            values.push(value);
        }
        return { t: times, v: values };
    }
}
