import type { PayloadReference, RuntimeTransportRequestOptions } from '../httpTransport';
import { RUNTIME_SCHEMA_VERSION, type JsonObject, type JsonValue, type RuntimeRequestV1, type RuntimeResponseV1 } from '../runtimeContract';
import {
    ClientResponsePostProcessor,
    type ClientVisibleTree,
} from './clientResponsePostProcessor';
import { ClientSqlPlanner } from './clientSqlPlanner';
import { ClientSubscriptionEngine } from './clientSubscriptionEngine';
import { applyCustomDimensionsToDataset, DuckDbWasmExecutor } from './duckdbWasmExecutor';
import type { BaselineDescriptor, StreamUpdateBatch } from '../streamingTypes';
import type {
    ClientEngineTelemetry,
    ClientExecutedDataset,
    ClientPivotTransportInterface,
    ClientRuntimeConfig,
    DrillThroughQuery,
    DrillThroughResult,
    LogicalPivotPlan,
} from './types';

export interface ClientPivotTransportOptions extends ClientRuntimeConfig {
    data?: Array<{ [key: string]: unknown }>;
    tableName?: string;
}

interface StoredClientExport {
    content: string | Uint8Array;
    mimeType: string;
    filename?: string;
    byteLength: number;
}

interface StoredClientExportJob {
    jobId: string;
    status: 'completed' | 'cancelled';
    table: string;
    rowsWritten: number;
    bytesWritten: number;
    totalRows: number;
    payloadRef: PayloadReference;
}

interface SheetJsModuleLike {
    utils: {
        aoa_to_sheet: (data: unknown[][]) => { [key: string]: unknown };
        book_new: () => unknown;
        book_append_sheet: (wb: unknown, ws: unknown, name: string) => void;
    };
    write: (wb: unknown, opts: { bookType: 'xlsx'; type: 'array' }) => ArrayBuffer | Uint8Array | number[];
}

const MAX_RETAINED_CLIENT_EXPORTS = 25;
const MAX_CLIENT_TREE_BYTES = 16 * 1024 * 1024;
let cachedXlsxWriterPromise: Promise<SheetJsModuleLike> | null = null;

function defaultLoadXlsxWriter(): Promise<SheetJsModuleLike> {
    if (!cachedXlsxWriterPromise) {
        // @ts-ignore SheetJS mini build ships types only via package root exports under ES5/Node moduleResolution.
        cachedXlsxWriterPromise = import(/* webpackChunkName: "pivot-xlsx" */ 'xlsx/dist/xlsx.mini.min.js')
            .then((mod: any) => (mod && mod.default ? mod.default : mod) as SheetJsModuleLike);
    }
    return cachedXlsxWriterPromise;
}

type ClientCoreModule = typeof import('../core/clientCoreRuntime');
type ClientCoreResult = import('../core/clientCoreRuntime').ClientCoreResult;
let cachedClientCorePromise: Promise<ClientCoreModule> | null = null;

/** The semantic core's client runtime (IR -> DuckDB SQL): fetched only once client mode serves a read. */
function loadClientCore(): Promise<ClientCoreModule> {
    if (!cachedClientCorePromise) {
        cachedClientCorePromise = import(/* webpackChunkName: "pivot-client-core" */ '../core/clientCoreRuntime');
    }
    return cachedClientCorePromise;
}

interface PreparedClientTree {
    executed: ClientExecutedDataset;
    result: ClientVisibleTree;
    sqlBacked?: boolean;
}

function treeKey(plan: LogicalPivotPlan): string | undefined {
    const {
        start, end, colStart, colEnd, needsColSchema, version, windowSeq, stateEpoch, abortGeneration,
        sessionId, clientInstance, intent, rawRequest, sql, ...meaning
    } = plan;
    try {
        return JSON.stringify(meaning, (_key, value) => {
            if (typeof value === 'number' && !Number.isFinite(value)) throw new TypeError('Non-finite query value');
            return value;
        });
    } catch {
        return undefined;
    }
}

function treeFits(tree: PreparedClientTree, budget: number): boolean {
    const seen = new WeakSet<object>();
    const visit = (value: unknown): boolean => {
        budget -= 32;
        if (typeof value === 'string') budget -= value.length * 2;
        if (budget < 0) return false;
        if (value === null || value === undefined) return true;
        if (typeof value === 'bigint') {
            budget -= value.toString().length * 2;
            return budget >= 0;
        }
        if (typeof value !== 'object') return typeof value !== 'function' && typeof value !== 'symbol';
        if (seen.has(value)) return true;
        seen.add(value);
        const prototype = Object.getPrototypeOf(value);
        if (prototype === Date.prototype) return true;
        if (prototype !== Object.prototype && prototype !== Array.prototype && prototype !== null) return false;
        for (const key of Object.keys(value)) {
            const descriptor = Object.getOwnPropertyDescriptor(value, key);
            budget -= key.length * 2;
            if (!descriptor || !('value' in descriptor) || !visit(descriptor.value)) return false;
        }
        return true;
    };
    try {
        return visit(tree);
    } catch {
        return false;
    }
}

export class ClientPivotTransport implements ClientPivotTransportInterface {
    private executor: DuckDbWasmExecutor;
    private config: ClientRuntimeConfig;
    private payloadStore: Map<string, JsonObject>;
    private exportStore: Map<string, StoredClientExport>;
    private exportJobStore: Map<string, StoredClientExportJob>;
    private subscriptionEngine: ClientSubscriptionEngine;
    private dataRevision = 0;

    public getDataRevision(): number {
        return this.dataRevision;
    }

    private invalidateData(): void {
        this.dataRevision++;
        this.visibleTree = undefined;
    }

    private visibleTree?: {
        key: string;
        promise: Promise<{ tree: PreparedClientTree | 'unsupported'; retained: boolean }>;
    };

    public constructor(options: ClientPivotTransportOptions = {}) {
        const { data = [], ...config } = options;
        this.config = { ...config };
        const initialRows = Array.isArray(data) ? data : [];
        this.executor = new DuckDbWasmExecutor(initialRows, this.config);
        this.payloadStore = new Map();
        this.exportStore = new Map();
        this.exportJobStore = new Map();
        this.subscriptionEngine = new ClientSubscriptionEngine(initialRows, (updatedRows) => {
            this.invalidateData();
            this.executor.setData(updatedRows);
        });
    }

    /** Release DuckDB-Wasm resources (the transport stays usable and re-initialises lazily). */
    public dispose(): void {
        this.invalidateData();
        this.executor.dispose();
    }

    public setData(rows: Array<{ [key: string]: unknown }>): void {
        const nextRows = Array.isArray(rows) ? rows : [];
        this.invalidateData();
        this.executor.setData(nextRows);
        this.subscriptionEngine.setRows(nextRows);
    }

    public applyStreamUpdates(batch: StreamUpdateBatch): number {
        return this.subscriptionEngine.applyStreamUpdates(batch);
    }

    public captureBaseline(label?: string): BaselineDescriptor {
        return this.subscriptionEngine.captureSnapshot(label, 'baseline');
    }

    public freezeSnapshot(label?: string): BaselineDescriptor {
        return this.subscriptionEngine.captureSnapshot(label, 'freeze_snapshot');
    }

    public listBaselines(): BaselineDescriptor[] {
        return this.subscriptionEngine.listBaselines();
    }

    public getSubscriptionEngine(): ClientSubscriptionEngine {
        return this.subscriptionEngine;
    }

    public getData(): Array<{ [key: string]: unknown }> {
        return this.executor.getData();
    }

    public getAvailableFields(): string[] {
        return this.executor.getAvailableFields();
    }

    public updateConfig(config: Partial<ClientRuntimeConfig>): void {
        if (Object.keys(config).some((key) => {
            const name = key as keyof ClientRuntimeConfig;
            return !Object.is(this.config[name], config[name]);
        })) this.invalidateData();
        this.config = { ...this.config, ...config };
        this.executor.updateConfig(config);
    }

    public getTelemetry(): ClientEngineTelemetry {
        return this.executor.getTelemetry();
    }

    private retainExportPayload(token: string, entry: StoredClientExport): void {
        this.exportStore.set(token, entry);
        while (this.exportStore.size > MAX_RETAINED_CLIENT_EXPORTS) {
            const oldestKey = this.exportStore.keys().next().value;
            if (oldestKey === undefined) break;
            this.exportStore.delete(oldestKey);
        }
    }

    private retainExportJob(jobId: string, entry: StoredClientExportJob): void {
        this.exportJobStore.set(jobId, entry);
        while (this.exportJobStore.size > MAX_RETAINED_CLIENT_EXPORTS) {
            const oldestKey = this.exportJobStore.keys().next().value;
            if (oldestKey === undefined) break;
            this.exportJobStore.delete(oldestKey);
        }
    }

    private async loadXlsxWriter(): Promise<SheetJsModuleLike> {
        if (typeof this.config.xlsxLoader === 'function') {
            const mod: any = await this.config.xlsxLoader();
            return (mod && mod.default ? mod.default : mod) as SheetJsModuleLike;
        }
        return defaultLoadXlsxWriter();
    }

    public async request(
        request: RuntimeRequestV1,
        options: RuntimeTransportRequestOptions = {}
    ): Promise<RuntimeResponseV1> {
        if (options.signal && options.signal.aborted) {
            throw new DOMException('Request aborted', 'AbortError');
        }
        const defaultTable = this.config.tableName || 'client_data';

        if (request && request.kind === 'export') {
            const reqPayload = (request.payload && typeof request.payload === 'object')
                ? (request.payload as { [key: string]: unknown })
                : {};
            const action = typeof reqPayload.action === 'string' ? reqPayload.action.trim().toLowerCase() : '';
            const requestId = request.requestId || `export:${Date.now()}`;
            const tableName = (typeof reqPayload.table === 'string' && reqPayload.table.trim())
                ? reqPayload.table.trim()
                : ((typeof request.table === 'string' && request.table.trim()) ? request.table.trim() : defaultTable);

            if (action === 'status' || action === 'cancel') {
                const jobId = typeof reqPayload.jobId === 'string' ? reqPayload.jobId : '';
                const existing = jobId ? this.exportJobStore.get(jobId) : undefined;
                if (!existing) {
                    return {
                        schemaVersion: RUNTIME_SCHEMA_VERSION,
                        kind: 'export',
                        status: 'error',
                        requestId,
                        table: tableName,
                        payload: { code: 'export_job_not_found' },
                    } as RuntimeResponseV1;
                }
                return {
                    schemaVersion: RUNTIME_SCHEMA_VERSION,
                    kind: 'export',
                    status: 'export_job',
                    requestId,
                    table: existing.table,
                    payload: {
                        jobId: existing.jobId,
                        phase: existing.status,
                        rowsWritten: existing.rowsWritten,
                        bytesWritten: existing.bytesWritten,
                        totalRows: existing.totalRows,
                        ...(existing.status === 'completed' ? { payloadRef: existing.payloadRef as unknown as JsonObject } : {}),
                    },
                } as RuntimeResponseV1;
            }

            const {
                buildPreparedExportPayload, ClientExportBuilder, encodeBytesBase64, encodeBytesToUtf8,
            } = await import(/* webpackChunkName: "pivot-client-core" */ './clientExport');
            const plan = ClientSqlPlanner.compile(request, defaultTable);
            const requiresCore = plan.valConfigs.some((measure) => measure.windowFn?.toLowerCase() === 'percent_of_parent');
            const core = requiresCore
                ? await this.executeFromCore(ClientExportBuilder.buildDataPlan(plan), options)
                : null;
            if (core === 'unsupported' || (requiresCore && !core)) {
                return ClientResponsePostProcessor.buildEnvelope(plan, 'export', 'error', {},
                    { message: 'unsupported_query' });
            }
            const executed = core?.executed ?? await this.executor.execute(plan);
            const prepared = ClientExportBuilder.prepare(plan, executed, core?.result);

            let storedContent: string | Uint8Array;
            let byteLength = 0;
            let base64Data = '';

            if (prepared.format === 'xlsx') {
                const [XLSX, { normalizeXlsxLargeNumbers, xlsxCellValue }] = await Promise.all([
                    this.loadXlsxWriter(),
                    import(/* webpackChunkName: "pivot-xlsx" */ '../../utils/xlsxValues'),
                ]);
                const largeNumbers = normalizeXlsxLargeNumbers(reqPayload.xlsxLargeNumbers);
                if (options.signal && options.signal.aborted) {
                    throw new DOMException('Request aborted', 'AbortError');
                }
                const aoa = [...prepared.headerRows, ...prepared.rows.map(row => row.map(value => xlsxCellValue(value, largeNumbers)))];
                const worksheet = XLSX.utils.aoa_to_sheet(aoa);
                if (prepared.merges.length > 0) {
                    worksheet['!merges'] = prepared.merges;
                }
                if (prepared.colWidths.length > 0) {
                    worksheet['!cols'] = prepared.colWidths.map((width) => ({
                        wch: Math.min(Math.max(width + 2, 8), 60),
                    }));
                }
                const workbook = XLSX.utils.book_new();
                XLSX.utils.book_append_sheet(workbook, worksheet, 'Pivot');
                const rawBytes = XLSX.write(workbook, { bookType: 'xlsx', type: 'array' });
                const bytes = rawBytes instanceof Uint8Array ? rawBytes : new Uint8Array(rawBytes);
                storedContent = bytes;
                byteLength = bytes.byteLength;
                base64Data = encodeBytesBase64(bytes);
            } else {
                const utf8Bytes = encodeBytesToUtf8(prepared.content);
                storedContent = prepared.content;
                byteLength = utf8Bytes.byteLength;
                base64Data = encodeBytesBase64(utf8Bytes);
            }

            const token = `client_export_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
            this.retainExportPayload(token, {
                content: storedContent,
                mimeType: prepared.mimeType,
                filename: prepared.filename,
                byteLength,
            });
            const payloadRef: PayloadReference = {
                id: token,
                url: token,
                filename: prepared.filename,
                contentType: prepared.mimeType,
                bytes: byteLength,
            };

            if (action === 'start') {
                const jobId = `client_job_${token}`;
                this.retainExportJob(jobId, {
                    jobId,
                    status: 'completed',
                    table: plan.table,
                    rowsWritten: prepared.rowCount,
                    bytesWritten: byteLength,
                    totalRows: prepared.rowCount,
                    payloadRef,
                });
                return ClientResponsePostProcessor.buildEnvelope(plan, 'export', 'export_job', {
                    jobId,
                    phase: 'completed',
                    rowsWritten: prepared.rowCount,
                    bytesWritten: byteLength,
                    totalRows: prepared.rowCount,
                    payloadRef: payloadRef as unknown as JsonObject,
                });
            }

            const okPayload = {
                ...buildPreparedExportPayload(prepared, base64Data),
                payloadRef: payloadRef as unknown as JsonObject,
            };
            return ClientResponsePostProcessor.buildEnvelope(plan, 'export', 'ok', okPayload, {
                format: prepared.format,
                filename: prepared.filename,
                mimeType: prepared.mimeType,
                content: typeof storedContent === 'string' ? storedContent : '',
                rowCount: prepared.rowCount,
            });
        }

        const plan = ClientSqlPlanner.compile(request, defaultTable);
        if (plan.kind === 'data') {
            const { tree, retained } = request.payload.intent === 'analysis' && !Array.isArray(request.payload.locatePath)
                ? { tree: await this.prepareTree(plan), retained: false }
                : await this.readTree(plan);
            if (options.signal?.aborted) throw new DOMException('Request aborted', 'AbortError');
            if (tree === 'unsupported') {
                return ClientResponsePostProcessor.buildEnvelope(plan, 'data', 'error', {}, { message: 'unsupported_query' });
            }
            const response = ClientResponsePostProcessor.buildDataResponse(plan, tree.executed, tree.result, retained);
            if (plan.includeSourceRows && tree.sqlBacked && Array.isArray(response.payload.data)) {
                const connection = await this.executor.coreConnection(plan.table);
                if (connection) {
                    const { readClientSourceRows } = await loadClientCore();
                    const rows = response.payload.data as JsonObject[];
                    const sources = await readClientSourceRows(plan, connection, rows);
                    if (options.signal?.aborted) throw new DOMException('Request aborted', 'AbortError');
                    for (const row of rows) {
                        const source = typeof row._rowKey === 'string' && sources.get(row._rowKey);
                        if (source) row._sourceRow = source as Record<string, JsonValue>;
                    }
                }
            }
            return response;
        }
        if (plan.valConfigs.some((measure) => measure.windowFn?.toLowerCase() === 'percent_of_parent')) {
            return ClientResponsePostProcessor.buildEnvelope(plan, plan.kind, 'error', {}, {
                message: 'unsupported_query',
            });
        }
        const executed = await this.executor.execute(plan);
        return ClientResponsePostProcessor.buildResponse(plan, executed);
    }

    private async readTree(plan: LogicalPivotPlan): Promise<{ tree: PreparedClientTree | 'unsupported'; retained: boolean }> {
        const key = typeof structuredClone === 'function' ? treeKey(plan) : undefined;
        if (key === undefined || key.length * 2 >= MAX_CLIENT_TREE_BYTES) {
            this.visibleTree = undefined;
            return { tree: await this.prepareTree(plan), retained: false };
        }
        if (this.visibleTree?.key === key) {
            const ready = await this.visibleTree.promise;
            if (ready.retained || ready.tree === 'unsupported') return ready;
            return { tree: await this.prepareTree(plan), retained: false };
        }
        const promise = this.prepareTree(plan).then((tree) => {
            const retained = tree !== 'unsupported' && treeFits(tree, MAX_CLIENT_TREE_BYTES - key.length * 2);
            if (!retained && this.visibleTree?.promise === promise) this.visibleTree = undefined;
            return { tree, retained };
        }, (error) => {
            if (this.visibleTree?.promise === promise) this.visibleTree = undefined;
            throw error;
        });
        this.visibleTree = { key, promise };
        return promise;
    }

    private async prepareTree(plan: LogicalPivotPlan): Promise<PreparedClientTree | 'unsupported'> {
        const core = await this.executeFromCore(plan, {});
        if (core) return core;
        if (plan.valConfigs.some((measure) => measure.windowFn?.toLowerCase() === 'percent_of_parent')) {
            return 'unsupported';
        }
        const executed = await this.executor.execute(plan);
        const result = ClientResponsePostProcessor.buildVisibleTree(plan, executed);
        return { executed: { ...executed, filteredRows: [], allRows: [] }, result };
    }

    /** Run the semantic core on DuckDB-Wasm. A null result lets the caller decide whether it can fall back. */
    private async executeFromCore(
        plan: LogicalPivotPlan,
        options: RuntimeTransportRequestOptions
    ): Promise<{ executed: ClientExecutedDataset; result: ClientCoreResult; sqlBacked: true } | 'unsupported' | null> {
        const conn = await this.executor.coreConnection(plan.table);
        if (!conn) {
            this.executor.recordCoreOutcome({ served: false, reason: 'duckdb unavailable' });
            return null;
        }
        const { EmitterUnsupported, runClientCore } = await loadClientCore();
        const started = Date.now();
        try {
            const result = await runClientCore(plan, conn, plan.table);
            if (options.signal && options.signal.aborted) {
                throw new DOMException('Request aborted', 'AbortError');
            }
            const executionMs = Math.max(0.05, Date.now() - started);
            this.executor.recordCoreOutcome({ served: true, sql: result.sql, executionMs });
            const executed: ClientExecutedDataset = {
                filteredRows: [],
                allRows: [],
                availableFields: this.executor.getAvailableFields(),
                colCombinations: result.colCombinations,
                engineUsed: 'duckdb-wasm',
                executionMs,
                lastSql: result.sql,
            };
            return { executed, result, sqlBacked: true };
        } catch (err) {
            if (err instanceof EmitterUnsupported) {
                this.executor.recordCoreOutcome({ served: false, reason: err.message });
                return err.fallbackAllowed ? null : 'unsupported';
            }
            throw err;
        }
    }

    public async queryDrillThrough(query: DrillThroughQuery): Promise<DrillThroughResult> {
        const syntheticRequest = {
            schemaVersion: 1 as const,
            requestId: `drill:${Date.now()}`,
            kind: 'drill' as const,
            payload: {
                table: query.table || this.config.tableName || 'client_data',
                rowFields: query.rowFields,
                filters: (query.filters || {}) as unknown as JsonObject,
                customDimensions: (query.customDimensions || []) as unknown as JsonObject[],
                row_path: query.rowPath,
                col_field: query.colField || null,
                col_val: query.colVal || null,
                page: query.page ?? 0,
                page_size: query.pageSize ?? 100,
                sort_col: query.sortCol || null,
                sort_dir: query.sortDir || 'asc',
                filter_text: query.filterText || '',
            },
        };
        const plan = ClientSqlPlanner.compile(syntheticRequest as unknown as RuntimeRequestV1, this.config.tableName || 'client_data');
        const allRows = applyCustomDimensionsToDataset(this.executor.getData(), plan.customDimensions);
        return ClientResponsePostProcessor.executeDrillThroughQuery(allRows, plan, query);
    }

    public async fetchPayload(
        reference: PayloadReference,
        _options?: RuntimeTransportRequestOptions
    ): Promise<JsonObject> {
        const key = reference && typeof reference === 'object' ? (reference.id || reference.url) : String(reference);
        return this.payloadStore.get(key) ?? {};
    }

    public async fetchExportPayload(
        reference: PayloadReference,
        _options?: RuntimeTransportRequestOptions
    ): Promise<Blob> {
        const key = reference && typeof reference === 'object' ? (reference.url || reference.id || '') : String(reference || '');
        const entry = this.exportStore.get(key);
        if (!entry) {
            throw new Error(`Client export payload not found for reference "${key}".`);
        }
        const blobPart: BlobPart = entry.content instanceof Uint8Array
            ? entry.content.slice().buffer
            : entry.content;
        return new Blob([blobPart], { type: entry.mimeType || 'text/plain;charset=utf-8;' });
    }
}
