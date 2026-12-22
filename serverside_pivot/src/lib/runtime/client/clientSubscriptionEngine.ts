/**
 * Client-side implementation of the Protocol V2 Snapshot + Diff Subscription Engine.
 *
 * Mirrors the Python backend's exact mathematical & lifecycle contracts in the browser
 * for `ClientPivotTransport` (in-memory & DuckDB-Wasm execution modes):
 * - Monotonic `sourceRevision`, `eventSeq` (`baseSeq -> seq`), `queryEpoch`, `serverEpochId`
 * - Exact valid-masked weighted averages (`x != null && w != null`)
 * - Measure-specific removed-group diff rules (`SUM`/`COUNT` -> 0 / -B / -100%; `AVG`/`WAVG`/`MIN`/`MAX`/ratio -> null)
 * - `0 -> 0` safe percentage delta (`delta = 0`, `pctDelta = null`)
 * - Top-3 child variance attribution (`_varianceDrivers` for PnL Explain)
 * - Distinct `Pause Live` (visual hold + buffered updates) vs `Freeze Snapshot` (immutable frozen view)
 * - `Sort Lock` (`in_place` vs `live_rank`) & `changedOnly` filtering
 */

import type {
    BaselineCellDiff,
    BaselineDescriptor,
    ProtocolV2Frame,
    SortLockMode,
    StreamCellPatch,
    StreamRowPatch,
    StreamUpdateBatch,
    VarianceDriver,
} from '../streamingTypes';
import type { RuntimeRequestV1 } from '../runtimeContract';
import { computePivotGroups } from './clientResponsePostProcessor';
import { ClientSqlPlanner } from './clientSqlPlanner';
import { applyCustomDimensionsToDataset, collectColumnCombinations, filterDatasetRows } from './duckdbWasmExecutor';
import type { NormalizedValConfig } from './types';

export interface ClientQueryShape {
    readonly table: string;
    readonly rowFields: readonly string[];
    readonly colFields: readonly string[];
    readonly valConfigs: readonly NormalizedValConfig[];
    readonly sorting?: readonly { id: string; desc?: boolean }[];
    readonly filters?: Record<string, unknown>;
    readonly customDimensions?: readonly unknown[];
    readonly showRowTotals?: boolean;
    readonly groupAllowUnbalanced?: boolean;
    readonly unbalancedValues?: readonly unknown[] | null;
    /** The grid shows other rows than groups by `rowFields`: only tell it when the data changes. */
    readonly refreshOnly?: boolean;
}

interface GroupAggRecord {
    readonly rowKey: string;
    readonly displayPath: string;
    readonly depth: number;
    readonly labels: { readonly [field: string]: string };
    readonly label: string;
    readonly values: Record<string, number | null>;
}

interface AggregatedShape {
    readonly groups: Map<string, GroupAggRecord>;
    readonly grandTotal: Record<string, number | null>;
    readonly measureByColId: Map<string, NormalizedValConfig>;
    /** Some of the grid's figures are not in `groups`, so the grid must read them again. */
    readonly partial: boolean;
}

interface RetainedSnapshot {
    readonly descriptor: BaselineDescriptor;
    readonly rows: readonly Record<string, unknown>[];
}

export interface ClientSubscriptionState {
    readonly subscriptionId: string;
    shape: ClientQueryShape;
    seq: number;
    lastAckSeq: number;
    queryEpoch: number;
    paused: boolean;
    bufferedUpdates: number;
    frozenSnapshotId: string | null;
    baselineId: string | null;
    sortLock: SortLockMode;
    changedOnly: boolean;
    pinnedRowOrder: string[];
    lastRowsByKey: Map<string, Record<string, unknown>>;
    lastGrandTotal: Record<string, unknown> | null;
    listener?: (frame: ProtocolV2Frame) => void;
    /** Called when the grid must read its rows again: new or removed groups, or figures not sent as patches. */
    onRefreshNeeded?: () => void;
    /** The groups and columns of the last frame. */
    lastStructure: string | null;
    lastRevision: number | null;
}

const GRAND_TOTAL_KEY = '__GRAND_TOTAL__';

function makeId(prefix: string): string {
    return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
}

function encodeCanonicalPath(values: readonly unknown[]): string {
    const typed = values.map((v) => {
        if (v === null || v === undefined) return ['null', null];
        if (typeof v === 'boolean') return ['bool', v];
        if (typeof v === 'number') return ['num', v];
        return ['str', String(v)];
    });
    return JSON.stringify(typed);
}

function toFinite(v: unknown): number | null {
    if (v === null || v === undefined || v === '') return null;
    if (typeof v === 'number') return Number.isFinite(v) ? v : null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
}

function isAdditiveZeroOnDelete(agg: string): boolean {
    const norm = (agg || 'sum').trim().toLowerCase();
    return norm === 'sum' || norm === 'count';
}

function isRatioMeasure(vc: NormalizedValConfig): boolean {
    const agg = (vc.agg || '').trim().toLowerCase();
    const fmt = (vc.format || '').trim().toLowerCase();
    return Boolean(vc.windowFn) || fmt.includes('percent') || agg === 'formula';
}

const PATCHABLE_WINDOWS = new Set(['percent_of_row', 'percent_of_col', 'percent_of_grand_total', 'percent_of_total']);
const ORDERED_AGGS = new Set(['first', 'last', 'array_agg']);

/** Whether a measure depends on nothing but the source rows of its group and the totals. */
function isPatchable(vc: NormalizedValConfig): boolean {
    const windowFn = (vc.windowFn || '').trim().toLowerCase();
    return !ORDERED_AGGS.has(vc.agg.toLowerCase()) && (!windowFn || PATCHABLE_WINDOWS.has(windowFn));
}

/** Compute every group with the grid's own arithmetic, so a live figure is the one a reload shows. */
function aggregateShape(rawRows: readonly Record<string, unknown>[], shape: ClientQueryShape): AggregatedShape {
    const groups = new Map<string, GroupAggRecord>();
    const measureByColId = new Map<string, NormalizedValConfig>();
    if (shape.refreshOnly) return { groups, grandTotal: {}, measureByColId, partial: true };

    const { refreshOnly: _refreshOnly, table, ...state } = shape;
    const compiled = ClientSqlPlanner.compile({
        kind: 'data', table, state: { ...state, viewMode: 'pivot' }, payload: {},
    } as unknown as RuntimeRequestV1, table);
    // A formula may refer to any measure, so one that cannot be patched holds back the formulas too.
    const complete = compiled.valConfigs.every(isPatchable);
    const plan = {
        ...compiled,
        valConfigs: complete ? compiled.valConfigs : compiled.valConfigs.filter((vc) => vc.agg !== 'formula' && isPatchable(vc)),
    };
    const sourceRows = rawRows.filter((row) => row && typeof row === 'object');
    const rows = filterDatasetRows(applyCustomDimensionsToDataset(sourceRows, plan.customDimensions), plan.filters);
    const combinations = collectColumnCombinations(rows, plan.colFields);
    const computed = computePivotGroups(rows, plan, combinations);

    const columnFormulas = plan.colFields.length > 0
        ? plan.valConfigs.filter((vc) => vc.agg === 'formula' && vc.formulaScope === 'columns')
        : [];
    const prefixes = plan.colFields.length > 0
        ? [...combinations.map((member) => `${member}_`), ...(plan.showRowTotals ? ['__RowTotal__'] : [])]
        : [''];
    plan.valConfigs.forEach((vc) => {
        (columnFormulas.includes(vc) ? [''] : prefixes).forEach((prefix) => measureByColId.set(`${prefix}${vc.id}`, vc));
    });

    let partial = !complete;
    const numeric = (values: { readonly [columnId: string]: unknown }): Record<string, number | null> => {
        const out: Record<string, number | null> = {};
        measureByColId.forEach((_vc, colId) => {
            const value = values[colId];
            if (value === null || value === undefined) out[colId] = null;
            else if (typeof value === 'number') out[colId] = Number.isFinite(value) ? value : null;
            else partial = true; // the smallest text or date: the grid reads and formats it itself
        });
        return out;
    };

    const paths = new Set<string>();
    computed.groups.forEach((group) => {
        // Two groups with one display path cannot be told apart by it.
        if (paths.has(group.path)) partial = true;
        paths.add(group.path);
        const rowKey = encodeCanonicalPath(group.members);
        groups.set(rowKey, {
            rowKey,
            displayPath: group.path,
            depth: group.depth + 1,
            labels: group.labels,
            label: group.members[group.members.length - 1] == null ? '(Blank)' : group.label,
            values: numeric(group.values),
        });
    });
    if (plan.rowFields.length === 0 && rows.length > 0) {
        groups.set('All', { rowKey: 'All', displayPath: 'All', depth: 1, labels: {}, label: 'All', values: numeric(computed.grandTotal) });
    }
    return { groups, grandTotal: numeric(computed.grandTotal), measureByColId, partial };
}

function buildBaselineDiff(
    currentVal: number | null,
    baseVal: number | null,
    vc: NormalizedValConfig | undefined,
    rowRemoved: boolean,
): BaselineCellDiff {
    const isRatio = vc ? isRatioMeasure(vc) : false;
    const deltaUnit: 'abs' | 'pp' = isRatio ? 'pp' : 'abs';

    if (rowRemoved) {
        if (vc && isAdditiveZeroOnDelete(vc.agg)) {
            const b = baseVal ?? 0;
            const delta = -b;
            const pctDelta = b === 0 ? null : -1.0;
            return { baselineValue: baseVal, delta, pctDelta, deltaUnit };
        }
        return { baselineValue: baseVal, delta: null, pctDelta: null, deltaUnit };
    }

    if (currentVal === null || baseVal === null) {
        return {
            baselineValue: baseVal,
            delta: currentVal !== null && baseVal === null && vc && isAdditiveZeroOnDelete(vc.agg) ? currentVal : null,
            pctDelta: null,
            deltaUnit,
        };
    }

    const delta = currentVal - baseVal;
    const pctDelta = baseVal === 0 ? null : (isRatio ? delta : delta / Math.abs(baseVal));
    return { baselineValue: baseVal, delta, pctDelta, deltaUnit };
}

export class ClientSubscriptionEngine {
    public readonly serverEpochId: string;
    private sourceRevision: number;
    private schemaVersion: string;
    private rows: Record<string, unknown>[];
    private snapshots: Map<string, RetainedSnapshot>;
    private subscriptions: Map<string, ClientSubscriptionState>;
    private onRowsReplaced?: (rows: Record<string, unknown>[]) => void;

    public constructor(
        initialRows: readonly Record<string, unknown>[] = [],
        onRowsReplaced?: (rows: Record<string, unknown>[]) => void,
    ) {
        this.serverEpochId = makeId('client_epoch');
        this.sourceRevision = 1;
        this.rows = initialRows.map((r) => ({ ...r }));
        this.schemaVersion = this.computeSchemaVersion(this.rows);
        this.snapshots = new Map();
        this.subscriptions = new Map();
        this.onRowsReplaced = onRowsReplaced;
    }

    private computeSchemaVersion(rows: readonly Record<string, unknown>[]): string {
        if (!rows || rows.length === 0) return 'empty';
        const keys = Object.keys(rows[0] || {}).sort();
        return keys.join('|');
    }

    public getSourceRevision(): number {
        return this.sourceRevision;
    }

    public setRows(nextRows: readonly Record<string, unknown>[]): void {
        this.rows = nextRows.map((r) => ({ ...r }));
        const nextSchema = this.computeSchemaVersion(this.rows);
        const schemaChanged = nextSchema !== this.schemaVersion;
        this.schemaVersion = nextSchema;
        this.sourceRevision += 1;
        this.broadcastUpdates(schemaChanged);
    }

    public getRows(): Record<string, unknown>[] {
        return this.rows;
    }

    /** Apply an atomic insert/update/upsert/delete batch to the client dataset and notify subscribers. */
    public applyStreamUpdates(batch: StreamUpdateBatch): number {
        const incoming = Array.isArray(batch.rows) ? batch.rows : [];
        if (incoming.length === 0) return this.sourceRevision;

        const mode = batch.mode || 'upsert';
        const keyFields = (batch.keyFields && batch.keyFields.length > 0)
            ? batch.keyFields
            : (Object.prototype.hasOwnProperty.call(incoming[0] || {}, 'id') ? ['id'] : []);

        // Like the servers: without a key, no row can be found, so only an insert has a meaning.
        if (keyFields.length === 0 && mode !== 'insert') {
            console.error(`[serverside-pivot] A stream update in '${mode}' mode requires explicit keyFields, or rows with an 'id'.`);
            return this.sourceRevision;
        }

        const makePk = (row: Record<string, unknown>): string | null => {
            if (keyFields.length === 0) return null;
            return JSON.stringify(keyFields.map((k) => row[k] ?? null));
        };

        const nextRows = this.rows.slice();
        if (keyFields.length > 0) {
            const indexByPk = new Map<string, number>();
            for (let i = 0; i < nextRows.length; i += 1) {
                const pk = makePk(nextRows[i]);
                if (pk !== null) indexByPk.set(pk, i);
            }

            for (let i = 0; i < incoming.length; i += 1) {
                const rec = incoming[i];
                if (!rec || typeof rec !== 'object') continue;
                const pk = makePk(rec);
                const existingIdx = pk !== null ? indexByPk.get(pk) : undefined;

                if (mode === 'delete') {
                    if (existingIdx !== undefined) {
                        nextRows[existingIdx] = null as unknown as Record<string, unknown>;
                        if (pk !== null) indexByPk.delete(pk);
                    }
                } else if (mode === 'update') {
                    if (existingIdx !== undefined) {
                        nextRows[existingIdx] = { ...nextRows[existingIdx], ...rec };
                    }
                } else if (mode === 'insert') {
                    const newIdx = nextRows.length;
                    nextRows.push({ ...rec });
                    if (pk !== null) indexByPk.set(pk, newIdx);
                } else {
                    // upsert
                    if (existingIdx !== undefined) {
                        nextRows[existingIdx] = { ...nextRows[existingIdx], ...rec };
                    } else {
                        const newIdx = nextRows.length;
                        nextRows.push({ ...rec });
                        if (pk !== null) indexByPk.set(pk, newIdx);
                    }
                }
            }
            this.rows = nextRows.filter(Boolean);
        } else {
            for (let i = 0; i < incoming.length; i += 1) {
                if (incoming[i] && typeof incoming[i] === 'object') {
                    nextRows.push({ ...incoming[i] });
                }
            }
            this.rows = nextRows;
        }

        const nextSchema = this.computeSchemaVersion(this.rows);
        const schemaChanged = nextSchema !== this.schemaVersion;
        this.schemaVersion = nextSchema;
        this.sourceRevision += 1;
        if (this.onRowsReplaced) {
            this.onRowsReplaced(this.rows);
        }
        this.broadcastUpdates(schemaChanged);
        return this.sourceRevision;
    }

    public captureSnapshot(label?: string, kind: 'baseline' | 'freeze_snapshot' = 'baseline'): BaselineDescriptor {
        const now = Date.now();
        const snapshotId = makeId(kind === 'baseline' ? 'snap' : 'freeze');
        const descriptor: BaselineDescriptor = {
            snapshotId,
            label: label || `${kind === 'baseline' ? 'Baseline' : 'Frozen'} @ Rev ${this.sourceRevision}`,
            kind,
            sourceRevision: this.sourceRevision,
            schemaVersion: this.schemaVersion,
            strategy: 'client_immutable_snapshot',
            createdAt: now,
            immutableVerified: true,
        };
        this.snapshots.set(snapshotId, {
            descriptor,
            rows: this.rows.map((r) => ({ ...r })),
        });
        return descriptor;
    }

    public listBaselines(): BaselineDescriptor[] {
        const result: BaselineDescriptor[] = [];
        this.snapshots.forEach((snap) => {
            if (snap.descriptor.kind === 'baseline') {
                result.push(snap.descriptor);
            }
        });
        return result.sort((a, b) => b.createdAt - a.createdAt);
    }

    public subscribe(
        shape: ClientQueryShape,
        options: {
            baselineId?: string | null;
            sortLock?: SortLockMode;
            changedOnly?: boolean;
            listener?: (frame: ProtocolV2Frame) => void;
            onRefreshNeeded?: () => void;
        } = {},
    ): { subscription: ClientSubscriptionState; initialFrame: ProtocolV2Frame } {
        const subscriptionId = makeId('csub');
        const sub: ClientSubscriptionState = {
            subscriptionId,
            shape,
            seq: 0,
            lastAckSeq: 0,
            queryEpoch: 1,
            paused: false,
            bufferedUpdates: 0,
            frozenSnapshotId: null,
            baselineId: options.baselineId ?? null,
            sortLock: options.sortLock ?? 'in_place',
            changedOnly: Boolean(options.changedOnly),
            pinnedRowOrder: [],
            lastRowsByKey: new Map(),
            lastGrandTotal: null,
            listener: options.listener,
            onRefreshNeeded: options.onRefreshNeeded,
            lastStructure: null,
            lastRevision: null,
        };
        this.subscriptions.set(subscriptionId, sub);
        const initialFrame = this.buildSnapshotFrame(sub);
        return { subscription: sub, initialFrame };
    }

    public unsubscribe(subscriptionId: string): void {
        this.subscriptions.delete(subscriptionId);
    }

    public acknowledge(subscriptionId: string, seq: number): void {
        const sub = this.subscriptions.get(subscriptionId);
        if (sub && seq > sub.lastAckSeq) {
            sub.lastAckSeq = seq;
        }
    }

    public pause(subscriptionId: string): ProtocolV2Frame | null {
        const sub = this.subscriptions.get(subscriptionId);
        if (!sub) return null;
        sub.paused = true;
        return this.buildHeartbeatFrame(sub);
    }

    public resume(subscriptionId: string): ProtocolV2Frame | null {
        const sub = this.subscriptions.get(subscriptionId);
        if (!sub) return null;
        sub.paused = false;
        sub.bufferedUpdates = 0;
        return this.buildSnapshotFrame(sub);
    }

    public freeze(subscriptionId: string, label?: string): { descriptor: BaselineDescriptor; frame: ProtocolV2Frame } | null {
        const sub = this.subscriptions.get(subscriptionId);
        if (!sub) return null;
        const descriptor = this.captureSnapshot(label, 'freeze_snapshot');
        sub.frozenSnapshotId = descriptor.snapshotId;
        sub.paused = false;
        sub.bufferedUpdates = 0;
        const frame = this.buildSnapshotFrame(sub);
        return { descriptor, frame };
    }

    public unfreeze(subscriptionId: string): ProtocolV2Frame | null {
        const sub = this.subscriptions.get(subscriptionId);
        if (!sub) return null;
        sub.frozenSnapshotId = null;
        return this.buildSnapshotFrame(sub);
    }

    public setBaseline(subscriptionId: string, baselineId: string | null): ProtocolV2Frame | null {
        const sub = this.subscriptions.get(subscriptionId);
        if (!sub) return null;
        sub.baselineId = baselineId;
        return this.buildSnapshotFrame(sub);
    }

    public updateOptions(
        subscriptionId: string,
        opts: { sortLock?: SortLockMode; changedOnly?: boolean; shape?: ClientQueryShape },
    ): ProtocolV2Frame | null {
        const sub = this.subscriptions.get(subscriptionId);
        if (!sub) return null;
        if (opts.sortLock !== undefined) sub.sortLock = opts.sortLock;
        if (opts.changedOnly !== undefined) sub.changedOnly = opts.changedOnly;
        if (opts.shape !== undefined) {
            sub.shape = opts.shape;
            sub.pinnedRowOrder = [];
        }
        return this.buildSnapshotFrame(sub);
    }

    private materializeRows(sub: ClientSubscriptionState): {
        rows: Record<string, unknown>[];
        grandTotal: Record<string, unknown>;
        sourceRevision: number;
        structure: string;
        partial: boolean;
    } {
        const frozenSnap = sub.frozenSnapshotId ? this.snapshots.get(sub.frozenSnapshotId) : undefined;
        const currentRev = frozenSnap ? frozenSnap.descriptor.sourceRevision : this.sourceRevision;
        const live = aggregateShape(frozenSnap ? frozenSnap.rows : this.rows, sub.shape);
        const baselineSnap = sub.baselineId ? this.snapshots.get(sub.baselineId) : undefined;
        const base = baselineSnap ? aggregateShape(baselineSnap.rows, sub.shape) : null;
        const measureByColId = new Map([...(base ? base.measureByColId : []), ...live.measureByColId]);

        // Union of live + baseline groups, so that groups deleted since the baseline appear as removed
        const allKeys = new Set<string>([...live.groups.keys(), ...(base ? base.groups.keys() : [])]);
        const assembled: Record<string, unknown>[] = [];
        const changedKeys = new Set<string>();

        allKeys.forEach((rowKey) => {
            const liveRec = live.groups.get(rowKey);
            const baseRec = base ? base.groups.get(rowKey) : undefined;
            const ref = liveRec || baseRec;
            if (!ref) return;

            const isRemoved = !liveRec;
            const isNew = Boolean(liveRec && base && !baseRec);
            if (isRemoved || isNew) changedKeys.add(rowKey);
            const outRow: Record<string, unknown> = {
                _id: ref.displayPath,
                _path: ref.displayPath,
                _canonicalPath: rowKey,
                depth: ref.depth,
                _label: ref.label,
                _lifecycle: isRemoved ? 'removed' : (isNew ? 'new' : 'normal'),
                ...ref.labels,
            };
            const baselineDiffs: Record<string, BaselineCellDiff> = {};
            measureByColId.forEach((vc, colId) => {
                // Figures that the grid reads itself are left out rather than sent as blank.
                if (ref.values[colId] === undefined && (liveRec ? live : base)?.measureByColId.has(colId)) return;
                const value = liveRec ? (liveRec.values[colId] ?? null) : (isAdditiveZeroOnDelete(vc.agg) ? 0 : null);
                outRow[colId] = value;
                if (!base) return;
                const diff = buildBaselineDiff(value, baseRec ? (baseRec.values[colId] ?? null) : null, vc, isRemoved);
                baselineDiffs[colId] = diff;
                if (typeof diff.delta === 'number' && Math.abs(diff.delta) > 1e-12) changedKeys.add(rowKey);
            });
            if (base) outRow._baselineDiff = baselineDiffs;
            assembled.push(outRow);
        });

        const grandTotal: Record<string, unknown> = {
            _id: GRAND_TOTAL_KEY,
            _path: GRAND_TOTAL_KEY,
            _canonicalPath: GRAND_TOTAL_KEY,
            _isTotal: true,
            depth: 0,
            ...live.grandTotal,
        };
        if (base) {
            const diffs: Record<string, BaselineCellDiff> = {};
            measureByColId.forEach((vc, colId) => {
                diffs[colId] = buildBaselineDiff(live.grandTotal[colId] ?? null, base.grandTotal[colId] ?? null, vc, false);
            });
            grandTotal._baselineDiff = diffs;
            this.attachVarianceDrivers(assembled, grandTotal, Array.from(measureByColId.keys()));
        }

        // The drivers above count every child, also those that "changed only" hides.
        const visible = base && sub.changedOnly
            ? assembled.filter((row) => changedKeys.has(String(row._canonicalPath)))
            : assembled;

        // Apply Sort Lock (`in_place` preserves pinned row order; `live_rank` re-sorts dynamically)
        if (sub.sortLock === 'in_place' && sub.pinnedRowOrder.length > 0) {
            const rankMap = new Map<string, number>();
            sub.pinnedRowOrder.forEach((k, idx) => rankMap.set(k, idx));
            visible.sort((a, b) => {
                const ra = rankMap.get(String(a._canonicalPath)) ?? Number.MAX_SAFE_INTEGER;
                const rb = rankMap.get(String(b._canonicalPath)) ?? Number.MAX_SAFE_INTEGER;
                if (ra !== rb) return ra - rb;
                return String(a._path || '').localeCompare(String(b._path || ''));
            });
        } else {
            const primarySort = sub.shape.sorting && sub.shape.sorting[0];
            visible.sort((a, b) => {
                if (primarySort && primarySort.id) {
                    const va = toFinite(a[primarySort.id]) ?? -Infinity;
                    const vb = toFinite(b[primarySort.id]) ?? -Infinity;
                    if (va !== vb) return primarySort.desc ? vb - va : va - vb;
                }
                return String(a._path || '').localeCompare(String(b._path || ''));
            });
            sub.pinnedRowOrder = visible.map((r) => String(r._canonicalPath));
        }

        return {
            rows: visible,
            grandTotal,
            sourceRevision: currentRev,
            structure: JSON.stringify([Array.from(live.groups.keys()).sort(), Array.from(live.measureByColId.keys()).sort()]),
            partial: live.partial,
        };
    }

    /** The three children that moved each parent the most, for PnL Explain; the grand total's are the first level. */
    private attachVarianceDrivers(
        rows: readonly Record<string, unknown>[],
        grandTotal: Record<string, unknown>,
        colIds: readonly string[],
    ): void {
        const childrenByParent = new Map<string, Record<string, unknown>[]>();
        rows.forEach((row) => {
            const key = String(row._canonicalPath);
            const parent = row.depth === 1
                ? GRAND_TOTAL_KEY
                : JSON.stringify((JSON.parse(key) as unknown[]).slice(0, -1));
            const siblings = childrenByParent.get(parent);
            if (siblings) siblings.push(row);
            else childrenByParent.set(parent, [row]);
        });
        [grandTotal, ...rows].forEach((row) => {
            const kids = childrenByParent.get(String(row._canonicalPath));
            // Without row fields the only "child" is the total itself.
            if (!kids || (row === grandTotal && kids[0]._canonicalPath === 'All')) return;
            const driversByCol: Record<string, VarianceDriver[]> = {};
            colIds.forEach((colId) => {
                const drivers: Array<VarianceDriver & { readonly delta: number }> = [];
                kids.forEach((kid) => {
                    const diff = (kid._baselineDiff as Record<string, BaselineCellDiff>)[colId];
                    if (typeof diff?.delta !== 'number' || Math.abs(diff.delta) <= 1e-12) return;
                    drivers.push({
                        path: String(kid._path),
                        label: String(kid._label),
                        delta: diff.delta,
                        pctDelta: diff.pctDelta,
                    });
                });
                if (drivers.length > 0) {
                    driversByCol[colId] = drivers.sort((a, b) => Math.abs(b.delta) - Math.abs(a.delta)).slice(0, 3);
                }
            });
            row._varianceDrivers = driversByCol;
        });
    }

    /** Ask the grid to read its rows again when the frame alone cannot bring it up to date. */
    private requestRefresh(sub: ClientSubscriptionState, structure: string, partial: boolean, dataChanged: boolean): void {
        const structureChanged = sub.lastStructure !== null && sub.lastStructure !== structure;
        sub.lastStructure = structure;
        if (sub.onRefreshNeeded && !sub.frozenSnapshotId && (structureChanged || (partial && dataChanged))) {
            sub.onRefreshNeeded();
        }
    }

    private buildSnapshotFrame(sub: ClientSubscriptionState, materialized = this.materializeRows(sub)): ProtocolV2Frame {
        const { rows, grandTotal, sourceRevision, structure, partial } = materialized;
        const dataChanged = sub.lastRevision !== null && sub.lastRevision !== sourceRevision;
        sub.lastRevision = sourceRevision;
        this.requestRefresh(sub, structure, partial, dataChanged);
        sub.seq += 1;
        sub.lastRowsByKey = new Map(rows.map((r) => [String(r._canonicalPath), r]));
        sub.lastGrandTotal = grandTotal;
        const baselineSnap = sub.baselineId ? this.snapshots.get(sub.baselineId) : undefined;
        return {
            type: 'SNAPSHOT',
            protocolVersion: 2,
            subscriptionId: sub.subscriptionId,
            serverEpochId: this.serverEpochId,
            queryEpoch: sub.queryEpoch,
            schemaVersion: this.schemaVersion,
            sourceRevision,
            seq: sub.seq,
            totalRows: rows.length,
            rows,
            grandTotal: sub.shape.refreshOnly ? null : grandTotal,
            paused: sub.paused,
            bufferedUpdates: sub.bufferedUpdates,
            frozenSnapshotId: sub.frozenSnapshotId,
            baselineId: sub.baselineId,
            baselineLabel: baselineSnap?.descriptor.label ?? null,
            sortLock: sub.sortLock,
            capabilityTier: 'tier_1_exact_cdc',
            supportsExactRowDeltas: true,
            timestamp: Date.now(),
        };
    }

    private buildHeartbeatFrame(sub: ClientSubscriptionState): ProtocolV2Frame {
        return {
            type: 'HEARTBEAT',
            protocolVersion: 2,
            subscriptionId: sub.subscriptionId,
            serverEpochId: this.serverEpochId,
            queryEpoch: sub.queryEpoch,
            schemaVersion: this.schemaVersion,
            sourceRevision: this.sourceRevision,
            seq: sub.seq,
            paused: sub.paused,
            bufferedUpdates: sub.bufferedUpdates,
            frozenSnapshotId: sub.frozenSnapshotId,
            baselineId: sub.baselineId,
            sortLock: sub.sortLock,
            capabilityTier: 'tier_1_exact_cdc',
            supportsExactRowDeltas: true,
            timestamp: Date.now(),
        };
    }

    private broadcastUpdates(schemaChanged: boolean): void {
        this.subscriptions.forEach((sub) => {
            if (!sub.listener) return;
            if (sub.frozenSnapshotId) {
                // Frozen snapshot stays completely immutable; emit heartbeat only.
                sub.listener(this.buildHeartbeatFrame(sub));
                return;
            }
            if (sub.paused) {
                sub.bufferedUpdates += 1;
                sub.listener(this.buildHeartbeatFrame(sub));
                return;
            }
            if (schemaChanged) {
                sub.queryEpoch += 1;
                sub.listener(this.buildSnapshotFrame(sub));
                return;
            }

            const materialized = this.materializeRows(sub);
            const { rows, grandTotal, sourceRevision } = materialized;
            const prevKeys = Array.from(sub.lastRowsByKey.keys());
            const nextKeys = rows.map((r) => String(r._canonicalPath));
            const structuralChanged = prevKeys.length !== nextKeys.length
                || prevKeys.some((k, idx) => k !== nextKeys[idx]);

            if (structuralChanged) {
                // Structural add/remove/reorder -> emit authoritative SNAPSHOT (or rowPatches)
                sub.listener(this.buildSnapshotFrame(sub, materialized));
                return;
            }
            sub.lastRevision = sourceRevision;
            this.requestRefresh(sub, materialized.structure, materialized.partial, true);

            const cellPatches: StreamCellPatch[] = [];
            const rowPatches: StreamRowPatch[] = [];

            const diffSingleRow = (prevRow: Record<string, unknown> | null, nextRow: Record<string, unknown>) => {
                const rowKey = String(nextRow._canonicalPath || nextRow._path || '');
                const dPath = String(nextRow._path || nextRow._id || '');
                const baselineMap = (nextRow._baselineDiff as Record<string, BaselineCellDiff> | undefined) || undefined;
                const driversMap = nextRow._varianceDrivers as Record<string, VarianceDriver[]> | undefined;
                const prevDriversMap = prevRow?._varianceDrivers as Record<string, VarianceDriver[]> | undefined;
                Object.keys(nextRow).forEach((colId) => {
                    if ((colId.startsWith('_') && !colId.startsWith('__RowTotal__')) || colId === 'depth') return;
                    if (sub.shape.rowFields.includes(colId)) return;
                    const nextVal = nextRow[colId];
                    const prevVal = prevRow ? prevRow[colId] : undefined;
                    const drivers = driversMap ? (driversMap[colId] || []) : undefined;
                    const driversChanged = drivers !== undefined
                        && JSON.stringify(drivers) !== JSON.stringify(prevDriversMap?.[colId] || []);
                    if (nextVal !== prevVal || driversChanged) {
                        const nNum = toFinite(nextVal);
                        const pNum = toFinite(prevVal);
                        const delta = nNum !== null && pNum !== null ? nNum - pNum : null;
                        const pctDelta = delta !== null && pNum !== null && pNum !== 0
                            ? delta / Math.abs(pNum)
                            : null;
                        const direction = delta === null
                            ? null
                            : (delta > 0 ? 'up' : (delta < 0 ? 'down' : 'flat'));
                        cellPatches.push({
                            rowKey,
                            displayPath: dPath,
                            colId,
                            value: nextVal,
                            prevValue: prevVal,
                            delta,
                            pctDelta,
                            direction,
                            baseline: baselineMap ? (baselineMap[colId] ?? null) : null,
                            ...(drivers !== undefined ? { varianceDrivers: drivers } : {}),
                        });
                    }
                });
            };

            rows.forEach((nextRow) => {
                const key = String(nextRow._canonicalPath);
                const prevRow = sub.lastRowsByKey.get(key) || null;
                diffSingleRow(prevRow, nextRow);
            });
            if (!sub.shape.refreshOnly) {
                diffSingleRow(sub.lastGrandTotal, grandTotal);
            }

            if (cellPatches.length === 0 && rowPatches.length === 0) {
                sub.listener(this.buildHeartbeatFrame(sub));
                return;
            }

            const baseSeq = sub.seq;
            sub.seq += 1;
            sub.lastRowsByKey = new Map(rows.map((r) => [String(r._canonicalPath), r]));
            sub.lastGrandTotal = grandTotal;
            const baselineSnap = sub.baselineId ? this.snapshots.get(sub.baselineId) : undefined;
            sub.listener({
                type: 'PATCH',
                protocolVersion: 2,
                subscriptionId: sub.subscriptionId,
                serverEpochId: this.serverEpochId,
                queryEpoch: sub.queryEpoch,
                schemaVersion: this.schemaVersion,
                sourceRevision,
                baseSeq,
                seq: sub.seq,
                totalRows: rows.length,
                cellPatches,
                rowPatches,
                grandTotal: sub.shape.refreshOnly ? null : grandTotal,
                paused: sub.paused,
                bufferedUpdates: sub.bufferedUpdates,
                frozenSnapshotId: sub.frozenSnapshotId,
                baselineId: sub.baselineId,
                baselineLabel: baselineSnap?.descriptor.label ?? null,
                sortLock: sub.sortLock,
                capabilityTier: 'tier_1_exact_cdc',
                supportsExactRowDeltas: true,
                timestamp: Date.now(),
            });
        });
    }
}
