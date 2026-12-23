import { RUNTIME_SCHEMA_VERSION, type JsonObject as WireJsonObject, type RuntimeResponseV1 } from '../runtimeContract';
import type { ClientCoreResult } from '../core/clientCoreRuntime';
type JsonObject = { [key: string]: unknown };
import { filterDatasetRows } from './duckdbWasmExecutor';
import { gridPathKey, readGridPathKey, readRowKey, type RowKeyMember } from '../rowIdentity';
import type {
    AggregatedCellMetrics,
    ClientExecutedDataset,
    DrillThroughQuery,
    DrillThroughResult,
    LogicalPivotPlan,
    NormalizedSortRule,
    NormalizedValConfig,
} from './types';

function createEmptyCellMetrics(): AggregatedCellMetrics {
    return {
        sum: 0,
        count: 0,
        nonNullCount: 0,
        numericCount: 0,
        min: null,
        max: null,
        otherMin: undefined,
        otherMax: undefined,
        weightedNumer: 0,
        weightedDenom: 0,
        values: [],
        firstValue: undefined,
        lastValue: undefined,
    };
}

const DISTINCT_AGGS = new Set(['count_distinct', 'distinct_count', 'distinctcount']);
const STDDEV_AGGS = new Set(['stddev', 'std', 'stdev']);
const VARIANCE_AGGS = new Set(['variance', 'var']);

function valConfigRequiresValues(vc: NormalizedValConfig): boolean {
    const agg = (vc.agg || '').toLowerCase();
    return agg === 'array_agg' || agg === 'percentile' || agg.startsWith('p')
        || agg === 'median' || DISTINCT_AGGS.has(agg) || STDDEV_AGGS.has(agg) || VARIANCE_AGGS.has(agg);
}

function finiteNumbers(values: unknown[]): number[] {
    return values.filter((v) => v !== '').map((v) => (typeof v === 'number' ? v : Number(v))).filter((n) => Number.isFinite(n));
}

function quantile(values: unknown[], q: number): number | null {
    const nums = finiteNumbers(values).sort((a, b) => a - b);
    if (nums.length === 0) return null;
    const pos = (nums.length - 1) * q;
    const base = Math.floor(pos);
    return nums[base + 1] !== undefined ? nums[base] + (pos - base) * (nums[base + 1] - nums[base]) : nums[base];
}

/** The sample variance, as the servers compute it: blank for fewer than two values. */
function sampleVariance(values: unknown[]): number | null {
    const nums = finiteNumbers(values);
    if (nums.length < 2) return null;
    let mean = 0;
    let squares = 0;
    nums.forEach((n, index) => {
        const delta = n - mean;
        mean += delta / (index + 1);
        squares += delta * (n - mean);
    });
    return squares / (nums.length - 1);
}

function accumulateCellMetrics(
    cell: AggregatedCellMetrics,
    row: { [key: string]: unknown },
    vc: NormalizedValConfig,
    collectValues = false
): void {
    const raw = row[vc.field];
    cell.count += 1;
    if (cell.firstValue === undefined && raw !== null && raw !== undefined) {
        cell.firstValue = raw;
    }
    if (raw !== null && raw !== undefined) {
        cell.lastValue = raw;
        cell.nonNullCount += 1;
        if (collectValues) {
            cell.values.push(raw);
        }
    }

    const num = typeof raw === 'number' ? raw : Number(raw);
    if (raw !== null && raw !== undefined && raw !== '' && Number.isFinite(num)) {
        cell.sum += num;
        cell.numericCount += 1;
        if (cell.min === null || num < cell.min) cell.min = num;
        if (cell.max === null || num > cell.max) cell.max = num;
        const wRaw = vc.weightField ? row[vc.weightField] : 1;
        const wNum = typeof wRaw === 'number' ? wRaw : Number(wRaw);
        const weight = Number.isFinite(wNum) ? wNum : 1;
        cell.weightedNumer += num * weight;
        cell.weightedDenom += weight;
    } else if (raw !== null && raw !== undefined && raw !== '') {
        if (cell.otherMin === undefined || raw < (cell.otherMin as typeof raw)) cell.otherMin = raw;
        if (cell.otherMax === undefined || raw > (cell.otherMax as typeof raw)) cell.otherMax = raw;
    }
}

function finalizeCellMetric(cell: AggregatedCellMetrics | undefined, vc: NormalizedValConfig): unknown {
    if (!cell || cell.count === 0) return null;
    const agg = vc.agg.toLowerCase();
    if (agg === 'sum') return cell.numericCount > 0 ? cell.sum : null;
    if (agg === 'avg' || agg === 'mean') {
        return cell.numericCount > 0 ? cell.sum / cell.numericCount : null;
    }
    if (agg === 'count') return cell.nonNullCount;
    if (DISTINCT_AGGS.has(agg)) return new Set(cell.values.map((v) => (v instanceof Date ? v.getTime() : v))).size;
    if (agg === 'min') return cell.min !== null ? cell.min : (cell.otherMin ?? null);
    if (agg === 'max') return cell.max !== null ? cell.max : (cell.otherMax ?? null);
    if (agg === 'weighted_avg' || agg === 'wavg' || agg === 'weighted_mean') {
        return cell.weightedDenom !== 0 ? cell.weightedNumer / cell.weightedDenom : null;
    }
    if (agg === 'array_agg') {
        return cell.values.slice();
    }
    if (agg === 'first') return cell.firstValue ?? null;
    if (agg === 'last') return cell.lastValue ?? null;
    if (agg === 'median') return quantile(cell.values, 0.5);
    if (VARIANCE_AGGS.has(agg) || STDDEV_AGGS.has(agg)) {
        const variance = sampleVariance(cell.values);
        return variance !== null && STDDEV_AGGS.has(agg) ? Math.sqrt(variance) : variance;
    }
    if (agg === 'percentile' || agg.startsWith('p')) {
        return quantile(cell.values, Number.isFinite(vc.percentile) ? Math.max(0, Math.min(1, Number(vc.percentile))) : 0.5);
    }
    return cell.numericCount > 0 ? cell.sum : cell.count;
}

// Safe recursive-descent formula evaluator supporting +, -, *, /, parentheses, and [identifier] or bare identifiers
export function evaluateSafeFormula(
    expression: string,
    context: { [key: string]: unknown }
): { value: number | null; error: string | null } {
    const src = String(expression || '').trim();
    if (!src) return { value: null, error: null };

    const normalizedLookup = new Map<string, number | null>();
    for (const [k, v] of Object.entries(context)) {
        const num = typeof v === 'number' ? v : Number(v);
        const val = v !== null && v !== undefined && v !== '' && Number.isFinite(num) ? num : null;
        normalizedLookup.set(k, val);
        normalizedLookup.set(k.toLowerCase(), val);
    }

    let pos = 0;
    const skipWs = () => {
        while (pos < src.length && /\s/.test(src[pos])) pos += 1;
    };

    const resolveVar = (rawName: string): number => {
        const clean = rawName.trim();
        if (normalizedLookup.has(clean)) {
            const v = normalizedLookup.get(clean);
            return v === null || v === undefined ? 0 : v;
        }
        if (normalizedLookup.has(clean.toLowerCase())) {
            const v = normalizedLookup.get(clean.toLowerCase());
            return v === null || v === undefined ? 0 : v;
        }
        throw new Error(`Unknown reference: ${clean}`);
    };

    const parseExpression = (): number => {
        let left = parseTerm();
        while (true) {
            skipWs();
            if (pos < src.length && (src[pos] === '+' || src[pos] === '-')) {
                const op = src[pos++];
                const right = parseTerm();
                left = op === '+' ? left + right : left - right;
            } else {
                break;
            }
        }
        return left;
    };

    const parseTerm = (): number => {
        let left = parseFactor();
        while (true) {
            skipWs();
            if (pos < src.length && (src[pos] === '*' || src[pos] === '/')) {
                const op = src[pos++];
                const right = parseFactor();
                if (op === '/') {
                    if (right === 0) return 0;
                    left /= right;
                } else {
                    left *= right;
                }
            } else {
                break;
            }
        }
        return left;
    };

    const parseFactor = (): number => {
        skipWs();
        if (pos < src.length && (src[pos] === '+' || src[pos] === '-')) {
            const sign = src[pos++];
            const val = parseFactor();
            return sign === '-' ? -val : val;
        }
        if (pos < src.length && src[pos] === '(') {
            pos += 1;
            const inner = parseExpression();
            skipWs();
            if (src[pos] === ')') pos += 1;
            return inner;
        }
        if (pos < src.length && src[pos] === '[') {
            pos += 1;
            const start = pos;
            while (pos < src.length && src[pos] !== ']') pos += 1;
            const refName = src.slice(start, pos);
            if (src[pos] === ']') pos += 1;
            return resolveVar(refName);
        }
        const numMatch = src.slice(pos).match(/^\d+(?:\.\d+)?/);
        if (numMatch) {
            pos += numMatch[0].length;
            return Number(numMatch[0]);
        }
        const idMatch = src.slice(pos).match(/^[A-Za-z_][A-Za-z0-9_.:|-]*/);
        if (idMatch) {
            const ident = idMatch[0];
            pos += ident.length;
            skipWs();
            if (src[pos] === '(') {
                pos += 1;
                const args: number[] = [];
                skipWs();
                if (src[pos] !== ')') {
                    while (true) {
                        args.push(parseExpression());
                        skipWs();
                        if (src[pos] === ',') {
                            pos += 1;
                        } else {
                            break;
                        }
                    }
                }
                if (src[pos] === ')') pos += 1;
                const fn = ident.toLowerCase();
                if (fn === 'abs') return Math.abs(args[0] ?? 0);
                if (fn === 'min') return args.length ? Math.min(...args) : 0;
                if (fn === 'max') return args.length ? Math.max(...args) : 0;
                if (fn === 'round') return Math.round(args[0] ?? 0);
                if (fn === 'coalesce' || fn === 'ifnull') return args.find((a) => Number.isFinite(a)) ?? 0;
                return args[0] ?? 0;
            }
            return resolveVar(ident);
        }
        throw new Error(`Unexpected token at position ${pos}`);
    };

    try {
        const result = parseExpression();
        return { value: Number.isFinite(result) ? result : null, error: null };
    } catch (err) {
        return { value: null, error: err instanceof Error ? err.message : 'Formula error' };
    }
}

function parseTenorScore(val: unknown): number | null {
    if (typeof val !== 'string') return null;
    const m = val.trim().toUpperCase().match(/^(\d+(?:\.\d+)?)\s*(ON|TN|SN|D|W|M|Y)$/);
    if (!m) return null;
    const n = Number(m[1]);
    const unit = m[2];
    if (unit === 'ON' || unit === 'TN' || unit === 'SN' || unit === 'D') return n;
    if (unit === 'W') return n * 7;
    if (unit === 'M') return n * 30;
    if (unit === 'Y') return n * 365;
    return null;
}

function compareRowValues(
    aRow: { [key: string]: unknown },
    bRow: { [key: string]: unknown },
    rule: NormalizedSortRule,
    naturalSort = true
): number {
    const keyField = rule.sortKeyField || rule.id;
    const aRaw = aRow[keyField] !== undefined ? aRow[keyField] : aRow._id;
    const bRaw = bRow[keyField] !== undefined ? bRow[keyField] : bRow._id;

    const aNull = aRaw === null || aRaw === undefined || aRaw === '';
    const bNull = bRaw === null || bRaw === undefined || bRaw === '';
    if (aNull && bNull) return 0;
    if (aNull) return 1;
    if (bNull) return -1;

    const dir = rule.desc ? -1 : 1;

    if (rule.sortType === 'tenor') {
        const aScore = parseTenorScore(aRaw);
        const bScore = parseTenorScore(bRaw);
        if (aScore !== null && bScore !== null && aScore !== bScore) {
            return (aScore - bScore) * dir;
        }
    }

    const aNum = typeof aRaw === 'number' ? aRaw : Number(aRaw);
    const bNum = typeof bRaw === 'number' ? bRaw : Number(bRaw);
    if (Number.isFinite(aNum) && Number.isFinite(bNum)) {
        const left = rule.absoluteSort ? Math.abs(aNum) : aNum;
        const right = rule.absoluteSort ? Math.abs(bNum) : bNum;
        if (left !== right) return (left - right) * dir;
        if (aNum !== bNum) return (aNum - bNum) * dir;
        return 0;
    }

    const cmp = String(aRaw).localeCompare(String(bRaw), undefined, {
        numeric: naturalSort,
        sensitivity: 'base',
    });
    return cmp * dir;
}

function isPathExpanded(pathParts: string[], plan: LogicalPivotPlan): boolean {
    const target = pathParts.join('|||');
    if (plan.expandedAll) {
        return !plan.collapsedPaths.some((p) => p.join('|||') === target);
    }
    return plan.expandedPaths.some((p) => p.join('|||') === target);
}

interface HierarchyGroupNode {
    key: string;
    label: string;
    pathParts: string[];
    depth: number;
    field: string;
    ancestorSegments?: Array<{ field: string; label: string; value: unknown }>;
    rows: Array<{ [key: string]: unknown }>;
    children: HierarchyGroupNode[];
}

/**
 * The server's rule (REQ-DIM-005, core/physical/union_all.py): NULL and NaN always end a path; an
 * explicit list, even an empty one, replaces the default "" sentinel and never un-misses NULL.
 */
function isUnbalancedMissingValue(raw: unknown, unbalancedValues?: unknown[] | null): boolean {
    if (raw === null || raw === undefined || (typeof raw === 'number' && Number.isNaN(raw))) return true;
    if (!Array.isArray(unbalancedValues)) return raw === '';
    return unbalancedValues.some((entry) => (
        entry !== null && entry !== undefined && (entry === raw || String(entry) === String(raw))
    ));
}

function buildUnbalancedGroupTree(
    rows: Array<{ [key: string]: unknown }>,
    rowFields: string[],
    unbalancedValues?: unknown[] | null
): HierarchyGroupNode[] {
    if (rowFields.length === 0 || rows.length === 0) return [];

    interface TrieEntry {
        key: string;
        label: string;
        pathParts: string[];
        depth: number;
        field: string;
        ancestorSegments: Array<{ field: string; label: string; value: unknown }>;
        rows: Array<{ [key: string]: unknown }>;
        childMap: Map<string, TrieEntry>;
    }

    const fieldOrder = new Map(rowFields.map((field, index) => [field, index]));
    const rootMap = new Map<string, TrieEntry>();
    for (const row of rows) {
        const segments: TrieEntry['ancestorSegments'] = [];
        for (const field of rowFields) {
            const raw = row[field];
            if (!isUnbalancedMissingValue(raw, unbalancedValues)) {
                segments.push({ field, label: String(raw), value: raw });
            }
        }
        // Empty paths contribute to the grand total only.
        if (segments.length === 0) continue;

        let currentMap = rootMap;
        const pathParts: string[] = [];
        for (let depth = 0; depth < segments.length; depth += 1) {
            const seg = segments[depth];
            pathParts.push(seg.label);
            // The server groups by compacted values and takes MIN(field index) at each position.
            const segKey = seg.label;
            let entry = currentMap.get(segKey);
            if (!entry) {
                entry = {
                    key: pathParts.join('|||'),
                    label: seg.label,
                    pathParts: [...pathParts],
                    depth,
                    field: seg.field,
                    ancestorSegments: segments.slice(0, depth + 1),
                    rows: [],
                    childMap: new Map(),
                };
                currentMap.set(segKey, entry);
            } else {
                for (let i = 0; i <= depth; i++) {
                    if (fieldOrder.get(segments[i].field)! < fieldOrder.get(entry.ancestorSegments[i].field)!) {
                        entry.ancestorSegments[i] = segments[i];
                    }
                }
                entry.field = entry.ancestorSegments[depth].field;
            }
            entry.rows.push(row);
            currentMap = entry.childMap;
        }
    }

    const convertMap = (map: Map<string, TrieEntry>): HierarchyGroupNode[] =>
        Array.from(map.values()).map((entry) => ({
            key: entry.key,
            label: entry.label,
            pathParts: entry.pathParts,
            depth: entry.depth,
            field: entry.field,
            ancestorSegments: entry.ancestorSegments,
            rows: entry.rows,
            children: convertMap(entry.childMap),
        }));

    return convertMap(rootMap);
}

function buildGroupTreeLevel(
    rows: Array<{ [key: string]: unknown }>,
    rowFields: string[],
    depth: number,
    parentPath: string[]
): HierarchyGroupNode[] {
    if (depth >= rowFields.length || rows.length === 0) return [];
    const field = rowFields[depth];
    const buckets = new Map<string | null, Array<{ [key: string]: unknown }>>();
    for (const row of rows) {
        const raw = row[field];
        const label = raw == null ? null : String(raw);
        const list = buckets.get(label);
        if (list) {
            list.push(row);
        } else {
            buckets.set(label, [row]);
        }
    }

    const nodes: HierarchyGroupNode[] = [];
    for (const [rawLabel, groupRows] of buckets) {
        const label = rawLabel ?? 'null';
        const pathParts = [...parentPath, label];
        nodes.push({
            key: pathParts.join('|||'),
            label,
            pathParts,
            depth,
            field,
            rows: groupRows,
            children: [],
        });
    }
    return nodes;
}

function getMeasureSuffix(vc: NormalizedValConfig): string {
    if (vc.id && vc.id.trim()) return vc.id.trim();
    if (vc.agg === 'formula') return `${vc.field}_formula`;
    return `${vc.field}_${vc.agg}`;
}

/**
 * The names a formula can use, as on the server: a measure's identifier first, then its field and
 * aggregation, then its field. The first measure on a field answers to the field's name.
 */
function formulaNames(
    configs: readonly NormalizedValConfig[],
    values: readonly unknown[]
): { [key: string]: unknown } {
    const names: { [key: string]: unknown } = {};
    const add = (name: string, value: unknown) => {
        if (name && !Object.prototype.hasOwnProperty.call(names, name)) names[name] = value;
    };
    configs.forEach((vc, i) => add(getMeasureSuffix(vc), values[i]));
    configs.forEach((vc, i) => add(`${vc.field}_${vc.agg}`, values[i]));
    configs.forEach((vc, i) => add(vc.field, values[i]));
    return names;
}

function computeAggregatedRecord(
    groupRows: Array<{ [key: string]: unknown }>,
    plan: LogicalPivotPlan,
    colCombinations: string[],
    formulaErrors: { [key: string]: string }
): { [key: string]: unknown } {
    const out: { [key: string]: unknown } = {};
    const nonFormulaConfigs = plan.valConfigs.filter((vc) => vc.agg !== 'formula');
    const nonFormulaSuffixes = nonFormulaConfigs.map((vc) => getMeasureSuffix(vc));
    const nonFormulaCollectValues = nonFormulaConfigs.map((vc) => valConfigRequiresValues(vc));
    const formulaConfigs = plan.valConfigs.filter((vc) => vc.agg === 'formula' && vc.formula);

    if (plan.colFields.length === 0) {
        const cells = new Map<string, AggregatedCellMetrics>();
        for (let i = 0; i < nonFormulaConfigs.length; i += 1) {
            cells.set(nonFormulaSuffixes[i], createEmptyCellMetrics());
        }
        for (const row of groupRows) {
            for (let i = 0; i < nonFormulaConfigs.length; i += 1) {
                const cell = cells.get(nonFormulaSuffixes[i])!;
                accumulateCellMetrics(cell, row, nonFormulaConfigs[i], nonFormulaCollectValues[i]);
            }
        }
        const values = nonFormulaConfigs.map((vc, i) => finalizeCellMetric(cells.get(nonFormulaSuffixes[i]), vc));
        nonFormulaSuffixes.forEach((colId, i) => { out[colId] = values[i]; });
        const formulaContext = formulaConfigs.length > 0 ? formulaNames(nonFormulaConfigs, values) : {};
        for (const fc of formulaConfigs) {
            const colId = getMeasureSuffix(fc);
            const evaluated = evaluateSafeFormula(fc.formula || '', formulaContext);
            out[colId] = evaluated.value;
            if (evaluated.error) formulaErrors[colId] = evaluated.error;
        }
        return out;
    }

    // Pivot with column dimensions
    const colCells = new Map<string, AggregatedCellMetrics>();
    const rowTotalCells = new Map<string, AggregatedCellMetrics>();
    for (let i = 0; i < nonFormulaConfigs.length; i += 1) {
        rowTotalCells.set(`__RowTotal__${nonFormulaSuffixes[i]}`, createEmptyCellMetrics());
    }

    const singleColField = plan.colFields.length === 1 ? plan.colFields[0] : null;
    for (const row of groupRows) {
        let colPrefix: string;
        if (singleColField !== null) {
            const v = row[singleColField];
            colPrefix = v === null || v === undefined ? 'null' : String(v);
        } else {
            const parts: string[] = [];
            for (let i = 0; i < plan.colFields.length; i += 1) {
                const v = row[plan.colFields[i]];
                parts.push(v === null || v === undefined ? 'null' : String(v));
            }
            colPrefix = parts.join('_');
        }

        for (let i = 0; i < nonFormulaConfigs.length; i += 1) {
            const vc = nonFormulaConfigs[i];
            const suffix = nonFormulaSuffixes[i];
            const collectValues = nonFormulaCollectValues[i];
            const cellId = `${colPrefix}_${suffix}`;
            let cell = colCells.get(cellId);
            if (!cell) {
                cell = createEmptyCellMetrics();
                colCells.set(cellId, cell);
            }
            accumulateCellMetrics(cell, row, vc, collectValues);

            const totalCell = rowTotalCells.get(`__RowTotal__${suffix}`)!;
            accumulateCellMetrics(totalCell, row, vc, collectValues);
        }
    }

    for (const colPrefix of colCombinations) {
        const values = nonFormulaConfigs.map((vc, i) => (
            finalizeCellMetric(colCells.get(`${colPrefix}_${nonFormulaSuffixes[i]}`), vc)
        ));
        nonFormulaSuffixes.forEach((suffix, i) => { out[`${colPrefix}_${suffix}`] = values[i]; });
        const colFormulaContext = formulaConfigs.length > 0 ? formulaNames(nonFormulaConfigs, values) : {};
        for (const fc of formulaConfigs) {
            if (fc.formulaScope === 'columns') continue;
            const suffix = getMeasureSuffix(fc);
            const cellId = `${colPrefix}_${suffix}`;
            const evaluated = evaluateSafeFormula(fc.formula || '', colFormulaContext);
            out[cellId] = evaluated.value;
            if (evaluated.error) formulaErrors[cellId] = evaluated.error;
        }
    }

    // Column-scope formulas (e.g. [North] - [South] or [North_sales_sum] - [South_sales_sum])
    for (const fc of formulaConfigs) {
        if (fc.formulaScope !== 'columns') continue;
        const baseVc = nonFormulaConfigs[0];
        if (!baseVc) continue;
        const colScopeContext: { [key: string]: unknown } = { ...out };
        for (const colPrefix of colCombinations) {
            colScopeContext[colPrefix] = out[`${colPrefix}_${getMeasureSuffix(baseVc)}`];
        }
        const suffix = getMeasureSuffix(fc);
        const evaluated = evaluateSafeFormula(fc.formula || '', colScopeContext);
        out[suffix] = evaluated.value;
        if (evaluated.error) formulaErrors[suffix] = evaluated.error;
    }

    if (plan.showRowTotals) {
        const values = nonFormulaConfigs.map((vc, i) => (
            finalizeCellMetric(rowTotalCells.get(`__RowTotal__${nonFormulaSuffixes[i]}`), vc)
        ));
        nonFormulaSuffixes.forEach((suffix, i) => {
            out[`__RowTotal__${suffix}`] = values[i];
            out[`__RowTotal____${suffix}`] = values[i];
        });
        const totalFormulaContext = formulaConfigs.length > 0 ? formulaNames(nonFormulaConfigs, values) : {};
        for (const fc of formulaConfigs) {
            if (fc.formulaScope === 'columns') continue;
            const suffix = getMeasureSuffix(fc);
            const totalId = `__RowTotal__${suffix}`;
            const evaluated = evaluateSafeFormula(fc.formula || '', totalFormulaContext);
            out[totalId] = evaluated.value;
            out[`__RowTotal____${suffix}`] = evaluated.value;
            if (evaluated.error) formulaErrors[totalId] = evaluated.error;
        }
    }

    return out;
}

/** The plan to aggregate with: percentages divide by the totals, so compute those even when hidden. */
function withWindowTotals(plan: LogicalPivotPlan): LogicalPivotPlan {
    return hasWindowFunctions(plan) && !plan.showRowTotals ? { ...plan, showRowTotals: true } : plan;
}

function hasWindowFunctions(plan: LogicalPivotPlan): boolean {
    return plan.valConfigs.some((vc) => typeof vc.windowFn === 'string' && Boolean(vc.windowFn.trim()));
}

const SIBLING_WINDOWS = new Set(['rank', 'dense_rank', 'cumulative', 'running_avg', 'moving_avg']);

/** Rows under the same parent, in display order. */
function siblingGroups(rows: Array<{ [key: string]: unknown }>): Array<Array<{ [key: string]: unknown }>> {
    const groups = new Map<string, Array<{ [key: string]: unknown }>>();
    for (const row of rows) {
        const path = Array.isArray(row._pivotPath) ? row._pivotPath : String(row._path ?? '').split('|||');
        const key = JSON.stringify([path.length, path.slice(0, -1).map((part) => (part == null ? null : String(part)))]);
        const group = groups.get(key);
        if (group) group.push(row);
        else groups.set(key, [row]);
    }
    return [...groups.values()];
}

/** The same definitions as the core: ranks put the largest first, running figures follow the display order. */
function applySiblingWindow(rows: Array<{ [key: string]: unknown }>, key: string, fn: string): void {
    const values = rows.map((row) => {
        const value = row[key];
        return value === null || value === undefined || !Number.isFinite(Number(value)) ? null : Number(value);
    });
    if (fn === 'rank' || fn === 'dense_rank') {
        const ordered = values.filter((value): value is number => value !== null).sort((a, b) => b - a);
        const ranks = new Map<number, number>();
        ordered.forEach((value, i) => { if (!ranks.has(value)) ranks.set(value, fn === 'rank' ? i + 1 : ranks.size + 1); });
        rows.forEach((row, i) => { row[key] = values[i] === null ? null : ranks.get(values[i] as number); });
        return;
    }
    let sum = 0;
    let count = 0;
    rows.forEach((row, i) => {
        const value = values[i];
        if (value !== null) {
            sum += value;
            count += 1;
        }
        row[key] = count === 0 ? null : (fn === 'cumulative' ? sum : sum / count);
    });
}

/** `totals` holds the grand total's values, which the percentages need when its row is hidden. */
function applyWindowFunctions(
    rows: Array<{ [key: string]: unknown }>,
    grandTotalRow: { [key: string]: unknown } | null,
    totals: { [key: string]: unknown } | null,
    plan: LogicalPivotPlan,
    colCombinations: string[]
): void {
    const windowConfigs = plan.valConfigs.filter((vc) => typeof vc.windowFn === 'string' && vc.windowFn.trim());
    if (windowConfigs.length === 0) return;

    const allTargetRows = grandTotalRow ? [...rows, grandTotalRow] : rows;
    // The rows change below, so the divisors come from a copy.
    const divisors = { ...(totals ?? grandTotalRow ?? {}) };
    const divisor = (value: unknown): number => (value === null || value === undefined ? NaN : Number(value));
    const share = (value: unknown, by: number): number | null => {
        if (value === null || value === undefined || !Number.isFinite(Number(value))) return null;
        return Number.isFinite(by) && by !== 0 ? Number(value) / by : 0;
    };

    for (const vc of windowConfigs) {
        const rawFn = (vc.windowFn || '').trim().toLowerCase();
        const fn = rawFn === 'percent_of_total' ? 'percent_of_grand_total' : rawFn;
        const suffix = getMeasureSuffix(vc);

        if (SIBLING_WINDOWS.has(fn)) {
            const keys = plan.colFields.length === 0
                ? [suffix]
                : [...colCombinations.map((colPrefix) => `${colPrefix}_${suffix}`), `__RowTotal__${suffix}`];
            for (const group of [...siblingGroups(rows), ...(grandTotalRow ? [[grandTotalRow]] : [])]) {
                for (const key of keys) applySiblingWindow(group, key, fn);
                if (plan.colFields.length > 0) {
                    for (const row of group) row[`__RowTotal____${suffix}`] = row[`__RowTotal__${suffix}`];
                }
            }
            continue;
        }

        if (plan.colFields.length === 0) {
            if (fn === 'percent_of_col' || fn === 'percent_of_grand_total') {
                for (const row of allTargetRows) row[suffix] = share(row[suffix], divisor(divisors[suffix]));
            }
            continue;
        }

        const totalColKey = `__RowTotal__${suffix}`;
        const grandTotalDenom = divisor(divisors[totalColKey]);

        for (const row of allTargetRows) {
            const rowDenom = divisor(row[totalColKey]);
            for (const colPrefix of colCombinations) {
                const cellKey = `${colPrefix}_${suffix}`;
                if (fn === 'percent_of_row') row[cellKey] = share(row[cellKey], rowDenom);
                else if (fn === 'percent_of_col') row[cellKey] = share(row[cellKey], divisor(divisors[cellKey]));
                else if (fn === 'percent_of_grand_total') row[cellKey] = share(row[cellKey], grandTotalDenom);
            }
            if (fn === 'percent_of_row' || fn === 'percent_of_col' || fn === 'percent_of_grand_total') {
                const total = share(row[totalColKey], fn === 'percent_of_row' ? rowDenom : grandTotalDenom);
                row[totalColKey] = total;
                row[`__RowTotal____${suffix}`] = total;
            }
        }
    }

    if (plan.colFields.length > 0 && !plan.showRowTotals) {
        for (const row of allTargetRows) {
            for (const vc of plan.valConfigs) {
                delete row[`__RowTotal__${getMeasureSuffix(vc)}`];
                delete row[`__RowTotal____${getMeasureSuffix(vc)}`];
            }
        }
    }
}

function buildPivotVisibleRows(
    executed: ClientExecutedDataset,
    plan: LogicalPivotPlan,
    formulaErrors: { [key: string]: string }
): { rows: Array<{ [key: string]: unknown }>; grandTotalRow: { [key: string]: unknown } | null } {
    const colCombinations = executed.colCombinations;
    const metricPlan = withWindowTotals(plan);
    const lazyBalancedGrouping = !plan.groupAllowUnbalanced;
    const expandedPathSet = !plan.expandedAll
        ? new Set(plan.expandedPaths.map((p) => p.join('|||')))
        : null;
    const collapsedPathSet = plan.expandedAll
        ? new Set(plan.collapsedPaths.map((p) => p.join('|||')))
        : null;
    const isNodeExpanded = (pathKey: string): boolean => (
        plan.expandedAll
            ? !(collapsedPathSet && collapsedPathSet.has(pathKey))
            : Boolean(expandedPathSet && expandedPathSet.has(pathKey))
    );
    const rootNodes = lazyBalancedGrouping
        ? buildGroupTreeLevel(executed.filteredRows, plan.rowFields, 0, [])
        : buildUnbalancedGroupTree(executed.filteredRows, plan.rowFields, plan.unbalancedValues);

    const materializeNodeRecord = (node: HierarchyGroupNode, isSubtotal = false): { [key: string]: unknown } => {
        const metrics = computeAggregatedRecord(node.rows, metricPlan, colCombinations, formulaErrors);
        const hasChildren = lazyBalancedGrouping
            ? (node.depth + 1 < plan.rowFields.length && node.rows.length > 0)
            : node.children.length > 0;
        const tabularForceExpand = plan.layoutMode === 'tabular';
        const pathFields = node.ancestorSegments?.map(segment => segment.field) ?? plan.rowFields.slice(0, node.depth + 1);
        const rawPath = node.ancestorSegments?.map(segment => segment.value)
            ?? pathFields.map(field => node.rows[0]?.[field] ?? null);
        const id = gridPathKey(rawPath.map(value => value == null ? null : String(value)));
        const expanded = hasChildren && (tabularForceExpand || isNodeExpanded(id));
        const rowObj: { [key: string]: unknown } = {
            ...metrics,
            _id: isSubtotal ? `${node.label} Total` : node.label,
            _path: isSubtotal ? `${node.key}|||__subtotal__` : node.key,
            _pathFields: pathFields,
            _pivotPath: rawPath,
            depth: node.depth,
            _has_children: (isSubtotal || tabularForceExpand) ? false : hasChildren,
            _is_expanded: (isSubtotal || tabularForceExpand) ? false : expanded,
        };
        if (plan.includeSourceRows && !isSubtotal && !hasChildren && node.rows.length === 1) rowObj._sourceRow = { ...node.rows[0] };
        if (node.ancestorSegments && node.ancestorSegments.length > 0) {
            for (const seg of node.ancestorSegments) {
                rowObj[seg.field] = seg.label;
            }
        } else {
            for (let i = 0; i <= node.depth && i < plan.rowFields.length; i += 1) {
                rowObj[plan.rowFields[i]] = node.pathParts[i];
            }
        }
        if (isSubtotal) {
            rowObj._isTotal = true;
            rowObj.__isSubtotal__ = true;
            if (plan.layoutMode === 'tabular') {
                rowObj._isTabularSubtotal = true;
            }
            rowObj[node.field] = `${node.label} Total`;
        }
        return rowObj;
    };

    const sortNodeList = (nodes: HierarchyGroupNode[], recordsMap: Map<HierarchyGroupNode, { [key: string]: unknown }>) => {
        nodes.sort((a, b) => {
            const aRec = recordsMap.get(a)!;
            const bRec = recordsMap.get(b)!;
            for (const rule of plan.sorting) {
                const cmp = compareRowValues(aRec, bRec, rule, plan.sortOptions.naturalSort);
                if (cmp !== 0) return cmp;
            }
            return String(a.label).localeCompare(String(b.label), undefined, {
                numeric: plan.sortOptions.naturalSort,
                sensitivity: 'base',
            });
        });
    };

    const visibleRows: Array<{ [key: string]: unknown }> = [];
    const walkNodes = (nodes: HierarchyGroupNode[]) => {
        const recordMap = new Map<HierarchyGroupNode, { [key: string]: unknown }>();
        for (const node of nodes) {
            recordMap.set(node, materializeNodeRecord(node, false));
        }
        sortNodeList(nodes, recordMap);

        for (const node of nodes) {
            const rec = recordMap.get(node)!;
            const nodeHasChildren = lazyBalancedGrouping
                ? (node.depth + 1 < plan.rowFields.length && node.rows.length > 0)
                : node.children.length > 0;
            const expanded = Boolean(rec._is_expanded);
            const childrenToWalk = nodeHasChildren && (expanded || plan.layoutMode === 'tabular')
                ? (
                    lazyBalancedGrouping && node.children.length === 0
                        ? buildGroupTreeLevel(node.rows, plan.rowFields, node.depth + 1, node.pathParts)
                        : node.children
                )
                : [];

            if (plan.layoutMode === 'tabular') {
                if (nodeHasChildren) {
                    walkNodes(childrenToWalk);
                    if (plan.showSubtotalFooters) {
                        visibleRows.push(materializeNodeRecord(node, true));
                    }
                } else {
                    visibleRows.push(rec);
                }
            } else {
                // Hierarchy and outline are pre-order views: the expandable group row
                // already carries the aggregate subtotal (matching Python hierarchy_rows.py).
                visibleRows.push(rec);
                if (nodeHasChildren && expanded) {
                    walkNodes(childrenToWalk);
                }
            }
        }
    };

    if (plan.rowFields.length === 0) {
        if (executed.filteredRows.length > 0) {
            const singleMetrics = computeAggregatedRecord(executed.filteredRows, metricPlan, colCombinations, formulaErrors);
            visibleRows.push({
                ...singleMetrics,
                _id: 'All',
                _path: 'All',
                depth: 0,
                _has_children: false,
                _is_expanded: false,
            });
        }
    } else {
        walkNodes(rootNodes);
    }

    let grandTotalRow: { [key: string]: unknown } | null = null;
    const grandMetrics = (plan.includeGrandTotal || hasWindowFunctions(plan)) && executed.filteredRows.length > 0
        ? computeAggregatedRecord(executed.filteredRows, metricPlan, colCombinations, formulaErrors)
        : null;
    if (plan.includeGrandTotal && grandMetrics) {
        grandTotalRow = {
            ...grandMetrics,
            _id: 'Grand Total',
            _path: '__grand_total__',
            depth: 0,
            _isTotal: true,
            __isGrandTotal__: true,
            _has_children: false,
            _is_expanded: false,
        };
        if (plan.rowFields.length > 0) {
            grandTotalRow[plan.rowFields[0]] = 'Grand Total';
        }
    }

    applyWindowFunctions(visibleRows, grandTotalRow, grandMetrics, plan, colCombinations);

    return { rows: visibleRows, grandTotalRow };
}

/** One group of a pivot at any depth, with the values that the grid shows for it. */
export interface ClientPivotGroup {
    /** The grid's display path. */
    readonly path: string;
    readonly label: string;
    readonly depth: number;
    /** The source values that lead to the group. */
    readonly members: readonly unknown[];
    /** The row fields up to this group, with the text the grid shows. */
    readonly labels: { readonly [field: string]: string };
    readonly values: { readonly [columnId: string]: unknown };
}

/** Every group of a pivot, expanded or not, and its grand total: the grid's figures for live updates. */
export function computePivotGroups(
    rows: Array<{ [key: string]: unknown }>,
    plan: LogicalPivotPlan,
    colCombinations: string[]
): { groups: ClientPivotGroup[]; grandTotal: { [key: string]: unknown } } {
    const metricPlan = withWindowTotals(plan);
    const groups: ClientPivotGroup[] = [];
    const records: Array<{ [key: string]: unknown }> = [];
    const visit = (nodes: HierarchyGroupNode[]) => {
        for (const node of nodes) {
            const segments = node.ancestorSegments;
            const fields = segments?.map((segment) => segment.field) ?? plan.rowFields.slice(0, node.depth + 1);
            const values = computeAggregatedRecord(node.rows, metricPlan, colCombinations, {});
            records.push(values);
            groups.push({
                path: node.key,
                label: node.label,
                depth: node.depth,
                members: segments?.map((segment) => segment.value) ?? fields.map((field) => node.rows[0]?.[field] ?? null),
                labels: Object.fromEntries(fields.map((field, i) => [field, node.pathParts[i]])),
                values,
            });
            visit(plan.groupAllowUnbalanced
                ? node.children
                : buildGroupTreeLevel(node.rows, plan.rowFields, node.depth + 1, node.pathParts));
        }
    };
    visit(plan.groupAllowUnbalanced
        ? buildUnbalancedGroupTree(rows, plan.rowFields, plan.unbalancedValues)
        : buildGroupTreeLevel(rows, plan.rowFields, 0, []));
    const grandTotal = computeAggregatedRecord(rows, metricPlan, colCombinations, {});
    applyWindowFunctions(records, grandTotal, null, plan, colCombinations);
    return { groups, grandTotal };
}

function resolveTreeSortRules(
    plan: LogicalPivotPlan,
    tc: { [key: string]: unknown }
): NormalizedSortRule[] {
    if (plan.sorting && plan.sorting.length > 0) {
        return plan.sorting;
    }
    const rawSortBy = typeof tc.sortBy === 'string' && tc.sortBy.trim()
        ? tc.sortBy.trim()
        : (typeof tc.sort_by === 'string' && tc.sort_by.trim() ? tc.sort_by.trim() : '');
    if (!rawSortBy) return [];
    const matchedVc = plan.valConfigs.find((vc) => (
        vc.id === rawSortBy || getMeasureSuffix(vc) === rawSortBy
    )) ?? plan.valConfigs.find((vc) => `${vc.field}_${vc.agg}` === rawSortBy || vc.field === rawSortBy);
    const resolvedId = matchedVc ? getMeasureSuffix(matchedVc) : rawSortBy;
    const rawDir = typeof tc.sortDir === 'string'
        ? tc.sortDir
        : (typeof tc.sort_dir === 'string' ? tc.sort_dir : 'asc');
    return [{
        id: resolvedId,
        desc: rawDir.trim().toLowerCase() === 'desc',
        absoluteSort: Boolean(tc.absoluteSort ?? tc.absolute_sort),
        sortType: typeof tc.sortType === 'string' ? tc.sortType : undefined,
        sortKeyField: typeof tc.sortKeyField === 'string' ? tc.sortKeyField : undefined,
    }];
}

function buildTreeVisibleRows(
    executed: ClientExecutedDataset,
    plan: LogicalPivotPlan,
    formulaErrors: { [key: string]: string }
): { rows: Array<{ [key: string]: unknown }>; grandTotalRow: { [key: string]: unknown } | null } {
    const metricPlan = withWindowTotals(plan);
    const tc = plan.treeConfig || {};
    const effectiveTreeSorting = resolveTreeSortRules(plan, tc);
    const rawSourceType = typeof tc.sourceType === 'string' ? tc.sourceType.toLowerCase() : '';
    const mode = typeof tc.mode === 'string' ? tc.mode.toLowerCase() : (rawSourceType || 'adjacency');
    const showGrandTotal = Boolean(
        tc.showGrandTotal === true
        || tc.show_grand_total === true
        || plan.showGrandTotal === true
    );
    if (mode === 'path' && Array.isArray(tc.pathFields) && tc.pathFields.length > 0) {
        const clonedPlan: LogicalPivotPlan = {
            ...plan,
            rowFields: tc.pathFields.map((f) => String(f)),
            sorting: effectiveTreeSorting,
            groupAllowUnbalanced: tc.groupAllowUnbalanced !== undefined
                ? Boolean(tc.groupAllowUnbalanced)
                : Boolean(plan.groupAllowUnbalanced ?? true),
            includeGrandTotal: showGrandTotal || Boolean(plan.includeGrandTotal),
        };
        return buildPivotVisibleRows(executed, clonedPlan, formulaErrors);
    }

    if (mode === 'path' && typeof tc.pathField === 'string' && tc.pathField) {
        const pathField = tc.pathField;
        const sep = typeof tc.pathSeparator === 'string' && tc.pathSeparator ? tc.pathSeparator : '|||';
        const labelField = typeof tc.labelField === 'string' && tc.labelField ? tc.labelField : '';

        interface PathNodeEntry {
            pathParts: string[];
            pathKey: string;
            parentKey: string;
            label: string;
            sourceRow: { [key: string]: unknown } | null;
            childKeys: string[];
        }
        const nodeMap = new Map<string, PathNodeEntry>();
        const rootKeys: string[] = [];

        const ensureNode = (parts: string[]): PathNodeEntry => {
            const pathKey = parts.join('|||');
            const existing = nodeMap.get(pathKey);
            if (existing) return existing;
            const parentParts = parts.slice(0, -1);
            const parentKey = parentParts.length > 0 ? parentParts.join('|||') : '__ROOT__';
            const entry: PathNodeEntry = {
                pathParts: parts,
                pathKey,
                parentKey,
                label: parts[parts.length - 1],
                sourceRow: null,
                childKeys: [],
            };
            nodeMap.set(pathKey, entry);
            if (parentParts.length === 0) {
                rootKeys.push(pathKey);
            } else {
                const parentEntry = ensureNode(parentParts);
                if (!parentEntry.childKeys.includes(pathKey)) {
                    parentEntry.childKeys.push(pathKey);
                }
            }
            return entry;
        };

        for (const row of executed.filteredRows) {
            const rawPath = row[pathField];
            if (rawPath === null || rawPath === undefined) continue;
            const parts = Array.isArray(rawPath)
                ? rawPath.map((p) => String(p ?? '').trim()).filter(Boolean)
                : String(rawPath).split(sep).map((p) => p.trim()).filter(Boolean);
            if (parts.length === 0) continue;
            const entry = ensureNode(parts);
            entry.sourceRow = row;
            if (labelField && row[labelField] !== null && row[labelField] !== undefined) {
                entry.label = String(row[labelField]);
            }
        }

        const collectRowsForPathNode = (entry: PathNodeEntry): Array<{ [key: string]: unknown }> => {
            if (entry.sourceRow) return [entry.sourceRow];
            let acc: Array<{ [key: string]: unknown }> = [];
            for (const childKey of entry.childKeys) {
                const childEntry = nodeMap.get(childKey);
                if (childEntry) acc = acc.concat(collectRowsForPathNode(childEntry));
            }
            return acc;
        };

        const aggregateTreeFallbackFields = (rowsList: Array<{ [key: string]: unknown }>): { [key: string]: unknown } => {
            const out: { [key: string]: unknown } = {};
            if ((plan.valConfigs || []).length > 0 || rowsList.length === 0) return out;
            const valueFields: string[] = Array.isArray(tc.valueFields) && tc.valueFields.length > 0
                ? tc.valueFields.map((f) => String(f))
                : Object.keys(rowsList[0] || {}).filter((k) => {
                    if (k === pathField || k === labelField || k.startsWith('_') || k === 'depth') return false;
                    return rowsList.some((r) => typeof r[k] === 'number' && Number.isFinite(r[k]));
                });
            for (const vf of valueFields) {
                let sum = 0;
                let hasNum = false;
                for (const r of rowsList) {
                    const v = r[vf];
                    if (typeof v === 'number' && Number.isFinite(v)) {
                        sum += v;
                        hasNum = true;
                    }
                }
                if (hasNum) out[vf] = sum;
            }
            return out;
        };

        const visibleRows: Array<{ [key: string]: unknown }> = [];
        const walkPathTree = (keys: string[], depth: number) => {
            const entries = keys
                .map((k) => nodeMap.get(k))
                .filter((e): e is PathNodeEntry => Boolean(e))
                .map((entry) => {
                    const hasChildren = entry.childKeys.length > 0;
                    const expanded = hasChildren && isPathExpanded(entry.pathParts, plan);
                    const targetRows = collectRowsForPathNode(entry);
                    const fallbackMetrics = !entry.sourceRow ? aggregateTreeFallbackFields(targetRows) : {};
                    const metrics = computeAggregatedRecord(targetRows, metricPlan, executed.colCombinations, formulaErrors);
                    const rec: { [key: string]: unknown } = {
                        ...fallbackMetrics,
                        ...(entry.sourceRow || {}),
                        ...metrics,
                        _id: entry.label,
                        hierarchy: entry.label,
                        ...(hasChildren ? { subRows: [{}] } : {}),
                        _path: entry.pathKey,
                        depth,
                        _has_children: hasChildren,
                        _is_expanded: expanded,
                    };
                    return { entry, hasChildren, expanded, rec };
                });

            if (effectiveTreeSorting.length > 0) {
                entries.sort((a, b) => {
                    for (const rule of effectiveTreeSorting) {
                        const cmp = compareRowValues(a.rec, b.rec, rule, plan.sortOptions.naturalSort);
                        if (cmp !== 0) return cmp;
                    }
                    return a.entry.label.localeCompare(b.entry.label, undefined, {
                        numeric: plan.sortOptions.naturalSort,
                        sensitivity: 'base',
                    });
                });
            }

            for (const item of entries) {
                visibleRows.push(item.rec);
                if (item.hasChildren && item.expanded) {
                    walkPathTree(item.entry.childKeys, depth + 1);
                }
            }
        };

        walkPathTree(rootKeys, 0);

        let grandTotalRow: { [key: string]: unknown } | null = null;
        let grandMetrics: { [key: string]: unknown } | null = null;
        if ((showGrandTotal || hasWindowFunctions(plan)) && rootKeys.length > 0) {
            const rootRows: Array<{ [key: string]: unknown }> = [];
            for (const rk of rootKeys) {
                const entry = nodeMap.get(rk);
                if (entry) rootRows.push(...collectRowsForPathNode(entry));
            }
            if (rootRows.length > 0) {
                grandMetrics = computeAggregatedRecord(rootRows, metricPlan, executed.colCombinations, formulaErrors);
                if (showGrandTotal) grandTotalRow = {
                    ...aggregateTreeFallbackFields(rootRows),
                    ...grandMetrics,
                    _id: 'Grand Total',
                    hierarchy: 'Grand Total',
                    _path: '__grand_total__',
                    depth: 0,
                    _isTotal: true,
                    __isGrandTotal__: true,
                    _has_children: false,
                    _is_expanded: false,
                };
            }
        }
        applyWindowFunctions(visibleRows, grandTotalRow, grandMetrics, plan, executed.colCombinations);
        return { rows: visibleRows, grandTotalRow };
    }

    const idField = typeof tc.idField === 'string' && tc.idField ? tc.idField : 'id';
    const parentIdField = typeof tc.parentIdField === 'string' && tc.parentIdField ? tc.parentIdField : 'parent_id';
    const labelField = typeof tc.labelField === 'string' && tc.labelField ? tc.labelField : idField;

    const childrenByParent = new Map<string, Array<{ [key: string]: unknown }>>();
    const byId = new Map<string, { [key: string]: unknown }>();

    for (const row of executed.filteredRows) {
        const idVal = row[idField];
        if (idVal === null || idVal === undefined) continue;
        byId.set(String(idVal), row);
    }

    for (const row of executed.filteredRows) {
        const idVal = row[idField];
        if (idVal === null || idVal === undefined) continue;
        const parentVal = row[parentIdField];
        const parentKey = parentVal === null || parentVal === undefined || !byId.has(String(parentVal))
            ? '__ROOT__'
            : String(parentVal);
        const list = childrenByParent.get(parentKey);
        if (list) list.push(row);
        else childrenByParent.set(parentKey, [row]);
    }

    const collectSubtreeRows = (nodeRow: { [key: string]: unknown }): Array<{ [key: string]: unknown }> => {
        const idKey = String(nodeRow[idField]);
        const kids = childrenByParent.get(idKey) || [];
        let acc = [nodeRow];
        for (const kid of kids) {
            acc = acc.concat(collectSubtreeRows(kid));
        }
        return acc;
    };

    const visibleRows: Array<{ [key: string]: unknown }> = [];
    const walkAdjacency = (parentKey: string, parentPath: string[], depth: number) => {
        const kids = childrenByParent.get(parentKey) || [];
        const entries = kids.map((row) => {
            const idStr = String(row[idField]);
            const labelStr = String(row[labelField] ?? idStr);
            const pathParts = [...parentPath, idStr];
            const pathKey = pathParts.join('|||');
            const childRows = childrenByParent.get(idStr) || [];
            const hasChildren = childRows.length > 0;
            const expanded = hasChildren && isPathExpanded(pathParts, plan);
            const subtreeRows = collectSubtreeRows(row);
            const metrics = computeAggregatedRecord(subtreeRows, metricPlan, executed.colCombinations, formulaErrors);
            const rec: { [key: string]: unknown } = {
                ...row,
                ...metrics,
                _id: labelStr,
                hierarchy: labelStr,
                ...(hasChildren ? { subRows: [{}] } : {}),
                _path: pathKey,
                depth,
                _has_children: hasChildren,
                _is_expanded: expanded,
            };
            return { idStr, labelStr, pathParts, hasChildren, expanded, rec };
        });

        if (effectiveTreeSorting.length > 0) {
            entries.sort((a, b) => {
                for (const rule of effectiveTreeSorting) {
                    const cmp = compareRowValues(a.rec, b.rec, rule, plan.sortOptions.naturalSort);
                    if (cmp !== 0) return cmp;
                }
                return a.labelStr.localeCompare(b.labelStr, undefined, {
                    numeric: plan.sortOptions.naturalSort,
                    sensitivity: 'base',
                });
            });
        }

        for (const entry of entries) {
            visibleRows.push(entry.rec);
            if (entry.hasChildren && entry.expanded) {
                walkAdjacency(entry.idStr, entry.pathParts, depth + 1);
            }
        }
    };

    walkAdjacency('__ROOT__', [], 0);

    let grandTotalRow: { [key: string]: unknown } | null = null;
    let grandMetrics: { [key: string]: unknown } | null = null;
    if (showGrandTotal || hasWindowFunctions(plan)) {
        const rootKids = childrenByParent.get('__ROOT__') || [];
        const allRootRows: Array<{ [key: string]: unknown }> = [];
        for (const rootKid of rootKids) {
            allRootRows.push(...collectSubtreeRows(rootKid));
        }
        if (allRootRows.length > 0) {
            grandMetrics = computeAggregatedRecord(allRootRows, metricPlan, executed.colCombinations, formulaErrors);
            if (showGrandTotal) grandTotalRow = {
                ...grandMetrics,
                _id: 'Grand Total',
                hierarchy: 'Grand Total',
                _path: '__grand_total__',
                depth: 0,
                _isTotal: true,
                __isGrandTotal__: true,
                _has_children: false,
                _is_expanded: false,
            };
        }
    }

    applyWindowFunctions(visibleRows, grandTotalRow, grandMetrics, plan, executed.colCombinations);
    return { rows: visibleRows, grandTotalRow };
}

function buildReportVisibleRows(
    executed: ClientExecutedDataset,
    plan: LogicalPivotPlan,
    formulaErrors: { [key: string]: string }
): { rows: Array<{ [key: string]: unknown }>; grandTotalRow: { [key: string]: unknown } | null } {
    const reportDef = plan.reportDef || {};
    const rootLevel = (reportDef.root && typeof reportDef.root === 'object')
        ? (reportDef.root as { [key: string]: unknown })
        : (Array.isArray(reportDef.levels) && reportDef.levels[0] && typeof reportDef.levels[0] === 'object'
            ? (reportDef.levels[0] as { [key: string]: unknown })
            : reportDef);
    const field = typeof rootLevel.field === 'string' && rootLevel.field.trim()
        ? rootLevel.field.trim()
        : (plan.rowFields[0] || '');

    if (!field) {
        return buildPivotVisibleRows(executed, plan, formulaErrors);
    }

    const baseResult = buildPivotVisibleRows(executed, { ...plan, rowFields: [field] }, formulaErrors);
    const topN = Number.isFinite(Number(rootLevel.topN)) ? Math.max(1, Number(rootLevel.topN)) : null;
    const rows = topN ? baseResult.rows.slice(0, topN) : baseResult.rows;
    const formatObj = (rootLevel.format && typeof rootLevel.format === 'object')
        ? (rootLevel.format as { [key: string]: unknown })
        : null;
    const labelPrefix = typeof rootLevel.labelPrefix === 'string'
        ? rootLevel.labelPrefix
        : (formatObj && typeof formatObj.labelPrefix === 'string' ? formatObj.labelPrefix : '');

    for (const row of rows) {
        const rawLabel = String(row._id ?? '');
        row._reportDisplayLabel = labelPrefix ? `${labelPrefix}${rawLabel}` : rawLabel;
        if (formatObj) {
            row._reportFormat = formatObj;
        }
    }

    if (Boolean(rootLevel.includeOther ?? rootLevel.include_other) && topN && baseResult.rows.length > topN) {
        const otherRows = baseResult.rows.slice(topN);
        const otherRecord: { [key: string]: unknown } = {
            _id: 'Other',
            hierarchy: 'Other',
            _reportDisplayLabel: 'Other',
            _path: '__other__',
            depth: 0,
            _has_children: false,
            _is_expanded: false,
            __isOther__: true,
        };
        for (const r of otherRows) {
            for (const [k, v] of Object.entries(r)) {
                if (k.startsWith('_') || k === field || k === 'hierarchy') continue;
                if (typeof v === 'number' && Number.isFinite(v)) {
                    otherRecord[k] = (typeof otherRecord[k] === 'number' ? Number(otherRecord[k]) : 0) + v;
                }
            }
        }
        rows.push(otherRecord);
    }
    return { rows, grandTotalRow: baseResult.grandTotalRow };
}

function buildFlatTableVisibleRows(
    executed: ClientExecutedDataset,
    plan: LogicalPivotPlan
): { rows: Array<{ [key: string]: unknown }>; grandTotalRow: { [key: string]: unknown } | null } {
    const sorted = executed.filteredRows.slice();
    if (plan.sorting.length > 0) {
        sorted.sort((a, b) => {
            for (const rule of plan.sorting) {
                const cmp = compareRowValues(a, b, rule, plan.sortOptions.naturalSort);
                if (cmp !== 0) return cmp;
            }
            return 0;
        });
    }
    const rows = sorted.map((row, idx) => ({
        ...row,
        ...(plan.includeSourceRows ? { _sourceRow: { ...row } } : {}),
        _id: String(row[plan.rowFields[0] || 'id'] ?? `row_${idx + 1}`),
        _path: `row_${idx + 1}`,
        depth: 0,
        _has_children: false,
        _is_expanded: false,
    }));
    return { rows, grandTotalRow: null };
}

function expandRowsMeasurePlacement(
    rows: Array<{ [key: string]: unknown }>,
    grandTotalRow: { [key: string]: unknown } | null,
    plan: LogicalPivotPlan,
    colCombinations: string[]
): { rows: Array<{ [key: string]: unknown }>; grandTotalRow: { [key: string]: unknown } | null } {
    if (plan.measureAxis.placement !== 'rows' || plan.valConfigs.length === 0) {
        return { rows, grandTotalRow };
    }
    const measureColId = plan.measureAxis.measureColId || '__measure_label__';
    const valueColId = plan.measureAxis.valueColId || '__measure_value__';

    const expandOneRow = (sourceRow: { [key: string]: unknown }): Array<{ [key: string]: unknown }> =>
        plan.valConfigs.map((vc) => {
            const suffix = getMeasureSuffix(vc);
            const clone: { [key: string]: unknown } = {
                ...sourceRow,
                _path: `${sourceRow._path}|||__measure__${vc.id}`,
                _measureId: suffix,
                [measureColId]: vc.label || vc.field,
            };
            if (plan.colFields.length === 0) {
                clone[valueColId] = sourceRow[suffix];
            } else {
                for (const colPrefix of colCombinations) {
                    clone[colPrefix] = sourceRow[`${colPrefix}_${suffix}`];
                }
                if (plan.showRowTotals) {
                    clone.__RowTotal__ = sourceRow[`__RowTotal__${suffix}`];
                }
            }
            return clone;
        });

    const expandedRows: Array<{ [key: string]: unknown }> = [];
    for (const r of rows) {
        expandedRows.push(...expandOneRow(r));
    }
    const expandedGrand = grandTotalRow ? expandOneRow(grandTotalRow)[0] || grandTotalRow : null;
    return { rows: expandedRows, grandTotalRow: expandedGrand };
}

function formatColHeader(colId: string): string {
    if (colId.startsWith('__RowTotal__')) {
        const measure = colId.replace('__RowTotal__', '');
        return `Total ${measure.replace(/_/g, ' ').replace(/\b\w/g, (m) => m.toUpperCase())}`;
    }
    return colId.replace(/_/g, ' ').replace(/\b\w/g, (m) => m.toUpperCase());
}

function buildColumnListAndSchema(
    plan: LogicalPivotPlan,
    colCombinations: string[],
    sampleRows: Array<{ [key: string]: unknown }>
): {
    allColumnObjects: Array<{ id: string; header: string; accessorKey: string; isRowTotal?: boolean }>;
    allColumnIds: string[];
    centerColumns: string[];
    colSchema: {
        total_center_cols: number;
        layoutRevision?: string;
        columns: Array<{ id: string; layoutId?: string; index: number; size: number }>;
    };
} {
    if (plan.viewMode === 'table') {
        const sample = sampleRows[0] || {};
        const cols = Object.keys(sample).filter((k) => !k.startsWith('_'));
        return {
            allColumnObjects: cols.map((id) => ({ id, header: formatColHeader(id), accessorKey: id })),
            allColumnIds: cols,
            centerColumns: cols,
            colSchema: {
                total_center_cols: cols.length,
                columns: cols.map((id, index) => ({ id, index, size: 150 })),
            },
        };
    }

    const leftCols = [...plan.rowFields];
    if (plan.measureAxis.placement === 'rows') {
        leftCols.push(plan.measureAxis.measureColId || '__measure_label__');
    }

    let centerCols: string[] = [];
    let rowTotalColIds: string[] = [];

    if (plan.measureAxis.placement === 'rows') {
        if (plan.colFields.length === 0) {
            centerCols = [plan.measureAxis.valueColId || '__measure_value__'];
        } else {
            centerCols = [...colCombinations];
            if (plan.showRowTotals) rowTotalColIds.push('__RowTotal__');
        }
    } else if (plan.colFields.length === 0) {
        centerCols = plan.valConfigs.map((vc) => getMeasureSuffix(vc));
    } else {
        for (const colPrefix of colCombinations) {
            for (const vc of plan.valConfigs) {
                if (vc.agg === 'formula' && vc.formulaScope === 'columns') continue;
                const suffix = getMeasureSuffix(vc);
                centerCols.push(`${colPrefix}_${suffix}`);
            }
        }
        for (const vc of plan.valConfigs) {
            if (vc.agg === 'formula' && vc.formulaScope === 'columns') {
                centerCols.push(getMeasureSuffix(vc));
            }
        }
        if (plan.showRowTotals) {
            for (const vc of plan.valConfigs) {
                if (vc.agg === 'formula' && vc.formulaScope === 'columns') continue;
                rowTotalColIds.push(`__RowTotal__${getMeasureSuffix(vc)}`);
            }
        }
    }

    if (Array.isArray(plan.layoutManifest) && plan.layoutManifest.length > 0) {
        const orderIds = plan.layoutManifest
            .map((entry) => (typeof entry === 'string' ? entry : (entry.id || entry.layoutId || '')))
            .filter(Boolean);
        const orderSet = new Set(orderIds);
        const ordered = orderIds.filter((id) => centerCols.includes(id));
        const remaining = centerCols.filter((id) => !orderSet.has(id));
        centerCols = [...ordered, ...remaining];
    }

    const schemaEntries = centerCols.map((id, index) => ({
        id,
        index,
        size: 145,
    }));

    const slicedSchema = plan.colStart !== null && plan.colEnd !== null
        ? schemaEntries.slice(plan.colStart, plan.colEnd + 1)
        : schemaEntries;

    const allColumnIds = [...leftCols, ...centerCols, ...rowTotalColIds];
    const allColumnObjects = allColumnIds.map((id) => ({
        id,
        header: formatColHeader(id),
        accessorKey: id,
        ...(id.startsWith('__RowTotal__') ? { isRowTotal: true } : {}),
    }));

    return {
        allColumnObjects,
        allColumnIds,
        centerColumns: centerCols,
        colSchema: {
            total_center_cols: centerCols.length,
            columns: slicedSchema,
        },
    };
}

function computeColorScaleStats(
    rows: Array<{ [key: string]: unknown }>,
    centerColumns: string[]
): {
    colMin: { [key: string]: number };
    colMax: { [key: string]: number };
    tableMin: number | null;
    tableMax: number | null;
} {
    const colMin: { [key: string]: number } = {};
    const colMax: { [key: string]: number } = {};
    let tableMin: number | null = null;
    let tableMax: number | null = null;

    for (const row of rows) {
        if (row._isTotal || row.__isGrandTotal__ || row.__isSubtotal__) continue;
        for (const colId of centerColumns) {
            const raw = row[colId];
            const num = typeof raw === 'number' ? raw : Number(raw);
            if (raw === null || raw === undefined || raw === '' || !Number.isFinite(num)) continue;
            if (colMin[colId] === undefined || num < colMin[colId]) colMin[colId] = num;
            if (colMax[colId] === undefined || num > colMax[colId]) colMax[colId] = num;
            if (tableMin === null || num < tableMin) tableMin = num;
            if (tableMax === null || num > tableMax) tableMax = num;
        }
    }

    return { colMin, colMax, tableMin, tableMax };
}

function buildEnvelope(
    plan: LogicalPivotPlan,
    kind: RuntimeResponseV1['kind'],
    status: string,
    payload: JsonObject,
    extraTopLevel: { [key: string]: unknown } = {},
    profile?: JsonObject
): RuntimeResponseV1 {
    const requestId = plan.rawRequest.requestId || `${kind}:${Date.now()}`;
    return {
        schemaVersion: RUNTIME_SCHEMA_VERSION,
        kind,
        status,
        requestId,
        table: plan.table,
        sessionId: plan.sessionId,
        clientInstance: plan.clientInstance,
        stateEpoch: plan.stateEpoch,
        windowSeq: plan.windowSeq,
        payload: payload as unknown as WireJsonObject,
        ...(profile ? { profile: profile as unknown as WireJsonObject } : {}),
        ...extraTopLevel,
    } as RuntimeResponseV1;
}

/** A drill request does not identify one row of its fields. The codes are those of `/api/drill-through`. */
export class InvalidRowIdentityError extends Error {
    constructor(readonly code: 'invalid_row_key' | 'ambiguous_row_path', message: string) {
        super(message);
    }
}

/** The clicked row as one test per hierarchy level: its typed key when it has one, else its display path. */
function drillMembers(query: DrillThroughQuery, fieldCount: number, ragged: boolean): RowKeyMember[] {
    const path = String(query.rowPath ?? '');
    let members: RowKeyMember[] | undefined;
    if (query.rowKey && query.rowKey !== path) {
        members = readRowKey(query.rowKey);
    } else {
        const typedPath = query.pathValues ?? readGridPathKey(path);
        members = typedPath?.map(text => raw => (raw == null ? null : String(raw)) === text);
    }
    if (query.rowKey && query.rowKey !== path || members) {
        // One member per field, as on the server. Fewer would select every row of a group, and none the whole table.
        // A ragged hierarchy skips its missing levels, so its rows have fewer members than fields.
        const fits = members && (ragged ? members.length <= fieldCount && (members.length > 0 || fieldCount === 0)
            : members.length === fieldCount);
        if (!members || !fits) throw new InvalidRowIdentityError('invalid_row_key', 'The row key does not match the row fields.');
        return members;
    }
    const parts = path && path !== '__grand_total__' ? path.split('|||') : [];
    if (parts.length > fieldCount && parts[parts.length - 1] === '__subtotal__') parts.pop();
    // Extra parts name another layout's row, and an empty part can be NULL or "".
    if (parts.length > fieldCount || parts.includes('')) {
        throw new InvalidRowIdentityError('ambiguous_row_path', 'The row path does not identify one row; send its row key.');
    }
    return parts.map(text => raw => (raw == null ? 'null' : String(raw)) === text);
}

export type ClientVisibleTree = Pick<ClientCoreResult, 'rows' | 'grandTotalRow'> & {
    formulaErrors?: Record<string, string>;
};

export class ClientResponsePostProcessor {
    public static buildResponse(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset
    ): RuntimeResponseV1 {
        if (plan.kind === 'filter_options') {
            return ClientResponsePostProcessor.buildFilterOptionsResponse(plan, executed);
        }
        if (plan.kind === 'chart') {
            return ClientResponsePostProcessor.buildChartResponse(plan, executed);
        }
        if (plan.kind === 'detail' || plan.kind === 'drill') {
            try {
                return plan.kind === 'detail'
                    ? ClientResponsePostProcessor.buildDetailResponse(plan, executed)
                    : ClientResponsePostProcessor.buildDrillResponse(plan, executed);
            } catch (error) {
                if (!(error instanceof InvalidRowIdentityError)) throw error;
                return buildEnvelope(plan, plan.kind, 'error', { code: error.code, rows: [] }, { message: error.message });
            }
        }
        if (plan.kind === 'export') {
            return ClientResponsePostProcessor.buildExportResponse(plan, executed);
        }
        return ClientResponsePostProcessor.buildDataResponse(plan, executed);
    }

    public static buildVisibleTree(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset
    ): ClientVisibleTree {
        const formulaErrors: Record<string, string> = {};
        let built: ClientVisibleTree;
        if (plan.viewMode === 'tree') {
            built = buildTreeVisibleRows(executed, plan, formulaErrors);
        } else if (plan.viewMode === 'report') {
            built = buildReportVisibleRows(executed, plan, formulaErrors);
        } else if (plan.viewMode === 'table') {
            built = buildFlatTableVisibleRows(executed, plan);
        } else {
            built = buildPivotVisibleRows(executed, plan, formulaErrors);
        }
        return { ...built, formulaErrors };
    }

    public static buildDataResponse(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset,
        prebuilt?: ClientVisibleTree,
        isolateRows = false
    ): RuntimeResponseV1 {
        const built = prebuilt ?? ClientResponsePostProcessor.buildVisibleTree(plan, executed);
        const formulaErrors = { ...built.formulaErrors };

        const measureAdjusted = expandRowsMeasurePlacement(
            built.rows,
            built.grandTotalRow,
            plan,
            executed.colCombinations
        );

        const target = plan.rawRequest.payload.locatePath;
        if (plan.intent === 'analysis' && Array.isArray(target)) {
            const index = measureAdjusted.rows.findIndex(row => {
                const fields = Array.isArray(row._pathFields) ? row._pathFields : plan.rowFields.slice(0, Number(row.depth) + 1);
                const last = plan.rowFields.indexOf(String(fields[fields.length - 1]));
                const names = plan.groupAllowUnbalanced && last >= 0 ? plan.rowFields.slice(0, last + 1) : fields;
                if (names.length !== target.length) return false;
                return names.every((name, i) => {
                    const position = fields.indexOf(name);
                    const value = Array.isArray(row._pivotPath) ? row._pivotPath[position] : row[String(name)];
                    return (value == null ? null : String(value)) === target[i];
                });
            });
            return buildEnvelope(plan, 'data', 'data', { data: [{ _rowIndex: index < 0 ? null : index }], rowCount: 1 });
        }

        const hasPinnedGrandTotal = Boolean(
            (plan.includeGrandTotal || plan.showGrandTotal || plan.viewMode === 'tree')
            && measureAdjusted.grandTotalRow
        );
        const totalRows = measureAdjusted.rows.length + (hasPinnedGrandTotal ? 1 : 0);
        const windowedRows = measureAdjusted.rows.slice(plan.start, plan.end + 1);
        const pageRows = isolateRows ? structuredClone(windowedRows) : windowedRows;
        const grandTotalRow = isolateRows ? structuredClone(measureAdjusted.grandTotalRow) : measureAdjusted.grandTotalRow;
        if (hasPinnedGrandTotal && grandTotalRow) {
            if (plan.grandTotalPosition === 'top') {
                pageRows.unshift(grandTotalRow);
            } else {
                pageRows.push(grandTotalRow);
            }
        }

        const { allColumnObjects, allColumnIds, centerColumns, colSchema } = buildColumnListAndSchema(
            plan,
            executed.colCombinations,
            measureAdjusted.rows
        );
        const colorScaleStats = computeColorScaleStats(measureAdjusted.rows, centerColumns);
        const dataWithSentinel = [
            { _path: '__color_scale_stats__', _colorScaleStats: colorScaleStats },
            ...pageRows,
        ];

        const payload: any = {
            data: dataWithSentinel as unknown as JsonObject[],
            rowCount: totalRows,
            total_rows: measureAdjusted.rows.length,
            columns: allColumnObjects as unknown as JsonObject[],
            ...(Array.isArray(executed.availableFields) && executed.availableFields.length > 0
                ? { availableFields: [...executed.availableFields] }
                : {}),
            colSchema: colSchema as unknown as JsonObject,
            col_schema: colSchema as unknown as JsonObject,
            dataOffset: plan.start,
            dataVersion: plan.windowSeq || plan.version || 1,
            version: plan.windowSeq || plan.version || 1,
            windowSeq: plan.windowSeq || plan.version || 1,
            stateEpoch: plan.stateEpoch,
            formulaErrors: Object.keys(formulaErrors).length > 0 ? formulaErrors : null,
            colorScaleStats: colorScaleStats as unknown as JsonObject,
            executionMode: 'client',
            clientEngine: executed.engineUsed,
        };

        return buildEnvelope(
            plan,
            'data',
            'data',
            payload,
            {
                data: pageRows,
                total_rows: measureAdjusted.rows.length,
                rowCount: totalRows,
                columns: allColumnIds,
                col_schema: colSchema,
                dataOffset: plan.start,
                dataVersion: plan.windowSeq || plan.version || 1,
                grandTotalRow,
                colorScaleStats,
                formulaErrors,
                executionMode: 'client',
                clientEngine: executed.engineUsed,
            },
            {
                totalMs: executed.executionMs,
                sql: executed.lastSql,
                networkRoundtrips: 0,
            }
        );
    }

    public static buildFilterOptionsResponse(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset
    ): RuntimeResponseV1 {
        const reqPayload = (plan.rawRequest.payload && typeof plan.rawRequest.payload === 'object')
            ? (plan.rawRequest.payload as { [key: string]: unknown })
            : {};
        const field = typeof (reqPayload.columnId ?? reqPayload.column_id ?? reqPayload.field) === 'string'
            ? String(reqPayload.columnId ?? reqPayload.column_id ?? reqPayload.field).trim()
            : (plan.rowFields[0] || '');
        const search = typeof reqPayload.search === 'string' ? reqPayload.search.trim().toLowerCase() : '';
        const offset = Number.isFinite(Number(reqPayload.offset)) ? Math.max(0, Number(reqPayload.offset)) : 0;
        const limit = Number.isFinite(Number(reqPayload.limit)) ? Math.max(1, Number(reqPayload.limit)) : 250;

        const baseRows = filterDatasetRows(executed.allRows, plan.filters, field);
        const distinctSet = new Set<string>();
        let hasNull = false;
        for (const row of baseRows) {
            const raw = row[field];
            if (raw === null || raw === undefined) {
                hasNull = true;
            } else {
                const str = String(raw);
                if (!search || str.toLowerCase().includes(search)) {
                    distinctSet.add(str);
                }
            }
        }
        const sortedOptions = Array.from(distinctSet).sort((a, b) =>
            a.localeCompare(b, undefined, { numeric: true, sensitivity: 'base' })
        );
        if (hasNull && (!search || 'null'.includes(search))) {
            sortedOptions.unshift('__null__');
        }
        const paged = sortedOptions.slice(offset, offset + limit);
        const hasMore = offset + limit < sortedOptions.length;

        const payload: any = {
            columnId: field,
            field,
            options: paged,
            search,
            offset,
            limit,
            total: sortedOptions.length,
            hasMore,
        };

        return buildEnvelope(plan, 'filter_options', 'ok', payload, {
            field,
            columnId: field,
            options: paged,
            total: sortedOptions.length,
            offset,
            limit,
            hasMore,
        });
    }

    public static buildChartResponse(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset
    ): RuntimeResponseV1 {
        const dataResp = ClientResponsePostProcessor.buildDataResponse(
            { ...plan, start: 0, end: 99 },
            executed
        );
        const reqPayload = (plan.rawRequest.payload && typeof plan.rawRequest.payload === 'object')
            ? (plan.rawRequest.payload as { [key: string]: unknown })
            : {};
        const requestId = typeof reqPayload.requestId === 'string'
            ? reqPayload.requestId
            : (typeof plan.rawRequest.requestId === 'string' ? plan.rawRequest.requestId : 'chart_req');
        const rawData = Array.isArray((dataResp as any).data)
            ? ((dataResp as any).data)
            : [];
        const rows = rawData.filter(
            (r: any) => !r._isTotal && !r.__isGrandTotal__ && r._path !== '__color_scale_stats__'
        );
        const dataPayload = dataResp.payload || {};

        const chartPayload: any = {
            requestId,
            paneId: typeof reqPayload.pane_id === 'string' ? reqPayload.pane_id : (typeof reqPayload.paneId === 'string' ? reqPayload.paneId : null),
            requestSignature: typeof reqPayload.request_signature === 'string' ? reqPayload.request_signature : null,
            rows: rows as unknown as JsonObject[],
            columns: (dataPayload.columns || []) as JsonObject[],
            colSchema: (dataPayload.colSchema || null) as JsonObject | null,
            totalRows: rows.length,
            dataVersion: plan.windowSeq || plan.version || 1,
            stateEpoch: plan.stateEpoch,
            windowSeq: plan.windowSeq,
        };

        return buildEnvelope(plan, 'chart', 'chart_data', chartPayload, {
            chartData: chartPayload,
        });
    }

    public static executeDrillThroughQuery(
        allRows: Array<{ [key: string]: unknown }>,
        plan: LogicalPivotPlan,
        query: DrillThroughQuery
    ): DrillThroughResult {
        const filtered = filterDatasetRows(allRows, plan.filters);
        const ragged = plan.viewMode === 'pivot' && plan.groupAllowUnbalanced;
        // A detail request may contain only the representative fields of
        // the selected group. Match the same compacted path as the pivot.
        const fields = ragged && plan.rawRequest.state?.rowFields?.length
            ? plan.rawRequest.state.rowFields : query.rowFields;
        const members = drillMembers(query, fields.length, Boolean(ragged));
        const matched = filtered.filter((row) => {
            let position = 0;
            for (const field of fields) {
                if (position === members.length) break;
                const raw = row[field];
                if (ragged && isUnbalancedMissingValue(raw, plan.unbalancedValues)) continue;
                if (!members[position++](raw)) return false;
            }
            if (ragged && position < members.length) return false;
            if (query.colField && query.colVal !== undefined && query.colVal !== '') {
                const colFields = query.colField.split('_').filter(Boolean);
                const colVals = String(query.colVal).split('_');
                if (colFields.length === 1) {
                    if (String(row[query.colField] ?? 'null') !== String(query.colVal)) return false;
                } else if (colFields.length === colVals.length) {
                    for (let c = 0; c < colFields.length; c += 1) {
                        if (String(row[colFields[c]] ?? 'null') !== colVals[c]) return false;
                    }
                }
            }
            if (query.filterText && query.filterText.trim()) {
                const needle = query.filterText.trim().toLowerCase();
                const hit = Object.values(row).some(
                    (v) => v !== null && v !== undefined && String(v).toLowerCase().includes(needle)
                );
                if (!hit) return false;
            }
            return true;
        });

        if (query.sortCol) {
            const sortCol = query.sortCol;
            const desc = query.sortDir === 'desc';
            matched.sort((a, b) => compareRowValues(a, b, { id: sortCol, desc }, true));
        }

        const page = Number.isFinite(Number(query.page)) ? Math.max(0, Number(query.page)) : 0;
        const pageSize = Number.isFinite(Number(query.pageSize)) ? Math.max(1, Number(query.pageSize)) : 100;
        const startIdx = page * pageSize;
        const pagedRows = matched.slice(startIdx, startIdx + pageSize);
        const columns = matched[0]
            ? Object.keys(matched[0]).filter((k) => !k.startsWith('_'))
            : [];

        return {
            rows: pagedRows,
            totalRows: matched.length,
            page,
            pageSize,
            columns,
        };
    }

    public static buildDetailResponse(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset
    ): RuntimeResponseV1 {
        const reqPayload = (plan.rawRequest.payload && typeof plan.rawRequest.payload === 'object')
            ? (plan.rawRequest.payload as { [key: string]: unknown })
            : {};
        const detailReq = (reqPayload.detailRequest && typeof reqPayload.detailRequest === 'object')
            ? (reqPayload.detailRequest as { [key: string]: unknown })
            : reqPayload;
        const rowPath = typeof detailReq.rowPath === 'string'
            ? detailReq.rowPath
            : (typeof detailReq.row_path === 'string' ? detailReq.row_path : '');
        const page = Number.isFinite(Number(detailReq.page)) ? Number(detailReq.page) : 0;
        const pageSize = Number.isFinite(Number(detailReq.pageSize ?? detailReq.page_size))
            ? Number(detailReq.pageSize ?? detailReq.page_size)
            : 100;
        const sortCol = typeof detailReq.sortCol === 'string' ? detailReq.sortCol : undefined;
        const sortDir = detailReq.sortDir === 'desc' ? 'desc' : 'asc';
        const filterText = typeof detailReq.filterText === 'string' ? detailReq.filterText : '';

        const gridId = String(detailReq.anchorRowId ?? '');
        const rowKey = String(detailReq.rowKey ?? detailReq.row_key ?? '');
        const result = ClientResponsePostProcessor.executeDrillThroughQuery(executed.allRows, plan, {
            rowPath, rowKey, pathValues: readGridPathKey(gridId),
            rowFields: plan.rowFields,
            page,
            pageSize,
            sortCol,
            sortDir,
            filterText,
        });

        const detailPayload: any = {
            rowPath,
            rowFields: plan.rowFields,
            rows: result.rows as unknown as JsonObject[],
            totalRows: result.totalRows,
            page: result.page,
            pageSize: result.pageSize,
            columns: result.columns,
            sortCol: sortCol || null,
            sortDir,
            filterText,
        };

        return buildEnvelope(plan, 'detail', 'detail_data', detailPayload, {
            detail: detailPayload,
        });
    }

    public static buildDrillResponse(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset
    ): RuntimeResponseV1 {
        const reqPayload = (plan.rawRequest.payload && typeof plan.rawRequest.payload === 'object')
            ? (plan.rawRequest.payload as { [key: string]: unknown })
            : {};
        const rowPath = typeof reqPayload.row_path === 'string'
            ? reqPayload.row_path
            : (typeof reqPayload.rowPath === 'string' ? reqPayload.rowPath : '');
        const result = ClientResponsePostProcessor.executeDrillThroughQuery(executed.allRows, plan, {
            rowPath,
            rowKey: String(reqPayload.rowKey ?? reqPayload.row_key ?? ''),
            rowFields: plan.rowFields,
            colField: typeof reqPayload.col_field === 'string' ? reqPayload.col_field : undefined,
            colVal: typeof reqPayload.col_val === 'string' ? reqPayload.col_val : undefined,
            page: Number.isFinite(Number(reqPayload.page)) ? Number(reqPayload.page) : 0,
            pageSize: Number.isFinite(Number(reqPayload.page_size)) ? Number(reqPayload.page_size) : 100,
            sortCol: typeof reqPayload.sort_col === 'string' ? reqPayload.sort_col : undefined,
            sortDir: reqPayload.sort_dir === 'desc' ? 'desc' : 'asc',
            filterText: typeof reqPayload.filter_text === 'string' ? reqPayload.filter_text : undefined,
        });

        const drillPayload: any = {
            rows: result.rows as unknown as JsonObject[],
            totalRows: result.totalRows,
            total_rows: result.totalRows,
            page: result.page,
            pageSize: result.pageSize,
            columns: result.columns,
            rowPath,
        };

        return buildEnvelope(plan, 'drill', 'drillthrough', drillPayload, {
            drill_records: result.rows,
            rows: result.rows,
            total_rows: result.totalRows,
            page: result.page,
            page_size: result.pageSize,
            columns: result.columns,
            row_path: rowPath,
        });
    }

    public static prepareExport(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset,
        prebuilt?: Pick<ClientCoreResult, 'rows' | 'grandTotalRow'>
    ): PreparedClientExport {
        return ClientExportBuilder.prepare(plan, executed, prebuilt);
    }

    public static buildEnvelope(
        plan: LogicalPivotPlan,
        kind: RuntimeResponseV1['kind'],
        status: string,
        payload: JsonObject,
        extraTopLevel: { [key: string]: unknown } = {}
    ): RuntimeResponseV1 {
        return buildEnvelope(plan, kind, status, payload, extraTopLevel);
    }

    public static buildExportResponse(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset
    ): RuntimeResponseV1 {
        const prepared = ClientExportBuilder.prepare(plan, executed);
        const base64Data = encodeUtf8Base64(prepared.content);
        return buildEnvelope(
            plan,
            'export',
            'ok',
            buildPreparedExportPayload(prepared, base64Data),
            {
                format: prepared.format,
                filename: prepared.filename,
                mimeType: prepared.mimeType,
                content: prepared.content,
                rowCount: prepared.rowCount,
            }
        );
    }
}

export interface ClientExportColumn {
    key: string;
    colId: string;
    header: string;
    isHierarchy: boolean;
}

export interface PreparedClientExport {
    format: string;
    filename: string;
    mimeType: string;
    content: string;
    includeHeaders: boolean;
    exportColumns: ClientExportColumn[];
    headers: string[];
    headerRows: string[][];
    rows: unknown[][];
    merges: Array<{ s: { r: number; c: number }; e: { r: number; c: number } }>;
    colWidths: number[];
    rowCount: number;
    colCount: number;
}

export function buildPreparedExportPayload(prepared: PreparedClientExport, base64Data: string): JsonObject {
    return {
        format: prepared.format,
        filename: prepared.filename,
        contentType: prepared.mimeType,
        data: base64Data,
        rows: prepared.rowCount,
        columns: prepared.colCount,
    };
}

export class ClientExportBuilder {
    public static buildDataPlan(plan: LogicalPivotPlan, sourceRowCount = 0): LogicalPivotPlan {
        const payload = plan.rawRequest.payload;
        const allRows = Boolean(payload?.all_rows ?? payload?.allRows);
        return {
            ...plan,
            ...(allRows ? { expandedAll: true, expandedAmbiguous: false, collapsedPaths: [] } : {}),
            colStart: null,
            colEnd: null,
            start: 0,
            end: Math.max(10_000_000, sourceRowCount + 10_000),
        };
    }

    public static prepare(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset,
        prebuilt?: Pick<ClientCoreResult, 'rows' | 'grandTotalRow'>
    ): PreparedClientExport {
        const reqPayload = (plan.rawRequest.payload && typeof plan.rawRequest.payload === 'object')
            ? (plan.rawRequest.payload as { [key: string]: unknown })
            : {};
        const rawFormat = typeof reqPayload.format === 'string' ? reqPayload.format.trim().toLowerCase() : 'csv';
        const format = rawFormat === 'xls' ? 'xlsx' : rawFormat;
        const styleOptions = (reqPayload.styleOptions && typeof reqPayload.styleOptions === 'object'
            ? reqPayload.styleOptions
            : (reqPayload.style_options && typeof reqPayload.style_options === 'object' ? reqPayload.style_options : {})) as { [key: string]: unknown };
        const includeHeaders = reqPayload.includeHeaders !== undefined
            ? Boolean(reqPayload.includeHeaders)
            : (reqPayload.include_headers !== undefined
                ? Boolean(reqPayload.include_headers)
                : (styleOptions.includeHeaders !== undefined ? Boolean(styleOptions.includeHeaders) : true));
        const partId = typeof reqPayload.partId === 'string' && reqPayload.partId ? reqPayload.partId : null;
        const partLabel = typeof reqPayload.partLabel === 'string' && reqPayload.partLabel.trim()
            ? reqPayload.partLabel.trim()
            : null;

        const fullDataPlan = ClientExportBuilder.buildDataPlan(plan, prebuilt?.rows.length ?? executed.filteredRows.length);
        const dataResp = ClientResponsePostProcessor.buildDataResponse(fullDataPlan, executed, prebuilt);
        let rows: Array<{ [key: string]: unknown }> = Array.isArray((dataResp as any).data)
            ? ((dataResp as any).data)
            : [];
        if (partId && Number.isFinite(Number(reqPayload.rowStart)) && Number.isFinite(Number(reqPayload.rowEnd))) {
            const rowStart = Math.max(0, Math.floor(Number(reqPayload.rowStart)));
            const rowEnd = Math.max(rowStart, Math.floor(Number(reqPayload.rowEnd)));
            rows = rows.slice(rowStart, rowEnd);
        }

        const allDataCols: string[] = Array.isArray((dataResp as any).columns)
            ? ((dataResp as any).columns)
            : [];
        const rawColIds = Array.isArray(reqPayload.colIds)
            ? reqPayload.colIds
            : (Array.isArray(reqPayload.col_ids) ? reqPayload.col_ids : null);
        const headerLabels = (styleOptions.headerLabels && typeof styleOptions.headerLabels === 'object'
            ? styleOptions.headerLabels
            : {}) as { [key: string]: unknown };
        const isTabular = plan.layoutMode === 'tabular' || plan.viewMode === 'table';

        const exportColumns: ClientExportColumn[] = [];
        const seenKeys: { [key: string]: boolean } = Object.create(null);
        const addCol = (key: string, colId: string, isHierarchy: boolean, prettifyFallback: boolean) => {
            if (!key || seenKeys[key]) return;
            seenKeys[key] = true;
            const customLabel = typeof headerLabels[colId] === 'string' && headerLabels[colId]
                ? String(headerLabels[colId])
                : (typeof headerLabels[key] === 'string' && headerLabels[key] ? String(headerLabels[key]) : '');
            const header = customLabel
                || (isHierarchy ? (plan.rowFields.join(' / ') || 'Hierarchy') : (prettifyFallback ? formatColHeader(colId) : colId));
            exportColumns.push({ key, colId, header, isHierarchy });
        };

        if (rawColIds && rawColIds.length > 0) {
            for (const rawId of rawColIds) {
                if (typeof rawId !== 'string' || !rawId || rawId === '__row_number__' || rawId === '__colPending') {
                    continue;
                }
                if (rawId === 'hierarchy') {
                    if (plan.layoutMode === 'tabular' && plan.viewMode !== 'table') {
                        for (const rf of plan.rowFields) {
                            addCol(rf, rf, false, true);
                        }
                    } else {
                        addCol('_id', 'hierarchy', true, true);
                    }
                } else {
                    addCol(rawId, rawId, false, true);
                }
            }
        } else if (partId && plan.colStart !== null && plan.colEnd !== null) {
            const windowedCols = allDataCols.slice(plan.colStart, plan.colEnd + 1);
            for (const col of windowedCols) {
                addCol(col, col, col === '_id', false);
            }
        } else {
            for (const col of allDataCols) {
                addCol(col, col, col === '_id', false);
            }
        }

        const headers = exportColumns.map((c) => c.header);
        const exportRows: unknown[][] = rows.map((row) =>
            exportColumns.map((col) => {
                if (col.isHierarchy) {
                    const baseLabel = row._label !== undefined && row._label !== null
                        ? row._label
                        : (row._id !== undefined && row._id !== null ? row._id : '');
                    const depth = Number.isFinite(Number(row.depth)) ? Math.max(0, Math.floor(Number(row.depth))) : 0;
                    const indent = format !== 'json' && !isTabular && depth > 0 ? '  '.repeat(depth) : '';
                    return `${indent}${String(baseLabel)}`;
                }
                const val = row[col.key];
                return val === undefined ? null : val;
            })
        );

        const ext = format === 'xlsx'
            ? 'xlsx'
            : (format === 'tsv' ? 'tsv' : (format === 'json' ? 'json' : (format === 'html' ? 'html' : 'csv')));
        const mimeType = format === 'xlsx'
            ? 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
            : (format === 'json'
                ? 'application/json;charset=utf-8;'
                : (format === 'html'
                    ? 'text/html;charset=utf-8;'
                    : (format === 'tsv' ? 'text/tab-separated-values;charset=utf-8;' : 'text/csv;charset=utf-8;')));
        const filename = typeof reqPayload.filename === 'string' && reqPayload.filename.trim()
            ? reqPayload.filename.trim()
            : (partLabel ? `pivot_export_${partLabel}.${ext}` : `pivot_export.${ext}`);

        const colWidths = headers.map((h) => Math.max(String(h || '').length, 8));
        for (const r of exportRows) {
            for (let cIdx = 0; cIdx < exportColumns.length; cIdx += 1) {
                const len = r[cIdx] === null || r[cIdx] === undefined ? 0 : String(r[cIdx]).length;
                if (len > colWidths[cIdx]) colWidths[cIdx] = len;
            }
        }

        let headerRows: string[][] = includeHeaders ? [headers] : [];
        let merges: Array<{ s: { r: number; c: number }; e: { r: number; c: number } }> = [];
        const rawMergedHeaderRows = styleOptions.mergedHeaderRows;
        if (includeHeaders && format === 'xlsx' && Array.isArray(rawMergedHeaderRows) && rawMergedHeaderRows.length > 0 && exportColumns.length > 0) {
            const indexByColId: { [id: string]: number } = Object.create(null);
            for (let i = 0; i < exportColumns.length; i += 1) {
                indexByColId[exportColumns[i].colId] = i;
                if (indexByColId[exportColumns[i].key] === undefined) {
                    indexByColId[exportColumns[i].key] = i;
                }
            }
            const totalHeaderRows = rawMergedHeaderRows.length;
            const builtRows: string[][] = [];
            for (let r = 0; r < totalHeaderRows; r += 1) {
                builtRows.push(exportColumns.map(() => ''));
            }
            const builtMerges: Array<{ s: { r: number; c: number }; e: { r: number; c: number } }> = [];
            let matchedAnyCell = false;
            for (let rIdx = 0; rIdx < totalHeaderRows; rIdx += 1) {
                const cells = Array.isArray(rawMergedHeaderRows[rIdx]) ? rawMergedHeaderRows[rIdx] : [];
                for (const cell of cells) {
                    if (!cell || typeof cell !== 'object') continue;
                    const cellObj = cell as { label?: unknown; columnIds?: unknown[]; rowSpan?: unknown };
                    const ids = Array.isArray(cellObj.columnIds) ? cellObj.columnIds : [];
                    const matchedIndices: number[] = [];
                    for (const id of ids) {
                        if (typeof id === 'string' && indexByColId[id] !== undefined) {
                            matchedIndices.push(indexByColId[id]);
                        }
                    }
                    if (matchedIndices.length === 0) continue;
                    matchedIndices.sort((a, b) => a - b);
                    const cStart = matchedIndices[0];
                    const cEnd = matchedIndices[matchedIndices.length - 1];
                    const rowSpan = Number.isFinite(Number(cellObj.rowSpan)) ? Math.max(1, Math.floor(Number(cellObj.rowSpan))) : 1;
                    const rEnd = Math.min(totalHeaderRows - 1, rIdx + rowSpan - 1);
                    const labelText = cellObj.label === null || cellObj.label === undefined ? '' : String(cellObj.label);
                    builtRows[rIdx][cStart] = labelText;
                    if (labelText.length > colWidths[cStart] && cStart === cEnd) {
                        colWidths[cStart] = labelText.length;
                    }
                    if (cEnd > cStart || rEnd > rIdx) {
                        builtMerges.push({ s: { r: rIdx, c: cStart }, e: { r: rEnd, c: cEnd } });
                    }
                    matchedAnyCell = true;
                }
            }
            if (matchedAnyCell) {
                headerRows = builtRows;
                merges = builtMerges;
            }
        }

        let content = '';
        if (format === 'json') {
            const jsonRows = rows.map((_row, idx) => {
                const obj: { [key: string]: unknown } = {};
                for (let c = 0; c < exportColumns.length; c += 1) {
                    obj[exportColumns[c].header || exportColumns[c].colId] = exportRows[idx][c];
                }
                return obj;
            });
            content = JSON.stringify(jsonRows, null, 2);
        } else if (format === 'html') {
            const headerHtml = includeHeaders
                ? `<thead><tr>${headers.map((h) => `<th>${escapeHtml(String(h ?? ''))}</th>`).join('')}</tr></thead>`
                : '';
            const bodyHtml = exportRows
                .map((rowVals) => `<tr>${rowVals.map((val) => `<td>${escapeHtml(val === null || val === undefined ? '' : String(val))}</td>`).join('')}</tr>`)
                .join('\n');
            content = `<table>${headerHtml}<tbody>${bodyHtml}</tbody></table>`;
        } else if (format !== 'xlsx') {
            const sep = format === 'tsv' ? '\t' : ',';
            const escapeCell = (val: unknown): string => {
                if (val === null || val === undefined) return '';
                const str = Array.isArray(val) ? val.join(', ') : String(val);
                if (str.includes(sep) || str.includes('"') || str.includes('\n') || str.includes('\r')) {
                    return `"${str.replace(/"/g, '""')}"`;
                }
                return str;
            };
            const lines: string[] = [];
            if (includeHeaders) {
                lines.push(headers.map((h) => escapeCell(h)).join(sep));
            }
            for (const rowVals of exportRows) {
                lines.push(rowVals.map((val) => escapeCell(val)).join(sep));
            }
            content = lines.join('\n');
        }

        return {
            format,
            filename,
            mimeType,
            content,
            includeHeaders,
            exportColumns,
            headers,
            headerRows,
            rows: exportRows,
            merges,
            colWidths,
            rowCount: exportRows.length,
            colCount: exportColumns.length,
        };
    }
}

export function encodeBytesToUtf8(str: string): Uint8Array {
    if (typeof Buffer !== 'undefined') {
        return new Uint8Array(Buffer.from(str, 'utf-8'));
    }
    if (typeof TextEncoder !== 'undefined') {
        return new TextEncoder().encode(str);
    }
    const encoded = unescape(encodeURIComponent(str));
    const bytes = new Uint8Array(encoded.length);
    for (let i = 0; i < encoded.length; i += 1) {
        bytes[i] = encoded.charCodeAt(i);
    }
    return bytes;
}

export function encodeBytesBase64(bytes: Uint8Array): string {
    try {
        if (typeof Buffer !== 'undefined') {
            return Buffer.from(bytes).toString('base64');
        }
        if (typeof btoa === 'function') {
            const chunks: string[] = [];
            const chunkSize = 0x8000;
            for (let i = 0; i < bytes.length; i += chunkSize) {
                chunks.push(String.fromCharCode(...Array.from(bytes.subarray(i, i + chunkSize))));
            }
            return btoa(chunks.join(''));
        }
    } catch (_err) {
        // ignore fallback
    }
    return '';
}

function encodeUtf8Base64(str: string): string {
    return encodeBytesBase64(encodeBytesToUtf8(str));
}

function escapeHtml(value: string): string {
    return value
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
}

export class ClientExportResponseHelper {
    public static prepareExport(
        plan: LogicalPivotPlan,
        executed: ClientExecutedDataset
    ): PreparedClientExport {
        return ClientExportBuilder.prepare(plan, executed);
    }

    public static buildEnvelope(
        plan: LogicalPivotPlan,
        kind: RuntimeResponseV1['kind'],
        status: string,
        payload: JsonObject,
        extraTopLevel: { [key: string]: unknown } = {}
    ): RuntimeResponseV1 {
        return buildEnvelope(plan, kind, status, payload, extraTopLevel);
    }
}
