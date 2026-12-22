/**
 * The one definition of a measure's identifier, shared by the view, the columns and the browser
 * engine. The server applies the same rule (`pivot_engine/runtime/measure_identity.py`).
 */

interface MeasureLike {
    field?: unknown;
    agg?: unknown;
    id?: unknown;
    alias?: unknown;
    label?: unknown;
    formula?: unknown;
}

const asText = (value: unknown): string => (
    typeof value === 'string' || typeof value === 'number' ? String(value).trim() : ''
);

const measureAgg = (config: MeasureLike): string => (
    asText(config.agg) || (asText(config.formula) ? 'formula' : 'sum')
);

const isFormula = (config: MeasureLike): boolean => measureAgg(config).toLowerCase() === 'formula';

/** The identifier a measure has when it declares neither `alias` nor `id`. */
const defaultMeasureId = (config: MeasureLike): string => {
    const field = asText(config.field);
    if (!field) return '';
    return isFormula(config) ? field : `${field}_${measureAgg(config)}`;
};

/** A measure's identifier: its `alias`, else its `id`, else its field and aggregation. */
export function getMeasureId(config: unknown): string {
    if (!config || typeof config !== 'object') return '';
    const measure = config as MeasureLike;
    return asText(measure.alias) || asText(measure.id) || defaultMeasureId(measure);
}

/** The column a server returns one measure in: it names a measure by its `alias`, not by its `id`. */
function serverMeasureId(config: unknown): string {
    if (!config || typeof config !== 'object') return '';
    const measure = config as MeasureLike;
    return (isFormula(measure) ? '' : asText(measure.alias)) || defaultMeasureId(measure);
}

/**
 * The columns a server returns the measures in. Only measures that would share a column are named by
 * their `id`, so this needs the whole list.
 */
export function getServerMeasureIds(configs: readonly unknown[]): string[] {
    const ids = configs.map((config) => serverMeasureId(config).toLowerCase());
    const named = configs.map((config, index) => {
        const measure = (config || {}) as MeasureLike;
        const isShared = Boolean(ids[index]) && ids.indexOf(ids[index]) !== ids.lastIndexOf(ids[index]);
        return isShared && !isFormula(measure) && !asText(measure.alias) && asText(measure.id)
            ? { ...measure, alias: asText(measure.id) }
            : config;
    });
    return makeUnique(named, serverMeasureId).map(serverMeasureId);
}

/**
 * Give every measure its own identifier. The first measure keeps its identifier, so saved sorts,
 * views and formulas still name it. A later one with the same identifier gets `<identifier>_2`,
 * `_3`, and so on. Databases compare names without case, so this does too.
 *
 * Returns the same list when nothing is repeated.
 */
export function withUniqueMeasureIds<T>(configs: readonly T[]): T[] {
    return makeUnique(configs, getMeasureId);
}

function makeUnique<T>(configs: readonly T[], idOf: (config: unknown) => string): T[] {
    const ids = configs.map(idOf);
    const declared = new Set(ids.map((id) => id.toLowerCase()));
    if (declared.size === ids.length) return configs as T[];
    const used = new Set<string>();
    return configs.map((config, index) => {
        const id = ids[index];
        if (!id) return config;
        if (!used.has(id.toLowerCase())) {
            used.add(id.toLowerCase());
            return config;
        }
        let suffix = 2;
        while (declared.has(`${id}_${suffix}`.toLowerCase()) || used.has(`${id}_${suffix}`.toLowerCase())) suffix += 1;
        const unique = `${id}_${suffix}`;
        used.add(unique.toLowerCase());
        const measure = config as MeasureLike;
        return {
            ...config,
            id: unique,
            alias: unique,
            // The server names a formula's column by its field.
            ...(isFormula(measure) ? { field: unique, label: measure.label || measure.field } : {}),
        };
    });
}

/**
 * The measure shown in a column, whose identifier is the measure's own, after a pivot member
 * (`2025_revenue_sum`) or a total prefix. The longest identifier wins, so `gross_revenue_sum`
 * is never taken for `revenue_sum`.
 */
export function findMeasureConfig<T>(columnId: unknown, configs: readonly T[] | null | undefined): T | null {
    if (typeof columnId !== 'string' || !columnId || !Array.isArray(configs)) return null;
    const column = columnId.toLowerCase();
    const longestMatch = (candidatesOf: (measure: MeasureLike) => string[]): T | null => {
        let best: T | null = null;
        let bestLength = 0;
        for (const config of configs as readonly T[]) {
            if (!config || typeof config !== 'object') continue;
            for (const candidate of candidatesOf(config as MeasureLike)) {
                const id = candidate.toLowerCase();
                if (id.length > bestLength && (column === id || column.endsWith(`_${id}`))) {
                    best = config;
                    bestLength = id.length;
                }
            }
        }
        return best;
    };
    return longestMatch((measure) => {
        const own = [asText(measure.alias), asText(measure.id), getMeasureId(measure)];
        return isFormula(measure) && asText(measure.field)
            ? [...own, asText(measure.field), `${asText(measure.field)}_formula`]
            : own;
    // A server names a measure that has an `id` but no `alias` by its field and aggregation.
    }) || longestMatch((measure) => [defaultMeasureId(measure)]);
}

/** Whether a column shows this measure rather than another one of the list. */
export function isMeasureColumn(columnId: unknown, config: unknown, configs: readonly unknown[] | null | undefined): boolean {
    const id = getMeasureId(config);
    if (!id) return false;
    const owner = findMeasureConfig(columnId, configs && configs.length ? configs : [config]);
    return getMeasureId(owner) === id;
}
