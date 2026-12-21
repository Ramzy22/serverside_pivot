import type { InteropValue } from '../interop';
import { canonicalRowKey, encodedGridRowId } from '../../runtime/rowIdentity';
import { isGrandTotalRow } from './totals';

// ─── Transport Data Normalization ──────────────────────────────────────────

export const coerceTransportNumber = (value: unknown, fallback: number | null = null) => {
    if (value === null || value === undefined || value === '') return fallback;

    const numeric = Number(value);
    return Number.isFinite(numeric) ? numeric : fallback;
};

export const isColSchemaTransportColumn = (column: InteropValue) => {
    const columnId = column && typeof column === 'object' ? column.id : column;
    return String(columnId || '').trim() === '__col_schema';
};

export const extractColSchemaFromTransportColumns = (columns: InteropValue) => {
    if (!Array.isArray(columns)) return null;

    const schemaEntry = columns.find((column) => (
        column
        && typeof column === 'object'
        && column.id === '__col_schema'
        && column.col_schema
        && typeof column.col_schema === 'object'
    ));
    return schemaEntry ? schemaEntry.col_schema : null;
};

export const normalizeTransportColumns = (columns: InteropValue, fallbackColumns: InteropValue[] = []) => {
    const sourceColumns = Array.isArray(columns)
        ? columns
        : (Array.isArray(fallbackColumns) ? fallbackColumns : []);
    return sourceColumns.filter((column) => !isColSchemaTransportColumn(column));
};

export const normalizeRuntimeDataEnvelope = (payload: InteropValue, fallback: Record<string, InteropValue> = {}) => {
    const source = payload && typeof payload === 'object' ? payload : {};
    const sourceStateEpoch = source.stateEpoch !== undefined ? source.stateEpoch : source.state_epoch;
    const fallbackStateEpoch = fallback.stateEpoch !== undefined ? fallback.stateEpoch : fallback.state_epoch;
    const rawAvailableFields = Array.isArray(source.availableFields)
        ? source.availableFields
        : (Array.isArray(source.available_fields) ? source.available_fields : null);

    const availableFields = rawAvailableFields !== null
        ? rawAvailableFields.filter(Boolean).map(String)
        : (Array.isArray(fallback.availableFields) ? fallback.availableFields : null);
    const colSchema = (
        source.colSchema
        || source.col_schema
        || extractColSchemaFromTransportColumns(source.columns)
        || fallback.colSchema
        || fallback.col_schema
        || extractColSchemaFromTransportColumns(fallback.columns)
        || null
    );
    const dataOffset = coerceTransportNumber(source.dataOffset, coerceTransportNumber(fallback.dataOffset, 0)) ?? 0;
    const rowMeta = source.rowMeta && typeof source.rowMeta === 'object' && !Array.isArray(source.rowMeta) ? source.rowMeta : null;
    const data = Array.isArray(source.data) ? source.data : (Array.isArray(fallback.data) ? fallback.data : []);
    return {
        data: rowMeta && Array.isArray(source.data) ? data.map((row: InteropValue, index: number) => {
            if (!row || typeof row !== 'object') return row;
            const id = isGrandTotalRow(row) ? '__grand_total__' : encodedGridRowId(row) ?? (row._path || row.id || String(dataOffset + index));
            if (!Object.prototype.hasOwnProperty.call(rowMeta, id)) return row;
            const meta = rowMeta[id];
            return meta && typeof meta === 'object' && !Array.isArray(meta) ? { ...row, _rowMeta: meta } : row;
        }) : data,
        rowCount: coerceTransportNumber(source.rowCount, coerceTransportNumber(fallback.rowCount, null)),
        columns: normalizeTransportColumns(source.columns, fallback.columns),
        availableFields,
        colSchema,
        dataOffset,
        dataVersion: coerceTransportNumber(source.dataVersion, coerceTransportNumber(fallback.dataVersion, 0)),
        stateEpoch: coerceTransportNumber(sourceStateEpoch, coerceTransportNumber(fallbackStateEpoch, null)),
    };
};

export const resolveTransportRowId = (row: InteropValue) => {
    if (!row || typeof row !== 'object') return null;
    if (isGrandTotalRow(row)) {
        return '__grand_total__';
    }
    if (row._path !== undefined && row._path !== null && row._path !== '') return String(row._path);
    if (row.id !== undefined && row.id !== null && row.id !== '') return String(row.id);
    if (row._id !== undefined && row._id !== null && row._id !== '') return String(row._id);
    return null;
};

export const applyRuntimePatchEnvelope = (patch: InteropValue, fallback: Record<string, InteropValue> = {}) => {
    const source = patch && typeof patch === 'object' ? patch : {};
    const previousState = fallback && typeof fallback === 'object' ? fallback : {};
    const previousData = Array.isArray(previousState.data) ? previousState.data : [];
    const patchRows = Array.isArray(source.rows) ? source.rows.filter((row: InteropValue) => row && typeof row === 'object') : [];

    if (patchRows.length === 0) {
        return normalizeRuntimeDataEnvelope({
            data: previousData,
            rowCount: source.rowCount,
            columns: source.columns,
            colSchema: source.colSchema || source.col_schema,
            dataOffset: source.dataOffset,
            dataVersion: source.dataVersion,
            stateEpoch: source.stateEpoch !== undefined ? source.stateEpoch : source.state_epoch,
        }, previousState);
    }

    // Display paths can collide. Only use a legacy path when it identifies a
    // single visible row. Keep the display paths sent to the server unchanged.
    const uniquePaths = new Map<string, number>();
    const byKey = new Map<string, number>();
    const patchKey = (row: InteropValue) => {
        const key = canonicalRowKey(row) || encodedGridRowId(row);
        return key ? JSON.stringify([key, row._measureId, Boolean(row._isTotal)]) : null;
    };
    previousData.forEach((row: InteropValue, index: number) => {
        const id = resolveTransportRowId(row);
        if (id) uniquePaths.set(id, uniquePaths.has(id) ? -1 : index);
        const key = patchKey(row);
        if (key) byKey.set(key, byKey.has(key) ? -1 : index);
    });
    const mergedData = previousData.slice();
    patchRows.forEach((row: InteropValue) => {
        const key = patchKey(row);
        const index = key ? byKey.get(key) : uniquePaths.get(resolveTransportRowId(row) ?? '');
        if (index === undefined || index < 0) return;
        mergedData[index] = { ...mergedData[index], ...row };
    });

    return normalizeRuntimeDataEnvelope({
        data: mergedData,
        rowCount: source.rowCount,
        columns: source.columns,
        colSchema: source.colSchema || source.col_schema,
        dataOffset: source.dataOffset,
        dataVersion: source.dataVersion,
        stateEpoch: source.stateEpoch !== undefined ? source.stateEpoch : source.state_epoch,
    }, previousState);
};

export const mergeSparseColSchema = (previousSchema: InteropValue, incomingSchema: InteropValue, fallbackSize = 140) => {
    if (!incomingSchema || typeof incomingSchema !== 'object') return previousSchema;

    const totalRaw = coerceTransportNumber(incomingSchema.total_center_cols);
    if (totalRaw === null || totalRaw < 0) return previousSchema;

    const total = Math.max(0, Math.floor(totalRaw));
    const sameLayout = !incomingSchema.layoutRevision
        || incomingSchema.layoutRevision === previousSchema?.layoutRevision;

    const nextColumns = Array.from({ length: total }, (_, index) => {
        const previousColumn = sameLayout && previousSchema
            && previousSchema.total_center_cols === total
            && Array.isArray(previousSchema.columns)
            ? previousSchema.columns[index]
            : null;
        return previousColumn || null;
    });

    for (const rawColumn of (Array.isArray(incomingSchema.columns) ? incomingSchema.columns : [])) {
        if (!rawColumn || typeof rawColumn !== 'object') continue;

        const indexRaw = coerceTransportNumber(rawColumn.index);
        if (indexRaw === null) continue;

        const index = Math.floor(indexRaw);
        if (index < 0 || index >= total) continue;
        nextColumns[index] = {
            ...rawColumn,
            index,
            size: coerceTransportNumber(rawColumn.size, fallbackSize),
        };
    }

    return {
        total_center_cols: total,
        layoutRevision: incomingSchema.layoutRevision || previousSchema?.layoutRevision || null,
        columns: nextColumns,
    };
};

/**
 * The center-column window a sparse schema response delivered.
 *
 * The server sends the requested window in index order and then appends the
 * pinned columns it always includes (`[57..74, 0]` with column 0 pinned). The
 * window is the contiguous index run of the leading columns; an appended pinned
 * index never widens or shrinks it. Reading the last entry instead made the
 * window `57..57`, so a just-loaded block never covered the visible columns and
 * the viewport refetched it forever.
 */
export const deliveredSchemaWindow = (columns: InteropValue) => {
    const indexes = (Array.isArray(columns) ? columns : [])
        .map(column => coerceTransportNumber(column?.index))
        .filter((index): index is number => index !== null && Number.isInteger(index) && index >= 0);
    if (indexes.length === 0) return { start: null, end: null };
    const delivered = new Set(indexes);
    let start = indexes[0];
    let end = indexes[0];
    while (delivered.has(start - 1)) start -= 1;
    while (delivered.has(end + 1)) end += 1;
    return { start, end };
};

export const isSparseSchemaRangeLoaded = (schema: InteropValue, start: InteropValue, end: InteropValue) => {
    if (!schema || !Array.isArray(schema.columns)) return false;

    const total = Number.isFinite(Number(schema.total_center_cols))
        ? Math.max(0, Math.floor(Number(schema.total_center_cols)))
        : schema.columns.length;
    if (total === 0) return true;
    if (start === null || start === undefined || end === null || end === undefined) return false;

    const safeStart = Math.max(0, Math.min(Math.floor(start), total - 1));
    const safeEnd = Math.max(safeStart, Math.min(Math.floor(end), total - 1));
    for (let index = safeStart; index <= safeEnd; index += 1) {
        const entry = schema.columns[index];
        if (!entry || typeof entry.id !== 'string' || !entry.id) return false;
    }
    return true;
};
