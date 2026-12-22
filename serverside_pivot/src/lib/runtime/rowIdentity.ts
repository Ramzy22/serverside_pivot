/**
 * One row identity for the whole frontend (REQ-ID-001).
 *
 * The canonical key is the typed path encoded by `CanonicalPathCodec`
 * (`_rowKey` from the core, `_canonicalPath` from the live engine; same
 * encoding, "[]" for the grand total). Display paths (`a|||b`) are ambiguous:
 * NULL and "" render alike and members may contain the separator, so they are
 * used only for rows that carry no canonical key (legacy responses).
 */

type RowLike = { [key: string]: unknown } | null | undefined;
const GRID_PATH_PREFIX = '@pivot-path:';

/** Keep ordinary grid IDs compatible and escape paths that collide when joined. */
export function gridPathKey(path: readonly (string | null)[]): string {
    const joined = path.map(value => value ?? '').join('|||');
    if (path.some(value => value === null || value === '' || value === 'null' || value === '__null__' || value.includes('|||')
        || value.startsWith('|') || value.endsWith('|'))
        || Object.prototype.hasOwnProperty.call(Object.prototype, joined) || joined.startsWith(GRID_PATH_PREFIX)
        || ['__ALL__', '__COLLAPSED__', '__grand_total__', '__color_scale_stats__'].includes(path[0] ?? '')) {
        return `${GRID_PATH_PREFIX}${encodeURIComponent(JSON.stringify(path))}`;
    }
    return joined;
}

export function readGridPathKey(key: string): (string | null)[] | undefined {
    if (!key.startsWith(GRID_PATH_PREFIX)) return undefined;
    try {
        const path: unknown = JSON.parse(decodeURIComponent(key.slice(GRID_PATH_PREFIX.length)));
        return Array.isArray(path) && path.every(value => value === null || typeof value === 'string') ? path : undefined;
    } catch {
        return undefined;
    }
}

/** Whether a raw source value is one member of a row key. */
export type RowKeyMember = (raw: unknown) => boolean;

/** An instant as text without the spellings that do not change it ("T" or " ", "Z", trailing zeros). */
function instantText(value: unknown): string {
    const text = value instanceof Date && Number.isFinite(value.getTime()) ? value.toISOString() : String(value);
    const plain = text.trim().replace(' ', 'T').replace(/(Z|\+00:00)$/, '').replace(/(\.\d*?)0+$/, '$1').replace(/\.$/, '');
    return plain.includes('T') ? plain : `${plain}T00:00:00`;
}

const floatNames: { [name: string]: number } = { inf: Infinity, '-inf': -Infinity };

/** One `CanonicalScalarCodec` payload, or undefined when it is malformed. */
function readScalar(encoded: unknown): RowKeyMember | undefined {
    if (typeof encoded !== 'string') return undefined;
    const payload = JSON.parse(encoded) as { type?: unknown; value?: unknown; version?: unknown } | null;
    if (!payload || typeof payload !== 'object' || payload.version !== 1) return undefined;
    const { type, value } = payload;
    if (type === 'none') return value === null ? raw => raw === null || raw === undefined : undefined;
    if (type === 'bool') return typeof value === 'boolean' ? raw => raw === value : undefined;
    if (typeof value !== 'string') return undefined;
    if (type === 'str') return raw => raw === value;
    if (type === 'date' || type === 'datetime') {
        const expected = instantText(value);
        return raw => (typeof raw === 'string' || raw instanceof Date) && instantText(raw) === expected;
    }
    if (type === 'int') {
        if (!/^-?\d+$/.test(value)) return undefined;
        return raw => (typeof raw === 'bigint' ? raw === BigInt(value) : typeof raw === 'number' && raw === Number(value)
            && (Number.isSafeInteger(raw) || String(raw) === value)); // 2^53 and 2^53 + 1 are one double
    }
    if (type === 'float' || type === 'decimal') {
        const expected = floatNames[value] ?? (value.trim() ? Number(value) : NaN);
        if (Number.isNaN(expected)) return undefined;
        return raw => (typeof raw === 'number' || typeof raw === 'bigint' ? Number(raw) === expected
            : type === 'decimal' && typeof raw === 'string' && raw.trim() !== '' && Number(raw) === expected);
    }
    return undefined;
}

/**
 * The members of a row key: `CanonicalPathCodec`, or an escaped grid ID, whose members are text.
 * Undefined means that the key is malformed: it names no row, so never fall back to a wider selection.
 */
export function readRowKey(key: string): RowKeyMember[] | undefined {
    if (key.startsWith(GRID_PATH_PREFIX)) {
        return readGridPathKey(key)?.map(text => raw => (raw === null || raw === undefined ? text === null : String(raw) === text));
    }
    try {
        const path: unknown = JSON.parse(key);
        if (!Array.isArray(path)) return undefined;
        const members = path.map(readScalar);
        return members.every((member): member is RowKeyMember => member !== undefined) ? members : undefined;
    } catch {
        return undefined;
    }
}

/** Grid transports may add layout rows with their own IDs, such as subtotal footers. */
export function encodedGridRowId(row: RowLike): string | undefined {
    if (!row || !Array.isArray(row._pathFields) || !row._pathFields.length || row._isTotal || row._measureId) return undefined;
    const values: unknown[] = Array.isArray(row._pivotPath) ? row._pivotPath : row._pathFields.map((field: string) => row[field]);
    const key = gridPathKey(values.map(value => value == null ? null : String(value)));
    return key.startsWith(GRID_PATH_PREFIX) ? key : undefined;
}

export function canonicalRowKey(row: RowLike): string {
    if (!row) return '';
    const key = row._rowKey ?? row._canonicalPath;
    return typeof key === 'string' ? key : '';
}

/** The display path, or null when the row has none ("" is a real, ambiguous display path). */
export function displayRowKey(row: RowLike): string | null {
    if (!row) return null;
    const key = row._path ?? row._id;
    return key === null || key === undefined ? null : String(key);
}

/** The key to index and look up a row by: canonical when known, else its display path. */
export function rowIdentity(row: RowLike): string {
    return canonicalRowKey(row) || displayRowKey(row) || '';
}

/** Display keys shared by more than one canonical row in a frame (they cannot identify a row). */
export function ambiguousDisplayKeys(rows: RowLike[]): Set<string> {
    const owners = new Map<string, string>();
    const ambiguous = new Set<string>();
    for (const row of rows) {
        const display = displayRowKey(row);
        const canonical = canonicalRowKey(row);
        if (display === null || !canonical) continue;
        const owner = owners.get(display);
        if (owner === undefined) owners.set(display, canonical);
        else if (owner !== canonical) ambiguous.add(display);
    }
    return ambiguous;
}
