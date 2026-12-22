/** Reads a file the visitor picked. It is parsed in this tab and never uploaded. */
import type { Row } from './data';

export const MAX_ROWS = 100_000;
const DUCKDB = 'https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.29.0/+esm';

export interface Table { rows: Row[]; total: number }

/** Values the pivot can group or add up: dates become ISO text, big integers become numbers. */
function plain(value: unknown): string | number {
    if (value === null || value === undefined) return '';
    if (typeof value === 'number') return Number.isFinite(value) ? value : '';
    if (typeof value === 'bigint') return Number(value);
    if (typeof value === 'boolean') return value ? 'true' : 'false';
    if (value instanceof Date) return value.toISOString().slice(0, 10);
    return String(value);
}

const quote = (name: string): string => `"${name.replace(/"/g, '""')}"`;

let engine: Promise<any> | null = null;
function duckdb(): Promise<any> {
    engine ??= (async () => {
        const lib = await import(/* @vite-ignore */ DUCKDB);
        const bundle = await lib.selectBundle(lib.getJsDelivrBundles());
        const url = URL.createObjectURL(new Blob([`importScripts("${bundle.mainWorker}");`], { type: 'text/javascript' }));
        const database = new lib.AsyncDuckDB(new lib.VoidLogger(), new Worker(url));
        await database.instantiate(bundle.mainModule, bundle.pthreadWorker);
        URL.revokeObjectURL(url);
        return database;
    })().catch(error => { engine = null; throw error; });
    return engine;
}

async function readWithDuckDb(file: File, parquet: boolean): Promise<Table> {
    const database = await duckdb();
    const name = parquet ? 'visitor.parquet' : 'visitor.csv';
    await database.registerFileBuffer(name, new Uint8Array(await file.arrayBuffer()));
    const connection = await database.connect();
    try {
        const source = parquet ? `read_parquet('${name}')` : `read_csv_auto('${name}', sample_size = -1)`;
        const columns: { column_name: string; column_type: string }[] =
            (await connection.query(`DESCRIBE SELECT * FROM ${source}`)).toArray().map((row: any) => row.toJSON());
        // Decimals and wide integers become doubles, and dates become text, so JavaScript reads them as shown.
        const select = columns.map(({ column_name: column, column_type: type }) =>
            /^(DECIMAL|U?BIGINT|U?HUGEINT)/.test(type) ? `${quote(column)}::DOUBLE AS ${quote(column)}`
                : /^(DATE|TIME|INTERVAL)/.test(type) ? `${quote(column)}::VARCHAR AS ${quote(column)}`
                    : quote(column)).join(', ');
        const total = Number((await connection.query(`SELECT count(*)::DOUBLE AS n FROM ${source}`)).toArray()[0].n);
        const result = await connection.query(`SELECT ${select} FROM ${source} LIMIT ${MAX_ROWS}`);
        const rows = result.toArray().map((row: any) =>
            Object.fromEntries(Object.entries(row.toJSON()).map(([key, value]) => [key, plain(value)])));
        return { rows, total };
    } finally {
        await connection.close();
        await database.dropFile(name);
    }
}

async function readExcel(file: File): Promise<Table> {
    const { read, utils } = await import('xlsx');
    const book = read(await file.arrayBuffer(), { cellDates: true });
    const records = utils.sheet_to_json<Record<string, unknown>>(book.Sheets[book.SheetNames[0]], { defval: null });
    return {
        rows: records.slice(0, MAX_ROWS).map(record =>
            Object.fromEntries(Object.entries(record).map(([key, value]) => [key, plain(value)]))),
        total: records.length,
    };
}

export async function readFile(file: File): Promise<Table> {
    const kind = file.name.split('.').pop()?.toLowerCase();
    let table: Table;
    if (kind === 'csv' || kind === 'tsv' || kind === 'txt') table = await readWithDuckDb(file, false);
    else if (kind === 'parquet') table = await readWithDuckDb(file, true);
    else if (kind === 'xlsx' || kind === 'xls') table = await readExcel(file);
    else throw new Error('Choose a CSV, Excel or Parquet file.');
    if (!table.rows.length) throw new Error('This file has no rows.');
    return table;
}

/** A first layout for an unknown table: group by the text columns with few values, and add up the numbers. */
export function firstLayout(rows: Row[]) {
    const sample = rows.slice(0, 5000);
    const fields = Object.keys(rows[0]);
    const numeric = fields.filter(field => {
        const values = sample.map(row => row[field]).filter(value => value !== '');
        return values.length > 0 && values.every(value => typeof value === 'number');
    });
    const distinct = (field: string) => new Set(sample.map(row => row[field])).size;
    const looksLikeKey = (field: string) => /(^|_|\s)(id|key|code|zip|year|month)$/i.test(field);
    const groups = fields.filter(field => !numeric.includes(field)).map(field => ({ field, n: distinct(field) }))
        .filter(({ n }) => n > 1 && n <= Math.max(50, sample.length / 5)).sort((a, b) => a.n - b.n);
    const measures = numeric.filter(field => !looksLikeKey(field)).slice(0, 3);
    return {
        fields,
        rowFields: (groups.length ? groups.slice(0, 2).map(group => group.field) : fields.slice(0, 1)),
        valConfigs: measures.length
            ? measures.map(field => ({ field, agg: 'sum', label: field }))
            : [{ field: fields[0], agg: 'count', label: 'Rows' }],
    };
}
