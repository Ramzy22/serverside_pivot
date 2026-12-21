import type { PivotRuntimeRow } from '../../runtime/runtimeDomains';
import { canonicalRowKey, encodedGridRowId } from '../../runtime/rowIdentity';

export interface BlockWindow {
    colStart: number | null;
    colEnd: number | null;
    generation: number;
    expectedRows: number;
    offset: number;
}

export interface BlockContents {
    /** Each slot is addressed from the block boundary. Null means never delivered. */
    rows: (PivotRuntimeRow | null)[] | null;
    colStart?: number | null;
    colEnd?: number | null;
    generation?: number;
}

function rowMergeKey(row: PivotRuntimeRow, index: number): string {
    const canonical = canonicalRowKey(row);
    if (canonical) return JSON.stringify([canonical, row._measureId, Boolean(row._isTotal)]);
    const escaped = encodedGridRowId(row);
    if (escaped) return `grid:${escaped}`;
    if (typeof row._path === 'string' && row._path) return `path:${row._path}`;
    if (typeof row.id === 'string' && row.id) return `id:${row.id}`;
    if (typeof row._id === 'string' && row._id) return `gid:${row._id}`;
    if (typeof row.uuid === 'string' && row.uuid) return `uuid:${row.uuid}`;
    if (Number.isFinite(Number(row.__virtualIndex))) return `virtual:${Number(row.__virtualIndex)}`;
    return `__index__:${index}`;
}

/** Preserve horizontal measures by identity. Only combine vertical coverage
 * when the row layout and the delivered column window are the same. */
export function mergeRowWindow(
    previous: BlockContents | undefined,
    incoming: PivotRuntimeRow[],
    window: BlockWindow,
    overlay?: ((row: PivotRuntimeRow) => PivotRuntimeRow) | null,
) {
    const { offset, expectedRows, colStart, colEnd, generation } = window;
    const prior = previous?.rows;
    if (!prior && offset === 0 && incoming.length === expectedRows) {
        return { rows: overlay ? incoming.map(overlay) : incoming, complete: true };
    }
    const byKey = new Map<string, PivotRuntimeRow>();
    prior?.forEach((row, index) => {
        if (row) byKey.set(rowMergeKey(row, index), row);
    });

    const canExtend = prior?.length === expectedRows
        && previous?.generation === generation
        && previous.colStart === colStart && previous.colEnd === colEnd
        && incoming.length < expectedRows;
    const rows = canExtend ? prior.slice() : Array<PivotRuntimeRow | null>(expectedRows).fill(null);
    incoming.forEach((row, index) => {
        const slot = offset + index;
        const old = byKey.get(rowMergeKey(row, slot));
        // A source record is only valid for a leaf that still represents one record.
        let merged = row;
        if (old) {
            const { _sourceRow, ...previousValues } = old;
            merged = { ...previousValues, ...row };
        }
        rows[slot] = overlay ? overlay(merged) : merged;
    });
    return { rows, complete: rows.every(row => row !== null) };
}
