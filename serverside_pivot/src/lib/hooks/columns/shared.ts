import type { InteropValue } from '../interop';
import React from 'react';

export const applyMeasureHeaderGroups = (cols: InteropValue, idPrefix = '') => {
    if (!Array.isArray(cols) || cols.length === 0) return cols;

    const hasAnyGroup = cols.some((col) => col && !col.columns && col.meta && col.meta.headerGroup);
    if (!hasAnyGroup) return cols;

    const grouped: InteropValue[] = [];
    let groupCounter = 0;
    let idx = 0;
    while (idx < cols.length) {
        const col = cols[idx];
        const groupLabel = col && !col.columns && col.meta ? col.meta.headerGroup : null;
        if (!groupLabel) {
            grouped.push(col);
            idx += 1;
            continue;
        }

        const runCols = [col];

        let nextIdx = idx + 1;
        while (nextIdx < cols.length) {
            const nextCol = cols[nextIdx];
            const nextLabel = nextCol && !nextCol.columns && nextCol.meta ? nextCol.meta.headerGroup : null;
            if (nextLabel !== groupLabel) break;
            runCols.push(nextCol);
            nextIdx += 1;
        }
        groupCounter += 1;
        grouped.push({
            id: `__measure_group__${idPrefix ? `${idPrefix}_` : ''}${groupCounter}_${groupLabel}`,
            header: groupLabel,
            headerVal: groupLabel,
            enablePinning: true,
            meta: {
                isMeasureGroup: true,
                preserveHeaderLabel: true,
                headerGroupLabel: groupLabel,
            },
            columns: runCols,
        });
        idx = nextIdx;
    }
    return grouped;
};

export const HIERARCHY_INDENT_PX = 32;

export const debugLog = process.env.NODE_ENV !== 'production'
    ?  (...args: InteropValue[]) => console.log('[pivot-grid]', ...args)
    : () => {};
