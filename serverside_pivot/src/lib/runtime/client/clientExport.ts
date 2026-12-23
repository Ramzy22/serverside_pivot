/**
 * Files built in the browser: CSV, TSV, JSON, HTML and the cells of an Excel sheet.
 * `clientPivotTransport.ts` loads this module when someone exports.
 */
import type { JsonObject } from '../runtimeContract';
import type { ClientCoreResult } from '../core/clientCoreRuntime';
import { ClientResponsePostProcessor, formatColHeader } from './clientResponsePostProcessor';
import type { ClientExecutedDataset, LogicalPivotPlan } from './types';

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

function escapeHtml(value: string): string {
    return value
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
}
