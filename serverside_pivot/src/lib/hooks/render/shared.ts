import type { InteropValue } from '../interop';

export const HEADER_FORMATTING_RESERVED_KEYS = new Set([
    'default', 'defaultStyle', 'all', '*', 'columns', 'byColumn', 'columnStyles', 'rules', 'headerRules',
]);

export const resolveHeaderRowSpan = (header: InteropValue) => {
    if (!header) return 1;
    if (Number.isFinite(header.rowSpan) && header.rowSpan > 1) return header.rowSpan;
    if (!header.isPlaceholder) return 1;
    let span = 1;
    let current = header;
    while (
        current
        && current.isPlaceholder
        && Array.isArray(current.subHeaders)
        && current.subHeaders.length === 1
    ) {
        span += 1;
        current = current.subHeaders[0];
    }
    return span;
};
