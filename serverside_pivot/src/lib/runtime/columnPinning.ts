import type { ColumnPinningState } from '@tanstack/react-table';

interface PinningOptions {
    layoutMode: string;
    pivotMode: string;
    rowFields: readonly string[];
    showReportConfigColumn?: boolean;
    immersiveMode?: boolean;
    showRowNumbers?: boolean;
}

export function reconcileColumnPins(previous: ColumnPinningState, options: PinningOptions): ColumnPinningState {
    const { layoutMode, pivotMode, rowFields } = options;
    const original = previous.left ?? [];
    const left = original.filter(id => id !== '__row_number__' && id !== '__report_config__');
    const hierarchy = left.indexOf('hierarchy');
    if (pivotMode === 'report' || (layoutMode === 'hierarchy' && rowFields.length > 0)) {
        if (hierarchy < 0) left.unshift('hierarchy');
        if (pivotMode === 'report' && options.showReportConfigColumn !== false && !options.immersiveMode) {
            left.splice(left.indexOf('hierarchy'), 0, '__report_config__');
        }
    } else if (hierarchy >= 0) {
        const pinned = new Set([...left, ...(previous.right ?? [])]);
        const replacements = layoutMode === 'outline' || layoutMode === 'tabular'
            ? rowFields.filter(id => id && !pinned.has(id)) : [];
        left.splice(hierarchy, 1, ...replacements);
    }
    if (options.showRowNumbers) left.unshift('__row_number__');
    return left.length === original.length && left.every((id, i) => id === original[i])
        ? previous : { ...previous, left };
}
