import type { InteropValue } from '../interop';
import { resolveColumnSortOptions, shouldUseAbsoluteSort } from '../../utils/sorting';
import { isGrandTotalRow } from '../usePivotNormalization';
import type { ColumnDefsOptions } from './options';

export function createSorting(
    options: ColumnDefsOptions,
) {
    const { sortOptions, sorting, serverSide } = options;

    // Enhanced Sorting Logic (Tree-aware + Natural + Customization)
    const customSortingFn = (rowA: InteropValue, rowB: InteropValue, columnId: string) => {
        try {
            // Safety check for loading rows (server-side)
            if (!rowA.original || !rowB.original) return 0;

            // 1. Special handling for grand total - it should always be at the end
            // Check multiple ways to identify the grand total
            const aIsGrandTotal = isGrandTotalRow(rowA);
            const bIsGrandTotal = isGrandTotalRow(rowB);

            // If one is grand total and the other is not, grand total goes last
            if (aIsGrandTotal && !bIsGrandTotal) return 1;
            if (!aIsGrandTotal && bIsGrandTotal) return -1;

            // If both are grand totals, they are equal
            if (aIsGrandTotal && bIsGrandTotal) return 0;

            // 2. Regular totals (but not grand total) should come after non-totals
            const aIsRegularTotal = (rowA.original && rowA.original._isTotal) && !aIsGrandTotal;
            const bIsRegularTotal = (rowB.original && rowB.original._isTotal) && !bIsGrandTotal;

            if (aIsRegularTotal && !bIsRegularTotal) return 1;
            if (!aIsRegularTotal && bIsRegularTotal) return -1;

            // Both are regular totals (not grand totals) - they can be equal for sorting purposes
            if (aIsRegularTotal && bIsRegularTotal) return 0;

            // 2. Column-Specific Customization
            const valA = rowA.getValue(columnId);
            const valB = rowB.getValue(columnId);
            const colSortOptions = resolveColumnSortOptions(sortOptions, columnId);
            const isNatural = colSortOptions.naturalSort !== undefined ? colSortOptions.naturalSort : (sortOptions.naturalSort !== false);
            const isCaseSensitive = colSortOptions.caseSensitive !== undefined ? colSortOptions.caseSensitive : sortOptions.caseSensitive;
            const useAbsoluteSort = shouldUseAbsoluteSort(sorting, sortOptions, columnId);

            if (useAbsoluteSort) {
                const numA = Number(valA);
                const numB = Number(valB);
                const aIsFinite = Number.isFinite(numA);
                const bIsFinite = Number.isFinite(numB);
                if (aIsFinite && bIsFinite) {
                    const absDiff = Math.abs(numA) - Math.abs(numB);
                    if (absDiff !== 0) return absDiff;
                    return numA - numB;
                }
                if (aIsFinite && !bIsFinite) return -1;
                if (!aIsFinite && bIsFinite) return 1;
            }

            if (isNatural) {
                const sensitivity = isCaseSensitive ? 'variant' : 'base';
                return new Intl.Collator(undefined, { numeric: true, sensitivity }).compare(String(valA || ''), String(valB || ''));
            }

            // Default Alphanumeric with configured sensitivity
            const defaultSensitivity = isCaseSensitive ? 'variant' : 'base';
            return String(valA || '').localeCompare(String(valB || ''), undefined, { numeric: true, sensitivity: defaultSensitivity });
        } catch (err) {
            console.error('Sorting error:', err);
            return 0;
        }
    };

    const sortingFn = serverSide ? 'auto' : customSortingFn;
    return { sortingFn };
}
