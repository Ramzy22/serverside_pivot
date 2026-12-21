import type { InteropValue } from '../interop';
import { GRAND_TOTAL_ROW_ID } from './constants';

export const isGrandTotalRow = (row: InteropValue) => {
    if (!row || typeof row !== 'object') return false;

    const target = row.original && typeof row.original === 'object' ? row.original : row;
    if (!target._isTotal && !target.__isGrandTotal__ && Array.isArray(target._pathFields) && target._pathFields.length) {
        return false;
    }
    return !!(
        target.__isGrandTotal__ === true ||
        target._path === GRAND_TOTAL_ROW_ID ||
        target._id === 'Grand Total' ||
        row.id === GRAND_TOTAL_ROW_ID ||
        (target._isTotal && !target.__isSubtotal__ && !target._isTabularSubtotal && !target._isSubtotalFooter && (!target._path || target._path === GRAND_TOTAL_ROW_ID))
    );
};

export const isSubtotalRow = (row: InteropValue) => {
    if (!row || typeof row !== 'object') return false;

    const target = row.original && typeof row.original === 'object' ? row.original : row;
    return !!(
        target.__isSubtotal__ === true ||
        target._isTabularSubtotal === true ||
        target._isSubtotalFooter === true ||
        (target._path && String(target._path).includes('__subtotal__')) ||
        (target._isTotal && !isGrandTotalRow(target))
    );
};
