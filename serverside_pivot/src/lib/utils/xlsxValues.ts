import { isWireDecimal } from '../runtime/streamingTypes';

export type XlsxLargeNumbers = 'text' | 'number';

export function normalizeXlsxLargeNumbers(value: unknown): XlsxLargeNumbers {
    if (value === undefined) return 'text';
    if (value === 'text' || value === 'number') return value;
    throw new TypeError("xlsxLargeNumbers must be 'text' or 'number'");
}

/** Convert exact numeric values to a SheetJS cell without coercing ordinary strings. */
export function xlsxCellValue(value: unknown, mode: XlsxLargeNumbers): unknown {
    if (typeof value === 'number' && Number.isInteger(value) && Math.abs(value) >= 1e15) {
        if (mode === 'text') return String(value);
        const rounded = Number(value.toPrecision(15));
        return Number.isFinite(rounded) ? rounded : String(value);
    }
    const integer = typeof value === 'bigint';
    const text = integer ? String(value) : (isWireDecimal(value) ? value.__decimal__ : null);
    if (text === null) return value;

    const match = /^([+-]?)(\d+)(?:\.(\d+))?$/.exec(text);
    if (!match) return text;
    const [, sign, whole, fraction = ''] = match;
    const digits = (whole + fraction).replace(/^0+/, '');
    const large = digits.replace(/0+$/, '').length > 15 || (integer && digits.length > 15);
    if (large && mode === 'text') return text;

    let numeric = Number(text);
    if (large && digits.length > 15) {
        // Round the decimal digits before converting, including ties in either direction.
        const coefficient = Number(digits.slice(0, 15)) + (digits[15] >= '5' ? 1 : 0);
        numeric = Number(`${sign}${coefficient}e${digits.length - fraction.length - 15}`);
    }
    return Number.isFinite(numeric) && (numeric !== 0 || !digits) ? numeric : text;
}
