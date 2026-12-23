import { useCallback, useState } from 'react';
import { normalizeDataBarMaximums, normalizeDataBarVariant } from '../utils/dataBars';

/**
 * useFormatState — extracts formatting/display state from DashTanstackPivot.
 *
 * Covers: color scale, data bars, font, decimal, number format, cell format
 * rules, zoom, and hovered row path.
 */
export interface FormatStateOptions {
    normalizedInitialDecimalPlaces: number | null;
    normalizedInitialDefaultValueFormat: string;
    normalizedInitialNumberGroupSeparator: string;
}

export function useFormatState({
    normalizedInitialDecimalPlaces,
    normalizedInitialDefaultValueFormat,
    normalizedInitialNumberGroupSeparator,
}: FormatStateOptions) {
    const [colorScaleMode, updateColorScaleMode] = useState('off');
    // null preserves the global scope of older saved views. A selection is
    // captured when the user applies a scale, not read from later selections.
    const [colorScaleColumns, setColorScaleColumns] = useState<string[] | null>(null);
    const setColorScaleMode = useCallback((mode: string, columns: string[] | null = null) => {
        updateColorScaleMode(mode);
        setColorScaleColumns(Array.isArray(columns) && columns.length > 0
            ? [...new Set(columns.filter((column: string) => typeof column === 'string'))] : null);
    }, []);

    const [colorPalette, setColorPalette] = useState('redGreen');
    const [dataBarsColumns, setDataBarsColumns] = useState(new Set<string>());
    const [dataBarVariant, updateDataBarVariant] = useState('fill');
    const setDataBarVariant = useCallback((value: React.SetStateAction<string>) => {
        updateDataBarVariant(previous => normalizeDataBarVariant(
            typeof value === 'function' ? value(previous) : value
        ));
    }, []);

    const [dataBarMaximums, updateDataBarMaximums] = useState<Record<string, number>>({});
    const setDataBarMaximums = useCallback((value: React.SetStateAction<Record<string, number>>) => {
        updateDataBarMaximums(previous => normalizeDataBarMaximums(
            typeof value === 'function' ? value(previous) : value
        ));
    }, []);

    // Font / display controls
    const [fontFamily, setFontFamily] = useState("'Inter', system-ui, sans-serif");
    const [fontSize, setFontSize] = useState('14px');
    const [decimalPlaces, setDecimalPlaces] = useState(normalizedInitialDecimalPlaces);
    const [defaultValueFormat, setDefaultValueFormat] = useState(normalizedInitialDefaultValueFormat);
    const [numberGroupSeparator, setNumberGroupSeparator] = useState(normalizedInitialNumberGroupSeparator);
    const [columnDecimalOverrides, setColumnDecimalOverrides] = useState<Record<string, number>>({});
    const [columnFormatOverrides, setColumnFormatOverrides] = useState<Record<string, string>>({});
    const [columnGroupSeparatorOverrides, setColumnGroupSeparatorOverrides] = useState<Record<string, string>>({});
    const [cellFormatRules, setCellFormatRules] = useState<Record<string, unknown>>({});
    const [hoveredRowPath, setHoveredRowPath] = useState<string | null>(null);
    const [zoomLevel, setZoomLevel] = useState(100);

    return {
        colorScaleMode, setColorScaleMode,
        colorScaleColumns, setColorScaleColumns,
        colorPalette, setColorPalette,
        dataBarsColumns, setDataBarsColumns,
        dataBarMaximums, setDataBarMaximums,
        dataBarVariant, setDataBarVariant,
        fontFamily, setFontFamily,
        fontSize, setFontSize,
        decimalPlaces, setDecimalPlaces,
        defaultValueFormat, setDefaultValueFormat,
        numberGroupSeparator, setNumberGroupSeparator,
        columnDecimalOverrides, setColumnDecimalOverrides,
        columnFormatOverrides, setColumnFormatOverrides,
        columnGroupSeparatorOverrides, setColumnGroupSeparatorOverrides,
        cellFormatRules, setCellFormatRules,
        hoveredRowPath, setHoveredRowPath,
        zoomLevel, setZoomLevel,
    };
}
