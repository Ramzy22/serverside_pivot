import { useCallback, useMemo } from 'react';

/** @type {Record<string, any>} */
const COLOR_PALETTES = {
  redGreen: { low: [248, 105, 107], high: [99, 190, 123], darkLow: '#5c0001', darkHigh: '#1a4d2a' },
  greenRed: { low: [99, 190, 123], high: [248, 105, 107], darkLow: '#1a4d2a', darkHigh: '#5c0001' },
  blueWhite: { low: [65, 105, 225], high: [255, 255, 255], darkLow: '#0d2b6e', darkHigh: '#333' },
  yellowBlue: { low: [255, 220, 0], high: [30, 90, 200], darkLow: '#5a4700', darkHigh: '#0a2a6e' },
  orangePurp: { low: [255, 140, 0], high: [120, 50, 200], darkLow: '#5c3000', darkHigh: '#2a0060' },
};

const DARK_TEXT = '#111827';
const LIGHT_TEXT = '#ffffff';
// Mid-tones where neither of the two above reaches AA always do with black.
const BLACK_TEXT = '#000000';
// WCAG AA for normal text.
const READABLE_CONTRAST = 4.5;

/**
 * Reads #rgb, #rrggbb, rgb() or rgba() as [red, green, blue], with the alpha
 * last when it is below 1, or null.
 * @param {any} value @returns {number[] | null}
 */
export function parseRgb(value) {
  if (typeof value !== 'string') return null;
  const text = value.trim();
  const hex = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i.exec(text);
  if (hex) {
    const digits = hex[1].length === 3 ? hex[1].split('').map(digit => digit + digit) : hex[1].match(/../g) || [];
    return digits.map(pair => parseInt(pair, 16));
  }
  const functional = /^rgba?\(\s*([\d.]+)[\s,]+([\d.]+)[\s,]+([\d.]+)(?:[\s,/]+([\d.]+))?/i.exec(text);
  if (!functional) return null;
  const rgb = [Number(functional[1]), Number(functional[2]), Number(functional[3])];
  const alpha = functional[4] === undefined ? 1 : Number(functional[4]);
  return alpha < 1 ? [...rgb, alpha] : rgb;
}

/** WCAG relative luminance of an sRGB colour.  @param {number[]} rgb @returns {number} */
function relativeLuminance(rgb) {
  const [red, green, blue] = rgb.slice(0, 3).map(channel => {
    const value = channel / 255;
    return value <= 0.03928 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * red + 0.7152 * green + 0.0722 * blue;
}

/** WCAG contrast ratio between two colours.  @param {number[]} first @param {number[]} second @returns {number} */
export function contrastRatio(first, second) {
  const [lighter, darker] = [relativeLuminance(first), relativeLuminance(second)].sort((a, b) => b - a);
  return (lighter + 0.05) / (darker + 0.05);
}

/**
 * The text colour of a tinted cell. A tint is drawn over the cell's own
 * surface, so contrast is judged on the colour the reader sees: the theme's
 * text stays while it reads well there, otherwise near-black or white,
 * whichever contrasts more, and black on the mid-tones where neither does.
 * @param {number[]} tint @param {number} alpha @param {number[]} surface @param {number[] | null} themeText
 * @returns {string | undefined}
 */
export function readableTextColor(tint, alpha, surface, themeText) {
  // Blended in whole channels, as the browser paints it.
  const seen = surface.map((channel, index) => Math.round(channel * (1 - alpha) + tint[index] * alpha));
  // Translucent theme text shows some of the cell through it.
  const text = themeText && themeText.length > 3
    ? themeText.slice(0, 3).map((channel, index) => Math.round(channel * themeText[3] + seen[index] * (1 - themeText[3])))
    : themeText;
  if (text && contrastRatio(text, seen) >= READABLE_CONTRAST) return undefined;
  const dark = contrastRatio([17, 24, 39], seen);
  const light = contrastRatio([255, 255, 255], seen);
  if (Math.max(dark, light) >= READABLE_CONTRAST) return dark >= light ? DARK_TEXT : LIGHT_TEXT;
  return contrastRatio([0, 0, 0], seen) >= light ? BLACK_TEXT : LIGHT_TEXT;
}

/** Owns client/server color-scale statistics and cell presentation.  @param {any} p0 @returns {any} */
export function useRuntimeColorScalePresentation({
  colorPalette,
  colorScaleMode,
  colorScaleColumns = null,
  colFields,
  filteredData,
  getRuleBasedStyle,
  nodes,
  rowFields,
  serverColorScaleStats,
  theme = null,
}) {
  // Value cells sit on the surface PivotTableBody draws for their row, in the
  // text colour useCellRenderers gives them.
  const surfaceColor = theme && (theme.leafBg || theme.surfaceBg || theme.background) || null;
  const themeTextColor = theme && (theme.textSec || theme.text) || null;
  const isDarkTheme = Boolean(theme && theme.isDark);
  /** @type {any} */
  const cellSurface = useMemo(() => ({
    surface: parseRgb(surfaceColor) || (isDarkTheme ? [15, 18, 24] : [255, 255, 255]),
    text: parseRgb(themeTextColor) || (isDarkTheme ? [203, 213, 225] : [33, 33, 33]),
  }), [isDarkTheme, surfaceColor, themeTextColor]);
  /** @type {any} */
  const scopedColumns = useMemo(() => Array.isArray(colorScaleColumns) ? new Set(colorScaleColumns) : null, [colorScaleColumns]);
  /** @type {any} */
  const clientColorScaleStats = useMemo(() => {
    /** @type {any} */
    const metaKeys = new Set(['_id', '_path', '_isTotal', 'depth', '_depth', '_level', '_expanded', '_parentPath', '_has_children', '_is_expanded', 'subRows', 'uuid', '__virtualIndex', '__colPending', '__isGrandTotal__']);
    rowFields.forEach(/** @param {any} [field] @returns {any} */ field => metaKeys.add(field));
    colFields.forEach(/** @param {any} [field] @returns {any} */ field => metaKeys.add(field));
    /** @type {Record<string, any>} */
    const byCol = {};
    /** @type {Record<string, any>} */
    const byRow = {};
    let tableMin = Number.POSITIVE_INFINITY;
    let tableMax = Number.NEGATIVE_INFINITY;
    /** @type {any} */
    const sourceData = filteredData.length > 0 ? filteredData : nodes;
    sourceData.forEach(/** @param {any} [row] @param {any} [index] @returns {any} */ (row, index) => {
      if (!row || typeof row !== 'object' || row._isTotal || row._path === '__grand_total__' || row._id === 'Grand Total') return;
      /** @type {any} */
      const rowKey = String(row._path || row._id || index);
      let rowMin = Number.POSITIVE_INFINITY;
      let rowMax = Number.NEGATIVE_INFINITY;
      Object.entries(row).forEach(([key, raw]) => {
        if (metaKeys.has(key) || typeof raw !== 'number' || Number.isNaN(raw)) return;
        if (!byCol[key]) byCol[key] = { min: raw, max: raw };
        else {
          byCol[key].min = Math.min(byCol[key].min, raw);
          byCol[key].max = Math.max(byCol[key].max, raw);
        }
        rowMin = Math.min(rowMin, raw);
        rowMax = Math.max(rowMax, raw);
        tableMin = Math.min(tableMin, raw);
        tableMax = Math.max(tableMax, raw);
      });
      if (Number.isFinite(rowMin) && Number.isFinite(rowMax)) byRow[rowKey] = { min: rowMin, max: rowMax };
    });
    return {
      byCol,
      byRow,
      table: Number.isFinite(tableMin) && Number.isFinite(tableMax) ? { min: tableMin, max: tableMax } : null,
    };
  }, [colFields, filteredData, nodes, rowFields]);

  /** @type {any} */
  const colorScaleStats = useMemo(() => {
    if (!serverColorScaleStats || !clientColorScaleStats) return serverColorScaleStats || clientColorScaleStats;
    return {
      byCol: { ...clientColorScaleStats.byCol, ...serverColorScaleStats.byCol },
      byRow: { ...clientColorScaleStats.byRow, ...(serverColorScaleStats.byRow || {}) },
      table: serverColorScaleStats.table || clientColorScaleStats.table,
    };
  }, [clientColorScaleStats, serverColorScaleStats]);

  /** @type {(...args: any[]) => any} */
  const getConditionalStyle = useCallback((colId, value, rowData, rowId) => {
    /** @type {any} */
    const ruleStyle = getRuleBasedStyle(colId, value);
    if (colorScaleMode === 'off' || typeof value !== 'number' || Number.isNaN(value)) return ruleStyle;
    if (scopedColumns && !scopedColumns.has(colId)) return ruleStyle;
    if (rowData && (rowData._isTotal || rowData._path === '__grand_total__' || rowData._id === 'Grand Total')) return ruleStyle;
    /** @type {any} */
    let stats = null;
    if (colorScaleMode === 'col') stats = colorScaleStats.byCol && colorScaleStats.byCol[colId] || null;
    else if (colorScaleMode === 'row') stats = colorScaleStats.byRow && colorScaleStats.byRow[String(rowData && rowData._path || rowId || '')] || null;
    else if (colorScaleMode === 'table') stats = colorScaleStats.table || null;
    if (!stats || !Number.isFinite(stats.min) || !Number.isFinite(stats.max) || stats.max === stats.min) return ruleStyle;
    /** @type {any} */
    const palette = COLOR_PALETTES[colorPalette] || COLOR_PALETTES.redGreen;
    const { low, high } = palette;
    /** @type {any} */
    const hasZeroCrossing = stats.min < 0 && stats.max > 0;
    /** @type {any} */
    const position = hasZeroCrossing ? value <= 0 ? 0.5 * (value - stats.min) / (0 - stats.min) : 0.5 + 0.5 * value / stats.max : (value - stats.min) / (stats.max - stats.min);
    /** @type {any} */
    const clamped = Math.max(0, Math.min(1, position));
    /** @type {any} */
    const alpha = 0.06 + Math.abs(clamped - 0.5) * 2 * 0.76;
    /** @type {any} */
    const tint = clamped <= 0.5 ? low : high;
    const [red, green, blue] = tint;
    const shownAlpha = alpha.toFixed(3);
    return {
      background: `rgba(${red},${green},${blue},${shownAlpha})`,
      color: readableTextColor(tint, Number(shownAlpha), cellSurface.surface, cellSurface.text),
      ...ruleStyle,
    };
  }, [cellSurface, colorPalette, colorScaleMode, colorScaleStats, getRuleBasedStyle, scopedColumns]);

  return { COLOR_PALETTES, clientColorScaleStats, colorScaleStats, getConditionalStyle };
}
