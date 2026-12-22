// Numbers on colour-scale cells stay readable on the colour the reader sees: the
// palette tint drawn over the theme's own cell surface.
const assert = require('assert');
const path = require('path');
const { buildSync } = require(path.join(__dirname, '..', 'serverside_pivot', 'node_modules', 'esbuild'));
const frontendRequire = require('module').createRequire(path.join(__dirname, '..', 'serverside_pivot', 'package.json'));
// The hook runs outside React, so its hooks only compute.
const hooks = { useMemo: (fn) => fn(), useCallback: (fn) => fn };
const load = (rel) => {
    const src = path.join(__dirname, '..', 'serverside_pivot', 'src', 'lib', rel);
    const out = buildSync({ entryPoints: [src], bundle: true, write: false, format: 'cjs', platform: 'node', external: ['react'] });
    const mod = { exports: {} };
    const requireWithHooks = (name) => (name === 'react' ? hooks : frontendRequire(name));
    new Function('module', 'exports', 'require', out.outputFiles[0].text)(mod, mod.exports, requireWithHooks);
    return mod.exports;
};
const scaleModule = load('runtime/useRuntimeColorScalePresentation.js');
const { useRuntimeColorScalePresentation, contrastRatio, parseRgb } = scaleModule;
const { themes } = load('utils/styles.js');

assert.deepStrictEqual(parseRgb('#0F1218'), [15, 18, 24]);
assert.deepStrictEqual(parseRgb('#fff'), [255, 255, 255]);
assert.deepStrictEqual(parseRgb('rgba(99, 190, 123, 0.5)'), [99, 190, 123, 0.5]);
assert.deepStrictEqual(parseRgb('rgba(99, 190, 123, 1)'), [99, 190, 123]);
assert.strictEqual(parseRgb('var(--surface)'), null);

const values = Array.from({ length: 41 }, (_, index) => index * 5);
const scaleFor = (theme, colorPalette) => useRuntimeColorScalePresentation({
    colorPalette, colorScaleMode: 'col', colFields: [], rowFields: ['region'], nodes: [],
    filteredData: values.map((sales, index) => ({ _id: String(index), sales })),
    serverColorScaleStats: null, getRuleBasedStyle: () => ({}), theme,
});
// Value cells are drawn in the theme's secondary text colour (useCellRenderers).
const valueText = (theme) => theme.textSec || theme.text;
// What the reader sees: the tint over the surface, and the cell's text colour.
const seen = (theme, style) => {
    const match = /rgba\((\d+),(\d+),(\d+),([\d.]+)\)/.exec(style.background);
    const [red, green, blue, alpha] = match.slice(1).map(Number);
    const surface = parseRgb(theme.leafBg || theme.surfaceBg || theme.background);
    const cell = surface.map((channel, index) => Math.round(channel * (1 - alpha) + [red, green, blue][index] * alpha));
    // Translucent text shows some of the cell through it.
    const ink = parseRgb(style.color || valueText(theme));
    const text = ink.length > 3 ? ink.slice(0, 3).map((channel, index) => Math.round(channel * ink[3] + cell[index] * (1 - ink[3]))) : ink;
    return { cell, text };
};

// The defect: a mid-tone green in the dark theme got near-black text on a dark green cell.
const dark = themes.dark;
const midGreen = scaleFor(dark, 'redGreen').getConditionalStyle('sales', 160, {}, 'r');
const before = seen(dark, { ...midGreen, color: '#111827' });
assert.ok(contrastRatio(before.text, before.cell) < 4.5, 'the earlier choice was hard to read');
const after = seen(dark, midGreen);
assert.ok(contrastRatio(after.text, after.cell) >= 4.5,
    `mid-tone green reads at ${contrastRatio(after.text, after.cell).toFixed(2)}:1`);

// Every theme, palette and value meets WCAG AA (4.5:1). The theme's text stays
// where it reads well; otherwise near-black or white, whichever reads better,
// and black on the few mid-tones where neither reaches AA.
const palettes = Object.keys(scaleFor(themes.dark, 'redGreen').COLOR_PALETTES);
assert.ok(palettes.length >= 5);
let checked = 0;
for (const theme of Object.values(themes)) {
    if (!parseRgb(theme.leafBg || theme.surfaceBg || theme.background) || !parseRgb(valueText(theme))) continue;
    for (const palette of palettes) {
        const scale = scaleFor(theme, palette);
        for (const value of values) {
            const style = scale.getConditionalStyle('sales', value, {}, 'r');
            const { cell, text } = seen(theme, style);
            const ratio = contrastRatio(text, cell);
            const label = `${theme.name} ${palette} ${value}`;
            assert.ok(ratio >= 4.5, `${label} reads at ${ratio.toFixed(2)}:1`);
            if (style.color) {
                assert.ok(contrastRatio(seen(theme, { background: style.background }).text, cell) < 4.5, `${label} keeps the theme's text when it reads well`);
            }
            if (style.color === '#111827' || style.color === '#ffffff') {
                const other = parseRgb(style.color === '#111827' ? '#ffffff' : '#111827');
                assert.ok(ratio >= contrastRatio(other, cell), `${label} picks the more readable text`);
            }
            checked += 1;
        }
    }
}
assert.ok(checked > 1000);

// Without a theme the cell is taken to be white, as before.
assert.strictEqual(useRuntimeColorScalePresentation({
    colorPalette: 'redGreen', colorScaleMode: 'col', colFields: [], rowFields: [], nodes: [],
    filteredData: values.map((sales, index) => ({ _id: String(index), sales })),
    serverColorScaleStats: null, getRuleBasedStyle: () => ({}),
}).getConditionalStyle('sales', 100, {}, 'r').color, undefined);

console.log('frontend_color_scale_contrast: ok');
