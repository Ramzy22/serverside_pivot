// One canonical row identity (serverside_pivot/src/lib/runtime/rowIdentity.ts) in the live store.
const assert = require('assert');
const path = require('path');
const { buildSync } = require(path.join(__dirname, '..', 'serverside_pivot', 'node_modules', 'esbuild'));
// Resolve bundle externals (react) from the frontend package, never from directories above the repo.
const frontendRequire = require('module').createRequire(path.join(__dirname, '..', 'serverside_pivot', 'package.json'));
const load = (rel) => {
    const src = path.join(__dirname, '..', 'serverside_pivot', 'src', 'lib', 'runtime', rel);
    const out = buildSync({ entryPoints: [src], bundle: true, write: false, format: 'cjs', platform: 'node', external: ['react'] });
    const mod = { exports: {} };
    new Function('module', 'exports', 'require', out.outputFiles[0].text)(mod, mod.exports, frontendRequire);
    return mod.exports;
};
const { rowIdentity, ambiguousDisplayKeys, encodedGridRowId, gridPathKey, readGridPathKey } = load('rowIdentity.ts');
const { ViewportSubscriptionStore } = load('useViewportSubscriptionStore.ts');
const { buildPivotRowIndex, updatePivotExpansion } = load('pivotRowNodes.ts');

const key = (...vals) => JSON.stringify(vals.map((v) => JSON.stringify(
    v === null ? { type: 'none', value: null, version: 1 } : { type: 'str', value: v, version: 1 })));
const NULL_ROW = key('A', null), EMPTY_ROW = key('A', ''), X_ROW = key('X');

assert.strictEqual(rowIdentity({ _rowKey: EMPTY_ROW, _path: '' }), EMPTY_ROW);
assert.strictEqual(rowIdentity({ _canonicalPath: NULL_ROW, _path: '' }), NULL_ROW);
assert.strictEqual(rowIdentity({ _path: 'legacy' }), 'legacy', 'rows without a canonical key keep their display path');
assert.deepStrictEqual([...ambiguousDisplayKeys([{ _path: '', _rowKey: NULL_ROW }, { _path: '', _rowKey: EMPTY_ROW },
    { _path: 'X', _rowKey: X_ROW }])], ['']);
assert.notEqual(gridPathKey(['A|', 'B']), gridPathKey(['A', '|B']));
assert.deepEqual(readGridPathKey(gridPathKey(['A', '|B'])), ['A', '|B']);
assert.notEqual(gridPathKey(['__grand_total__']), '__grand_total__');
assert.equal(gridPathKey(['North', 'Rates']), 'North|||Rates');
assert.notEqual(gridPathKey(['North', null]), gridPathKey(['North', '']));
assert.notEqual(gridPathKey(['North|||Rates']), gridPathKey(['North', 'Rates']));
assert.deepEqual(readGridPathKey(gridPathKey(['North', null])), ['North', null]);
assert.equal(encodedGridRowId({ region: 'North', desk: null, _pathFields: ['region', 'desk'] }), gridPathKey(['North', null]));

// Children NULL and "" of A share the display path "A|||": live values must stay on their own rows.
const store = new ViewportSubscriptionStore();
store.ingestFrame({ type: 'SNAPSHOT', seq: 1, rows: [
    { _path: 'A|||', _canonicalPath: NULL_ROW, v_sum: 1 },
    { _path: 'A|||', _canonicalPath: EMPTY_ROW, v_sum: 2 },
    { _path: 'X', _canonicalPath: X_ROW, v_sum: 3 },
] });
assert.strictEqual(store.getCellMeta(NULL_ROW, 'v_sum').value, 1);
assert.strictEqual(store.getCellMeta(EMPTY_ROW, 'v_sum').value, 2);
assert.strictEqual(store.getCellMeta('A|||', 'v_sum'), null, 'an ambiguous display path identifies no row');
assert.strictEqual(store.getCellMeta('X', 'v_sum').value, 3, 'an unambiguous display alias still resolves');
store.patchStatus({ active: true, paused: true });
assert.equal(store.overlayHeldRow({ _path: 'A|||', _rowKey: NULL_ROW, v_sum: 99 }).v_sum, 1);
assert.equal(store.overlayHeldRow({ _path: 'A|||', _rowKey: EMPTY_ROW, v_sum: 99 }).v_sum, 2);
assert.equal(store.overlayHeldRow({ _path: 'X', _rowKey: key('other'), v_sum: 99 }).v_sum, 99);

const source = { region: 'North', desk: null, strategy: 'Forward|||Swap', size: 4 };
const rows = buildPivotRowIndex([
    { id: 'North', row: { region: 'North', depth: 0, _has_children: true, size_sum: 4 }, expanded: true },
    { id: 'north-forward', row: { region: 'North', strategy: source.strategy, _pathFields: ['region', 'strategy'], depth: 1, size_sum: 4, _sourceRow: source } },
    { id: '__grand_total__', row: { _isTotal: true, size_sum: 4 } },
], ['region', 'desk', 'strategy'], true);
assert.equal(rows.get('North').expanded, true);
assert.equal(rows.get('North').group, true);
const node = rows.get('north-forward');
assert.deepStrictEqual(node.path, ['North', null, 'Forward|||Swap']);
assert.equal(node.key, 'Forward|||Swap');
assert.equal(node.field, 'strategy');
assert.equal(node.level, 1);
assert.equal(node.leaf, true);
assert.strictEqual(node.parent, rows.get('North'));
assert.equal(node.aggData.size_sum, 4);
assert.equal(node.aggData.region, undefined);
assert.deepStrictEqual(node.data, source);
assert.deepStrictEqual(rows.get('__grand_total__').path, []);
assert.deepStrictEqual(updatePivotExpansion(true, ['North', 'North|||A'], false), {
    __ALL__: true, 'North|||A': false,
});
assert.deepStrictEqual(updatePivotExpansion({ __ALL__: true, North: false }, ['North', 'North|||A'], true), {
    __ALL__: true,
});
assert.deepStrictEqual(updatePivotExpansion({}, ['North', 'North|||A'], true), {
    North: true, 'North|||A': true,
});

console.log('row identity is canonical and display aliases never collide');
