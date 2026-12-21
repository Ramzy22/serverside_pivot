// The PnL Explain panel of a grand total follows its drivers as they change, and docks on
// the side its configuration names.
const assert = require('assert');
const path = require('path');
const { buildSync } = require(path.join(__dirname, '..', 'serverside_pivot', 'node_modules', 'esbuild'));
const frontendRequire = require('module').createRequire(path.join(__dirname, '..', 'serverside_pivot', 'package.json'));
const load = (rel) => {
    const src = path.join(__dirname, '..', 'serverside_pivot', 'src', 'lib', 'runtime', rel);
    const out = buildSync({ entryPoints: [src], bundle: true, write: false, format: 'cjs', platform: 'node', external: ['react'] });
    const mod = { exports: {} };
    new Function('module', 'exports', 'require', out.outputFiles[0].text)(mod, mod.exports, frontendRequire);
    return mod.exports;
};
const { ViewportSubscriptionStore } = load('useViewportSubscriptionStore.ts');

const store = new ViewportSubscriptionStore();
assert.strictEqual(store.getStatus().explainPosition, 'right', 'the panel docks right unless told otherwise');
store.patchStatus({ active: true, connectionStatus: 'live', subscriptionId: 'sub_1', activeBaselineId: 'snap_1' });

store.ingestFrame({ type: 'SNAPSHOT', seq: 1, subscriptionId: 'sub_1', sourceRevision: 10, rows: [
    { _path: 'Equities', _canonicalPath: 'EQ', pnl_sum: 300 },
] });

const drivers = (rates, equities) => [
    { path: 'Rates', label: 'Rates', delta: rates },
    { path: 'Equities', label: 'Equities', delta: equities },
];
const totalPatch = (seq, value, change, driven) => ({
    type: 'PATCH', seq, subscriptionId: 'sub_1', sourceRevision: 10 + seq, cellPatches: [],
    grandTotalPatch: { pnl_sum: {
        value, prevValue: null, tickDelta: null, tickDir: null,
        baselineValue: 500, baselineDelta: change, baselinePct: change / 500, deltaUnit: 'abs',
        varianceDrivers: driven,
    } },
});

store.ingestFrame(totalPatch(2, 530, 30, drivers(0, 30)));
store.ingestFrame(totalPatch(3, 490, -10, drivers(-40, 30)));
const total = store.getCellMeta('__grand_total__', 'pnl_sum');
assert.strictEqual(total.value, 490);
assert.strictEqual(total.baselineDelta, -10);
assert.deepStrictEqual(total.varianceDrivers.map((driver) => [driver.label, driver.delta]), [['Rates', -40], ['Equities', 30]],
    'the drivers of the latest update replace the first ones');

// An update without drivers keeps the last ones known.
store.ingestFrame(totalPatch(4, 495, -5, undefined));
assert.deepStrictEqual(store.getCellMeta('__grand_total__', 'pnl_sum').varianceDrivers.map((driver) => driver.delta), [-40, 30]);

console.log('frontend_live_explain: ok');
