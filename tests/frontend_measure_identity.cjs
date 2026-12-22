// Each measure has its own identifier, by the same rule as the server, and a column belongs to one measure.
const assert = require('assert');
const path = require('path');
const { buildSync } = require(path.join(__dirname, '..', 'serverside_pivot', 'node_modules', 'esbuild'));
const src = path.join(__dirname, '..', 'serverside_pivot', 'src', 'lib', 'utils', 'measureIdentity.ts');
const out = buildSync({ entryPoints: [src], bundle: true, write: false, format: 'cjs', platform: 'node' });
const mod = { exports: {} };
new Function('module', 'exports', out.outputFiles[0].text)(mod, mod.exports);
const { findMeasureConfig, getMeasureId, getServerMeasureIds, isMeasureColumn, withUniqueMeasureIds } = mod.exports;

for (const { measures, ids, serverIds } of require('./fixtures/measure_identity.json')) {
    assert.deepStrictEqual(getServerMeasureIds(measures), serverIds || ids);
    const unique = withUniqueMeasureIds(measures);
    assert.deepStrictEqual(unique.map(getMeasureId), ids);
    assert.deepStrictEqual(withUniqueMeasureIds(unique), unique, 'a second pass changes nothing');
}
const plain = [{ field: 'v', agg: 'sum' }];
assert.strictEqual(withUniqueMeasureIds(plain), plain, 'the same list when nothing repeats');

const [first, second, gross] = withUniqueMeasureIds([
    { field: 'revenue', agg: 'sum' }, { field: 'revenue', agg: 'sum' }, { field: 'gross_revenue', agg: 'sum' },
]);
const measures = [first, second, gross];
assert.strictEqual(findMeasureConfig('2025_revenue_sum', measures), first);
assert.strictEqual(findMeasureConfig('2025_revenue_sum_2', measures), second);
assert.strictEqual(findMeasureConfig('__RowTotal__gross_revenue_sum', measures), gross);
assert.strictEqual(findMeasureConfig('region', measures), null);
assert.ok(!isMeasureColumn('gross_revenue_sum', first, measures), 'a longer identifier is not taken for a shorter one');
console.log('frontend_measure_identity: ok');
