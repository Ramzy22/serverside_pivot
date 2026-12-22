// Browser mode: the live engine must show the figures that the grid itself computes, keep PnL Explain
// current, and tell the grid when a frame alone cannot bring it up to date.
const assert = require('assert');
const path = require('path');
const { buildSync } = require(path.join(__dirname, '..', 'serverside_pivot', 'node_modules', 'esbuild'));
const frontendRequire = require('module').createRequire(path.join(__dirname, '..', 'serverside_pivot', 'package.json'));
const runtime = path.join(__dirname, '..', 'serverside_pivot', 'src', 'lib', 'runtime');
const load = (rel) => {
    const out = buildSync({
        entryPoints: [path.join(runtime, rel)], bundle: true, write: false, format: 'cjs', platform: 'node',
        external: ['react', 'xlsx', '@duckdb/*'],
    });
    const mod = { exports: {} };
    new Function('module', 'exports', 'require', out.outputFiles[0].text)(mod, mod.exports, frontendRequire);
    return mod.exports;
};
const { ClientPivotTransport } = load('client/index.ts');
const { ViewportSubscriptionStore } = load('useViewportSubscriptionStore.ts');
const { loadHostData } = load('client/hostData.ts');

const ROWS = [
    { id: 1, r: 'A', s: 'x', c: 'p', v: 10, w: 1, d: '2025-03-01' },
    { id: 2, r: 'A', s: 'y', c: 'q', v: 10, w: 2, d: '2025-01-01' },
    { id: 3, r: 'A', s: 'y', c: 'p', v: 30, w: 3, d: '2025-02-01' },
    { id: 4, r: 'B', s: 'x', c: 'p', v: 5, w: 1, d: '2025-04-01' },
    { id: 5, r: 'B', s: 'x', c: 'q', v: null, w: 1, d: null },
    { id: 6, r: null, s: 'x', c: 'q', v: 7, w: 1, d: null },
];
const transportOf = () => new ClientPivotTransport({ data: ROWS, clientEngine: 'memory', tableName: 't' });
const isValue = (key) => key !== 'depth' && (!key.startsWith('_') || key.startsWith('__RowTotal__')) && !key.startsWith('__RowTotal____');
const gridRows = async (transport, state) => {
    const response = await transport.request({
        kind: 'data', table: 't', requestId: '1', payload: { table: 't', start: 0, end: 100 }, state: { expanded: true, ...state },
    });
    assert.strictEqual(response.status, 'data');
    return response.payload.data.filter((row) => row._path !== '__color_scale_stats__');
};
const figures = (row, dims) => Object.fromEntries(Object.entries(row).filter(([key]) => isValue(key) && !dims.includes(key)));

const SUM = { field: 'v', agg: 'sum' };
const CASES = {
    'each aggregation': { valConfigs: ['sum', 'count', 'avg', 'min', 'max', 'count_distinct', 'median', 'stddev', 'var', 'percentile']
        .map((agg) => ({ field: 'v', agg, id: `v_${agg}` })) },
    'weighted average': { valConfigs: [{ field: 'v', agg: 'wavg', weightField: 'w' }] },
    'an alias': { valConfigs: [{ ...SUM, alias: 'Total' }] },
    'filters': { valConfigs: [SUM], filters: { s: { operator: 'AND', conditions: [{ type: 'equals', value: 'x' }] } } },
    'a formula': { valConfigs: [SUM, { field: 'f', agg: 'formula', formula: '[v] * 2' }] },
    'pivot columns and row totals': { colFields: ['c'], valConfigs: [SUM] },
    'pivot columns without row totals': { colFields: ['c'], valConfigs: [SUM], showRowTotals: false },
    'one field twice': { valConfigs: [SUM, { ...SUM, windowFn: 'percent_of_grand_total' }, { field: 'p', agg: 'formula', formula: '[v] - 1' }] },
    'groups with blank members': { valConfigs: [SUM], groupAllowUnbalanced: true },
    ...Object.fromEntries(['percent_of_row', 'percent_of_col', 'percent_of_grand_total'].flatMap((windowFn) => [
        [`${windowFn} with totals`, { colFields: ['c'], valConfigs: [{ ...SUM, windowFn }] }],
        [`${windowFn} with hidden totals`, { colFields: ['c'], valConfigs: [{ ...SUM, windowFn }], showRowTotals: false, showColTotals: false }],
    ])),
};

(async () => {
    const batch = { mode: 'upsert', keyFields: ['id'], rows: [{ id: 1, v: 100 }, { id: 5, v: 3 }] };
    for (const [name, options] of Object.entries(CASES)) {
        const state = { rowFields: ['r', 's'], colFields: [], ...options };
        const transport = transportOf();
        const store = new ViewportSubscriptionStore({ active: true });
        const shown = new Map();
        store.setCallbacks({ onPatchRows: (patches) => patches.forEach((patch, key) => shown.set(key, { ...shown.get(key), ...patch })) });
        const { initialFrame } = transport.getSubscriptionEngine().subscribe({ table: 't', ...state }, { listener: (frame) => store.ingestFrame(frame) });
        store.setDisplayKeyed(true);
        store.ingestFrame(initialFrame);
        for (const step of ['at first', 'after an update']) {
            if (step === 'after an update') transport.applyStreamUpdates(batch);
            const rows = await gridRows(transport, state);
            assert.ok(rows.length > 4, name);
            for (const row of rows) {
                const live = shown.get(store.getRowKey(row));
                assert.ok(live, `${name}, ${step}: no live row for ${row._path}`);
                assert.deepStrictEqual(figures(live, state.rowFields), figures(row, state.rowFields), `${name}, ${step}, row ${row._path}`);
            }
        }
    }

    // Two measures on one field each keep their own figures.
    const total = (await gridRows(transportOf(), { rowFields: ['r'], ...CASES['one field twice'] })).find((row) => row._isTotal);
    assert.deepStrictEqual([total.v_sum, total.v_sum_2, total.p], [62, 1, 61]);

    // Percentages are the same whether or not the totals are displayed.
    for (const windowFn of ['percent_of_row', 'percent_of_col', 'percent_of_grand_total']) {
        const read = async (options) => (await gridRows(transportOf(), {
            rowFields: ['r'], colFields: ['c'], valConfigs: [{ ...SUM, windowFn }], ...options,
        })).filter((row) => !row._isTotal).map((row) => [row.p_v_sum, row.q_v_sum]);
        assert.deepStrictEqual(await read({ showRowTotals: false, showColTotals: false }), await read({}), windowFn);
    }

    // PnL Explain: the drivers follow each update, for the grand total and for every parent.
    {
        const transport = transportOf();
        const engine = transport.getSubscriptionEngine();
        const store = new ViewportSubscriptionStore({ active: true });
        const baseline = transport.captureBaseline('Open');
        const { subscription, initialFrame } = engine.subscribe(
            { table: 't', rowFields: ['r', 's'], colFields: [], valConfigs: [SUM] },
            { baselineId: baseline.snapshotId, listener: (frame) => store.ingestFrame(frame) },
        );
        store.ingestFrame(initialFrame);
        const drivers = (row) => store.getCellMeta(row, 'v_sum').varianceDrivers.map((driver) => [driver.label, driver.delta]);
        assert.deepStrictEqual(drivers('__grand_total__'), []);
        transport.applyStreamUpdates({ mode: 'upsert', keyFields: ['id'], rows: [{ id: 1, v: 15 }, { id: 4, v: 1 }] });
        assert.deepStrictEqual(drivers('__grand_total__'), [['A', 5], ['B', -4]]);
        assert.deepStrictEqual(drivers('A'), [['x', 5]]);
        // The total of A does not move, but what explains it does.
        transport.applyStreamUpdates({ mode: 'upsert', keyFields: ['id'], rows: [{ id: 1, v: 11 }, { id: 2, v: 14 }] });
        assert.deepStrictEqual(drivers('A'), [['y', 4], ['x', 1]]);
        engine.updateOptions(subscription.subscriptionId, { changedOnly: true });
        assert.deepStrictEqual(drivers('A'), [['y', 4], ['x', 1]]);
    }

    // The grid reads its rows again when groups come or go, or when a measure cannot be patched, and only then.
    {
        const refreshes = (shape, update) => {
            const transport = transportOf();
            let count = 0;
            const frames = [];
            const { initialFrame } = transport.getSubscriptionEngine().subscribe(
                { table: 't', rowFields: ['r'], colFields: [], valConfigs: [SUM], ...shape },
                { listener: (frame) => frames.push(frame), onRefreshNeeded: () => { count += 1; } },
            );
            transport.applyStreamUpdates({ mode: 'upsert', keyFields: ['id'], rows: [update] });
            return { count, frame: frames[0], initialFrame };
        };
        assert.strictEqual(refreshes({}, { id: 1, v: 11 }).count, 0);
        assert.strictEqual(refreshes({}, { id: 9, r: 'C', v: 11 }).count, 1, 'a new group');
        assert.strictEqual(refreshes({ colFields: ['c'] }, { id: 9, r: 'A', c: 'z', v: 1 }).count, 1, 'a new pivot column');
        const ranked = refreshes({ valConfigs: [SUM, { ...SUM, id: 'k', windowFn: 'rank' }] }, { id: 1, v: 11 });
        assert.strictEqual(ranked.count, 1, 'a rank');
        assert.deepStrictEqual([...new Set(ranked.frame.cellPatches.map((patch) => patch.colId))], ['v_sum'], 'a rank is not sent as a raw sum');
        const dated = refreshes({ valConfigs: [{ field: 'd', agg: 'min' }] }, { id: 1, d: '2024-01-01' });
        assert.strictEqual(dated.count, 1, 'the earliest date');
        const other = refreshes({ refreshOnly: true }, { id: 1, v: 11 });
        assert.strictEqual(other.count, 1, 'a view whose rows are not groups');
        assert.deepStrictEqual([other.initialFrame.rows, other.initialFrame.grandTotal], [[], null]);
    }

    // `p95` names its percentile; without a number, a percentile is the median.
    {
        const transport = new ClientPivotTransport({ data: Array.from({ length: 101 }, (_, v) => ({ r: 'A', v })), clientEngine: 'memory', tableName: 't' });
        const valConfigs = [{ field: 'v', agg: 'p95' }, { field: 'v', agg: 'percentile', percentile: 0.1 }, { field: 'v', agg: 'percentile', percentile: null, id: 'mid' }];
        const row = (await gridRows(transport, { rowFields: ['r'], valConfigs })).find((item) => item.r === 'A' || item._id === 'A');
        assert.deepStrictEqual([row.v_p95, row.v_percentile, row.mid], [95, 10, 50]);
    }

    // Without a key, only an insert can be applied; anything else is refused with a reason.
    {
        const read = (batch) => {
            const transport = new ClientPivotTransport({ data: [{ k: 'a', v: 10 }, { k: 'b', v: 20 }], clientEngine: 'memory', tableName: 't' });
            const frames = [];
            transport.getSubscriptionEngine().subscribe({ table: 't', rowFields: ['k'], colFields: [], valConfigs: [SUM] },
                { listener: (frame) => frames.push(frame) });
            transport.applyStreamUpdates(batch);
            return [transport.getData().map((row) => row.k).join(), frames.map((frame) => frame.type).join()];
        };
        const log = console.error;
        let refusals = 0;
        console.error = () => { refusals += 1; };
        const rows = [{ k: 'a', v: 10 }];
        for (const mode of ['delete', 'update', 'upsert', undefined]) assert.deepStrictEqual(read({ mode, rows }), ['a,b', ''], mode);
        console.error = log;
        assert.strictEqual(refusals, 4);
        assert.deepStrictEqual(read({ mode: 'delete', keyFields: ['k'], rows }), ['b', 'SNAPSHOT']);
        assert.deepStrictEqual(read({ mode: 'insert', rows }), ['a,b,a', 'PATCH']);
    }

    // A render that passes the same `data` again does not undo the updates; a new array replaces them.
    {
        const transport = new ClientPivotTransport({ clientEngine: 'memory', tableName: 't' });
        const total = async () => (await gridRows(transport, { rowFields: ['r'], valConfigs: [SUM] })).find((row) => row._isTotal).v_sum;
        loadHostData(transport, ROWS);
        transport.applyStreamUpdates({ mode: 'upsert', keyFields: ['id'], rows: [{ id: 1, v: 100 }] });
        loadHostData(transport, ROWS);
        assert.strictEqual(await total(), 152);
        loadHostData(transport, [...ROWS]);
        assert.strictEqual(await total(), 62);
    }
    console.log('frontend_client_live_updates: ok');
})().catch((error) => { console.error(error); process.exit(1); });
