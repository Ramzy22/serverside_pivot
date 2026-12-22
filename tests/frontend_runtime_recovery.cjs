const assert = require('node:assert/strict');
const {test} = require('node:test');
const fs = require('node:fs');
const path = require('node:path');
const {createRequire} = require('node:module');

const frontend = path.resolve(__dirname, '../serverside_pivot');
const localRequire = createRequire(path.join(frontend, 'package.json'));
const React = localRequire('react');
const {renderToStaticMarkup} = localRequire('react-dom/server');
const babel = localRequire('@babel/core');
// Compiling is the slow part and does not depend on a test's mocks: each file once per process.
const compiled = new Map();
function compile(filename) {
    if (!compiled.has(filename)) {
        compiled.set(filename, babel.transformSync(fs.readFileSync(filename, 'utf8'), {filename, presets: [
            [localRequire('@babel/preset-env'), {targets: {node: 'current'}, modules: 'commonjs'}],
            localRequire('@babel/preset-typescript'), localRequire('@babel/preset-react'),
        ]}).code);
    }
    return compiled.get(filename);
}

function loadSource(react, virtualizer, workspaceOnly = false) {
    const cache = new Map();
    function load(filename) {
        filename = ['', '.ts', '.tsx', '.js'].map(ext => filename + ext).find(file => fs.existsSync(file));
        if (!filename) throw new Error('Missing source module');
        if (cache.has(filename)) return cache.get(filename).exports;
        const mod = {exports: {}};
        cache.set(filename, mod);
        const code = compile(filename);
        const requireSource = name => {
            if (name === 'react') return react;
            if (workspaceOnly && name === '../runtime/PivotRuntimeRoot') return {PivotRuntimeRoot: function Root() {}};
            // Only browser geometry is controlled; the row model and cache run unchanged.
            if (name === '@tanstack/react-virtual' && virtualizer) return {useVirtualizer: () => virtualizer};
            if (name.endsWith('.css')) return {};
            return name.startsWith('.') ? load(path.resolve(path.dirname(filename), name)) : localRequire(name);
        };
        new Function('module', 'exports', 'require', code)(mod, mod.exports, requireSource);
        return mod.exports;
    }
    return relative => load(path.join(frontend, 'src/lib', relative));
}

// Schedule state/effects explicitly while retaining real lifecycle, freshness,
// normalization, request generation, row cache and rendered presentation code.
function hooks() {
    const slots = [];
    let cursor = 0;
    let pending = [];
    let layout = [];
    const same = (a, b) => a && b && a.length === b.length && b.every((v, i) => Object.is(v, a[i]));
    const api = {...React,
        forwardRef: render => props => render(props, null),
        useRef(value) {const index = cursor++; return slots[index] ||= {current: value};},
        useState(value) {
            const index = cursor++;
            slots[index] ||= {value: typeof value === 'function' ? value() : value};
            return [slots[index].value, next => {slots[index].value = typeof next === 'function' ? next(slots[index].value) : next;}];
        },
        useMemo(fn, deps) {
            const index = cursor++;
            if (!slots[index] || !same(slots[index].deps, deps)) slots[index] = {value: fn(), deps};
            return slots[index].value;
        },
        useCallback(fn, deps) {return api.useMemo(() => fn, deps);},
        useEffect(fn, deps) {
            const index = cursor++;
            if (!slots[index] || !same(slots[index].deps, deps)) pending.push(() => {
                slots[index]?.cleanup?.();
                slots[index] = {deps, cleanup: fn()};
            });
        },
    };
    api.useLayoutEffect = (fn, deps) => {
        const index = cursor++;
        if (!slots[index] || !same(slots[index].deps, deps)) layout.push(() => {
            slots[index]?.cleanup?.();
            slots[index] = {deps, cleanup: fn()};
        });
    };
    return {api, render(fn, effects = true) {
        cursor = 0; pending = []; layout = [];
        const result = fn();
        if (effects) layout.forEach(run => run());
        if (effects) pending.forEach(run => run());
        return result;
    }, cleanup() {slots.forEach(slot => slot?.cleanup?.());}};
}

const noop = () => {};

function detailPanel(refreshStrategy = 'rows') {
    const scheduler = hooks();
    const {useDetailDrillThrough} = loadSource(scheduler.api)('hooks/useDetailDrillThrough.ts');
    const requests = [];
    const args = {
        rowFields: ['region', 'desk'], colFields: [], valConfigs: [], detailMode: 'drawer',
        viewMode: 'pivot', detailConfig: {keepDetailRows: true, refreshStrategy},
        stateEpoch: 1, abortGeneration: 0, requestVersionRef: {current: 1}, setPropsRef: {current: noop},
        sessionIdRef: {current: 's'}, clientInstanceRef: {current: 'tab'}, profilingEnabledRef: {current: false},
        emitRuntimeRequest: (_, request) => requests.push(request),
    };
    const render = (updates = {}) => {
        Object.assign(args, updates);
        const run = () => scheduler.render(() => useDetailDrillThrough(args));
        run();
        return run();
    };
    const respond = (request, value) => render({runtimeResponse: {
        kind: 'detail', status: 'detail_data', requestId: request.requestId,
        payload: {rowPath: request.rowPath, rows: [{value}], page: request.page},
    }});
    return {render, respond, requests};
}

test('detail pagination ignores out-of-order replies and close cancels delivery', () => {
    const {render, respond, requests} = detailPanel();
    render().fetchDetailData({rowPath: 'A'});
    render().handleDetailPageChange(1);
    assert.notEqual(requests[0].requestId, requests[1].requestId);
    assert.equal(respond(requests[0], 'late').detailSurface.loading, true);
    const current = respond(requests[1], 'current');
    assert.equal(current.detailSurface.rows[0].value, 'current');
    current.handleDetailFilter('test');
    render().handleDetailClose();
    assert.equal(respond(requests[2], 'closed').detailSurface, null);
});

test('detail cache distinguishes row keys and explicit page changes from reopening', () => {
    const {render, respond, requests} = detailPanel('nothing');
    const a = {rowPath: 'A|||', rowKey: 'null-key'};
    render().fetchDetailData(a);
    respond(requests[0], 'first').handleDetailClose();
    render().fetchDetailData(a);
    assert.equal(requests.length, 1);
    assert.equal(render().detailSurface.rows[0].value, 'first');
    render().handleDetailPageChange(1);
    assert.equal(requests.length, 2);
    respond(requests[1], 'second').handleDetailClose();
    render().fetchDetailData({...a, rowKey: 'empty-key'});
    assert.equal(requests.length, 3);
    assert.deepEqual(render().detailSurface.rows, []);
});

test('detail reset prevents an obsolete response from reopening the panel', () => {
    const {render, respond, requests} = detailPanel();
    render().fetchDetailData({rowPath: 'A'});
    render({stateEpoch: 2});
    assert.equal(respond(requests[0], 'late').detailSurface, null);
});

function rowWindow() {
    const scheduler = hooks();
    const load = loadSource(scheduler.api, {getVirtualItems: () => [{index: 0}, {index: 7}], measure: noop});
    const {useServerSideRowModel} = load('hooks/useServerSideRowModel.ts');
    const args = {parentRef: {current: null}, serverSide: true, rowHeight: 32, rowCount: 8,
        blockSize: 4, cacheKey: 'first', data: [], stateEpoch: 0, dataVersion: 1};
    return (changes = {}) => {
        Object.assign(args, changes);
        const render = () => scheduler.render(() => useServerSideRowModel(args));
        render();
        return render();
    };
}

test('cache reset precedes the first delivery and a simultaneous change of query and rows', () => {
    const render = rowWindow();
    const first = render({data: [{_path: 'A'}, {_path: 'B'}]});
    assert.equal(first.getRow(0)?._path, 'A');
    const next = render({cacheKey: 'second', data: [{_path: 'C'}], dataVersion: 2});
    assert.equal(next.getRow(0)?._path, 'C');
    assert.equal(next.getRow(1) ?? null, null);
});

test('partial row windows keep absolute positions across a block boundary', () => {
    const render = rowWindow();
    render();
    const model = render({dataOffset: 2, data: [2, 3, 4].map(i => ({_path: String(i)}))});
    assert.equal(model.getRow(0) ?? null, null);
    for (const i of [2, 3, 4]) {
        assert.equal(model.getRow(i)?._path, String(i));
        assert.equal(model.renderedData[i]?._path, String(i));
    }
    assert.deepEqual(model.loadedRows.map(row => row.__virtualIndex), [2, 3, 4]);
});

test('disjoint and overlapping row slices preserve absolute positions and gaps', () => {
    const render = rowWindow();
    const deliver = (dataOffset, dataVersion, ...ids) =>
        render({dataOffset, dataVersion, data: ids.map(_path => ({_path}))});
    deliver(2, 1, 'C', 'D');
    const gap = deliver(0, 2, 'A');
    assert.equal(gap.getRow(1), null);
    assert.equal(gap.renderedData[1], null);
    assert.deepEqual(gap.loadedRows.map(r => r._path), ['A', 'C', 'D']);
    const full = deliver(1, 3, 'B', 'C');
    assert.deepEqual(full.renderedData.slice(0, 4).map(r => r._path), ['A', 'B', 'C', 'D']);
    assert.ok(full.renderedData.slice(0, 4).every(r => !r.__colPending));
    assert.equal(deliver(0, 2, 'late').getRow(0)._path, 'A');
    const shorter = render({rowCount: 2, dataOffset: 0, dataVersion: 4, data: [{_path: 'A'}, {_path: 'B'}]});
    assert.equal(shorter.getRow(2), null);
});

test('partial coverage survives loading but cannot cross invalidations, layouts or column windows', () => {
    const scheduler = hooks();
    const {useRowCache} = loadSource(scheduler.api)('hooks/useRowCache.ts');
    const cache = scheduler.render(() => useRowCache({blockSize: 2}));
    const first = {offset: 0, expectedRows: 2, generation: 1, colStart: 2, colEnd: 4};
    const second = {...first, offset: 1};
    cache.setBlockLoaded(0, [{_path: 'A'}], 1, first);
    cache.setBlockLoading(0, 2);
    cache.setBlockLoaded(0, [{_path: 'B'}], 2, second);
    assert.equal(cache.getBlock(0).status, 'loaded');
    cache.softInvalidateFromBlock(0);
    cache.setBlockLoaded(0, [{_path: 'B'}], 3, second);
    assert.equal(cache.getBlock(0).status, 'partial');
    cache.setBlockLoaded(0, [{_path: 'A'}], 4, {...first, generation: 2});
    assert.equal(cache.getBlock(0).status, 'partial');
    cache.setBlockLoaded(0, [{_path: 'B'}], 5, {...second, generation: 2, colEnd: 8});
    assert.equal(cache.getBlock(0).status, 'partial');
});

test('a cleared delivery cannot be rebound by a row count or block size change', () => {
    const render = rowWindow();
    render({data: [{_path: 'old'}, {_path: '__grand_total__'}], excludeGrandTotal: true});
    assert.equal(render({cacheKey: 'second'}).getRow(0), null);
    assert.equal(render({rowCount: 5}).getRow(0), null);
    const waiting = render({blockSize: 2});
    assert.equal(waiting.getRow(0), null);
    assert.equal(waiting.grandTotalRow, null);
    assert.equal(render({cacheKey: 'first'}).getRow(0), null);
    assert.equal(render({data: [{_path: 'new'}]}).getRow(0)._path, 'new');
});

test('changing block size discards cached blocks addressed in old units', () => {
    const render = rowWindow();
    render({dataOffset: 4, data: [{_path: 'four'}]});
    const resized = render({blockSize: 2});
    assert.equal(resized.getRow(2), null);
    assert.equal(resized.getRow(4)?._path, 'four');
    assert.equal(resized.renderedData[2], null);
});

test('missing column bounds must not widen a distant viewport through column zero', () => {
    const scheduler = hooks();
    const load = loadSource(scheduler.api);
    const {useServerSideViewportController} = load('hooks/useServerSideViewportController.ts');
    const {coerceTransportNumber, deliveredSchemaWindow} = load('hooks/usePivotNormalization.ts');
    const control = scheduler.render(() => useServerSideViewportController({
        serverSide: true, coerceTransportNumber, responseColumns: [],
    }), false);
    assert.deepEqual(control.resolveStableRequestedColumnWindow(), {start: null, end: null});
    control.markRequestPending({version: 1, colStart: 140, colEnd: 152, silent: true});
    assert.deepEqual(control.resolveStableRequestedColumnWindow(), {start: 140, end: 152});
    control.markRequestPending({version: 2, colStart: null, colEnd: null, silent: true});
    assert.deepEqual(control.resolveStableRequestedColumnWindow(), {start: 140, end: 152});
    assert.deepEqual(deliveredSchemaWindow([null, {index: null}, {index: 140}, {index: 141}]),
        {start: 140, end: 141});
});

test('horizontal jumps use measured columns until the server supplies the schema', () => {
    const scheduler = hooks();
    const {useServerSideViewportController} = loadSource(scheduler.api)('hooks/useServerSideViewportController.ts');
    let range;
    const control = scheduler.render(() => useServerSideViewportController({
        serverSide: true, requestUrgentColumnViewportRef: {current: (start, end) => {range = {start, end};}},
    }), false);
    control.handleHorizontalScrollMetrics({scrollLeft: 9000, clientWidth: 1000, scrollWidth: 10000,
        centerColumnCount: 100, averageCenterColumnWidth: 100});
    assert.equal(range?.end, 99);
});

test('a transaction patch targets one canonical row even if its display path collides', () => {
    const {applyRuntimePatchEnvelope} = loadSource(React)('hooks/usePivotNormalization.ts');
    const data = [{_rowKey: 'null-key', _path: 'A|||', price: 1}, {_rowKey: 'empty-key', _path: 'A|||', price: 2}];
    const patched = applyRuntimePatchEnvelope({rows: [{...data[0], price: 11}]}, {data});
    assert.deepEqual(patched.data, [{...data[0], price: 11}, data[1]]);
    const ambiguous = applyRuntimePatchEnvelope({rows: [{_path: 'A|||', price: 59}]}, {data});
    assert.deepEqual(ambiguous.data, data);
    const legacy = applyRuntimePatchEnvelope({rows: [{_path: 'A|||', price: 59}]}, {data: [data[0]]});
    assert.equal(legacy.data[0].price, 59);
});

test('untagged data uses the current epoch while explicit epoch zero stays stale', () => {
    const render = rowWindow();
    render({stateEpoch: 3});
    const current = render({data: [{_path: 'current'}]});
    assert.equal(current.getRow(0)?._path, 'current');
    const stale = render({dataStateEpoch: 0, data: [{_path: 'old'}], dataVersion: 2});
    assert.equal(stale.getRow(0)?._path, 'current');
});

test('a late response cannot roll back the pinned total or the latest committed version', () => {
    const render = rowWindow();
    const data = amount => [{_path: 'A', amount}, {_path: '__grand_total__', amount}];
    render({data: data(75), dataVersion: 8, excludeGrandTotal: true});
    const stale = render({data: data(50), dataVersion: 7});
    assert.equal(stale.getRow(0).amount, 75);
    assert.equal(stale.grandTotalRow.amount, 75);

    const scheduler = hooks();
    const {useServerSideViewportController} = loadSource(scheduler.api)('hooks/useServerSideViewportController.ts');
    const latestDataVersionRef = {current: 8};
    scheduler.render(() => useServerSideViewportController({
        serverSide: true, dataVersion: 7, latestDataVersionRef,
        structuralPendingVersionRef: {current: null}, requestVersionRef: {current: 8},
    }));
    assert.equal(latestDataVersionRef.current, 8);
});

test('changing epoch cannot relabel a previous untagged delivery as current', () => {
    const render = rowWindow();
    render({data: [{_path: 'old'}]});
    const waiting = render({stateEpoch: 1, cacheKey: 'second'});
    assert.equal(waiting.getRow(0), null);
    assert.equal(render({data: [{_path: 'new'}]}).getRow(0)._path, 'new');
});

test('cache isolates equal display paths across column windows and live updates', () => {
    const scheduler = hooks();
    const {useRowCache} = loadSource(scheduler.api)('hooks/useRowCache.ts');
    const cache = scheduler.render(() => useRowCache({blockSize: 2}));
    const a = {_path: 'A|||', _rowKey: 'null-key'};
    const b = {_path: 'A|||', _rowKey: 'empty-key'};
    cache.setBlockLoaded(0, [{...a, price: 1, _sourceRow: {id: 5}}, {...b, price: 2}], 1);
    cache.setBlockLoaded(0, [{...b, count: 10}, {...a, count: 20}], 2);
    assert.deepEqual([cache.getRow(0).price, cache.getRow(1).price], [2, 1]);
    assert.equal(cache.getRow(1)._sourceRow, undefined, 'a leaf may no longer represent one source row');
    cache.patchRowsByKey(new Map([['null-key', {price: 5}]]));
    assert.deepEqual([cache.getRow(0).price, cache.getRow(1).price], [2, 5]);
});

const failure = {
    schemaVersion: 1, kind: 'data', status: 'error', requestId: 'viewport:s:tab-a:7',
    clientInstance: 'tab-a', stateEpoch: 3, windowSeq: 7,
    message: 'Traceback password=SECRET db://admin:SECRET@internal',
    payload: {code: 'resource_exhausted', resourceKind: 'query', retryAfterMs: 1501},
};
const retryIdentity = (windowSeq, stateEpoch = 3) => ({
    requestId: `viewport:s:tab-a:${windowSeq}`, windowSeq, stateEpoch, clientInstance: 'tab-a',
});
function lifecycle() {
    const scheduler = hooks();
    const load = loadSource(scheduler.api);
    const {useRuntimeResponseLifecycle} = load('runtime/useRuntimeResponseLifecycle.js');
    const {useRuntimeDataCommit} = load('hooks/useRuntimeDataCommit.ts');
    let error = null;
    const committed = [], resolved = [], notifications = [];
    let refreshes = 0;
    const args = {
        clientInstanceRef: {current: 'tab-a'}, stateEpochRef: {current: 3},
        latestDataVersionRef: {current: 6}, requestVersionRef: {current: 7},
        layoutRevisionRef: {current: null}, layoutAcknowledgedManifestRef: {current: ''},
        pivotLayoutOrderRef: {current: []}, latestLayoutSentManifestRef: {current: null},
        pendingDataProfilerCommitRef: {current: null}, finalizeTransactionHistoryResponse: noop,
        hydrateVisibleEditOverlay: noop, reconcileOptimisticCellValuesWithPayload: noop,
        setFormulaErrors: noop, setTransportDataState: update => committed.push(update({})),
        activeRuntimePayloadFetchRef: {current: null}, handledRuntimeResponseKeysRef: {current: new Set()},
        profilingEnabledRef: {current: false}, recordProfilerResponse: noop,
        clearPendingTransactionHistoryRequest: noop,
        resolvePendingRequest: response => resolved.push(response.requestId),
        setRuntimeDataError: update => {error = typeof update === 'function' ? update(error) : update;},
        showNotification: (...values) => notifications.push(values),
        scheduleSilentViewportRefresh: () => refreshes++,
        runtimeResponse: null,
    };
    function render(response, overrides = {}) {
        Object.assign(args, overrides, {runtimeResponse: response});
        scheduler.render(() => useRuntimeResponseLifecycle({...args, ...useRuntimeDataCommit(args)}));
    }
    return {render, args, committed, resolved, notifications, cleanup: scheduler.cleanup,
        get error() {return error;}, get refreshes() {return refreshes;}};
}
const success = (windowSeq, value = 'current') => ({...failure, status: 'data',
    requestId: `viewport:s:tab-a:${windowSeq}`, windowSeq,
    payload: {data: [{id: value, amount: 42}], dataVersion: windowSeq, rowCount: 1},
});

test('an old transaction patch cannot change the active filtered result', () => {
    const run = lifecycle();
    run.render({...success(7), kind: 'transaction', status: 'patched', stateEpoch: 2,
        payload: {dataVersion: 7, patch: {rows: [{_path: 'A', price: 99}]}}});
    assert.equal(run.committed.length, 0);
});

function filterHarness(activeFilterCol = null, initialOptions = {}) {
    const scheduler = hooks();
    const {useRuntimeFilterPopover} = loadSource(scheduler.api)('runtime/useRuntimeFilterPopover.js');
    const run = lifecycle();
    const requests = [];
    const pendingServerFilterOptionsRef = {current: null};
    let filterOptionMeta = {}, filterOptions = initialOptions;
    const shared = {
        pendingServerFilterOptionsRef,
        setTransportFilterOptionMetaState: update => {filterOptionMeta = update(filterOptionMeta);},
        setTransportFilterOptionsState: update => {filterOptions = update(filterOptions);},
        setEditorOptionsLoadingState: noop, emitEditLifecycleEvent: noop,
    };
    const dispatch = props => requests.push(props.runtimeRequest);
    const render = () => scheduler.render(() => useRuntimeFilterPopover({
        ...shared, filterOptionMeta, filterOptions, activeFilterCol, serverSide: true,
        dispatchServerSideRuntimeSetProps: dispatch,
    }));
    const respond = (request, status = 'ok', payload = {...request.payload, options: [request.payload.search]}) =>
        run.render({kind: 'filter_options', status, requestId: request.requestId, payload}, shared);
    return {render, requests, respond, get options() {return filterOptions;}, get meta() {return filterOptionMeta;}};
}

test('sidebar filters load independently of the header and of other columns', () => {
    const f = filterHarness();
    f.render().requestFilterOptions('desk', {search: 'rates'});
    f.render().requestFilterOptions('region', {search: 'east'});
    f.render();
    f.respond(f.requests[1]);
    f.respond(f.requests[0]);
    assert.deepEqual(f.options, {desk: ['rates'], region: ['east']});
    assert.equal(f.meta.desk.loading, false);
    assert.equal(f.meta.region.loading, false);
});

test('an empty transport error ends filter loading and permits an explicit retry', () => {
    const f = filterHarness('desk');
    f.render();
    f.render();
    f.respond(f.requests[0], 'error', {});
    assert.equal(f.meta.desk.loading, false);
    assert.equal(f.meta.desk.failed, true);
    const current = f.render();
    assert.equal(f.requests.length, 1);
    current.requestFilterOptions('desk');
    f.respond(f.requests[1]);
    assert.equal(f.meta.desk.failed, false);
});

test('filter retry repeats the failed page without restarting a successful first page', () => {
    const scheduler = hooks();
    const Filter = loadSource(scheduler.api)('components/Filters/MultiSelectFilter.js').default;
    const calls = [];
    const tree = scheduler.render(() => Filter({
        theme: {}, options: ['A'], optionMeta: {search: '', offset: 1, failed: true, hasMore: true},
        onSearchOptions: search => calls.push([search, 0]),
        onLoadMoreOptions: (search, offset) => calls.push([search, offset]),
    }));
    const retry = elements(tree).find(el => el.type === 'button' && el.props.children === 'Retry');
    retry.props.onClick();
    assert.deepEqual(calls, [['', 1]]);
    scheduler.cleanup();
});

test('a late filter error cannot interrupt a newer search', () => {
    const f = filterHarness();
    f.render().requestFilterOptions('desk', {search: 'a'});
    f.render().requestFilterOptions('desk', {search: 'ab'});
    f.respond(f.requests[0], 'error', {});
    assert.equal(f.meta.desk.loading, true);
    f.respond(f.requests[1]);
    assert.deepEqual(f.options.desk, ['ab']);
});

test('filter responses arriving out of order cannot overwrite the latest search', () => {
    const f = filterHarness('desk', {desk: ['before']});
    const {render, requests, respond} = f;
    render().requestFilterOptions('desk', {search: 'a'});
    render().requestFilterOptions('desk', {search: 'ab'});
    render();
    respond(requests[1]);
    respond(requests[0]);
    assert.deepEqual(f.options.desk, ['ab']);
    assert.equal(f.meta.desk.search, 'ab');
});

test('a superseded filter reply that arrives first leaves the newer search waiting', () => {
    const f = filterHarness('desk', {desk: ['before']});
    f.render().requestFilterOptions('desk', {search: 'a'});
    f.render().requestFilterOptions('desk', {search: 'ab'});
    const [older, newer] = f.requests.slice(-2);
    f.respond(older);
    assert.deepEqual(f.options.desk, ['before']);
    assert.equal(f.meta.desk.loading, true);
    // The same for a failure that names its column.
    f.respond(older, 'error', older.payload);
    assert.equal(f.meta.desk.loading, true);
    f.respond(newer);
    assert.deepEqual(f.options.desk, ['ab']);
    assert.equal(f.meta.desk.failed, false);
});

test('a filter reply without a request id must match the search and page it answers', () => {
    const {takeFilterOptionResponse} = loadSource(React)('runtime/filterOptionRequests.ts');
    const pending = new Map([['desk', {columnId: 'desk', requestId: 'filter-options:1:1', search: 'ab', offset: 50}]]);
    assert.equal(takeFilterOptionResponse(pending, undefined, {columnId: 'desk', search: 'a', offset: 50}), undefined);
    assert.equal(takeFilterOptionResponse(pending, undefined, {columnId: 'desk', search: 'ab', offset: 0}), undefined);
    assert.equal(takeFilterOptionResponse(pending, undefined, {columnId: 'desk', search: 'ab'}), undefined);
    assert.equal(pending.size, 1);
    assert.equal(takeFilterOptionResponse(pending, undefined, {columnId: 'desk', search: 'ab', offset: 50}), 'desk');
    assert.equal(pending.size, 0);
});

const canonicalKey = (...members) => JSON.stringify(members.map(([type, value]) => JSON.stringify({type, value, version: 1})));

test('client drill-through on duplicate labels returns only the clicked row', async () => {
    const {ClientPivotTransport} = loadSource(React)('runtime/client/clientPivotTransport.ts');
    const {gridPathKey} = loadSource(React)('runtime/rowIdentity.ts');
    const labels = [null, '', 'null', 'X', 'A|||B', '0'];
    const transport = new ClientPivotTransport({
        executionMode: 'client', tableName: 'sales',
        data: labels.map((desk, order) => ({region: 'A', desk, size: order === 5 ? null : order, order})),
    });
    const ask = async (kind, payload, rowFields = ['region', 'desk']) => {
        const response = await transport.request({
            schemaVersion: 1, kind, requestId: `${kind}-1`, table: 'sales',
            state: {rowFields, valConfigs: [{field: 'order', agg: 'sum'}]}, payload: {rowFields, ...payload},
        });
        return response.status === 'error' ? response.payload.code : response.payload.rows.map(row => row.order);
    };
    for (const kind of ['detail', 'drill']) {
        for (const [order, desk] of labels.entries()) {
            const rowPath = `A|||${desk ?? ''}`;
            const typed = canonicalKey(['str', 'A'], desk === null ? ['none', null] : ['str', desk]);
            assert.deepEqual(await ask(kind, {rowPath, rowKey: gridPathKey(['A', desk])}), [order], `${kind} ${desk}`);
            // The key the engine puts on every row, under either name, with or without a display path.
            assert.deepEqual(await ask(kind, {rowPath, rowKey: typed}), [order], `${kind} typed ${desk}`);
            assert.deepEqual(await ask(kind, {row_key: typed}), [order], `${kind} row_key ${desk}`);
        }
        const bySize = member => ask(kind, {rowKey: canonicalKey(['str', 'A'], member)}, ['region', 'size']);
        assert.deepEqual(await bySize(['int', '0']), [0]);
        assert.deepEqual(await bySize(['float', '1.0']), [1]);
        assert.deepEqual(await bySize(['none', null]), [5]);
        assert.deepEqual(await bySize(['str', '0']), [], 'the text "0" is not the number 0');
        // A group is asked for with its own fields. A display path still works alone.
        assert.deepEqual(await ask(kind, {rowKey: canonicalKey(['str', 'A'])}, ['region']), [0, 1, 2, 3, 4, 5]);
        assert.deepEqual(await ask(kind, {rowPath: 'A'}), [0, 1, 2, 3, 4, 5]);
        assert.deepEqual(await ask(kind, {rowPath: 'A|||X'}), [3]);
        for (const rowKey of ['not json', '5', '["A","X"]', canonicalKey(['str', 'A'], ['int', 'x']),
            canonicalKey(['str', 'A'], ['new', 'x']), '@pivot-path:broken',
            canonicalKey(['str', 'A'], ['str', 'X'], ['str', 'Y']), canonicalKey(['str', 'A']), '[]',
            '@pivot-path:%5B%5D']) {
            assert.equal(await ask(kind, {rowPath: 'A|||X', rowKey}), 'invalid_row_key', rowKey);
            assert.equal(await ask(kind, {rowKey}), 'invalid_row_key', rowKey);
        }
        for (const rowPath of ['A|||X|||Y', 'A|||', '|||X', 'A|||A|||B']) {
            assert.equal(await ask(kind, {rowPath}), 'ambiguous_row_path', rowPath);
        }
    }
    const query = {rowPath: '', rowKey: canonicalKey(['str', 'A'], ['none', null]), rowFields: ['region', 'desk']};
    assert.deepEqual((await transport.queryDrillThrough(query)).rows.map(row => row.order), [0]);
    await assert.rejects(transport.queryDrillThrough({...query, rowKey: 'not json'}), {code: 'invalid_row_key'});
});

test('a typed row key matches source values by value, not by spelling', () => {
    const {readRowKey} = loadSource(React)('runtime/rowIdentity.ts');
    const matches = (type, value, raw) => readRowKey(canonicalKey([type, value]))[0](raw);
    assert.equal(matches('int', '9007199254740993', 9007199254740993n), true);
    assert.equal(matches('int', '9007199254740993', 9007199254740992n), false);
    assert.equal(matches('int', '9007199254740993', 2 ** 53), false);
    assert.equal(matches('float', '-0.0', 0), true);
    assert.equal(matches('float', 'inf', Infinity), true);
    assert.equal(matches('decimal', '1.10', 1.1), true);
    assert.equal(matches('decimal', '1.10', '1.1'), true);
    assert.equal(matches('decimal', '1E+2', 100n), true);
    assert.equal(matches('decimal', '-0.00', '0'), true);
    assert.equal(matches('decimal', '9007199254740993.00', '9007199254740993.0'), true);
    assert.equal(matches('decimal', '9007199254740993.00', '9007199254740992.00'), false);
    assert.equal(matches('decimal', '9007199254740993.00', 9007199254740992n), false);
    assert.equal(matches('decimal', '9007199254740993.00', 2 ** 53), false);
    assert.equal(matches('decimal', '0.10000000000000001', 0.1), false);
    assert.equal(matches('decimal', '1.10', ''), false);
    assert.equal(matches('float', '9007199254740992.0', 9007199254740993n), false);
    assert.equal(matches('float', '1e+22', 1e22), true);
    assert.equal(matches('bool', true, 'true'), false);
    assert.equal(matches('datetime', '2025-01-02T00:00:00', '2025-01-02 00:00:00'), true);
    assert.equal(matches('datetime', '2025-01-02T03:04:05.120000', new Date('2025-01-02T03:04:05.120Z')), true);
    assert.equal(matches('date', '2025-01-02', '2025-01-02'), true);
    assert.equal(matches('date', '2025-01-02', '2025-01-03'), false);
    assert.equal(matches('none', null, undefined), true);
    assert.equal(matches('none', null, ''), false);
});

test('superseded layout and retained responses cannot start new work', () => {
    const run = lifecycle();
    let fetches = 0;
    run.args.requestVersionRef.current = 8;
    run.render({...failure, status: 'stale'});
    run.render({...failure, status: 'layout_required', payload: {}});
    run.render({...success(7), payload: {payloadRef: {url: '/payload/old'}}}, {
        payloadTransport: {fetchPayload: async () => { fetches++; return {}; }},
    });
    assert.equal(run.refreshes, 0);
    assert.equal(run.args.layoutAcknowledgedManifestRef.current, '');
    assert.equal(fetches, 0);
});

test('null performance options preserve automatic sizing while explicit zero disables prefetch', () => {
    const {normalizePerformanceConfigValue} = loadSource(React)('hooks/usePivotNormalization.ts');
    const settings = normalizePerformanceConfigValue({cacheBlockSize: null, columnOverscan: '', prefetchColumns: 0});
    assert.equal(settings.cacheBlockSize, null);
    assert.equal(settings.columnOverscan, null);
    assert.equal(settings.prefetchColumns, 0);
});

test('retained payload failure after a filter change stays silent', async () => {
    const run = lifecycle();
    let reject;
    run.render({...success(7), payload: {payloadRef: {url: '/payload/old'}}}, {
        payloadTransport: {fetchPayload: () => new Promise((_, fail) => { reject = fail; })},
    });
    run.args.stateEpochRef.current++;
    reject(new Error('expired'));
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(run.notifications.length, 0);
    assert.equal(run.refreshes, 0);
});

test('conflicting payload identities never override a current envelope', async () => {
    for (const mismatch of [{clientInstance: 'other'}, {state_epoch: 2}, {windowSeq: 6}]) {
        const run = lifecycle();
        run.render({...success(7), payload: {payloadRef: {url: '/payload/ref'}}}, {
            payloadTransport: {fetchPayload: async () => ({...success(7).payload, ...mismatch})},
        });
        await new Promise(resolve => setImmediate(resolve));
        assert.equal(run.committed.length, 0, JSON.stringify(mismatch));
    }
});

test('an admission response cannot attach to a newer window', () => {
    // The Python integration test supplies a real TestClient response; the
    // standalone Node suite runs the same acceptance check with a literal case.
    const response = process.env.PIVOT_HTTP_ADMISSION_RESPONSE
        ? JSON.parse(fs.readFileSync(process.env.PIVOT_HTTP_ADMISSION_RESPONSE, 'utf8'))
        : {...failure, clientInstance: 'browser-tab-a'};
    const newer = lifecycle();
    newer.args.clientInstanceRef.current = 'browser-tab-a';
    newer.args.requestVersionRef.current = 8;
    newer.render(response);
    assert.equal(newer.error, null, 'a rejected window 7 must not show an alert for window 8');
    newer.cleanup();
    const current = lifecycle();
    current.args.clientInstanceRef.current = 'browser-tab-a';
    current.render(response);
    assert.equal(current.error.failedRequest.windowSeq, 7);
    current.cleanup();
});

test('current generic and structured data failures expose safe inline recovery and resolve pending', () => {
    for (const payload of [{}, failure.payload]) {
        const run = lifecycle();
        run.render({...failure, payload});
        assert.ok(run.error, 'the terminal data failure needs inline recovery');
        assert.equal(run.error.retrying, false);
        assert.deepEqual(run.error.failedRequest, retryIdentity(7));
        assert.doesNotMatch(JSON.stringify(run.error), /SECRET|Traceback|db:\/\//);
        assert.deepEqual(run.resolved, ['viewport:s:tab-a:7']);
        assert.deepEqual(run.notifications, []);
        assert.equal(run.refreshes, 0);
    }
});

test('unknown worker layout token retries with the saved manifest without showing a data error', () => {
    const run = lifecycle();
    run.render({...failure, status: 'layout_required', payload: {}});
    assert.equal(run.args.layoutAcknowledgedManifestRef.current, '__layout_retry__');
    assert.equal(run.refreshes, 1);
    assert.equal(run.error, null);
    assert.deepEqual(run.resolved, ['viewport:s:tab-a:7']);
});

test('an unanswered structural request is replayed instead of waiting on a viewport refresh', () => {
    for (const status of ['layout_required', 'stale']) {
        const run = lifecycle(), replayed = [];
        run.render({...failure, status, payload: {}}, {replayRequest: version => replayed.push(version) > 0});
        assert.deepEqual(replayed, [7]);
        assert.equal(run.refreshes, 0, 'viewport refreshes are held back until the structural request is answered');
        run.cleanup();
    }
});

test('a replayed expansion keeps its rows, carries the layout, and is sent only once', () => {
    const scheduler = hooks();
    const load = loadSource(scheduler.api);
    const {useRuntimeStructuralSync} = load('runtime/useRuntimeStructuralSync.js');
    const ref = current => ({current});
    const sent = [], pending = [], requestVersionRef = ref(6), pendingExpansionRef = ref(null);
    const state = {serverSide: true, serverSideBlockSize: 48, tableName: 'trips', rowFields: ['borough'], expanded: {}};
    const replay = expanded => scheduler.render(() => useRuntimeStructuralSync({
        actions: {
            beginExpansionRequest: () => ({version: ++requestVersionRef.current, stateEpoch: 3, abortGeneration: 2}),
            beginStructuralTransaction: () => ({version: ++requestVersionRef.current, stateEpoch: 3, abortGeneration: 2}),
            buildRuntimeRequestStateOverride: () => null,
            buildLayoutRequestFields: force => ({layoutRevision: 'known', layoutManifest: force ? ['p:a'] : undefined}),
            markRequestPending: value => pending.push(value),
            resolveStableRequestedColumnWindow: () => ({start: 0, end: 5}),
            setPendingColumnSkeletonCount: noop,
        },
        refs: {
            abortGenerationRef: ref(2), clientInstanceRef: ref('tab-a'), expansionScrollRestoreRafRef: ref(null),
            expansionScrollRestoreRef: ref(null), latestDataVersionRef: ref(6), latestRequestedViewportRef: ref(null),
            latestViewportRef: ref(null), needsColSchemaRef: ref(false), parentRef: ref(null), pendingExpansionRef,
            requestVersionRef, sessionIdRef: ref('s'), setPropsRef: ref(value => sent.push(value.runtimeRequest.payload)),
            structuralPendingVersionRef: ref(null),
        },
        state: {...state, expanded}, initialState: {...state, layoutMode: undefined},
    }));
    replay({});
    sent.length = 0;
    pendingExpansionRef.current = {anchorBlock: 1};
    const replayRequest = replay({Bronx: true});
    const [first] = sent;
    assert.equal(first.intent, 'expansion');
    assert.equal(first.layoutManifest, undefined);

    assert.equal(replayRequest(first.version - 1), false, 'the answer to an older request replays nothing');
    assert.equal(replayRequest(first.version), true);
    const second = sent[1];
    assert.deepEqual([second.intent, second.start, second.end], ['expansion', first.start, first.end]);
    assert.deepEqual(second.layoutManifest, ['p:a']);
    assert.equal(second.version, first.version + 1);
    assert.equal(second.window_seq, second.version);
    assert.equal(pendingExpansionRef.current.expectedVersion, second.version);
    assert.equal(pending.at(-1).version, second.version);

    assert.equal(replayRequest(second.version), false, 'a server that keeps refusing is not asked forever');
    assert.equal(sent.length, 2);
    scheduler.cleanup();
});

test('a self-consistent response for the previous column order cannot commit', () => {
    const run = lifecycle();
    const oldRevision = 'a'.repeat(64);
    run.args.requestVersionRef.current = 8;
    run.args.layoutRevisionRef.current = oldRevision;
    run.args.layoutAcknowledgedManifestRef.current = 'p:old';
    run.args.pivotLayoutOrderRef.current = ['p:new'];
    run.args.latestLayoutSentManifestRef.current = run.args.pivotLayoutOrderRef.current;
    run.render({...success(8), payload: {
        ...success(8).payload, layoutRevision: oldRevision,
        colSchema: {layoutRevision: oldRevision, columns: []},
    }});
    assert.equal(run.committed.length, 0);
});

test('an unchanged-order worker retry can return the same layout revision', () => {
    const run = lifecycle();
    const revision = 'a'.repeat(64);
    run.args.requestVersionRef.current = 8;
    run.args.layoutRevisionRef.current = revision;
    run.args.layoutAcknowledgedManifestRef.current = '__layout_retry__';
    run.args.pivotLayoutOrderRef.current = ['p:current'];
    run.args.latestLayoutSentManifestRef.current = run.args.pivotLayoutOrderRef.current;
    run.render({...success(8), payload: {
        ...success(8).payload, layoutRevision: revision,
        colSchema: {layoutRevision: revision, columns: []},
    }});
    assert.equal(run.committed.length, 1);
});

test('stale, superseded, foreign-client and old-epoch failures stay silent', () => {
    for (const response of [
        {...failure, status: 'stale'}, {...failure, windowSeq: 6},
        {...failure, clientInstance: 'other-tab'}, {...failure, stateEpoch: 2},
        {...failure, window_seq: 6, windowSeq: undefined},
    ]) {
        const run = lifecycle(); run.render(response);
        assert.equal(run.error, null);
        assert.equal(run.committed.length, 0);
    }
});

test('a successful current retry clears the error and late failures or rows cannot overwrite it', () => {
    const run = lifecycle();
    run.render(failure);
    assert.ok(run.error);
    run.args.requestVersionRef.current = 8;
    run.render(success(7, 'late-before-retry'));
    assert.ok(run.error, 'an old success must not dismiss recovery');
    assert.equal(run.committed.length, 0, 'an old success must not replace current cells');
    run.render(success(8));
    assert.equal(run.error, null);
    assert.equal(run.committed[0].data[0].id, 'current');
    run.render({...failure, requestId: 'late-error', windowSeq: 7});
    run.render({...success(7, 'late-after-retry'), requestId: 'late-success'});
    assert.equal(run.error, null);
    assert.equal(run.committed.length, 1);
});

test('retained delivery abort stays silent and expiry retains its existing toast and automatic refresh', async () => {
    const tick = () => new Promise(resolve => setImmediate(resolve));
    const originalError = console.error;
    console.error = noop;
    try {
        for (const name of ['AbortError', 'Error']) {
            const run = lifecycle();
            run.render({...success(7), payload: {payloadRef: {id: 'blob', url: '/payload/blob'}}}, {
                payloadTransport: {fetchPayload: async () => {const error = new Error('SECRET'); error.name = name; throw error;}},
            });
            await tick();
            assert.equal(run.error, null);
            assert.equal(run.notifications.length, name === 'AbortError' ? 0 : 1);
            assert.equal(run.refreshes, name === 'AbortError' ? 0 : 1);
            run.cleanup();
        }
    } finally {console.error = originalError;}
});

test('late retained data from before retry cannot commit or clear the current error', async () => {
    const run = lifecycle();
    let release;
    run.render({...success(7), payload: {payloadRef: {id: 'blob', url: '/payload/blob'}}}, {
        payloadTransport: {fetchPayload: () => new Promise(resolve => {release = resolve;})},
    });
    run.args.requestVersionRef.current = 8;
    release({data: [{id: 'obsolete'}], dataVersion: 7});
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(run.committed.length, 0);
    run.render({...failure, requestId: 'retry-failed', windowSeq: 8});
    assert.ok(run.error);
    run.cleanup();
});

test('a current retry with retained data dismisses recovery only after its payload commits', async () => {
    const run = lifecycle();
    run.render(failure);
    run.args.requestVersionRef.current = 8;
    let release;
    run.render({...success(8), payload: {payloadRef: {id: 'retry-blob', url: '/payload/retry'}}}, {
        payloadTransport: {fetchPayload: () => new Promise(resolve => {release = resolve;})},
    });
    assert.ok(run.error, 'delivery has not completed yet');
    assert.equal(run.committed.length, 0);
    release({data: [{id: 'current-retained'}], dataVersion: 8, rowCount: 1});
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(run.error, null);
    assert.equal(run.committed[0].data[0].id, 'current-retained');
    run.cleanup();
});

function elements(node) {
    if (!node || typeof node !== 'object') return [];
    return [node, ...React.Children.toArray(node.props?.children).flatMap(elements)];
}

test('the shared canvas renders one alert with a keyboard-native Retry action and safe copy', () => {
    const load = loadSource(React);
    const {PivotWorkspaceCanvas} = load('components/PivotWorkspaceCanvas.js');
    const {createWorkspacePresentation} = load('runtime/createWorkspacePresentation.ts');
    const canvas = createWorkspacePresentation({
        runtimeDataError: {retrying: false, message: 'SECRET'}, retryRuntimeData: noop,
        uiConfig: {}, theme: {}, detailConfig: {}, paginationConfig: {},
    });
    const tree = PivotWorkspaceCanvas({canvas});
    // Resolve the actual error component only; charts/table require DOM geometry.
    const alerts = elements(tree).flatMap(node => {
        if (node.props?.role === 'alert') return [node];
        if (typeof node.type === 'function' && node.type.name === 'RuntimeDataError') {
            return elements(node.type(node.props)).filter(child => child.props?.role === 'alert');
        }
        return [];
    });
    assert.equal(alerts.length, 1);
    const html = renderToStaticMarkup(alerts[0]);
    assert.match(html, /could not|couldn&#x27;t|unable|failed/i);
    assert.doesNotMatch(html, /SECRET|resource_exhausted|Traceback/);
    const retry = elements(alerts[0]).find(node => node.type === 'button');
    assert.equal(retry.props.type, 'button');
    assert.equal(retry.props.children, 'Retry');
    assert.equal(retry.props.onClick, noop);
    const emptyTree = PivotWorkspaceCanvas({canvas: {...canvas, runtimeDataError: null}});
    assert.equal(elements(emptyTree).filter(node => node.props?.role === 'alert').length, 0);
});

test('Retry immediately creates a fresh current viewport request despite failed inflight deduplication', () => {
    const scheduler = hooks();
    const virtualizer = {getVirtualItems: () => [], measure: noop};
    const load = loadSource(scheduler.api, virtualizer);
    const {useServerSideRowModel} = load('hooks/useServerSideRowModel.ts');
    const requests = [], pending = [];
    const scroll = {scrollTop: 0, clientHeight: 320};
    const args = {parentRef: {current: scroll}, serverSide: true, rowCount: 1000, rowHeight: 32,
        data: [], requestVersionRef: {current: 6}, stateEpoch: 3, abortGeneration: 2,
        sessionId: 's', clientInstance: 'tab-a', colStart: 2, colEnd: 5,
        setProps: value => requests.push(value.runtimeRequest), onViewportRequest: value => pending.push(value),
    };
    // Effects need a browser. The public refresh command itself runs the real
    // viewport block selection, invalidation, deduplication and request generator.
    const model = scheduler.render(() => useServerSideRowModel(args), false);
    assert.equal(model.requestVisibleViewportRefresh(), true);
    assert.equal(requests[0].requestId, 'viewport:s:tab-a:7');
    assert.equal(model.requestVisibleViewportRefresh(undefined, undefined, {retry: retryIdentity(7)}), true,
        'a failed inflight entry must not suppress the user retry');
    assert.equal(requests[1].requestId, 'viewport:s:tab-a:8');
    assert.equal(pending[1].silent, false, 'user retry retains the ordinary loading path');
    scroll.scrollTop = 3200;
    assert.equal(model.requestVisibleViewportRefresh(12, 15, {retry: retryIdentity(8)}), true);
    assert.equal(requests[2].requestId, 'viewport:s:tab-a:9');
    assert.equal(requests[2].payload.start, 96, 'retry derives row window from current scroll');
    assert.equal(requests[2].payload.state_epoch, 3);
    assert.equal(requests[2].payload.abort_generation, 2);
    assert.equal(requests[2].payload.col_start, 10);
    assert.equal(requests[2].payload.col_end, 17);
});

test('the rendered Retry action drives real viewport generation, pending UI and terminal recovery', () => {
    const scheduler = hooks();
    const virtualizer = {getVirtualItems: () => [], measure: noop};
    const load = loadSource(scheduler.api, virtualizer);
    const {useServerSideRowModel} = load('hooks/useServerSideRowModel.ts');
    const {useRuntimeDataRetry} = load('runtime/useRuntimeDataRetry.js');
    const {RuntimeDataError} = load('components/RuntimeDataError.js');
    const run = lifecycle();
    const requests = [];
    const args = {parentRef: {current: {scrollTop: 0, clientHeight: 320}}, serverSide: true,
        rowCount: 1000, rowHeight: 32, data: [], requestVersionRef: run.args.requestVersionRef,
        stateEpoch: 3, sessionId: 's', clientInstance: 'tab-a', setProps: value => requests.push(value.runtimeRequest),
    };
    run.render(failure);
    function render() {
        return scheduler.render(() => {
            const viewport = useServerSideRowModel(args);
            const recovery = useRuntimeDataRetry({runtimeDataError: run.error,
                setRuntimeDataError: run.args.setRuntimeDataError,
                requestVersionRef: run.args.requestVersionRef, stateEpochRef: run.args.stateEpochRef,
                clientInstanceRef: run.args.clientInstanceRef,
                requestVisibleViewportRefresh: viewport.requestVisibleViewportRefresh});
            return RuntimeDataError({error: recovery.runtimeDataError, onRetry: recovery.retryRuntimeData, theme: {}});
        }, false);
    }
    let alert = render();
    elements(alert).find(node => node.type === 'button').props.onClick();
    assert.equal(requests.length, 1);
    assert.equal(requests[0].requestId, 'viewport:s:tab-a:8');
    alert = render();
    const pendingButton = elements(alert).find(node => node.type === 'button');
    assert.equal(pendingButton.props.disabled, true);
    pendingButton.props.onClick();
    assert.equal(requests.length, 1, 'retry must not dispatch again while pending');
    run.render({...failure, requestId: requests[0].requestId, windowSeq: 8});
    alert = render();
    assert.equal(elements(alert).find(node => node.type === 'button').props.disabled, false);
    elements(alert).find(node => node.type === 'button').props.onClick();
    assert.equal(requests[1].requestId, 'viewport:s:tab-a:9');
    run.render(success(9));
    assert.equal(render(), null);
    assert.equal(run.committed[0].data[0].id, 'current');
});

test('canonical and Dash error envelopes clear their real pending viewport loading state', () => {
    for (const response of [failure, {...failure, windowSeq: undefined, window_seq: 7}]) {
        const scheduler = hooks();
        const load = loadSource(scheduler.api);
        const {useServerSideViewportController} = load('hooks/useServerSideViewportController.ts');
        const {coerceTransportNumber} = load('hooks/usePivotNormalization.ts');
        const args = {serverSide: true, effectiveRowCount: 10, responseColumns: [], dataVersion: 6,
            stateEpoch: 3, filteredData: [], rowFields: [], colFields: [],
            structuralPendingVersionRef: {current: null}, requestVersionRef: {current: 7},
            latestDataVersionRef: {current: 6}, coerceTransportNumber,
            mergeSparseColSchema: noop, isSparseSchemaRangeLoaded: () => false,
        };
        const render = () => scheduler.render(() => useServerSideViewportController(args), false);
        const controller = render();
        controller.markRequestPending({version: 7});
        try {
            assert.equal(controller.resolvePendingRequest(response), true,
                'a V1 canonical error must retire its actual pending request');
            assert.equal(render().isRequestPending, false);
        } finally {controller.resolvePendingRequest({version: 7});}
    }
});

test('an error without optional request identity remains stable across response callback changes', () => {
    const run = lifecycle();
    const response = {...failure, requestId: undefined};
    run.render(response);
    assert.ok(run.error);
    const first = run.error;
    run.render(response, {recordProfilerResponse: () => {}});
    assert.equal(run.error, first, 'reprocessing an unkeyed error must not trigger a render loop');
});

test('explicit error recovery can retry a failed structural request before its loading timeout', () => {
    const scheduler = hooks();
    const load = loadSource(scheduler.api, {getVirtualItems: () => [], measure: noop});
    const {useServerSideRowModel} = load('hooks/useServerSideRowModel.ts');
    const requests = [];
    const model = scheduler.render(() => useServerSideRowModel({
        parentRef: {current: {scrollTop: 640, clientHeight: 320}}, serverSide: true,
        rowCount: 1000, rowHeight: 32, data: [], requestVersionRef: {current: 7},
        stateEpoch: 4, structuralInFlight: true, needsColSchema: true,
        sessionId: 's', clientInstance: 'tab-a', setProps: value => requests.push(value.runtimeRequest),
    }), false);
    assert.equal(model.requestVisibleViewportRefresh(), false);
    assert.equal(model.requestVisibleViewportRefresh(undefined, undefined, {retry: retryIdentity(7, 4)}), true,
        'a failed structural request must not leave Retry blocked for ten seconds');
    assert.equal(requests[0].requestId, 'viewport:s:tab-a:8');
    assert.equal(requests[0].payload.state_epoch, 4);
    assert.equal(requests[0].payload.needs_col_schema, true);
});

test('direct HTTP overload and thrown failures reach shared safe recovery while AbortError is silent', async () => {
    for (const scenario of ['overload', 'failure', 'abort']) {
        const scheduler = hooks();
        // Only the workspace's presentation root is suppressed; request dispatch,
        // HTTP decoding, error conversion and shared response processing are real.
        const load = loadSource(scheduler.api, undefined, true);
        const {PivotWorkspace} = load('components/PivotWorkspace.tsx');
        const {HttpPivotTransport} = load('runtime/httpTransport.ts');
        const transport = scenario === 'overload'
            ? new HttpPivotTransport({fetchImpl: async () => new Response(JSON.stringify(failure), {
                status: 503, headers: {'Content-Type': 'application/json'},
            })})
            : {request: async () => {
                if (scenario === 'abort') throw new DOMException('SECRET', 'AbortError');
                throw new Error('Traceback db://admin:SECRET@internal');
            }};
        const render = () => scheduler.render(() => PivotWorkspace({transport, table: 'sales'}));
        const root = render();
        root.props.setProps({runtimeRequest: {schemaVersion: 1, kind: 'data',
            requestId: 'viewport:s:tab-a:7', clientInstance: 'tab-a', stateEpoch: 3, windowSeq: 7,
            payload: {intent: 'viewport'},
        }});
        await new Promise(resolve => setImmediate(resolve));
        const response = render().props.runtimeResponse;
        if (scenario === 'abort') {
            assert.equal(response, undefined);
        } else {
            assert.equal(response.status, 'error');
            const run = lifecycle(); run.render(response);
            assert.ok(run.error);
            const {RuntimeDataError} = load('components/RuntimeDataError.js');
            const html = renderToStaticMarkup(RuntimeDataError({error: run.error, onRetry: noop, theme: {}}));
            assert.doesNotMatch(html, /SECRET|Traceback|internal/);
            assert.match(html, /Retry/);
        }
        scheduler.cleanup();
    }
});

test('an old alert cannot retire a newer active viewport request but the current failure remains retryable', () => {
    const scheduler = hooks();
    const load = loadSource(scheduler.api, {getVirtualItems: () => [], measure: noop});
    const {useServerSideRowModel} = load('hooks/useServerSideRowModel.ts');
    const {useRuntimeDataRetry} = load('runtime/useRuntimeDataRetry.js');
    const {RuntimeDataError} = load('components/RuntimeDataError.js');
    const run = lifecycle();
    run.args.requestVersionRef.current = 6;
    const requests = [];
    const scroll = {scrollTop: 0, clientHeight: 320};
    const args = {parentRef: {current: scroll}, serverSide: true, rowCount: 1000, rowHeight: 32,
        data: [], requestVersionRef: run.args.requestVersionRef, stateEpoch: 3,
        sessionId: 's', clientInstance: 'tab-a', setProps: value => requests.push(value.runtimeRequest),
    };
    function render() {
        return scheduler.render(() => {
            const model = useServerSideRowModel(args);
            const recovery = useRuntimeDataRetry({runtimeDataError: run.error,
                setRuntimeDataError: run.args.setRuntimeDataError,
                requestVersionRef: run.args.requestVersionRef, stateEpochRef: run.args.stateEpochRef,
                clientInstanceRef: run.args.clientInstanceRef,
                requestVisibleViewportRefresh: model.requestVisibleViewportRefresh});
            return {model, alert: RuntimeDataError({error: recovery.runtimeDataError, onRetry: recovery.retryRuntimeData, theme: {}})};
        }, false);
    }
    const originalNow = Date.now;
    let now = 10000;
    Date.now = () => now;
    try {
        const first = render();
        assert.equal(first.model.requestVisibleViewportRefresh(), true);
        run.render(failure);
        const failed = render();
        const oldRetry = elements(failed.alert).find(node => node.type === 'button').props.onClick;
        now += 500;
        scroll.scrollTop = 3200;
        assert.equal(failed.model.requestVisibleViewportRefresh(), true);
        assert.equal(requests[1].requestId, 'viewport:s:tab-a:8');
        oldRetry(); // A click already queued before React rerenders must also be safe.
        assert.equal(requests.length, 2, 'the old alert must not supersede active request 8 with request 9');
        const active = render();
        assert.equal(elements(active.alert).find(node => node.type === 'button').props.disabled, true);
        run.render({...failure, requestId: 'viewport:s:tab-a:8', windowSeq: 8});
        const current = render();
        const retryCurrent = elements(current.alert).find(node => node.type === 'button');
        assert.equal(retryCurrent.props.disabled, false);
        retryCurrent.props.onClick();
        assert.equal(requests[2].requestId, 'viewport:s:tab-a:9');
        run.render(success(9));
        assert.equal(render().alert, null);
    } finally {Date.now = originalNow; scheduler.cleanup();}
});

test('the viewport recovery boundary rejects stale generation, epoch, client and unscoped bypass tokens', () => {
    for (const retry of [retryIdentity(6), retryIdentity(7, 2), {...retryIdentity(7), clientInstance: 'other-tab'}, true]) {
        const scheduler = hooks();
        const load = loadSource(scheduler.api, {getVirtualItems: () => [], measure: noop});
        const {useServerSideRowModel} = load('hooks/useServerSideRowModel.ts');
        const requests = [];
        const model = scheduler.render(() => useServerSideRowModel({
            parentRef: {current: {scrollTop: 0, clientHeight: 320}}, serverSide: true,
            rowCount: 1000, rowHeight: 32, data: [], requestVersionRef: {current: 7},
            stateEpoch: 3, sessionId: 's', clientInstance: 'tab-a',
            setProps: value => requests.push(value.runtimeRequest),
        }), false);
        assert.equal(model.requestVisibleViewportRefresh(undefined, undefined, {retry}), false);
        assert.equal(requests.length, 0, 'an invalid retry token cannot fall through to ordinary dispatch');
        assert.equal(model.requestVisibleViewportRefresh(undefined, undefined, {retry: retryIdentity(7)}), true);
        assert.equal(requests[0].requestId, 'viewport:s:tab-a:8');
    }
});

test('an unkeyed error keeps its received generation across callback reruns and distinct later errors remain retryable', () => {
    const scheduler = hooks();
    const load = loadSource(scheduler.api, {getVirtualItems: () => [], measure: noop});
    const {useServerSideRowModel} = load('hooks/useServerSideRowModel.ts');
    const {useRuntimeDataRetry} = load('runtime/useRuntimeDataRetry.js');
    const {RuntimeDataError} = load('components/RuntimeDataError.js');
    const run = lifecycle();
    run.args.requestVersionRef.current = 6;
    const requests = [];
    const scroll = {scrollTop: 0, clientHeight: 320};
    const args = {parentRef: {current: scroll}, serverSide: true, rowCount: 1000, rowHeight: 32,
        data: [], requestVersionRef: run.args.requestVersionRef, stateEpoch: 3,
        sessionId: 's', clientInstance: 'tab-a', setProps: value => requests.push(value.runtimeRequest),
    };
    function render() {
        return scheduler.render(() => {
            const model = useServerSideRowModel(args);
            const recovery = useRuntimeDataRetry({runtimeDataError: run.error,
                setRuntimeDataError: run.args.setRuntimeDataError,
                requestVersionRef: run.args.requestVersionRef, stateEpochRef: run.args.stateEpochRef,
                clientInstanceRef: run.args.clientInstanceRef,
                requestVisibleViewportRefresh: model.requestVisibleViewportRefresh});
            return {model, alert: RuntimeDataError({error: recovery.runtimeDataError, onRetry: recovery.retryRuntimeData, theme: {}})};
        }, false);
    }
    const originalNow = Date.now;
    let now = 10000;
    Date.now = () => now;
    try {
        render().model.requestVisibleViewportRefresh();
        // Both identity fields are optional in a valid V1 error response.
        const unkeyed = {...failure};
        delete unkeyed.requestId;
        delete unkeyed.windowSeq;
        run.render(unkeyed);
        assert.equal(run.error.failedRequest.windowSeq, 7);
        const captured = run.error;
        now += 500;
        scroll.scrollTop = 3200;
        render().model.requestVisibleViewportRefresh();
        assert.equal(requests[1].requestId, 'viewport:s:tab-a:8');
        run.render(unkeyed, {recordProfilerResponse: () => {}});
        const oldButton = elements(render().alert).find(node => node.type === 'button');
        oldButton.props.onClick();
        assert.equal(requests.length, 2, 'reprocessing an unkeyed error cannot rebind Retry to active request 8');
        assert.equal(run.error, captured);
        assert.equal(run.error.failedRequest.windowSeq, 7);
        assert.equal(oldButton.props.disabled, true);

        // A genuinely new received error, even with identical contents and no
        // optional identity, belongs to the current request and remains usable.
        const later = {...unkeyed};
        run.render(later);
        assert.equal(run.error.failedRequest.windowSeq, 8);
        const currentButton = elements(render().alert).find(node => node.type === 'button');
        assert.equal(currentButton.props.disabled, false);
        currentButton.props.onClick();
        assert.equal(requests[2].requestId, 'viewport:s:tab-a:9');
        run.render(success(9));
        assert.equal(render().alert, null);
        run.render(unkeyed, {recordProfilerResponse: () => {}});
        assert.equal(render().alert, null, 'an already-handled error cannot reappear after current success');
    } finally {Date.now = originalNow; scheduler.cleanup();}
});
