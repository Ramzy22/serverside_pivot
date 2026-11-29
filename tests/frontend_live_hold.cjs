// A frozen or paused live view is held: rows reloaded by ordinary viewport fetches keep the
// stream's held values, and releasing the hold asks the grid to refetch live rows.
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

let refreshes = 0;
const store = new ViewportSubscriptionStore();
store.setCallbacks({ onTriggerViewportRefresh: () => { refreshes += 1; } });
store.patchStatus({ active: true, connectionStatus: 'live', subscriptionId: 'sub_1' });

store.ingestFrame({ type: 'SNAPSHOT', seq: 1, subscriptionId: 'sub_1', sourceRevision: 10, rows: [
    { _path: 'Equities', _canonicalPath: 'EQ', pnl: 300 },
] });
const fetchedLive = { _path: 'Equities', _canonicalPath: 'EQ', pnl: 900, desk: 'Equities' };
assert.strictEqual(store.overlayHeldRow(fetchedLive), fetchedLive, 'a live stream never rewrites fetched rows');

// Freeze: the stream delivers the snapshot values; a later live fetch must not replace them.
store.ingestFrame({ type: 'SNAPSHOT', seq: 2, subscriptionId: 'sub_1', sourceRevision: 11,
    frozenSnapshotId: 'snap_1', pauseMode: 'freeze_snapshot', rows: [
        { _path: 'Equities', _canonicalPath: 'EQ', pnl: 310 },
    ] });
assert.strictEqual(store.getStatus().connectionStatus, 'frozen');
assert.ok(store.isHeld());
assert.deepStrictEqual(store.overlayHeldRow(fetchedLive), { ...fetchedLive, pnl: 310 }, 'frozen value wins over a live fetch');
assert.strictEqual(store.overlayHeldRow({ _path: 'Other', pnl: 5 }).pnl, 5, 'rows the stream never delivered pass through');
assert.strictEqual(refreshes, 0);

// Unfreeze: hold released, rows pass through again and the grid is asked to refetch.
store.ingestFrame({ type: 'SNAPSHOT', seq: 3, subscriptionId: 'sub_1', sourceRevision: 12,
    frozenSnapshotId: null, pauseMode: 'active', rows: [
        { _path: 'Equities', _canonicalPath: 'EQ', pnl: 920 },
    ] });
assert.ok(!store.isHeld());
assert.strictEqual(store.overlayHeldRow(fetchedLive), fetchedLive);
assert.strictEqual(refreshes, 1, 'releasing the freeze refreshes the visible viewport once');

// Pause holds the last streamed values the same way.
store.ingestFrame({ type: 'HEARTBEAT', seq: 4, subscriptionId: 'sub_1', paused: true, pauseMode: 'pause_live', bufferedUpdates: 3 });
assert.ok(store.isHeld());
assert.strictEqual(store.overlayHeldRow(fetchedLive).pnl, 920, 'paused view keeps the last streamed value');
store.ingestFrame({ type: 'HEARTBEAT', seq: 5, subscriptionId: 'sub_1', paused: false, pauseMode: 'active' });
assert.strictEqual(refreshes, 2);

// Scrolling within the SAME frozen snapshot preserves previously streamed pages while
// switching to a new frozen snapshot drops rows removed from the previous snapshot.
store.ingestFrame({ type: 'SNAPSHOT', seq: 6, subscriptionId: 'sub_1', sourceRevision: 13,
    frozenSnapshotId: 'snap_2', pauseMode: 'freeze_snapshot', rows: [
        { _path: 'Equities', _canonicalPath: 'EQ', pnl: 400 },
        { _path: 'Rates', _canonicalPath: 'RT', pnl: 150 },
    ] });
store.ingestFrame({ type: 'SNAPSHOT', seq: 7, subscriptionId: 'sub_1', sourceRevision: 13,
    frozenSnapshotId: 'snap_2', pauseMode: 'freeze_snapshot', rows: [
        { _path: 'FX', _canonicalPath: 'FX', pnl: 250 },
    ] });
assert.strictEqual(store.overlayHeldRow({ _path: 'Equities', _canonicalPath: 'EQ', pnl: 999 }).pnl, 400,
    'same frozen snapshot retains earlier scrolled pages');
assert.strictEqual(store.overlayHeldRow({ _path: 'FX', _canonicalPath: 'FX', pnl: 999 }).pnl, 250);

store.ingestFrame({ type: 'SNAPSHOT', seq: 8, subscriptionId: 'sub_1', sourceRevision: 14,
    frozenSnapshotId: 'snap_3', pauseMode: 'freeze_snapshot', rows: [
        { _path: 'Equities', _canonicalPath: 'EQ', pnl: 410 },
    ] });
assert.strictEqual(store.overlayHeldRow({ _path: 'Rates', _canonicalPath: 'RT', pnl: 999 }).pnl, 999,
    'new frozen snapshot clears stale rows from previous snapshot');

// PATCH grandTotal updates all aliases including lowercase __grand_total__.
store.ingestFrame({ type: 'SNAPSHOT', seq: 9, subscriptionId: 'sub_1', sourceRevision: 15,
    frozenSnapshotId: null, pauseMode: 'active', rows: [
        { _path: 'Equities', _canonicalPath: 'EQ', pnl: 500 },
    ], grandTotal: { _path: '__GRAND_TOTAL__', pnl: 500 } });
store.ingestFrame({ type: 'PATCH', seq: 10, subscriptionId: 'sub_1', sourceRevision: 16,
    cellPatches: [], grandTotal: { _path: '__GRAND_TOTAL__', pnl: 550 } });
store.ingestFrame({ type: 'HEARTBEAT', seq: 10, subscriptionId: 'sub_1', paused: true, pauseMode: 'pause_live' });
assert.strictEqual(store.overlayHeldRow({ _path: '__grand_total__', pnl: 999 }).pnl, 550,
    'paused grandTotal overlay matches lowercase __grand_total__ after PATCH');

// Periodic HEARTBEAT preserves a control error while connected, but clears connection errors.
store.patchStatus({ lastError: 'Freeze failed: HTTP 500' });
store.ingestFrame({ type: 'HEARTBEAT', seq: 10, subscriptionId: 'sub_1', paused: true, pauseMode: 'pause_live' });
assert.strictEqual(store.getStatus().lastError, 'Freeze failed: HTTP 500');
store.patchStatus({ connectionStatus: 'error', lastError: 'Network down' });
store.ingestFrame({ type: 'HEARTBEAT', seq: 10, subscriptionId: 'sub_1', paused: false, pauseMode: 'active' });
assert.strictEqual(store.getStatus().lastError, null);

// A query change forgets held rows.
store.patchStatus({ paused: true });
store.resetForQueryChange();
assert.strictEqual(store.overlayHeldRow(fetchedLive), fetchedLive);

console.log('frozen/paused live views stay held across viewport fetches');
