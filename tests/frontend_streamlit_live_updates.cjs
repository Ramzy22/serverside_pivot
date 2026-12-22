// A Streamlit pivot asks for live updates from its own route, with the session's
// access headers. Passed through unchanged, they went to the page server's
// /v1/runtime, which has no such route, and arrived nowhere.
const assert = require('assert');
const path = require('path');
const { buildSync } = require(path.join(__dirname, '..', 'serverside_pivot', 'node_modules', 'esbuild'));

const src = path.join(__dirname, '..', 'serverside_pivot', 'streamlit_serverside_pivot', 'frontend', 'src', 'liveUpdates.ts');
const out = buildSync({ entryPoints: [src], bundle: true, write: false, format: 'cjs', platform: 'node' });
const mod = { exports: {} };
new Function('module', 'exports', 'require', out.outputFiles[0].text)(mod, mod.exports, require);
const { withLiveUpdates } = mod.exports;

const endpoint = 'https://app.example/~/+/serverside-pivot/v1/runtime';
const grant = { 'X-Xsrftoken': 'grant-token' };

const still = { table: 'trades', rowFields: ['desk'] };
assert.strictEqual(withLiveUpdates(still, endpoint, grant), still, 'a pivot without live updates is left alone');
const off = { table: 'trades', streamingConfig: { enabled: false } };
assert.strictEqual(withLiveUpdates(off, endpoint, grant), off, 'switched-off live updates are left alone');

const live = { table: 'trades', rowFields: ['desk'], streamingConfig: { enabled: true, intervalMs: 500 } };
const routed = withLiveUpdates(live, endpoint, grant);
assert.deepStrictEqual(routed.streamingConfig, {
    transport: 'sse',
    subscriptionEndpoint: `${endpoint}/subscription`,
    streamEndpoint: `${endpoint}/stream`,
    enabled: true,
    intervalMs: 500,
    headers: { 'X-Xsrftoken': 'grant-token' },
});
assert.deepStrictEqual(routed.rowFields, ['desk'], 'the rest of the configuration is kept');
assert.deepStrictEqual(live.streamingConfig, { enabled: true, intervalMs: 500 }, 'the given configuration is not changed');

// Settings the app gives explicitly win, and its headers join the grant.
const custom = withLiveUpdates({
    streamingConfig: { enabled: true, transport: 'polling', streamEndpoint: '/elsewhere', headers: { 'X-Trace': '1' } },
}, endpoint, grant);
assert.strictEqual(custom.streamingConfig.transport, 'polling');
assert.strictEqual(custom.streamingConfig.streamEndpoint, '/elsewhere');
assert.strictEqual(custom.streamingConfig.subscriptionEndpoint, `${endpoint}/subscription`);
assert.deepStrictEqual(custom.streamingConfig.headers, { 'X-Xsrftoken': 'grant-token', 'X-Trace': '1' });

console.log('frontend_streamlit_live_updates: ok');
