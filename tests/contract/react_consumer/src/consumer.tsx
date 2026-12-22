/**
 * An application that uses only the published npm package: its exports, its types and its transports.
 * Compiled with `skipLibCheck: false`, so a broken declaration file fails too. Do not edit a use to make a
 * change of the package pass: that edit is what every user would have to make (docs/PUBLIC_API.md).
 */
import { createElement } from 'react';
import { renderToString } from 'react-dom/server';
import {
    ClientPivotTransport,
    HttpPivotTransport,
    LatestViewportScheduler,
    LiveCellDisplay,
    LiveExplainSidePanel,
    LiveStreamDiffBar,
    PivotWorkspace,
    ViewportSubscriptionStore,
    buildThemeCssVars,
    computeFitToWidthLayout,
    decodeWireNumeric,
    formatValue,
    formatWireDecimalString,
    injectThemeCssVars,
    isDisplayNegative,
    isWireDecimal,
    normalizeClientEngineKind,
    normalizeExecutionMode,
    resolveClientEngineKind,
    resolveExecutionMode,
    resolveThemeOverrides,
    scaleValueForDisplay,
    themes,
    useViewportSubscriptionStore,
    type ChartDefinition,
    type FilterConfig,
    type PivotTransport,
    type PivotWorkspaceProps,
    type RuntimeRequestV1,
    type RuntimeResponseV1,
    type SortConfig,
    type ValConfig,
} from 'serverside_pivot/react';
import * as root from 'serverside_pivot';

function check(condition: unknown, message: string): asserts condition {
    if (!condition) throw new Error(message);
}

const valConfigs: ValConfig[] = [{ field: 'sales', agg: 'sum', label: 'Sales' }];
const sorting: SortConfig[] = [{ id: 'region', desc: false }];
const filters: Record<string, FilterConfig> = {};
const chartDefinitions: ChartDefinition[] = [];

// The component, with either transport.
const http: PivotTransport = new HttpPivotTransport({
    endpoint: 'http://localhost/v1/runtime',
    headers: { 'X-Client': 'consumer' },
});
const props: PivotWorkspaceProps = {
    id: 'pivot',
    table: 'sales',
    serverSide: true,
    rowFields: ['region'],
    colFields: ['year'],
    valConfigs,
    sorting,
    filters,
    chartDefinitions,
    defaultTheme: 'light',
    transport: http,
};
const html = renderToString(createElement(PivotWorkspace, props));
check(html.length > 0, 'PivotWorkspace rendered nothing');

// A V1 request answered in the browser, without a server.
const client = new ClientPivotTransport({
    executionMode: 'client',
    clientEngine: 'memory',
    data: [{ region: 'North', sales: 2 }, { region: 'North', sales: 3 }, { region: 'South', sales: 7 }],
});
const request: RuntimeRequestV1 = {
    schemaVersion: 1,
    kind: 'data',
    requestId: 'consumer-1',
    table: 'sales',
    state: { rowFields: ['region'], valConfigs: [{ field: 'sales', agg: 'sum' }] },
    payload: { start: 0, end: 10 },
};
const response: RuntimeResponseV1 = await client.request(request);
check(response.schemaVersion === 1 && response.kind === 'data', 'not a V1 data response');
check(response.requestId === 'consumer-1', 'the response lost its request id');
const rows = response.payload.data;
check(Array.isArray(rows), 'the response has no rows');
const sales = new Map(rows.map(row => {
    const record = row as { _path?: string; sales_sum?: number };
    return [record._path, record.sales_sum] as const;
}));
check(sales.get('North') === 5 && sales.get('South') === 7, `wrong totals: ${JSON.stringify([...sales])}`);

// Every documented runtime export exists in both entry points.
const exported = {
    ClientPivotTransport, HttpPivotTransport, LatestViewportScheduler, LiveCellDisplay, LiveExplainSidePanel,
    LiveStreamDiffBar, PivotWorkspace, ViewportSubscriptionStore, buildThemeCssVars, computeFitToWidthLayout,
    decodeWireNumeric, formatValue, formatWireDecimalString, injectThemeCssVars, isDisplayNegative, isWireDecimal,
    normalizeClientEngineKind, normalizeExecutionMode, resolveClientEngineKind, resolveExecutionMode,
    resolveThemeOverrides, scaleValueForDisplay, themes, useViewportSubscriptionStore,
};
for (const [name, value] of Object.entries(exported)) {
    check(value !== undefined, `${name} is not exported`);
    check((root as Record<string, unknown>)[name] === value, `${name} differs between the two entry points`);
}

console.log('react-consumer: compiled, rendered and queried OK');
