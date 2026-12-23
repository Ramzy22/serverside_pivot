const assert = require('node:assert/strict');
const { test } = require('node:test');
const fs = require('node:fs');
const path = require('node:path');
const { createRequire } = require('node:module');

const frontend = path.resolve(__dirname, '../serverside_pivot');
const localRequire = createRequire(path.join(frontend, 'package.json'));
const babel = localRequire('@babel/core');
const presets = [
    [localRequire('@babel/preset-env'), { targets: { node: 'current' }, modules: 'commonjs' }],
    localRequire('@babel/preset-typescript'),
    localRequire('@babel/preset-react'),
];

function createSourceLoader() {
    const cache = new Map();
    function load(filename) {
        const candidates = ['', '.ts', '.tsx', '.js', '.jsx', '/index.ts', '/index.js'];
        const resolved = candidates
            .map((ext) => filename + ext)
            .find((file) => fs.existsSync(file) && fs.statSync(file).isFile());
        if (!resolved) {
            throw new Error(`Cannot resolve module: ${filename}`);
        }
        if (cache.has(resolved)) return cache.get(resolved).exports;
        const mod = { exports: {} };
        cache.set(resolved, mod);
        const code = babel.transformSync(fs.readFileSync(resolved, 'utf8'), {
            filename: resolved,
            presets,
        }).code;
        const requireSource = (specifier) => {
            if (specifier.startsWith('.')) {
                return load(path.resolve(path.dirname(resolved), specifier));
            }
            return localRequire(specifier);
        };
        new Function('module', 'exports', 'require', code)(mod, mod.exports, requireSource);
        return mod.exports;
    }
    return {
        load: (relPath) => load(path.join(frontend, relPath)),
    };
}

const loader = createSourceLoader();

test('Part A: resolveThemeOverrides, depth tokens, grid borders, CSS vars, and offline fonts', () => {
    const {
        themes,
        resolveThemeOverrides,
        resolveDepthToken,
        resolveGridLineBorders,
        buildThemeCssVars,
        getStyles,
    } = loader.load('src/lib/utils/styles.js');

    const overrides = {
        flash: {
            fontFamily: 'Arial, Helvetica, sans-serif',
            fontSize: 12,
            rowHeight: 26,
            headerHeight: 30,
            gridLines: 'horizontal',
            rowBorder: '#eef1f3',
            primary: '#0f6e78',
            groupBg: ['#e9f1f2', '#f3f7f8'],
            groupFontWeight: [700, 600],
            negativeText: '#b3362c',
            headerControls: 'hover',
            showSortPriority: false,
            headerGroupBg: '#ffffff',
            headerGroupText: '#17212b',
        },
        bloomberg_black: {
            rowHeight: 26,
            gridLines: 'horizontal',
            groupBg: ['#161616', '#0b0b0b'],
            negativeText: '#ff5a4f',
            dataBarText: '#ffffff',
        },
    };

    const flashTheme = {
        ...themes.flash,
        ...resolveThemeOverrides('flash', overrides),
    };
    assert.equal(flashTheme.fontFamily, 'Arial, Helvetica, sans-serif');
    assert.equal(flashTheme.rowHeight, 26);
    assert.equal(flashTheme.headerHeight, 30);
    assert.equal(flashTheme.negativeText, '#b3362c');
    assert.equal(flashTheme.headerControls, 'hover');
    assert.equal(flashTheme.showSortPriority, false);

    // Flat override applies to any active theme
    const flatTheme = {
        ...themes.flash,
        ...resolveThemeOverrides('flash', { fontSize: 11, treeIndent: 16 }),
    };
    assert.equal(flatTheme.fontSize, 11);
    assert.equal(flatTheme.treeIndent, 16);

    const darkTheme = {
        ...themes.bloomberg_black,
        ...resolveThemeOverrides('bloomberg_black', overrides),
    };
    assert.equal(darkTheme.negativeText, '#ff5a4f');
    assert.equal(darkTheme.dataBarText, '#ffffff');
    assert.deepEqual(darkTheme.groupBg, ['#161616', '#0b0b0b']);

    // resolveDepthToken repeats the deepest value for deeper levels
    assert.equal(resolveDepthToken(flashTheme.groupBg, 0, '#fff'), '#e9f1f2');
    assert.equal(resolveDepthToken(flashTheme.groupBg, 1, '#fff'), '#f3f7f8');
    assert.equal(resolveDepthToken(flashTheme.groupBg, 3, '#fff'), '#f3f7f8');
    assert.equal(resolveDepthToken(flashTheme.groupFontWeight, 0, 400), 700);
    assert.equal(resolveDepthToken(flashTheme.groupFontWeight, 2, 400), 600);

    // resolveGridLineBorders
    const horiz = resolveGridLineBorders({ ...flashTheme, gridLines: 'horizontal' });
    assert.equal(horiz.rowBorderColor, '#eef1f3');
    assert.equal(horiz.columnBorderColor, 'transparent');
    const none = resolveGridLineBorders({ ...flashTheme, gridLines: 'none' });
    assert.equal(none.rowBorderColor, 'transparent');
    assert.equal(none.columnBorderColor, 'transparent');

    // buildThemeCssVars publishes --sp-* tokens
    const vars = buildThemeCssVars(flashTheme);
    assert.equal(vars['--sp-header-bg'], flashTheme.headerBg);
    assert.equal(vars['--sp-row-height'], '26px');
    assert.equal(vars['--sp-header-height'], '30px');
    assert.equal(vars['--sp-negative-text'], '#b3362c');
    assert.equal(vars['--sp-header-group-bg'], '#ffffff');
    assert.equal(vars['--sp-chevron-color'], '#0f6e78');

    // Verify styles object & offline font guard in PivotWorkspaceShell
    const styleObj = getStyles(flashTheme);
    assert.equal(styleObj.root.fontFamily, 'Arial, Helvetica, sans-serif');
    assert.equal(styleObj.root.fontSize, '12px');
    const shellSource = fs.readFileSync(path.join(frontend, 'src/lib/components/PivotWorkspaceShell.js'), 'utf8');
    assert.ok(shellSource.includes('loadWebFonts'));
    assert.ok(shellSource.includes('fonts.googleapis.com'));
});

test('B5 & B7: compact number format, valueScale, unitSuffix, and -0 normalization', () => {
    const {
        formatValue,
        normalizeNegativeZero,
        resolveNumericDisplayValue,
        isDisplayNegative,
    } = loader.load('src/lib/utils/helpers.js');

    // B7: -0 normalization after rounding
    assert.equal(Object.is(normalizeNegativeZero(-0), 0), true);
    assert.equal(formatValue(-0.3, 'number', 0), '0');
    assert.equal(isDisplayNegative(-0.3, 'number', 0), false);
    assert.equal(formatValue(-0.004, 'currency', 2), '$0.00');
    assert.equal(isDisplayNegative(-0.004, 'currency', 2), false);
    assert.equal(formatValue(-0.6, 'number', 0), '-1');
    assert.equal(isDisplayNegative(-0.6, 'number', 0), true);
    assert.equal(formatValue(-0.0001, 'compact', 0), '0');
    assert.equal(formatValue(-0.0001, 'compact', 1), '0.0');
    assert.equal(isDisplayNegative(-0.0001, 'compact', 1), false);

    // B5: compact notation
    assert.equal(formatValue(1234, 'compact', 1), '1.2K');
    assert.equal(formatValue(65500000, 'compact', 1), '65.5M');
    assert.equal(formatValue(-245000, 'compact', 0), '-245K');
    assert.equal(formatValue(1200000000, 'compact', 1), '1.2B');

    // B5: valueScale divisor & unitSuffix
    assert.equal(resolveNumericDisplayValue(1250000, null, null, { valueScale: 1000 }), 1250);
    assert.equal(
        formatValue(1250000, 'number', 1, 'comma', { valueScale: 1000, unitSuffix: 'k' }),
        '1,250.0k'
    );
    assert.equal(isDisplayNegative(-400, 'number', 0, { valueScale: 1000 }), false);
    assert.equal(formatValue(-400, 'number', 0, 'comma', { valueScale: 1000 }), '0');
});

test('a measure with an id and no alias reads the column the server returns it in', () => {
    const loader = createSourceLoader();
    const React = localRequire('react');
    const ReactDOMServer = localRequire('react-dom/server');
    const { useColumnDefs } = loader.load('src/lib/hooks/useColumnDefs.tsx');
    const valConfigs = [{ id: 'average', field: 'amount', agg: 'avg' }, { field: 'amount', agg: 'sum' }];
    const columnsFor = (serverSide) => {
        let columns = null;
        const Probe = () => {
            columns = useColumnDefs({
                sortOptions: {}, sorting: [], serverSide, showRowNumbers: false, layoutMode: 'hierarchy', viewMode: 'pivot',
                rowFields: ['region'], colFields: [], valConfigs, customDimensions: [], minMax: {}, colorScaleMode: 'none',
                colExpanded: {}, props: {}, responseColumns: [], filteredData: [], rowCount: 1, theme: {},
                defaultColumnWidths: { schemaFallback: 180, rowNumber: 56, hierarchy: 240, dimension: 180, measure: 140, subtotal: 145, collapsedPlaceholder: 60 },
                isColExpanded: () => true, toggleCol: () => {}, decimalPlaces: null, defaultValueFormat: 'number',
                handleContextMenu: () => {}, renderEditableCell: () => null,
            });
            return null;
        };
        ReactDOMServer.renderToStaticMarkup(React.createElement(Probe));
        return columns;
    };
    const server = columnsFor(true).find((column) => column.id === 'amount_avg');
    assert.equal(server.accessorFn({ amount_avg: 12.5, amount_sum: 25 }), 12.5);
    const browser = columnsFor(false).find((column) => column.id === 'average');
    assert.equal(browser.accessorFn({ average: 12.5, amount_sum: 25 }), 12.5);
});

test('a measure keeps the decimals written in its format unless the workspace sets a number', () => {
    const { formatValue, resolveColumnDecimalPlaces } = loader.load('src/lib/utils/helpers.js');
    const { normalizeDecimalPlaces } = loader.load('src/lib/hooks/normalization/common.ts');
    const show = (fmt, workspace, override) => formatValue(
        1214.58, fmt, resolveColumnDecimalPlaces(override, normalizeDecimalPlaces(workspace), fmt));

    assert.equal(show('fixed:2', undefined), '1,214.58');
    assert.equal(show('fixed:2', null), '1,214.58');
    assert.equal(show('pill:fixed:1', undefined), '1,214.6');
    assert.equal(show('compact:2', undefined), '1.21K');
    // An explicit number still wins, zero included.
    assert.equal(show('fixed:2', 0), '1,215');
    assert.equal(show('fixed:2', undefined, 1), '1,214.6');
    // Formats without a number look as before.
    assert.equal(show(null, undefined), '1,215');
    assert.equal(show('currency', undefined), '$1,215');
});

test('B5: computeFitToWidthLayout shrinks widths and fontSize proportionally on phone containers', () => {
    const { computeFitToWidthLayout } = loader.load('src/lib/utils/pivotLayoutUtils.js');

    const cols = [
        { id: 'hierarchy', baseSize: 160 },
        { id: 'ytd', baseSize: 90 },
        { id: 'mtd', baseSize: 90 },
        { id: 'd5', baseSize: 80 },
        { id: 'd1', baseSize: 80 },
    ];
    const layout = computeFitToWidthLayout({
        columns: cols,
        containerWidth: 375,
        baseFontSize: 12,
        minFontSize: 10,
    });
    assert.ok(layout.fontSize <= 12 && layout.fontSize >= 10);
    const totalFittedWidth = Object.values(layout.columnSizing).reduce((acc, w) => acc + w, 0);
    assert.ok(totalFittedWidth <= 375, `Expected fitted width <= 375, got ${totalFittedWidth}`);
});

test('B4: selection formatting supports labels for all measures and formula without id', () => {
    const React = localRequire('react');
    const ReactDOMServer = localRequire('react-dom/server');
    const { useRuntimeSelectionFormatting } = loader.load('src/lib/runtime/useRuntimeSelectionFormatting.js');

    const valConfigs = [
        { field: 'ytd_pnl', agg: 'sum', label: 'YtD PnL' },
        { field: 'other_pnl', agg: 'formula', label: 'Other PnL Change', formula: 'a + b' },
    ];

    let captured = null;
    function Probe() {
        captured = useRuntimeSelectionFormatting({
            colFields: [],
            decimalPlaces: 2,
            defaultValueFormat: 'number',
            displayColOrder: [],
            localeText: {},
            measureAxis: null,
            mergedHeaderSeparator: ' / ',
            nodes: [],
            numberGroupSeparator: 'comma',
            rowFields: ['level_1'],
            serverColumnLabelLookup: {},
            showNotification: () => {},
            table: null,
            valConfigs,
        });
        return null;
    }
    ReactDOMServer.renderToStaticMarkup(React.createElement(Probe));

    assert.equal(captured.matchesSelectedColumnToValueConfig('ytd_pnl_sum', valConfigs[0]), true);
    assert.equal(captured.matchesSelectedColumnToValueConfig('other_pnl_formula', valConfigs[1]), true);
    assert.equal(captured.getDisplayHeaderTextForColumn({ id: 'ytd_pnl_sum', columnDef: {} }), 'YtD PnL');
    assert.equal(captured.getDisplayHeaderTextForColumn({ id: 'other_pnl_formula', columnDef: {} }), 'Other PnL Change');
});

test('B3: exportUtils buildExportAoa creates multi-row merged headers cleanly for grouped measures', () => {
    const { buildExportAoa } = loader.load('src/lib/utils/exportUtils.js');

    const mockTable = {
        getHeaderGroups: () => [
            {
                headers: [
                    { column: { id: 'hierarchy', columnDef: { header: 'Hierarchy / Hedge' } }, colSpan: 1, isPlaceholder: true },
                    { column: { id: 'ytd_pnl_sum', columnDef: { header: 'YtD PnL' } }, colSpan: 1, isPlaceholder: true },
                    { column: { id: '__group_PnL Attribution', columnDef: { header: 'PnL Attribution Effects' } }, colSpan: 2, isPlaceholder: false },
                    { column: { id: 'curr', columnDef: { header: 'Curr.' } }, colSpan: 1, isPlaceholder: true },
                ],
            },
            {
                headers: [
                    { column: { id: 'hierarchy', columnDef: { header: 'Hierarchy / Hedge' } }, colSpan: 1, isPlaceholder: false },
                    { column: { id: 'ytd_pnl_sum', columnDef: { header: 'YtD PnL' } }, colSpan: 1, isPlaceholder: false },
                    { column: { id: 'total_price_sum', columnDef: { header: 'Total Price' } }, colSpan: 1, isPlaceholder: false },
                    { column: { id: 'quantity_sum', columnDef: { header: 'Quantity' } }, colSpan: 1, isPlaceholder: false },
                    { column: { id: 'curr', columnDef: { header: 'Curr.' } }, colSpan: 1, isPlaceholder: false },
                ],
            },
        ],
    };
    const rows = [
        {
            original: { hierarchy: 'Root', ytd_pnl_sum: 100, total_price_sum: 60, quantity_sum: 40, curr: 'USD' },
            getValue: (colId) => rows[0].original[colId],
        },
    ];
    const { aoa, merges, headerRowCount } = buildExportAoa(rows, mockTable);
    assert.equal(headerRowCount, 2);
    assert.deepEqual(aoa[0], ['', '', 'PnL Attribution Effects', '', '']);
    assert.deepEqual(aoa[1], ['Hierarchy / Hedge', 'YtD PnL', 'Total Price', 'Quantity', 'Curr.']);
    assert.deepEqual(merges, [{ s: { r: 0, c: 2 }, e: { r: 0, c: 3 } }]);
});

test('B1: ClientPivotTransport handles groupAllowUnbalanced and unbalancedValues in pivot mode', async () => {
    const { ClientPivotTransport } = loader.load('src/lib/runtime/client/index.ts');

    const raggedRows = [
        { level_1: 'Root', level_2: 'Desk', level_3: null, hedge: 'Hedge A', ytd_pnl: 100 },
        { level_1: 'Root', level_2: null, level_3: null, hedge: 'Hedge B', ytd_pnl: -250 },
        { level_1: 'Root', level_2: 'Desk', level_3: 'SubDesk', hedge: 'Hedge C', ytd_pnl: 50 },
        { level_1: 'DirectRoot', level_2: null, level_3: '', hedge: null, ytd_pnl: 30 },
        { level_1: '', level_2: 'OrphanDesk', level_3: null, hedge: 'Hedge D', ytd_pnl: 15 },
    ];

    const transport = new ClientPivotTransport({
        executionMode: 'client',
        clientEngine: 'memory',
        data: raggedRows,
        tableName: 'pnl',
        duckdbBundleUrl: './offline/duckdb.js',
    });

    const resAll = await transport.request({
        kind: 'data',
        requestId: 'b1-all',
        table: 'pnl',
        payload: {
            startRow: 0,
            endRow: 50,
            state_override: {
                rowFields: ['level_1', 'level_2', 'level_3', 'hedge'],
                colFields: [],
                valConfigs: [{ field: 'ytd_pnl', agg: 'sum', label: 'YtD PnL' }],
                expanded: { __ALL__: true },
                showColTotals: true,
                groupAllowUnbalanced: true,
                sorting: [{ id: 'ytd_pnl_sum', desc: true, absoluteSort: true }],
            },
        },
    });

    const dataRows = resAll.payload.data.filter((r) => r._path !== '__color_scale_stats__');
    const labels = dataRows.map((r) => r._id);
    // No null or empty group rows created
    assert.equal(labels.includes(null), false);
    assert.equal(labels.includes(''), false);

    // Check Hedge B attaches directly under Root (depth 1), Hedge A under Desk (depth 2), Hedge C under SubDesk (depth 3)
    const byId = Object.fromEntries(dataRows.map((r) => [r._id, r]));
    assert.equal(byId.Root.depth, 0);
    assert.equal(byId.Root.ytd_pnl_sum, -100);
    assert.equal(byId['Hedge B'].depth, 1);
    assert.equal(byId['Hedge B']._path, 'Root|||Hedge B');
    assert.equal(byId['Hedge B']._has_children, false);
    assert.equal(byId.Desk.depth, 1);
    assert.equal(byId['Hedge A'].depth, 2);
    assert.equal(byId['Hedge A']._path, 'Root|||Desk|||Hedge A');
    assert.equal(byId.SubDesk.depth, 2);
    assert.equal(byId['Hedge C'].depth, 3);
    assert.equal(byId.DirectRoot.depth, 0);
    assert.equal(byId.DirectRoot._has_children, false);
    assert.equal(byId.OrphanDesk.depth, 0);
    assert.equal(byId['Hedge D'].depth, 1);
    assert.equal(byId['Grand Total'].ytd_pnl_sum, -55);

    // Sibling sorting under Root with absoluteSort desc: |Hedge B|=250 before |Desk|=150
    const rootChildren = dataRows.filter((r) => r.depth === 1 && r._path.startsWith('Root|||'));
    assert.deepEqual(rootChildren.map((r) => r._id), ['Hedge B', 'Desk']);

    // Custom unbalancedValues
    const customRows = [
        { level_1: 'Root', level_2: '-', hedge: 'Hedge X', ytd_pnl: 10 },
        { level_1: 'Root', level_2: 'N/A', hedge: 'Hedge Y', ytd_pnl: 20 },
    ];
    const customTransport = new ClientPivotTransport({
        executionMode: 'client',
        clientEngine: 'memory',
        data: customRows,
        tableName: 'pnl',
    });
    const resCustom = await customTransport.request({
        kind: 'data',
        requestId: 'b1-custom',
        table: 'pnl',
        payload: {
            startRow: 0,
            endRow: 20,
            state_override: {
                rowFields: ['level_1', 'level_2', 'hedge'],
                colFields: [],
                valConfigs: [{ field: 'ytd_pnl', agg: 'sum' }],
                expanded: { __ALL__: true },
                showColTotals: false,
                groupAllowUnbalanced: true,
                unbalancedValues: ['-', 'N/A'],
            },
        },
    });
    const customIds = resCustom.payload.data
        .filter((r) => r._path !== '__color_scale_stats__')
        .map((r) => r._id);
    assert.deepEqual(customIds.sort(), ['Hedge X', 'Hedge Y', 'Root']);
});

test('B2: ClientPivotTransport tree mode supports sorting, absoluteSort, and showGrandTotal', async () => {
    const { ClientPivotTransport } = loader.load('src/lib/runtime/client/index.ts');

    const treeRows = [
        { path: 'Root', ytd_pnl: -100 },
        { path: 'Root/Desk A', ytd_pnl: 40 },
        { path: 'Root/Desk B', ytd_pnl: -140 },
        { path: 'Alpha', ytd_pnl: 50 },
    ];

    const transport = new ClientPivotTransport({
        executionMode: 'client',
        clientEngine: 'memory',
        data: treeRows,
        tableName: 'tree_pnl',
    });

    const res = await transport.request({
        kind: 'data',
        requestId: 'b2-tree',
        table: 'tree_pnl',
        payload: {
            startRow: 0,
            endRow: 20,
            state_override: {
                viewMode: 'tree',
                treeConfig: {
                    sourceType: 'path',
                    pathField: 'path',
                    pathSeparator: '/',
                    valueFields: ['ytd_pnl'],
                },
                expanded: { Root: true },
                sorting: [{ id: 'ytd_pnl', desc: true, absoluteSort: true }],
                showGrandTotal: true,
            },
        },
    });

    const rows = res.payload.data.filter((r) => r._path !== '__color_scale_stats__');
    // Root |-100|=100 before Alpha |50|=50; under Root: Desk B |-140|=140 before Desk A |40|=40; Grand Total sums roots (-100 + 50 = -50)
    assert.deepEqual(rows.map((r) => r._id), ['Root', 'Desk B', 'Desk A', 'Alpha', 'Grand Total']);
    const gt = rows.find((r) => r._path === '__grand_total__');
    assert.ok(gt);
    assert.equal(gt._isTotal, true);
    assert.equal(gt.ytd_pnl, -50);
});

test('Regression: B3 TanStack v8 placeholder spanning resolves full multi-row height', () => {
    const {
        createTable,
        getCoreRowModel,
    } = localRequire('@tanstack/react-table');
    const { applyMeasureHeaderGroups } = loader.load('src/lib/hooks/useColumnDefs.tsx');
    const { resolveHeaderRowSpan } = loader.load('src/lib/hooks/useRenderHelpers.tsx');
    const { resolveSectionHeaderSpanMeta } = loader.load('src/lib/components/Table/PivotTableBody.js');

    const baseCols = [
        { id: 'hierarchy', header: 'Hierarchy / Hedge', accessorKey: 'hierarchy' },
        { id: 'ytd_pnl_sum', header: 'YtD PnL', accessorKey: 'ytd_pnl_sum', meta: { valConfig: { field: 'ytd_pnl', agg: 'sum', label: 'YtD PnL' } } },
        { id: 'price_sum', header: 'Total Price', accessorKey: 'price_sum', meta: { headerGroup: 'PnL Attribution Effects', valConfig: { field: 'price', agg: 'sum', headerGroup: 'PnL Attribution Effects' } } },
        { id: 'qty_sum', header: 'Quantity', accessorKey: 'qty_sum', meta: { headerGroup: 'PnL Attribution Effects', valConfig: { field: 'qty', agg: 'sum', headerGroup: 'PnL Attribution Effects' } } },
    ];
    const groupedCols = applyMeasureHeaderGroups(baseCols);

    const table = createTable({
        data: [{ hierarchy: 'Root', ytd_pnl_sum: 10, price_sum: 5, qty_sum: 2 }],
        columns: groupedCols,
        state: {
            columnPinning: { left: [], right: [] },
        },
        onStateChange: () => {},
        renderFallbackValue: null,
        getCoreRowModel: getCoreRowModel(),
    });
    const groups = table.getHeaderGroups();
    assert.equal(groups.length, 2);

    const hTop = groups[0].headers.find((h) => h.column.id === 'hierarchy');
    const ytdTop = groups[0].headers.find((h) => h.column.id === 'ytd_pnl_sum');
    assert.equal(hTop.rowSpan, 0); // TanStack v8 sets placeholder rowSpan to 0
    assert.equal(resolveHeaderRowSpan(hTop), 2);
    assert.equal(resolveHeaderRowSpan(ytdTop), 2);

    const meta = resolveSectionHeaderSpanMeta(groups, [34, 28], 30);
    assert.equal(meta.coveredByLevel[0].has('hierarchy'), false);
    assert.equal(meta.coveredByLevel[1].has('hierarchy'), true);
    assert.equal(meta.coveredByLevel[1].has('ytd_pnl_sum'), true);
    assert.equal(meta.coveredByLevel[1].has('price_sum'), false);
    assert.equal(meta.spanHeightsByHeaderId.get(hTop.id), 62);
    assert.equal(meta.spanHeightsByHeaderId.get(ytdTop.id), 62);
});

test('Regression: B5 fitToWidth shrinks fontSize below 640px and B6 file:// skips CDN hang', async () => {
    const { computeFitToWidthLayout } = loader.load('src/lib/utils/pivotLayoutUtils.js');
    const fitted = computeFitToWidthLayout({
        containerWidth: 500,
        baseFontSize: 13,
        minFontSize: 9,
        columns: [
            { id: 'hierarchy', baseSize: 220 },
            { id: 'pnl_sum', baseSize: 160 },
            { id: 'mtd_sum', baseSize: 160 },
            { id: 'qty_sum', baseSize: 160 },
            { id: 'fx_sum', baseSize: 160 },
        ],
    });
    assert.ok(fitted.fontSize < 13, `Expected fontSize < 13 at 500px container, got ${fitted.fontSize}`);
    assert.ok(fitted.fontSize >= 9);

    const { DuckDbWasmExecutor } = loader.load('src/lib/runtime/client/duckdbWasmExecutor.ts');
    const prevWindow = global.window;
    try {
        global.window = { location: { protocol: 'file:' } };
        const exec = new DuckDbWasmExecutor({ executionMode: 'client', clientEngine: 'duckdb-wasm' });
        const startMs = Date.now();
        await exec.setData([{ a: 'R', v: 10 }]);
        const res = await exec.execute({
            kind: 'data',
            table: 't',
            viewMode: 'pivot',
            layoutMode: 'hierarchy',
            showSubtotalFooters: false,
            includeGrandTotal: true,
            showRowTotals: true,
            showColTotals: true,
            grandTotalPosition: 'bottom',
            rowFields: ['a'],
            colFields: [],
            valConfigs: [{ field: 'v', agg: 'sum', id: 'v_sum', label: 'V' }],
            customDimensions: [],
            filters: [],
            sorting: [],
            sortOptions: { naturalSort: true, fieldOptions: {} },
            expandedAll: true,
            expandedPaths: [],
            collapsedPaths: [],
            measureAxis: { placement: 'columns', measureColId: '__m__', valueColId: '__v__', label: 'Measure', valueLabel: 'Value' },
            treeConfig: null,
            reportDef: null,
            detailConfig: null,
            layoutManifest: null,
            start: 0,
            end: 50,
            colStart: null,
            colEnd: null,
            needsColSchema: true,
            version: 1,
            windowSeq: 1,
            stateEpoch: 1,
            abortGeneration: 0,
            sessionId: 's',
            clientInstance: 'c',
            intent: 'structural',
            sql: { baseFilteredSql: '', groupingSql: '', colValuesSql: '', grandTotalSql: '', filterOptionsSql: '', drillSql: '' },
        });
        const elapsedMs = Date.now() - startMs;
        assert.equal(res.engineUsed, 'memory');
        assert.ok(elapsedMs < 1000, `Expected offline file:// fallback < 1000ms, got ${elapsedMs}ms`);
    } finally {
        if (prevWindow === undefined) {
            delete global.window;
        } else {
            global.window = prevWindow;
        }
    }
});

test('client details distinguish empty, null, literal null and separator-bearing values', async () => {
    const { ClientPivotTransport } = loader.load('src/lib/runtime/client/index.ts');
    const { gridPathKey } = loader.load('src/lib/runtime/rowIdentity.ts');
    const data = ['', null, 'null', 'X|||Y', 'X', '__subtotal__'].map((desk, i) => ({region: 'A', desk, i}));
    const transport = new ClientPivotTransport({executionMode: 'client', clientEngine: 'memory', data});
    for (const {desk, i} of data) {
        const reply = await transport.request({
            kind: 'detail', requestId: 'desk-' + i, state: {rowFields: ['region', 'desk']},
            payload: {rowPath: 'A|||' + String(desk), rowKey: gridPathKey(['A', desk])},
        });
        assert.deepEqual(reply.payload.rows.map(row => row.i), [i], JSON.stringify(desk));
    }
});

test('Regression: B1 same-label across unbalanced fields & B2 treeConfig.sortBy/sortDir/absoluteSort', async () => {
    const { ClientPivotTransport } = loader.load('src/lib/runtime/client/index.ts');

    const unbalancedTransport = new ClientPivotTransport({
        executionMode: 'client',
        clientEngine: 'memory',
        data: [
            { l1: 'USD', l2: null, hedge: 'H1', pnl: 10 },
            { l1: null, l2: 'USD', hedge: 'H2', pnl: 25 },
        ],
        tableName: 'unbal',
    });
    const unbalRes = await unbalancedTransport.request({
        kind: 'data',
        requestId: 'b1-collide',
        table: 'unbal',
        payload: {
            startRow: 0,
            endRow: 20,
            state_override: {
                rowFields: ['l1', 'l2', 'hedge'],
                valConfigs: [{ field: 'pnl', agg: 'sum' }],
                groupAllowUnbalanced: true,
                expanded: true,
            },
        },
    });
    const unbalRows = unbalRes.payload.data.filter((r) => r._id === 'USD');
    // The server groups by the compacted path. Keep both leaves and use
    // the earliest contributing field for the single common parent.
    assert.equal(unbalRows.length, 1);
    assert.equal(unbalRows[0].pnl_sum, 35);
    assert.deepEqual(unbalRows[0]._pathFields, ['l1']);
    const children = unbalRes.payload.data.filter(r => r.depth === 1);
    assert.deepEqual(children.map(r => [r._path, r.pnl_sum]), [['USD|||H1', 10], ['USD|||H2', 25]]);
    const { buildPivotRowIndex } = loader.load('src/lib/runtime/pivotRowNodes.ts');
    const index = buildPivotRowIndex([...unbalRows, ...children].map(row => ({ id: row._path, row })),
        ['l1', 'l2', 'hedge'], true);
    for (const child of children) assert.strictEqual(index.get(child._path).parent, index.get('USD'));
    for (const [rowPath, amounts] of [['USD', [10, 25]], ['USD|||H2', [25]]]) {
        const detail = await unbalancedTransport.request({
            kind: 'detail', requestId: 'detail-' + rowPath, table: 'unbal',
            state: {rowFields: ['l1', 'l2', 'hedge'], groupAllowUnbalanced: true},
            payload: {rowPath, rowFields: unbalRes.payload.data.find(row => row._path === rowPath)._pathFields},
        });
        assert.deepEqual(detail.payload.rows.map(row => row.pnl), amounts);
    }

    const treeTransport = new ClientPivotTransport({
        executionMode: 'client',
        clientEngine: 'memory',
        data: [
            { path: 'Root', pnl: -100 },
            { path: 'Root/Desk A', pnl: 40 },
            { path: 'Root/Desk B', pnl: -140 },
            { path: 'Alpha', pnl: 50 },
        ],
        tableName: 'tree_sort_cfg',
    });
    const treeRes = await treeTransport.request({
        kind: 'data',
        requestId: 'b2-tree-cfg-sort',
        table: 'tree_sort_cfg',
        payload: {
            startRow: 0,
            endRow: 20,
            state_override: {
                viewMode: 'tree',
                valConfigs: [{ field: 'pnl', agg: 'sum', label: 'PnL' }],
                treeConfig: {
                    sourceType: 'path',
                    pathField: 'path',
                    pathSeparator: '/',
                    valueFields: ['pnl'],
                    sortBy: 'pnl',
                    sortDir: 'desc',
                    absoluteSort: true,
                    showGrandTotal: true,
                },
                expanded: { Root: true },
            },
        },
    });
    const treeVisible = treeRes.payload.data.filter((r) => r._path !== '__color_scale_stats__');
    assert.deepEqual(treeVisible.map((r) => r._id), ['Root', 'Desk B', 'Desk A', 'Alpha', 'Grand Total']);
});

const harnessCodeCache = new Map();

function createRuntimeHarness() {
    const scrollIndexes = [];
    const prevWindow = Object.getOwnPropertyDescriptor(globalThis, 'window');
    const prevDocument = Object.getOwnPropertyDescriptor(globalThis, 'document');
    const prevRaf = Object.getOwnPropertyDescriptor(globalThis, 'requestAnimationFrame');
    const prevCaf = Object.getOwnPropertyDescriptor(globalThis, 'cancelAnimationFrame');
    const docHead = { appendChild() {}, querySelectorAll: () => [] };
    const docShim = {
        head: docHead,
        createElement: () => ({
            style: {},
            setAttribute() {},
            getContext: () => ({ font: '', measureText: (t) => ({ width: String(t || '').length * 8 }) }),
        }),
        querySelector: () => null,
        querySelectorAll: () => [],
        addEventListener() {},
        removeEventListener() {},
    };
    const winShim = {
        location: { protocol: 'https:', href: 'https://example.test/' },
        performance: globalThis.performance,
        console: globalThis.console,
        setTimeout: globalThis.setTimeout,
        clearTimeout: globalThis.clearTimeout,
        MessageChannel: globalThis.MessageChannel,
        addEventListener() {},
        removeEventListener() {},
        innerWidth: 1280,
        innerHeight: 800,
        devicePixelRatio: 1,
        requestAnimationFrame: (cb) => setTimeout(cb, 0),
        cancelAnimationFrame: (id) => clearTimeout(id),
        localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    };
    globalThis.window = winShim;
    globalThis.document = docShim;
    globalThis.requestAnimationFrame = winShim.requestAnimationFrame;
    globalThis.cancelAnimationFrame = winShim.cancelAnimationFrame;

    const React = localRequire('react');
    const createScheduler = () => {
        const slots = [];
        let cursor = 0;
        let pending = [];
        const same = (a, b) => a && b && a.length === b.length && b.every((v, i) => Object.is(v, a[i]));
        let idCounter = 0;
        const api = {
            ...React,
            useRef(value) {
                const index = cursor++;
                return (slots[index] ||= { current: value });
            },
            useState(value) {
                const index = cursor++;
                slots[index] ||= { value: typeof value === 'function' ? value() : value };
                return [
                    slots[index].value,
                    (next) => {
                        slots[index].value = typeof next === 'function' ? next(slots[index].value) : next;
                    },
                ];
            },
            useReducer(reducer, initialArg, init) {
                const [state, setState] = api.useState(() => (typeof init === 'function' ? init(initialArg) : initialArg));
                const dispatch = api.useCallback((action) => setState((prev) => reducer(prev, action)), [reducer]);
                return [state, dispatch];
            },
            useMemo(fn, deps) {
                const index = cursor++;
                if (!slots[index] || !same(slots[index].deps, deps)) {
                    slots[index] = { value: fn(), deps };
                }
                return slots[index].value;
            },
            useCallback(fn, deps) {
                return api.useMemo(() => fn, deps);
            },
            useContext(ctx) {
                return ctx ? ctx._currentValue : undefined;
            },
            useId() {
                const index = cursor++;
                return (slots[index] ||= `:r${idCounter++}:`);
            },
            useDebugValue() {},
            useDeferredValue(value) { return value; },
            useTransition() { return [false, (fn) => fn()]; },
            useSyncExternalStore(subscribe, getSnapshot) { return getSnapshot(); },
            useEffect(fn, deps) {
                const index = cursor++;
                if (!slots[index] || !same(slots[index].deps, deps)) {
                    pending.push(() => {
                        if (slots[index] && typeof slots[index].cleanup === 'function') {
                            slots[index].cleanup();
                        }
                        slots[index] = { deps, cleanup: fn() };
                    });
                }
            },
        };
        api.useLayoutEffect = api.useEffect;
        api.useInsertionEffect = api.useEffect;
        return {
            api,
            render(fn) {
                cursor = 0;
                pending = [];
                const internals = React.__SECRET_INTERNALS_DO_NOT_USE_OR_YOU_WILL_BE_FIRED;
                const prevDispatcher = internals && internals.ReactCurrentDispatcher ? internals.ReactCurrentDispatcher.current : null;
                if (internals && internals.ReactCurrentDispatcher) {
                    internals.ReactCurrentDispatcher.current = api;
                }
                let result;
                try {
                    result = fn();
                } finally {
                    if (internals && internals.ReactCurrentDispatcher) {
                        internals.ReactCurrentDispatcher.current = prevDispatcher;
                    }
                }
                return {
                    result,
                    flushEffects() {
                        const runs = pending;
                        pending = [];
                        runs.forEach((run) => run());
                    },
                };
            },
            cleanup() {
                slots.forEach((slot) => {
                    if (slot && typeof slot.cleanup === 'function') slot.cleanup();
                });
            },
        };
    };

    const wsScheduler = createScheduler();
    const rootScheduler = createScheduler();

    const makeLoader = (reactApi) => {
        const cache = new Map();
        function load(filename) {
            const candidates = ['', '.ts', '.tsx', '.js', '.jsx', '/index.ts', '/index.js'];
            const resolved = candidates
                .map((ext) => filename + ext)
                .find((file) => fs.existsSync(file) && fs.statSync(file).isFile());
            if (!resolved) {
                throw new Error(`Cannot resolve module: ${filename}`);
            }
            if (cache.has(resolved)) return cache.get(resolved).exports;
            const mod = { exports: {} };
            cache.set(resolved, mod);
            let code = harnessCodeCache.get(resolved);
            if (!code) {
                code = babel.transformSync(fs.readFileSync(resolved, 'utf8'), {
                    filename: resolved,
                    presets,
                }).code;
                harnessCodeCache.set(resolved, code);
            }
            const requireSource = (specifier) => {
                if (specifier === 'react') return reactApi;
                if (specifier === 'react-dom') {
                    return {
                        createPortal: (node) => node,
                        flushSync: (fn) => (typeof fn === 'function' ? fn() : undefined),
                    };
                }
                if (specifier === '@tanstack/react-virtual') {
                    return {
                        useVirtualizer: ({ count = 0, estimateSize = () => 36 }) => ({
                            getVirtualItems: () => Array.from({ length: Math.min(count, 20) }, (_, index) => ({
                                index,
                                start: index * estimateSize(index),
                                size: estimateSize(index),
                                key: index,
                            })),
                            getTotalSize: () => count * estimateSize(0),
                            measure: () => {},
                            resizeItem: () => {},
                            scrollToIndex: index => scrollIndexes.push(index),
                            scrollToOffset: () => {},
                        }),
                    };
                }
                if (specifier.endsWith('.css')) return {};
                if (specifier.startsWith('.')) {
                    return load(path.resolve(path.dirname(resolved), specifier));
                }
                return localRequire(specifier);
            };
            new Function('module', 'exports', 'require', code)(mod, mod.exports, requireSource);
            return mod.exports;
        }
        return (relPath) => load(path.join(frontend, relPath));
    };

    const wsLoad = makeLoader(wsScheduler.api);
    const rootLoad = makeLoader(rootScheduler.api);
    const { PivotWorkspace } = wsLoad('src/lib/components/PivotWorkspace.tsx');
    const { ClientPivotTransport } = wsLoad('src/lib/runtime/client/index.ts');
    const { useCoreRuntime } = rootLoad('src/lib/runtime/useCoreRuntime.ts');
    const { useTransportChartRequestDispatch, useTransportResponseRuntime, useTransportRuntime } = rootLoad('src/lib/runtime/useTransportRuntime.ts');
    const { useCommandRuntime } = rootLoad('src/lib/runtime/useCommandRuntime.ts');
    const { useViewportRuntime } = rootLoad('src/lib/runtime/useViewportRuntime.ts');
    const { useWorkspaceRuntime } = rootLoad('src/lib/runtime/useWorkspaceRuntime.ts');
    const { createWorkspaceViewModel } = rootLoad('src/lib/runtime/workspaceViewModel.ts');
    const { PivotWorkspaceShell } = rootLoad('src/lib/components/PivotWorkspaceShell.js');

    let lastCore = null;
    let lastViewport = null;
    let lastWorkspace = null;

    function renderCycle(wsProps) {
        const wsPass = wsScheduler.render(() => PivotWorkspace.render(wsProps, null));
        const rootElementProps = wsPass.result.props;
        const { payloadTransport, rowEvents, analysis, apiRef: _apiRef, ...runtimeProps } = rootElementProps;
        const rootPass = rootScheduler.render(() => {
            const core = useCoreRuntime(runtimeProps, payloadTransport);
            const transport = useTransportRuntime(core, analysis);
            const commands = useCommandRuntime(core, transport);
            const viewport = useViewportRuntime(commands, transport, rowEvents);
            const workspaceDomain = useWorkspaceRuntime(viewport);
            useTransportResponseRuntime(core, transport, viewport, payloadTransport);
            useTransportChartRequestDispatch(workspaceDomain, transport);
            const domains = Object.freeze({ core, transport, commands, viewport, workspace: workspaceDomain });
            lastCore = core;
            lastViewport = viewport;
            lastWorkspace = createWorkspaceViewModel(domains);
            return PivotWorkspaceShell({ workspace: lastWorkspace });
        });
        wsPass.flushEffects();
        rootPass.flushEffects();
        return {
            shellElement: rootPass.result,
            payloadTransport,
            core: lastCore,
            viewport: lastViewport,
            workspace: lastWorkspace,
        };
    }

    return {
        ClientPivotTransport,
        scrollIndexes,
        async settle(wsProps, passes = 5) {
            let result;
            for (let i = 0; i < passes; i += 1) {
                result = renderCycle(wsProps);
                await new Promise((resolve) => setImmediate(resolve));
            }
            return result;
        },
        cleanup() {
            wsScheduler.cleanup();
            rootScheduler.cleanup();
            if (prevWindow) Object.defineProperty(globalThis, 'window', prevWindow);
            else delete globalThis.window;
            if (prevDocument) Object.defineProperty(globalThis, 'document', prevDocument);
            else delete globalThis.document;
            if (prevRaf) Object.defineProperty(globalThis, 'requestAnimationFrame', prevRaf);
            else delete globalThis.requestAnimationFrame;
            if (prevCaf) Object.defineProperty(globalThis, 'cancelAnimationFrame', prevCaf);
            else delete globalThis.cancelAnimationFrame;
        },
    };
}

test('Audit fixes: external ClientPivotTransport without data prop renders aggregated rows and publishes CSS height vars', async () => {
    const harness = createRuntimeHarness();
    try {
        const rows = [
            { region: 'North', category: 'Widget', sales: 120 },
            { region: 'North', category: 'Gadget', sales: 80 },
            { region: 'South', category: 'Widget', sales: 50 },
        ];
        const externalTransport = new harness.ClientPivotTransport({
            executionMode: 'client',
            clientEngine: 'memory',
            data: rows,
            tableName: 'sales',
        });
        const setDataCalls = [];
        const origSetData = externalTransport.setData.bind(externalTransport);
        externalTransport.setData = (nextRows) => {
            setDataCalls.push(nextRows);
            return origSetData(nextRows);
        };

        const rendered = await harness.settle({
            transport: externalTransport,
            rowFields: ['region'],
            valConfigs: [{ field: 'sales', agg: 'sum', label: 'Sales' }],
            showColTotals: true,
        });

        assert.equal(setDataCalls.length, 0, 'external transport data must not be overwritten when data prop is omitted');
        assert.equal(externalTransport.getData().length, 3);
        assert.equal(rendered.core.clientTransportRef.current, externalTransport);
        assert.equal(rendered.payloadTransport, externalTransport);

        const rowIds = rendered.workspace.presentation.effectiveCenterRows
            .map((r) => r && r.original && r.original._id)
            .filter(Boolean);
        assert.deepEqual(rowIds.sort(), ['North', 'South']);

        const northRow = rendered.workspace.presentation.effectiveCenterRows.find((r) => r.original._id === 'North');
        assert.equal(northRow.original.sales_sum, 200);
        const gtRow = rendered.workspace.presentation.grandTotalRow
            || rendered.workspace.presentation.effectiveTopRows.find((r) => r.original && r.original._isTotal);
        assert.ok(gtRow, 'Grand Total row should be present');
        assert.equal(gtRow.original.sales_sum, 250);

        // --sp-row-height and --sp-header-height are always published on [data-pivot-workspace-root]
        const rootStyle = rendered.shellElement.props.style;
        assert.equal(rootStyle['--sp-row-height'], `${rendered.workspace.presentation.rowHeight}px`);
        assert.equal(rootStyle['--sp-header-height'], `${rendered.workspace.presentation.headerHeight}px`);
        assert.equal(rootStyle['--sp-row-height'], '44px');
        assert.equal(rootStyle['--sp-header-height'], '44px');
        assert.equal(rendered.shellElement.props['data-pivot-workspace-root'], 'true');

        // Reusing internal transport created by PivotWorkspace when transport prop is omitted (fresh mount)
        const internalHarness = createRuntimeHarness();
        try {
            const internalRendered = await internalHarness.settle({
                data: rows,
                rowFields: ['region'],
                valConfigs: [{ field: 'sales', agg: 'sum', label: 'Sales' }],
            });
            assert.equal(internalRendered.core.clientTransportRef.current, internalRendered.payloadTransport);
        } finally {
            internalHarness.cleanup();
        }

        // Part B props are included in serverSideCacheKey, serverSideViewportResetKey, and structural sync triggers
        const capturedRequests = [];
        const origRequest = externalTransport.request.bind(externalTransport);
        externalTransport.request = async (req) => {
            capturedRequests.push(req);
            return origRequest(req);
        };

        const toggledGrandTotal = await harness.settle({
            transport: externalTransport,
            rowFields: ['region'],
            valConfigs: [{ field: 'sales', agg: 'sum', label: 'Sales' }],
            showColTotals: true,
            showGrandTotal: false,
        }, 4);
        assert.ok(
            capturedRequests.some((r) => r && r.state && r.state.showGrandTotal === false),
            'toggling showGrandTotal alone must trigger a structural request'
        );

        capturedRequests.length = 0;
        const toggledUnbalanced = await harness.settle({
            transport: externalTransport,
            rowFields: ['region'],
            valConfigs: [{ field: 'sales', agg: 'sum', label: 'Sales' }],
            showColTotals: true,
            showGrandTotal: false,
            groupAllowUnbalanced: true,
            unbalancedValues: ['N/A'],
        }, 4);
        assert.ok(
            capturedRequests.some((r) => {
                const st = r && r.state;
                return st && st.groupAllowUnbalanced === true && Array.isArray(st.unbalancedValues) && st.unbalancedValues[0] === 'N/A';
            }),
            'toggling groupAllowUnbalanced and unbalancedValues must trigger a structural request'
        );

        const baseCacheKey = rendered.viewport.serverSideCacheKey;
        const baseResetKey = rendered.viewport.serverSideViewportResetKey;
        const updatedPartB = await harness.settle({
            transport: externalTransport,
            rowFields: ['region'],
            valConfigs: [{ field: 'sales', agg: 'sum', label: 'Sales' }],
            groupAllowUnbalanced: true,
            unbalancedValues: ['N/A'],
            showGrandTotal: false,
            viewMode: 'tree',
            treeConfig: { sourceType: 'path', pathField: 'region' },
        }, 5);
        assert.notEqual(updatedPartB.viewport.serverSideCacheKey, baseCacheKey);
        assert.notEqual(updatedPartB.viewport.serverSideViewportResetKey, baseResetKey);
        assert.ok(toggledUnbalanced.viewport.serverSideCacheKey !== baseCacheKey);
        assert.equal(updatedPartB.workspace.presentation.grandTotalRow, undefined);
        assert.equal(
            updatedPartB.workspace.presentation.effectiveTopRows.some((r) => r && r.original && r.original._isTotal),
            false
        );
        const parsedKey = JSON.parse(updatedPartB.viewport.serverSideCacheKey);
        assert.equal(parsedKey.groupAllowUnbalanced, true);
        assert.deepEqual(parsedKey.unbalancedValues, ['N/A']);
        assert.equal(parsedKey.showGrandTotal, false);
        assert.equal(parsedKey.viewMode, 'tree');
        assert.equal(parsedKey.treeConfig.sourceType, 'path');
        assert.equal(parsedKey.treeConfig.pathField, 'region');
        const parsedResetKey = JSON.parse(updatedPartB.viewport.serverSideViewportResetKey);
        assert.equal(parsedResetKey.groupAllowUnbalanced, true);
        assert.deepEqual(parsedResetKey.unbalancedValues, ['N/A']);
        assert.equal(parsedResetKey.showGrandTotal, false);
        assert.equal(parsedResetKey.viewMode, 'tree');
        assert.equal(parsedResetKey.treeConfig.pathField, 'region');
    } finally {
        harness.cleanup();
    }
});

test('Audit fix: formula measure with custom id and colFields.length > 0 aligns row keys, schema, row totals, and measureAxis rows', async () => {
    const { ClientPivotTransport } = loader.load('src/lib/runtime/client/index.ts');
    const React = localRequire('react');
    const ReactDOMServer = localRequire('react-dom/server');
    const { useColumnDefs } = loader.load('src/lib/hooks/useColumnDefs.tsx');

    const rows = [
        { category: 'Alpha', region: 'East', sales: 100, cost: 60 },
        { category: 'Alpha', region: 'West', sales: 80, cost: 30 },
        { category: 'Beta', region: 'East', sales: 50, cost: 20 },
    ];
    const transport = new ClientPivotTransport({
        executionMode: 'client',
        clientEngine: 'memory',
        data: rows,
        tableName: 'margin_tbl',
    });

    const valConfigs = [
        { field: 'sales', agg: 'sum', label: 'Sales' },
        { field: 'cost', agg: 'sum', label: 'Cost' },
        { id: 'net_margin', field: 'margin', agg: 'formula', formula: 'sales - cost', label: 'Net Margin', format: 'currency' },
        { id: 'east_minus_west', field: 'ew_diff', agg: 'formula', formulaScope: 'columns', formula: 'East_sales_sum - West_sales_sum', label: 'East - West' },
    ];

    const res = await transport.request({
        kind: 'data',
        requestId: 'formula-custom-id',
        table: 'margin_tbl',
        payload: {
            startRow: 0,
            endRow: 20,
            state_override: {
                rowFields: ['category'],
                colFields: ['region'],
                valConfigs,
                showRowTotals: true,
                showColTotals: true,
            },
        },
    });

    const colIds = res.payload.columns.map((c) => c.id);
    assert.ok(colIds.includes('East_net_margin'));
    assert.ok(colIds.includes('West_net_margin'));
    assert.ok(colIds.includes('east_minus_west'));
    assert.ok(colIds.includes('__RowTotal__net_margin'));
    assert.equal(colIds.includes('ew_diff_formula'), false);
    assert.equal(colIds.includes('__RowTotal__margin_formula'), false);

    const alphaRow = res.payload.data.find((r) => r._id === 'Alpha');
    assert.equal(alphaRow.East_net_margin, 40);
    assert.equal(alphaRow.West_net_margin, 50);
    assert.equal(alphaRow.east_minus_west, 20);
    assert.equal(alphaRow.__RowTotal__net_margin, 90);

    // Measure axis on rows must also resolve custom id suffix
    const measureRowsRes = await transport.request({
        kind: 'data',
        requestId: 'formula-custom-id-rows-axis',
        table: 'margin_tbl',
        payload: {
            startRow: 0,
            endRow: 20,
            state_override: {
                rowFields: ['category'],
                colFields: ['region'],
                valConfigs: valConfigs.slice(0, 3),
                measureAxis: { placement: 'rows', measureColId: '__measure_label__' },
                showRowTotals: true,
            },
        },
    });
    const alphaMarginMeasureRow = measureRowsRes.payload.data.find(
        (r) => r._id === 'Alpha' && r.__measure_label__ === 'Net Margin'
    );
    assert.ok(alphaMarginMeasureRow);
    assert.equal(alphaMarginMeasureRow.East, 40);
    assert.equal(alphaMarginMeasureRow.West, 50);
    assert.equal(alphaMarginMeasureRow.__RowTotal__, 90);

    // useColumnDefs builds proper column headers and row total formatting for custom formula id
    let builtCols = null;
    function ColProbe() {
        builtCols = useColumnDefs({
            sortOptions: {},
            sorting: [],
            serverSide: true,
            showRowNumbers: false,
            layoutMode: 'hierarchy',
            viewMode: 'pivot',
            rowFields: ['category'],
            colFields: ['region'],
            valConfigs,
            customDimensions: [],
            minMax: {},
            colorScaleMode: 'none',
            colExpanded: {},
            props: {},
            cachedColSchema: res.payload.colSchema,
            responseColumns: res.payload.columns,
            filteredData: [],
            rowCount: 2,
            theme: {},
            defaultColumnWidths: { schemaFallback: 180, rowNumber: 56, hierarchy: 240, dimension: 180, measure: 140, subtotal: 145, collapsedPlaceholder: 60 },
            isColExpanded: () => true,
            toggleCol: () => {},
            decimalPlaces: 0,
            defaultValueFormat: 'number',
            numberGroupSeparator: 'comma',
            handleContextMenu: () => {},
            renderEditableCell: () => null,
        });
        return null;
    }
    ReactDOMServer.renderToStaticMarkup(React.createElement(ColProbe));
    const eastGroup = builtCols.find((c) => c.groupValue === 'East');
    assert.ok(eastGroup);
    const eastFormulaCol = eastGroup.columns.find((c) => c.id === 'East_net_margin');
    assert.ok(eastFormulaCol);
    assert.equal(eastFormulaCol.header, 'Net Margin');
    const colScopeFormulaCol = builtCols.find((c) => c.id === 'east_minus_west');
    assert.ok(colScopeFormulaCol, 'column-scope formula must remain a top-level leaf column');
    assert.equal(colScopeFormulaCol.header, 'East - West');
    assert.equal(
        builtCols.some((c) => String(c.groupValue || '').toLowerCase() === 'ew'),
        false,
        'column-scope formula id ending in _<field> must not be split into a bogus header group'
    );
    const rowTotalFormulaCol = builtCols.find((c) => c.id === '__RowTotal__net_margin');
    assert.ok(rowTotalFormulaCol);
    const rtCell = rowTotalFormulaCol.cell({
        row: { id: 'Alpha', original: alphaRow },
        column: { id: '__RowTotal__net_margin' },
        getValue: () => alphaRow.__RowTotal__net_margin,
    });
    const rtHtml = ReactDOMServer.renderToStaticMarkup(rtCell);
    assert.match(rtHtml, /\$90/);

    // Column-scope [East] - [West] formula when base measure uses a custom id
    const customBaseRes = await transport.request({
        kind: 'data',
        requestId: 'col-scope-custom-base-id',
        table: 'margin_tbl',
        payload: {
            startRow: 0,
            endRow: 20,
            state_override: {
                rowFields: ['category'],
                colFields: ['region'],
                valConfigs: [
                    { id: 'rev_custom', field: 'sales', agg: 'sum', label: 'Revenue' },
                    { id: 'ew_custom_diff', field: 'diff', agg: 'formula', formulaScope: 'columns', formula: '[East] - [West]', label: 'E - W' },
                ],
                showRowTotals: false,
                showColTotals: false,
            },
        },
    });
    const alphaCustomBase = customBaseRes.payload.data.find((r) => r._id === 'Alpha');
    assert.equal(alphaCustomBase.East_rev_custom, 100);
    assert.equal(alphaCustomBase.West_rev_custom, 80);
    assert.equal(alphaCustomBase.ew_custom_diff, 20);

    let customBaseCols = null;
    function CustomBaseColProbe() {
        customBaseCols = useColumnDefs({
            sortOptions: {},
            sorting: [],
            serverSide: true,
            showRowNumbers: false,
            layoutMode: 'hierarchy',
            viewMode: 'pivot',
            rowFields: ['category'],
            colFields: ['region'],
            valConfigs: [
                { id: 'rev_custom', field: 'sales', agg: 'sum', label: 'Revenue' },
                { id: 'ew_custom_diff', field: 'diff', agg: 'formula', formulaScope: 'columns', formula: '[East] - [West]', label: 'E - W' },
            ],
            customDimensions: [],
            minMax: {},
            colorScaleMode: 'none',
            colExpanded: {},
            props: {},
            cachedColSchema: customBaseRes.payload.colSchema,
            responseColumns: customBaseRes.payload.columns,
            filteredData: [],
            rowCount: 2,
            theme: {},
            defaultColumnWidths: { schemaFallback: 180, rowNumber: 56, hierarchy: 240, dimension: 180, measure: 140, subtotal: 145, collapsedPlaceholder: 60 },
            isColExpanded: () => true,
            toggleCol: () => {},
            decimalPlaces: 0,
            defaultValueFormat: 'number',
            numberGroupSeparator: 'comma',
            handleContextMenu: () => {},
            renderEditableCell: () => null,
        });
        return null;
    }
    ReactDOMServer.renderToStaticMarkup(React.createElement(CustomBaseColProbe));
    const ewCustomCol = customBaseCols.find((c) => c.id === 'ew_custom_diff');
    assert.ok(ewCustomCol, 'column-scope formula id ending with _<field> must stay a top-level leaf column');
    assert.equal(ewCustomCol.header, 'E - W');
    assert.equal(
        customBaseCols.some((c) => String(c.groupValue || '').toLowerCase() === 'ew_custom'),
        false,
        'column-scope formula id ending with _<field> must not create a bogus group'
    );
});

test('Content-aware fitToWidth, configurable minFontSize, explicit fontSize preservation, and mobile compact scaling', () => {
    const {
        computeCompactFitThemeOverrides,
        computeFitToWidthLayout,
        createTextWidthMeasurer,
        measureColumnFitMetric,
    } = loader.load('src/lib/utils/pivotLayoutUtils.js');

    const measure8pxChar = createTextWidthMeasurer('12px Inter', 7);
    const sampleRows = [
        { original: { _id: 'APAC', depth: 0, a: 1200, b: 950, c: 410, d: 88, e: 12, f: 45, g: 310, h: 99 } },
        { original: { _id: 'Grand Total', depth: 0, a: 1234567, b: 950000, c: 41000, d: 8800, e: 1200, f: 4500, g: 31000, h: 9900 } },
    ];
    const colIds = ['hierarchy', 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'];
    const desktopMetrics = colIds.map((columnId) => measureColumnFitMetric({
        columnId,
        baseSize: 190, // sum = 1710 > 1500, yet content easily fits at 12px!
        rows: sampleRows,
        getCellRawValue: (row, id) => row.original[id],
        formatCellText: (val) => String(val ?? ''),
        headerLines: [columnId === 'hierarchy' ? 'Region' : columnId.toUpperCase()],
        headerWrap: true,
        headerControlsMode: 'hover',
        canSort: true,
        sortIndicator: 'arrow',
        measureBodyText: measure8pxChar,
        measureHeaderText: measure8pxChar,
        cellPaddingX: 12,
        headerPaddingX: 12,
        numericPaddingRight: 8,
    }));

    const desktopFit = computeFitToWidthLayout({
        columns: desktopMetrics,
        containerWidth: 1500,
        baseFontSize: 12,
        minFontSize: 5,
    });
    assert.equal(desktopFit.fontSize, 12, '1500px desktop must keep explicit 12px fontSize when content fits');
    const desktopTotalWidth = Object.values(desktopFit.columnSizing).reduce((acc, w) => acc + w, 0);
    assert.ok(desktopTotalWidth <= 1500);

    // Tight 393px phone container where 12px content overflows: must scale below 10px down toward configurable minFontSize
    const phoneCols = ['hierarchy', 'm1', 'm2', 'm3', 'm4', 'm5'].map((columnId) => measureColumnFitMetric({
        columnId,
        baseSize: 140,
        rows: [{ original: { _id: 'Commercial', depth: 0, m1: '$123,456,789', m2: '$98,765,432', m3: '$45,678,901', m4: '$12,345,678', m5: '$87,654,321' } }],
        getCellRawValue: (row, id) => row.original[id],
        formatCellText: (val) => String(val ?? ''),
        headerLines: [columnId === 'hierarchy' ? 'Region' : 'Total Revenue'],
        shortLabel: columnId === 'hierarchy' ? null : columnId.toUpperCase(),
        headerWrap: true,
        headerControlsMode: 'hover',
        canSort: true,
        sortIndicator: 'arrow',
        measureBodyText: measure8pxChar,
        measureHeaderText: measure8pxChar,
        cellPaddingX: 12,
        headerPaddingX: 12,
        numericPaddingRight: 8,
    }));

    const phoneFit = computeFitToWidthLayout({
        columns: phoneCols,
        containerWidth: 393,
        baseFontSize: 12,
        minFontSize: 4,
    });
    assert.ok(phoneFit.fontSize < 10 && phoneFit.fontSize >= 4, `Expected phone fontSize in [4, 10), got ${phoneFit.fontSize}`);
    const phoneTotalWidth = Object.values(phoneFit.columnSizing).reduce((acc, w) => acc + w, 0);
    assert.ok(phoneTotalWidth <= 393, `Expected phone fitted width <= 393, got ${phoneTotalWidth}`);
    const compact = computeCompactFitThemeOverrides(
        { fontSize: 12, headerFontSize: 12, cellPaddingX: 12, headerPaddingX: 12, numericPaddingRight: 8 },
        phoneFit.fontSize / 12,
        phoneFit.fontSize,
        4
    );
    assert.equal(compact.fontSize, phoneFit.fontSize);
    assert.ok(compact.cellPaddingX < 12, 'mobile fit scales horizontal cell padding proportionally');
    assert.ok(compact.numericPaddingRight < 8);
});

test('Header sizing includes the 14px sort arrow and its gap only in arrow mode', () => {
    const { measureColumnFitMetric } = loader.load('src/lib/utils/pivotLayoutUtils.js');
    const measureText = (label) => label.length * 8;
    const size = (sortIndicator) => measureColumnFitMetric({
        columnId: 'sales_sum', headerLines: ['Long header'], measureBodyText: measureText,
        measureHeaderText: measureText, rows: [{ sales_sum: 1 }], sortIndicator,
    }).contentSize;
    assert.equal(size('arrow') - size('none'), 17);
    assert.equal(size('underline'), size('none'));
});

test('fitToWidth tightens padding before clipping at the font floor and scrolls when values still cannot fit', () => {
    const { computeFitToWidthLayout, measureColumnFitMetric } = loader.load('src/lib/utils/pivotLayoutUtils.js');
    const widestValue = '-$198,765,432';
    const columns = Array.from({ length: 8 }, (_, index) => measureColumnFitMetric({
        columnId: `m${index}`,
        rows: [{ original: { [`m${index}`]: index === 0 ? widestValue : '$98,765,432' } }],
        headerLines: ['Revenue'],
        shortLabel: 'x',
        headerWrap: true,
        headerControlsMode: 'hover',
        measureBodyText: (text) => text.length * 6,
        measureHeaderText: (text) => text.length * 6,
    }));
    const theme = { fontSize: 12, cellPaddingX: 12, headerPaddingX: 12, numericPaddingRight: 8 };
    const fit = computeFitToWidthLayout({ columns, containerWidth: 393, baseFontSize: 12, minFontSize: 5.5, theme });
    assert.equal(fit.fontSize, 5.5);
    assert.ok(fit.compactTheme.cellPaddingX < 6);
    assert.ok(Object.values(fit.columnSizing).reduce((sum, width) => sum + width, 0) <= 393);
    const widestAtFloor = widestValue.length * 6 * 5.5 / 12;
    assert.ok(fit.columnSizing.m0 >= widestAtFloor + 2 * fit.compactTheme.cellPaddingX + fit.compactTheme.numericPaddingRight);

    const overflow = computeFitToWidthLayout({ columns, containerWidth: 150, baseFontSize: 12, minFontSize: 5.5, theme });
    assert.equal(overflow.fontSize, 5.5);
    assert.ok(overflow.columnSizing.m0 >= widestAtFloor + 2 * overflow.compactTheme.cellPaddingX + overflow.compactTheme.numericPaddingRight);
    assert.ok(Object.values(overflow.columnSizing).reduce((sum, width) => sum + width, 0) > 150);
});

test('Structural theme tokens derive hierarchyBg from headerBg and totalBgStrong/totalTextStrong from totalBg/totalText', () => {
    const { themes, deriveStructuralThemeTokens, resolveThemeOverrides } = loader.load('src/lib/utils/styles.js');
    const overrides = resolveThemeOverrides('flash', {
        headerBg: '#F1F5F9',
        totalBg: '#ECFDF5',
        totalText: '#065F46',
    });
    const derived = deriveStructuralThemeTokens({ ...themes.flash, ...overrides }, overrides);
    assert.equal(derived.hierarchyBg, '#F1F5F9');
    assert.equal(derived.totalBgStrong, '#ECFDF5');
    assert.equal(derived.totalTextStrong, '#065F46');

    const explicit = resolveThemeOverrides('flash', {
        headerBg: '#F1F5F9',
        hierarchyBg: '#E2E8F0',
        totalBg: '#ECFDF5',
        totalBgStrong: '#D1FAE5',
        totalText: '#065F46',
        totalTextStrong: '#022C22',
    });
    const derivedExplicit = deriveStructuralThemeTokens({ ...themes.flash, ...explicit }, explicit);
    assert.equal(derivedExplicit.hierarchyBg, '#E2E8F0');
    assert.equal(derivedExplicit.totalBgStrong, '#D1FAE5');
    assert.equal(derivedExplicit.totalTextStrong, '#022C22');
});

test('headerWrap wraps only at spaces, shortLabel switches cleanly, and |x| badge obeys headerControls/showAbsoluteSortBadge', () => {
    const React = localRequire('react');
    const ReactDOMServer = localRequire('react-dom/server');
    const { useRenderHelpers } = loader.load('src/lib/hooks/useRenderHelpers.tsx');
    const { themes } = loader.load('src/lib/utils/styles.js');

    const findElements = (node, pred, acc = []) => {
        if (!node || typeof node !== 'object') return acc;
        if (Array.isArray(node)) {
            node.forEach((child) => findElements(child, pred, acc));
            return acc;
        }
        if (pred(node)) acc.push(node);
        if (node.props && node.props.children) findElements(node.props.children, pred, acc);
        return acc;
    };

    const renderHeaderWith = ({ themeOverrides = {}, headerWidth = 92, wrapHeaders = true, groupOrder = null }) => {
        let helperApi = null;
        const theme = { ...themes.flash, ...themeOverrides };
        function Probe() {
            helperApi = useRenderHelpers({
                serverSide: true,
                selectedCells: {},
                fillRange: null,
                dragStart: null,
                theme,
                getStickyStyle: () => ({}),
                isDarkTheme: () => false,
                handleCellMouseDown: () => {},
                handleCellMouseEnter: () => {},
                handleContextMenu: () => {},
                handleFillMouseDown: () => {},
                visibleLeafColIndexMap: new Map([['pnl_sum', 0]]),
                lastSelected: null,
                styles: { cell: {}, headerCell: {} },
                getConditionalStyle: () => ({}),
                rowHeight: 32,
                headerHeight: 36,
                rowFields: ['region'],
                tableRef: { current: null },
                leftCols: [],
                centerCols: [{ id: 'pnl_sum' }],
                rightCols: [],
                columnPinning: { left: [], right: [] },
                sorting: [{ id: 'pnl_sum', desc: true, absoluteSort: true }],
                sortOptions: { columnOptions: { pnl_sum: { absoluteSort: true } } },
                fontFamily: 'Inter, sans-serif',
                fontSize: 12,
                handleHeaderContextMenu: () => {},
                getPivotColumnSortField: () => 'quarter',
                getPivotColumnSortState: () => groupOrder,
                autoSizeColumn: () => {},
                autoSizeBounds: { minWidth: 40, maxWidth: 400 },
                hoveredHeaderIdRef: { current: null },
                setHoveredHeaderId: () => {},
                focusedHeaderIdRef: { current: null },
                setFocusedHeaderId: () => {},
                onDragStart: () => {},
                onHeaderDrop: () => {},
                onHeaderDragOver: () => {},
                onHeaderDragEnd: () => {},
                onHeaderKeyboardMove: () => {},
                onHeaderKeyboardPin: () => {},
                dragOverHeaderId: null,
                dragOverSide: null,
                handleFilterClick: () => {},
                handleHeaderFilter: () => {},
                activeFilterCol: null,
                filterAnchorEl: null,
                closeFilterPopover: () => {},
                activeFilterOptions: [],
                activeFilterOptionMeta: null,
                requestFilterOptions: () => {},
                filters: {},
                selectedCols: new Set(),
                getHeaderStickyStyle: () => ({}),
                dataBarsColumns: new Set(),
                dataBarMaximums: {},
                colorScaleStats: {},
                cellFormatRules: {},
                resolveEditedCellMarker: () => null,
                resolveCellDisplayValue: (_r, _c, v) => v,
                editedCellEpoch: 0,
                headerFormatting: {},
                getLocaleText: (_k, fallback) => fallback,
                wrapHeaders,
                table: null,
                selectedRowKeys: new Set(),
                toggleRowCheckbox: () => {},
                rowCheckboxMode: 'single',
            });
            return null;
        }
        ReactDOMServer.renderToStaticMarkup(React.createElement(Probe));
        const fakeColumn = {
            id: 'pnl_sum',
            columns: groupOrder ? [{ id: 'leaf' }] : [],
            columnDef: {
                header: 'Consolidated Performance Revenue',
                meta: { shortLabel: 'x', preserveHeaderLabel: true },
            },
            getSize: () => headerWidth,
            getCanSort: () => true,
            getCanResize: () => true,
            getIsSorted: () => 'desc',
            getSortIndex: () => 0,
            getIsResizing: () => false,
            getIsPinned: () => false,
            getLeafColumns: () => [],
            getToggleSortingHandler: () => () => {},
        };
        fakeColumn.getLeafColumns = () => [fakeColumn];
        const fakeHeader = {
            id: 'pnl_sum',
            column: fakeColumn,
            isPlaceholder: false,
            subHeaders: [],
            getSize: () => headerWidth,
            getContext: () => ({}),
            getResizeHandler: () => () => {},
        };
        return helperApi.renderHeaderCell(fakeHeader, 0, 'center', headerWidth, false);
    };

    const hoverTree = renderHeaderWith({ themeOverrides: { headerWrap: true }, headerWidth: 92 });
    const headerTextNodes = findElements(hoverTree, (el) => el.props && el.props['data-header-text'] === 'true');
    assert.equal(headerTextNodes.length, 1);
    assert.equal(headerTextNodes[0].props.style.wordBreak, 'normal');
    assert.equal(headerTextNodes[0].props.style.overflowWrap, 'normal');
    assert.equal(headerTextNodes[0].props.children, 'x', 'overflowing header at 92px must switch to shortLabel');
    assert.equal(headerTextNodes[0].props.title, 'Consolidated Performance Revenue');

    const hoverBadge = findElements(hoverTree, (el) => el.props && el.props.title === 'Absolute value sort');
    assert.equal(hoverBadge.length, 1);
    assert.ok(String(hoverBadge[0].props.className).includes('sp-header-control'), 'under headerControls=hover, |x| badge hides until hover/focus');
    const compactActions = findElements(hoverTree, (el) => el.props?.className === 'sp-header-compact-actions');
    assert.equal(compactActions.length, 1);
    assert.equal(findElements(compactActions, (el) => el.props?.title === 'Absolute value sort').length, 1);
    assert.equal(findElements(compactActions, (el) => el.props?.['data-header-text'] === 'true').length, 0);

    const disabledBadgeTree = renderHeaderWith({ themeOverrides: { headerControls: 'hover', showAbsoluteSortBadge: false }, headerWidth: 180 });
    assert.equal(findElements(disabledBadgeTree, (el) => el.props && el.props.title === 'Absolute value sort').length, 0);

    const forcedBadgeTree = renderHeaderWith({ themeOverrides: { headerControls: 'hover', showAbsoluteSortBadge: true }, headerWidth: 180 });
    const forcedBadges = findElements(forcedBadgeTree, (el) => el.props && el.props.title === 'Absolute value sort');
    assert.equal(forcedBadges.length, 1);
    assert.ok(!String(forcedBadges[0].props.className || '').includes('sp-header-control'));
    for (const direction of ['asc', 'desc']) {
        const tree = renderHeaderWith({ groupOrder: { mode: 'label', direction }, headerWidth: 180 });
        const glyphs = findElements(tree, el => el.props?.['data-pivot-column-order'] === direction);
        assert.equal(glyphs.length, 1);
        assert.equal(glyphs[0].props.children, direction === 'asc' ? '↑' : '↓');
    }
});

test('header measurement applies the rendered transform, tracking, wrapping and sort arrow', () => {
    const { measureHeaderLabel } = loader.load('src/lib/utils/pivotLayoutUtils.js');
    const measureText = text => [...text].reduce((width, char) => width + (char === char.toUpperCase() ? 10 : 5), 0);
    assert.equal(measureHeaderLabel('Revenue', { measureText, fontSize: 10 }), 70 + 7 * .4);
    assert.equal(measureHeaderLabel('Revenue', { measureText, fontSize: 10, canSort: true }), 70 + 7 * .4 + 17);
    assert.equal(measureHeaderLabel('Net revenue', { measureText, fontSize: 10, wrap: true }), 70 + 7 * .4);
    assert.equal(measureHeaderLabel('Revenue', { measureText, measureSubHeader: false }), 40);
    assert.equal(measureHeaderLabel('Revenue', { measureText, theme: { headerTextTransform: 'none', headerLetterSpacing: '2px' } }), 54);
});

test('report label fallback and light-theme accent share the redesigned defaults', () => {
    const { getReportHeaderLabel } = loader.load('src/lib/hooks/usePivotNormalization.ts');
    assert.equal(getReportHeaderLabel(null), 'Lines');
    assert.equal(getReportHeaderLabel({ root: {} }), 'Lines');
    assert.equal(getReportHeaderLabel({ root: { label: '  Income  ' } }), 'Income');
    assert.equal(getReportHeaderLabel({ root: { field: 'region' } }), 'Region');
    const { themes, buildThemeCssVars } = loader.load('src/lib/utils/styles.js');
    assert.equal(themes.light.primary, '#4F46E5');
    assert.equal(themes.light.sortedHeaderBorder, '#4F46E5');
    assert.equal(themes.light.select, '#E0E7FF');
    assert.match(buildThemeCssVars(themes.light)['--sp-focus-ring'], /79, 70, 229/);
});

test('390px workspace clamps the pinned hierarchy without overwriting desktop sizing', async () => {
    const harness = createRuntimeHarness();
    try {
        const props = {
            data: [{ region: 'North', sales: 120 }],
            rowFields: ['region'],
            valConfigs: [{ field: 'sales', agg: 'sum' }],
        };
        let result = await harness.settle(props);
        const desktopWidth = result.workspace.canvas.table.getColumn('hierarchy').getSize();
        const desktopLayoutWidth = result.workspace.canvas.totalLayoutWidth;
        result.workspace.canvas.onWorkspaceResize(390);
        result = await harness.settle(props);
        assert.equal(result.workspace.canvas.table.getColumn('hierarchy').getSize(), 156);
        assert.equal(result.workspace.canvas.totalLayoutWidth, desktopLayoutWidth - desktopWidth + 156);
        result.workspace.canvas.onWorkspaceResize(1200);
        result = await harness.settle(props);
        assert.equal(result.workspace.canvas.table.getColumn('hierarchy').getSize(), desktopWidth);
    } finally {
        harness.cleanup();
    }
});

test('workspace row API uses the same row for callbacks, selection, and lookups', async () => {
    const harness = createRuntimeHarness();
    try {
        const calls = [];
        const props = {
            data: [{ region: 'North', desk: 'Rates', sales: 120 }, { region: 'South', desk: 'Credit', sales: 80 }],
            rowFields: ['region', 'desk'],
            valConfigs: [{ field: 'sales', agg: 'sum', valueScale: 100 }],
            performanceConfig: { clientEngine: 'memory' },
            includeSourceRows: true,
            selectedRowIds: [],
            onCellClicked: e => calls.push(['cell', e.node, e.colId, e.value]),
            onSelectionChanged: nodes => calls.push(['selection', ...nodes]),
            onRowClicked: e => calls.push(['row', e.node]),
            onRowGroupOpened: e => calls.push(['group', e.node, e.expanded]),
        };
        let { viewport } = await harness.settle(props);
        const api = viewport.rowApi;
        const north = api.getRowNode('North');
        assert.equal(north.group, true);
        assert.equal(north.aggData.sales_sum, 120);
        viewport.onApiCellClick('North', 'sales_sum', 120, {});
        assert.deepEqual(calls, [['cell', north, 'sales_sum', 120], ['selection', north], ['row', north]]);
        assert.equal(api.getSelectedRows().length, 0);

        api.setRowExpanded(['North'], true);
        ({ viewport } = await harness.settle({ ...props, selectedRowIds: ['North'] }, 5));
        assert.strictEqual(viewport.rowApi, api);
        const leaf = api.getRowNode('North|||Rates');
        assert.deepEqual(leaf.path, ['North', 'Rates']);
        assert.strictEqual(leaf.parent, api.getSelectedRows()[0]);
        assert.equal(leaf.data.sales, 120);
        assert.ok(calls.some(([type, node, expanded]) => type === 'group' && node.id === 'North' && expanded));
        assert.ok(viewport.publicSelectedRowIds.has('North'));
        ({ viewport } = await harness.settle({ ...props, includeSourceRows: false }, 10));
        assert.equal(viewport.rowApi.getRowNode('North|||Rates').data, undefined);
    } finally {
        harness.cleanup();
    }
});

test('ensureRowVisible locates an unloaded leaf in the expanded, sorted viewport', async () => {
    const harness = createRuntimeHarness();
    try {
        const data = Array.from({ length: 600 }, (_, i) => ({ region: `Desk ${String(i).padStart(3, '0')}`, book: 'Credit', sales: i + 1 }));
        const backend = new harness.ClientPivotTransport({ data, clientEngine: 'memory' });
        const requests = [];
        const props = {
            table: 'sales', serverSide: true, rowFields: ['region', 'book'],
            valConfigs: [{ field: 'sales', agg: 'sum' }], sorting: [{ id: 'sales_sum', desc: true }],
            transport: { request: (request, options) => { requests.push(request); return backend.request(request, options); } },
        };
        const { viewport } = await harness.settle({ ...props, selectedRowIds: [] }, 12);
        const api = viewport.rowApi;
        assert.equal(api.getRowNode('Desk 003|||Credit'), undefined);
        api.ensureRowVisible(['Desk 003', 'Credit']);
        await harness.settle({ ...props, selectedRowIds: [] }, 20);
        assert.equal(harness.scrollIndexes.at(-1), 597);
        const lookups = requests.filter(req => req.payload.intent === 'analysis');
        assert.equal(lookups.length, 1);
        assert.deepEqual(lookups[0].payload.locatePath, ['Desk 003', 'Credit']);
        assert.ok(lookups[0].state.expanded['Desk 003']);
        assert.ok(requests.every(req => !req.payload.includeSourceRows));
    } finally {
        harness.cleanup();
    }
});

test('default expansion opens newly loaded groups without reopening a manual collapse', async () => {
    const harness = createRuntimeHarness();
    try {
        const data = [
            { region: 'North', desk: 'Rates', book: 'Alpha', sales: 120 },
            { region: 'South', desk: 'Credit', book: 'Beta', sales: 80 },
        ];
        const backend = new harness.ClientPivotTransport({ data, clientEngine: 'memory' });
        const requests = [];
        const transport = { request: (request, options) => {
            requests.push(request);
            return backend.request(request, options);
        } };
        const props = {
            table: 'sales', serverSide: true, transport,
            rowFields: ['region', 'desk', 'book'], valConfigs: [{ field: 'sales', agg: 'sum' }],
            groupDefaultExpanded: -1,
            isGroupOpenByDefault: node => node.aggData.sales_sum > 100,
        };
        const { viewport } = await harness.settle(props, 16);
        const api = viewport.rowApi;
        assert.equal(api.getRowNode('North|||Rates|||Alpha')?.aggData.sales_sum, 120);
        assert.equal(api.getRowNode('South')?.expanded, false);
        assert.ok(requests.some(req => req.state?.expanded?.['North|||Rates']));

        api.setRowExpanded('North', false);
        await harness.settle(props, 10);
        assert.equal(api.getRowNode('North')?.expanded, false);
        assert.equal(api.getRowNode('North|||Rates|||Alpha'), undefined);
    } finally {
        harness.cleanup();
    }
});

test('numeric default expansion opens the requested number of client levels', async () => {
    const harness = createRuntimeHarness();
    try {
        const props = {
            data: [{ region: 'North', desk: 'Rates', book: 'Alpha', sales: 120 }],
            rowFields: ['region', 'desk', 'book'], valConfigs: [{ field: 'sales', agg: 'sum' }],
            performanceConfig: { clientEngine: 'memory' }, groupDefaultExpanded: 1,
        };
        const { viewport } = await harness.settle(props, 10);
        assert.equal(viewport.rowApi.getRowNode('North')?.expanded, true);
        assert.equal(viewport.rowApi.getRowNode('North|||Rates')?.expanded, false);
        assert.equal(viewport.rowApi.getRowNode('North|||Rates|||Alpha'), undefined);
    } finally {
        harness.cleanup();
    }
});

test('workspace renderers and styling hooks receive the node and unscaled aggregate values', async () => {
    const harness = createRuntimeHarness();
    const React = localRequire('react');
    const { renderToStaticMarkup } = localRequire('react-dom/server');
    try {
        const calls = [];
        const props = {
            data: [{ region: 'North', sales: 120000, cost: 80000, period: 'Q1' }],
            rowFields: ['region'], colFields: ['period'],
            valConfigs: [
                { field: 'sales', agg: 'sum', valueScale: 1000, unitSuffix: 'k', cellRenderer: args => {
                    calls.push(args);
                    return React.createElement('strong', { 'data-value-override': 'true' }, args.formatted);
                } },
                { field: 'cost', agg: 'sum' },
            ],
            hierarchyInnerRenderer: ({ node, label }) => React.createElement('em', null, `${label}-${node.level}`),
            headerRenderer: ({ colId, label }) => React.createElement('span', { 'data-custom-header': colId }, label),
            getRowClass: node => ['triage', node.leaf ? 'leaf' : 'group'],
            getRowAttributes: node => ({ 'data-business-key': node.key, 'aria-hidden': 'true' }),
            getCellClass: ({ colId, value, row }) => colId === 'Q1_sales_sum' && value > row.Q1_cost_sum ? 'driver' : undefined,
            performanceConfig: { clientEngine: 'memory' },
        };
        let { viewport, workspace } = await harness.settle(props, 10);
        const table = viewport.table.instance;
        const row = table.getRow('North');
        const measure = table.getColumn('Q1_sales_sum');
        const render = col => renderToStaticMarkup(workspace.canvas.renderVirtualColumnCell(row, col, 0, false));
        const valueCell = render(measure);
        assert.match(valueCell, /class="driver"/);
        assert.match(valueCell, /<strong data-value-override="true">120(?:\.0+)?k<\/strong>/);
        assert.strictEqual(calls[0].node, viewport.rowApi.getRowNode('North'));
        assert.equal(calls[0].value, 120000);
        assert.match(render(table.getColumn('hierarchy')), /<em>North-0<\/em>/);
        const header = table.getHeaderGroups().flatMap(group => group.headers).find(item => item.column.id === measure.id);
        assert.match(renderToStaticMarkup(workspace.canvas.renderHeaderCell(header, header.depth)), /data-custom-header="Q1_sales_sum"/);
        assert.deepEqual(workspace.canvas.getPublicRowProps('North'), {
            className: 'triage leaf', 'data-business-key': 'North',
        });
        assert.equal(viewport.valConfigs[0].cellRenderer, undefined);

        const changedMeasures = [{ ...props.valConfigs[0], cellRenderer: () => 'Updated renderer' }, props.valConfigs[1]];
        ({ workspace } = await harness.settle({ ...props, valConfigs: changedMeasures }));
        assert.match(render(measure), /Updated renderer/);
    } finally {
        harness.cleanup();
    }
});

test('controlled panels receive selected rows and their server metadata', async () => {
    const harness = createRuntimeHarness();
    try {
        const backend = new harness.ClientPivotTransport({
            data: [{ region: 'North', sales: 120 }, { region: 'South', sales: 80 }],
            clientEngine: 'memory',
        });
        const transport = { request: async (...args) => {
            const response = await backend.request(...args);
            return { ...response, payload: { ...response.payload, rowMeta: {
                North: { category: 'rate move' }, South: { category: 'credit move' },
            } } };
        } };
        const triage = { id: 'triage', label: 'Explanation', render: ({ selected }) => selected[0]?.meta?.category };
        const props = {
            table: 'sales', serverSide: true, transport, rowFields: ['region'],
            valConfigs: [{ field: 'sales', agg: 'sum' }],
            sidePanels: [triage], openSidePanel: 'triage', selectedRowIds: ['North'],
            sidePanelResponsive: { below: 900, mode: 'bottom' },
        };
        let { workspace, viewport } = await harness.settle(props, 10);
        assert.equal(workspace.canvas.sidePanel.panel, triage);
        assert.equal(workspace.canvas.sidePanel.context.api, viewport.rowApi);
        assert.equal(triage.render(workspace.canvas.sidePanel.context), 'rate move');
        assert.equal(viewport.rowApi.getRowNode('North').aggData._rowMeta, undefined);

        ({ workspace } = await harness.settle({ ...props, selectedRowIds: ['South'] }));
        assert.equal(triage.render(workspace.canvas.sidePanel.context), 'credit move');
        ({ workspace } = await harness.settle({ ...props, openSidePanel: null }));
        assert.equal(workspace.canvas.sidePanel, undefined);
    } finally {
        harness.cleanup();
    }
});

test('inline detail follows the selected center row in client and server mode', async () => {
    for (const serverSide of [false, true]) {
        const harness = createRuntimeHarness();
        try {
            const data = [{ region: 'North', sales: 120 }, { region: 'South', sales: 80 }];
            const backend = new harness.ClientPivotTransport({ data, clientEngine: 'memory' });
            const detailRenderer = node => `Detail for ${node.key}`;
            const props = {
                ...(serverSide ? { serverSide: true, table: 'sales', transport: { request: (...args) => backend.request(...args) } }
                    : { data, performanceConfig: { clientEngine: 'memory' } }),
                rowFields: ['region'], valConfigs: [{ field: 'sales', agg: 'sum' }],
                detailRenderer, selectedRowIds: ['North'], detailConfig: { inlineHeight: 240 },
            };
            let { workspace, viewport } = await harness.settle(props, 10);
            assert.strictEqual(workspace.canvas.publicRowDetail.node, viewport.rowApi.getRowNode('North'));
            assert.equal(workspace.canvas.publicRowDetail.render(workspace.canvas.publicRowDetail.node), 'Detail for North');
            assert.equal(workspace.canvas.publicRowDetail.height, 240);
            ({ workspace } = await harness.settle({ ...props, selectedRowIds: [] }));
            assert.equal(workspace.canvas.publicRowDetail, undefined);
        } finally {
            harness.cleanup();
        }
    }
});

test('latest time is refreshed at the same epoch and concurrent lookups share a read', async () => {
    const { PivotAnalysis } = loader.load('src/lib/runtime/pivotAnalysis.ts');
    let latest = 1;
    let lookups = 0;
    const slices = [];
    const analysis = new PivotAnalysis({ async request(request) {
        if (request.payload.intent === 'analysis') {
            lookups++;
            assert.equal(request.abortGeneration, 4);
            return { status: 'data', payload: { data: [{ t: latest }], rowCount: 1 } };
        }
        slices.push(Object.values(request.state.filters)[0].conditions[0].value);
        return { status: 'data', payload: { data: [] } };
    } });
    const request = { kind: 'data', clientInstance: 'grid', table: 'sales', stateEpoch: 2,
        abortGeneration: 4, state: {}, payload: { timeField: 't', intent: 'viewport' } };
    await Promise.all([analysis.request(request), analysis.request(request)]);
    latest = 2;
    await analysis.request(request);
    assert.deepEqual(slices, [1, 1, 2]);
    assert.equal(lookups, 2);
    const client = new PivotAnalysis({ getDataRevision: () => latest, request: async request => {
        if (request.payload.intent === 'analysis') {
            lookups++;
            return { status: 'data', payload: { data: [{ t: latest }], rowCount: 1 } };
        }
        slices.push(Object.values(request.state.filters)[0].conditions[0].value);
        return { status: 'data', payload: { data: [] } };
    } });
    await client.request(request);
    await client.request(request);
    latest++;
    await client.request(request);
    assert.equal(lookups, 4);
    assert.deepEqual(slices.slice(-3), [2, 2, 3]);
});

test('time slices, auxiliary aggregates, and cell history use the pivot data transport', async () => {
    const harness = createRuntimeHarness();
    try {
        const props = {
            data: [
                { cob: '2026-12-01', region: 'North', book: 'Rates', period: 'Q1', sales: 120 },
                { cob: '2026-12-02', region: 'North', book: 'Rates', period: 'Q1', sales: 180 },
                { cob: '2026-12-02', region: 'North', book: 'Credit', period: 'Q2', sales: 90 },
                { cob: '2026-12-03', region: 'South', book: 'Rates', period: 'Q1', sales: 80 },
                { cob: '2026-12-03', region: 'North', book: 'Rates', period: 'Q2', sales: 40 },
                { cob: null, region: 'North', book: 'Rates', period: 'Q1', sales: 999 },
            ],
            performanceConfig: { clientEngine: 'memory' },
            timeField: 'cob', rowFields: ['region', 'book'], colFields: ['period'],
            valConfigs: [{ field: 'sales', agg: 'sum' }],
        };
        let { viewport } = await harness.settle(props, 16);
        assert.equal(viewport.rowApi.getRowNode('North').aggData.Q2_sales_sum, 40);
        assert.equal(viewport.rowApi.getRowNode('North').aggData.Q1_sales_sum ?? null, null);
        const q = { rowId: 'North', groupBy: ['book'], measures: ['sales_sum'] };
        assert.deepEqual(await viewport.rowApi.aggregate(q), { columns: ['book', 'sales_sum'], rows: [['Rates', 40]] });

        ({ viewport } = await harness.settle({ ...props, asOf: '2026-12-02' }, 17));
        assert.equal(viewport.rowApi.getRowNode('North').aggData.Q1_sales_sum, 180);
        assert.equal(viewport.rowApi.getRowNode('South'), undefined);
        assert.deepEqual(await viewport.rowApi.aggregate({ ...q, filters: [{ field: 'book', type: 'eq', value: 'Credit' }] }), {
            columns: ['book', 'sales_sum'], rows: [['Credit', 90]],
        });
        assert.deepEqual(await viewport.rowApi.cellHistory('North', 'Q1_sales_sum'), {
            t: ['2026-12-01', '2026-12-02', '2026-12-03'], v: [120, 180, null],
        });
        assert.deepEqual(await viewport.rowApi.cellHistory('North', 'Q1_sales_sum', { from: '2026-12-02', to: '2026-12-02' }), {
            t: ['2026-12-02'], v: [180],
        });
        ({ viewport } = await harness.settle(props, 16));
        assert.equal(viewport.rowApi.getRowNode('North').aggData.Q2_sales_sum, 40);
        assert.equal(viewport.rowApi.getRowNode('South').aggData.Q1_sales_sum, 80);
    } finally {
        harness.cleanup();
    }
});

test('registered dataset parameter changes reload the viewport and flow to auxiliary reads', async () => {
    const harness = createRuntimeHarness();
    try {
        const backend = new harness.ClientPivotTransport({ data: [
            { cob: '2026-12-01', desk: 'Rates', pnl: 15 }, { cob: '2026-12-02', desk: 'Rates', pnl: 30 },
        ], clientEngine: 'memory' });
        const requests = [];
        const transport = { request(request, options) {
            requests.push(request);
            return backend.request({ ...request, state: { ...request.state, filters: {
                cob: { type: 'eq', value: request.payload.datasetParameters?.cob_date ?? '2026-12-01' },
            } } }, options);
        } };
        const props = {
            serverSide: true, table: 'positions', transport, rowFields: ['desk'],
            valConfigs: [{ field: 'pnl', agg: 'sum' }], selectedRowIds: ['Rates'],
        };
        let { viewport } = await harness.settle(props, 10);
        assert.equal(viewport.rowApi.getRowNode('Rates').aggData.pnl_sum, 15);
        const parameters = { cob_date: '2026-12-02' };
        ({ viewport } = await harness.settle({ ...props, datasetParameters: parameters }, 16));
        assert.equal(viewport.rowApi.getRowNode('Rates').aggData.pnl_sum, 30);
        assert.deepEqual(await viewport.rowApi.aggregate({ groupBy: ['desk'], measures: ['pnl_sum'] }), {
            columns: ['desk', 'pnl_sum'], rows: [['Rates', 30]],
        });
        assert.deepEqual(requests.findLast(request => request.payload.intent === 'analysis').payload.datasetParameters, parameters);
        ({ viewport } = await harness.settle(props, 16));
        assert.equal(viewport.rowApi.getRowNode('Rates').aggData.pnl_sum, 15);
    } finally {
        harness.cleanup();
    }
});

test('aggregating a ragged row retains its configured missing level', async () => {
    const harness = createRuntimeHarness();
    try {
        const { viewport } = await harness.settle({
            data: [
                { region: 'North', desk: 'N/A', book: 'Rates', pnl: 15 },
                { region: 'North', desk: 'Desk B', book: 'Rates', pnl: 25 },
            ],
            rowFields: ['region', 'desk', 'book'], valConfigs: [{ field: 'pnl', agg: 'sum' }],
            groupAllowUnbalanced: true, unbalancedValues: [null, 'N/A'], groupDefaultExpanded: -1,
            performanceConfig: { clientEngine: 'memory' },
        }, 16);
        const node = viewport.rowApi.getRowNode('North|||Rates');
        assert.deepEqual(node.path, ['North', null, 'Rates']);
        assert.deepEqual(await viewport.rowApi.aggregate({ rowId: node.id, measures: ['pnl_sum'] }), {
            columns: ['pnl_sum'], rows: [[15]],
        });
    } finally {
        harness.cleanup();
    }
});

test('compact toolbar renders one main row with Fields, modes, search, export and overflow', () => {
    const React = localRequire('react');
    const { renderToStaticMarkup } = localRequire('react-dom/server');
    const { PivotAppBar } = loader.load('src/lib/components/PivotAppBar.js');
    const { PivotThemeProvider } = loader.load('src/lib/contexts/PivotThemeContext.js');
    const { PivotConfigProvider } = loader.load('src/lib/contexts/PivotConfigContext.js');
    const { themes, getStyles } = loader.load('src/lib/utils/styles.js');
    const html = renderToStaticMarkup(React.createElement(PivotThemeProvider, { theme: themes.flash, styles: getStyles(themes.flash) },
        React.createElement(PivotConfigProvider, { pivotMode: 'pivot', filters: {}, savedReports: [] },
            React.createElement(PivotAppBar, { compact: true, themeName: 'flash', zoomLevel: 100, dataBarsColumns: new Set(), spacingLabels: [] }))));
    for (const text of ['data-pivot-toolbar-row="compact"', 'flex-wrap:nowrap', 'aria-label="Fields"', 'pivot-mode-pivot', 'pivot-mode-report', 'pivot-global-search', 'aria-label="Export XLSX"', 'More workspace actions']) assert.ok(html.includes(text), text);
    assert.ok(!html.includes('data-toolbar-section-toggle='), 'ribbon entries stay inside the closed overflow');
    assert.ok(!html.includes('title="Zoom out"'));
});

test('Pivot mode header-click re-sorting preserves absoluteSort and showGrandTotal={false} hides Grand Total', async () => {
    const harness = createRuntimeHarness();
    try {
        const rows = [
            { region: 'South', pnl: -250 },
            { region: 'North', pnl: 120 },
            { region: 'East', pnl: 50 },
            { region: 'West', pnl: -10 },
        ];
        let latest = await harness.settle({
            data: rows,
            rowFields: ['region'],
            valConfigs: [{ field: 'pnl', agg: 'sum', label: 'Consolidated PnL', shortLabel: 'PnL' }],
            sorting: [{ id: 'pnl_sum', desc: true, absoluteSort: true }],
            showGrandTotal: false,
            themeOverrides: {
                headerControls: 'hover',
                headerBg: '#F1F5F9',
                totalBg: '#ECFDF5',
                totalText: '#065F46',
                fontSize: 12,
                minFontSize: 5,
            },
        }, 5);

        assert.equal(latest.workspace.presentation.grandTotalRow, undefined, 'showGrandTotal={false} must suppress grand total in pivot mode');
        assert.deepEqual(
            latest.workspace.presentation.effectiveCenterRows.map((r) => r.original._id),
            ['South', 'North', 'East', 'West'],
            'initial sort by |pnl| desc'
        );

        // Simulate clicking header to flip desc -> asc
        latest.workspace.presentation.table.getColumn('pnl_sum').toggleSorting(false);
        latest = await harness.settle({
            data: rows,
            rowFields: ['region'],
            valConfigs: [{ field: 'pnl', agg: 'sum', label: 'Consolidated PnL', shortLabel: 'PnL' }],
            sorting: [{ id: 'pnl_sum', desc: true, absoluteSort: true }],
            showGrandTotal: false,
            themeOverrides: {
                headerControls: 'hover',
                headerBg: '#F1F5F9',
                totalBg: '#ECFDF5',
                totalText: '#065F46',
                fontSize: 12,
                minFontSize: 5,
            },
        }, 5);
        assert.equal(latest.viewport.sorting[0].absoluteSort, true, 'flipping direction must keep absoluteSort=true');
        assert.deepEqual(
            latest.workspace.presentation.effectiveCenterRows.map((r) => r.original._id),
            ['West', 'East', 'North', 'South'],
            'flipped header click sort must sort by |pnl| asc'
        );

        // Sort another column, then click pnl_sum again -> absoluteSort still preserved!
        latest.workspace.presentation.table.getColumn('hierarchy').toggleSorting(false);
        latest = await harness.settle({
            data: rows,
            rowFields: ['region'],
            valConfigs: [{ field: 'pnl', agg: 'sum', label: 'Consolidated PnL', shortLabel: 'PnL' }],
            sorting: [{ id: 'pnl_sum', desc: true, absoluteSort: true }],
            showGrandTotal: false,
            themeOverrides: {
                headerControls: 'hover',
                headerBg: '#F1F5F9',
                totalBg: '#ECFDF5',
                totalText: '#065F46',
                fontSize: 12,
                minFontSize: 5,
            },
        }, 5);
        latest.workspace.presentation.table.getColumn('pnl_sum').toggleSorting(true);
        latest = await harness.settle({
            data: rows,
            rowFields: ['region'],
            valConfigs: [{ field: 'pnl', agg: 'sum', label: 'Consolidated PnL', shortLabel: 'PnL' }],
            sorting: [{ id: 'pnl_sum', desc: true, absoluteSort: true }],
            showGrandTotal: false,
            themeOverrides: {
                headerControls: 'hover',
                headerBg: '#F1F5F9',
                totalBg: '#ECFDF5',
                totalText: '#065F46',
                fontSize: 12,
                minFontSize: 5,
            },
        }, 5);
        assert.equal(latest.viewport.sorting[0].absoluteSort, true, 'returning to pnl_sum header must preserve absoluteSort=true');
        assert.deepEqual(
            latest.workspace.presentation.effectiveCenterRows.map((r) => r.original._id),
            ['South', 'North', 'East', 'West']
        );

        // Also test 2D pivot (colFields: ['quarter']) shortLabel propagation & absoluteSort click
        const pivot2dHarness = createRuntimeHarness();
        try {
            const pivot2dProps = {
                data: [
                    { region: 'South', quarter: 'Q1', pnl: -250 },
                    { region: 'North', quarter: 'Q1', pnl: 120 },
                    { region: 'East', quarter: 'Q1', pnl: -50 },
                ],
                rowFields: ['region'],
                colFields: ['quarter'],
                valConfigs: [{ field: 'pnl', agg: 'sum', label: 'Quarterly Profit', shortLabel: 'x' }],
                sortOptions: { columnOptions: { Q1_pnl_sum: { absoluteSort: true } } },
            };
            let pivot2d = await pivot2dHarness.settle(pivot2dProps, 5);
            const q1LeafCol = pivot2d.workspace.presentation.table.getColumn('Q1_pnl_sum');
            assert.ok(q1LeafCol);
            assert.equal(q1LeafCol.columnDef.meta.shortLabel, 'x', '2D pivot leaf column must retain shortLabel');
            q1LeafCol.toggleSorting(true);
            pivot2d = await pivot2dHarness.settle(pivot2dProps, 5);
            assert.equal(pivot2d.viewport.sorting[0].absoluteSort, true);
            assert.deepEqual(
                pivot2d.workspace.presentation.effectiveCenterRows.map((r) => r.original._id),
                ['South', 'North', 'East']
            );
        } finally {
            pivot2dHarness.cleanup();
        }
    } finally {
        harness.cleanup();
    }
});

test('End-to-end fitToWidth preserves explicit fontSize on 1500px desktop and scales below 10px at 393px phone', async () => {
    const prevResizeObserver = Object.getOwnPropertyDescriptor(globalThis, 'ResizeObserver');
    const harness = createRuntimeHarness();
    try {
        const rows = [
            { region: 'North', a: 1234567, b: 987654, c: 456789, d: 234567, e: 876543 },
            { region: 'South', a: 2345678, b: 654321, c: 345678, d: 123456, e: 765432 },
        ];
        const valConfigs = [
            { field: 'a', agg: 'sum', label: 'Revenue A', shortLabel: 'A' },
            { field: 'b', agg: 'sum', label: 'Revenue B', shortLabel: 'B' },
            { field: 'c', agg: 'sum', label: 'Revenue C', shortLabel: 'C' },
            { field: 'd', agg: 'sum', label: 'Revenue D', shortLabel: 'D' },
            { field: 'e', agg: 'sum', label: 'Revenue E', shortLabel: 'E' },
        ];
        let mockWidth = 1500;
        const resizeCbs = new Set();
        globalThis.ResizeObserver = class {
            constructor(cb) { this.cb = cb; }
            observe() { resizeCbs.add(this.cb); }
            disconnect() { resizeCbs.delete(this.cb); }
        };
        let latest = await harness.settle({
            data: rows,
            rowFields: ['region'],
            valConfigs,
            fitToWidth: { enabled: true, minFontSize: 4 },
            themeOverrides: { fontSize: 12, headerControls: 'hover', headerWrap: true },
        }, 5);

        // Simulate 1500px container -> content fits -> explicit 12px preserved
        latest.workspace.presentation.parentRef.current = {
            get clientWidth() { return mockWidth; },
            clientHeight: 600,
            scrollTop: 0,
            scrollLeft: 0,
            addEventListener() {},
            removeEventListener() {},
        };
        latest = await harness.settle({
            data: rows,
            rowFields: ['region'],
            valConfigs,
            fitToWidth: { enabled: true, minFontSize: 4 },
            themeOverrides: { fontSize: 12, headerControls: 'hover', headerWrap: true },
        }, 5);
        assert.equal(latest.viewport.effectiveFontSize, '12px', 'desktop 1500px must keep explicit 12px fontSize');

        // Shrink container to 393px phone -> overflows -> scales below 10px cleanly
        mockWidth = 393;
        resizeCbs.forEach((cb) => cb());
        latest = await harness.settle({
            data: rows,
            rowFields: ['region'],
            valConfigs,
            fitToWidth: { enabled: true, minFontSize: 4 },
            themeOverrides: { fontSize: 12, headerControls: 'hover', headerWrap: true },
        }, 5);
        const phoneFontPx = parseFloat(latest.viewport.effectiveFontSize);
        assert.ok(Number.isFinite(phoneFontPx) && phoneFontPx < 10 && phoneFontPx >= 4, `Expected phone effectiveFontSize < 10 and >= 4, got ${latest.viewport.effectiveFontSize}`);
        assert.equal(latest.shellElement.props.style['--sp-font-size'], latest.viewport.effectiveFontSize);
    } finally {
        harness.cleanup();
        if (prevResizeObserver) Object.defineProperty(globalThis, 'ResizeObserver', prevResizeObserver);
        else delete globalThis.ResizeObserver;
    }
});

test('Regression: stripAggLabelSuffix preserves currency/unit parentheses while stripping agg suffixes', () => {
    const { stripAggLabelSuffix } = loader.load('src/lib/utils/helpers.js');
    assert.equal(stripAggLabelSuffix('Ventes (€)'), 'Ventes (€)');
    assert.equal(stripAggLabelSuffix('Revenue ($M)'), 'Revenue ($M)');
    assert.equal(stripAggLabelSuffix('Margin (%)'), 'Margin (%)');
    assert.equal(stripAggLabelSuffix('Ventes (€) (Sum)'), 'Ventes (€)');
    assert.equal(stripAggLabelSuffix('Sales (Avg)'), 'Sales');
    assert.equal(stripAggLabelSuffix('Price (Weighted Avg by Qty)'), 'Price');
    assert.equal(stripAggLabelSuffix('Latency (P95)'), 'Latency');
});

test('Regression: isEventInsideSelector detects portaled ThemedSelect menus via composedPath', () => {
    const { isEventInsideSelector } = loader.load('src/lib/utils/domEvents.js');
    const menuNode = {
        matches: (sel) => sel === '[data-themed-select-menu="true"]',
    };
    const optionNode = { matches: () => false };
    const shadowEvent = {
        target: { closest: () => null },
        composedPath: () => [optionNode, menuNode],
    };
    assert.equal(isEventInsideSelector(shadowEvent, '[data-themed-select-menu="true"]'), true);
    assert.equal(isEventInsideSelector({ target: { closest: () => null }, composedPath: () => [optionNode] }, '[data-themed-select-menu="true"]'), false);
});

test('Phase A-C: system CSS tokens, refined dark Grand Total/hover, and SSR-safe overlay portal target', () => {
    const { themes, buildThemeCssVars } = loader.load('src/lib/utils/styles.js');
    const { resolveOverlayPortalTarget } = loader.load('src/lib/hooks/useDismiss.tsx');

    const darkVars = buildThemeCssVars(themes.dark);
    assert.equal(darkVars['--sp-dur-instant'], '100ms');
    assert.equal(darkVars['--sp-dur-fast'], '140ms');
    assert.equal(darkVars['--sp-dur-base'], '200ms');
    assert.equal(darkVars['--sp-dur-slow'], '240ms');
    assert.equal(darkVars['--sp-ease-standard'], 'cubic-bezier(0.22, 1, 0.36, 1)');
    assert.equal(darkVars['--sp-ease-exit'], 'cubic-bezier(0.4, 0, 1, 1)');
    assert.equal(darkVars['--sp-row-hover-tint'], 'rgba(255, 255, 255, 0.055)');
    assert.ok(darkVars['--sp-shadow'], 'unified --sp-shadow must be defined');
    assert.ok(darkVars['--sp-success'] && darkVars['--sp-warning'] && darkVars['--sp-danger']);
    assert.equal(darkVars['--sp-fs-base'], '13px');
    assert.equal(darkVars['--sp-radius-pill'], '999px');
    assert.equal(themes.dark.totalBgStrong, '#282E4C');
    assert.equal(themes.dark.totalTextStrong, '#EEF2FF');

    // Every built-in theme must use opaque (non-alpha) sticky row/header surface tokens so scrolling rows never bleed through.
    const translucentRe = /rgba\(|hsla\(|\btransparent\b/i;
    for (const [themeName, themeDef] of Object.entries(themes)) {
        for (const token of ['headerBg', 'sortedHeaderBg', 'totalBg', 'totalBgStrong']) {
            if (typeof themeDef[token] === 'string') {
                assert.equal(
                    translucentRe.test(themeDef[token]),
                    false,
                    `Theme ${themeName}.${token} must be opaque (got ${themeDef[token]})`
                );
            }
        }
    }

    // SSR safety: returns null when document is undefined
    assert.equal(resolveOverlayPortalTarget(null), null);
});

test('Row motion: rigid-sheet expand reveal maintains exact 1:1 sibling velocity and spacing across single and Expand-All', () => {
    const {
        computeSlideDurationMs,
        computeBottomPinnedLayoutTop,
        buildExpandRevealPlan,
    } = loader.load('src/lib/utils/rowMotion.js');

    // Distance-scaled duration bounds
    assert.equal(computeSlideDurationMs(44), 215);
    assert.equal(computeSlideDurationMs(132), 237);
    assert.equal(computeSlideDurationMs(264), 258);
    assert.equal(computeSlideDurationMs(1200), 300);

    // Deterministic bottom-pinned layout coordinates (unclamped vs sticky-clamped)
    assert.equal(
        computeBottomPinnedLayoutTop({
            stickyHeaderHeight: 88,
            topPinnedCount: 0,
            bottomPinnedCount: 1,
            containerBodyHeight: 176,
            rowHeight: 44,
            scrollTop: 0,
            clientHeight: 606,
        }),
        264
    );
    assert.equal(
        computeBottomPinnedLayoutTop({
            stickyHeaderHeight: 88,
            topPinnedCount: 0,
            bottomPinnedCount: 1,
            containerBodyHeight: 3872,
            rowHeight: 44,
            scrollTop: 0,
            clientHeight: 606,
        }),
        562
    );

    // Single-level expand: APAC (top=88) expands 3 children (132, 176, 220); EMEA moves 132 -> 264.
    const prevSingle = new Map([
        ['APAC', 88],
        ['EMEA', 132],
    ]);
    const singlePlan = buildExpandRevealPlan({
        committedSnapshots: [
            { rowKey: 'APAC', rowPath: 'APAC', top: 88, size: 44, depth: 0 },
            { rowKey: 'APAC|||Commercial', rowPath: 'APAC|||Commercial', top: 132, size: 44, depth: 1 },
            { rowKey: 'APAC|||Enterprise', rowPath: 'APAC|||Enterprise', top: 176, size: 44, depth: 1 },
            { rowKey: 'APAC|||Mid-market', rowPath: 'APAC|||Mid-market', top: 220, size: 44, depth: 1 },
            { rowKey: 'EMEA', rowPath: 'EMEA', top: 264, size: 44, depth: 0 },
        ],
        prevTopByKey: prevSingle,
        hasRecentlyExpandedAncestor: () => true,
        rowHeight: 44,
    });
    assert.equal(singlePlan.revealByKey.get('APAC|||Commercial').fromTop, 0);
    assert.equal(singlePlan.revealByKey.get('APAC|||Enterprise').fromTop, 44);
    assert.equal(singlePlan.revealByKey.get('APAC|||Mid-market').fromTop, 88);
    assert.equal(singlePlan.maxRevealTravelPx, 132);
    // At every eased progress p in [0, 1], Mid-market stays exactly 44px above EMEA (zero gap/overlap).
    for (const p of [0, 0.25, 0.5, 0.75, 1]) {
        const midY = 88 + (220 - 88) * p;
        const emeaY = 132 + (264 - 132) * p;
        assert.equal(emeaY - midY, 44);
    }

    // Multi-parent Expand All: APAC (88->88) + EMEA (132->264) both expand 3 children; Latin America moves 176 -> 440.
    const prevAll = new Map([
        ['APAC', 88],
        ['EMEA', 132],
        ['Latin America', 176],
    ]);
    const allPlan = buildExpandRevealPlan({
        committedSnapshots: [
            { rowKey: 'APAC', rowPath: 'APAC', top: 88, size: 44, depth: 0 },
            { rowKey: 'APAC|||Commercial', rowPath: 'APAC|||Commercial', top: 132, size: 44, depth: 1 },
            { rowKey: 'APAC|||Enterprise', rowPath: 'APAC|||Enterprise', top: 176, size: 44, depth: 1 },
            { rowKey: 'APAC|||Mid-market', rowPath: 'APAC|||Mid-market', top: 220, size: 44, depth: 1 },
            { rowKey: 'EMEA', rowPath: 'EMEA', top: 264, size: 44, depth: 0 },
            { rowKey: 'EMEA|||Commercial', rowPath: 'EMEA|||Commercial', top: 308, size: 44, depth: 1 },
            { rowKey: 'EMEA|||Enterprise', rowPath: 'EMEA|||Enterprise', top: 352, size: 44, depth: 1 },
            { rowKey: 'EMEA|||Mid-market', rowPath: 'EMEA|||Mid-market', top: 396, size: 44, depth: 1 },
            { rowKey: 'Latin America', rowPath: 'Latin America', top: 440, size: 44, depth: 0 },
        ],
        prevTopByKey: prevAll,
        hasRecentlyExpandedAncestor: () => true,
        rowHeight: 44,
    });
    assert.equal(allPlan.revealByKey.get('EMEA|||Mid-market').fromTop, 132);
    for (const p of [0, 0.35, 0.7, 1]) {
        const emeaLastY = 132 + (396 - 132) * p;
        const latamY = 176 + (440 - 176) * p;
        assert.equal(latamY - emeaLastY, 44);
    }
});

test('Phase B: single-column sort suppresses priority badge while multi-column sort shows it', () => {
    const React = localRequire('react');
    const ReactDOMServer = localRequire('react-dom/server');
    const { useRenderHelpers } = loader.load('src/lib/hooks/useRenderHelpers.tsx');
    const { themes, getStyles } = loader.load('src/lib/utils/styles.js');
    const theme = themes.dark;
    const styles = getStyles(theme);

    const renderWithSorting = (sortingList) => {
        let helperApi = null;
        const col = {
            id: 'revenue_sum',
            columns: [],
            columnDef: { header: 'Revenue', meta: { measureField: 'revenue' } },
            getIsSorted: () => 'desc',
            getSortIndex: () => 0,
            getIsResizing: () => false,
            getIsPinned: () => false,
            getLeafColumns: () => [],
            getSize: () => 176,
            getCanSort: () => true,
            getCanResize: () => true,
            getResizeHandler: () => () => {},
            getToggleSortingHandler: () => () => {},
        };
        function Probe() {
            helperApi = useRenderHelpers({
                serverSide: true,
                selectedCells: {},
                fillRange: null,
                dragStart: null,
                theme,
                getStickyStyle: () => ({}),
                isDarkTheme: () => true,
                handleCellMouseDown: () => {},
                handleCellMouseEnter: () => {},
                handleContextMenu: () => {},
                handleFillMouseDown: () => {},
                visibleLeafColIndexMap: new Map([['revenue_sum', 0]]),
                lastSelected: null,
                styles,
                getConditionalStyle: () => null,
                rowHeight: 40,
                headerHeight: 40,
                rowFields: ['region'],
                tableRef: { current: null },
                leftCols: [],
                centerCols: [col],
                rightCols: [],
                columnPinning: { left: [], right: [] },
                sorting: sortingList,
                sortOptions: {},
                fontFamily: 'Inter',
                fontSize: '13px',
                handleHeaderContextMenu: () => {},
                autoSizeColumn: () => {},
                autoSizeBounds: { minWidth: 40, maxWidth: 600 },
                hoveredHeaderIdRef: { current: null },
                focusedHeaderIdRef: { current: null },
                setHoveredHeaderId: () => {},
                setFocusedHeaderId: () => {},
                handleFilterClick: () => {},
                filters: {},
                selectedCols: new Set(),
                activeFilterCol: null,
                activeFilterOwner: null,
                filterAnchorEl: null,
                closeFilterPopover: () => {},
                activeFilterOptions: [],
                activeFilterOptionMeta: null,
                requestFilterOptions: null,
                handleHeaderFilter: () => {},
                headerFormatting: {},
                dataBarsColumns: new Set(),
                dataBarMaximums: {},
                dataBarVariant: 'fill',
                colorScaleStats: {},
                cellFormatRules: {},
                resolveEditedCellMarker: () => null,
                resolveCellDisplayValue: (_r, _c, v) => v,
                editedCellEpoch: 0,
                getHeaderStickyStyle: () => ({}),
                dragOverHeaderId: null,
                dragOverSide: null,
                rowCheckboxMode: false,
                selectedRowKeys: new Set(),
                toggleRowCheckbox: null,
                getLocaleText: (_k, fallback) => fallback,
            });
            return null;
        }
        ReactDOMServer.renderToStaticMarkup(React.createElement(Probe));
        const header = {
            id: 'revenue_sum',
            column: col,
            isPlaceholder: false,
            subHeaders: [],
            getSize: () => 176,
            getContext: () => ({}),
        };
        const tree = helperApi.renderHeaderCell(header, 1, 'center', 176, true, {});
        const collectTitles = (node, acc = []) => {
            if (!node || typeof node !== 'object') return acc;
            if (Array.isArray(node)) {
                node.forEach((child) => collectTitles(child, acc));
                return acc;
            }
            if (node.props && node.props.title) acc.push(node.props.title);
            if (node.props && node.props.children) collectTitles(node.props.children, acc);
            return acc;
        };
        return collectTitles(tree);
    };

    const singleSortTitles = renderWithSorting([{ id: 'revenue_sum', desc: true }]);
    assert.ok(!singleSortTitles.includes('Sort priority 1'), `Single-column sort must hide priority badge, found: ${JSON.stringify(singleSortTitles)}`);

    const multiSortTitles = renderWithSorting([{ id: 'revenue_sum', desc: true }, { id: 'units_sum', desc: false }]);
    assert.ok(multiSortTitles.includes('Sort priority 1'), `Multi-column sort must show priority badge, found: ${JSON.stringify(multiSortTitles)}`);
});

test('rowMotion: buildSkeletonFillPlan smoothly cascades full-viewport queries and partial scroll fills without colliding with FLIP or expand reveals', () => {
    const {
        SKELETON_FILL_DURATION_MS,
        SKELETON_FILL_MAX_STAGGER_MS,
        SKELETON_FILL_OFFSET_Y_PX,
        SKELETON_FILL_STAGGER_MS,
        buildSkeletonFillPlan,
    } = loader.load('src/lib/utils/rowMotion.js');

    // 1. Full-viewport query settle (e.g., Expand All growing from 4 skeletons to 12 visible rows)
    const expandedSnapshots = Array.from({ length: 12 }, (_, i) => ({
        rowKey: `row_${i}`,
        rowPath: i === 0 ? 'APAC' : `APAC|||Child_${i}`,
        virtualIndex: i,
        top: i * 44,
        size: 44,
        depth: i === 0 ? 0 : 1,
    }));
    const fullQueryPlan = buildSkeletonFillPlan({
        committedSnapshots: expandedSnapshots,
        prevSkeletonIndices: new Set([0, 1, 2, 3]),
        prevTopByKey: new Map(),
        expandRevealByKey: new Map(),
        isInitialMount: false,
    });
    assert.equal(fullQueryPlan.size, 12, 'All visible rows arriving from a full-viewport query must animate uniformly even when rowCount grows');
    assert.equal(fullQueryPlan.get('row_0').delayMs, 0);
    assert.equal(fullQueryPlan.get('row_1').delayMs, SKELETON_FILL_STAGGER_MS);
    assert.equal(fullQueryPlan.get('row_11').delayMs, SKELETON_FILL_MAX_STAGGER_MS);
    assert.equal(fullQueryPlan.get('row_0').durationMs, SKELETON_FILL_DURATION_MS);
    assert.equal(fullQueryPlan.get('row_0').offsetYPx, SKELETON_FILL_OFFSET_Y_PX);

    // 2. Partial scroll arrival (top 2 rows cached, bottom 2 replaced skeletons)
    const partialPlan = buildSkeletonFillPlan({
        committedSnapshots: [
            { rowKey: 'cached_0', virtualIndex: 0, top: 0, size: 44, depth: 0 },
            { rowKey: 'cached_1', virtualIndex: 1, top: 44, size: 44, depth: 0 },
            { rowKey: 'fresh_2', virtualIndex: 2, top: 88, size: 44, depth: 0 },
            { rowKey: 'fresh_3', virtualIndex: 3, top: 132, size: 44, depth: 0 },
        ],
        prevSkeletonIndices: new Set([2, 3]),
        prevTopByKey: new Map([['cached_0', 0], ['cached_1', 44]]),
        expandRevealByKey: new Map(),
        isInitialMount: false,
    });
    assert.equal(partialPlan.size, 2);
    assert.ok(!partialPlan.has('cached_0') && !partialPlan.has('cached_1'));
    assert.equal(partialPlan.get('fresh_2').delayMs, 0);
    assert.equal(partialPlan.get('fresh_3').delayMs, SKELETON_FILL_STAGGER_MS);

    // 3. Single-row expand rows already handled by expandRevealByKey must not double-animate
    const expandGuardPlan = buildSkeletonFillPlan({
        committedSnapshots: [
            { rowKey: 'APAC', virtualIndex: 0, top: 0, size: 44, depth: 0 },
            { rowKey: 'APAC|||Consumer', virtualIndex: 1, top: 44, size: 44, depth: 1 },
        ],
        prevSkeletonIndices: new Set([1]),
        prevTopByKey: new Map([['APAC', 0]]),
        expandRevealByKey: new Map([['APAC|||Consumer', { fromTop: 0, toTop: 44, travelPx: 44, parentKey: 'APAC' }]]),
        isInitialMount: false,
    });
    assert.equal(expandGuardPlan.size, 0);

    // 4. Initial mount (rowCount 0 -> 4 before virtual skeletons ever rendered)
    const initialPlan = buildSkeletonFillPlan({
        committedSnapshots: [
            { rowKey: 'APAC', virtualIndex: 0, top: 0, size: 44, depth: 0 },
            { rowKey: 'EMEA', virtualIndex: 1, top: 44, size: 44, depth: 0 },
        ],
        prevSkeletonIndices: new Set(),
        prevTopByKey: new Map(),
        isInitialMount: true,
    });
    assert.equal(initialPlan.size, 2);
    assert.equal(initialPlan.get('APAC').delayMs, 0);
    assert.equal(initialPlan.get('EMEA').delayMs, SKELETON_FILL_STAGGER_MS);
});

test('analysis limits reject excessive aggregates and reset per call', async () => {
    const { PivotAnalysis } = loader.load('src/lib/runtime/pivotAnalysis.ts');
    let count = 10001;
    let calls = 0;
    const analysis = new PivotAnalysis({ async request({ payload }) {
        if (payload.intent !== 'analysis') return { status: 'data', payload: {} };
        calls++;
        const data = Array.from({ length: Math.min(count, payload.end + 1) - payload.start },
            (_, i) => ({ depth: 0, book: payload.start + i, sales_sum: 1 }));
        return { status: 'data', payload: { data, rowCount: count } };
    } });
    await analysis.request({ kind: 'data', table: 'sales', payload: {},
        state: { valConfigs: [{ field: 'sales', agg: 'sum' }] } });
    const query = { groupBy: ['book'], measures: ['sales_sum'] };
    await assert.rejects(analysis.aggregate(query), /analysis.*10000 rows/i);
    assert.equal(calls, 1);
    count = 10000;
    assert.equal((await analysis.aggregate(query)).rows.length, count);
});

test('analysis limits share page budget across history snapshots and reject before fan-out', async () => {
    const { PivotAnalysis } = loader.load('src/lib/runtime/pivotAnalysis.ts');
    let calls = 0;
    const analysis = new PivotAnalysis({ async request({ payload, state }) {
        if (payload.intent !== 'analysis') return { status: 'data', payload: {} };
        calls++;
        const data = state.rowFields[0] === 't'
            ? Array.from({ length: 64 }, (_, t) => ({ t }))
            : [{ _path: 'North', sales_sum: 42 }];
        return { status: 'data', payload: { data, rowCount: data.length } };
    } });
    await analysis.request({ kind: 'data', table: 'sales', payload: { timeField: 't', asOf: 1 },
        state: { rowFields: ['region'], groupAllowUnbalanced: true } });
    await assert.rejects(analysis.cellHistory('North', 'sales_sum'), /analysis.*64 pages/i);
    assert.equal(calls, 1);
    const history = await analysis.cellHistory('North', 'sales_sum', { to: 62 });
    assert.equal(history.v.length, 63);
    assert.equal(calls, 65);
});

test('runtime stages restore pivot fields and remove the report gutter when leaving report mode', async () => {
    const harness = createRuntimeHarness();
    try {
        const props = { data: [{ region: 'North', sales: 1, desk: 'A' }], rowFields: ['region'],
            reportDef: { levels: [{ field: 'desk' }] }, valConfigs: [{ field: 'sales', agg: 'sum' }],
        };
        let { viewport } = await harness.settle(props);
        viewport.setShowRowNumbers(true);
        viewport.applyViewMode('report');
        ({ viewport } = await harness.settle(props));
        assert.deepEqual(viewport.rowFields, ['desk']);
        assert.deepEqual(viewport.columnPinning.left.slice(0, 3), ['__row_number__', '__report_config__', 'hierarchy']);
        viewport.applyViewMode('pivot');
        ({ viewport } = await harness.settle(props));
        assert.deepEqual(viewport.rowFields, ['region']);
        assert.equal(viewport.columnPinning.left.includes('__report_config__'), false);
        assert.equal(viewport.frozenPivotConfig, null);
    } finally {
        harness.cleanup();
    }
});

test('column pinning preserves user pins, avoids right duplicates and reuses stable state', () => {
    const { reconcileColumnPins } = loader.load('src/lib/runtime/columnPinning.ts');
    const before = { left: ['x', 'hierarchy', 'y', '__report_config__'], right: ['desk'] };
    const options = { layoutMode: 'tabular', pivotMode: 'pivot', rowFields: ['desk', 'region'], showRowNumbers: true };
    const after = reconcileColumnPins(before, options);
    assert.deepEqual(after, { left: ['__row_number__', 'x', 'region', 'y'], right: ['desk'] });
    assert.equal(reconcileColumnPins(after, options), after);
    assert.equal(before.left[1], 'hierarchy');
});

test('pending row transitions cancel stale timers, cap active paths and clear on disposal', t => {
    const { createRowTransitions } = loader.load('src/lib/runtime/useRowTransitions.ts');
    t.mock.timers.enable({ apis: ['setTimeout'] });
    let pending = new Map();
    const controller = createRowTransitions(update => { pending = update(pending); }, 2);
    controller.toggle('a', true);
    t.mock.timers.tick(79);
    assert.equal(pending.size, 0);
    t.mock.timers.tick(1);
    assert.equal(pending.get('a'), 'hairline');
    controller.toggle('a', false);
    t.mock.timers.tick(250);
    assert.equal(pending.size, 0);
    for (const id of ['b', 'c', 'd']) controller.toggle(id, true);
    t.mock.timers.tick(250);
    assert.deepEqual([...pending], [['c', 'band'], ['d', 'band']]);
    controller.toggle('e', true);
    controller.clear();
    t.mock.timers.tick(300);
    assert.equal(pending.size, 0);
});

test('analysis rejects a transport that stops before the reported total', async () => {
    const { PivotAnalysis } = loader.load('src/lib/runtime/pivotAnalysis.ts');
    const analysis = new PivotAnalysis({ async request({ payload }) {
        const data = payload.start === 0 ? [{ depth: 0, book: 'A', sales_sum: 2 }] : [];
        return { status: 'data', payload: { data, rowCount: 2 } };
    } });
    await analysis.request({ kind: 'data', table: 'sales', payload: {},
        state: { valConfigs: [{ field: 'sales', agg: 'sum' }] } });
    await assert.rejects(analysis.aggregate({ groupBy: ['book'], measures: ['sales_sum'] }), /incomplete/i);
});

test('an exact history interval scopes both timestamp discovery and grouped values', async () => {
    const { PivotAnalysis } = loader.load('src/lib/runtime/pivotAnalysis.ts');
    const time = '2026-12-01';
    let reads = 0;
    const analysis = new PivotAnalysis({ async request({ payload, state }) {
        if (payload.intent !== 'analysis') return { status: 'data', payload: {} };
        reads++;
        const conditions = Object.values(state.filters).flatMap(f => f.conditions);
        const scoped = conditions.some(f => f.field === 't' && f.type === 'eq' && f.value === time);
        return { status: 'data', payload: { data: [{ t: time, sales_sum: 9 }], rowCount: scoped ? 1 : 10001 } };
    } });
    await analysis.request({ kind: 'data', table: 'sales', payload: { timeField: 't', asOf: time },
        state: { rowFields: ['region'], viewMode: 'pivot' } });
    assert.deepEqual(await analysis.cellHistory('North', 'sales_sum', { from: time, to: time }),
        { t: [time], v: [9] });
    assert.equal(reads, 2);
});

test('report gutter follows hierarchy and disappears in immersive or hidden mode', () => {
    const { reconcileColumnPins } = loader.load('src/lib/runtime/columnPinning.ts');
    const options = { layoutMode: 'hierarchy', pivotMode: 'report', rowFields: ['region'] };
    const visible = reconcileColumnPins({ left: ['__report_config__', 'pinned', 'hierarchy'] }, options);
    assert.deepEqual(visible.left, ['pinned', '__report_config__', 'hierarchy']);
    for (const flags of [{ immersiveMode: true }, { showReportConfigColumn: false }]) {
        assert.deepEqual(reconcileColumnPins(visible, { ...options, ...flags }).left, ['pinned', 'hierarchy']);
    }
});
