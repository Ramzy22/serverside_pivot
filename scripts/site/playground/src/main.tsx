import { Component, type ChangeEvent, type ComponentProps, type DragEvent, type ReactNode, useEffect, useMemo, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { ClientPivotTransport, PivotWorkspace } from 'serverside_pivot/react';

import { cloud, gauss, random, type Row, sales, trading } from './data';
import { firstLayout, MAX_ROWS, readFile } from './files';
import red from '../../recording/red_theme.json';

type Options = Omit<ComponentProps<typeof PivotWorkspace>, 'transport'>;
interface Example { label: string; note: string; rows: () => Row[]; options: Options; live?: boolean }

/** The website's red theme, shared with the recorded demo. Losses are amber, so red never reads as a loss. */
// themeOverrides sits outside viewState: the pivot restores viewState after its first paint, which would show its default purple first.
const look = { themeOverrides: red, viewState: { sidebarOpen: innerWidth > 1000, columnSizing: { hierarchy: 210 } } };

const EXAMPLES: Record<string, Example> = {
    trading: {
        label: 'Trading and risk',
        note: '4,000 simulated positions. Twelve change every second, and the small figures show the change since you opened the page.',
        live: true,
        rows: () => trading(),
        options: {
            table: 'positions', defaultTheme: 'dark',
            rowFields: ['asset_class', 'desk', 'instrument'], colFields: ['region'],
            valConfigs: [
                { field: 'exposure', agg: 'sum', label: 'Exposure', format: 'currency' },
                { field: 'pnl', agg: 'sum', label: 'PnL', format: 'currency' },
            ],
            availableFieldList: ['asset_class', 'desk', 'instrument', 'region', 'exposure', 'pnl'],
            expanded: { Energy: true, Metals: true },
            streamingConfig: { enabled: true, transport: 'client', cadenceMs: 250, keyFields: ['id'] },
            ...look,
        },
    },
    sales: {
        label: 'Sales and margins',
        note: '20,000 simulated orders over eight quarters. Margin is a formula: ([revenue] - [cost]) / [revenue].',
        rows: () => sales(),
        options: {
            table: 'orders', defaultTheme: 'dark',
            rowFields: ['segment', 'product'], colFields: ['quarter'],
            valConfigs: [
                { field: 'revenue', agg: 'sum', label: 'Revenue', format: 'currency' },
                { field: 'cost', agg: 'sum', label: 'Cost', format: 'currency' },
                { field: 'margin', agg: 'formula', label: 'Margin', formula: '([revenue] - [cost]) / [revenue]', format: 'percent' },
            ],
            availableFieldList: ['segment', 'product', 'region', 'country', 'quarter', 'revenue', 'cost'],
            expanded: { Enterprise: true },
            ...look,
        },
    },
    cloud: {
        label: 'Cloud costs',
        note: '20,000 simulated billing lines, by provider, service and team.',
        rows: () => cloud(),
        options: {
            table: 'costs', defaultTheme: 'dark',
            rowFields: ['provider', 'service'], colFields: ['month'],
            valConfigs: [{ field: 'spend', agg: 'sum', label: 'Spend', format: 'currency' }],
            availableFieldList: ['provider', 'service', 'team', 'environment', 'month', 'spend', 'budget'],
            expanded: { Snowflake: true },
            ...look,
        },
    },
};

class Boundary extends Component<{ children: ReactNode }, { failed: boolean }> {
    state = { failed: false };
    static getDerivedStateFromError() { return { failed: true }; }
    render() {
        return this.state.failed ? <p className="pg-message" role="alert">The pivot could not start in this browser. Reload the page to try again.</p> : this.props.children;
    }
}

/** Moves the PnL of a few random positions every second, as a feed would. */
function useLiveUpdates(transport: ClientPivotTransport, rows: Row[], live: boolean) {
    useEffect(() => {
        if (!live) return;
        const next = random(99);
        const book = rows.map(row => ({ ...row }));
        const timer = setInterval(() => {
            if (document.hidden) return;
            const changed = new Set<Row>();
            for (let i = 0; i < 12; i += 1) {
                const row = book[Math.floor(next() * book.length)];
                row.pnl = Number(row.pnl) + Math.round(Number(row.exposure) * 0.012 * gauss(next));
                changed.add(row);
            }
            // The streamUpdates prop does nothing in browser mode as of 0.4.4, so the transport takes the rows itself.
            transport.applyStreamUpdates({ mode: 'update', keyFields: ['id'], rows: [...changed].map(row => ({ ...row })) });
        }, 1000);
        return () => clearInterval(timer);
    }, [transport, rows, live]);
}

function Pivot({ rows, options, live = false }: { rows: Row[]; options: Options; live?: boolean }) {
    const transport = useMemo(
        () => new ClientPivotTransport({ tableName: options.table, data: rows, clientEngine: live ? 'memory' : 'auto' }), [rows, options.table, live]);
    const baseline = useMemo(() => (live ? transport.captureBaseline('Page opened') : null), [transport, live]);
    useEffect(() => () => transport.dispose(), [transport]);
    useLiveUpdates(transport, rows, live);
    return <PivotWorkspace
        {...options}
        transport={transport}
        diffConfig={baseline ? {
            enabled: true, baselineId: baseline.snapshotId, baselineLabel: baseline.label, displayMode: 'split',
            showPnlExplain: false, // Its list of drivers does not follow live changes in browser mode as of 0.4.4.
        } : undefined}
        style={{ height: '100%', width: '100%' }}
    />;
}

function OwnFile() {
    const [state, setState] = useState<{ name: string; rows: Row[]; total: number; ms: number } | null>(null);
    const [message, setMessage] = useState('');
    const [busy, setBusy] = useState(false);
    const input = useRef<HTMLInputElement>(null);
    const open = async (file?: File) => {
        if (!file || busy) return;
        setBusy(true);
        setMessage(`Reading ${file.name}…`);
        try {
            const started = performance.now();
            const { rows, total } = await readFile(file);
            setState({ name: file.name, rows, total, ms: Math.round(performance.now() - started) });
            setMessage('');
        } catch (error) {
            setMessage(`Could not read ${file.name}. ${error instanceof Error ? error.message : ''}`);
        } finally {
            setBusy(false);
        }
    };
    const layout = useMemo(() => state && firstLayout(state.rows), [state]);
    return <>
        <div className="pg-file">
            <button type="button" className="btn red" disabled={busy} onClick={() => input.current?.click()}>{state ? 'Open another file' : 'Choose a file'}</button>
            <input ref={input} type="file" accept=".csv,.tsv,.txt,.xlsx,.xls,.parquet" hidden
                onChange={(event: ChangeEvent<HTMLInputElement>) => { void open(event.target.files?.[0]); event.target.value = ''; }} />
            <span role="status">{message || (state
                ? `${state.name}: ${state.rows.length.toLocaleString('en-US')} rows${state.total > state.rows.length ? ` (the first of ${state.total.toLocaleString('en-US')})` : ''}`
                : 'CSV, Excel or Parquet')}</span>
        </div>
        <div className="pg-stage" onDragOver={(event: DragEvent) => event.preventDefault()}
            onDrop={(event: DragEvent) => { event.preventDefault(); void open(event.dataTransfer.files[0]); }}>
            {state && layout
                ? <Pivot key={`${state.name}:${state.ms}`} rows={state.rows} options={{
                    table: 'your_file', defaultTheme: 'dark', rowFields: layout.rowFields, valConfigs: layout.valConfigs,
                    availableFieldList: layout.fields, ...look,
                }} />
                : <div className="pg-drop"><b>Drop a file here</b><span>It is read by this tab and never uploaded. The first {MAX_ROWS.toLocaleString('en-US')} rows are used.</span></div>}
        </div>
    </>;
}

function Sample({ example }: { example: Example }) {
    const rows = useMemo(() => example.rows(), [example]);
    return <div className="pg-stage"><Pivot rows={rows} options={example.options} live={example.live} /></div>;
}

/** Shows the page's picture of the pivot until the pivot itself has drawn its rows. */
function reveal(element: HTMLElement, live: HTMLElement) {
    const poster = element.querySelector('.pg-poster');
    if (!poster) return;
    const started = Date.now();
    const timer = setInterval(() => {
        const drawn = live.textContent?.includes('Grand Total') || live.querySelector('.pg-message, .pg-drop');
        if (!drawn && Date.now() - started < 20_000) return;
        clearInterval(timer);
        poster.remove();
        element.classList.add('pg-ready');
    }, 100);
}

/** data-playground names the one example or local file view to mount. */
for (const element of document.querySelectorAll<HTMLElement>('[data-playground]')) {
    const name = element.dataset.playground ?? 'trading';
    const live = document.createElement('div');
    live.className = 'pg-live';
    element.append(live);
    const single = name === 'file' ? <OwnFile /> : EXAMPLES[name] && <Sample example={EXAMPLES[name]} />;
    createRoot(live).render(<Boundary>{single}</Boundary>);
    reveal(element, live);
}
