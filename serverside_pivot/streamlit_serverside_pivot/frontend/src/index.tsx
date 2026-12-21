import type { FrontendRenderer, FrontendState } from '@streamlit/component-v2-lib';
import { createRoot, type Root } from 'react-dom/client';
import { createElement } from 'react';

import {
    HttpPivotTransport,
    LatestViewportScheduler,
    PivotWorkspace,
    type PivotWorkspaceProps,
} from '@pivot/react';

// Streamlit serves this module from `<server base>/_stcore/...`, so its own URL
// is the one reliable source for the base: the page URL varies with multipage
// apps, and hosting proxies such as Community Cloud add a path prefix.
const STREAMLIT_SCHEME = 'streamlit:';
const moduleUrl: string = import.meta.url;

const resolveEndpoint = (endpoint: string): string => (
    endpoint.startsWith(STREAMLIT_SCHEME)
        ? moduleUrl.split('/_stcore/')[0] + endpoint.slice(STREAMLIT_SCHEME.length)
        : endpoint
);

interface StreamlitPivotState extends FrontendState {
    view_state: Record<string, unknown>;
}

interface StreamlitPivotData {
    runtimeEndpoint: string;
    transportHeaders?: Record<string, string>;
    // State output is opt-in because setStateValue is a Streamlit rerun
    // boundary. Rendering, scrolling, and resizing always stay client-side.
    viewStateEnabled?: boolean;
    configuration: Omit<PivotWorkspaceProps, 'transport' | 'onStateChange'>;
}

interface MountedWorkspace {
    root: Root;
    transport: LatestViewportScheduler;
    transportKey: string;
}

// Live updates go to the same API, with the same access header, as every
// other request of the pivot.
const withLiveUpdates = (data: StreamlitPivotData): StreamlitPivotData['configuration'] => {
    const { configuration } = data;
    const streaming = configuration.streamingConfig;
    if (!streaming?.enabled) return configuration;
    const endpoint = resolveEndpoint(data.runtimeEndpoint);
    return {
        ...configuration,
        streamingConfig: {
            transport: 'sse',
            subscriptionEndpoint: `${endpoint}/subscription`,
            streamEndpoint: `${endpoint}/stream`,
            ...streaming,
            headers: { ...data.transportHeaders, ...streaming.headers },
        },
    };
};

const mounted = new WeakMap<HTMLElement | ShadowRoot, MountedWorkspace>();

const transportFor = (
    parentElement: HTMLElement | ShadowRoot,
    data: StreamlitPivotData,
    existing?: MountedWorkspace,
): MountedWorkspace => {
    const transportKey = JSON.stringify([data.runtimeEndpoint, data.transportHeaders || {}]);
    if (existing && existing.transportKey === transportKey) return existing;
    const root = existing?.root || createRoot(parentElement);
    return {
        root,
        transport: new LatestViewportScheduler(new HttpPivotTransport({
            endpoint: resolveEndpoint(data.runtimeEndpoint),
            headers: data.transportHeaders,
        })),
        transportKey,
    };
};

const render: FrontendRenderer<StreamlitPivotState, StreamlitPivotData> = (args) => {
    const { parentElement, data, setStateValue } = args;
    const entry = transportFor(parentElement, data, mounted.get(parentElement));
    // If endpoint/header configuration changed, retain the React root but
    // replace only the direct transport. No request is routed via Streamlit.
    if (!mounted.has(parentElement)) mounted.set(parentElement, entry);
    else if (mounted.get(parentElement) !== entry) {
        mounted.set(parentElement, entry);
    }
    entry.root.render(createElement(PivotWorkspace, {
        ...withLiveUpdates(data),
        transport: entry.transport,
        onStateChange: data.viewStateEnabled
            ? (viewState) => setStateValue('view_state', viewState)
            : undefined,
    }));
    return () => {
        const current = mounted.get(parentElement);
        if (current) {
            current.root.unmount();
            mounted.delete(parentElement);
        }
    };
};

export default render;
