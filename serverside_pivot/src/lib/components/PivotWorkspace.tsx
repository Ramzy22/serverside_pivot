import React, { useCallback, useEffect, useRef, useState } from 'react';

import { PivotRuntimeRoot } from '../runtime/PivotRuntimeRoot';
import { useResponseQueue } from '../runtime/responseQueue';
import {
    createRuntimeRequest,
    isRuntimeRequestV1,
    type RuntimeRequestV1,
    type RuntimeResponseV1,
} from '../runtime/runtimeContract';
import type { PivotTransport } from '../runtime/httpTransport';
import { ClientPivotTransport, resolveExecutionMode } from '../runtime/client/index';
import type { PivotRuntimeProps } from '../runtime/runtimeDomains';
import { PivotAnalysis } from '../runtime/pivotAnalysis';
import type { PivotApi, PivotMeasureRenderer, PivotRowEvents, PivotRowExpansionDefaults, PivotRowPresentationOptions, PivotSidePanelOptions } from '../runtime/pivotRowNodes';

/**
 * Framework-neutral React API. A host supplies the V1 transport; it never has
 * to emulate Dash's callback graph or serialize row blocks through its state.
 */
export interface PivotWorkspaceProps extends Omit<
    PivotRuntimeProps,
    'setProps' | 'runtimeRequest' | 'runtimeResponse'
>, PivotRowEvents, PivotRowExpansionDefaults, PivotRowPresentationOptions, PivotSidePanelOptions {
    readonly transport?: PivotTransport;
    readonly onStateChange?: (state: Readonly<Partial<PivotRuntimeProps>>) => void;
}

// These are the controlled configuration values that are both meaningful to a
// host application and safe to send over a host state channel.  In particular,
// pane dimensions are intentionally absent: they change continuously while a
// user drags a resize handle and must remain local to the browser.
const DURABLE_HOST_STATE_KEYS = new Set<keyof PivotRuntimeProps>([
    'rowFields',
    'colFields',
    'valConfigs',
    'filters',
    'sorting',
    'expanded',
    'immersiveMode',
    'showRowTotals',
    'showColTotals',
    'showSubtotals',
    'showGrandTotal',
    'viewMode',
    'detailMode',
    'treeConfig',
    'detailConfig',
    'columnPinning',
    'rowPinning',
    'columnVisibility',
    'columnOrder',
    'columnSizing',
    'decimalPlaces',
    'defaultValueFormat',
    'numberGroupSeparator',
    'customDimensions',
    'measureAxis',
    'reportDef',
    'savedReports',
    'activeReportId',
]);

const selectDurableHostState = (
    nextProps: Partial<PivotRuntimeProps>,
): Partial<PivotRuntimeProps> => Object.fromEntries(
    Object.entries(nextProps).filter(([key]) => (
        DURABLE_HOST_STATE_KEYS.has(key as keyof PivotRuntimeProps)
    )),
) as Partial<PivotRuntimeProps>;

const runtimeError = (request: RuntimeRequestV1, error: unknown): RuntimeResponseV1 => ({
    schemaVersion: 1,
    kind: request.kind,
    status: 'error',
    requestId: request.requestId,
    table: request.table,
    clientInstance: request.clientInstance,
    stateEpoch: request.stateEpoch,
    windowSeq: request.windowSeq,
    payload: {},
    message: error instanceof Error ? error.message : 'Runtime request failed.',
});

const runtimeDebug = (event: string, detail: Record<string, unknown>): void => {
    if (typeof window === 'undefined') return;
    const debugWindow = window as Window & { __PIVOT_DEBUG__?: boolean };
    if (debugWindow.__PIVOT_DEBUG__ !== true) return;
    // This is intentionally concise: it lets host applications diagnose the
    // direct transport without dumping row payloads into the browser console.
    console.info(`[serverside-pivot] ${event}`, detail);
};

/**
 * Render the pivot workspace in a normal React application.
 *
 * `PivotRuntimeRoot` remains the shared presentation/runtime implementation
 * during the migration, but its Dash-shaped `setProps` boundary is fulfilled
 * locally and runtime requests travel only through `transport`.
 */
export const PivotWorkspace = React.forwardRef<PivotApi, PivotWorkspaceProps>(function PivotWorkspace({
    transport, onStateChange, onCellClicked, onRowClicked, onSelectionChanged, onRowGroupOpened,
    selectedRowIds, isGroupOpenByDefault, groupDefaultExpanded, hierarchyInnerRenderer, headerRenderer,
    getRowClass, getRowAttributes, getCellClass, sidePanels, openSidePanel, sidePanelResponsive, detailRenderer,
    timeField, asOf, datasetParameters, includeSourceRows = false, valConfigs, ...workspaceProps
}, apiRef) {
    const selectOnClick = Boolean(apiRef || onCellClicked || onRowClicked || onSelectionChanged || onRowGroupOpened || selectedRowIds || sidePanels?.length || detailRenderer);
    const { measures, cellRenderers } = React.useMemo(() => {
        if (!valConfigs?.some(config => typeof config.cellRenderer === 'function')) return { measures: valConfigs };
        const cellRenderers = new Map<string, PivotMeasureRenderer>();
        const measures = valConfigs.map(({ cellRenderer, ...config }) => {
            if (typeof cellRenderer === 'function') {
                const measureId = config.alias || config.id || (config.agg === 'formula' ? config.field : `${config.field}_${config.agg}`);
                cellRenderers.set(String(measureId), cellRenderer);
            }
            return config;
        });
        return { measures, cellRenderers };
    }, [valConfigs]);
    const initialProps = { ...workspaceProps, valConfigs: measures, timeField, asOf, datasetParameters, includeSourceRows };
    const [runtimeProps, setRuntimeProps] = useState<PivotRuntimeProps>(() => initialProps);
    // Every response is delivered in order; a single slot lost responses batched in one tick.
    const [queuedResponse, enqueueResponse] = useResponseQueue<PivotRuntimeProps['runtimeResponse']>();
    const clientTransportRef = useRef<ClientPivotTransport | null>(null);
    const resolvedMode = resolveExecutionMode(runtimeProps, {
        hasExternalServerTransport: Boolean(transport),
        performanceConfig: runtimeProps.performanceConfig as Record<string, unknown> | null | undefined,
    });
    const isPassedClientTransport = transport instanceof ClientPivotTransport
        || Boolean(transport && typeof (transport as { setData?: unknown }).setData === 'function');
    const useClientTransport = !transport || (!isPassedClientTransport && resolvedMode === 'client');
    const warnedExternalTransportRef = useRef(false);
    useEffect(() => {
        if (transport && !isPassedClientTransport && useClientTransport && !warnedExternalTransportRef.current) {
            warnedExternalTransportRef.current = true;
            console.warn(
                '[serverside-pivot] PivotWorkspace is running in client execution mode; ignoring the provided non-ClientPivotTransport `transport` and using internal ClientPivotTransport. Set `serverSide={true}` or `performanceConfig={{ executionMode: "server" }}` to use your external transport, or pass a `ClientPivotTransport` instance.'
            );
        }
    }, [transport, isPassedClientTransport, useClientTransport]);
    const duckdbBundleUrl = (runtimeProps.duckdbBundleUrl as string | undefined)
        || (runtimeProps.performanceConfig && typeof runtimeProps.performanceConfig === 'object'
            ? (runtimeProps.performanceConfig as { duckdbBundleUrl?: string }).duckdbBundleUrl
            : undefined);
    if (useClientTransport && !clientTransportRef.current) {
        clientTransportRef.current = new ClientPivotTransport({
            ...(runtimeProps.performanceConfig && typeof runtimeProps.performanceConfig === 'object' ? runtimeProps.performanceConfig : {}),
            ...(duckdbBundleUrl ? { duckdbBundleUrl } : {}),
            data: Array.isArray(runtimeProps.data) ? runtimeProps.data as Array<Record<string, unknown>> : [],
            tableName: runtimeProps.table || 'client_data',
        });
    }
    useEffect(() => () => {
        // Release DuckDB-Wasm (worker, database) of the internally created client transport.
        if (clientTransportRef.current) clientTransportRef.current.dispose();
    }, []);
    const activeTransport = (useClientTransport && clientTransportRef.current)
        ? clientTransportRef.current
        : (transport as PivotTransport);
    const analysis = React.useMemo(() => new PivotAnalysis(activeTransport), [activeTransport]);
    useEffect(() => {
        if (Array.isArray(runtimeProps.data) && typeof (activeTransport as { setData?: unknown }).setData === 'function') {
            const clientTransport = activeTransport as ClientPivotTransport & { getData?: () => unknown };
            if (typeof clientTransport.getData === 'function' && clientTransport.getData() === runtimeProps.data) {
                return;
            }
            clientTransport.setData(runtimeProps.data as Array<Record<string, unknown>>);
        }
    }, [activeTransport, runtimeProps.data]);
    useEffect(() => {
        if (duckdbBundleUrl && typeof (activeTransport as { updateConfig?: unknown }).updateConfig === 'function') {
            (activeTransport as ClientPivotTransport).updateConfig({ duckdbBundleUrl });
        }
    }, [activeTransport, duckdbBundleUrl]);
    const analysisRef = useRef(analysis);
    const mountedRef = useRef(true);
    const pendingRequestsRef = useRef(new Set<AbortController>());
    // Track external controlled props without running JSON.stringify(initialProps) on every internal render.
    const previousExternalPropsRef = useRef<{ snapshot: PivotRuntimeProps; signature: string } | null>(null);

    useEffect(() => {
        if (!previousExternalPropsRef.current) {
            previousExternalPropsRef.current = {
                snapshot: initialProps,
                signature: JSON.stringify(initialProps),
            };
            return;
        }
        const prevSnapshot = previousExternalPropsRef.current.snapshot;
        const keysA = Object.keys(prevSnapshot);
        const keysB = Object.keys(initialProps);
        const prevRec = prevSnapshot as unknown as Record<string, unknown>;
        const nextRec = initialProps as unknown as Record<string, unknown>;
        const shallowEqual = keysA.length === keysB.length
            && keysB.every(key => Object.is(prevRec[key], nextRec[key]));
        if (shallowEqual) return;
        const nextSignature = JSON.stringify(initialProps);
        const signatureChanged = nextSignature !== previousExternalPropsRef.current.signature
            || prevSnapshot.rowHeaderLabel !== initialProps.rowHeaderLabel;
        previousExternalPropsRef.current = { snapshot: initialProps, signature: nextSignature };
        if (!signatureChanged) return;
        setRuntimeProps(previous => ({ ...previous, ...initialProps }));
    }); // eslint-disable-line react-hooks/exhaustive-deps

    useEffect(() => {
        analysisRef.current = analysis;
    }, [analysis]);

    useEffect(() => {
        mountedRef.current = true;
        return () => {
            mountedRef.current = false;
            // The host owns transport; cancel only work dispatched by this consumer.
            pendingRequestsRef.current.forEach(controller => controller.abort());
            pendingRequestsRef.current.clear();
        };
    }, []);

    const dispatch = useCallback((candidate: unknown) => {
        const request = isRuntimeRequestV1(candidate)
            ? candidate
            : createRuntimeRequest(
                (candidate && typeof candidate === 'object' ? candidate : {}) as Record<string, unknown>,
                { tableName: runtimeProps.table },
            );
        runtimeDebug('runtime request', {
            requestId: request.requestId,
            kind: request.kind,
            table: request.table,
            intent: request.payload.intent,
            start: request.payload.start,
            end: request.payload.end,
            rowFields: request.state?.rowFields,
            colFields: request.state?.colFields,
            measureCount: request.state?.valConfigs?.length,
        });
        const controller = new AbortController();
        pendingRequestsRef.current.add(controller);
        analysisRef.current.request(request, { signal: controller.signal }).then(response => {
            if (controller.signal.aborted) return;
            if (!mountedRef.current) return;
            runtimeDebug('runtime response', {
                requestId: response.requestId,
                kind: response.kind,
                status: response.status,
                rowCount: response.payload.rowCount,
                rows: Array.isArray(response.payload.data) ? response.payload.data.length : 0,
                columns: Array.isArray(response.payload.columns) ? response.payload.columns.length : 0,
                message: response.message,
            });
            enqueueResponse(response);
        }).catch(error => {
            // A superseded viewport request is expected and must not replace a
            // fresher response with an error state.
            if (controller.signal.aborted) return;
            if (error && typeof error === 'object' && (error as { name?: string }).name === 'AbortError') return;
            if (!mountedRef.current) return;
            runtimeDebug('runtime error', {
                requestId: request.requestId,
                kind: request.kind,
                message: error instanceof Error ? error.message : String(error),
            });
            enqueueResponse(runtimeError(request, error));
        }).finally(() => {
            pendingRequestsRef.current.delete(controller);
        });
    }, [runtimeProps.table]);

    const publish = useCallback((nextProps: Partial<PivotRuntimeProps>) => {
        setRuntimeProps(previous => ({ ...previous, ...nextProps }));
        // Viewport traffic must stay inside the direct HTTP transport. Hosts
        // with rerun semantics (notably Streamlit) only receive durable
        // configuration changes. Resize/layout telemetry never crosses this
        // boundary. Invoke the callback outside React's state updater: render
        // scheduling may replay an updater in development, while host
        // notifications must be once.
        const durableState = selectDurableHostState(nextProps);
        if (onStateChange && Object.keys(durableState).length > 0) {
            onStateChange(durableState);
        }
        if (nextProps.runtimeRequest) dispatch(nextProps.runtimeRequest);
    }, [dispatch, onStateChange]);

    return (
        <PivotRuntimeRoot
            {...runtimeProps}
            runtimeResponse={queuedResponse ?? runtimeProps.runtimeResponse}
            setProps={publish}
            payloadTransport={activeTransport}
            analysis={analysis}
            apiRef={apiRef}
            rowEvents={selectOnClick || isGroupOpenByDefault || groupDefaultExpanded || hierarchyInnerRenderer
                || headerRenderer || getRowClass || getRowAttributes || getCellClass || cellRenderers || timeField
                ? { onCellClicked, onRowClicked, onSelectionChanged, onRowGroupOpened, selectedRowIds,
                    selectOnClick, isGroupOpenByDefault, groupDefaultExpanded, hierarchyInnerRenderer, headerRenderer,
                    getRowClass, getRowAttributes, getCellClass, cellRenderers, sidePanels, openSidePanel, sidePanelResponsive, detailRenderer, analysis }
                : undefined}
        />
    );
});
