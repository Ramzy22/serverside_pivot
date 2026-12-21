import type { PivotObject } from '../runtime/runtimeDomains';
import type { JsonObject, RuntimeCommandKind, RuntimeRequestV1 } from '../runtime/runtimeContract';
import { useCallback, useEffect, useRef } from 'react';
import { cloneSerializable } from './usePivotNormalization';
import { createRuntimeRequest } from '../runtime/runtimeContract';

/**
 * Owns the client-to-Dash runtime request envelope.
 *
 * This hook deliberately stops at prop dispatch. Response handling, payload
 * fetching, row-cache updates, and profiler response commits remain in their
 * existing owners so request transport does not become a second data model.
 */
export interface RuntimeTransportOptions {
    clientInstanceRef: React.MutableRefObject<string | null>;
    detailConfig?: PivotObject | null;
    detailMode: string;
    profilingEnabledRef: React.MutableRefObject<boolean>;
    recordProfilerRequestStart: (request: RuntimeRequestV1) => void;
    sessionIdRef: React.MutableRefObject<string | null>;
    setProps: (props: Record<string, unknown>) => void;
    tableName?: string | null;
    treeConfig?: PivotObject | null;
    viewMode: string;
}

export function useRuntimeTransport({
    clientInstanceRef,
    detailConfig,
    detailMode,
    profilingEnabledRef,
    recordProfilerRequestStart,
    sessionIdRef,
    setProps,
    tableName,
    treeConfig,
    viewMode,
}: RuntimeTransportOptions) {
    const normalizeOutgoingRuntimeRequest = useCallback((runtimeRequest: Record<string, unknown> | RuntimeRequestV1 | undefined) => {
        if (!runtimeRequest || typeof runtimeRequest !== 'object') return null;

        const payload = runtimeRequest.payload && typeof runtimeRequest.payload === 'object'
            ? runtimeRequest.payload
            : runtimeRequest;
        return createRuntimeRequest({
            ...runtimeRequest,
            payload: cloneSerializable(payload, payload),
        }, {
            tableName,
            sessionId: sessionIdRef.current,
            clientInstance: clientInstanceRef.current,
            viewMode,
            detailMode,
            // Config objects come from the serializable Dash prop boundary.
            treeConfig: treeConfig as JsonObject | null | undefined,
            detailConfig: detailConfig as JsonObject | null | undefined,
            profile: profilingEnabledRef.current,
        });
    }, [clientInstanceRef, detailConfig, detailMode, profilingEnabledRef, sessionIdRef, tableName, treeConfig, viewMode]);

    const dispatchSetProps = useCallback((nextProps: Record<string, unknown> & { runtimeRequest?: Record<string, unknown> | RuntimeRequestV1 }) => {
        if (typeof setProps !== 'function') return;
        if (!nextProps || typeof nextProps !== 'object') {
            setProps(nextProps);
            return;
        }

        const runtimeRequest = normalizeOutgoingRuntimeRequest(nextProps.runtimeRequest);
        if (runtimeRequest) {
            if (typeof recordProfilerRequestStart === 'function') {
                recordProfilerRequestStart(runtimeRequest);
            }
            setProps({ ...nextProps, runtimeRequest });
            return;
        }
        setProps(nextProps);
    }, [normalizeOutgoingRuntimeRequest, recordProfilerRequestStart, setProps]);

    const setPropsRef = useRef(dispatchSetProps);
    useEffect(() => {
        setPropsRef.current = dispatchSetProps;
    }, [dispatchSetProps]);

    const emitRuntimeRequest = useCallback((kind: RuntimeCommandKind, payload: object) => {
        if (!setPropsRef.current || !payload || typeof payload !== 'object') return;

        const runtimeRequest = normalizeOutgoingRuntimeRequest({ kind, payload });
        if (!runtimeRequest) return;
        setPropsRef.current({
            runtimeRequest,
        });
    }, [normalizeOutgoingRuntimeRequest]);

    return {
        dispatchSetProps,
        emitRuntimeRequest,
        normalizeOutgoingRuntimeRequest,
        setPropsRef,
    };
}
