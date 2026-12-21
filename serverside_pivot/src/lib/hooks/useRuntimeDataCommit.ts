import type { InteropValue } from './interop';
import { useCallback } from 'react';
import { coerceTransportNumber, normalizeRuntimeDataEnvelope } from './usePivotNormalization';

/**
 * Owns freshness checks and atomic state commits for complete runtime-data
 * envelopes. Viewport-cache and request scheduling remain with their existing
 * server-side owners.
 */
export interface RuntimeDataCommitOptions {
    clientInstanceRef: React.MutableRefObject<string | null>;
    stateEpochRef: React.MutableRefObject<number>;
    latestDataVersionRef: React.MutableRefObject<number>;
    requestVersionRef?: React.MutableRefObject<number> | null;
    pendingDataProfilerCommitRef: React.MutableRefObject<InteropValue>;
    finalizeTransactionHistoryResponse: InteropValue;
    hydrateVisibleEditOverlay: InteropValue;
    reconcileOptimisticCellValuesWithPayload: InteropValue;
    setFormulaErrors: (...args: InteropValue[]) => InteropValue;
    setTransportDataState: (...args: InteropValue[]) => InteropValue;
    layoutRevisionRef: React.MutableRefObject<InteropValue>;
    layoutAcknowledgedManifestRef: React.MutableRefObject<string | null>;
    pivotLayoutOrderRef: React.MutableRefObject<readonly string[]>;
    latestLayoutSentManifestRef: React.MutableRefObject<readonly string[] | null>;
}

export function useRuntimeDataCommit({
    clientInstanceRef,
    stateEpochRef,
    latestDataVersionRef,
    requestVersionRef = null,
    pendingDataProfilerCommitRef,
    finalizeTransactionHistoryResponse,
    hydrateVisibleEditOverlay,
    reconcileOptimisticCellValuesWithPayload,
    setFormulaErrors,
    setTransportDataState,
    layoutRevisionRef,
    layoutAcknowledgedManifestRef,
    pivotLayoutOrderRef,
    latestLayoutSentManifestRef,
}: RuntimeDataCommitOptions) {
    const runtimePayloadCommitIsCurrent = useCallback((response: InteropValue, payload: InteropValue, resolvedPayload: InteropValue | null = null) => {
        const payloadRef = payload && payload.payloadRef && typeof payload.payloadRef === 'object'
            ? payload.payloadRef
            : {};

        // A current envelope cannot make a retained response from a different
        // client, request, or query current. Check each declared identity.
        let requestId: string | undefined;
        let windowSeq: number | null = null;
        for (const part of [response, payloadRef, payload, resolvedPayload]) {
            if (!part || typeof part !== 'object') continue;
            const id = part.requestId ?? part.request_id;
            if (id != null && id !== '') {
                if (requestId !== undefined && String(id) !== requestId) return false;
                requestId = String(id);
            }
            const client = part.clientInstance ?? part.client_instance;
            if (client && String(client) !== String(clientInstanceRef.current)) return false;
            const epoch = coerceTransportNumber(part.stateEpoch ?? part.state_epoch);
            if (epoch !== null && epoch !== stateEpochRef.current) return false;
            if (response?.kind !== 'data') continue;
            const seq = coerceTransportNumber(part.windowSeq ?? part.window_seq);
            if (seq === null) continue;
            if (windowSeq !== null && seq !== windowSeq) return false;
            windowSeq = seq;
        }
        if (response?.kind === 'data' && requestVersionRef) {
            const version = windowSeq ?? coerceTransportNumber(payload?.version);
            if (version !== null && version < requestVersionRef.current) return false;
        }

        const committedPayload = resolvedPayload && typeof resolvedPayload === 'object' ? resolvedPayload : payload;
        const committedVersion = coerceTransportNumber(
            committedPayload && committedPayload.dataVersion !== undefined
                ? committedPayload.dataVersion
                : payloadRef.dataVersion,
            null
        );
        if (committedVersion !== null && Number.isFinite(committedVersion) && committedVersion < latestDataVersionRef.current) {
            return false;
        }
        const layoutRevision = committedPayload?.layoutRevision;
        const schemaRevision = committedPayload?.colSchema?.layoutRevision;
        if (layoutRevision && schemaRevision && layoutRevision !== schemaRevision) return false;
        if (layoutRevision) {
            if (latestLayoutSentManifestRef.current
                && latestLayoutSentManifestRef.current !== pivotLayoutOrderRef.current) return false;
            const acknowledgedManifest = layoutAcknowledgedManifestRef.current;
            // A changed saved order needs a new revision. A worker cache miss
            // can legitimately return the old revision for the same manifest.
            if (layoutRevision === layoutRevisionRef.current
                && acknowledgedManifest !== '__layout_retry__'
                && acknowledgedManifest !== pivotLayoutOrderRef.current.join('\u001f')) return false;
        }

        return true;
    }, [clientInstanceRef, latestDataVersionRef, requestVersionRef, stateEpochRef,
        layoutRevisionRef, layoutAcknowledgedManifestRef, pivotLayoutOrderRef,
        latestLayoutSentManifestRef]);

    const commitRuntimeDataPayload = useCallback((response: InteropValue, payload: InteropValue, clientProfile: InteropValue | null = null) => {
        finalizeTransactionHistoryResponse(response, payload);
        hydrateVisibleEditOverlay(payload.editOverlay);
        reconcileOptimisticCellValuesWithPayload(payload);
        pendingDataProfilerCommitRef.current = {
            requestId: response.requestId || null,
            dataVersion: coerceTransportNumber(payload.dataVersion, null),
            rowCount: coerceTransportNumber(payload.rowCount, null),
            stateQueuedAt: Date.now(),
            clientProfile: clientProfile && typeof clientProfile === 'object' ? clientProfile : null,
        };
        if (payload.formulaErrors && typeof payload.formulaErrors === 'object') {
            setFormulaErrors(payload.formulaErrors);
        } else if (payload.formulaErrors === null) {
            setFormulaErrors({});
        }
        if (typeof payload.layoutRevision === 'string' && payload.layoutRevision
            && latestLayoutSentManifestRef.current === pivotLayoutOrderRef.current) {
            layoutRevisionRef.current = payload.layoutRevision;
            layoutAcknowledgedManifestRef.current = pivotLayoutOrderRef.current.join('\u001f');
        }
        setTransportDataState((previousState: InteropValue) => normalizeRuntimeDataEnvelope({
            ...payload,
            stateEpoch: response && response.stateEpoch !== undefined
                ? response.stateEpoch
                : (response && response.state_epoch !== undefined ? response.state_epoch : payload.stateEpoch),
            windowSeq: response && response.windowSeq !== undefined
                ? response.windowSeq
                : (response && response.window_seq !== undefined ? response.window_seq : payload.windowSeq),
        }, previousState));
    }, [
        finalizeTransactionHistoryResponse,
        hydrateVisibleEditOverlay,
        pendingDataProfilerCommitRef,
        reconcileOptimisticCellValuesWithPayload,
        setFormulaErrors,
        setTransportDataState,
        layoutRevisionRef,
        layoutAcknowledgedManifestRef,
        pivotLayoutOrderRef,
        latestLayoutSentManifestRef,
    ]);

    return {
        commitRuntimeDataPayload,
        runtimePayloadCommitIsCurrent,
    };
}
