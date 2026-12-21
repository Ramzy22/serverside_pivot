import type { PivotRuntimeRow } from '../../runtime/runtimeDomains';
import type { RowCacheOptions } from '../useRowCache';

export interface PendingStructuralRequest {
    version: number;
    startDataVersion: number;
}

export interface RowWindow {
    firstRow: number;
    lastRow: number;
    blocksNeeded?: number[];
    colStart?: number | null;
    colEnd?: number | null;
}

export interface QueuedViewport extends RowWindow {
    overrideColStart: number | null;
    overrideColEnd: number | null;
    blocksNeeded: number[];
    stateEpoch: number;
    abortGeneration: number;
    enqueuedAt: number;
    updatedAt: number;
}

export interface InflightViewport {
    requestId: string;
    start: number;
    end: number;
    colStart: number | null;
    colEnd: number | null;
    version: number;
    timestamp: number;
    abortGeneration: number;
    stateEpoch: number;
}

export interface ViewportRequestMetrics extends Omit<InflightViewport, 'start' | 'end' | 'timestamp'> {
    reqStart: number;
    reqEnd: number;
    hasColumnWindow: boolean;
    columnRangeChanged: boolean;
    columnDeltaCount: number;
    visibleColumnCount: number;
    requestedColumnCount: number;
    prefetchColumnCount: number;
    queuedAt: number;
    emittedAt: number;
    silent: boolean;
}

export type ResolvedRowOptions = Required<ServerSideRowModelOptions>;

export interface ServerSideRowModelOptions {
    parentRef: React.RefObject<HTMLElement>;
    serverSide: boolean;
    rowCount: number;
    rowHeight: number;
    data: PivotRuntimeRow[];
    dataOffset?: number;
    dataVersion?: number;
    dataStateEpoch?: number | null;
    setProps: (props: Record<string, unknown>) => void;
    blockSize?: number;
    maxBlocksInCache?: number;
    blockLoadDebounceMs?: number | null;
    rowOverscan?: number | null;
    prefetchColumns?: number | null;
    estimateRowHeight: (index: number) => number;
    keyMapper: ((row: PivotRuntimeRow) => string) | null;
    cacheKey: string | null;
    excludeGrandTotal?: boolean;
    immersiveMode?: boolean;
    stateEpoch?: number;
    sessionId?: string;
    clientInstance?: string;
    tableName?: string | null;
    abortGeneration?: number;
    structuralInFlight?: boolean;
    stateEpochRef?: React.MutableRefObject<number> | null;
    structuralPendingVersionRef?: React.MutableRefObject<PendingStructuralRequest | null> | null;
    pendingExpansionRef?: React.MutableRefObject<unknown> | null;
    requestVersionRef?: React.MutableRefObject<number> | null;
    colStart?: number | null;
    colEnd?: number | null;
    responseColStart?: number | null;
    responseColEnd?: number | null;
    needsColSchema?: boolean;
    columnRangeUrgencyToken?: number;
    onViewportRequest?: ((metrics: ViewportRequestMetrics) => void) | null;
    layoutMode?: string;
    showSubtotals?: boolean;
    layoutRequestFields?: Record<string, unknown> | ((full: boolean, viewport: boolean) => Record<string, unknown>) | null;
    rowOverlayRef?: RowCacheOptions['rowOverlayRef'];
}
