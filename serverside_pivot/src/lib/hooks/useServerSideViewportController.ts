import type { PendingStructuralRequest } from './rowModel/options';
import type { PivotRuntimeRow } from '../runtime/runtimeDomains';
import type { HorizontalScrollMetrics } from './useColumnVirtualizer';
import type * as transport from './normalization/transport';
import type { InteropValue } from './interop';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { estimateUrgentHorizontalColumnRange } from '../utils/horizontalViewport';
import { deliveredSchemaWindow } from './usePivotNormalization';

const DEFAULT_VISIBLE_RANGE = { start: 0, end: 0 };

type VisibleRange = typeof DEFAULT_VISIBLE_RANGE;

const rangesEqual = (left: VisibleRange, right: VisibleRange) =>
    left?.start === right?.start && left?.end === right?.end;

const normalizeVisibleRange = (value: VisibleRange) => {
    if (!value || typeof value !== 'object') return DEFAULT_VISIBLE_RANGE;

    const start = Number(value.start);
    const end = Number(value.end);
    if (!Number.isFinite(start) || !Number.isFinite(end)) return DEFAULT_VISIBLE_RANGE;

    const safeStart = Math.max(0, Math.floor(start));
    const safeEnd = Math.max(safeStart, Math.floor(end));
    return { start: safeStart, end: safeEnd };
};

export interface ServerSideViewportControllerOptions {
    serverSide: boolean;
    effectiveRowCount: number;
    responseColumns: InteropValue[];
    responseColSchema?: InteropValue;
    dataVersion: number;
    stateEpoch: number;
    structuralInFlight: boolean;
    structuralPendingVersionRef: React.MutableRefObject<PendingStructuralRequest | null>;
    filteredData: PivotRuntimeRow[];
    rowFields: string[];
    colFields: string[];
    schemaFallbackWidth?: number;
    requestVersionRef: React.MutableRefObject<number>;
    latestDataVersionRef: React.MutableRefObject<number>;
    requestUrgentColumnViewportRef?: React.MutableRefObject<((start: number, end: number) => void) | null> | null;
    coerceTransportNumber: typeof transport.coerceTransportNumber;
    mergeSparseColSchema: typeof transport.mergeSparseColSchema;
    isSparseSchemaRangeLoaded: typeof transport.isSparseSchemaRangeLoaded;
    performanceConfig?: InteropValue;
}

export const useServerSideViewportController = ({
    serverSide,
    effectiveRowCount,
    responseColumns,
    responseColSchema = null,
    dataVersion,
    stateEpoch,
    structuralInFlight,
    structuralPendingVersionRef,
    filteredData,
    rowFields,
    colFields,
    schemaFallbackWidth = 140,
    requestVersionRef,
    latestDataVersionRef,
    requestUrgentColumnViewportRef = null,
    coerceTransportNumber,
    mergeSparseColSchema,
    isSparseSchemaRangeLoaded,
    performanceConfig = null,
}: ServerSideViewportControllerOptions) => {
    const latestRequestedViewportRef = useRef<(VisibleRange & { count: number }) | null>(null);
    const latestRequestedColumnWindowRef = useRef<{ start: number | null; end: number | null }>({ start: null, end: null });
    const [visibleColRange, setVisibleColRange] = useState(DEFAULT_VISIBLE_RANGE);
    const visibleColRangeRef = useRef(DEFAULT_VISIBLE_RANGE);
    const colRequestStartRef = useRef<number | null>(null);
    const colRequestEndRef = useRef<number | null>(null);
    const needsColSchemaRef = useRef(true);
    const pendingRequestVersionsRef = useRef(new Set<number>());
    const visiblePendingRequestVersionsRef = useRef(new Set<number>());
    const pendingHorizontalRequestVersionsRef = useRef(new Set<number>());
    const loadingDelayTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
    const [cachedColSchema, setCachedColSchema] = useState<InteropValue>(null);
    const colSchemaEpochRef = useRef(-1);
    const [pendingHorizontalColumnCount, setPendingHorizontalColumnCount] = useState(0);
    const [isHorizontalColumnRequestPending, setIsHorizontalColumnRequestPending] = useState(false);
    const [isRequestPending, setIsRequestPending] = useState(false);
    const [columnRangeUrgencyToken, setColumnRangeUrgencyToken] = useState(0);
    const lastObservedHorizontalScrollLeftRef = useRef(0);
    const lastFastHorizontalRangeRef = useRef({ start: -1, end: -1, dispatchedAt: 0 });
    const deferredHorizontalMetricsRef = useRef<HorizontalScrollMetrics | null>(null);
    const structuralInFlightRef = useRef(Boolean(structuralInFlight));
    structuralInFlightRef.current = Boolean(structuralInFlight);

    const updateVisibleColRange = useCallback((updater: React.SetStateAction<VisibleRange>) => {
        setVisibleColRange((previousRange) => {
            const nextRange = normalizeVisibleRange(
                typeof updater === 'function' ? updater(previousRange) : updater
            );
            if (rangesEqual(previousRange, nextRange)) return previousRange;
            visibleColRangeRef.current = nextRange;
            return nextRange;
        });
    }, []);

    useEffect(() => {
        visibleColRangeRef.current = visibleColRange;
    }, [visibleColRange]);

    const responseSchema = useMemo(() => {
        if (responseColSchema && typeof responseColSchema === 'object') {
            return responseColSchema;
        }
        if (!Array.isArray(responseColumns)) {
            return null;
        }

        const schemaEntry = responseColumns.find((column) => (
            column
            && typeof column === 'object'
            && column.id === '__col_schema'
            && column.col_schema
            && typeof column.col_schema === 'object'
        ));
        return schemaEntry ? schemaEntry.col_schema : null;
    }, [responseColSchema, responseColumns]);

    const responseSchemaWindow = useMemo(() => {
        if (!serverSide || !responseSchema) {
            return { start: null, end: null };
        }
        // Appended pinned columns are not part of the delivered window.
        return deliveredSchemaWindow(responseSchema.columns);
    }, [responseSchema, serverSide]);

    const markRequestPending = useCallback((requestMeta: Record<string, InteropValue>) => {
        const normalizedMeta = requestMeta && typeof requestMeta === 'object'
            ? requestMeta
            : { version: requestMeta };
        const reqStart = coerceTransportNumber(normalizedMeta.reqStart);
        const reqEnd = coerceTransportNumber(normalizedMeta.reqEnd);
        if (reqStart !== null && reqEnd !== null && reqEnd >= reqStart) {
            latestRequestedViewportRef.current = {
                start: reqStart,
                end: reqEnd,
                count: Math.max(1, reqEnd - reqStart + 1),
            };
        }
        const start = coerceTransportNumber(normalizedMeta.colStart);
        const end = coerceTransportNumber(normalizedMeta.colEnd);
        if (start !== null && end !== null && end >= start) {
            latestRequestedColumnWindowRef.current = { start, end };
        }

        const numericVersion = Number(normalizedMeta.version);
        const isVisiblePendingRequest = normalizedMeta.silent !== true;
        if (Number.isFinite(numericVersion)) {
            pendingRequestVersionsRef.current.add(numericVersion);
            if (isVisiblePendingRequest) {
                visiblePendingRequestVersionsRef.current.add(numericVersion);
            }
        }
        if (
            Number.isFinite(numericVersion) &&
            normalizedMeta.columnRangeChanged &&
            normalizedMeta.hasColumnWindow
        ) {
            pendingHorizontalRequestVersionsRef.current.add(numericVersion);
            setIsHorizontalColumnRequestPending(true);
            setPendingHorizontalColumnCount(Math.max(
                1,
                Math.min(
                    normalizedMeta.columnDeltaCount || normalizedMeta.visibleColumnCount || 1,
                    Math.max(normalizedMeta.visibleColumnCount || 1, 6)
                )
            ));
        }
        if (!isVisiblePendingRequest || isRequestPending || loadingDelayTimerRef.current !== null) return;
        loadingDelayTimerRef.current = setTimeout(() => {
            loadingDelayTimerRef.current = null;
            if (visiblePendingRequestVersionsRef.current.size > 0) {
                setIsRequestPending(true);
            }
        }, 200);
    }, [coerceTransportNumber, isRequestPending]);

    const resolvePendingRequest = useCallback((requestMeta: Record<string, InteropValue>) => {
        const normalizedMeta = requestMeta && typeof requestMeta === 'object'
            ? requestMeta
            : { version: requestMeta };

        const numericVersion = Number(
            normalizedMeta.version !== undefined
                ? normalizedMeta.version
                : (normalizedMeta.windowSeq ?? normalizedMeta.window_seq)
        );
        if (!Number.isFinite(numericVersion)) return false;

        let changed = false;
        if (pendingRequestVersionsRef.current.delete(numericVersion)) {
            changed = true;
        }
        if (visiblePendingRequestVersionsRef.current.delete(numericVersion)) {
            changed = true;
        }
        if (pendingHorizontalRequestVersionsRef.current.delete(numericVersion)) {
            changed = true;
        }
        if (!changed) return false;

        if (visiblePendingRequestVersionsRef.current.size === 0) {
            if (loadingDelayTimerRef.current !== null) {
                clearTimeout(loadingDelayTimerRef.current);
                loadingDelayTimerRef.current = null;
            }
            setIsRequestPending(false);
        }
        if (pendingHorizontalRequestVersionsRef.current.size === 0) {
            setIsHorizontalColumnRequestPending(false);
            setPendingHorizontalColumnCount(0);
        }
        return true;
    }, []);

    useEffect(() => {
        const numericVersion = Number(dataVersion);
        if (!Number.isFinite(numericVersion)) return;
        latestDataVersionRef.current = Math.max(latestDataVersionRef.current, numericVersion);
        if (numericVersion > requestVersionRef.current) {
            requestVersionRef.current = numericVersion;
        }
        for (const pendingVersion of Array.from(pendingRequestVersionsRef.current)) {
            if (pendingVersion <= numericVersion) {
                pendingRequestVersionsRef.current.delete(pendingVersion);
            }
        }
        for (const pendingVersion of Array.from(visiblePendingRequestVersionsRef.current)) {
            if (pendingVersion <= numericVersion) {
                visiblePendingRequestVersionsRef.current.delete(pendingVersion);
            }
        }
        for (const pendingVersion of Array.from(pendingHorizontalRequestVersionsRef.current)) {
            if (pendingVersion <= numericVersion) {
                pendingHorizontalRequestVersionsRef.current.delete(pendingVersion);
            }
        }
        if (visiblePendingRequestVersionsRef.current.size === 0) {
            if (loadingDelayTimerRef.current !== null) {
                clearTimeout(loadingDelayTimerRef.current);
                loadingDelayTimerRef.current = null;
            }
            setIsRequestPending(false);
        }
        if (pendingHorizontalRequestVersionsRef.current.size === 0) {
            setIsHorizontalColumnRequestPending(false);
            setPendingHorizontalColumnCount(0);
        }
    }, [dataVersion, latestDataVersionRef, requestVersionRef]);

    useEffect(() => () => {
        if (loadingDelayTimerRef.current !== null) {
            clearTimeout(loadingDelayTimerRef.current);
            loadingDelayTimerRef.current = null;
        }
    }, []);

    useEffect(() => {
        if (!isRequestPending) return;

        const timeoutId = setTimeout(() => {
            pendingRequestVersionsRef.current.clear();
            visiblePendingRequestVersionsRef.current.clear();
            pendingHorizontalRequestVersionsRef.current.clear();
            setIsRequestPending(false);
            setIsHorizontalColumnRequestPending(false);
            setPendingHorizontalColumnCount(0);
        }, 15000);
        return () => clearTimeout(timeoutId);
    }, [isRequestPending]);

    useEffect(() => {
        if (!serverSide) return;
        const activeStructuralVersion = structuralInFlightRef.current
            ? Number(structuralPendingVersionRef.current?.version)
            : NaN;
        const hasActiveStructural = Number.isFinite(activeStructuralVersion);

        if (hasActiveStructural) {
            for (const version of Array.from(pendingRequestVersionsRef.current)) {
                if (Number(version) < activeStructuralVersion) {
                    pendingRequestVersionsRef.current.delete(version);
                }
            }
            for (const version of Array.from(pendingHorizontalRequestVersionsRef.current)) {
                if (Number(version) < activeStructuralVersion) {
                    pendingHorizontalRequestVersionsRef.current.delete(version);
                }
            }
            for (const version of Array.from(visiblePendingRequestVersionsRef.current)) {
                if (Number(version) < activeStructuralVersion) {
                    visiblePendingRequestVersionsRef.current.delete(version);
                }
            }
        } else {
            pendingRequestVersionsRef.current.clear();
            pendingHorizontalRequestVersionsRef.current.clear();
            visiblePendingRequestVersionsRef.current.clear();
        }

        if (visiblePendingRequestVersionsRef.current.size === 0) {
            if (loadingDelayTimerRef.current !== null) {
                clearTimeout(loadingDelayTimerRef.current);
                loadingDelayTimerRef.current = null;
            }
            setIsRequestPending(false);
        }
        if (pendingHorizontalRequestVersionsRef.current.size === 0) {
            setIsHorizontalColumnRequestPending(false);
            setPendingHorizontalColumnCount(0);
        }
        if (!hasActiveStructural) {
            latestRequestedViewportRef.current = null;
            latestRequestedColumnWindowRef.current = { start: null, end: null };
        }
        lastObservedHorizontalScrollLeftRef.current = 0;
        lastFastHorizontalRangeRef.current = { start: -1, end: -1, dispatchedAt: 0 };
        visibleColRangeRef.current = DEFAULT_VISIBLE_RANGE;
        setVisibleColRange(DEFAULT_VISIBLE_RANGE);
        setColumnRangeUrgencyToken((previousToken) => previousToken + 1);
    }, [serverSide, stateEpoch, structuralPendingVersionRef]);

    useEffect(() => {
        if (!serverSide || !responseSchema) return;

        const pendingStructural = structuralPendingVersionRef.current;
        const numericVersion = Number(dataVersion);
        const schemaIsFreshForCurrentEpoch = !structuralInFlight
            || !pendingStructural
            || (Number.isFinite(numericVersion) && numericVersion >= pendingStructural.version);

        if (!schemaIsFreshForCurrentEpoch) return;

        const sameEpoch = colSchemaEpochRef.current === stateEpoch;
        setCachedColSchema((previousSchema: InteropValue) => (
            mergeSparseColSchema(sameEpoch ? previousSchema : null, responseSchema, schemaFallbackWidth)
        ));
        colSchemaEpochRef.current = stateEpoch;
    }, [
        dataVersion,
        mergeSparseColSchema,
        responseSchema,
        schemaFallbackWidth,
        serverSide,
        stateEpoch,
        structuralInFlight,
        structuralPendingVersionRef,
    ]);

    useEffect(() => {
        if (serverSide || cachedColSchema) return;
        if (!filteredData || filteredData.length === 0) return;

        const rowMetaKeys = new Set(['_id', '_path', '_isTotal', '_level', '_expanded',
            '_parentPath', '_has_children', '_is_expanded', '_rowMeta', '_sourceRow', 'depth', 'uuid', 'subRows', '__virtualIndex']);

        const ignoredIds = new Set([...rowFields, ...colFields, '_isTotal']);
        const colIds: string[] = [];
        const colIdSet = new Set();
        for (const row of filteredData) {
            if (!row) continue;
            for (const key of Object.keys(row)) {
                if (!colIdSet.has(key) && !rowMetaKeys.has(key) && !ignoredIds.has(key)) {
                    colIds.push(key);
                    colIdSet.add(key);
                }
            }
        }
        if (colIds.length > 0) {
            setCachedColSchema({
                total_center_cols: colIds.length,
                columns: colIds.map((id, index) => ({ index, id, size: schemaFallbackWidth })),
            });
            colSchemaEpochRef.current = stateEpoch;
        }
    }, [cachedColSchema, colFields, filteredData, rowFields, schemaFallbackWidth, serverSide, stateEpoch]);

    const totalCenterCols = cachedColSchema
        ? coerceTransportNumber(
            cachedColSchema.total_center_cols,
            Array.isArray(cachedColSchema.columns) ? cachedColSchema.columns.length : null
        )
        : null;

    const maxCenterIndex = totalCenterCols !== null ? Math.max(totalCenterCols - 1, 0) : null;
    const normalizedVisibleColStart = (serverSide && totalCenterCols !== null && totalCenterCols > 0)
        ? Math.max(0, Math.min(Math.floor(visibleColRange.start || 0), maxCenterIndex!))
        : null;

    const normalizedVisibleColEnd = (serverSide && totalCenterCols !== null && totalCenterCols > 0)
        ? Math.max(
            normalizedVisibleColStart !== null ? normalizedVisibleColStart : 0,
            Math.min(Math.floor(visibleColRange.end || 0), maxCenterIndex!)
        )
        : null;

    const schemaMissingForVisibleRange = Boolean(
        serverSide
        && cachedColSchema
        && colSchemaEpochRef.current === stateEpoch
        && totalCenterCols !== null
        && totalCenterCols > 0
        && !isSparseSchemaRangeLoaded(cachedColSchema, normalizedVisibleColStart, normalizedVisibleColEnd)
    );

    const needsColSchema = !cachedColSchema
        || colSchemaEpochRef.current !== stateEpoch
        || schemaMissingForVisibleRange;

    const colRequestStart = (serverSide && totalCenterCols !== null && totalCenterCols > 0)
        ? normalizedVisibleColStart
        : null;

    const colRequestEnd = (serverSide && totalCenterCols !== null && totalCenterCols > 0)
        ? normalizedVisibleColEnd
        : null;

    colRequestStartRef.current = colRequestStart;
    colRequestEndRef.current = colRequestEnd;
    needsColSchemaRef.current = needsColSchema;

    const resolveStableRequestedColumnWindow = useCallback(() => {
        const currentStart = colRequestStartRef.current;
        const currentEnd = colRequestEndRef.current;
        const { start: latestStart, end: latestEnd } = latestRequestedColumnWindowRef.current;

        const candidateStarts = [currentStart, latestStart].filter((value) => value !== null);
        const candidateEnds = [currentEnd, latestEnd].filter((value) => value !== null);
        if (candidateStarts.length === 0 || candidateEnds.length === 0) {
            return { start: null, end: null };
        }
        return {
            start: Math.min(...candidateStarts),
            end: Math.max(...candidateEnds),
        };
    }, []);

    const syncPreciseVisibleColRange = useCallback((nextPreciseRange: VisibleRange, options: { preserveWiderRange?: boolean } = {}) => {
        const nextRange = normalizeVisibleRange(nextPreciseRange);
        const preserveWiderRange = Boolean(options.preserveWiderRange);
        updateVisibleColRange((previousRange: VisibleRange) => {
            const recentFastRange = lastFastHorizontalRangeRef.current;
            const preserveRecentUrgentRange = recentFastRange.start >= 0
                && recentFastRange.end >= recentFastRange.start
                && (Date.now() - recentFastRange.dispatchedAt) < 240
                && previousRange.start <= nextRange.start
                && previousRange.end >= nextRange.end;

            const preserveRecentRightEdgeUrgentRange = recentFastRange.start >= 0
                && recentFastRange.end === previousRange.end
                && previousRange.end === nextRange.end
                && (Date.now() - recentFastRange.dispatchedAt) < 320
                && nextRange.start >= Math.max(0, previousRange.start - 2);
            if (preserveRecentUrgentRange) {
                return previousRange;
            }
            if (preserveRecentRightEdgeUrgentRange) {
                return previousRange;
            }
            if (
                preserveWiderRange
                && nextRange.start === previousRange.start
                && nextRange.end < previousRange.end
            ) {
                return previousRange;
            }
            return nextRange;
        });
    }, [updateVisibleColRange]);

    const handleHorizontalScrollMetrics = useCallback((metrics: HorizontalScrollMetrics) => {
        const scrollLeft = Number(metrics && metrics.scrollLeft);
        const clientWidth = Number(metrics && metrics.clientWidth);
        const scrollWidth = Number(metrics && metrics.scrollWidth);
        if (!Number.isFinite(scrollLeft) || !Number.isFinite(clientWidth) || !Number.isFinite(scrollWidth)) {
            return;
        }

        if (!serverSide) {
            lastObservedHorizontalScrollLeftRef.current = scrollLeft;
            return;
        }
        if (structuralInFlight || isRequestPending || isHorizontalColumnRequestPending) {
            deferredHorizontalMetricsRef.current = metrics;
            return;
        }

        const delta = Math.abs(scrollLeft - lastObservedHorizontalScrollLeftRef.current);
        lastObservedHorizontalScrollLeftRef.current = scrollLeft;

        const averageColumnWidth = Math.max(
            48,
            Number.isFinite(Number(metrics && metrics.averageCenterColumnWidth))
                ? Number(metrics.averageCenterColumnWidth)
                : schemaFallbackWidth
        );

        const bigJumpThreshold = Math.max(
            clientWidth * 0.6,
            averageColumnWidth * 10
        );
        if (delta < bigJumpThreshold) return;

        const fallbackCenterCount = Number.isFinite(Number(metrics && metrics.centerColumnCount))
            ? Math.max(0, Math.floor(Number(metrics.centerColumnCount)))
            : 0;

        const resolvedCenterCount = totalCenterCols !== null && Number.isFinite(totalCenterCols)
            ? Math.max(0, Math.floor(Number(totalCenterCols)))
            : fallbackCenterCount;

        const estimatedRange = estimateUrgentHorizontalColumnRange({
            scrollLeft,
            clientWidth,
            scrollWidth,
            averageColumnWidth,
            centerColumnCount: resolvedCenterCount,
        });
        if (!estimatedRange) return;
        const { start: estimatedStart, end: estimatedEnd, atRightEdge } = estimatedRange;
        const maxIndex = Math.max(resolvedCenterCount - 1, 0);
        const previousFastRange = lastFastHorizontalRangeRef.current;
        const now = Date.now();
        if (
            atRightEdge
            && previousFastRange.end === maxIndex
            && previousFastRange.start >= 0
            && (now - previousFastRange.dispatchedAt) < 320
            && previousFastRange.start <= estimatedStart
        ) {
            return;
        }
        if (
            previousFastRange.start === estimatedStart
            && previousFastRange.end === estimatedEnd
            && (now - previousFastRange.dispatchedAt) < 180
        ) {
            return;
        }

        lastFastHorizontalRangeRef.current = {
            start: estimatedStart,
            end: estimatedEnd,
            dispatchedAt: now,
        };

        setColumnRangeUrgencyToken((previousToken) => previousToken + 1);
        updateVisibleColRange({
            start: estimatedStart,
            end: estimatedEnd,
        });

        const urgentViewportRequester = requestUrgentColumnViewportRef && requestUrgentColumnViewportRef.current;
        if (typeof urgentViewportRequester === 'function') {
            urgentViewportRequester(estimatedStart, estimatedEnd);
        }
    }, [
        isHorizontalColumnRequestPending,
        isRequestPending,
        requestUrgentColumnViewportRef,
        schemaFallbackWidth,
        serverSide,
        structuralInFlight,
        totalCenterCols,
        updateVisibleColRange,
    ]);

    useEffect(() => {
        if (!serverSide || structuralInFlight || isRequestPending || isHorizontalColumnRequestPending) {
            return undefined;
        }
        const deferredMetrics = deferredHorizontalMetricsRef.current;
        if (!deferredMetrics) return undefined;
        deferredHorizontalMetricsRef.current = null;

        const timer = setTimeout(() => {
            handleHorizontalScrollMetrics(deferredMetrics);
        }, 0);
        return () => {
            clearTimeout(timer);
        };
    }, [
        handleHorizontalScrollMetrics,
        isHorizontalColumnRequestPending,
        isRequestPending,
        serverSide,
        structuralInFlight,
    ]);

    const resetVisibleColRange = useCallback((visibleCountHint = null) => {
        const currentRange = visibleColRangeRef.current || DEFAULT_VISIBLE_RANGE;
        const currentCount = Math.max(1, currentRange.end - currentRange.start + 1);
        const nextVisibleCount = Math.max(1, Number(visibleCountHint) || currentCount);
        const nextRange = {
            start: 0,
            end: Math.max(0, nextVisibleCount - 1),
        };
        lastFastHorizontalRangeRef.current = { start: -1, end: -1, dispatchedAt: 0 };
        setColumnRangeUrgencyToken((previousToken) => previousToken + 1);
        updateVisibleColRange(nextRange);
    }, [updateVisibleColRange]);

    const serverSideBlockSize = useMemo(() => {
        if (!serverSide) return 48;

        const configuredCacheBlockSize = performanceConfig && performanceConfig.cacheBlockSize;
        const configuredBlockSize = (
            configuredCacheBlockSize !== null
            && configuredCacheBlockSize !== undefined
            && Number.isFinite(Number(configuredCacheBlockSize))
        )
            ? Math.max(16, Math.min(1024, Math.floor(Number(performanceConfig.cacheBlockSize))))
            : null;
        if (configuredBlockSize !== null) return configuredBlockSize;

        const numericRowCount = Number.isFinite(Number(effectiveRowCount)) ? Number(effectiveRowCount) : 0;
        const numericCenterCols = Number.isFinite(Number(totalCenterCols)) ? Number(totalCenterCols) : 0;
        if (numericCenterCols >= 20000) return 32;
        if (numericRowCount >= 100000 || numericCenterCols >= 500) return 40;
        return 48;
    }, [effectiveRowCount, performanceConfig, serverSide, totalCenterCols]);

    return {
        cachedColSchema,
        colRequestEnd,
        colRequestStart,
        colRequestEndRef,
        colRequestStartRef,
        colSchemaEpochRef,
        columnRangeUrgencyToken,
        handleHorizontalScrollMetrics,
        isHorizontalColumnRequestPending,
        isRequestPending,
        latestRequestedColumnWindowRef,
        latestRequestedViewportRef,
        markRequestPending,
        resolvePendingRequest,
        needsColSchema,
        needsColSchemaRef,
        pendingHorizontalColumnCount,
        resetVisibleColRange,
        responseSchemaWindow,
        resolveStableRequestedColumnWindow,
        serverSideBlockSize,
        syncPreciseVisibleColRange,
        totalCenterCols,
        visibleColRange,
    };
};
