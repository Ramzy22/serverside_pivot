import type { Column, Table } from '@tanstack/react-table';
import type { PivotRuntimeRow } from '../runtime/runtimeDomains';

export interface HorizontalScrollMetrics {
    scrollLeft: number;
    clientWidth: number;
    scrollWidth: number;
    averageCenterColumnWidth: number;
    centerColumnCount: number;
}

import { observeElementRect, useVirtualizer } from '@tanstack/react-virtual';
import {
    useCallback,
    useEffect,
    useLayoutEffect,
    useMemo,
    useRef,
} from 'react';

const DEFAULT_VISIBLE_RANGE = { start: 0, end: 0 };
const SERVER_SIDE_HORIZONTAL_METRICS_DEBOUNCE_MS = 96;

// Stable-reference helper: returns the previous runtime-column array while both
// its physical layout and the source column definitions are unchanged.
//
// Outline and Tabular intentionally use the same column ids and widths, but
// their accessor/cell closures have different display contracts. Comparing
// only id:size therefore kept Outline column objects alive after switching to
// Tabular, so the toolbar showed Tabular while ancestor cells still executed
// Outline's depth-only renderer.

const useStableColumnList = (columns: Column<PivotRuntimeRow>[], columnDefinitions: unknown) => {
    const prevRef = useRef(columns);
    const prevDefinitionsRef = useRef(columnDefinitions);
    const prevSignatureRef = useRef('');
    const signature = columns.map((column: Column<PivotRuntimeRow>) => {
        const columnId = column && column.id ? column.id : '';
        const size = column && typeof column.getSize === 'function' ? column.getSize() : '';
        return `${columnId}:${size}`;
    }).join(',');
    if (
        signature !== prevSignatureRef.current
        || columnDefinitions !== prevDefinitionsRef.current
    ) {
        prevRef.current = columns;
        prevDefinitionsRef.current = columnDefinitions;
        prevSignatureRef.current = signature;
    }
    return prevRef.current;
};

export interface ColumnVirtualizerOptions {
    parentRef: React.RefObject<HTMLElement>;
    table: Table<PivotRuntimeRow>;
    estimateColumnWidth: number;
    serverSide?: boolean;
    totalCenterCols?: number | null;
    columnOverscan?: number | null;
    stateEpoch?: number;
    onHorizontalScrollMetrics?: ((metrics: HorizontalScrollMetrics) => void) | null;
    onPreciseVisibleColRange?: ((range: { start: number; end: number }) => void) | null;
    columnVisibility: Record<string, boolean>;
    columnPinning: { left?: string[]; right?: string[] };
    columnOrder: string[];
    columnSizing: Record<string, number>;
    columns: readonly unknown[];
}

export const useColumnVirtualizer = ({
    parentRef,
    table,
    estimateColumnWidth,
    serverSide = false,
    totalCenterCols = null,
    columnOverscan = null,
    stateEpoch = 0,
    onHorizontalScrollMetrics = null,
    onPreciseVisibleColRange = null,
    // Column-structure deps so we can memoize the leaf-column lists properly.
    // When omitted the lists still recompute every render (safe fallback).
    columnVisibility,
    columnPinning,
    columnOrder,
    columnSizing,
    columns,
}: ColumnVirtualizerOptions) => {
    const pendingHorizontalMetricsRef = useRef<HorizontalScrollMetrics | null>(null);
    const horizontalMetricsTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
    const scheduleHorizontalMetrics = useCallback((metrics: HorizontalScrollMetrics, options: { immediate?: boolean; debounceMs?: number } = {}) => {
        if (!serverSide || typeof onHorizontalScrollMetrics !== 'function') return;

        const immediate = Boolean(options.immediate);
        const debounceMs = Number.isFinite(Number(options.debounceMs))
            ? Math.max(0, Math.floor(Number(options.debounceMs)))
            : SERVER_SIDE_HORIZONTAL_METRICS_DEBOUNCE_MS;

        if (immediate) {
            if (horizontalMetricsTimerRef.current) {
                clearTimeout(horizontalMetricsTimerRef.current);
                horizontalMetricsTimerRef.current = null;
            }
            pendingHorizontalMetricsRef.current = null;
            onHorizontalScrollMetrics(metrics);
            return;
        }

        pendingHorizontalMetricsRef.current = metrics;
        if (horizontalMetricsTimerRef.current) return;

        horizontalMetricsTimerRef.current = setTimeout(() => {
            horizontalMetricsTimerRef.current = null;
            const latestMetrics = pendingHorizontalMetricsRef.current;
            pendingHorizontalMetricsRef.current = null;
            if (latestMetrics && typeof onHorizontalScrollMetrics === 'function') {
                onHorizontalScrollMetrics(latestMetrics);
            }
        }, debounceMs);
    }, [onHorizontalScrollMetrics, serverSide]);

    useEffect(() => () => {
        if (horizontalMetricsTimerRef.current) {
            clearTimeout(horizontalMetricsTimerRef.current);
            horizontalMetricsTimerRef.current = null;
        }
        pendingHorizontalMetricsRef.current = null;
    }, []);

    /* eslint-disable react-hooks/exhaustive-deps */

    const leftCols = useStableColumnList(
        useMemo(() => table.getLeftLeafColumns().filter(c => c.getIsVisible()),
            [table, columns, columnVisibility, columnPinning, columnOrder, columnSizing]),
        columns
    );

    const rightCols = useStableColumnList(
        useMemo(() => table.getRightLeafColumns().filter(c => c.getIsVisible()),
            [table, columns, columnVisibility, columnPinning, columnOrder, columnSizing]),
        columns
    );

    const centerCols = useStableColumnList(
        useMemo(() => table.getCenterLeafColumns().filter(c => c.getIsVisible()),
            [table, columns, columnVisibility, columnPinning, columnOrder, columnSizing]),
        columns
    );
    /* eslint-enable react-hooks/exhaustive-deps */

    const pinnedWidth = [...leftCols, ...rightCols].reduce((sum, column) => sum + column.getSize(), 0);
    const pinnedWidthRef = useRef(pinnedWidth);
    pinnedWidthRef.current = pinnedWidth;

    const publishCenterRectRef = useRef<(() => void) | null>(null);
    const observeCenterRect = useCallback<typeof observeElementRect<HTMLElement>>((instance, notify) => {
        let lastRect: { width: number; height: number } | null = null;

        const publish = () => {
            if (!lastRect) return;

            const width = instance.scrollElement?.clientWidth ?? lastRect.width;
            const height = instance.scrollElement?.clientHeight ?? lastRect.height;
            notify({ ...lastRect, width: Math.max(0, width - pinnedWidthRef.current), height });
        };
        publishCenterRectRef.current = publish;

        const cleanup = observeElementRect(instance, rect => {
            lastRect = rect;
            publish();
        });
        return () => {
            if (publishCenterRectRef.current === publish) publishCenterRectRef.current = null;
            cleanup?.();
        };
    }, []);

    const horizontalOverscan = (
        columnOverscan !== null
        && columnOverscan !== undefined
        && Number.isFinite(Number(columnOverscan))
    )
        ? Math.max(0, Math.floor(Number(columnOverscan)))
        : (
            serverSide && Number.isFinite(Number(totalCenterCols)) && Number(totalCenterCols) >= 5000
                ? 1
                : 2
        );

    const columnVirtualizer = useVirtualizer({
        horizontal: true,
        count: centerCols.length,
        getScrollElement: () => parentRef.current,

        estimateSize: (index) => centerCols[index].getSize(),
        // Center measurements start at zero; sticky pins occupy viewport space,
        // not measurement space. Auto alignment and its maximum offset must use
        // the unobstructed center width without shifting any render spacers.
        observeElementRect: observeCenterRect,
        // Small overscan to avoid blank flashes during fast horizontal scroll.
        // Extremely wide column sets benefit from a tighter overscan window.
        overscan: horizontalOverscan
    });

    // The core keeps its observer when the scroll element is unchanged. Pin or
    // pin-size changes therefore need to publish a fresh rect independently of
    // a physical element resize, using the same mounted virtualizer instance.
    useLayoutEffect(() => {
        publishCenterRectRef.current?.();
    }, [pinnedWidth, columnVirtualizer]);

    const rawVirtualCenterCols = columnVirtualizer.getVirtualItems();
    // TanStack can briefly report stale indices after a fast center-column count shrink
    // (e.g. collapsing a pivot group near the right edge). Filter them out so we
    // never address non-existent center cells.
    const virtualCenterCols = useMemo(
        () => rawVirtualCenterCols.filter(item => item.index >= 0 && item.index < centerCols.length),
        [rawVirtualCenterCols, centerCols.length]
    );

    const centerTotalWidth = columnVirtualizer.getTotalSize();

    // Calculate spacers for virtualized center
    const [beforeWidth, afterWidth] = useMemo(() => {
        if (virtualCenterCols.length > 0) {
            return [
                Math.max(0, virtualCenterCols[0].start),
                Math.max(0, centerTotalWidth - virtualCenterCols[virtualCenterCols.length - 1].end)
            ];
        }
        return [0, 0];
    }, [virtualCenterCols, centerTotalWidth]);

    const totalLayoutWidth = useMemo(() => {
        const leftWidth = leftCols.reduce((acc, col) => acc + col.getSize(), 0);
        const rightWidth = rightCols.reduce((acc, col) => acc + col.getSize(), 0);
        return leftWidth + centerTotalWidth + rightWidth;
    }, [leftCols, rightCols, centerTotalWidth]);

    const firstVisibleColIndex = virtualCenterCols.length > 0 ? virtualCenterCols[0].index : 0;
    const lastVisibleColIndex = virtualCenterCols.length > 0 ? virtualCenterCols[virtualCenterCols.length - 1].index : 0;
    const visibleColRange = useMemo(() => (
        virtualCenterCols.length === 0
            ? DEFAULT_VISIBLE_RANGE
            : { start: firstVisibleColIndex, end: lastVisibleColIndex }
    ), [virtualCenterCols.length, firstVisibleColIndex, lastVisibleColIndex]);

    const averageCenterColumnWidth = useMemo(() => {
        if (centerCols.length <= 0) return estimateColumnWidth || 140;

        const totalWidth = Number(centerTotalWidth);
        if (!Number.isFinite(totalWidth) || totalWidth <= 0) {
            return estimateColumnWidth || 140;
        }
        return Math.max(48, totalWidth / centerCols.length);
    }, [centerCols.length, centerTotalWidth, estimateColumnWidth]);

    useLayoutEffect(() => {
        if (!parentRef.current || !columnVirtualizer) return;
        const scrollEl = parentRef.current;
        const maxScrollLeft = Math.max(0, scrollEl.scrollWidth - scrollEl.clientWidth);
        if (scrollEl.scrollLeft > maxScrollLeft) {
            scrollEl.scrollLeft = maxScrollLeft;
            columnVirtualizer.scrollOffset = maxScrollLeft;
        }
        // Measuring on every horizontal virtual-index change makes wide pivots
        // jank badly. Re-measure only when the column structure/layout changes.
        columnVirtualizer.measure();

    }, [centerCols.length, columnVirtualizer, parentRef, totalLayoutWidth]);

    useLayoutEffect(() => {
        const scrollEl = parentRef.current;
        if (!scrollEl || !columnVirtualizer) return undefined;

        const remeasure = () => {
            columnVirtualizer.measure();
            if (serverSide) {
                scheduleHorizontalMetrics({
                    scrollLeft: scrollEl.scrollLeft,
                    clientWidth: scrollEl.clientWidth,
                    scrollWidth: scrollEl.scrollWidth,
                    averageCenterColumnWidth,
                    centerColumnCount: centerCols.length,
                }, { immediate: true });
            }
        };

        remeasure();

        if (typeof ResizeObserver === 'undefined') {
            window.addEventListener('resize', remeasure);
            return () => {
                window.removeEventListener('resize', remeasure);
            };
        }

        const observer = new ResizeObserver(() => {
            remeasure();
        });
        observer.observe(scrollEl);
        return () => {
            observer.disconnect();
        };
    }, [
        averageCenterColumnWidth,
        centerCols.length,
        columnVirtualizer,
        parentRef,
        scheduleHorizontalMetrics,
        serverSide,
    ]);

    useEffect(() => {
        if (!serverSide || !parentRef.current || centerCols.length === 0 || typeof onHorizontalScrollMetrics !== 'function') {
            return;
        }

        const scrollEl = parentRef.current;
        const handleHorizontalScroll = () => {
            scheduleHorizontalMetrics({
                scrollLeft: scrollEl.scrollLeft,
                clientWidth: scrollEl.clientWidth,
                scrollWidth: scrollEl.scrollWidth,
                averageCenterColumnWidth,
                centerColumnCount: centerCols.length,
            }, { debounceMs: SERVER_SIDE_HORIZONTAL_METRICS_DEBOUNCE_MS });
        };

        scrollEl.addEventListener('scroll', handleHorizontalScroll, { passive: true });
        return () => {
            scrollEl.removeEventListener('scroll', handleHorizontalScroll);
        };
    }, [
        averageCenterColumnWidth,
        centerCols.length,
        onHorizontalScrollMetrics,
        parentRef,
        scheduleHorizontalMetrics,
        serverSide,
    ]);

    const lastReportedVisibleRangeRef = useRef<{ start: number; end: number; stateEpoch: number | null }>({ start: -1, end: -1, stateEpoch: null });
    useEffect(() => {
        if (typeof onPreciseVisibleColRange !== 'function') return;
        const targetRange = centerCols.length > 0 ? visibleColRange : DEFAULT_VISIBLE_RANGE;
        const prev = lastReportedVisibleRangeRef.current;
        if (prev.start === targetRange.start && prev.end === targetRange.end && prev.stateEpoch === stateEpoch) return;
        lastReportedVisibleRangeRef.current = { start: targetRange.start, end: targetRange.end, stateEpoch };
        onPreciseVisibleColRange(targetRange);
    }, [centerCols.length, onPreciseVisibleColRange, visibleColRange, stateEpoch]);

    return {
        columnVirtualizer,
        virtualCenterCols,
        centerTotalWidth,
        beforeWidth,
        afterWidth,
        totalLayoutWidth,
        leftCols,
        rightCols,
        centerCols,
        preciseVisibleColRange: visibleColRange,
    };
};
