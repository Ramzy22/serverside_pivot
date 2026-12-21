import type { ColumnPinningState } from '@tanstack/react-table';
import type { ValConfig } from '../runtime/runtimeDomains';
import type { InteropValue } from './interop';
import { useCallback, useRef, useState } from 'react';

type PinSide = 'left' | 'right' | false;
type Field = string | (ValConfig & { field: string });

interface DragItem {
    field: Field;
    zone: string;
    idx: number;
}

/**
 * Owns the interaction lifecycle shared by sidebar field zones and table
 * headers: drag payloads, drop indicators, semantic field moves, rendered
 * column reordering, and column pinning. The composition root supplies its
 * persisted layout writers and table metadata explicitly through `configure`.
 */
export function usePivotFieldInteractions() {
    const contextRef = useRef<InteropValue>({});
    const keyboardOrderRef = useRef<{ base: string[]; next: string[] } | null>(null);
    const dragItemRef = useRef<DragItem | null>(null);
    const [dragItem, setDragItem] = useState<DragItem | null>(null);
    const [dropLine, setDropLine] = useState<{ zone: string; idx: number } | null>(null);
    const [dragOverHeaderId, setDragOverHeaderId] = useState<string | null>(null);
    const [dragOverSide, setDragOverSide] = useState<'before' | 'after' | null>(null);
    const configure = useCallback((context: InteropValue) => {
        contextRef.current = context && typeof context === 'object' ? context : {};
    }, []);

    const matchesValueConfigId = useCallback((columnId: string, valueConfig: ValConfig & { alias?: string }) => {
        if (!columnId || !valueConfig || !valueConfig.field) return false;
        if (valueConfig.agg === 'formula') {
            return columnId === valueConfig.field || columnId.endsWith(`_${valueConfig.field}`);
        }

        const flatMeasureId = valueConfig.alias || valueConfig.id || `${valueConfig.field}_${valueConfig.agg}`;
        return columnId === flatMeasureId
            || columnId.endsWith(`_${flatMeasureId}`)
            || columnId.endsWith(`_${valueConfig.field}_${valueConfig.agg}`);
    }, []);

    const getFieldZone = useCallback((id: string) => {
        const { rowFields, colFields, valConfigs } = contextRef.current;
        if (id === 'hierarchy') return 'rows';
        if (Array.isArray(rowFields) && rowFields.includes(id)) return 'rows';
        if (Array.isArray(colFields) && colFields.includes(id)) return 'cols';
        if (Array.isArray(valConfigs) && valConfigs.some((config) => matchesValueConfigId(id, config))) return 'vals';
        return null;
    }, [matchesValueConfigId]);

    const getFieldIndex = useCallback((id: string, zone: string) => {
        const { rowFields, colFields, valConfigs } = contextRef.current;
        if (zone === 'rows') return Array.isArray(rowFields) ? rowFields.indexOf(id) : -1;
        if (zone === 'cols') return Array.isArray(colFields) ? colFields.indexOf(id) : -1;
        if (zone === 'vals') {
            return Array.isArray(valConfigs)
                ? valConfigs.findIndex((config) => matchesValueConfigId(id, config))
                : -1;
        }
        return -1;
    }, [matchesValueConfigId]);

    const clearDragState = useCallback(() => {
        dragItemRef.current = null;
        setDragItem(null);
        setDropLine(null);
        setDragOverHeaderId(null);
        setDragOverSide(null);
    }, []);

    const handlePinColumn = useCallback((columnId: string, side: PinSide) => {
        const { tableRef, getAllLeafIdsFromColumn, setColumnPinningWithHistory } = contextRef.current;
        const table = tableRef && tableRef.current;
        if (!table || !columnId || typeof setColumnPinningWithHistory !== 'function') return false;

        const column = table.getColumn(columnId);
        if (!column) return false;

        const idsToUpdate = new Set<string>();
        const isGroup = column.columns && column.columns.length > 0;
        const leafIds = isGroup && typeof getAllLeafIdsFromColumn === 'function'
            ? getAllLeafIdsFromColumn(column)
            : [columnId];
        leafIds.forEach((id: string) => idsToUpdate.add(id));

        if (String(columnId).startsWith('group_')) {
            const rawPathKey = String(columnId).replace('group_', '');
            idsToUpdate.add(`${rawPathKey}_collapsed`);
        }

        const idsArray = Array.from(idsToUpdate);
        setColumnPinningWithHistory((previousPinning: ColumnPinningState) => {
            const nextPinning = {
                left: [...((previousPinning && previousPinning.left) || [])],
                right: [...((previousPinning && previousPinning.right) || [])],
            };
            nextPinning.left = nextPinning.left.filter((id) => !idsToUpdate.has(id));
            nextPinning.right = nextPinning.right.filter((id) => !idsToUpdate.has(id));
            if (side === 'left') nextPinning.left.push(...idsArray);
            if (side === 'right') nextPinning.right.push(...idsArray);
            return nextPinning;
        }, 'layout:column-pinning');
        return true;
    }, []);

    const toggleAllColumnsPinned = useCallback((pinState: PinSide) => {
        const { table, layoutMode, setColumnPinningWithHistory } = contextRef.current;
        if (!table || typeof table.getAllLeafColumns !== 'function' || typeof setColumnPinningWithHistory !== 'function') {
            return false;
        }

        const leafColumns = table.getAllLeafColumns();
        const nextPinning: { left: string[]; right: string[] } = { left: [], right: [] };
        if (pinState === 'left') {
            nextPinning.left = leafColumns.map((column: { id: string }) => column.id).filter((id: string) => id !== 'no_data');
        } else if (pinState === 'right') {
            nextPinning.right = leafColumns.map((column: { id: string }) => column.id).filter((id: string) => id !== 'no_data');
        } else if (layoutMode === 'hierarchy') {
            nextPinning.left = ['hierarchy'];
        }
        setColumnPinningWithHistory(nextPinning, 'layout:toggle-all-columns-pinned');
        return true;
    }, []);

    const applyFieldZoneMove = useCallback(({
        field,
        srcZone,
        srcIdx = -1,
        targetZone,
        targetIdx = 0,
        source = 'layout:zone-drop',
    }: { field?: Field; srcZone?: string; targetZone?: string | null; srcIdx?: number; targetIdx?: number; source?: string } = {}) => {
        const context = contextRef.current;
        const {
            rowFields,
            colFields,
            valConfigs,
            filters,
            measureAxis,
            sparklineFields,
            isCustomCategoryField,
            normalizeMeasureAxisValue,
            requestLayoutHistoryCapture,
            setMeasureAxis,
            setRowFieldsWithHistory,
            setColFieldsWithHistory,
            setValConfigsWithHistory,
            setFilters,
            showNotification,
        } = context;

        const draggedValueConfig = typeof field === 'object' && field ? field : null;
        const isFormulaValue = Boolean(draggedValueConfig && draggedValueConfig.agg === 'formula');
        const fieldName = typeof field === 'string' ? field : field && field.field;
        if (!fieldName || typeof fieldName !== 'string') return false;
        if (!targetZone || !['rows', 'cols', 'vals', 'filter'].includes(targetZone)) return false;
        if (targetZone === 'vals' && typeof isCustomCategoryField === 'function' && isCustomCategoryField(fieldName)) {
            if (typeof showNotification === 'function') {
                showNotification('Custom categories are dimensions. Use them in Rows, Columns, or Filters.', 'warning');
            }
            return false;
        }

        const numericTargetIdx = Number(targetIdx);
        const safeTargetIdx = Number.isFinite(numericTargetIdx) ? Math.max(0, Math.floor(numericTargetIdx)) : 0;
        const insertItem = <T>(list: T[], index: number, item: T) => {
            const next = [...(Array.isArray(list) ? list : [])];
            next.splice(Math.min(Math.max(index, 0), next.length), 0, item);
            return next;
        };

        const moveItem = <T>(list: T[], index: number, target: number, setList: (next: T[]) => void) => {
            if (!Array.isArray(list) || !Number.isInteger(index) || index < 0 || index >= list.length) return false;

            const next = [...list];
            const [moved] = next.splice(index, 1);

            let insertAt = Math.min(Math.max(target, 0), next.length);
            if (index < target) insertAt = Math.max(0, insertAt - 1);
            next.splice(insertAt, 0, moved);
            setList(next);
            return true;
        };

        const defaultValueConfig = () => {
            const autoSparklineConfig = sparklineFields && sparklineFields[fieldName];
            return autoSparklineConfig
                ? { field: fieldName, agg: 'array_agg', sparkline: { ...autoSparklineConfig } }
                : { field: fieldName, agg: 'sum' };
        };

        const normalizedAxis = typeof normalizeMeasureAxisValue === 'function'
            ? normalizeMeasureAxisValue(measureAxis)
            : {};

        const measureAxisLabelField = normalizedAxis.labelField || 'Measure Name';
        const draggedValueIndex = Number.isInteger(srcIdx) && srcIdx >= 0
            ? srcIdx
            : (Array.isArray(valConfigs) ? valConfigs.findIndex((config) => matchesValueConfigId(fieldName, config)) : -1);

        const sourceValueConfig = draggedValueConfig || (draggedValueIndex >= 0 ? valConfigs[draggedValueIndex] : null);
        const isMeasureAxisLabelField = fieldName === measureAxisLabelField
            && (srcZone === 'measureAxis' || normalizedAxis.placement !== 'none');

        const isValueMeasureDragToAxis = Boolean(
            sourceValueConfig
            && (srcZone === 'vals' || draggedValueConfig)
            && (targetZone === 'rows' || targetZone === 'cols')
        );

        const placeMeasureAxisLabel = (placement: 'rows' | 'columns') => {
            const insertLabel = (list: string[], index: number) => insertItem(
                (list || []).filter((item: string) => item !== measureAxisLabelField),
                index,
                measureAxisLabelField
            );
            if (typeof requestLayoutHistoryCapture === 'function') requestLayoutHistoryCapture(source);
            if (typeof setMeasureAxis === 'function') {
                setMeasureAxis((previous: InteropValue) => ({
                    ...(typeof normalizeMeasureAxisValue === 'function' ? normalizeMeasureAxisValue(previous) : previous),
                    placement,
                    labelField: measureAxisLabelField,
                }));
            }
            if (placement === 'rows') {
                if (typeof setRowFieldsWithHistory === 'function') setRowFieldsWithHistory((previous: string[]) => insertLabel(previous, safeTargetIdx), source);
                if (typeof setColFieldsWithHistory === 'function') setColFieldsWithHistory((previous: string[]) => (previous || []).filter((item: string) => item !== measureAxisLabelField), source);
            } else if (placement === 'columns') {
                if (typeof setColFieldsWithHistory === 'function') setColFieldsWithHistory((previous: string[]) => insertLabel(previous, safeTargetIdx), source);
                if (typeof setRowFieldsWithHistory === 'function') setRowFieldsWithHistory((previous: string[]) => (previous || []).filter((item: string) => item !== measureAxisLabelField), source);
            }
            if (typeof showNotification === 'function') {
                showNotification(`Showing measure names in ${placement === 'rows' ? 'Rows' : 'Columns'}.`, 'success');
            }
        };

        if (isMeasureAxisLabelField) {
            if (targetZone === 'rows' || targetZone === 'cols') {
                placeMeasureAxisLabel(targetZone === 'rows' ? 'rows' : 'columns');
                return true;
            }
            if (typeof showNotification === 'function') showNotification('Measure names can be placed in Rows or Columns.', 'warning');
            return false;
        }
        if (isValueMeasureDragToAxis) {
            placeMeasureAxisLabel(targetZone === 'rows' ? 'rows' : 'columns');
            return true;
        }
        if (isFormulaValue && targetZone !== 'vals') {
            if (typeof showNotification === 'function') showNotification('Formula columns can only stay in Values.', 'warning');
            return false;
        }

        if (srcZone !== targetZone) {
            if (srcZone === 'rows' && typeof setRowFieldsWithHistory === 'function') setRowFieldsWithHistory((previous: string[]) => previous.filter((item: string) => item !== fieldName), source);
            if (srcZone === 'cols' && typeof setColFieldsWithHistory === 'function') setColFieldsWithHistory((previous: string[]) => previous.filter((item: string) => item !== fieldName), source);
            if (srcZone === 'vals' && typeof setValConfigsWithHistory === 'function') {
                setValConfigsWithHistory((previous: ValConfig[]) => (
                    Number.isInteger(srcIdx) && srcIdx >= 0
                        ? previous.filter((_, index) => index !== srcIdx)
                        : previous.filter((config) => config.field !== fieldName)
                ), source);
            }
            if (targetZone === 'rows' && typeof setRowFieldsWithHistory === 'function') setRowFieldsWithHistory((previous: string[]) => (previous.includes(fieldName) ? previous : insertItem(previous, safeTargetIdx, fieldName)), source);
            if (targetZone === 'cols' && typeof setColFieldsWithHistory === 'function') setColFieldsWithHistory((previous: string[]) => (previous.includes(fieldName) ? previous : insertItem(previous, safeTargetIdx, fieldName)), source);
            if (targetZone === 'vals' && typeof setValConfigsWithHistory === 'function') {
                setValConfigsWithHistory((previous: ValConfig[]) => insertItem(previous, safeTargetIdx, draggedValueConfig ? { ...draggedValueConfig } : defaultValueConfig()), source);
            }
            if (targetZone === 'filter' && !Object.prototype.hasOwnProperty.call(filters || {}, fieldName)) {
                if (typeof requestLayoutHistoryCapture === 'function') requestLayoutHistoryCapture(source);
                if (typeof setFilters === 'function') setFilters((previous: InteropValue) => ({ ...(previous || {}), [fieldName]: '' }));
            }
            return true;
        }
        if (targetZone === 'rows' && typeof setRowFieldsWithHistory === 'function') return moveItem(rowFields, srcIdx, safeTargetIdx,  next => setRowFieldsWithHistory(next, source));
        if (targetZone === 'cols' && typeof setColFieldsWithHistory === 'function') return moveItem(colFields, srcIdx, safeTargetIdx,  next => setColFieldsWithHistory(next, source));
        if (targetZone === 'vals' && typeof setValConfigsWithHistory === 'function') return moveItem(valConfigs, srcIdx, safeTargetIdx,  next => setValConfigsWithHistory(next, source));
        return false;
    }, [matchesValueConfigId]);

    const resolveDraggedHeaderItem = useCallback((event: React.DragEvent<HTMLElement>) => {
        if (dragItem) return dragItem;
        if (!event || !event.dataTransfer) return null;
        try {
            const rawPayload = event.dataTransfer.getData('application/x-pivot-column');
            if (!rawPayload) return null;

            const parsed = JSON.parse(rawPayload);
            return parsed && typeof parsed === 'object' && parsed.field ? parsed : null;
        } catch (error) {
            return null;
        }
    }, [dragItem]);

    const resolveHeaderDropPinSide = useCallback((event: React.DragEvent<HTMLElement>) => {
        const { parentRef } = contextRef.current;
        const container = parentRef && parentRef.current;
        if (!container || !event || !Number.isFinite(Number(event.clientX))) return null;

        const rect = container.getBoundingClientRect();
        if (!rect || !Number.isFinite(Number(rect.left)) || !Number.isFinite(Number(rect.right))) return null;

        const edgeWidth = Math.min(112, Math.max(44, rect.width * 0.1));
        if (event.clientX <= rect.left + edgeWidth) return 'left';
        if (event.clientX >= rect.right - edgeWidth) return 'right';
        return null;
    }, []);

    const resolveHeaderDropPosition = useCallback((event: React.DragEvent<HTMLElement>) => {
        const target = event && event.currentTarget;
        const rect = target && typeof target.getBoundingClientRect === 'function' ? target.getBoundingClientRect() : null;
        if (!rect || !Number.isFinite(Number(event.clientX))) return 'before';
        return event.clientX > rect.left + (rect.width / 2) ? 'after' : 'before';
    }, []);

    const onHeaderDrop = useCallback((event: React.DragEvent<HTMLElement>, targetColumnId: string) => {
        event.preventDefault();
        event.stopPropagation();
        const context = contextRef.current;
        const draggedItem = resolveDraggedHeaderItem(event);
        if (!draggedItem) return;
        const { field } = draggedItem;
        const draggedValueConfig = typeof field === 'object' && field ? field : null;
        const isFormulaValue = Boolean(draggedValueConfig && draggedValueConfig.agg === 'formula');
        const fieldName = typeof field === 'string' ? field : field && field.field;
        const sourceColumn = context.tableRef && context.tableRef.current && fieldName
            ? context.tableRef.current.getColumn(fieldName)
            : null;

        const dropPinSide = resolveHeaderDropPinSide(event);
        const dropPosition = resolveHeaderDropPosition(event);
        const targetZone = getFieldZone(targetColumnId);

        if (!fieldName || !targetColumnId) {
            clearDragState();
            return;
        }
        if (isFormulaValue) {
            if (typeof context.showNotification === 'function') context.showNotification('Formula columns can be reordered inside Values only.', 'warning');
            clearDragState();
            return;
        }
        if (targetZone === 'vals' && typeof context.isCustomCategoryField === 'function' && context.isCustomCategoryField(fieldName)) {
            if (typeof context.showNotification === 'function') context.showNotification('Custom categories are dimensions. Use them in Rows, Columns, or Filters.', 'warning');
            clearDragState();
            return;
        }

        const canPinDraggedColumn = sourceColumn && fieldName !== '__row_number__' && fieldName !== '__report_config__';
        if (dropPinSide && canPinDraggedColumn) {
            handlePinColumn(fieldName, dropPinSide);
            if (typeof context.setAnnouncement === 'function' && typeof context.getLocaleText === 'function') {
                context.setAnnouncement(context.getLocaleText('columnPinnedAnnouncement', '{label} pinned {side}.', {
                    label: context.formatDisplayLabel(fieldName), side: dropPinSide,
                }));
            }
        } else if (canPinDraggedColumn && typeof context.getPinningState === 'function') {
            const targetIsPinned = context.getPinningState(targetColumnId);
            const sourceIsPinned = context.getPinningState(fieldName);
            if (targetIsPinned && targetIsPinned !== sourceIsPinned) handlePinColumn(fieldName, targetIsPinned);
            else if (!targetIsPinned && sourceIsPinned) handlePinColumn(fieldName, false);
        }

        const sourceZone = draggedItem.zone || getFieldZone(fieldName);
        const sourceIndex = sourceZone ? getFieldIndex(fieldName, sourceZone) : -1;
        const targetIndex = targetZone ? getFieldIndex(targetColumnId, targetZone) : -1;
        const canApplySemanticMove = Boolean(sourceZone && targetZone && sourceIndex >= 0 && targetIndex >= 0);

        let targetInsertIndex = dropPosition === 'after' ? targetIndex + 1 : targetIndex;
        if (sourceZone === targetZone && sourceIndex >= 0 && sourceIndex < targetInsertIndex) targetInsertIndex -= 1;

        const didApplySemanticMove = canApplySemanticMove
            ? applyFieldZoneMove({
                field,
                srcZone: sourceZone,
                srcIdx: sourceIndex,
                targetZone,
                targetIdx: targetInsertIndex,
                source: 'layout:header-drop',
            })
            : false;

        if (!didApplySemanticMove && fieldName !== targetColumnId
            && typeof context.setColumnOrderWithHistory === 'function'
            && typeof context.mergeColumnOrderWithIds === 'function'
            && typeof context.moveColumnIdInOrder === 'function') {
            context.setColumnOrderWithHistory((previousOrder: string[]) => {
                const baseOrder = context.mergeColumnOrderWithIds(previousOrder, context.availableColumnOrderIds || []);
                return context.moveColumnIdInOrder(baseOrder, fieldName, targetColumnId, dropPosition);
            }, 'layout:header-reorder');
            if (typeof context.setAnnouncement === 'function' && typeof context.getLocaleText === 'function') {
                context.setAnnouncement(context.getLocaleText('columnMovedAnnouncement', '{label} moved {position} {target}.', {
                    label: context.formatDisplayLabel(fieldName),
                    position: dropPosition,
                    target: context.formatDisplayLabel(targetColumnId),
                }));
            }
        }
        clearDragState();
    }, [applyFieldZoneMove, clearDragState, getFieldIndex, getFieldZone, handlePinColumn, resolveDraggedHeaderItem, resolveHeaderDropPinSide, resolveHeaderDropPosition]);

    const onDragStart = useCallback((event: React.DragEvent<HTMLElement>, field: Field, zone: string, index: number) => {
        const fieldName = typeof field === 'string' ? field : field && field.field;
        const resolvedZone = getFieldZone(fieldName) || zone;
        const resolvedIndex = Number.isInteger(index) && index >= 0 ? index : getFieldIndex(fieldName, resolvedZone);
        const nextDragItem = { field, zone: resolvedZone, idx: resolvedIndex };
        dragItemRef.current = nextDragItem;
        setDragItem(nextDragItem);
        if (event && event.dataTransfer) {
            event.dataTransfer.effectAllowed = 'move';
            try {
                event.dataTransfer.setData('application/x-pivot-column', JSON.stringify({
                    field: fieldName, zone: resolvedZone, idx: resolvedIndex,
                }));
                event.dataTransfer.setData('text/plain', fieldName || '');
            } catch (error) {
                // Some browsers restrict custom drag payloads; local React state still carries the drag.
            }
        }
    }, [getFieldIndex, getFieldZone]);

    const onDragOver = useCallback((event: React.DragEvent<HTMLElement>, zone: string, index: number) => {
        event.preventDefault();
        if (event.dataTransfer) event.dataTransfer.dropEffect = 'move';
        if (['rows', 'cols', 'vals', 'filter'].includes(zone) && event.currentTarget) {
            const rect = event.currentTarget.getBoundingClientRect();
            const midpoint = rect.top + rect.height / 2;
            setDropLine({ zone, idx: event.clientY > midpoint ? index + 1 : index });
        }
    }, []);

    const onHeaderDragOver = useCallback((event: React.DragEvent<HTMLElement>, columnId: string) => {
        const hasHeaderDragPayload = Boolean(
            dragItem
            || (
                event.dataTransfer
                && event.dataTransfer.types
                && Array.from(event.dataTransfer.types).includes('application/x-pivot-column')
            )
        );
        if (!hasHeaderDragPayload) return;
        event.preventDefault();
        event.stopPropagation();
        if (event.dataTransfer) event.dataTransfer.dropEffect = 'move';
        if (columnId && event.currentTarget) {
            const rect = event.currentTarget.getBoundingClientRect();
            setDragOverHeaderId(columnId);
            setDragOverSide(event.clientX < rect.left + rect.width / 2 ? 'before' : 'after');
        }
    }, [dragItem]);

    const onHeaderDragEnd = useCallback(() => {
        clearDragState();
    }, [clearDragState]);

    const resolveSidebarDropItem = useCallback((event: React.DragEvent<HTMLElement>) => {
        if (dragItemRef.current) return dragItemRef.current;
        if (dragItem) return dragItem;
        if (!event || !event.dataTransfer) return null;
        try {
            const rawPayload = event.dataTransfer.getData('application/x-pivot-column');
            if (rawPayload) {
                const parsed = JSON.parse(rawPayload);
                if (parsed && typeof parsed.field === 'string' && parsed.field) {
                    const zone = parsed.zone || getFieldZone(parsed.field) || 'pool';
                    return {
                        field: parsed.field,
                        zone,
                        idx: Number.isInteger(parsed.idx) ? parsed.idx : getFieldIndex(parsed.field, zone),
                    };
                }
            }
        } catch (error) {
            // Fall back to text/plain below.
        }
        try {
            const fieldName = event.dataTransfer.getData('text/plain');
            if (fieldName) {
                const zone = getFieldZone(fieldName) || 'pool';
                return { field: fieldName, zone, idx: getFieldIndex(fieldName, zone) };
            }
        } catch (error) {
            return null;
        }
        return null;
    }, [dragItem, getFieldIndex, getFieldZone]);

    const onDrop = useCallback((event: React.DragEvent<HTMLElement>, targetZone: string) => {
        event.preventDefault();
        event.stopPropagation();

        const resolvedDragItem = resolveSidebarDropItem(event);
        if (!resolvedDragItem) {
            clearDragState();
            return;
        }
        const { field, zone: srcZone, idx: srcIdx } = resolvedDragItem;
        const targetIndex = dropLine && dropLine.zone === targetZone ? dropLine.idx : 0;
        applyFieldZoneMove({ field, srcZone, srcIdx, targetZone, targetIdx: targetIndex, source: 'layout:zone-drop' });
        clearDragState();
    }, [applyFieldZoneMove, clearDragState, dropLine, resolveSidebarDropItem]);

    const onHeaderKeyboardMove = useCallback((columnId: string, delta: number) => {
        const context = contextRef.current;
        if (!columnId || !(context.availableColumnOrderIds || []).includes(columnId)) return false;
        if (typeof context.mergeColumnOrderWithIds !== 'function'
            || typeof context.moveColumnIdByDelta !== 'function'
            || typeof context.areStringArraysEqual !== 'function'
            || typeof context.setColumnOrderWithHistory !== 'function') return false;

        const direction = delta < 0 ? -1 : 1;
        const renderOrder = context.mergeColumnOrderWithIds(context.columnOrder, context.availableColumnOrderIds);
        // Server-side schema order is the order the user can see. The saved
        // cell order can temporarily lag it while a layout response settles.
        const displayedOrder = context.mergeColumnOrderWithIds(
            context.effectiveColumnOrder || context.columnOrder, context.availableColumnOrderIds);
        const pending = keyboardOrderRef.current;
        if (pending && (context.areStringArraysEqual(displayedOrder, pending.next)
            || (!context.areStringArraysEqual(renderOrder, pending.base)
                && !context.areStringArraysEqual(renderOrder, pending.next)))) {
            keyboardOrderRef.current = null;
        }
        // The server may show a newer column order before React's saved-order
        // state catches up. Consecutive keys before that render use our last
        // issued order; every other move starts from what is displayed.
        const baseOrder = keyboardOrderRef.current?.next || displayedOrder;
        const nextOrder = context.moveColumnIdByDelta(baseOrder, columnId, direction);
        const moved = !context.areStringArraysEqual(baseOrder, nextOrder);
        if (typeof window !== 'undefined' && window.__PIVOT_QUALIFY_KEYBOARD_MOVES__ === true) {
            window.__pivotKeyboardMoveTrace = window.__pivotKeyboardMoveTrace || [];
            window.__pivotKeyboardMoveTrace.push({
                at: performance.now(), columnId, direction, renderOrder, displayedOrder,
                pendingOrder: pending?.next || null, baseOrder, nextOrder, moved,
                availableColumnOrderIds: context.availableColumnOrderIds,
            });
        }
        if (moved) {
            keyboardOrderRef.current = { base: baseOrder, next: nextOrder };
            context.setColumnOrderWithHistory(nextOrder, 'layout:header-keyboard-reorder');
        }
        if (moved && typeof context.setAnnouncement === 'function' && typeof context.getLocaleText === 'function') {
            context.setAnnouncement(context.getLocaleText('columnMovedByKeyboardAnnouncement', '{label} moved {direction}.', {
                label: context.formatDisplayLabel(columnId),
                direction: direction < 0 ? 'left' : 'right',
            }));
        }
        return moved;
    }, []);

    const onHeaderKeyboardPin = useCallback((columnId: string, side: PinSide) => {
        const context = contextRef.current;
        if (!columnId || columnId === '__row_number__' || columnId === '__report_config__') return false;
        if (!handlePinColumn(columnId, side)) return false;
        if (typeof context.setAnnouncement === 'function' && typeof context.getLocaleText === 'function') {
            context.setAnnouncement(context.getLocaleText('columnPinnedAnnouncement', '{label} pinned {side}.', {
                label: context.formatDisplayLabel(columnId),
                side: side || 'center',
            }));
        }
        return true;
    }, [handlePinColumn]);

    return {
        configure,
        dragItem,
        dropLine,
        dragOverHeaderId,
        dragOverSide,
        handlePinColumn,
        toggleAllColumnsPinned,
        applyFieldZoneMove,
        onDragStart,
        onDragOver,
        onDrop,
        onHeaderDrop,
        onHeaderDragOver,
        onHeaderDragEnd,
        onHeaderKeyboardMove,
        onHeaderKeyboardPin,
    };
}
