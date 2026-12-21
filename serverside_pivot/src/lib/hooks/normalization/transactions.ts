import type { InteropValue } from '../interop';
import { formatDisplayLabel, formatAggLabel } from '../../utils/helpers';
import { VALID_TRANSACTION_REFRESH_MODES, VALID_TRANSACTION_EVENT_ACTIONS, GRAND_TOTAL_ROW_ID } from './constants';
import { cloneSerializable } from './common';

// ─── Transaction Normalization ─────────────────────────────────────────────

export const hasTransactionEntries = (transaction: InteropValue) => (
    Boolean(transaction && typeof transaction === 'object')
    && ['add', 'remove', 'update', 'upsert'].some((kind) => Array.isArray(transaction[kind]) && transaction[kind].length > 0)
);

export const normalizeTransactionRefreshModeValue = (value: InteropValue, fallback = 'smart') => {
    const normalized = typeof value === 'string' ? value.trim().toLowerCase() : '';
    return VALID_TRANSACTION_REFRESH_MODES.has(normalized) ? normalized : fallback;
};

export const normalizeTransactionEventActionValue = (value: InteropValue) => {
    const normalized = typeof value === 'string' ? value.trim().toLowerCase() : '';
    return VALID_TRANSACTION_EVENT_ACTIONS.has(normalized) ? normalized : null;
};

export const normalizePropagationFormulaValue = (value: InteropValue, fallback: string | null = 'equal'): string | null => {
    const normalized = typeof value === 'string'
        ? value.trim().toLowerCase().replace(/[\s-]+/g, '_')
        : '';
    if (['equal', 'even', 'default', 'delta', 'uniform', 'equal_delta', 'balanced_delta', 'uniform_shift', 'balanced_shift'].includes(normalized)) {
        return 'equal';
    }
    if (['proportional', 'ratio', 'scale', 'scaled'].includes(normalized)) {
        return 'proportional';
    }
    if (fallback === null || fallback === undefined) return null;
    if (fallback === value) return null;
    return normalizePropagationFormulaValue(fallback, null);
};

export const isParentAggregatePropagationEdit = (update: InteropValue, groupingFields: InteropValue) => {
    if (!update || typeof update !== 'object') return false;

    const aggregation = update.aggregation && typeof update.aggregation === 'object'
        ? update.aggregation
        : null;

    const aggregationFn = aggregation && aggregation.agg
        ? String(aggregation.agg).trim().toLowerCase()
        : '';
    if (!aggregationFn || aggregation.windowFn) return false;

    const rowPath = update.rowPath || update.rowId;
    const normalizedRowPath = rowPath === null || rowPath === undefined ? '' : String(rowPath).trim();
    if (!normalizedRowPath || normalizedRowPath === GRAND_TOTAL_ROW_ID) return false;
    const pathDepth = normalizedRowPath.split('|||').filter(Boolean).length;
    const groupingDepth = Array.isArray(groupingFields) ? groupingFields.length : 0;
    return groupingDepth > 0 && pathDepth > 0 && pathDepth < groupingDepth;
};

export const normalizeTransactionHistoryPayload = (transaction: InteropValue, overrides: Record<string, InteropValue> = {}) => {
    if (!transaction || typeof transaction !== 'object') return null;

    const normalizedEventAction = normalizeTransactionEventActionValue(
        overrides.eventAction !== undefined ? overrides.eventAction : (transaction.eventAction || transaction.event_action)
    );

    const normalized = cloneSerializable({
        add: Array.isArray(transaction.add) ? transaction.add : [],
        remove: Array.isArray(transaction.remove) ? transaction.remove : [],
        update: Array.isArray(transaction.update) ? transaction.update : [],
        upsert: Array.isArray(transaction.upsert) ? transaction.upsert : [],
        keyFields: Array.isArray(transaction.keyFields) ? transaction.keyFields : [],
        refreshMode: normalizeTransactionRefreshModeValue(
            overrides.refreshMode !== undefined ? overrides.refreshMode : transaction.refreshMode,
            'smart'
        ),
        source: overrides.source !== undefined ? overrides.source : transaction.source,
        eventAction: normalizedEventAction || undefined,
        eventId: transaction.eventId !== undefined ? transaction.eventId : transaction.event_id,
        eventIds: Array.isArray(transaction.eventIds)
            ? transaction.eventIds
            : (Array.isArray(transaction.event_ids) ? transaction.event_ids : []),
        propagationStrategy: (() => {
            const propagationValue = transaction.propagationStrategy !== undefined
                ? transaction.propagationStrategy
                : transaction.propagation_strategy;

            const normalizedPropagationValue = normalizePropagationFormulaValue(propagationValue, null);
            return normalizedPropagationValue || propagationValue;
        })(),
    }, null);
    return hasTransactionEntries(normalized) || normalizedEventAction ? normalized : null;
};

// ─── Transaction Helpers ───────────────────────────────────────────────────

export const cellValuesMatch = (expectedValue: InteropValue, actualValue: InteropValue) => {
    if (Object.is(expectedValue, actualValue)) return true;

    const expectedNumber = Number(expectedValue);
    const actualNumber = Number(actualValue);
    if (Number.isFinite(expectedNumber) && Number.isFinite(actualNumber)) {
        return expectedNumber === actualNumber;
    }
    return String(expectedValue) === String(actualValue);
};

export const hasAppliedTransactionWork = (transactionResult: InteropValue) => (
    Boolean(transactionResult && typeof transactionResult === 'object')
    && Object.values((transactionResult.applied && typeof transactionResult.applied === 'object') ? transactionResult.applied : {})
        .some((count) => Number(count) > 0)
);

export const shouldShowTransactionLoading = (transaction: InteropValue) => {
    if (!transaction || typeof transaction !== 'object') return true;

    const refreshMode = normalizeTransactionRefreshModeValue(transaction.refreshMode, 'smart');
    if (refreshMode === 'structural' || refreshMode === 'full' || refreshMode === 'smart_structural') {
        return true;
    }
    return ['add', 'remove', 'upsert'].some((kind) => Array.isArray(transaction[kind]) && transaction[kind].length > 0);
};

export const describeTransactionPropagation = (entry: InteropValue) => {
    if (!entry || typeof entry !== 'object') return '';

    const updatedRowCount = Math.max(0, Number(entry.updatedRowCount) || 0);
    const targetColumn = entry.targetColumn ? formatDisplayLabel(entry.targetColumn) : 'value';
    const aggregationLabel = formatAggLabel(entry.aggregationFn || 'sum', entry.weightField);
    const strategy = normalizePropagationFormulaValue(entry.strategy, null);
    const strategyLabel = strategy ? ` using ${strategy} formula` : '';
    if (updatedRowCount > 0) {
        return `Propagated ${aggregationLabel} on ${targetColumn} to ${updatedRowCount} source row${updatedRowCount === 1 ? '' : 's'}${strategyLabel}.`;
    }
    return `Applied ${aggregationLabel} edit on ${targetColumn}${strategyLabel}.`;
};

export const isEditableKeyboardTarget = (target: InteropValue) => {
    if (!target || typeof target !== 'object') return false;

    const tagName = typeof target.tagName === 'string' ? target.tagName.toUpperCase() : '';
    const editableAncestor = typeof target.closest === 'function'
        ? target.closest('input, textarea, select, [contenteditable="true"], [contenteditable="plaintext-only"]')
        : null;
    return Boolean(
        target.isContentEditable
        || editableAncestor
        || tagName === 'INPUT'
        || tagName === 'TEXTAREA'
        || tagName === 'SELECT'
    );
};

export const isEditableKeyboardEvent = (event: InteropValue) => {
    if (isEditableKeyboardTarget(event?.target)) return true;

    const path = typeof event?.composedPath === 'function' ? event.composedPath() : [];
    return Array.isArray(path) && path.some(isEditableKeyboardTarget);
};
