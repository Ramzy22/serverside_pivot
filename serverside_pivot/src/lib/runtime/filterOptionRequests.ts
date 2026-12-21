/** Header and sidebar filters share the option cache and one current search per column. */
export interface FilterOptionRequest {
    columnId: string;
    requestId: string;
    search: string;
    offset: number;
}

export type PendingFilterOptions = Map<string, FilterOptionRequest>;

const requestPrefix = 'filter-options:';

export function filterOptionRequestId(sequence: number): string {
    return `${requestPrefix}${Date.now()}:${sequence}`;
}

/** Match before consuming. A superseded response must never retire a newer search. */
export function takeFilterOptionResponse(
    pending: PendingFilterOptions | null,
    requestId: unknown,
    payload: {columnId?: string; column_id?: string; search?: string; offset?: number},
): string | undefined {
    const columnId = payload.columnId || payload.column_id;
    if (typeof requestId === 'string' && requestId.startsWith(requestPrefix)) {
        // Transport errors can lack the entire payload. The request ID still identifies the owner.
        const request = columnId ? pending?.get(columnId)
            : pending && Array.from(pending.values()).find(item => item.requestId === requestId);
        if (request?.requestId !== requestId) return undefined;
        pending?.delete(request.columnId);
        return request.columnId;
    }

    // Unrelated editor responses may populate idle columns. Legacy replies without
    // a request ID must match all of the search coordinates we have.
    if (!columnId) return undefined;
    const request = pending?.get(columnId);
    if (request) {
        if (requestId != null || (payload.search ?? '') !== request.search
            || Number(payload.offset ?? 0) !== request.offset) return undefined;
        pending?.delete(columnId);
    }
    return columnId;
}
