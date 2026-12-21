import type { PivotObject } from '../runtime/runtimeDomains';
import { useState } from 'react';

export interface CellAnchor {
    rowIndex: number;
    colIndex: number;
    rowId?: string;
    colId?: string;
}

export interface FillRange {
    rStart: number;
    rEnd: number;
    cStart: number;
    cEnd: number;
}

/**
 * useCellInteraction — extracts cell selection, drag, fill, and undo state
 * from DashTanstackPivot.
 *
 * Covers: context menu, cell selection, drag-select, fill-down, row-select,
 * and undo/redo history.
 */
export function useCellInteraction() {
    const [contextMenu, setContextMenu] = useState<PivotObject | null>(null);
    const [selectedCells, setSelectedCells] = useState<Record<string, boolean>>({});
    const [lastSelected, setLastSelected] = useState<CellAnchor | null>(null);
    const [isDragging, setIsDragging] = useState(false);
    const [dragStart, setDragStart] = useState<CellAnchor | null>(null);
    const [isFilling, setIsFilling] = useState(false);
    const [fillRange, setFillRange] = useState<FillRange | null>(null);
    const [history, setHistory] = useState<PivotObject[]>([]);
    const [future, setFuture] = useState<PivotObject[]>([]);
    const [isRowSelecting, setIsRowSelecting] = useState(false);
    const [rowDragStart, setRowDragStart] = useState<number | null>(null);

    return {
        contextMenu, setContextMenu,
        selectedCells, setSelectedCells,
        lastSelected, setLastSelected,
        isDragging, setIsDragging,
        dragStart, setDragStart,
        isFilling, setIsFilling,
        fillRange, setFillRange,
        history, setHistory,
        future, setFuture,
        isRowSelecting, setIsRowSelecting,
        rowDragStart, setRowDragStart,
    };
}
