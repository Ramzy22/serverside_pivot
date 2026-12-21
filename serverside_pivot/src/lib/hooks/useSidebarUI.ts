import type * as panels from '../utils/fieldPanelLayout';
import type { usePersistence } from './usePersistence';
import type * as normalization from './usePivotNormalization';
import { useState } from 'react';

/**
 * useSidebarUI — extracts sidebar/field-panel UI state from DashTanstackPivot.
 *
 * Covers: sidebar open/width, field panel sizes, filter column, sidebar tab,
 * floating filters, sticky headers, column search/type filter, selected columns.
 */
export interface SidebarUIOptions {
    loadPersistedState: ReturnType<typeof usePersistence>['load'];
    clampSidebarWidth: typeof normalization.clampSidebarWidth;
    externalFieldPanelSizes: unknown;
    normalizedInitialFieldPanelSizes: ReturnType<typeof panels.sanitizeFieldPanelSizes>;
    sanitizeFieldPanelSizes: typeof panels.sanitizeFieldPanelSizes;
    DEFAULT_FIELD_PANEL_SIZES: typeof panels.DEFAULT_FIELD_PANEL_SIZES;
}

export function useSidebarUI({
    loadPersistedState,
    clampSidebarWidth,
    externalFieldPanelSizes,
    normalizedInitialFieldPanelSizes,
    sanitizeFieldPanelSizes,
    DEFAULT_FIELD_PANEL_SIZES,
}: SidebarUIOptions) {
    const [sidebarOpen, setSidebarOpen] = useState(true);
    const [sidebarWidth, setSidebarWidth] = useState(() => clampSidebarWidth(loadPersistedState('sidebarWidth', 288)));
    const [fieldPanelSizes, setFieldPanelSizes] = useState(() => (
        externalFieldPanelSizes && typeof externalFieldPanelSizes === 'object'
            ? normalizedInitialFieldPanelSizes
            : sanitizeFieldPanelSizes(loadPersistedState('fieldPanelSizes', DEFAULT_FIELD_PANEL_SIZES))
    ));

    const [activeFilterCol, setActiveFilterCol] = useState<string | null>(null);
    const [filterAnchorEl, setFilterAnchorEl] = useState<{ getBoundingClientRect(): Pick<DOMRect, 'left' | 'right' | 'top' | 'bottom' | 'height' | 'width'> } | null>(null);
    const [sidebarTab, setSidebarTab] = useState('fields');
    const [showFloatingFilters, setShowFloatingFilters] = useState(false);
    const [stickyHeaders, setStickyHeaders] = useState(true);
    const [colSearch, setColSearch] = useState('');
    const [colTypeFilter, setColTypeFilter] = useState('all');
    const [selectedCols, setSelectedCols] = useState(new Set<string>());

    return {
        sidebarOpen, setSidebarOpen,
        sidebarWidth, setSidebarWidth,
        fieldPanelSizes, setFieldPanelSizes,
        activeFilterCol, setActiveFilterCol,
        filterAnchorEl, setFilterAnchorEl,
        sidebarTab, setSidebarTab,
        showFloatingFilters, setShowFloatingFilters,
        stickyHeaders, setStickyHeaders,
        colSearch, setColSearch,
        colTypeFilter, setColTypeFilter,
        selectedCols, setSelectedCols,
    };
}
