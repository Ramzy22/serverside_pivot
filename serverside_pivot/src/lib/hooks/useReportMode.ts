import type { usePersistence } from './usePersistence';
import type * as normalization from './usePivotNormalization';
import { useState } from 'react';

/**
 * useReportMode — extracts report mode state from DashTanstackPivot.
 *
 * Covers: viewMode, reportDef, savedReports, activeReportId, frozenPivotConfig.
 */
export interface ReportModeOptions {
    hasExternalViewMode: boolean;
    normalizedInitialViewMode: ReturnType<typeof normalization.normalizeViewModeValue>;
    normalizeViewModeValue: typeof normalization.normalizeViewModeValue;
    normalizeLegacyPivotModeValue: typeof normalization.normalizeLegacyPivotModeValue;
    hasExternalReportDef: boolean;
    normalizedInitialReportDef: ReturnType<typeof normalization.normalizeReportDefValue>;
    normalizeReportDefValue: typeof normalization.normalizeReportDefValue;
    hasExternalSavedReports: boolean;
    normalizedInitialSavedReports: ReturnType<typeof normalization.normalizeSavedReportsValue>;
    normalizeSavedReportsValue: typeof normalization.normalizeSavedReportsValue;
    hasExternalActiveReportId: boolean;
    normalizedInitialActiveReportId: ReturnType<typeof normalization.normalizeActiveReportIdValue>;
    normalizeActiveReportIdValue: typeof normalization.normalizeActiveReportIdValue;
    loadPersistedState: ReturnType<typeof usePersistence>['load'];
}

export function useReportMode({
    hasExternalViewMode,
    normalizedInitialViewMode,
    normalizeViewModeValue,
    normalizeLegacyPivotModeValue,
    hasExternalReportDef,
    normalizedInitialReportDef,
    normalizeReportDefValue,
    hasExternalSavedReports,
    normalizedInitialSavedReports,
    normalizeSavedReportsValue,
    hasExternalActiveReportId,
    normalizedInitialActiveReportId,
    normalizeActiveReportIdValue,
    loadPersistedState,
}: ReportModeOptions) {
    const [viewMode, setViewMode] = useState(() => (
        hasExternalViewMode
            ? normalizedInitialViewMode
            : (
                normalizeViewModeValue(
                    loadPersistedState(
                        'viewMode',
                        normalizeLegacyPivotModeValue(loadPersistedState('pivotMode', 'pivot')) || 'pivot'
                    )
                ) || 'pivot'
            )
    ));

    const [reportDef, setReportDef] = useState(() => (
        hasExternalReportDef
            ? normalizedInitialReportDef
            : normalizeReportDefValue(loadPersistedState('reportDef', { levels: [] }))
    ));

    const [savedReports, setSavedReports] = useState(() => (
        hasExternalSavedReports
            ? normalizedInitialSavedReports
            : normalizeSavedReportsValue(loadPersistedState('savedReports', []))
    ));

    const [activeReportId, setActiveReportId] = useState(() => (
        hasExternalActiveReportId
            ? normalizedInitialActiveReportId
            : normalizeActiveReportIdValue(loadPersistedState('activeReportId', null))
    ));

    const [frozenPivotConfig, setFrozenPivotConfig] = useState(() => loadPersistedState('frozenPivotConfig', null));

    return {
        viewMode, setViewMode,
        reportDef, setReportDef,
        savedReports, setSavedReports,
        activeReportId, setActiveReportId,
        frozenPivotConfig, setFrozenPivotConfig,
    };
}
