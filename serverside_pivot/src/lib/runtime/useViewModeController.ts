import { useCallback, useEffect, type Dispatch, type MutableRefObject, type SetStateAction } from 'react';
import { collectReportFields, normalizeViewModeValue } from '../hooks/usePivotNormalization';
import { normalizeSparklineValConfigsForView } from '../utils/sparklines';
import type { PivotObject, PivotRuntimeProps, PivotValueConfig } from './runtimeDomains';

type ViewMode = NonNullable<PivotRuntimeProps['viewMode']>;

interface PivotConfig {
  rowFields: string[];
  colFields: string[];
  valConfigs: PivotValueConfig[];
}

interface ViewModeState extends PivotConfig {
  viewMode: ViewMode;
  externalViewMode?: unknown;
  lastViewModePropRef: MutableRefObject<ViewMode | null>;
  reportDef: PivotObject | null;
  frozenPivotConfig: PivotConfig | null;
  normalizedInitialValConfigs: PivotValueConfig[];
  setFrozenPivotConfig: (config: PivotConfig | null) => void;
  setRowFields: (fields: string[]) => void;
  setColFields: (fields: string[]) => void;
  setValConfigs: (values: PivotValueConfig[]) => void;
  setExpanded: (expanded: Record<string, boolean>) => void;
  setViewMode: (mode: ViewMode) => void;
}

/** Preserve the original pivot configuration across report edits. */
export function useViewModeController(stage: ViewModeState) {
  const applyViewMode = useCallback((nextMode: unknown) => {
    const normalizedNextMode: ViewMode = normalizeViewModeValue(nextMode) || 'pivot';
    if (normalizedNextMode === stage.viewMode) return;
    const enteringReport = normalizedNextMode === 'report' && stage.viewMode !== 'report';
    const leavingReport = stage.viewMode === 'report' && normalizedNextMode !== 'report';
    if (enteringReport) {
      stage.setFrozenPivotConfig({
        rowFields: stage.rowFields,
        colFields: stage.colFields,
        valConfigs: stage.valConfigs.map(value => ({ ...value }))
      });
      const levelFields = collectReportFields(stage.reportDef);
      if (levelFields.length > 0) {
        stage.setRowFields(levelFields);
      }
      stage.setExpanded({});
    } else if (leavingReport) {
      if (normalizedNextMode === 'pivot' && stage.frozenPivotConfig) {
        stage.setRowFields(stage.frozenPivotConfig.rowFields || []);
        stage.setColFields(stage.frozenPivotConfig.colFields || []);
        stage.setValConfigs(normalizeSparklineValConfigsForView(stage.frozenPivotConfig.valConfigs || [], stage.normalizedInitialValConfigs));
        stage.setFrozenPivotConfig(null);
      }
      stage.setExpanded({});
    }
    stage.setViewMode(normalizedNextMode);
  }, [stage.viewMode, stage.rowFields, stage.colFields, stage.valConfigs, stage.reportDef, stage.frozenPivotConfig, stage.normalizedInitialValConfigs]);
  const handleSetPivotMode = useCallback((nextMode: unknown) => {
    applyViewMode(nextMode === 'report' ? 'report' : 'pivot');
  }, [applyViewMode]);
  useEffect(() => {
    const normalizedExternalMode: ViewMode | null = normalizeViewModeValue(stage.externalViewMode);
    if (!normalizedExternalMode) return;
    if (normalizedExternalMode === stage.lastViewModePropRef.current) return;
    stage.lastViewModePropRef.current = normalizedExternalMode;
    applyViewMode(normalizedExternalMode);
  }, [applyViewMode, stage.externalViewMode]);
  return { applyViewMode, handleSetPivotMode };
}

/** Ignore equivalent host re-renders so they cannot overwrite local edits. */
export function useExternalConfig<T>(
  external: unknown, normalized: T, last: MutableRefObject<string | null>,
  setValue: Dispatch<SetStateAction<T>>, fallback: T,
) {
  useEffect(() => {
    if (external === undefined) return;
    const serialized = JSON.stringify(normalized);
    if (serialized === last.current) return;
    last.current = serialized;
    setValue(previous => JSON.stringify(previous || fallback) === serialized ? previous : normalized);
  }, [external, normalized, last, setValue, fallback]);
}
