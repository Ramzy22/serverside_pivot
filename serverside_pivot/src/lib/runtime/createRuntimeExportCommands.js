import { exportPivotTable, exportPivotTableCsv } from '../utils/exportUtils';

/** @type {any} */
const terminalExportPhases = new Set(['cancelled', 'completed', 'failed', 'interrupted']);

/** What the user reads when an export is refused or fails, by the server's code. @type {Record<string, string>} */
const exportFailureReasons = {
  PIVOT_EXPORT_MAX_ROWS: 'Export limit exceeded (row count). Narrow the selection and export again.',
  PIVOT_EXPORT_MAX_BYTES: 'Export limit exceeded (file size). Narrow the selection and export again.',
  export_too_many_columns: 'This pivot has too many columns to export. Filter the field in columns, or move it to rows, then export again.',
  export_unsupported_calculation: 'Formulas and calculated values, such as a percentage of the total, cannot be exported yet. Remove them, then export again.',
  export_unsupported_layout: 'This layout cannot be exported in full. If the value fields are on rows or in a report, use the standard pivot layout, then export again.',
  export_layout_changed: 'The pivot changed during the export. Export again.',
};
/** The same request can only succeed again for these. @type {any} */
const retryableExportReasons = new Set(['export_layout_changed']);

/** One host-neutral owner for export identity, polling, and delivery.  @param {any} [initialPorts] @returns {any} */
function createExportJobController(initialPorts) {
  let ports = initialPorts;
  /** @type {any} */
  let job = null;
  /** @type {any} */
  const ownedRequests = new Set();
  /** @param {any} [candidate] @returns {any} */
  const isCurrent = candidate => job === candidate && !candidate.disposed;
  /** @param {any} [candidate] @returns {any} */
  const clearPoll = candidate => {
    clearTimeout(candidate.pollTimer);
    candidate.pollTimer = null;
  };
  /** @param {any} [candidate] @returns {any} */
  const clearRequests = candidate => {
    for (const request of candidate.requests.values()) clearTimeout(request.timer);
    candidate.requests.clear();
  };
  /** @param {any} [candidate] @returns {any} */
  const publish = candidate => {
    if (!isCurrent(candidate)) return;
    const {phase, rowsWritten, bytesWritten, totalRows} = candidate;
    ports.setExportProgress({phase, rowsWritten, bytesWritten, totalRows,
      delivery: candidate.delivery, deliveryFailed: candidate.deliveryFailed,
      reason: candidate.reason, retryable: candidate.retryable,
      percent: totalRows > 0 ? Math.min(100, Math.floor(rowsWritten / totalRows * 100)) : null});
    ports.setIsExporting(candidate.delivery === 'pending' || !terminalExportPhases.has(phase));
  };
  /** @param {any} [candidate] @param {any} [completed] @returns {any} */
  const finishPart = (candidate, completed) => {
    const partId = candidate.payload.partId;
    if (partId && isCurrent(candidate)) ports.setPartModal(/** @param {any} [previous] @returns {any} */ previous => previous && previous.processingPartId === partId
      ? {...previous, processingPartId: null, completedParts: completed ? new Set([...previous.completedParts, partId]) : previous.completedParts}
      : previous);
  };
  /** @param {any} [candidate] @returns {any} */
  const stop = candidate => {
    if (!candidate) return;
    candidate.disposed = true;
    clearPoll(candidate);
    clearRequests(candidate);
    candidate.downloadAbort?.abort();
    if (candidate.downloadUrl) URL.revokeObjectURL(candidate.downloadUrl);
    clearTimeout(candidate.revokeTimer);
  };
  /** @param {any} [candidate] @param {any} [phase] @returns {any} */
  const terminal = (candidate, phase) => {
    candidate.phase = phase;
    clearPoll(candidate); clearRequests(candidate);
    ports.activeExportRequestIdRef.current = null;
    publish(candidate);
    if (phase !== 'completed') finishPart(candidate, false);
  };
  /** @param {any} [candidate] @returns {any} */
  const schedulePoll = candidate => {
    clearPoll(candidate);
    if (isCurrent(candidate) && !terminalExportPhases.has(candidate.phase)) {
      candidate.pollTimer = setTimeout(() => poll(candidate.jobId), 500);
    }
  };
  /** @param {any} [candidate] @param {any} [action] @param {any} [payload] @param {any} [runtimeFields] @param {any} [replayRequestId] @returns {any} */
  const send = (candidate, action, payload, runtimeFields = {}, replayRequestId = null) => {
    clearPoll(candidate);
    /** @type {any} */
    let requestId;
    try {
      requestId = ports.dispatch(payload, runtimeFields, replayRequestId);
    } catch (error) {
      if (action === 'start') {
        candidate.pollTimer = setTimeout(() => send(candidate, 'start', payload, runtimeFields, candidate.startRequestId), 500);
        return;
      }
      if (candidate.cancelRequested && candidate.jobId) schedulePoll(candidate);
      else terminal(candidate, 'failed');
      return;
    }
    ownedRequests.add(requestId);
    // Bound historical correlation while preserving the latest generation.
    if (ownedRequests.size > 1024) ownedRequests.delete(ownedRequests.values().next().value);
    /** @type {any} */
    const timer = setTimeout(() => {
      if (!isCurrent(candidate) || !candidate.requests.has(requestId)) return;
      /** @type {any} */
      const timedOut = candidate.requests.get(requestId);
      timedOut.expired = true;
      // Keep correlation for a late authoritative response. Dash callbacks can
      // arrive after the client deadline, even when the server job completed.
      if (candidate.requests.size > 128) {
        const oldestExpired = [...candidate.requests].find(([, pending]) => pending.expired)?.[0];
        if (oldestExpired !== undefined) candidate.requests.delete(oldestExpired);
      }
      // A lost cancel response cannot establish server cleanup. Keep asking.
      if (action === 'start' && !candidate.jobId) {
        send(candidate, 'start', candidate.payload, candidate.runtimeFields, candidate.startRequestId);
      } else if (candidate.jobId) schedulePoll(candidate);
      else terminal(candidate, 'interrupted');
    }, 15000);
    candidate.requests.set(requestId, {action, timer});
    return requestId;
  };
  /** @param {any} [jobId] @returns {any} */
  const poll = jobId => {
    if (!job || !isCurrent(job) || job.jobId !== jobId || terminalExportPhases.has(job.phase)) return;
    if ([...job.requests.values()].some(request => !request.expired && (request.action === 'status' || request.action === 'cancel'))) return;
    return send(job, 'status', {action: 'status', jobId, table: job.payload.table});
  };
  /** @param {any} [jobId] @returns {any} */
  const cancel = jobId => {
    if (job && isCurrent(job) && job.delivery === 'pending') return true;
    if (!job || !isCurrent(job) || terminalExportPhases.has(job.phase) || (jobId && job.jobId !== jobId)) return false;
    if (job.cancelRequested) return true;
    job.cancelRequested = true;
    job.phase = 'cancelling';
    // Retire reads dispatched before the cancellation decision. The cancel
    // reply and subsequent polls are the authoritative server observations.
    for (const [requestId, request] of job.requests) {
      if (request.action === 'status') {
        clearTimeout(request.timer); job.requests.delete(requestId);
      }
    }
    clearPoll(job); publish(job);
    if (job.jobId) send(job, 'cancel', {action: 'cancel', jobId: job.jobId, table: job.payload.table});
    return true;
  };
  /** @param {any} [payload] @param {any} [runtimeFields] @returns {any} */
  const start = (payload, runtimeFields = {}) => {
    if (job && isCurrent(job) && !terminalExportPhases.has(job.phase)) return job.startRequestId;
    stop(job);
    job = {payload: {...payload, action: 'start'}, runtimeFields, phase: 'queued', jobId: null,
      rowsWritten: 0, bytesWritten: 0, totalRows: null, requests: new Map(), cancelRequested: false,
      startRequestId: ports.allocateRequestId()};
    if (payload.partId) ports.setPartModal(/** @param {any} [previous] @returns {any} */ previous => previous ? {...previous, processingPartId: payload.partId} : previous);
    ports.pendingCopyIntentRef.current = null;
    publish(job);
    return send(job, 'start', job.payload, runtimeFields, job.startRequestId);
  };
  /** @param {any} [candidate] @param {any} [payload] @param {any} [delivery] @returns {Promise<any>} */
  const download = async (candidate, payload, delivery) => {
    const ref = payload.payloadRef;
    candidate.downloadAbort = new AbortController();
    try {
      if (!ref || !ref.url) throw new Error('Missing completed export payload.');
      const blob = await delivery.fetchExportPayload(ref, {signal: candidate.downloadAbort.signal});
      if (!isCurrent(candidate) || candidate.downloadAbort.signal.aborted) return;
      candidate.downloadUrl = URL.createObjectURL(blob);
      delivery.triggerExportDownload(candidate.downloadUrl, ref.filename || (candidate.payload.format === 'csv' ? 'pivot.csv' : 'pivot.xlsx'));
      candidate.revokeTimer = setTimeout(() => {
        URL.revokeObjectURL(candidate.downloadUrl); candidate.downloadUrl = null;
      }, 1000);
      finishPart(candidate, true);
      candidate.delivery = 'delivered';
      publish(candidate);
      delivery.showNotification(`Downloaded ${candidate.rowsWritten} rows`, 'success');
    } catch (error) {
      if (!isCurrent(candidate) || candidate.downloadAbort.signal.aborted) return;
      // Server completion is truthful even when browser delivery fails.
      candidate.delivery = 'failed';
      candidate.deliveryFailed = true;
      publish(candidate);
      finishPart(candidate, false);
      delivery.showNotification('Export download failed. Retry the export.', 'error');
    }
  };
  return {
    /** @param {any} [nextPorts] @returns {any} */
    configure: nextPorts => {ports = nextPorts;}, start, poll, cancel,
    retry: () => job && start(job.payload, job.runtimeFields),
    dismiss: () => {
      if (job?.delivery === 'pending') return;
      stop(job); job = null; ports.setExportProgress(null); ports.setIsExporting(false);
    },
    dispose: () => {stop(job);},
    /** @param {any} [response] @param {any} [delivery] @returns {any} */
    handleResponse: (response, delivery) => {
      const requestId = response.requestId;
      if (!ownedRequests.has(requestId)) return false;
      const candidate = job;
      if (!candidate || !isCurrent(candidate) || terminalExportPhases.has(candidate.phase)) return true;
      /** @type {any} */
      const payload = response.payload || {};
      /** @type {any} */
      const request = candidate.requests.get(requestId) || (
        !candidate.cancelRequested && response.status === 'export_job'
        && payload.phase === 'completed' && candidate.jobId === payload.jobId
        ? {action: 'status', timer: null} : null);
      if (!request) return true;
      clearTimeout(request.timer); candidate.requests.delete(requestId);
      if (response.status !== 'export_job') {
        const reasonCode = payload.limitCode || payload.code;
        const reason = exportFailureReasons[reasonCode];
        if (reason) {
          // The server refused the export: final, never retried by itself.
          candidate.reason = reason;
          candidate.retryable = retryableExportReasons.has(reasonCode);
          terminal(candidate, 'failed');
          if (delivery && delivery.showNotification) delivery.showNotification(candidate.reason, 'error');
          return true;
        }
        if (candidate.cancelRequested && payload.code !== 'export_job_not_found') schedulePoll(candidate);
        else terminal(candidate, payload.code === 'export_job_not_found' ? 'interrupted' : 'failed');
        return true;
      }
      if (!payload.jobId || (candidate.jobId && candidate.jobId !== payload.jobId)) return true;
      candidate.jobId = payload.jobId;
      candidate.rowsWritten = Math.max(candidate.rowsWritten, Number(payload.rowsWritten) || 0);
      candidate.bytesWritten = Math.max(candidate.bytesWritten, Number(payload.bytesWritten) || 0);
      candidate.totalRows = Number.isFinite(payload.totalRows) && payload.totalRows >= candidate.rowsWritten ? payload.totalRows : null;
      if (candidate.cancelRequested && (request.action === 'start' ||
          request.action === 'status' && ['queued', 'running'].includes(payload.phase)) && !terminalExportPhases.has(payload.phase)) {
        // A timeout or failed dispatch may mean the first cancel never reached
        // the server. Repeat the idempotent action until its state acknowledges it.
        send(candidate, 'cancel', {action: 'cancel', jobId: candidate.jobId, table: candidate.payload.table});
      }
      if (terminalExportPhases.has(payload.phase)) {
        if (payload.phase === 'completed') candidate.delivery = 'pending';
        terminal(candidate, payload.phase);
        if (payload.phase === 'completed') void download(candidate, payload, delivery);
        return true;
      }
      if (!candidate.cancelRequested && payload.phase === 'running') candidate.phase = 'running';
      if (payload.phase === 'cancelling') {candidate.phase = 'cancelling'; candidate.cancelRequested = true;}
      publish(candidate);
      if (![...candidate.requests.values()].some(pending => !pending.expired && pending.action === 'cancel')) schedulePoll(candidate);
      return true;
    },
  };
}

/**
 * Creates the export request and download commands for the workspace.
 *
 * Payload construction lives in useRuntimeClipboardExportPresentation. This
 * module owns only command flow: request IDs, cancellation, part scheduling,
 * and the client-side XLSX/CSV fallback.
  @param {any} p0 @returns {any} */
export function createRuntimeExportCommands({
  abortGenerationRef,
  activeExportRequestIdRef,
  buildExportStyleProfile,
  cancelledExportRequestIdsRef,
  clientInstanceRef,
  COPY_ROW_LIMIT,
  dispatchServerSideRuntimeSetProps,
  EXPORT_ROW_LIMIT,
  exportRequestSequenceRef,
  exportJobControllerRef = {current: null},
  getDisplayHeaderTextForColumn,
  getDisplayHeaderTextStackForColumn,
  getDisplayRows,
  getExportCellDisplayValue,
  getExportColumns,
  getExportHeaderLabel,
  getExportRawCellValue,
  getServerExportColumnTarget,
  layoutMode,
  mergedHeaderSeparator,
  partModal,
  pendingCopyIntentRef,
  rowCount,
  serverSide,
  setExportProgress,
  setIsCopying,
  setIsExporting,
  setPartModal,
  table,
  tableName,
  theme,
  xlsxLargeNumbers,
}) {
  /** @param {any} [columnTarget] @returns {any} */
  const getServerExportStyleIds = columnTarget => {
    if (columnTarget && Array.isArray(columnTarget.colIds) && columnTarget.colIds.length > 0) return columnTarget.colIds;
    return columnTarget && Array.isArray(columnTarget.knownColIds) ? columnTarget.knownColIds : [];
  };

  /** @param {any} p0 @returns {any} */
  const buildServerExportPayload = ({
    format, includeHeaders, rowStart, rowEnd, columnTarget, styleOptions,
    partId, partLabel, colStart = null, colEnd = null, allRows = false,
  }) => {
    /** @type {Record<string, any>} */
    const payload = {
      format,
      includeHeaders,
      table: tableName,
      // The server cannot infer layout from the state override. Send it
      // explicitly so hierarchy, outline, and tabular exports project the
      // same rows as the active grid.
      layout_mode: layoutMode,
      rowStart,
      rowEnd,
      allRows: Boolean(allRows),
      style: buildExportStyleProfile(getServerExportStyleIds(columnTarget), styleOptions),
    };
    if (format === 'xlsx' && xlsxLargeNumbers !== undefined) payload.xlsxLargeNumbers = xlsxLargeNumbers;
    if (partId) payload.partId = partId;
    if (partLabel) payload.partLabel = partLabel;
    if (columnTarget && Array.isArray(columnTarget.colIds) && columnTarget.colIds.length > 0) payload.colIds = columnTarget.colIds;
    if (Number.isFinite(colStart) && Number.isFinite(colEnd) && colEnd >= colStart) {
      payload.col_start = colStart;
      payload.col_end = colEnd;
    }
    return payload;
  };

  /** @returns {any} */
  const allocateRequestId = () => {
    exportRequestSequenceRef.current += 1;
    return `export:${clientInstanceRef.current}:${Date.now()}:${exportRequestSequenceRef.current}`;
  };
  /** @param {any} [payload] @param {any} [runtimeFields] @param {any} [replayRequestId] @returns {any} */
  const dispatchServerExportRequest = (payload, runtimeFields = {}, replayRequestId = null) => {
    /** @type {any} */
    const requestId = replayRequestId || allocateRequestId();
    activeExportRequestIdRef.current = requestId;
    dispatchServerSideRuntimeSetProps({
      runtimeRequest: {
        schemaVersion: 1, kind: 'export', requestId, abort_generation: abortGenerationRef.current,
        ...runtimeFields, payload,
      },
    });
    return requestId;
  };

  /** @type {Record<string, any>} */
  const jobPorts = {dispatch: dispatchServerExportRequest, allocateRequestId, activeExportRequestIdRef, pendingCopyIntentRef,
    setExportProgress, setIsExporting, setPartModal};
  if (!exportJobControllerRef.current) exportJobControllerRef.current = createExportJobController(jobPorts);
  const jobs = exportJobControllerRef.current;
  jobs.configure(jobPorts);
  /** @param {any} [format] @param {any} [scope] @returns {any} */
  const startExportJob = (format = 'xlsx', scope = {}) => {
    if (format !== 'xlsx' && format !== 'csv') throw new TypeError('Export format must be either xlsx or csv.');
    /** @type {any} */
    const allRows = scope.allRows !== false;
    return jobs.start(buildServerExportPayload({format, includeHeaders: true,
      rowStart: 0, rowEnd: rowCount, columnTarget: getServerExportColumnTarget({currentTable: !allRows}),
      styleOptions: {withHeaders: true, mergedHeaders: true}, ...scope, allRows}));
  };

  /** @returns {any} */
  const cancelActiveExportRequest = () => {
    if (jobs.cancel()) return;
    jobs.dismiss();
    const activeRequestId = activeExportRequestIdRef.current;
    if (activeRequestId) {
      cancelledExportRequestIdsRef.current.add(activeRequestId);
      activeExportRequestIdRef.current = null;
    }
    pendingCopyIntentRef.current = null;
    setIsExporting(false); setIsCopying(false); setExportProgress(null); setPartModal(null);
  };

  /** @param {any} [p0] @returns {any} */
  const copyServerTableToClipboard = ({
    allRows = false,
    withHeaders = true,
    mergedHeaders = false,
  } = {}) => {
    /** @type {any} */
    const columnTarget = getServerExportColumnTarget({ currentTable: !allRows });
    // Current-table rows have an exact visible count and can be safely split.
    // An all-records request deliberately asks the backend to expand every
    // branch, so the visible count is not a valid partition boundary.
    if (!allRows && rowCount > COPY_ROW_LIMIT) {
      setPartModal({
        mode: 'copy', copyIntent: { allRows, withHeaders, mergedHeaders, mergedHeaderSeparator, richHtml: true },
        rowsPerPart: COPY_ROW_LIMIT, colsPerPart: columnTarget.totalCols, totalRows: rowCount, totalCols: columnTarget.totalCols,
        visibleColIds: columnTarget.colIds, knownColIds: columnTarget.knownColIds, columnMode: columnTarget.mode,
        processingPartId: null, completedParts: new Set(),
      });
      return;
    }
    pendingCopyIntentRef.current = { allRows, withHeaders, mergedHeaders, mergedHeaderSeparator, richHtml: true };
    setIsCopying(true);
    dispatchServerExportRequest(buildServerExportPayload({
      format: 'html', includeHeaders: withHeaders, rowStart: 0, rowEnd: rowCount, columnTarget,
      styleOptions: { withHeaders, mergedHeaders }, allRows,
    }));
  };

  // These names are deliberately about the user's intent. A current-table
  // copy preserves the current expansion, sort, filters, and layout through
  // the state_override injected by the command runtime. An all-records copy
  // opts into the backend's full-hierarchy path, including collapsed rows.
  /** @param {any} [withHeaders] @param {any} [mergedHeaders] @returns {any} */
  const copyCurrentTableToClipboard = (withHeaders = true, mergedHeaders = false) => {
    copyServerTableToClipboard({ allRows: false, withHeaders, mergedHeaders });
  };

  /** @param {any} [withHeaders] @param {any} [mergedHeaders] @returns {any} */
  const copyAllRecordsToClipboard = (withHeaders = true, mergedHeaders = false) => {
    copyServerTableToClipboard({ allRows: true, withHeaders, mergedHeaders });
  };

  /** @param {any} [format] @returns {any} */
  const exportPivot = (format = 'xlsx') => {
    if (format !== 'xlsx' && format !== 'csv') {
      throw new TypeError('Export format must be either xlsx or csv.');
    }
    if (serverSide) {
      /** @type {any} */
      const columnTarget = getServerExportColumnTarget();
      if (rowCount > EXPORT_ROW_LIMIT) {
        setPartModal({
          mode: 'export', copyIntent: null, rowsPerPart: EXPORT_ROW_LIMIT, colsPerPart: columnTarget.totalCols,
          totalRows: rowCount, totalCols: columnTarget.totalCols, visibleColIds: columnTarget.colIds,
          knownColIds: columnTarget.knownColIds, columnMode: columnTarget.mode, exportFormat: format,
          processingPartId: null, completedParts: new Set(),
        });
        return;
      }
      startExportJob(format, {columnTarget, allRows: true});
      return;
    }

    setIsExporting(true); setExportProgress(null);
    // Defer export one tick so the overlay renders before loading and building
    // the on-demand writer.
    setTimeout(async () => {
      try {
        /** @type {any} */
        const displayRows = getDisplayRows();
        /** @type {any} */
        const exportWriter = format === 'csv' ? exportPivotTableCsv : exportPivotTable;
        await exportWriter(table, rowCount, displayRows.length > 0 ? displayRows : null, {
          filename: format === 'csv' ? 'pivot.csv' : 'pivot.xlsx', columns: getExportColumns(),
          /** @param {any} [column] @returns {any} */
          getHeaderLabel: column => getExportHeaderLabel(column, true, mergedHeaderSeparator),
          /** @param {any} [column] @returns {any} */
          getHeaderStack: column => getDisplayHeaderTextStackForColumn(column),
          getCellValue: getExportCellDisplayValue, getCellRawValue: getExportRawCellValue,
          /** @param {any} [column] @returns {any} */
          isHierarchyCol: column => !!(column && column.id === 'hierarchy'),
          /** @param {any} [column] @returns {any} */
          isHeaderTotalCol: column => {
            /** @type {any} */
            const parentText = column && column.parent ? getDisplayHeaderTextForColumn(column.parent) : '';
            return !!(parentText && (parentText === 'Grand Total' || String(parentText).startsWith('Grand Total')));
          },
          /** @param {any} [rowLike] @returns {any} */
          isTotalRow: rowLike => {
            /** @type {any} */
            const data = (rowLike && rowLike.original !== undefined ? rowLike.original : rowLike) || {};
            return !!(data._isTotal || data.__isGrandTotal__ || data._path === '__grand_total__' || data._id === 'Grand Total');
          },
          /** @param {any} [column] @returns {any} */
          isTotalCol: column => {
            /** @type {any} */
            const parentText = column && column.parent ? getDisplayHeaderTextForColumn(column.parent) : '';
            return !!(parentText && (parentText === 'Grand Total' || String(parentText).startsWith('Grand Total')));
          },
          themeColors: theme,
          xlsxLargeNumbers,
        });
      } finally {
        setIsExporting(false); setExportProgress(null);
      }
    }, 50);
  };

  /** @param {any} [rowBatch] @param {any} [colBatch] @returns {any} */
  const dispatchExportPart = (rowBatch, colBatch) => {
    if (!partModal) return;
    const { mode, copyIntent, rowsPerPart, colsPerPart, totalRows, totalCols, visibleColIds, knownColIds, columnMode, exportFormat = 'xlsx' } = partModal;
    /** @type {any} */
    const rowStart = rowBatch * rowsPerPart;
    /** @type {any} */
    const rowEnd = Math.min(rowStart + rowsPerPart, totalRows);
    /** @type {any} */
    const colStart = colBatch * colsPerPart;
    /** @type {any} */
    const colEnd = Math.min(colStart + colsPerPart, totalCols);
    /** @type {any} */
    const colBatches = colsPerPart < totalCols ? Math.ceil(totalCols / colsPerPart) : 1;
    /** @type {any} */
    const useIdColumns = Array.isArray(visibleColIds) && visibleColIds.length > 0;
    /** @type {any} */
    const colIds = useIdColumns ? visibleColIds.slice(colStart, colEnd) : null;
    /** @type {any} */
    const useColumnWindow = !useIdColumns && columnMode === 'window' && colBatches > 1;
    const partId = `r${rowBatch}_c${colBatch}`;
    /** @type {any} */
    const partLabel = colBatches > 1 ? `rows${rowStart + 1}-${rowEnd}_cols${colStart + 1}-${colEnd}` : `rows${rowStart + 1}-${rowEnd}`;
    setPartModal(/** @param {any} [previous] @returns {any} */ previous => previous ? { ...previous, processingPartId: partId } : null);
    pendingCopyIntentRef.current = mode === 'copy' ? copyIntent : null;
    /** @type {any} */
    const isCopyMode = mode === 'copy';
    /** @type {Record<string, any>} */
    const partColumnTarget = { mode: useIdColumns ? 'ids' : 'window', colIds, knownColIds: Array.isArray(knownColIds) ? knownColIds : [] };
    /** @type {any} */
    const runtimeFields = useColumnWindow ? { col_start: colStart, col_end: colEnd - 1 } : {};
    /** @type {any} */
    const payload = buildServerExportPayload({
      format: isCopyMode ? 'html' : exportFormat, includeHeaders: isCopyMode ? !!(copyIntent && copyIntent.withHeaders) : true,
      rowStart, rowEnd, columnTarget: partColumnTarget, partId, partLabel,
      colStart: useColumnWindow ? colStart : null, colEnd: useColumnWindow ? colEnd - 1 : null,
      styleOptions: { withHeaders: isCopyMode ? !!(copyIntent && copyIntent.withHeaders) : true, mergedHeaders: isCopyMode ? !!(copyIntent && copyIntent.mergedHeaders) : true },
      allRows: false,
    });
    if (isCopyMode) dispatchServerExportRequest(payload, runtimeFields);
    else jobs.start(payload, runtimeFields);
  };

  return {
    buildServerExportPayload, cancelActiveExportRequest, copyAllRecordsToClipboard,
    copyCurrentTableToClipboard,
    dispatchExportPart, dispatchServerExportRequest, exportPivot, getServerExportStyleIds,
    startExportJob, pollExportJob: jobs.poll, cancelExportJob: jobs.cancel,
    retryExportJob: jobs.retry, dismissExportJob: jobs.dismiss,
  };
}
