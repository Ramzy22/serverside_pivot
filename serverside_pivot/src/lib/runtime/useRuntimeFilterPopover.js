import { useCallback, useEffect, useRef } from 'react';
import { createRuntimeRequest } from './runtimeContract';
import { filterOptionRequestId } from './filterOptionRequests';

const FILTER_OPTION_PAGE_SIZE = 250;

/**
 * Owns filter-popover state transitions and its server option request.
 * The request is emitted as the V1 runtime envelope before it crosses the
 * legacy state-override adapter.
  @param {any} p0 @returns {any} */
export function useRuntimeFilterPopover({
  activeFilterCol,
  dispatchServerSideRuntimeSetProps,
  filterOptionMeta,
  filterOptions,
  pendingServerFilterOptionsRef,
  serverSide,
  setActiveFilterCol,
  setFilterAnchorEl,
  setFilters,
  setTransportFilterOptionMetaState,
  showFilters,
}) {
  const searchSequence = useRef(0);
  /** @type {(...args: any[]) => any} */
  const handleHeaderFilter = useCallback((columnId, filterValue) => {
    setFilters(/** @param {any} [previous] @returns {any} */ previous => {
      /** @type {Record<string, any>} */
      const next = { ...previous };
      if (filterValue === null || filterValue.conditions.length === 0) delete next[columnId];
      else next[columnId] = filterValue;
      return next;
    });
  }, [setFilters]);

  /** @type {(...args: any[]) => any} */
  const requestFilterOptions = useCallback((columnId, options = {}) => {
    if (!serverSide || !columnId) return false;
    /** @type {any} */
    const search = options && options.search !== undefined && options.search !== null ? String(options.search) : '';
    /** @type {any} */
    const requestedOffset = Number(options && options.offset);
    /** @type {any} */
    const offset = Number.isFinite(requestedOffset) && requestedOffset > 0 ? Math.floor(requestedOffset) : 0;
    const limit = FILTER_OPTION_PAGE_SIZE;
    const requests = pendingServerFilterOptionsRef.current ??= new Map();
    const pending = requests.get(columnId);
    if (pending && pending.search === search && pending.offset === offset) return false;
    /** @type {any} */
    const previousMeta = filterOptionMeta && filterOptionMeta[columnId] ? filterOptionMeta[columnId] : null;
    if (offset === 0 && Object.prototype.hasOwnProperty.call(filterOptions || {}, columnId) && previousMeta && previousMeta.search === search && !previousMeta.loading && !previousMeta.failed) {
      return false;
    }
    const nonce = filterOptionRequestId(++searchSequence.current);
    requests.set(columnId, {columnId, search, offset, requestId: nonce});
    setTransportFilterOptionMetaState(/** @param {any} [previous] @returns {any} */ previous => ({
      ...(previous || {}),
      [columnId]: {
        ...(previous && previous[columnId] || {}),
        search,
        offset,
        limit,
        loading: true,
        failed: false,
      },
    }));
    dispatchServerSideRuntimeSetProps({
      runtimeRequest: createRuntimeRequest({
        kind: 'filter_options',
        requestId: nonce,
        payload: { columnId, search, offset, limit, nonce },
      }),
    });
    return true;
  }, [dispatchServerSideRuntimeSetProps, filterOptionMeta, filterOptions, pendingServerFilterOptionsRef, serverSide, setTransportFilterOptionMetaState]);

  /** @type {(...args: any[]) => any} */
  const handleFilterClick = useCallback((event, columnId) => {
    if (!showFilters) return;
    event.stopPropagation();
    setActiveFilterCol(columnId);
    setFilterAnchorEl(event.currentTarget);
    requestFilterOptions(columnId);
  }, [requestFilterOptions, setActiveFilterCol, setFilterAnchorEl, showFilters]);

  useEffect(() => {
    if (!serverSide || !activeFilterCol) return;
    if (filterOptions && filterOptions[activeFilterCol]) return;
    if (pendingServerFilterOptionsRef.current?.has(activeFilterCol)) return;
    if (filterOptionMeta?.[activeFilterCol]?.failed) return;
    requestFilterOptions(activeFilterCol);
  }, [activeFilterCol, filterOptionMeta, filterOptions, pendingServerFilterOptionsRef, requestFilterOptions, serverSide]);

  /** @type {(...args: any[]) => any} */
  const closeFilterPopover = useCallback(() => {
    setActiveFilterCol(null);
    setFilterAnchorEl(null);
  }, [setActiveFilterCol, setFilterAnchorEl]);

  return {
    closeFilterPopover,
    handleFilterClick,
    handleHeaderFilter,
    requestFilterOptions,
  };
}
