import { useEffect, useMemo, useRef, useState } from 'react';
import { gridPathKey, readGridPathKey } from './rowIdentity';
import {
    buildPivotRowIndex, numericRowAggregates, updatePivotExpansion,
    type PivotApi, type PivotExpansion, type PivotRowEntry, type PivotRowOptions, type PivotRowNode, type PivotRowPath,
} from './pivotRowNodes';

interface PivotRowApiSource {
    options?: PivotRowOptions;
    entries: readonly PivotRowEntry[];
    rowFields: readonly string[];
    groupAllowUnbalanced: boolean;
    expansion: PivotExpansion;
    setExpansion: (state: PivotExpansion) => void;
    setAllExpanded: (expanded: boolean) => void;
    scrollTo: (id: string) => boolean;
    scrollToIndex?: (index: number) => void;
    refresh: (ids?: string[]) => void;
    scope: string;
    defaultsReady: boolean;
    navigationScope: string;
    navigationReady: boolean;
}

export function usePivotRowApi(source: PivotRowApiSource) {
    const { options, entries, rowFields, groupAllowUnbalanced, scope } = source;
    const nodes = useMemo(() => buildPivotRowIndex(entries, rowFields, groupAllowUnbalanced), [entries, rowFields, groupAllowUnbalanced]);
    const [internalSelection, setInternalSelection] = useState<string[]>([]);
    const [renderRevision, redraw] = useState(0);
    const selectedIds = options?.selectedRowIds ?? internalSelection;
    const selected = useMemo(() => new Set(selectedIds), [selectedIds]);
    const latest = useRef({ source, nodes, selectedIds });
    latest.current = { source, nodes, selectedIds };
    const [pendingVisibility, setPendingVisibility] = useState<{ target: string | PivotRowPath; scope: string }>();
    const evaluatedDefaults = useRef({ scope, groups: new Set<string>() });
    const expansionRule = options?.isGroupOpenByDefault;
    const defaultDepth = options?.groupDefaultExpanded ?? 0;
    const { hierarchyInnerRenderer, headerRenderer, cellRenderers, getCellClass, getRowAttributes, getRowClass } = options ?? {};

    const presentation = useMemo(() => {
        if (!hierarchyInnerRenderer && !headerRenderer && !cellRenderers && !getCellClass && !getRowClass && !getRowAttributes) return undefined;
        const numericRows = new WeakMap<PivotRowNode, Record<string, number>>();
        const styledRows = new WeakMap<PivotRowNode, Record<string, string>>();

        return {
            nodes, hierarchyInnerRenderer, headerRenderer, cellRenderers,
            getCellClass: getCellClass && ((node: PivotRowNode, colId: string, value: unknown) => {
                let row = numericRows.get(node);
                if (!row) {
                    row = numericRowAggregates(node);
                    numericRows.set(node, row);
                }
                return getCellClass({ node, colId, value, row });
            }),
            getRowProps: (getRowClass || getRowAttributes) && ((id: string) => {
                const node = nodes.get(id);
                if (!node) return {};
                const existing = styledRows.get(node);
                if (existing) return existing;
                const classes = getRowClass?.(node);
                const className = Array.isArray(classes) ? classes.filter(Boolean).join(' ') : classes;
                const props: Record<string, string> = className ? { className } : {};
                for (const [name, value] of Object.entries(getRowAttributes?.(node) ?? {})) {
                    if (/^data-[\w.:-]+$/.test(name) && typeof value === 'string') props[name] = value;
                }
                styledRows.set(node, props);
                return props;
            }),
        };
    }, [nodes, hierarchyInnerRenderer, headerRenderer, cellRenderers, getCellClass, getRowClass, getRowAttributes]);

    useEffect(() => {
        if (evaluatedDefaults.current.scope !== scope) evaluatedDefaults.current = { scope, groups: new Set() };
        if (!source.defaultsReady || (!expansionRule && (!Number.isInteger(defaultDepth) || defaultDepth < -1 || defaultDepth === 0))) return;
        const { expansion, setExpansion } = latest.current.source;
        if (expansion === true || (expansion && expansion.__ALL__ === true)) return;
        if (!expansionRule && defaultDepth === -1) {
            if ([...nodes.values()].some(node => node.group)) setExpansion({ ...expansion, __ALL__: true });
            return;
        }
        const open: string[] = [];
        for (const node of nodes.values()) {
            if (!node.group || evaluatedDefaults.current.groups.has(node.id)) continue;
            evaluatedDefaults.current.groups.add(node.id);
            if (node.expanded || (expansion && Object.prototype.hasOwnProperty.call(expansion, node.id))) continue;
            if (expansionRule ? expansionRule(node) : node.level < defaultDepth) open.push(node.id);
        }
        if (open.length) setExpansion(updatePivotExpansion(expansion, open, true));
    }, [defaultDepth, expansionRule, nodes, scope, source.defaultsReady]);

    const actions = useMemo(() => {
        const resolve = (idOrPath: string | PivotRowPath): PivotRowNode | undefined => {
            const index = latest.current.nodes;
            if (typeof idOrPath === 'string') return index.get(idOrPath);
            const key = JSON.stringify(idOrPath);
            return Array.from(index.values()).find(node => !node.total && JSON.stringify(node.path) === key);
        };
        const selectedRows = (ids: readonly string[]) => ids.flatMap(id => {
            const node = latest.current.nodes.get(id);
            return node ? [node] : [];
        });
        const selectRows = (ids: string[]) => {
            const state = latest.current;
            const next = [...new Set(ids)];
            if (next.length === state.selectedIds.length && next.every((id, index) => id === state.selectedIds[index])) return;
            if (state.source.options?.selectedRowIds === undefined) {
                state.selectedIds = next;
                setInternalSelection(next);
            }
            state.source.options?.onSelectionChanged?.(selectedRows(next));
        };
        const setRowExpanded = (idOrPath: string | PivotRowPath, expanded: boolean) => {
            const node = resolve(idOrPath);
            if (node?.total || (node?.leaf && !expanded)) return;
            const path = node?.path ?? (Array.isArray(idOrPath) ? idOrPath : []);
            if (path.length === 0 && !node) return;
            const { groupAllowUnbalanced, expansion, setExpansion } = latest.current.source;
            const keys = path.flatMap((part, index) => {
                if (node && index === path.length - 1) return [node.id];
                if (groupAllowUnbalanced && part === null) return [];
                const ancestor = path.slice(0, index + 1);
                const prefix = groupAllowUnbalanced ? ancestor.filter(value => value !== null) : ancestor;
                return [resolve(ancestor)?.id ?? gridPathKey(prefix)];
            });
            if (keys.length === 0 && node) keys.push(node.id);
            if (node?.leaf) keys.pop();
            if (keys.length) setExpansion(updatePivotExpansion(expansion, keys, expanded));
        };
        const api: PivotApi = {
            getRowNode: id => latest.current.nodes.get(id),
            forEachNode: fn => latest.current.nodes.forEach(node => fn(node)),
            setRowExpanded,
            expandAll: () => latest.current.source.setAllExpanded(true),
            collapseAll: () => latest.current.source.setAllExpanded(false),
            ensureRowVisible: idOrPath => {
                const { source } = latest.current;
                const node = resolve(idOrPath);
                if (node && source.scrollTo(node.id)) {
                    setPendingVisibility(undefined);
                    return;
                }
                setPendingVisibility({ target: idOrPath, scope: source.navigationScope });
                const path = node?.path ?? (Array.isArray(idOrPath) ? idOrPath : readGridPathKey(idOrPath) ?? idOrPath.split('|||'));
                const ancestors = path.slice(0, -1);
                if (source.groupAllowUnbalanced) {
                    while (ancestors.length && ancestors[ancestors.length - 1] === null) ancestors.pop();
                }
                if (ancestors.length) setRowExpanded(ancestors, true);
            },
            selectRows,
            getSelectedRows: () => selectedRows(latest.current.selectedIds),
            refreshCells: ids => {
                latest.current.source.refresh(ids);
                redraw(value => value + 1);
            },
            async aggregate(query) {
                const analysis = latest.current.source.options?.analysis;
                if (!analysis) throw new Error('Aggregate queries require a PivotWorkspace.');
                const node = query.rowId ? api.getRowNode(query.rowId) : undefined;
                return analysis.aggregate({ ...query, path: query.path ?? node?.path });
            },
            async cellHistory(id, colId, options) {
                const analysis = latest.current.source.options?.analysis;
                if (!analysis) throw new Error('Cell history requires a PivotWorkspace.');
                return analysis.cellHistory(id, colId, options, api.getRowNode(id)?.path);
            },
        };
        const click = (id: string, colId: string, value: unknown, event: MouseEvent) => {
            const node = api.getRowNode(id);
            const options = latest.current.source.options;
            if (!node || !options) return;
            options.onCellClicked?.({ node, colId, value, event });
            if (event.ctrlKey || event.metaKey) {
                const ids = latest.current.selectedIds;
                selectRows(ids.includes(id) ? ids.filter(selectedId => selectedId !== id) : [...ids, id]);
            } else {
                selectRows([id]);
            }
            options.onRowClicked?.({ node, event });
        };
        return { api, click, resolve };
    }, []);

    const analysis = options?.analysis;
    const pendingLoadedRowId = pendingVisibility && actions.resolve(pendingVisibility.target)?.id;
    useEffect(() => {
        if (!pendingVisibility) return;
        if (pendingVisibility.scope !== source.navigationScope) {
            setPendingVisibility(undefined);
            return;
        }
        if (!source.navigationReady) return;
        const current = latest.current.source;
        if (pendingLoadedRowId !== undefined && current.scrollTo(pendingLoadedRowId)) {
            setPendingVisibility(undefined);
            return;
        }
        if (!analysis || !current.scrollToIndex) return;
        const search = new AbortController();
        void analysis.locateRow(pendingVisibility.target, current.expansion, search.signal).then(index => {
            if (!search.signal.aborted && index !== undefined && latest.current.source.navigationScope === pendingVisibility.scope) {
                latest.current.source.scrollToIndex?.(index);
            }
        }).catch(() => {
            // Navigation leaves the viewport in place if the read fails or the row is gone.
        }).finally(() => {
            if (!search.signal.aborted) setPendingVisibility(undefined);
        });
        return () => search.abort();
    }, [analysis, pendingLoadedRowId, pendingVisibility, source.navigationReady, source.navigationScope]);

    const previous = useRef({ nodes, scope });
    useEffect(() => {
        const last = previous.current;
        previous.current = { nodes, scope };
        if (last.scope !== scope) {
            return;
        }
        if (!options?.onRowGroupOpened) return;
        for (const node of nodes.values()) {
            const before = last.nodes.get(node.id);
            if (node.group && before?.group && before.expanded !== node.expanded) {
                options.onRowGroupOpened({ node, expanded: node.expanded });
            }
        }
    }, [actions, nodes, options?.onRowGroupOpened, scope]);

    return { api: actions.api, click: options?.selectOnClick ? actions.click : undefined, selected, renderRevision, presentation };
}
