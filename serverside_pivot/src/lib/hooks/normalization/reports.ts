import type { InteropValue } from '../interop';
import { formatDisplayLabel } from '../../utils/helpers';

export const normalizeReportTopN = (value: InteropValue) => (
    Number.isFinite(Number(value)) && Number(value) > 0
        ? Math.floor(Number(value))
        : null
);

export const normalizeReportNodeValue = (value: InteropValue) => {
    const source = value && typeof value === 'object' ? value : {};
    const normalized = {
        ...source,
        field: typeof source.field === 'string' ? source.field : '',
        label: typeof source.label === 'string' ? source.label : '',
        topN: normalizeReportTopN(source.topN),
        sortBy: typeof source.sortBy === 'string' && source.sortBy.trim()
            ? source.sortBy.trim()
            : null,
        sortDir: source.sortDir === 'asc' ? 'asc' : 'desc',
    };

    const childrenSource = source.childrenByValue && typeof source.childrenByValue === 'object'
        ? source.childrenByValue
        : (
            source.conditionalChildren && typeof source.conditionalChildren === 'object'
                ? source.conditionalChildren
                : null
        );
    if (childrenSource) {
        const normalizedChildrenByValue = Object.entries(childrenSource).reduce<Record<string, InteropValue>>((acc, [key, rule]) => {
            if (key === undefined || key === null) return acc;
            if (String(key) === '*') return acc;
            acc[String(key)] = normalizeReportNodeValue(rule);
            return acc;
        },  ({}));
        if (Object.keys(normalizedChildrenByValue).length > 0) {
            normalized.childrenByValue = normalizedChildrenByValue;
        } else {
            delete normalized.childrenByValue;
        }
    } else {
        delete normalized.childrenByValue;
    }

    const defaultChildSource = source.defaultChild && typeof source.defaultChild === 'object'
        ? source.defaultChild
        : (
            childrenSource && childrenSource['*'] && typeof childrenSource['*'] === 'object'
                ? childrenSource['*']
                : null
        );
    if (defaultChildSource) {
        normalized.defaultChild = normalizeReportNodeValue(defaultChildSource);
    } else {
        delete normalized.defaultChild;
    }

    if (Array.isArray(source.branches)) {
        const normalizedBranches = source.branches
            .filter((branch: InteropValue) => branch && typeof branch === 'object')
            .map((branch: InteropValue) => ({
                ...branch,
                label: typeof branch.label === 'string' ? branch.label : '',
                condition: branch.condition && typeof branch.condition === 'object' ? branch.condition : { op: 'AND', clauses: [] },
                child: branch.child && typeof branch.child === 'object'
                    ? normalizeReportNodeValue(branch.child)
                    : null,
            }));
        if (normalizedBranches.length > 0) {
            normalized.branches = normalizedBranches;
        } else {
            delete normalized.branches;
        }
    } else {
        delete normalized.branches;
    }

    delete normalized.manualRows;

    return normalized;
};

export const convertLegacyLevelsToReportNode = (levels: InteropValue, index = 0, overrideRule: object | null = null) => {
    const baseRule = overrideRule && typeof overrideRule === 'object'
        ? overrideRule
        : (Array.isArray(levels) ? levels[index] : null);
    if (!baseRule || typeof baseRule !== 'object') return null;

    const normalizedBase = normalizeReportNodeValue(baseRule);
    const nextDefaultNode = index + 1 < (Array.isArray(levels) ? levels.length : 0)
        ? convertLegacyLevelsToReportNode(levels, index + 1)
        : null;

    const legacyConditional = baseRule.conditionalChildren && typeof baseRule.conditionalChildren === 'object'
        ? baseRule.conditionalChildren
        : null;

    if (legacyConditional) {
        const childrenByValue = Object.entries(legacyConditional).reduce<Record<string, InteropValue>>((acc, [key, childRule]) => {
            if (key === '*' || !childRule || typeof childRule !== 'object') return acc;

            const childNode = convertLegacyLevelsToReportNode(levels, index + 1, childRule);
            if (childNode) acc[String(key)] = childNode;
            return acc;
        },  ({}));
        if (Object.keys(childrenByValue).length > 0) {
            normalizedBase.childrenByValue = childrenByValue;
        }
        if (legacyConditional['*'] && typeof legacyConditional['*'] === 'object') {
            normalizedBase.defaultChild = convertLegacyLevelsToReportNode(levels, index + 1, legacyConditional['*']);
        } else if (nextDefaultNode) {
            normalizedBase.defaultChild = nextDefaultNode;
        }
    } else if (nextDefaultNode) {
        normalizedBase.defaultChild = nextDefaultNode;
    }

    return normalizedBase;
};

export const normalizeReportDefValue = (value: InteropValue) => {
    const source = value && typeof value === 'object' ? value : {};
    const normalizedLevels = Array.isArray(source.levels)
        ? source.levels.map((level: number) => normalizeReportNodeValue(level))
        : [];

    const normalizedRootFromProp = source.root && typeof source.root === 'object'
        ? normalizeReportNodeValue(source.root)
        : null;

    const normalizedRoot = normalizedRootFromProp && normalizedRootFromProp.field
        ? normalizedRootFromProp
        : (normalizedLevels.length > 0 ? convertLegacyLevelsToReportNode(source.levels) : null);
    return {
        ...source,
        root: normalizedRoot,
        levels: normalizedLevels,
    };
};

export const collectReportFields = (reportDef: InteropValue) => {
    const ordered: InteropValue[] = [];
    const seen = new Set();
    const visit = (node: InteropValue) => {
        if (!node || typeof node !== 'object') return;
        if (node.field && !seen.has(node.field)) {
            seen.add(node.field);
            ordered.push(node.field);
        }
        if (node.defaultChild) visit(node.defaultChild);
        if (Array.isArray(node.branches)) {
            node.branches.forEach((branch: InteropValue) => {
                if (branch && branch.child) visit(branch.child);
            });
        }
        if (node.childrenByValue && typeof node.childrenByValue === 'object') {
            Object.values(node.childrenByValue).forEach((childNode) => visit(childNode));
        }
    };
    if (reportDef && typeof reportDef === 'object') visit(reportDef.root);
    return ordered;
};

export const countReportNodes = (reportDef: InteropValue) => {
    let count = 0;

    const visit = (node: InteropValue) => {
        if (!node || typeof node !== 'object') return;
        count += 1;
        if (node.defaultChild) visit(node.defaultChild);
        if (Array.isArray(node.branches)) {
            node.branches.forEach((branch: InteropValue) => {
                if (branch && branch.child) visit(branch.child);
            });
        }
        if (node.childrenByValue && typeof node.childrenByValue === 'object') {
            Object.values(node.childrenByValue).forEach((childNode) => visit(childNode));
        }
    };
    if (reportDef && typeof reportDef === 'object') visit(reportDef.root);
    return count;
};

export const getReportHeaderLabel = (reportDef: InteropValue) => {
    const root = reportDef && typeof reportDef === 'object' ? reportDef.root : null;
    if (!root || typeof root !== 'object') return 'Lines';
    if (root.label && root.label.trim()) return root.label.trim();
    if (root.field && root.field.trim()) return formatDisplayLabel(root.field);
    return 'Lines';
};

export const normalizeSavedReportsValue = (value: InteropValue) => (
    Array.isArray(value)
        ? value
            .filter((report) => report && typeof report === 'object')
            .map((report, index) => ({
                ...report,
                id: typeof report.id === 'string' ? report.id : `report-${index + 1}`,
                name: typeof report.name === 'string' && report.name.trim()
                    ? report.name
                    : 'Saved Report',
                reportDef: normalizeReportDefValue(report.reportDef),
            }))
        : []
);

export const normalizeActiveReportIdValue = (value: InteropValue) => (
    typeof value === 'string' && value.trim() ? value : null
);
