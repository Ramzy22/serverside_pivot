import type { InteropValue } from '../interop';
import { formatDisplayLabel } from '../../utils/helpers';

export const MISSING_PERSISTED_VALUE = Symbol('missing-persisted-value');
export const CUSTOM_CATEGORY_FIELD_PREFIX = '__custom_category__';

export const CUSTOM_DIMENSION_KINDS = new Set(['category', 'date_group', 'number_group']);

export const DATE_GROUP_GRANULARITIES = new Set(['year', 'quarter', 'month', 'week', 'day']);

export const CUSTOM_CATEGORY_OPERATORS = new Set([
    'eq',
    'ne',
    'not_eq',
    'contains',
    'starts_with',
    'ends_with',
    'gt',
    'gte',
    'lt',
    'lte',
    'in',
    'not_in',
    'is_null',
    'is_not_null',
]);

export const normalizeCustomCategoryId = (value: InteropValue, fallback = 'category') => {
    const raw = value === undefined || value === null ? '' : String(value);
    const normalized = raw
        .trim()
        .toLowerCase()
        .replace(/[^a-z0-9_]+/g, '_')
        .replace(/^_+|_+$/g, '');

    const fallbackBase = String(fallback || 'category')
        .trim()
        .toLowerCase()
        .replace(/[^a-z0-9_]+/g, '_')
        .replace(/^_+|_+$/g, '') || 'category';

    const base = normalized || fallbackBase;
    return /^[a-z_]/.test(base) ? base : `c_${base}`;
};

export const buildCustomCategoryFieldId = (id: InteropValue) => (
    `${CUSTOM_CATEGORY_FIELD_PREFIX}${normalizeCustomCategoryId(id)}`
);

export const isCustomCategoryField = (field: InteropValue) => (
    typeof field === 'string' && field.startsWith(CUSTOM_CATEGORY_FIELD_PREFIX)
);

const normalizeCustomDimensionKind = (value: InteropValue) => {
    const normalized = String(value || 'category').trim().toLowerCase().replace(/[\s-]+/g, '_');
    if (normalized === 'date' || normalized === 'date_bucket' || normalized === 'date_grouping') return 'date_group';
    if (normalized === 'number' || normalized === 'numeric' || normalized === 'numeric_bucket' || normalized === 'number_bucket' || normalized === 'number_grouping') return 'number_group';
    return CUSTOM_DIMENSION_KINDS.has(normalized) ? normalized : 'category';
};

const normalizeDateGroupGranularity = (value: InteropValue) => {
    const normalized = String(value || 'month').trim().toLowerCase().replace(/[\s-]+/g, '_');
    if (normalized === 'yyyy' || normalized === 'yr') return 'year';
    if (normalized === 'q' || normalized === 'qtr') return 'quarter';
    if (normalized === 'mon' || normalized === 'year_month' || normalized === 'ym') return 'month';
    if (normalized === 'weekday') return 'day';
    return DATE_GROUP_GRANULARITIES.has(normalized) ? normalized : 'month';
};

const normalizeDateGroupFiscalStartMonth = (value: InteropValue) => {
    const numeric = Number(value);
    if (!Number.isFinite(numeric)) return 1;
    return Math.max(1, Math.min(12, Math.floor(numeric)));
};

const parseCustomGroupDate = (value: InteropValue) => {
    if (value instanceof Date && !Number.isNaN(value.getTime())) return value;
    if (value === null || value === undefined || value === '') return null;

    const parsed = new Date(value);
    return Number.isNaN(parsed.getTime()) ? null : parsed;
};

const pad2 = (value: InteropValue) => String(value).padStart(2, '0');
const getIsoWeekParts = (date: InteropValue) => {
    const utcDate = new Date(Date.UTC(date.getFullYear(), date.getMonth(), date.getDate()));
    const dayNum = utcDate.getUTCDay() || 7;
    utcDate.setUTCDate(utcDate.getUTCDate() + 4 - dayNum);

    const yearStart = new Date(Date.UTC(utcDate.getUTCFullYear(), 0, 1));
    const week = Math.ceil((((utcDate.getTime() - yearStart.getTime()) / 86400000) + 1) / 7);
    return { year: utcDate.getUTCFullYear(), week };
};

const formatNumberGroupBoundary = (value: unknown, precision: number | null = null) => {
    const numeric = Number(value);
    if (!Number.isFinite(numeric)) return '';

    const resolvedPrecision = precision === null || precision === undefined
        ? (Math.abs(numeric) < 10 && !Number.isInteger(numeric) ? 2 : 0)
        : Math.max(0, Math.min(8, Math.floor(Number(precision) || 0)));
    return numeric.toLocaleString(undefined, {
        minimumFractionDigits: 0,
        maximumFractionDigits: resolvedPrecision,
    });
};

export const evaluateCustomDateGroupDimension = (row: InteropValue, dimension: InteropValue) => {
    const sourceField = dimension && dimension.sourceField;
    const date = parseCustomGroupDate(sourceField ? row && row[sourceField] : null);
    if (!date) return (dimension && dimension.fallbackLabel) || 'No date';

    const granularity = normalizeDateGroupGranularity(dimension && dimension.granularity);
    const fiscalStartMonth = normalizeDateGroupFiscalStartMonth(dimension && dimension.fiscalYearStartMonth);
    const year = date.getFullYear();
    const monthIndex = date.getMonth();
    const month = monthIndex + 1;
    if (granularity === 'year') return String(year);
    if (granularity === 'quarter') {
        if (fiscalStartMonth !== 1) {
            const fiscalMonthIndex = (monthIndex - (fiscalStartMonth - 1) + 12) % 12;
            const fiscalQuarter = Math.floor(fiscalMonthIndex / 3) + 1;
            const fiscalYear = month >= fiscalStartMonth ? year + 1 : year;
            return `FY${fiscalYear} Q${fiscalQuarter}`;
        }
        return `${year} Q${Math.floor(monthIndex / 3) + 1}`;
    }
    if (granularity === 'week') {
        const { year: weekYear, week } = getIsoWeekParts(date);
        return `${weekYear} W${pad2(week)}`;
    }
    if (granularity === 'day') return `${year}-${pad2(month)}-${pad2(date.getDate())}`;
    return `${year}-${pad2(month)}`;
};

export const evaluateCustomNumberGroupDimension = (row: InteropValue, dimension: InteropValue) => {
    const sourceField = dimension && dimension.sourceField;
    const value = Number(sourceField ? row && row[sourceField] : null);
    if (!Number.isFinite(value)) return (dimension && dimension.fallbackLabel) || 'No value';

    const binSize = Math.abs(Number(dimension && dimension.binSize));
    if (!Number.isFinite(binSize) || binSize <= 0) return (dimension && dimension.fallbackLabel) || 'No value';

    const precision = dimension && dimension.precision !== null && dimension.precision !== undefined
        ? Math.max(0, Math.min(8, Math.floor(Number(dimension.precision) || 0)))
        : null;

    const hasMin = dimension && dimension.minValue !== null && dimension.minValue !== undefined && Number.isFinite(Number(dimension.minValue));
    const hasMax = dimension && dimension.maxValue !== null && dimension.maxValue !== undefined && Number.isFinite(Number(dimension.maxValue));
    const minValue = hasMin ? Number(dimension.minValue) : null;
    const maxValue = hasMax ? Number(dimension.maxValue) : null;
    if (minValue !== null && value < minValue) return `< ${formatNumberGroupBoundary(minValue, precision)}`;
    if (maxValue !== null && value >= maxValue) return `>= ${formatNumberGroupBoundary(maxValue, precision)}`;

    const anchor = minValue !== null ? minValue : (Number.isFinite(Number(dimension && dimension.startValue)) ? Number(dimension.startValue) : 0);
    const binStart = anchor + Math.floor((value - anchor) / binSize) * binSize;
    const binEnd = binStart + binSize;
    return `${formatNumberGroupBoundary(binStart, precision)} - < ${formatNumberGroupBoundary(binEnd, precision)}`;
};

export const getCustomDimensionFieldId = (dimension: InteropValue) => {
    if (!dimension || typeof dimension !== 'object') return '';
    if (typeof dimension.field === 'string' && isCustomCategoryField(dimension.field)) {
        return dimension.field;
    }
    return buildCustomCategoryFieldId(dimension.id || dimension.name || dimension.label || 'category');
};

const normalizeCustomCategoryOperator = (value: InteropValue) => {
    const raw = String(value || 'eq').trim();
    if (raw === '=') return 'eq';
    if (raw === '!=') return 'ne';

    const normalized = raw.replace(/\s+/g, '_').toLowerCase();
    if (normalized === 'startswith') return 'starts_with';
    if (normalized === 'endswith') return 'ends_with';
    if (normalized === 'notin') return 'not_in';
    if (normalized === 'isnull') return 'is_null';
    if (normalized === 'isnotnull') return 'is_not_null';
    return CUSTOM_CATEGORY_OPERATORS.has(normalized) ? normalized : 'eq';
};

const normalizeCustomCategoryClause = (clause: InteropValue, fallbackField = '') => {
    if (!clause || typeof clause !== 'object') return null;

    const field = typeof clause.field === 'string' && clause.field.trim()
        ? clause.field.trim()
        : fallbackField;
    if (!field) return null;

    const operator = normalizeCustomCategoryOperator(clause.operator || clause.op || clause.type);
    const rawValues = Array.isArray(clause.values)
        ? clause.values
        : (Array.isArray(clause.value)
            ? clause.value
            : (['in', 'not_in'].includes(operator) && typeof clause.value === 'string'
                ? clause.value.split(',')
                : []));

    const values = rawValues
        .map((item: InteropValue) => (item === undefined || item === null ? '' : String(item).trim()))
        .filter((item: InteropValue) => item !== '');

    const value = clause.value === undefined || clause.value === null ? '' : String(clause.value);
    return {
        field,
        operator,
        value,
        values,
        caseSensitive: clause.caseSensitive === true,
    };
};

export const normalizeCustomCategoryCondition = (condition: InteropValue, fallbackField = '') => {
    const rawCondition = condition && typeof condition === 'object' ? condition : {};
    const op = String(rawCondition.op || rawCondition.operator || 'AND').trim().toUpperCase() === 'OR' ? 'OR' : 'AND';
    const sourceClauses = Array.isArray(rawCondition.clauses)
        ? rawCondition.clauses
        : (Array.isArray(rawCondition.conditions) ? rawCondition.conditions : []);

    const clauses = sourceClauses
        .map((clause: InteropValue) => normalizeCustomCategoryClause(clause, fallbackField))
        .filter(Boolean);
    if (clauses.length === 0 && (rawCondition.field || fallbackField)) {
        const singleClause = normalizeCustomCategoryClause(rawCondition, fallbackField);
        if (singleClause) clauses.push(singleClause);
    }
    return { op, clauses };
};

export const normalizeCustomDimensionsValue = (value: InteropValue) => {
    if (!Array.isArray(value)) return [];

    const usedFields = new Set();
    return value.map((entry, index) => {
        if (!entry || typeof entry !== 'object') return null;

        const kind = normalizeCustomDimensionKind(entry.kind || entry.type || entry.mode);
        const rawName = typeof entry.name === 'string' && entry.name.trim()
            ? entry.name.trim()
            : (typeof entry.label === 'string' && entry.label.trim() ? entry.label.trim() : `Custom Category ${index + 1}`);

        const id = normalizeCustomCategoryId(entry.id || rawName, `category_${index + 1}`);

        let field = getCustomDimensionFieldId({ ...entry, id, name: rawName });
        if (usedFields.has(field)) {
            field = buildCustomCategoryFieldId(`${id}_${index + 1}`);
        }
        usedFields.add(field);

        const fallbackLabel = typeof entry.fallbackLabel === 'string' && entry.fallbackLabel.trim()
            ? entry.fallbackLabel.trim()
            : (typeof entry.defaultLabel === 'string' && entry.defaultLabel.trim() ? entry.defaultLabel.trim() : (kind === 'date_group' ? 'No date' : (kind === 'number_group' ? 'No value' : 'Other')));
        if (kind === 'date_group') {
            const sourceField = typeof entry.sourceField === 'string' && entry.sourceField.trim()
                ? entry.sourceField.trim()
                : (typeof entry.baseField === 'string' && entry.baseField.trim() ? entry.baseField.trim() : '');
            if (!sourceField) return null;
            return {
                id,
                field,
                name: rawName,
                kind,
                sourceField,
                granularity: normalizeDateGroupGranularity(entry.granularity || entry.datePart),
                fiscalYearStartMonth: normalizeDateGroupFiscalStartMonth(entry.fiscalYearStartMonth),
                fallbackLabel,
                order: 'calendar',
            };
        }
        if (kind === 'number_group') {
            const sourceField = typeof entry.sourceField === 'string' && entry.sourceField.trim()
                ? entry.sourceField.trim()
                : (typeof entry.baseField === 'string' && entry.baseField.trim() ? entry.baseField.trim() : '');
            if (!sourceField) return null;

            const binSize = Math.abs(Number(entry.binSize || entry.interval || entry.step));
            if (!Number.isFinite(binSize) || binSize <= 0) return null;

            const parseOptionalNumber = (candidate: InteropValue) => {
                if (candidate === '' || candidate === null || candidate === undefined) return null;

                const numeric = Number(candidate);
                return Number.isFinite(numeric) ? numeric : null;
            };
            return {
                id,
                field,
                name: rawName,
                kind,
                sourceField,
                binSize,
                startValue: parseOptionalNumber(entry.startValue),
                minValue: parseOptionalNumber(entry.minValue),
                maxValue: parseOptionalNumber(entry.maxValue),
                precision: parseOptionalNumber(entry.precision),
                fallbackLabel,
                order: 'numeric',
            };
        }

        const rules = (Array.isArray(entry.rules) ? entry.rules : [])
            .map((rule: InteropValue, ruleIndex: InteropValue) => {
                if (!rule || typeof rule !== 'object') return null;

                const label = typeof rule.label === 'string' && rule.label.trim()
                    ? rule.label.trim()
                    : `Rule ${ruleIndex + 1}`;

                const condition = normalizeCustomCategoryCondition(rule.condition || rule, rule.field || '');
                if (!condition.clauses.length) return null;
                return {
                    id: typeof rule.id === 'string' && rule.id.trim()
                        ? rule.id.trim()
                        : `${id}_rule_${ruleIndex + 1}`,
                    label,
                    condition,
                };
            })
            .filter(Boolean);

        const VALID_ORDERS = ['creation', 'alpha', 'alpha_desc', 'numeric', 'numeric_desc'];
        return {
            id,
            field,
            name: rawName,
            kind: 'category',
            fallbackLabel: typeof entry.fallbackLabel === 'string' && entry.fallbackLabel.trim()
                ? entry.fallbackLabel.trim()
                : (typeof entry.defaultLabel === 'string' && entry.defaultLabel.trim() ? entry.defaultLabel.trim() : 'Other'),
            rules,
            order: typeof entry.order === 'string' && VALID_ORDERS.includes(entry.order) ? entry.order : 'creation',
        };
    }).filter(Boolean);
};

export const getCustomDimensionLabel = (customDimensions: InteropValue[], field: InteropValue) => {
    if (!isCustomCategoryField(field)) return '';

    const match = (Array.isArray(customDimensions) ? customDimensions : [])
        .find((dimension) => getCustomDimensionFieldId(dimension) === field);
    return match && match.name ? match.name : '';
};

export const formatCustomAwareFieldLabel = (field: InteropValue, customDimensions: InteropValue[] = []) => (
    getCustomDimensionLabel(customDimensions, field) || formatDisplayLabel(field)
);

const isBlankCustomCategoryValue = (value: InteropValue) => (
    value === null || value === undefined || (typeof value === 'string' && value.trim() === '')
);

const normalizeCustomCategoryComparable = (value: InteropValue, caseSensitive = false) => {
    const text = value === null || value === undefined ? '' : String(value);
    return caseSensitive ? text : text.toLowerCase();
};

const evaluateCustomCategoryClause = (row: InteropValue, clause: InteropValue) => {
    if (!row || !clause || !clause.field) return false;

    const operator = normalizeCustomCategoryOperator(clause.operator || clause.op || clause.type);
    const rowValue = row[clause.field];

    if (operator === 'is_null') return isBlankCustomCategoryValue(rowValue);
    if (operator === 'is_not_null') return !isBlankCustomCategoryValue(rowValue);

    const caseSensitive = clause.caseSensitive === true;
    const rawValue = clause.value;
    const left = normalizeCustomCategoryComparable(rowValue, caseSensitive);
    const right = normalizeCustomCategoryComparable(rawValue, caseSensitive);

    if (operator === 'eq') return left === right;
    if (operator === 'ne' || operator === 'not_eq') return left !== right;
    if (operator === 'contains') return left.includes(right);
    if (operator === 'starts_with') return left.startsWith(right);
    if (operator === 'ends_with') return left.endsWith(right);

    if (operator === 'in' || operator === 'not_in') {
        const rawValues = Array.isArray(clause.values)
            ? clause.values
            : (Array.isArray(clause.value) ? clause.value : []);

        const candidates = rawValues.map((item: InteropValue) => normalizeCustomCategoryComparable(item, caseSensitive));
        const matched = candidates.includes(left);
        return operator === 'not_in' ? !matched : matched;
    }

    const leftNumber = Number(rowValue);
    const rightNumber = Number(rawValue);
    const hasNumericPair = Number.isFinite(leftNumber) && Number.isFinite(rightNumber);
    const compareLeft = hasNumericPair ? leftNumber : left;
    const compareRight = hasNumericPair ? rightNumber : right;
    if (operator === 'gt') return compareLeft > compareRight;
    if (operator === 'gte') return compareLeft >= compareRight;
    if (operator === 'lt') return compareLeft < compareRight;
    if (operator === 'lte') return compareLeft <= compareRight;

    return false;
};

export const evaluateCustomCategoryCondition = (row: InteropValue, condition: InteropValue) => {
    const normalized = normalizeCustomCategoryCondition(condition);
    if (!normalized.clauses.length) return false;

    const results = normalized.clauses.map((clause: InteropValue) => evaluateCustomCategoryClause(row, clause));
    return normalized.op === 'OR' ? results.some(Boolean) : results.every(Boolean);
};

export const evaluateCustomCategoryDimension = (row: InteropValue, dimension: InteropValue) => {
    const normalized = normalizeCustomDimensionsValue([dimension])[0];
    if (!normalized) return '';
    if (normalized.kind === 'date_group') {
        return evaluateCustomDateGroupDimension(row, normalized);
    }
    if (normalized.kind === 'number_group') {
        return evaluateCustomNumberGroupDimension(row, normalized);
    }

    const matchingRule = normalized.rules.find((rule: InteropValue) => (
        evaluateCustomCategoryCondition(row, rule.condition)
    ));
    return matchingRule ? matchingRule.label : normalized.fallbackLabel;
};

export const applyCustomDimensionsToRows = (rows: InteropValue, customDimensions: InteropValue[] = []) => {
    if (!Array.isArray(rows) || rows.length === 0) return Array.isArray(rows) ? rows : [];

    const dimensions = normalizeCustomDimensionsValue(customDimensions);
    if (!dimensions.length) return rows;
    return rows.map((row) => {
        if (!row || typeof row !== 'object') return row;

        const nextRow = { ...row };
        dimensions.forEach((dimension) => {
            if (dimension) nextRow[dimension.field] = evaluateCustomCategoryDimension(nextRow, dimension);
        });
        return nextRow;
    });
};

export const decorateAvailableFieldsWithCustomDimensions = (availableFields: InteropValue, customDimensions: InteropValue[] = []) => {
    const fields = Array.isArray(availableFields) ? availableFields.filter(Boolean) : [];
    const next = [...fields];
    const seen = new Set(next);
    (Array.isArray(customDimensions) ? customDimensions : []).forEach((dimension) => {
        const field = getCustomDimensionFieldId(dimension);
        if (field && !seen.has(field)) {
            seen.add(field);
            next.push(field);
        }
    });
    return next;
};
