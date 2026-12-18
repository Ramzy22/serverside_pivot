import type { ColDef, SetFilterValuesFuncParams, ValueFormatterParams } from 'ag-grid-community';

export type ReferenceConfig = {
  filterValues: Record<string, unknown[]>;
  options: {
    locale: string;
    valueFields: string[];
    valueFormatter: Intl.NumberFormatOptions & { locale: string };
  };
};

const aggregateChoices = ['sum', 'avg', 'min', 'max', 'count', 'first', 'last'];

/** The product SSRM adapter's group-label recipe (pivot_engine/transport/ssrm.py): a group row's grouped
 * field holds the member's typed key, which AG Grid routes by; ``__ssrmLabels`` holds its display text.
 * Rows without labels (the reference's own processor, records) show their value unchanged. */
export const ssrmLabel = (params: ValueFormatterParams): string => {
  const labels = params.data?.__ssrmLabels as Record<string, unknown> | undefined;
  const field = params.colDef.field;
  const value = labels && field && field in labels ? labels[field] : params.value;
  return value == null ? '' : String(value);
};

export function buildReferenceColumnDefs(config: ReferenceConfig, origin = '', scenario = ''): ColDef[] {
  const { options } = config;
  const formatter = new Intl.NumberFormat(options.valueFormatter.locale, options.valueFormatter);
  const numeric = (value: unknown): string => typeof value === 'number' ? formatter.format(value) : '';
  const setFilter = (field: string, extra: ColDef = {}): ColDef => ({
    field,
    filter: 'agSetColumnFilter',
    filterParams: {
      values: (params: SetFilterValuesFuncParams) => {
        void fetch(`${origin}/api/filter-values${scenario}`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ field, filterModel: params.api.getFilterModel() }),
        }).then(async (response) => {
          if (!response.ok) throw new Error(`Set Filter values request failed: ${response.status}`);
          return response.json();
        }).then((result) => params.success(result.values)).catch((error) => {
          console.error(error);
          params.success([]);
        });
      },
      refreshValuesOnOpen: true,
      suppressClearModelOnRefreshValues: true,
    },
    ...extra,
  });
  return [
    setFilter('region', { rowGroup: true, enableRowGroup: true, hide: true, valueFormatter: ssrmLabel }),
    setFilter('account', { rowGroup: true, enableRowGroup: true, hide: true, valueFormatter: ssrmLabel }),
    setFilter('scope', { hide: true }),
    setFilter('period', { pivot: true, enablePivot: true,
      ...(scenario ? { pivotComparator: (left: string, right: string) => {
        if (left === 'Total') return 1;
        if (right === 'Total') return -1;
        return right.localeCompare(left, 'en-GB', { numeric: true });
      } } : {}) }),
    ...options.valueFields.map((field): ColDef => ({
      field,
      aggFunc: 'sum',
      allowedAggFuncs: aggregateChoices,
      enableValue: true,
      filter: 'agNumberColumnFilter',
      valueFormatter: (params) => numeric(params.value),
    })),
    { field: 'rowId', headerName: 'Row ID' },
    ...(scenario ? [] : [{ field: 'extrema', enableValue: true, aggFunc: 'min',
      allowedAggFuncs: aggregateChoices, filter: 'agNumberColumnFilter' }] as ColDef[]),
    { field: 'copyTab' }, { field: 'copyLF' }, { field: 'copyCRLF' },
    { field: 'copyUnicode' }, { field: 'copyNull' }, { field: 'copyEmpty' },
  ];
}
