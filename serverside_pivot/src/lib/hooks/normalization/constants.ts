// ─── Chart Constants ───────────────────────────────────────────────────────

export const DEFAULT_CHART_PANEL_ROW_LIMIT = 50;
export const DEFAULT_CHART_PANEL_COLUMN_LIMIT = 10;
export const DEFAULT_CHART_GRAPH_HEIGHT = 320;
export const DEFAULT_FLOATING_CHART_PANEL_HEIGHT = 520;
export const CHART_PANEL_VERTICAL_CHROME_HEIGHT = 220;
export const MIN_CHART_PANEL_WIDTH = 280;
export const MAX_CHART_PANEL_WIDTH = 960;
export const MIN_FLOATING_CHART_PANEL_HEIGHT = 280;
export const MIN_TABLE_PANEL_WIDTH = 0;
export const MIN_CHART_CANVAS_PANE_WIDTH = 320;
export const DEFAULT_DOCKED_CHART_PANE_HEIGHT = 420;
export const MIN_DOCKED_CHART_PANE_HEIGHT = 180;
export const MIN_TABLE_PANEL_HEIGHT = 200;

export const VALID_CHART_DOCK_POSITIONS = new Set(['left', 'right', 'top', 'bottom']);
export const DEFAULT_TABLE_CANVAS_SIZE = 1.4;
export const TABLE_OVERLAY_CHART_PANE_ID = '__table_overlay_chart__';
export const MAX_AUTO_SIZE_SAMPLE_ROWS = 300;
export const MAX_PENDING_ROW_TRANSITIONS = 128;

export const VALID_CHART_TYPES = new Set(['bar', 'bar3d', 'line3d', 'scatter3d', 'range', 'line', 'area', 'sparkline', 'combo', 'pie', 'donut', 'scatter', 'waterfall', 'icicle', 'sunburst', 'sankey', 'heatmap', 'bubble', 'radar', 'funnel', 'histogram', 'boxplot', 'nightingale']);

export const VALID_CHART_SORT_MODES = new Set(['natural', 'value_desc', 'value_asc', 'label_asc', 'label_desc']);

export const VALID_CHART_INTERACTION_MODES = new Set(['focus', 'filter', 'event']);

export const VALID_CHART_SERVER_SCOPES = new Set(['viewport', 'root']);

// ─── View/Detail Mode Constants ────────────────────────────────────────────

export const VALID_VIEW_MODES = new Set(['pivot', 'report', 'tree', 'table']);

export const VALID_DETAIL_MODES = new Set(['none', 'inline', 'sidepanel', 'drawer']);

export const VALID_TREE_DISPLAY_MODES = new Set(['singleColumn', 'multipleColumns']);

export const VALID_DETAIL_REFRESH_STRATEGIES = new Set(['rows', 'everything', 'nothing']);

export const VALID_TRANSACTION_REFRESH_MODES = new Set(['none', 'viewport', 'smart', 'structural', 'full', 'patch']);

export const VALID_TRANSACTION_EVENT_ACTIONS = new Set(['undo', 'redo', 'revert', 'replace']);
export const MAX_TRANSACTION_HISTORY_ENTRIES = 100;
export const SOFT_CENTER_COLUMN_WARNING_THRESHOLD = 2000;
export const HARD_CENTER_COLUMN_WARNING_THRESHOLD = 10000;

export const SUPPORTED_DEFAULT_NUMBER_FORMATS = new Set(['', 'currency', 'accounting', 'percent', 'scientific']);
export const GRAND_TOTAL_ROW_ID = '__grand_total__';
