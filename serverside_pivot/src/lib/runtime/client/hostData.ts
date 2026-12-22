type Rows = Array<{ [key: string]: unknown }>;

interface RowsTarget {
    getData?: () => unknown;
    setData: (rows: Rows) => void;
}

/** The array that a host last gave each transport. */
const loaded = new WeakMap<object, unknown>();

/**
 * Give a browser transport the host's `data`, once per array. Live updates replace the transport's
 * rows, so comparing those with the prop would undo every update at the next render.
 */
export function loadHostData(transport: RowsTarget, rows: Rows): void {
    if (loaded.get(transport) === rows) return;
    loaded.set(transport, rows);
    if (typeof transport.getData === 'function' && transport.getData() === rows) return;
    transport.setData(rows);
}
