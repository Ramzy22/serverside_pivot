"""Project core frames into legacy rows with canonical keys and color bounds."""
from __future__ import annotations

from decimal import Decimal

from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from ..core.identity import GRAND_TOTAL_DISPLAY_PATH, CanonicalPathCodec
from ..core.ir import PivotQuery
from .core_planning import HIDDEN

GRAND_TOTAL_ID = "Grand Total"


def _value_projection(query: PivotQuery, keys: Sequence[str], totals_column: bool) -> List[Tuple[str, str]]:
    """(legacy column, frame value) pairs of a view, computed once per request."""
    if not query.columns:
        return [(n, n) for n in query.value_columns() if not n.startswith(HIDDEN)]
    out: List[Tuple[str, str]] = []
    for j, _member, m, name in query.cells():
        if not m.alias.startswith(HIDDEN):  # helper measures (ragged paths, axis bases) stay internal
            out.append((f"{keys[j]}_{m.alias}", name))
    if totals_column:
        out += [(f"__RowTotal__{m.alias}", m.alias) for m in query.measures if not m.alias.startswith(HIDDEN)]
    return out


def _ragged_row(record: Mapping[str, Any], query: PivotQuery, values: Dict[str, Any]) -> Dict[str, Any]:
    """REQ-DIM-005: a ragged node in the legacy shape: each path member under the field it came from."""
    if query.ragged is None:
        raise RuntimeError("invariant violated: query.ragged is not None")
    fields = query.ragged.fields
    raw, path = record["values"], record["path"]
    if not path:
        out: Dict[str, Any] = {fields[0]: None, **values}
        out.update({"_id": GRAND_TOTAL_ID, "_isTotal": True, "_path": GRAND_TOTAL_DISPLAY_PATH, "depth": 0,
                    "_rowKey": "[]"})
        return out
    path_fields = [fields[int(raw[f"{HIDDEN}ragf{i}"])] for i in range(1, len(path) + 1)]
    out = {**dict(zip(path_fields, path)), **values}
    out.update({
        "_id": str(path[-1]),
        "_path": CanonicalPathCodec.display_path(list(path)),
        "_pathFields": path_fields,
        "depth": len(path) - 1,
        "_has_children": int(raw[f"{HIDDEN}ragn"] or 0) > len(path),
    })
    out["_rowKey"] = record["key"]
    return out


def _legacy_row(record: Mapping[str, Any], query: PivotQuery, projection: Sequence[Tuple[str, str]]) -> Dict[str, Any]:
    rows = query.rows
    path = record["path"]
    raw = record["values"]
    values = {out: raw[src] for out, src in projection}
    if query.ragged is not None:
        return _ragged_row(record, query, values)
    if not path:
        out: Dict[str, Any] = {f: None for f in rows[:1]}
        out.update(values)
        out.update({"_id": GRAND_TOTAL_ID, "_isTotal": True, "_path": GRAND_TOTAL_DISPLAY_PATH, "depth": 0,
                    "_rowKey": "[]"})
        return out
    out = dict(record["dims"])
    out.update(values)
    last = path[-1]
    out.update({
        "_id": "" if last is None else str(last),
        "_path": CanonicalPathCodec.display_path(list(path)),
        "_pathFields": list(rows[: len(path)]),
        "depth": len(path) - 1,
        "_rowKey": record["key"],
    })
    return out


def _legacy_rows_and_color_stats(
    data: Dict[str, List[Any]],
    query: PivotQuery,
    projection: Sequence[Tuple[str, str]],
) -> Tuple[List[Dict[str, Any]], Dict[str, Any], bool]:
    """Single-pass columnar build of legacy rows and color-scale stats directly from `frame._data`."""
    from ..core.frame import DEPTH, _token

    depths = data[DEPTH]
    n = len(depths)
    if n == 0:
        return [], {"byCol": {}, "table": None}, False

    row_fields = query.rows
    dims = [data[k] for k in row_fields]
    proj_cols = [(out, data[src]) for out, src in projection]
    tokens: List[Dict[Any, str]] = [{} for _ in row_fields]
    tok = _token
    r0 = row_fields[0] if row_fields else ""
    d0 = dims[0] if dims else None
    t0 = tokens[0] if tokens else None
    r1 = row_fields[1] if len(row_fields) > 1 else ""
    d1 = dims[1] if len(dims) > 1 else None
    t1 = tokens[1] if len(tokens) > 1 else None
    pf_templates = [list(row_fields[:d]) for d in range(len(row_fields) + 1)]
    gt_path = GRAND_TOTAL_DISPLAY_PATH
    gt_id = GRAND_TOTAL_ID

    rows: List[Dict[str, Any]] = []
    append = rows.append
    skip_color: Optional[set[int]] = None
    has_nan = False

    for i, raw_depth in enumerate(depths):
        depth = int(raw_depth)
        if depth == 1 and d0 is not None and t0 is not None:
            v0 = d0[i]
            if type(v0) is float and v0 != v0:
                has_nan = True
            v0_str = "" if v0 is None else (v0 if type(v0) is str else str(v0))
            out: Dict[str, Any] = {r0: v0}
            for col_out, col_vals in proj_cols:
                out[col_out] = col_vals[i]
            out["_id"] = v0_str
            out["_path"] = v0_str
            out["_pathFields"] = [r0]
            out["depth"] = 0
            out["_rowKey"] = "[" + tok(t0, v0) + "]"
            append(out)
            if v0_str == gt_id or v0_str == gt_path:
                if skip_color is None:
                    skip_color = {i}
                else:
                    skip_color.add(i)
        elif depth == 2 and d0 is not None and d1 is not None and t0 is not None and t1 is not None:
            v0 = d0[i]
            v1 = d1[i]
            if (type(v0) is float and v0 != v0) or (type(v1) is float and v1 != v1):
                has_nan = True
            v0_str = "" if v0 is None else (v0 if type(v0) is str else str(v0))
            v1_str = "" if v1 is None else (v1 if type(v1) is str else str(v1))
            path_str = v0_str + "|||" + v1_str
            out = {r0: v0, r1: v1}
            for col_out, col_vals in proj_cols:
                out[col_out] = col_vals[i]
            out["_id"] = v1_str
            out["_path"] = path_str
            out["_pathFields"] = [r0, r1]
            out["depth"] = 1
            out["_rowKey"] = "[" + tok(t0, v0) + "," + tok(t1, v1) + "]"
            append(out)
            if v1_str == gt_id or path_str == gt_path:
                if skip_color is None:
                    skip_color = {i}
                else:
                    skip_color.add(i)
        elif depth == 0:
            out = {f: None for f in row_fields[:1]}
            for col_out, col_vals in proj_cols:
                out[col_out] = col_vals[i]
            out["_id"] = gt_id
            out["_isTotal"] = True
            out["_path"] = gt_path
            out["depth"] = 0
            out["_rowKey"] = "[]"
            append(out)
            if skip_color is None:
                skip_color = {i}
            else:
                skip_color.add(i)
        else:
            out = {}
            parts: List[str] = []
            key_parts: List[str] = []
            for j in range(depth):
                vj = dims[j][i]
                if type(vj) is float and vj != vj:
                    has_nan = True
                out[row_fields[j]] = vj
                parts.append("" if vj is None else (vj if type(vj) is str else str(vj)))
                key_parts.append(tok(tokens[j], vj))
            for col_out, col_vals in proj_cols:
                out[col_out] = col_vals[i]
            last_str = parts[-1]
            path_str = "|||".join(parts)
            out["_id"] = last_str
            out["_path"] = path_str
            out["_pathFields"] = pf_templates[depth].copy()
            out["depth"] = depth - 1
            out["_rowKey"] = "[" + ",".join(key_parts) + "]"
            append(out)
            if last_str == gt_id or path_str == gt_path:
                if skip_color is None:
                    skip_color = {i}
                else:
                    skip_color.add(i)

    stats, measure_nan = _color_stats(query, proj_cols, skip_color)
    return rows, stats, has_nan or measure_nan


def _color_stats(
    query: PivotQuery,
    proj_cols: Sequence[Tuple[str, List[Any]]],
    skip_color: Optional[set[int]],
) -> Tuple[Dict[str, Any], bool]:
    import math

    from ..hierarchy_rows import _hierarchy_color_meta_keys, _hierarchy_color_stats_result

    has_nan = False
    row_fields = query.rows
    # Columnar color-scale stats over projected measure columns (exact match with compute_hierarchy_color_scale_stats).
    meta_keys = _hierarchy_color_meta_keys(list(row_fields), list(query.columns))
    effective_proj: Dict[str, List[Any]] = {}
    for col_out, col_vals in proj_cols:
        effective_proj[col_out] = col_vals
    by_col: Dict[str, Dict[str, float]] = {}
    table_min = float("inf")
    table_max = float("-inf")
    for col_out, col_vals in effective_proj.items():
        in_meta = col_out in meta_keys
        cmin: Any = None
        cmax: Any = None
        if skip_color is None:
            for v in col_vals:
                vt = type(v)
                if vt is int:
                    if in_meta:
                        continue
                elif vt is float:
                    if v != v:
                        has_nan = True
                        continue
                    if in_meta:
                        continue
                elif v is None:
                    continue
                elif isinstance(v, (int, float, Decimal)):
                    if not isinstance(v, int) and math.isnan(v):
                        has_nan = True
                        continue
                    if in_meta:
                        continue
                else:
                    continue
                if cmin is None:
                    cmin = v
                    cmax = v
                else:
                    if v < cmin:
                        cmin = v
                    if v > cmax:
                        cmax = v
        else:
            for i, v in enumerate(col_vals):
                vt = type(v)
                if vt is float and v != v:
                    has_nan = True
                    continue
                if i in skip_color or in_meta or v is None:
                    continue
                if vt is int or vt is float:
                    pass
                elif isinstance(v, (int, float, Decimal)):
                    if not isinstance(v, int) and math.isnan(v):
                        has_nan = True
                        continue
                else:
                    continue
                if cmin is None:
                    cmin = v
                    cmax = v
                else:
                    if v < cmin:
                        cmin = v
                    if v > cmax:
                        cmax = v
        if cmin is not None:
            by_col[col_out] = {"min": cmin, "max": cmax}
            if cmin < table_min:
                table_min = cmin
            if cmax > table_max:
                table_max = cmax

    return _hierarchy_color_stats_result(by_col, table_min, table_max), has_nan
