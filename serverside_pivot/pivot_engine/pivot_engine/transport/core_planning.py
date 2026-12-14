"""Order and page a hierarchy before resolving typed pivot members."""
from __future__ import annotations

from typing import Any, FrozenSet, List, Mapping, Optional, Sequence, Tuple

from ..core.ir import SortKey, Window

CellSort = Tuple[int, str, str, bool, bool, bool]
HIDDEN = "__base_"
# Sort types that order by the plain (signed) value; "value" is the UI's name for a measure's signed sort.
_PLAIN_SORT_TYPES = frozenset({"alphanumeric", "basic", "default", "natural", "value"})


def plan_window(start_row: int, end_row: Optional[int], subtotals: str) -> Window:
    # Pre-order puts the grand total first (+1 skips it); post-order puts it last (REQ-LAYOUT-001).
    offset = max(0, int(start_row)) + (1 if subtotals == "before" else 0)
    limit = None if end_row is None else max(0, int(end_row) - int(start_row) + 1)
    return Window(offset, limit)


def plan_row_sort(
    raw_sort: Sequence[Mapping[str, Any]],
    rows: Sequence[str],
    columns: Sequence[str],
    families: Mapping[str, str],
    aliases: FrozenSet[str],
    measures: Sequence[Any],
    axis: Optional[Mapping[str, Any]],
    cell_sorts: Optional[List[CellSort]],
    reasons: List[str],
) -> List[SortKey]:
    """Collect row sorts and defer pivot cell sorts until the catalog is resolved."""
    sort: List[SortKey] = []
    axis_label = axis["unpivot"].label if axis else None
    for s in raw_sort:
        sort_type = str(s.get("sortType") or "").strip().lower()
        absolute = bool(s.get("absoluteSort")) or sort_type in {"absolute", "abs", "absolute_value", "absolute-value"}
        semantic = s.get("semanticType") or s.get("semantic") or s.get("sortSemantic")
        key_field = s.get("sortKeyField")
        if (s.get("field") not in rows and key_field == f"__sortkey__{s.get('field')}"
                and (s.get("field") == axis_label or (axis is None and s.get("field") not in families))):
            continue  # the measure-axis level is not shown (axis off or label not a row): nothing to order
        semantic_kind = str(semantic or ("tenor" if sort_type == "curve_pillar_tenor" else "")).strip().lower()
        nulls = str(s.get("nulls") or "last").strip().lower()
        nulls_first = nulls == "first"  # REQ-SORT-006
        if key_field and key_field in families and s.get("field") in rows:
            # REQ-SORT-003: members ordered by MIN(key) (legacy: a hidden sort key per member).  A supplied
            # key is the order: it wins over a semantic type or a pillar sort type, as in legacy.
            # The key is the order, whatever the sort type (an absolute key orders as the key: keys are ranks).
            sort.append(SortKey(str(s["field"]), str(s.get("order", "asc")).lower() == "desc", False, str(key_field),
                                nulls_first=nulls_first))
        elif key_field and key_field in families and s.get("field") not in columns:
            continue  # a member order for a dimension that is not a row level: nothing to order
        elif key_field and key_field in families:
            reasons.append("custom member order on a column dimension")
        elif semantic_kind == "tenor" and s.get("field") in rows and families.get(str(s.get("field"))) == "string":
            if absolute:
                reasons.append("tenor sort with absolute")
            else:  # REQ-SORT-005
                sort.append(SortKey(str(s["field"]), str(s.get("order", "asc")).lower() == "desc", semantic="tenor",
                                    nulls_first=nulls_first))
        elif semantic:
            reasons.append(f"semantic sort {semantic!r}")
        elif nulls not in {"first", "last"}:
            reasons.append(f"nulls {s.get('nulls')!r}")
        elif sort_type and not absolute and sort_type not in _PLAIN_SORT_TYPES:
            reasons.append(f"sort type {sort_type!r}")
        elif s.get("field") in rows or (s.get("field") in aliases and not columns):
            sort.append(SortKey(str(s["field"]), str(s.get("order", "asc")).lower() == "desc", absolute,
                                nulls_first=nulls_first))
        elif s.get("field") in aliases:
            continue  # a pivoted view shows no column for the plain measure: ignored, as legacy does
        elif (columns and str(s.get("field") or "").startswith("__RowTotal__")
              and str(s["field"])[len("__RowTotal__"):] in aliases):
            sort.append(SortKey(str(s["field"])[len("__RowTotal__"):], str(s.get("order", "asc")).lower() == "desc",
                                absolute, nulls_first=nulls_first))
        elif columns and cell_sorts is not None and any(
                str(s.get("field") or "").endswith(f"_{a}") for a in aliases):
            field_text = str(s["field"])
            alias = max((a for a in aliases if field_text.endswith(f"_{a}")), key=len)
            cell_sorts.append((len(sort), field_text[: -len(alias) - 1], alias,
                               str(s.get("order", "asc")).lower() == "desc", absolute, nulls_first))
        elif s.get("field") not in columns and (
                s.get("field") in families
                or s.get("field") in {f"{m.field}_{m.agg}" for m in measures if m.field}):
            continue  # a source field or a measure's field_agg name is no column of the view: ignored (legacy)
        else:
            reasons.append(f"sort on {s.get('field')!r}")
    return sort
