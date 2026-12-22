"""One identifier per measure.

The interface applies the same rule (``src/lib/utils/measureIdentity.ts``), so both sides name the
columns of a response alike.
"""

from collections import Counter
from typing import Any, Dict, List, Optional, Sequence


def _text(value: Any) -> str:
    return str(value).strip() if isinstance(value, (str, int)) and not isinstance(value, bool) else ""


def _is_formula(config: Dict[str, Any]) -> bool:
    return (_text(config.get("agg")) or ("formula" if config.get("formula") else "sum")).lower() == "formula"


def measure_id(config: Any) -> str:
    """The column a measure is returned in: its ``alias``, else its field and aggregation.

    A formula's column is its field.
    """
    if not isinstance(config, dict):
        return ""
    field = _text(config.get("field"))
    if _is_formula(config):
        return field
    return _text(config.get("alias")) or (f"{field}_{_text(config.get('agg')) or 'sum'}" if field else "")


def with_unique_measure_ids(val_configs: Optional[Sequence[Any]]) -> List[Any]:
    """Return the measures with no two sharing a column.

    The first measure keeps its identifier, so saved sorts, views and formulas still name it. A later
    one takes its own ``id`` when it has one, else ``<identifier>_2``, ``_3``, and so on. Databases
    compare column names without case, so this does too.
    """
    configs = list(val_configs or [])
    shared = {key for key, count in Counter(measure_id(c).lower() for c in configs).items() if key and count > 1}
    if not shared:
        return configs
    configs = [
        {**config, "alias": _text(config.get("id"))}
        if measure_id(config).lower() in shared
        and not _is_formula(config) and not _text(config.get("alias")) and _text(config.get("id"))
        else config
        for config in configs
    ]
    declared = {measure_id(config).lower() for config in configs}
    used: set = set()
    result: List[Any] = []
    for config in configs:
        name = measure_id(config)
        if not name or name.lower() not in used:
            used.add(name.lower())
            result.append(config)
            continue
        suffix = 2
        while f"{name}_{suffix}".lower() in declared or f"{name}_{suffix}".lower() in used:
            suffix += 1
        unique = f"{name}_{suffix}"
        used.add(unique.lower())
        renamed = {**config, "id": unique, "alias": unique}
        if _is_formula(config):
            renamed.update(field=unique, label=config.get("label") or config.get("field"))
        result.append(renamed)
    return result
