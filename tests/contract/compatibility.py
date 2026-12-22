"""Classify the differences between two public API surfaces (``surface.collect``).

``compatible``  an existing caller cannot notice it (an added name, optional parameter or response field);
``review``      it may change what a caller sees (a default, a type): a person decides;
``breaking``    an existing caller can fail (a removal, a rename, a new required input).

Anything not recognized is ``review``: a difference is never silently compatible.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Mapping, Sequence

COMPATIBLE, REVIEW, BREAKING = "compatible", "review", "breaking"
_POSITIONAL = {"positional_only", "positional_or_keyword"}
_VARIADIC = {"var_positional", "var_keyword"}


@dataclass(frozen=True)
class Change:
    level: str
    path: str
    message: str

    def __str__(self) -> str:
        return f"{self.level:<10} {self.path}: {self.message}"


def differences(old: Mapping[str, Any], new: Mapping[str, Any]) -> List[Change]:
    """Every difference, breaking ones first."""
    changes = [
        *_modules(old["python"], new["python"]),
        *_names("compatibility", old["compatibility"], new["compatibility"]),
        *_schema("protocol.request", old["protocol"]["request"], new["protocol"]["request"], request=True),
        *_schema("protocol.response", old["protocol"]["response"], new["protocol"]["response"], request=False),
        *_props(old["dash"], new["dash"]),
        *_members("routes", old["routes"], new["routes"]),
        *_cases(old["ssrm"], new["ssrm"]),
    ]
    order = {BREAKING: 0, REVIEW: 1, COMPATIBLE: 2}
    return sorted(changes, key=lambda change: (order[change.level], change.path))


def _keys(path: str, old: Mapping[str, Any], new: Mapping[str, Any]) -> Iterator[Change]:
    for name in old.keys() - new.keys():
        yield Change(BREAKING, f"{path}.{name}", "removed")
    for name in new.keys() - old.keys():
        yield Change(COMPATIBLE, f"{path}.{name}", "added")


def _members(path: str, old: Sequence[str], new: Sequence[str]) -> Iterator[Change]:
    yield from _keys(path, dict.fromkeys(old), dict.fromkeys(new))


def _names(path: str, old: Mapping[str, Sequence[str]], new: Mapping[str, Sequence[str]]) -> Iterator[Change]:
    yield from _keys(path, old, new)
    for name in old.keys() & new.keys():
        yield from _members(f"{path}.{name}", old[name], new[name])


# --------------------------------------------------------------------- Python


def _modules(old: Mapping[str, Any], new: Mapping[str, Any]) -> Iterator[Change]:
    yield from _keys("python", old, new)
    for module in old.keys() & new.keys():
        yield from _keys(f"python.{module}", old[module], new[module])
        for name in old[module].keys() & new[module].keys():
            yield from _object(f"python.{module}.{name}", old[module][name], new[module][name])


def _object(path: str, old: Mapping[str, Any], new: Mapping[str, Any]) -> Iterator[Change]:
    if old["type"] != new["type"]:
        yield Change(BREAKING, path, f"was a {old['type']}, is a {new['type']}")
        return
    kind = old["type"]
    if kind == "function":
        yield from _signature(path, old["parameters"], new["parameters"])
    elif kind == "enum":
        yield from _keys(path, old["members"], new["members"])
        for name in old["members"].keys() & new["members"].keys():
            if old["members"][name] != new["members"][name]:
                yield Change(BREAKING, f"{path}.{name}", f"value {old['members'][name]!r} -> {new['members'][name]!r}")
    elif kind == "constant":
        if old["value"] != new["value"]:
            yield Change(REVIEW, path, f"value {old['value']!r} -> {new['value']!r}")
    else:
        if old.get("exception") != new.get("exception"):
            yield Change(BREAKING, path, f"exception base {old.get('exception')} -> {new.get('exception')}")
        yield from _signature(path, old["constructor"], new["constructor"])
        yield from _members(f"{path}.fields", old.get("fields", ()), new.get("fields", ()))
        before, after = old.get("methods", {}), new.get("methods", {})
        yield from _keys(path, before, after)
        for name in before.keys() & after.keys():
            yield from _signature(f"{path}.{name}", before[name], after[name])


def _signature(path: str, old: Sequence[Mapping[str, Any]], new: Sequence[Mapping[str, Any]]) -> Iterator[Change]:
    before, after = {p["name"]: p for p in old}, {p["name"]: p for p in new}
    # An extra argument that used to land in *args or **kwargs now binds to the new parameter.
    took_positional = any(p["kind"] == "var_positional" for p in old)
    took_keyword = any(p["kind"] == "var_keyword" for p in old)
    for name in before.keys() - after.keys():
        yield Change(BREAKING, f"{path}({name})", "parameter removed or renamed")
    for name in after.keys() - before.keys():
        kind = after[name]["kind"]
        if kind not in _VARIADIC and "default" not in after[name]:
            yield Change(BREAKING, f"{path}({name})", "required parameter added")
        elif kind in _POSITIONAL and took_positional:
            yield Change(BREAKING, f"{path}({name})", "takes an argument that went to *args")
        elif kind not in _VARIADIC and took_keyword:
            yield Change(REVIEW, f"{path}({name})", "takes a name that went to **kwargs")
        else:
            yield Change(COMPATIBLE, f"{path}({name})", "optional parameter added")
    for name in before.keys() & after.keys():
        was, now = before[name], after[name]
        if was["kind"] != now["kind"]:
            # *args and **kwargs accept any number of arguments: an ordinary parameter is not wider.
            widened = now["kind"] == "positional_or_keyword" and was["kind"] not in _VARIADIC
            yield Change(COMPATIBLE if widened else BREAKING, f"{path}({name})", f"{was['kind']} -> {now['kind']}")
        if _VARIADIC & {was["kind"], now["kind"]}:
            continue  # they have no default
        if "default" in was and "default" not in now:
            yield Change(BREAKING, f"{path}({name})", "is now required")
        elif "default" in now and "default" not in was:
            yield Change(COMPATIBLE, f"{path}({name})", "is now optional")
        elif was.get("default") != now.get("default") or type(was.get("default")) is not type(now.get("default")):
            yield Change(REVIEW, f"{path}({name})", f"default {was['default']!r} -> {now['default']!r}")
    # A positional call binds by place: every old position must still hold the same parameter.
    places = [p["name"] for p in old if p["kind"] in _POSITIONAL]
    if all(name in after for name in places):
        now_places = [p["name"] for p in new if p["kind"] in _POSITIONAL][:len(places)]
        if now_places != places and all(after[name]["kind"] in _POSITIONAL for name in places):
            yield Change(BREAKING, path, f"positional order {places} -> {now_places}")


# --------------------------------------------------------------------- protocol


def _schema(path: str, old: Any, new: Any, *, request: bool) -> Iterator[Change]:
    """JSON Schema differences. A request schema may only accept more; a response schema only promise more."""
    if not (isinstance(old, Mapping) and isinstance(new, Mapping)):
        if old != new:
            yield Change(REVIEW, path, f"{old!r} -> {new!r}")
        return
    for key in sorted(old.keys() | new.keys()):
        was, now, where = old.get(key), new.get(key), f"{path}.{key}"
        if was == now or key in {"title", "description", "$comment"}:
            continue
        if key in {"properties", "$defs"} and isinstance(was, Mapping) and isinstance(now, Mapping):
            yield from _keys(where, was, now)
            for name in was.keys() & now.keys():
                yield from _schema(f"{where}.{name}", was[name], now[name], request=request)
        elif key == "required":
            for name in sorted(set(now or ()) - set(was or ())):
                yield Change(BREAKING if request else COMPATIBLE, where, f"{name} is now required")
            for name in sorted(set(was or ()) - set(now or ())):
                yield Change(COMPATIBLE if request else BREAKING, where, f"{name} is no longer required")
        elif key == "enum" and was is not None and now is not None:
            for value in [v for v in was if v not in now]:
                yield Change(BREAKING if request else COMPATIBLE, where, f"{value!r} removed")
            for value in [v for v in now if v not in was]:
                yield Change(COMPATIBLE if request else REVIEW, where, f"{value!r} added")
        elif key in {"type", "const", "$ref"}:
            yield Change(BREAKING, where, f"{was!r} -> {now!r}")
        elif isinstance(was, Mapping) and isinstance(now, Mapping):
            yield from _schema(where, was, now, request=request)
        else:
            yield Change(REVIEW, where, f"{was!r} -> {now!r}")


def _props(old: Mapping[str, Any], new: Mapping[str, Any]) -> Iterator[Change]:
    for name in new.keys() - old.keys():
        if new[name]["required"]:
            yield Change(BREAKING, f"dash.{name}", "required prop added")
        else:
            yield Change(COMPATIBLE, f"dash.{name}", "added")
    for name in old.keys() - new.keys():
        yield Change(BREAKING, f"dash.{name}", "removed")
    for name in old.keys() & new.keys():
        if new[name]["required"] and not old[name]["required"]:
            yield Change(BREAKING, f"dash.{name}", "is now required")
        elif old[name] != new[name]:
            yield Change(REVIEW, f"dash.{name}", "type changed")


# --------------------------------------------------------------------- AG Grid SSRM


def _cases(old: Mapping[str, Any], new: Mapping[str, Any]) -> Iterator[Change]:
    for name in old.keys() - new.keys():
        yield Change(BREAKING, f"ssrm.{name}", "contract case removed")
    # A new case records behavior; it does not change the API.
    for name in old.keys() & new.keys():
        was, now = old[name], new[name]
        if was["request"] != now["request"]:
            yield Change(REVIEW, f"ssrm.{name}.request", "the case itself changed; add a new case instead")
            continue
        if was["status"] != now["status"]:
            yield Change(BREAKING, f"ssrm.{name}.status", f"{was['status']} -> {now['status']}")
            continue
        yield from _answer(f"ssrm.{name}.response", was["response"], now["response"])


def _answer(path: str, old: Any, new: Any) -> Iterator[Change]:
    """An answer may gain fields; every value it had must stay, in the same order and type."""
    if isinstance(old, Mapping) and isinstance(new, Mapping):
        yield from _keys(path, old, new)
        for name in old.keys() & new.keys():
            yield from _answer(f"{path}.{name}", old[name], new[name])
    elif isinstance(old, list) and isinstance(new, list) and len(old) == len(new):
        for index, (was, now) in enumerate(zip(old, new)):
            yield from _answer(f"{path}[{index}]", was, now)
    elif old != new or type(old) is not type(new):
        yield Change(BREAKING, path, f"{old!r} -> {new!r}"[:300])


# --------------------------------------------------------------------- release gate


def _version(text: str) -> List[int]:
    return [int(part) for part in text.strip().split(".")[:3]]


def violations(changes: Sequence[Change], accepted: Mapping[str, str], *, published: str, version: str) -> List[str]:
    """Why ``changes`` may not ship as ``version`` after ``published`` (docs/PUBLIC_API.md, versioning policy).

    ``accepted`` maps a change's path to the reason it is intended.

    - An addition belongs in a minor release, so in a patch it needs a reason.
    - A change that a person must judge always needs a reason.
    - A breaking change needs a reason and a release that may break: the next minor during 0.x, the next
      major from 1.0.
    """
    before, after = _version(published), _version(version)
    parts = 2 if before[0] == 0 else 1
    may_break = after[:parts] > before[:parts]
    patch = after[:2] == before[:2] and after != before
    out: List[str] = []
    for change in changes:
        if change.level == COMPATIBLE and not patch:
            continue
        if not str(accepted.get(change.path, "")).strip():
            out.append(f"{change}  [not accepted]")
        elif change.level == BREAKING and not may_break:
            out.append(f"{change}  [accepted, but {version} may not break {published}]")
    return out


def summary(changes: Sequence[Change]) -> Dict[str, int]:
    return {level: sum(change.level == level for change in changes) for level in (BREAKING, REVIEW, COMPATIBLE)}
