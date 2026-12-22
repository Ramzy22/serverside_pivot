"""The public API contract (docs/PUBLIC_API.md): any change of shape fails here first.

After a deliberate change, re-record the snapshot and review its diff like code:

    PIVOT_CONTRACT_UPDATE=1 python -m pytest -p no:xdist tests/contract/test_public_api.py

Re-recording does not make a breaking change pass CI: ``scripts/ci/check_api_compatibility.py`` compares with the
published release, not with this file.
"""

from __future__ import annotations

import ast
import copy
import importlib
import json
import os
import re
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))

import compatibility  # noqa: E402
import surface  # noqa: E402

SNAPSHOT = HERE / "public_api.json"
DOCUMENT = ROOT / "docs" / "PUBLIC_API.md"


@pytest.fixture(scope="module")
def current():
    return surface.collect()


@pytest.fixture(scope="module")
def recorded(current):
    if os.environ.get("PIVOT_CONTRACT_UPDATE") == "1":
        SNAPSHOT.write_text(json.dumps(current, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return json.loads(SNAPSHOT.read_text(encoding="utf-8"))


@pytest.mark.parametrize("section", ["python", "compatibility", "protocol", "dash", "routes", "ssrm"])
def test_the_public_api_matches_its_snapshot(section, current, recorded):
    changed = {**recorded, section: current[section]}
    changes = compatibility.differences(recorded, changed)
    assert not changes and current[section] == recorded[section], "\n".join(
        ["The public API changed. If that is intended, see docs/PUBLIC_API.md.", *map(str, changes)])


def test_every_promised_route_is_served(current):
    assert current["routes"] == list(surface.STABLE_ROUTES)


def test_old_import_paths_resolve_to_the_same_objects(current):
    assert current["compatibility"] == surface.COMPATIBILITY_PATHS
    public = importlib.import_module("pivot_engine")
    for module_name, names in surface.COMPATIBILITY_PATHS.items():
        module = importlib.import_module(module_name)
        for name in names:
            home = getattr(public, name, None) or getattr(importlib.import_module("pivot_engine.types.tanstack"), name, None)
            if home is not None:
                assert getattr(module, name) is home, f"{module_name}.{name}"


def test_the_checkout_wrapper_and_the_package_export_the_same_names():
    def exported(path):
        for node in ast.parse(path.read_text(encoding="utf-8")).body:
            if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == "__all__":
                return sorted(ast.literal_eval(node.value))
        raise AssertionError(f"{path} has no __all__")

    engine = ROOT / "serverside_pivot" / "pivot_engine"
    assert exported(engine / "__init__.py") == exported(engine / "pivot_engine" / "__init__.py")


def test_the_response_validator_agrees_with_its_schema(current):
    """``validate_runtime_response_v1`` is written by hand for speed, so it can drift from the schema."""
    from pivot_engine.runtime import contracts

    request, response = current["protocol"]["request"], current["protocol"]["response"]
    assert contracts._RESPONSE_ALLOWED_KEYS == set(response["properties"])
    for schema in (request, response):
        assert contracts.RUNTIME_COMMAND_KINDS == set(schema["properties"]["kind"]["enum"])
        assert schema["properties"]["schemaVersion"] == {"const": contracts.RUNTIME_SCHEMA_VERSION}


def test_dash_props_are_generated_from_the_component(current):
    from serverside_pivot import DashTanstackPivot

    assert set(DashTanstackPivot()._prop_names) == set(current["dash"])


def test_dash_snapshot_matches_the_generated_metadata():
    """Needs no engine: CI also runs it alone after regenerating the component from its source."""
    metadata = json.loads((ROOT / "serverside_pivot" / "serverside_pivot" / "metadata.json").read_text(encoding="utf-8"))
    assert surface.dash_props(metadata) == json.loads(SNAPSHOT.read_text(encoding="utf-8"))["dash"]


def test_a_boolean_prop_is_the_same_whichever_dash_version_generated_it():
    half = {"name": "shape", "value": {"valueOf": {"name": "func", "required": False}}}

    def props(*members):
        return surface.dash_props({"c": {"props": {"p": {"type": {"name": "union", "value": list(members)}}}}})

    assert props({"name": "number"}, half, half) == props({"name": "bool"}, {"name": "number"})
    assert props({"name": "number"}, half, half) != props({"name": "number"})


# --------------------------------------------------------------------- documentation


def test_the_document_names_the_whole_contract():
    text = DOCUMENT.read_text(encoding="utf-8")
    promised = [
        *surface.PUBLIC_MODULES, *surface.COMPATIBILITY_PATHS,
        *(route.split(" ", 1)[1] for route in surface.STABLE_ROUTES),
        *(f"{name}.{method}" for name, methods in surface.DOCUMENTED_METHODS.items() for method in methods),
    ]
    assert [item for item in promised if f"`{item}" not in text and f" {item}`" not in text] == []


# Demonstrations of the engine itself, not templates for an application. Do not add an ordinary example here.
_EXAMPLES_OF_INTERNALS = {"demo_cloud_warehouse.py", "demo_trader.py", "flagship_demo_data.py"}


def _imports(source):
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom) and node.module and not node.level:
            yield from ((node.module, alias.name) for alias in node.names)
        elif isinstance(node, ast.Import):
            yield from ((alias.name, None) for alias in node.names)


def test_readme_and_examples_use_only_the_public_api():
    sources = {path.name: path.read_text(encoding="utf-8") for path in (ROOT / "examples").rglob("*.py")
               if path.name not in _EXAMPLES_OF_INTERNALS}
    for path in (ROOT / "README.md", ROOT / "docs" / "architecture" / "AG_GRID_SSRM.md"):
        for index, block in enumerate(re.findall(r"```python\n(.*?)```", path.read_text(encoding="utf-8"), re.S)):
            sources[f"{path.name} block {index}"] = block
    private = []
    for name, source in sources.items():
        for module, imported in _imports(source):
            if module.split(".")[0] not in {"pivot_engine", "streamlit_serverside_pivot"}:
                continue
            allowed = set(surface.COMPATIBILITY_PATHS.get(module, ()))
            if module in surface.PUBLIC_MODULES:
                exported = importlib.import_module(module)
                allowed |= set(getattr(exported, "__all__", None) or surface.PUBLIC_MODULES[module])
            if imported not in allowed:
                private.append(f"{name}: {module}.{imported}")
    assert private == []


# --------------------------------------------------------------------- the compatibility classifier


def _edit(value, path, change):
    out = copy.deepcopy(value)
    target = out
    for part in path[:-1]:
        target = target[part]
    change(target, path[-1])
    return out


def _parameters(recorded, function):
    return recorded["python"]["pivot_engine"][function]["parameters"]


def _named(parameters, name):
    return next(item for item in parameters if item["name"] == name)


def _set(value):
    return lambda target, key: target.__setitem__(key, value)


def _remove(target, key):
    del target[key]


@pytest.mark.parametrize(("path", "change", "level"), [
    (("python", "pivot_engine", "register_pivot_app"), _remove, "breaking"),
    (("python", "pivot_engine", "new_function"), _set({"type": "function", "parameters": []}), "compatible"),
    (("python", "pivot_engine", "TanStackOperation", "members", "GET_DATA"), _set("other"), "breaking"),
    (("dash", "rowFields"), _remove, "breaking"),
    (("dash", "newProp"), _set({"type": {}, "required": False}), "compatible"),
    (("dash", "rowFields", "type"), _set({"name": "string"}), "review"),
    (("protocol", "request", "properties", "table"), _remove, "breaking"),
    (("protocol", "request", "properties", "newField"), _set({"type": "string"}), "compatible"),
    (("protocol", "request", "required"), _set(["schemaVersion", "kind", "requestId", "payload", "table"]), "breaking"),
    (("protocol", "response", "properties", "status"), _remove, "breaking"),
    (("protocol", "response", "properties", "status", "type"), _set("integer"), "breaking"),
    (("ssrm", "groups", "response", "rowCount"), _set("4"), "breaking"),
    (("ssrm", "groups", "response", "rowCount"), _remove, "breaking"),
    (("ssrm", "groups", "response", "newField"), _set(1), "compatible"),
    (("ssrm", "error_unknown_column", "status"), _set(400), "breaking"),
])
def test_changes_are_classified(recorded, path, change, level):
    changes = compatibility.differences(recorded, _edit(recorded, path, change))
    assert [item.level for item in changes] == [level], changes


def _renamed(parameters):
    _named(parameters, "pivot_id")["name"] = "component_id"


def _required(parameters):
    parameters.append({"name": "tenant", "kind": "keyword_only"})


def _optional(parameters):
    parameters.append({"name": "tenant", "kind": "keyword_only", "default": None})


def _new_default(parameters):
    _named(parameters, "dev_unauthenticated")["default"] = True


def _swapped(parameters):
    parameters[0], parameters[1] = parameters[1], parameters[0]


def _now_required(parameters):
    del _named(parameters, "debug")["default"]


@pytest.mark.parametrize(("change", "level"), [
    (_renamed, "breaking"), (_required, "breaking"), (_optional, "compatible"), (_new_default, "review"),
    (_swapped, "breaking"), (_now_required, "breaking"),
])
def test_signature_changes_are_classified(recorded, change, level):
    new = copy.deepcopy(recorded)
    change(_parameters(new, "register_pivot_app"))
    changes = compatibility.differences(recorded, new)
    assert changes and changes[0].level == level, changes


def _p(name, kind="positional_or_keyword", **default):
    return {"name": name, "kind": kind, **default}


@pytest.mark.parametrize(("old", "new", "level"), [
    # f(**options) accepts any name; f(options=None) accepts one.
    ([_p("options", "var_keyword")], [_p("options", default=None)], "breaking"),
    ([_p("options", "var_keyword")], [_p("options", "keyword_only", default=None)], "breaking"),
    ([_p("items", "var_positional")], [_p("items", default=None)], "breaking"),
    ([_p("options", "var_keyword")], [], "breaking"),
    # The second argument of f(a, *items) would bind to the new parameter.
    ([_p("a"), _p("items", "var_positional")], [_p("a"), _p("b", default=1), _p("items", "var_positional")], "breaking"),
    ([_p("a"), _p("props", "var_keyword")], [_p("a"), _p("b", "keyword_only", default=1), _p("props", "var_keyword")],
     "review"),
    ([_p("a")], [_p("a"), _p("options", "var_keyword")], "compatible"),
    ([_p("a", "keyword_only")], [_p("a")], "compatible"),
])
def test_variadic_parameters_are_classified(old, new, level):
    changes = sorted(compatibility._signature("f", old, new), key=lambda c: ["breaking", "review", "compatible"].index(c.level))
    assert changes and changes[0].level == level, changes


def test_a_breaking_change_needs_a_reason_and_a_release_that_may_break():
    removal = compatibility.Change("breaking", "dash.table", "removed")
    default = compatibility.Change("review", "python.pivot_engine.f(x)", "default 1 -> 2")
    added = compatibility.Change("compatible", "dash.new", "added")
    reasons = {removal.path: "deprecated in 0.5.0", default.path: "safer"}

    def refused(changes, accepted, published, version):
        return len(compatibility.violations(changes, accepted, published=published, version=version))

    assert refused([added], {}, "0.4.4", "0.5.0") == 0
    assert refused([added], {}, "0.4.4", "0.4.5") == 1  # additions belong in a minor release
    assert refused([added], {added.path: "part of a fix"}, "0.4.4", "0.4.5") == 0
    assert refused([added], {}, "1.2.0", "1.2.1") == 1
    assert refused([added], {}, "0.4.5", "0.4.5") == 0  # work after a release, before its version is chosen
    assert refused([removal, default], {}, "0.4.4", "0.5.0") == 2
    assert refused([removal, default], reasons, "0.4.4", "0.4.5") == 1  # the removal
    assert refused([removal, default], reasons, "0.4.4", "0.5.0") == 0
    assert refused([removal], reasons, "0.4.4", "1.0.0") == 0
    assert refused([removal], reasons, "1.2.0", "1.3.0") == 1
    assert refused([removal], reasons, "1.2.0", "2.0.0") == 0
    assert refused([removal], {removal.path: " "}, "0.4.4", "0.5.0") == 1
