"""Run Dash component generation and fail on react-docgen parser errors."""

from __future__ import annotations

import json
from copy import deepcopy
import subprocess
import sys
import tempfile
from pathlib import Path

import dash
from dash.development.component_generator import generate_components, reserved_words


DOCGEN_ERROR_MARKERS = (
    "Error with path",
    "did not recognize object of type",
    "Multiple exported component definitions found",
    "Cannot convert undefined or null to object",
)


def display_docgen_output(output: str) -> None:
    """Keep actionable docgen output while suppressing repetitive TS field notices."""
    visible_lines = [
        line for line in output.splitlines()
        if line and not line.startswith("Description for DashTanstackPivot.react.")
    ]
    visible = "\n".join(visible_lines).strip()
    if visible:
        print(visible)


def extract_typescript_metadata(package_root: Path, public_component: Path) -> dict[str, object]:
    """Run Dash's TS extractor with the optional-object union bug fixed.

    Dash's current extractor discards non-primitive union members. Optional
    interface and array props are represented by TypeScript as
    ``Shape | undefined`` and ``Shape[] | undefined``, so they used to be
    emitted as ``any``.  Patch a temporary copy rather than editing Dash in
    site-packages; the replacement retains every member except ``undefined``.
    """
    dash_extractor = Path(dash.__file__).with_name("extract-meta.js")
    source = dash_extractor.read_text(encoding="utf-8")
    legacy_filter = """return (
                    unionSupport.includes(typeName) ||
                    isArray(checker.typeToString(t))
                );"""
    replacement_filter = """return !(t.getFlags() & ts.TypeFlags.Undefined);"""
    if source.count(legacy_filter) != 1:
        raise RuntimeError("Dash TypeScript extractor no longer has the expected union filter.")
    patched_source = source.replace(legacy_filter, replacement_filter)
    reserved_patterns = "|".join(f"^{word}$" for word in reserved_words)
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            suffix=".js",
            prefix="dash_extract_meta_typed_",
            dir=package_root,
            encoding="utf-8",
            delete=False,
        ) as temporary:
            temporary.write(patched_source)
            temporary_path = Path(temporary.name)
        result = subprocess.run(
            ["node", str(temporary_path), "^_", reserved_patterns, str(public_component)],
            cwd=package_root,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)

    diagnostics = result.stderr or ""
    if diagnostics:
        display_docgen_output(diagnostics)
    if result.returncode != 0:
        raise RuntimeError(f"Dash TypeScript metadata extraction failed (status={result.returncode}).")
    if any(marker in diagnostics for marker in DOCGEN_ERROR_MARKERS):
        raise RuntimeError("Dash component docgen emitted parser errors.")
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise RuntimeError(f"Dash TypeScript metadata extractor returned invalid JSON: {error}") from error

# This is the Dash/Python API contract. TypeScript is now the metadata source,
# so a prop added to (or accidentally removed from) the public interface must
# be an intentional, reviewed API change rather than a side effect of docgen.
EXPECTED_DASH_PROP_NAMES = frozenset({
    'activeReportId', 'autoSizeStrategy', 'availableFieldList', 'cellUpdate', 'cellUpdates',
    'chartCanvasPanes', 'chartDefaults', 'chartDefinitions', 'chartEvent',
    'chartServerWindow', 'colFields', 'columnOrder', 'columnPinned',
    'columnPinning', 'columnSizing', 'columnVisibility', 'conditionalFormatting',
    'customDimensions', 'data', 'datasetParameters', 'decimalPlaces', 'defaultTheme',
    'defaultValueFormat', 'detailConfig', 'detailMode', 'diffConfig', 'drillEndpoint',
    'duckdbBundleUrl', 'editLifecycleEvent', 'editState', 'editingConfig', 'expanded',
    'fieldPanelSizes', 'filters', 'fitToWidth', 'grandTotalPosition', 'groupAllowUnbalanced',
    'headerFormatting', 'id', 'immersiveExitPosition', 'immersiveMode', 'loadWebFonts',
    'localeText', 'measureAxis', 'measureGroups', 'mergedHeaderSeparator',
    'numberGroupSeparator', 'paginationConfig', 'performanceConfig',
    'persistence', 'persistence_type', 'pinningOptions', 'pinningPresets',
    'pivotTitle', 'reportDef', 'reset', 'rowFields', 'rowHeaderLabel', 'rowMove', 'rowPinned',
    'rowPinning', 'rowSelection', 'runtimeRequest', 'runtimeResponse',
    'saveViewTrigger', 'savedReports', 'savedView', 'selectedRows', 'serverSide',
    'setProps', 'showColTotals', 'showGrandTotal', 'showRowTotals', 'showSubtotals', 'sortEvent',
    'sortLock', 'sortOptions', 'sorting', 'sparklineFields', 'streamUpdates', 'streamingConfig', 'style', 'table',
    'tableCanvasSize', 'themeOverrides', 'treeConfig', 'uiConfig', 'unbalancedValues',
    'unitSuffix', 'valConfigs', 'validationRules', 'valueScale',
    'viewMode', 'viewState',
})


# Dash's TypeScript extractor currently omits comments on optional interface
# members. Keep this public compatibility policy explicit in both metadata and
# generated Python docstrings instead of allowing legacy edit props to imply a
# supported editing feature.
LEGACY_EDITING_PROP_DESCRIPTIONS = {
    "cellUpdate": "Deprecated compatibility input. Editing is unsupported and this value is ignored.",
    "cellUpdates": "Deprecated compatibility input. Editing is unsupported and this value is ignored.",
    "editingConfig": "Deprecated compatibility input. Editing is unsupported and this value is ignored.",
    "editLifecycleEvent": "Deprecated compatibility input. Editing is unsupported and this value is ignored.",
    "editState": "Deprecated compatibility input. Editing is unsupported and this value is ignored.",
}


def normalize_typescript_types(node: object) -> object:
    """Restore the types that TypeScript splits and Dash's extractor cannot name.

    TypeScript represents ``boolean`` as the union ``false | true``, and the
    extractor describes each half, and ``unknown``, as an object shape. Dash
    checks props against these types when an app runs with ``debug=True``, so a
    wrong type makes it reject valid values and leave the grid blank.
    """
    if isinstance(node, list):
        return [normalize_typescript_types(item) for item in node]
    if not isinstance(node, dict):
        return node
    if node.get("name") == "shape" and node.get("raw") == "unknown":
        return {key: value for key, value in node.items() if key != "value"} | {"name": "any"}
    if node.get("name") == "union" and isinstance(node.get("value"), list):
        members: list[object] = []
        for member in node["value"]:
            if isinstance(member, dict) and member.get("raw") in {"true", "false"}:
                member = {"name": "bool", "raw": "boolean"}
            if member not in members:
                members.append(member)
        node = {**node, "value": members}
    return {key: normalize_typescript_types(value) for key, value in node.items()}


def apply_public_contract_descriptions(metadata: dict[str, object]) -> None:
    """Annotate legacy no-op inputs that TS docgen cannot describe itself."""
    for component in metadata.values():
        if not isinstance(component, dict):
            continue
        props = component.get("props")
        if not isinstance(props, dict):
            continue
        for prop_name, description in LEGACY_EDITING_PROP_DESCRIPTIONS.items():
            prop = props.get(prop_name)
            if isinstance(prop, dict):
                prop["description"] = description


def normalize_generated_metadata(package_root: Path, public_component: Path) -> bool:
    metadata_path = package_root / "serverside_pivot" / "metadata.json"
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        if len(metadata) != 1:
            raise ValueError(f"expected one public component, found {len(metadata)}")
        component = next(iter(metadata.values()))
        stable_source_path = public_component.relative_to(package_root).as_posix()
        metadata_path.write_text(
            json.dumps({stable_source_path: component}, separators=(",", ":")),
            encoding="utf-8",
        )
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"Invalid generated Dash metadata: {error}", file=sys.stderr)
        return False
    return True


def validate_generated_metadata(package_root: Path) -> bool:
    metadata_path = package_root / "serverside_pivot" / "metadata.json"
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        component = next(iter(metadata.values()))
        generated_names = frozenset(component.get("props", {}))
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"Invalid generated Dash metadata: {error}", file=sys.stderr)
        return False
    if generated_names != EXPECTED_DASH_PROP_NAMES:
        missing = sorted(EXPECTED_DASH_PROP_NAMES - generated_names)
        unexpected = sorted(generated_names - EXPECTED_DASH_PROP_NAMES)
        print(
            "Generated Dash metadata changed unexpectedly "
            f"(missing={missing}, unexpected={unexpected}).",
            file=sys.stderr,
        )
        return False
    return True


def write_optional_dash_package_init(package_root: Path) -> None:
    """Emit a Dash-optional package __init__.py so base installs expose __version__."""
    init_path = package_root / "serverside_pivot" / "__init__.py"
    init_source = '''from __future__ import print_function as _

import json
import os as _os
import sys as _sys

__version__ = None

_basepath = _os.path.dirname(__file__)
_filepath = _os.path.abspath(_os.path.join(_basepath, 'package-info.json'))

with open(_filepath, encoding='utf-8') as f:
    package = json.load(f)

package_name = package['name'].replace(' ', '_').replace('-', '_')
__version__ = package['version']

_current_path = _os.path.dirname(_os.path.abspath(__file__))
_this_module = _sys.modules[__name__]


def _package_external_url(filename):
    return 'https://unpkg.com/{}/@{}/{}/{}'.format(
        package_name,
        __version__,
        package_name,
        filename,
    )


def _discover_async_js_dist():
    chunk_suffix = '.{}.min.js'.format(package_name)
    main_bundle = '{}.min.js'.format(package_name)
    try:
        filenames = sorted(_os.listdir(_current_path))
    except OSError:
        return []
    return [
        {
            'relative_package_path': filename,
            'external_url': _package_external_url(filename),
            'namespace': package_name,
            'dynamic': True,
        }
        for filename in filenames
        if filename.endswith(chunk_suffix) and filename != main_bundle
    ]


_js_dist = [
    {
        'relative_package_path': '{}.min.js'.format(package_name),
        'external_url': _package_external_url('{}.min.js'.format(package_name)),
        'namespace': package_name,
    },
    {
        'relative_package_path': '{}.min.js.map'.format(package_name),
        'external_url': _package_external_url('{}.min.js.map'.format(package_name)),
        'namespace': package_name,
        'dynamic': True,
    },
    {
        'dev_package_path': 'proptypes.js',
        'dev_only': True,
        'namespace': package_name,
    },
    *_discover_async_js_dist(),
]

_css_dist = []

try:
    import dash as _dash
except ImportError:
    _dash = None

if _dash is not None:
    if not hasattr(_dash, '__version__'):
        raise TypeError('Dash requires code to be generated')
    # noinspection PyUnresolvedReferences
    from ._imports_ import *  # noqa: F401,F403
    from ._imports_ import __all__ as _generated_all
    from .DashTanstackPivot import DashTanstackPivot

    __all__ = [*list(_generated_all), 'DashTanstackPivot']
    for _component in __all__:
        setattr(locals()[_component], '_js_dist', _js_dist)
        setattr(locals()[_component], '_css_dist', _css_dist)
else:
    __all__ = ['DashTanstackPivot']


def __getattr__(name):
    if name in __all__:
        raise ImportError(
            'Dash support is optional. Install serverside-pivot[dash].'
        )
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
'''
    init_path.write_text(init_source, encoding="utf-8", newline="\n")


def main() -> int:
    package_root = Path(__file__).resolve().parents[1]
    public_component = package_root / "src" / "lib" / "components" / "DashTanstackPivot.react.tsx"
    if not public_component.is_file():
        print(f"Missing public Dash component source: {public_component}", file=sys.stderr)
        return 1

    try:
        metadata = normalize_typescript_types(extract_typescript_metadata(package_root, public_component))
        apply_public_contract_descriptions(metadata)
        generate_components(
            str(public_component),
            "serverside_pivot",
            package_info_filename="package-info.json",
            # Dash's Python generator mutates nested metadata as it derives
            # annotations. Keep the TS-extracted document intact for the
            # published metadata contract.
            metadata=deepcopy(metadata),
        )
        write_optional_dash_package_init(package_root)
        metadata_path = package_root / "serverside_pivot" / "metadata.json"
        metadata_path.write_text(json.dumps(metadata, separators=(",", ":")), encoding="utf-8")
    except (OSError, RuntimeError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1
    if not normalize_generated_metadata(package_root, public_component):
        return 1
    if not validate_generated_metadata(package_root):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
