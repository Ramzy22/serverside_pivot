import ast
from pathlib import Path


ENGINE_ROOT = (
    Path(__file__).resolve().parents[1]
    / "serverside_pivot"
    / "pivot_engine"
    / "pivot_engine"
)
TRANSPORT_ROOT = ENGINE_ROOT / "transport"


def _source(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _method(source: str, name: str) -> ast.FunctionDef:
    tree = ast.parse(source)
    return next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == name
    )


TANSTACK_TYPES = {"TanStackOperation", "TanStackRequest", "TanStackResponse"}


def test_legacy_imports_reexport_the_same_tanstack_types():
    import pivot_engine
    from pivot_engine import tanstack_adapter, transport
    from pivot_engine.transport import contracts
    from pivot_engine.types import tanstack

    for name in TANSTACK_TYPES:
        model = getattr(tanstack, name)
        assert model.__module__ == tanstack.__name__
        for module in (tanstack_adapter, transport, contracts):
            assert getattr(module, name) is model
    assert pivot_engine.TanStackOperation is tanstack.TanStackOperation
    assert pivot_engine.TanStackRequest is tanstack.TanStackRequest


def test_engine_imports_tanstack_types_directly():
    violations = []
    for path in [ENGINE_ROOT.parent / "__init__.py", *ENGINE_ROOT.rglob("*.py")]:
        source = _source(path)
        if not any(name in source for name in TANSTACK_TYPES):
            continue
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.ImportFrom):
                continue
            if (node.module or "").endswith("types.tanstack"):
                continue
            if any(alias.name in TANSTACK_TYPES for alias in node.names):
                violations.append(f"{path.name}:{node.lineno} from {node.module}")
    assert not violations, violations


def test_adapter_delegates_request_and_response_mapping():
    source = _source(ENGINE_ROOT / "tanstack_adapter.py")
    request_method = _method(source, "convert_tanstack_request_to_pivot_spec")
    response_method = _method(source, "convert_pivot_result_to_tanstack_format")

    assert request_method.end_lineno - request_method.lineno + 1 <= 10
    assert response_method.end_lineno - response_method.lineno + 1 <= 15
    assert "self._request_mapper.convert_tanstack_request_to_pivot_spec" in source
    assert "self._response_mapper.convert_pivot_result_to_tanstack_format" in source


def test_transport_mappers_do_not_import_adapter_facade():
    for filename in ["contracts.py", "request_mapper.py", "response_mapper.py"]:
        tree = ast.parse(_source(TRANSPORT_ROOT / filename), filename=filename)
        imports = [
            node
            for node in ast.walk(tree)
            if isinstance(node, (ast.Import, ast.ImportFrom))
        ]
        assert not any(
            isinstance(node, ast.ImportFrom)
            and "tanstack_adapter" in (node.module or "")
            for node in imports
        ), filename


def test_transport_capabilities_stay_below_god_object_limit():
    for filename in ["contracts.py", "request_mapper.py", "response_mapper.py"]:
        line_count = len(_source(TRANSPORT_ROOT / filename).splitlines())
        assert line_count <= 1_500, f"{filename} grew to {line_count} lines"
