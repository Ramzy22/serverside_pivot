from graphlib import TopologicalSorter
from pathlib import Path
import re


HOOKS = Path(__file__).resolve().parents[1] / "serverside_pivot" / "src" / "lib" / "hooks"


def test_hooks_are_small_typescript_modules_without_cycles():
    graph = TopologicalSorter()
    files = [path for path in HOOKS.rglob("*") if path.is_file()]
    assert files
    for path in files:
        assert path.suffix in {".ts", ".tsx"}, path
        source = path.read_text(encoding="utf-8")
        assert len(source.splitlines()) <= 1000, path
        assert "@ts-nocheck" not in source, path
        for specifier in re.findall(r"""\bfrom\s+['"](\.[^'"]+)['"]""", source):
            target = (path.parent / specifier).resolve()
            if target.is_relative_to(HOOKS):
                graph.add(path.with_suffix(""), target.with_suffix(""))
    graph.prepare()
