"""Compare this checkout's public API with the latest published release and apply the versioning policy.

    python scripts/ci/check_api_compatibility.py                      # against the latest release on PyPI
    python scripts/ci/check_api_compatibility.py --baseline FILE.whl  # against a given wheel

The snapshot in tests/contract/public_api.json can be regenerated; a published release cannot. Each breaking or
doubtful difference needs a reason in tests/contract/accepted_changes.json, and a breaking one also needs a
release that may break (docs/PUBLIC_API.md).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = ROOT / "tests" / "contract"
sys.path.insert(0, str(CONTRACT))

from compatibility import COMPATIBLE, differences, summary, violations  # noqa: E402

SOURCE_PATHS = (ROOT / "serverside_pivot" / "pivot_engine", ROOT / "serverside_pivot")


def published_wheel(target: Path) -> Path:
    subprocess.run(
        [sys.executable, "-m", "pip", "download", "serverside-pivot", "--no-deps", "--only-binary", ":all:",
         "--quiet", "--disable-pip-version-check", "--dest", str(target)],
        check=True,
    )
    (wheel,) = target.glob("serverside_pivot-*.whl")
    return wheel


def surface_of(paths: Sequence[Path], work: Path, name: str) -> Dict[str, Any]:
    """Collect in a child process, so the two versions never share imported modules."""
    output = work / f"{name}.json"
    code = (
        "import runpy, sys; script, output, *paths = sys.argv[1:]; sys.path[:0] = paths; "
        "sys.argv = [script, '--output', output]; runpy.run_path(script, run_name='__main__')"
    )
    environment = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    done = subprocess.run(
        [sys.executable, "-c", code, str(CONTRACT / "surface.py"), str(output), *map(str, paths)],
        cwd=work, env=environment, capture_output=True, text=True, timeout=600,
    )
    if not output.is_file():
        raise SystemExit(f"Could not read the public API of {name}:\n{done.stdout}{done.stderr}")
    return json.loads(output.read_text(encoding="utf-8"))


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, help="a published wheel (default: the latest on PyPI)")
    options = parser.parse_args(argv)
    version = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    accepted = json.loads((CONTRACT / "accepted_changes.json").read_text(encoding="utf-8"))
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
        work = Path(directory)
        wheel = options.baseline.resolve() if options.baseline else published_wheel(work)
        published = re.match(r"serverside_pivot-(\d+\.\d+\.\d+)", wheel.name)
        if published is None:
            raise SystemExit(f"Not a serverside-pivot release wheel: {wheel.name}")
        installed = work / "published"
        with zipfile.ZipFile(wheel) as archive:
            archive.extractall(installed)
        old = surface_of([installed], work, "published")
        new = surface_of(SOURCE_PATHS, work, "current")
    changes = differences(old, new)
    for change in changes:
        print(change)
    print(f"{published.group(1)} -> {version}: {summary(changes)}")
    problems = violations(changes, accepted, published=published.group(1), version=version)
    unused = sorted(set(accepted) - {change.path for change in changes if change.level != COMPATIBLE})
    problems += [f"accepted_changes.json lists {path!r}, which is not a change" for path in unused]
    if problems:
        print("\nNot allowed by docs/PUBLIC_API.md:", *problems, sep="\n  ", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main())
