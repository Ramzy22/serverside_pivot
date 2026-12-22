"""The API reference: signatures read from the source, so they match the version the page names."""
from __future__ import annotations

import ast
import re

from visuals import ROOT

PACKAGE = ROOT / "serverside_pivot"
ENGINE = "pivot_engine/pivot_engine/"

# (section, [(name, file, import, what it does)])
REFERENCE = [
    ("Connect to data", [
        ("create_tanstack_adapter", ENGINE + "tanstack_adapter.py", "from pivot_engine import create_tanstack_adapter",
         "Opens a database from a connection URI and returns the adapter every host uses."),
        ("load_data", ENGINE + "tanstack_adapter.py", "adapter.load_data",
         "Registers a pandas or Polars DataFrame, an Arrow table or an Ibis table. Ibis tables are not copied."),
        ("register_sql_dataset", ENGINE + "scalable_pivot_controller.py", "adapter.controller.register_sql_dataset",
         "Registers a read-only Oracle query whose parameters each request binds."),
        ("configure_pivot_execution", ENGINE + "client_mode.py", "from pivot_engine import configure_pivot_execution",
         "Chooses between the browser engine and the server for a dataset."),
    ]),
    ("Show a pivot", [
        ("st_serverside_pivot", "streamlit_serverside_pivot/__init__.py", "from streamlit_serverside_pivot import st_serverside_pivot",
         "Renders a pivot in a Streamlit script."),
        ("pivot_routes", "streamlit_serverside_pivot/__init__.py", "from streamlit_serverside_pivot import pivot_routes",
         "The routes that st.App needs for the pivot."),
        ("register_pivot_app", ENGINE + "dash_integration.py", "from pivot_engine import register_pivot_app",
         "Connects a DashTanstackPivot to an adapter and registers its callbacks."),
    ]),
    ("Serve HTTP clients", [
        ("register_runtime_http_transport", ENGINE + "runtime/http_transport.py", "from pivot_engine import register_runtime_http_transport",
         "Adds the pivot API that React uses to a FastAPI app."),
        ("register_ssrm_api", ENGINE + "runtime/ssrm_service.py", "from pivot_engine.runtime import register_ssrm_api",
         "Adds the AG Grid Server-Side Row Model endpoints to a FastAPI app."),
        ("prewarm", ENGINE + "runtime/service.py", "PivotRuntimeService.prewarm",
         "Builds a view's aggregates before the first visitor asks for them."),
    ]),
    ("Live updates", [
        ("push_stream_changes", ENGINE + "tanstack_adapter.py", "adapter.push_stream_changes",
         "Changes rows and sends the affected cells to open pivots."),
        ("capture_baseline", ENGINE + "tanstack_adapter.py", "adapter.capture_baseline",
         "Keeps a copy of a table to compare live values with."),
    ]),
]


def signature(name: str, file: str) -> str:
    tree = ast.parse((PACKAGE / file).read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            args = ast.unparse(node.args)
            parts, depth, start = [], 0, 0
            for i, char in enumerate(args):
                depth += (char in "([{") - (char in ")]}")
                if char == "," and depth == 0:
                    parts.append(args[start:i].strip())
                    start = i + 1
            parts = [p for p in [*parts, args[start:].strip()] if p and p != "self"]
            head = ("async def " if isinstance(node, ast.AsyncFunctionDef) else "def ") + name
            one_line = f"{head}({', '.join(parts)})"
            return one_line if len(one_line) < 88 else head + "(\n" + "".join(f"    {p},\n" for p in parts) + ")"
    raise SystemExit(f"API reference: {name} is no longer in {file}")


def version() -> str:
    text = (PACKAGE / "pyproject.toml").read_text(encoding="utf-8")
    return re.search(r'^version = "(.+?)"', text, re.M).group(1)
