"""Browser certification of the AG Grid SSRM adapter (docs/architecture/AG_GRID_SSRM.md).

    python scripts/certify_ssrm_reference.py [--artifact-dir DIR]

Runs the unmodified reference grid (``reference/ag_grid_36_2``, AG Grid 36.2 Enterprise SSRM) twice in
headless Chrome: once on the reference's own TS processor, once on the product's ``/v1/ssrm`` endpoints
(``REFERENCE_SSRM_BACKEND``). Both grids take the same steps; after each, what the grid displays (rows,
levels, group labels, footers, values) must match.

Two differences are by design and are normalised, not hidden:
* text order: the product sorts text in binary order (REQ-BACK-002), the reference with an en-GB collator.
  Steps that order by a group column, or leave the order to the server, compare each sibling set as a set;
  steps that order by a value compare the exact order.
* the product's rows carry ``__ssrmKey`` / ``__ssrmId`` and every dimension of the path.
Browser errors on either grid, other than the allowlisted AG Grid licence diagnostics, fail the run.
Each reference server has its own Vite HMR port (``REFERENCE_HMR_PORT``): two would race for the default one.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "reference" / "ag_grid_36_2"
BACKEND_PORT, TS_PORT, PRODUCT_PORT = 8767, 4181, 4182
TS_HMR_PORT, PRODUCT_HMR_PORT = 24681, 24682  # each Vite server its own, never the shared default

# Each step: (name, JavaScript run against window.referenceGrid as `api`, exact order?).
EXPAND_ALL = """
const pending = [];
api.forEachNode((node) => { if (node.group && !node.expanded && node.isExpandable?.() !== false) pending.push(node); });
pending.forEach((node) => api.setRowNodeExpanded(node, true));
return pending.length;
"""
STEPS = [
    ("initial pivot load", "return 0;", False),
    ("expand every group (pivot)", EXPAND_ALL, False),
    ("sort by the Total|ventes_€ pivot column, descending", """
const column = (api.getPivotResultColumns() || []).find((c) => c.getColId() === 'Total|ventes_€');
if (!column) throw new Error('no Total|ventes_€ pivot result column');
api.applyColumnState({ state: [{ colId: column.getColId(), sort: 'desc' }], defaultState: { sort: null } });
return 0;""", True),
    ("sort by the Q1|écart pivot column, ascending", """
const column = (api.getPivotResultColumns() || []).find((c) => c.getColId() === 'Q1|écart');
api.applyColumnState({ state: [{ colId: column.getColId(), sort: 'asc' }], defaultState: { sort: null } });
return 0;""", True),
    ("pivot mode off", "api.setGridOption('pivotMode', false); return 0;", False),
    ("expand every group to the records", EXPAND_ALL, False),
    ("expand the records' parents again", EXPAND_ALL, False),
    ("sort by the écart value, ascending", """
api.applyColumnState({ state: [{ colId: 'écart', sort: 'asc' }], defaultState: { sort: null } });
return 0;""", True),
    ("filter region to München", """
api.setFilterModel({ scope: { filterType: 'set', values: ['Included'] },
                     region: { filterType: 'set', values: ['München'] } });
return 0;""", False),
    ("all scopes, sum of unités descending", """
api.setFilterModel({});
api.applyColumnState({ state: [{ colId: 'unités', sort: 'desc' }], defaultState: { sort: null } });
return 0;""", True),
]

SNAPSHOT = """
const rows = window.referenceEvidence.displayedRows();
const groupCells = window.referenceEvidence.visibleCells()
  .filter((c) => c.colId === 'ag-Grid-AutoColumn').map((c) => c.text).sort();
return { rows, groupCells, stubs: rows.filter((r) => r.id === null || (r.data === null && !r.footer)).length,
         traces: window.referenceEvidence.trace().length };
"""


def _start(cmd, *, cwd, env=None, log):
    return subprocess.Popen(cmd, cwd=cwd, env={**os.environ, **(env or {})}, stdout=log, stderr=subprocess.STDOUT)


def _stop_tree(process: subprocess.Popen) -> None:
    """Stop a server and its children: ``tsx.cmd`` is a wrapper, the server is its Node child."""
    if process.poll() is None and os.name == "nt":
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(process.pid)], capture_output=True, check=False)
    elif process.poll() is None:
        process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()


def _port_free(port: int) -> bool:
    import socket

    with socket.socket() as probe:
        return probe.connect_ex(("127.0.0.1", port)) != 0


def _wait_http(url: str, seconds: float = 90) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            with urlopen(url, timeout=2) as response:  # nosec B310 - local loopback only
                if response.status in (200, 404, 405):
                    return
        except OSError as error:
            if getattr(error, "code", None) in (404, 405):
                return
        time.sleep(0.5)
    raise RuntimeError(f"{url} did not come up")


def _settle(driver, timeout: float = 30) -> dict:
    """Wait until no row is loading and no request arrived for 600 ms."""
    deadline = time.monotonic() + timeout
    last, since = None, time.monotonic()
    while time.monotonic() < deadline:
        snap = driver.execute_script(SNAPSHOT)
        key = (snap["traces"], len(snap["rows"]), snap["stubs"], tuple(snap["groupCells"]))
        if key != last:
            last, since = key, time.monotonic()
        elif snap["stubs"] == 0 and time.monotonic() - since > 0.6:
            return snap
        time.sleep(0.15)
    raise TimeoutError("the grid did not settle")


def _number(value):
    if isinstance(value, float) and math.isfinite(value):
        return round(value, 9)
    return value


def _tree(rows: list) -> list:
    """(path, footer, data) per displayed row. A group's path is its ancestors' labels and its own; a record's
    ends with its ``rowId``; the grand total footer is ("Total",)."""
    out, stack = [], []
    for row in rows:
        level = max(row["level"] or 0, 0)
        stack = stack[:level]
        raw = dict(row["data"] or {})
        raw.update(raw.get("__ssrmLabels") or {})  # the product's group fields hold typed keys
        data = {k: _number(v) for k, v in raw.items() if not k.startswith("__ssrm")}
        if row["footer"]:
            path = (*stack, "Total")
        elif row["label"] == "":
            path = (*stack, data.get("rowId"))
        else:
            label = _display_key(row["label"])
            path = (*stack, label)
            stack.append(label)
        out.append((path, row["footer"], data))
    return out


def _display_key(key) -> str:
    """A group's key as text: the product sends typed canonical keys, the reference plain values."""
    from pivot_engine.core.identity import CanonicalScalarCodec

    try:
        return str(CanonicalScalarCodec.decode(key))
    except (ValueError, KeyError, TypeError):
        return str(key)


def _expected_group_cells(rows: list) -> list:
    """The auto group column's text per displayed row: a group's decoded label, "Total" on the footer,
    nothing on a record (the reference grid's own rendering of the same rows)."""
    out = []
    for row in rows:
        if row["footer"]:
            out.append("Total")
        elif row["label"] == "":
            out.append("")
        else:
            out.append(_display_key(row["label"]))
    return sorted(out)


def _compare(reference: list, product: list, exact: bool) -> list:
    """Differences between the two displays; ``exact`` also compares the order."""
    problems = []
    ref, got = _tree(reference), _tree(product)
    if len(ref) != len(got):
        problems.append(f"row count {len(got)} != reference {len(ref)}")
    if not exact:
        ref, got = sorted(ref, key=lambda r: json.dumps(r[:2], default=str)), sorted(
            got, key=lambda r: json.dumps(r[:2], default=str))
    for (rp, rf, rd), (gp, gf, gd) in zip(ref, got):
        if (rp, rf) != (gp, gf):
            problems.append(f"row {gp!r} where the reference shows {rp!r}")
            continue
        for key, value in rd.items():
            if key not in gd:
                problems.append(f"{rp!r}: missing {key!r}")
            elif gd[key] != value:
                problems.append(f"{rp!r}: {key!r} = {gd[key]!r}, reference {value!r}")
    return problems


# The AG Grid licence banner lines: the only allowlisted browser messages (tests/flagship_reference_support.py).
LICENCE_BANNERS = {"AG Grid and AG Charts Enterprise License", "AG Grid Enterprise License"}  # ESM / UMD bundle
LICENCE_LINES = {
    *LICENCE_BANNERS,
    "All AG Grid Enterprise features are unlocked for trial.",
    "License Key Not Found",
    "All AG Grid and AG Charts Enterprise features are unlocked for trial.",
    "If you want to hide the watermark please email info@ag-grid.com for a trial license key.",
}


def _console_text(entry: dict):
    if entry.get("source") != "console-api":
        return None
    quoted = re.search(r'"([^"\n]*)"\s*$', entry.get("message", ""))
    return quoted.group(1) if quoted else None


def _licence_line(entries: list, entry: dict) -> bool:
    banner = any((_console_text(e) or "").strip("* ") in LICENCE_BANNERS for e in entries)
    text = _console_text(entry)
    return banner and text is not None and (text.strip("* ") in LICENCE_LINES
                                            or bool(re.fullmatch(r"\*{10,}", text.strip())))


def _browser_errors_from(entries: list) -> list:
    return [e.get("message", "") for e in entries if e.get("level") == "SEVERE" and not _licence_line(entries, e)]


def _browser_errors(driver) -> list:
    return _browser_errors_from(driver.get_log("browser"))


def _run_grid(port: int) -> tuple:
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.support.ui import WebDriverWait

    options = Options()
    options.add_argument("--headless=new")
    options.add_argument("--window-size=1680,4000")  # tall: every row of the parity fixture is rendered
    options.set_capability("goog:loggingPrefs", {"browser": "ALL"})
    driver = webdriver.Chrome(options=options)
    try:
        driver.get(f"http://127.0.0.1:{port}/")
        WebDriverWait(driver, 60).until(lambda b: b.execute_script("return window.referenceEvidence?.ready === true"))
        snapshots = []
        for name, script, _exact in STEPS:
            driver.execute_script("const api = window.referenceGrid;\n" + script)
            snap = _settle(driver)
            # A sort or filter reloads the groups collapsed: expand everything again, one level per round,
            # so every step compares the whole tree (children order under each sort included).
            while driver.execute_script("const api = window.referenceGrid;\n" + EXPAND_ALL):
                snap = _settle(driver)
            snapshots.append({"step": name, "rows": snap["rows"], "groupCells": snap["groupCells"]})
        trace = driver.execute_script("return window.referenceEvidence.trace();")
        return snapshots, trace, _browser_errors(driver)
    finally:
        driver.quit()


CONTRACT_EXPAND = """
const pending = [];
window.contract.api.forEachNode((n) => { if (n.group && !n.expanded && !n.stub) pending.push(n); });
pending.forEach((n) => window.contract.api.setRowNodeExpanded(n, true));
return pending.length;
"""


def _contract_settle(driver, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    last, since = None, time.monotonic()
    while time.monotonic() < deadline:
        key = driver.execute_script("const r = window.contract.rows();"
                                    "return [window.contract.trace().length, r.length, r.filter(x => x.stub).length];")
        if key != last:
            last, since = key, time.monotonic()
        elif key[2] == 0 and time.monotonic() - since > 0.6:
            return
        time.sleep(0.15)
    raise TimeoutError("the contract grid did not settle")


def _contract_expand_all(driver) -> None:
    _contract_settle(driver)
    while driver.execute_script(CONTRACT_EXPAND):
        _contract_settle(driver)


def _run_contract(port: int) -> dict:
    """The integration the adapter documents, on AG Grid itself: NULL and 2^53+1 group members route to their
    own children, decimals stay exact, a colId that is not its field filters and sorts, every row has a
    unique id, and AG Grid raises no warning."""
    from selenium import webdriver
    from selenium.webdriver.chrome.options import Options
    from selenium.webdriver.support.ui import WebDriverWait

    options = Options()
    options.add_argument("--headless=new")
    options.add_argument("--window-size=1400,2400")
    options.set_capability("goog:loggingPrefs", {"browser": "ALL"})
    driver = webdriver.Chrome(options=options)
    checks: dict = {}

    def labels(level: int, field: str) -> list:
        return [(r["data"] or {}).get("__ssrmLabels", {}).get(field)
                for r in driver.execute_script("return window.contract.rows();") if r["group"] and r["level"] == level]

    try:
        driver.get(f"http://127.0.0.1:{port}/contract")
        WebDriverWait(driver, 60).until(lambda b: b.execute_script("return !!window.contract"))
        _contract_expand_all(driver)
        rows = driver.execute_script("return window.contract.rows();")
        trace = driver.execute_script("return window.contract.trace();")
        records = [r for r in rows if not r["group"]]
        null_group = next((r for r in rows if r["group"] and r["level"] == 0
                           and (r["data"] or {}).get("__ssrmLabels", {}).get("region", "") is None), None)
        under_null = [(r["data"] or {}).get("id") for r in records if (r["data"] or {}).get("region", "") is None]
        checks["every request succeeds"] = all(e.get("status") == 200 for e in trace)
        checks["the root is requested once (a NULL key never routes to the root)"] = sum(
            1 for e in trace if not e["request"]["groupKeys"]) == 1
        checks["the NULL group has a typed, non-null key"] = bool(null_group) and isinstance(null_group["key"], str)
        checks["the NULL group expands to its own records"] = sorted(under_null, key=str) == [2, 3]
        checks["2^53+1 routes exactly"] = "9007199254740993" in driver.execute_script(
            "return window.contract.groupCells();") and any(
            (r["data"] or {}).get("id") == 2 and (r["data"] or {}).get("big") == "9007199254740993" for r in records)
        checks["all five records shown, with unique keyed ids"] = (
            sorted(str((r["data"] or {}).get("id")) for r in records) == ["1", "2", "3", "4", "5"]
            and all(str(r["id"]).startswith("r[") for r in records))
        checks["every row id is unique"] = len({r["id"] for r in rows}) == len(rows)
        amounts = driver.execute_script("return window.contract.amountCells();")
        checks["decimals display exactly"] = {"1.123456789012345678", "1.123456789012345679"} <= set(amounts)
        north = next((r for r in rows if r["group"] and r["level"] == 0
                      and (r["data"] or {}).get("__ssrmLabels", {}).get("region") == "N"), None)
        checks["a value column with colId != field shows its aggregate (colId = a group field)"] = (
            north is not None and (north["data"].get("totals") or {}).get("amount") == "1.123456789012345678"
            and "1.123456789012345678" in amounts and all(text != "" for text in amounts))
        record_values = {v["id"]: v["value"] for v in driver.execute_script(
            "return window.contract.cellValues('region');") if not v["group"]}
        checks["record rows show the dotted, mapped value column"] = record_values == {
            1: "1.123456789012345678", 2: "1.123456789012345679", 3: "2.000000000000000000",
            4: "3.000000000000000000", 5: "-4.000000000000000000"}

        driver.execute_script("window.contract.api.applyColumnState("
                              "{state: [{colId: 'place', sort: 'desc'}], defaultState: {sort: null}});")
        _contract_expand_all(driver)
        last_root = [e for e in driver.execute_script("return window.contract.trace();")
                     if not e["request"]["groupKeys"]][-1]["request"]
        checks["custom colId sorts (desc, NULL last)"] = (
            labels(0, "region") == ["S", "N", None]
            and [(m["colId"], m["sort"]) for m in last_root["sortModel"]] == [("place", "desc")])

        driver.execute_script("window.contract.api.setFilterModel({place: {filterType: 'set', values: ['S']}});")
        _contract_expand_all(driver)
        checks["custom colId filters"] = labels(0, "region") == ["S"]

        driver.execute_script("window.contract.api.setFilterModel("
                              "{region: {filterType: 'set', values: ['1.123456789012345678']}});")
        _contract_expand_all(driver)
        shown = [(r["data"] or {}).get("id") for r in driver.execute_script("return window.contract.rows();")
                 if not r["group"]]
        checks["an exact decimal Set Filter value selects exactly its record"] = shown == [1]

        entries = driver.get_log("browser")
        warnings = [e["message"] for e in entries if "AG Grid" in e.get("message", "")
                    and e.get("level") in {"WARNING", "SEVERE"} and not _licence_line(entries, e)]
        errors = _browser_errors_from(entries)
        checks["no AG Grid warnings and no browser errors"] = not warnings and not errors
        return {"checks": checks, "warnings": warnings + errors}
    finally:
        driver.quit()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--artifact-dir", type=Path, default=ROOT / "artifacts" / "ssrm-certification")
    args = parser.parse_args()
    args.artifact_dir.mkdir(parents=True, exist_ok=True)
    tsx = REFERENCE / "node_modules" / ".bin" / ("tsx.cmd" if os.name == "nt" else "tsx")
    processes = []
    with open(args.artifact_dir / "servers.log", "w", encoding="utf-8") as log:
        busy = [port for port in (BACKEND_PORT, TS_PORT, PRODUCT_PORT, TS_HMR_PORT, PRODUCT_HMR_PORT)
                if not _port_free(port)]
        if busy:  # a stale server would be certified instead of this code
            raise SystemExit(f"ports already in use: {busy}; stop those servers first")
        try:
            processes.append(_start([sys.executable, str(ROOT / "scripts" / "ssrm_reference_backend.py"),
                                     "--port", str(BACKEND_PORT)], cwd=ROOT, log=log))
            # Two Vite servers would race for the default HMR WebSocket port, and the loser's page logs errors.
            processes.append(_start([str(tsx), "src/server.ts"], cwd=REFERENCE, log=log, env={
                "REFERENCE_PORT": str(TS_PORT), "REFERENCE_SSRM_BACKEND": "", "REFERENCE_HMR_PORT": str(TS_HMR_PORT)}))
            processes.append(_start([str(tsx), "src/server.ts"], cwd=REFERENCE, log=log, env={
                "REFERENCE_PORT": str(PRODUCT_PORT), "REFERENCE_HMR_PORT": str(PRODUCT_HMR_PORT),
                "REFERENCE_SSRM_BACKEND": f"http://127.0.0.1:{BACKEND_PORT}/v1/ssrm/flagship"}))
            _wait_http(f"http://127.0.0.1:{BACKEND_PORT}/v1/ssrm/flagship/rows")
            _wait_http(f"http://127.0.0.1:{TS_PORT}/reference-config.json")
            _wait_http(f"http://127.0.0.1:{PRODUCT_PORT}/reference-config.json")

            reference, ref_trace, ref_errors = _run_grid(TS_PORT)
            product, product_trace, product_errors = _run_grid(PRODUCT_PORT)
            try:
                contract = _run_contract(BACKEND_PORT)
            except Exception as error:  # a broken contract can hang or reshape the grid: a failure, reported
                contract = {"checks": {f"the contract grid ran ({type(error).__name__}: {error})": False},
                            "warnings": []}
        finally:
            for process in processes:
                _stop_tree(process)

    report = {"steps": [], "browser_errors": {"reference": ref_errors, "product": product_errors}}
    failed = bool(ref_errors or product_errors)  # either grid's errors make its display untrustworthy
    for (name, _script, exact), ref, got in zip(STEPS, reference, product):
        problems = _compare(ref["rows"], got["rows"], exact)
        shown = _expected_group_cells(got["rows"])
        if got["groupCells"] != shown:  # what the user reads: labels, never the typed keys
            problems.append(f"group cells {got['groupCells']} != the rows' labels {shown}")
        failed |= bool(problems)
        report["steps"].append({"step": name, "exact_order": exact, "rows": len(got["rows"]), "problems": problems})
        print(f"{'PASS' if not problems else 'FAIL'}  {name}  ({len(got['rows'])} rows)")
        for problem in problems[:10]:
            print(f"      {problem}")
    report["contract"] = contract
    for check, ok in contract["checks"].items():
        failed |= not ok
        print(f"{'PASS' if ok else 'FAIL'}  contract: {check}")
    for warning in contract["warnings"][:10]:
        print(f"      {warning}")
    for name, data in [("report", report), ("reference_display", reference), ("product_display", product),
                       ("reference_trace", ref_trace), ("product_trace", product_trace)]:
        (args.artifact_dir / f"{name}.json").write_text(json.dumps(data, indent=1, ensure_ascii=False, default=str),
                                                        encoding="utf-8")
    for grid, errors in (("reference", ref_errors), ("product", product_errors)):
        print(f"{'FAIL' if errors else 'PASS'}  no browser errors on the {grid} grid")
        if errors:
            print(*errors, sep="\n      ")
    print("CERTIFIED" if not failed else "NOT CERTIFIED", "-", args.artifact_dir)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
