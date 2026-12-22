"""The Dash quickstart and examples show values when an app runs with ``debug=True``.

Dash checks every prop against ``proptypes.js`` only in debug mode, and replaces
a component whose props it rejects with an error. The grid is then blank.
"""

import json
import os
import re
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen

import pytest
from selenium import webdriver
from selenium.common.exceptions import TimeoutException, WebDriverException
from selenium.webdriver.support.ui import WebDriverWait

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "serverside_pivot"
# A separate process, as for a user: under pytest the checkout's outer
# ``serverside_pivot`` folder can hide the package that has ``proptypes.js``.
RUN = ("import runpy, sys; app = runpy.run_path(sys.argv[1])['app']; "
       "app.run(debug=True, use_reloader=False, port=int(sys.argv[2]))")

# Cells that hold a number, per grid: row labels alone do not count.
GRIDS = """
return [...document.querySelectorAll('[role="grid"]')].map(grid =>
    [...grid.querySelectorAll('[role="gridcell"]')].filter(cell => /^[-+$]*[0-9]/.test(cell.innerText.trim())).length)
"""
ERRORS = "return [...document.querySelectorAll('.dash-fe-error__title, .dash-error-card')].map(e => e.innerText)"


def _readme_quickstart(readme, folder):
    blocks = re.findall(r"```python\n(.*?)```", (ROOT / readme).read_text(encoding="utf-8"), re.S)
    apps = [block for block in blocks if "register_pivot_app(app" in block and "app.layout" in block]
    assert len(apps) == 1, f"{readme} should have one complete Dash quickstart"
    script = folder / "quickstart.py"
    script.write_text(apps[0], encoding="utf-8")
    return script


@pytest.fixture(scope="module")
def browser():
    options = webdriver.ChromeOptions()
    for argument in ("--headless=new", "--window-size=1440,1000", "--disable-gpu", "--no-sandbox"):
        options.add_argument(argument)
    try:
        driver = webdriver.Chrome(options=options)
    except WebDriverException as error:
        pytest.skip(f"Chrome WebDriver unavailable: {error}")
    yield driver
    driver.quit()


@pytest.mark.parametrize("source, grids", [
    ("README.md", 1),
    ("serverside_pivot/README_PYPI.md", 1),
    ("examples/example_dash_basic.py", 1),
    ("examples/example_dash_hierarchical.py", 1),
    ("examples/example_dash_sql_multi_instance.py", 2),
    ("examples/example_dash_sparklines.py", 1),
    ("dash_presentation/app_sensi.py", 1),
    ("dash_presentation/app_trading.py", 2),
])
def test_dash_app_shows_values_in_debug_mode(source, grids, browser, tmp_path):
    script = _readme_quickstart(source, tmp_path) if source.endswith(".md") else ROOT / source
    environment = {**os.environ, "PYTHONPATH": os.pathsep.join([str(PACKAGE), str(PACKAGE / "pivot_engine")])}
    environment.pop("PIVOT_DEV_UNAUTHENTICATED", None)  # conftest.py sets it
    if "PIVOT_DEV_UNAUTHENTICATED=1" in script.read_text(encoding="utf-8"):
        environment["PIVOT_DEV_UNAUTHENTICATED"] = "1"  # the file says to run it this way
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    url, log = f"http://127.0.0.1:{port}/", tmp_path / "server.log"
    with log.open("w", encoding="utf-8") as output:
        server = subprocess.Popen([sys.executable, "-c", RUN, str(script), str(port)], cwd=tmp_path,
                                  env=environment, stdout=output, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 60
        while True:
            try:
                urlopen(url, timeout=5).close()
                break
            except OSError:
                if server.poll() is not None or time.monotonic() > deadline:
                    pytest.fail(f"{source} did not start:\n{log.read_text(encoding='utf-8', errors='replace')[-3000:]}")
                time.sleep(0.2)
        browser.get(url)
        try:
            WebDriverWait(browser, 30).until(
                lambda d: len(counts := d.execute_script(GRIDS)) == grids and all(counts))
        except TimeoutException:
            pytest.fail(f"{source}: numbers per grid {browser.execute_script(GRIDS)}, page text: "
                        + browser.execute_script("return document.body.innerText")[:1500])
        assert browser.execute_script(ERRORS) == []
    finally:
        browser.get("about:blank")
        server.kill()
        server.wait(timeout=10)


def test_generated_dash_types_name_booleans_and_unknown_values():
    package = PACKAGE / "serverside_pivot"
    metadata = (package / "metadata.json").read_text(encoding="utf-8")
    props = next(iter(json.loads(metadata).values()))["props"]
    assert [member["name"] for member in props["serverSide"]["type"]["value"]] == ["bool"]
    assert "valueOf" not in metadata
    assert "valueOf" not in (package / "proptypes.js").read_text(encoding="utf-8")
    assert "pt.shape({})" not in (package / "proptypes.js").read_text(encoding="utf-8")
