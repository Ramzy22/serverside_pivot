"""Build the ServerSide Pivot website and the README visuals.

    python scripts/site/build.py readme            rewrite the SVG files in docs/assets
    python scripts/site/build.py readme --check    fail if those files are out of date
    python scripts/site/build.py site --out _site  write the website
    python scripts/site/build.py social-cards      redraw docs/assets/social (needs Chrome)

The site needs Pygments, and the live pivots need `npm ci && npm run build` in scripts/site/playground.
Figures come from docs/BENCHMARK.md and tests/flagship_requirements.json, signatures from the source code.
"""
from __future__ import annotations

import argparse
import hashlib
import html
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from parts import ASSETS, BLOB, GH, MARK, SITE_URL, STREAMLIT_DEMO
from readme_visuals import readme_files
from visuals import ROOT, social_card

HERE = Path(__file__).resolve().parent
PLAYGROUND = HERE / "playground" / "dist"
SITE_ASSETS = ("pivot-demo.mp4", "pivot-demo.webm", "pivot-demo.webp", "demo_live_updates.gif", "demo_expand_collapse.gif", "demo_graph_creation.gif",
               "demo_inline_cell_chart.gif", "logo-mark.svg")
MENU = [("streamlit/", "Streamlit"), ("dash/", "Dash"), ("react/", "React"), ("ag-grid/", "AG Grid backend")]
NAV = [("examples/", "Examples"), ("databases/", "Databases"), ("run-anywhere/", "Run anywhere"), ("benchmarks/", "Benchmarks"), ("docs/", "Docs")]
OFFERS = [("skills/", "Skills"), ("support/", "Support"), ("services/", "Services"), ("ag-grid/pilot/", "AG Grid pilot")]
# Each label is a link to its main page, with a menu beside it.
MENUS = [
    ("skills/", "AI &amp; Skills", [("skills/", "All skills", "Free and $5"), ("ai/#skill", "Developer skill", "Build features in your app"),
                                    ("ai/#prompts", "Prompts", "Copy one and start"), ("plugin/", "File to dashboard", "Install the free plugin")]),
    ("support/", "Support &amp; Enterprise", [("support/", "Compare support", "Find the one that fits"), ("services/", "Services", "We solve it with you"),
                                              ("ag-grid/pilot/", "AG Grid pilot", "Three requests, fixed price"), ("enterprise/", "Enterprise", "Security, limits and scaling")]),
]
# Plugin directories link here and do not allow a link to anything on sale, so this page leaves OFFERS out.
NO_OFFERS = {"plugin/"}
FOOTER = [
    ("Get Started", MENU),
    ("Product", [(STREAMLIT_DEMO, "Live demo"), ("csv-pivot-table/", "CSV pivot table"), *NAV[:-1], ("live-analytics/", "Live analytics"), ("enterprise/", "Enterprise")]),
    ("Support", OFFERS),
    ("Learn", [("docs/", "Documentation"), ("docs/#faq", "FAQ"), ("guides/duckdb-pivot-table/", "DuckDB tutorial"), ("compare/ag-grid/", "AG Grid alternative"),
               ("compare/perspective/", "Perspective alternative"), ("ai/", "Coding agents")]),
    ("Project", [(GH, "GitHub"), ("https://pypi.org/project/serverside-pivot/", "PyPI"), ("https://www.npmjs.com/package/serverside_pivot", "npm"),
                 (BLOB + "CHANGELOG.md", "Changelog"), (BLOB + "SECURITY.md", "Security")]),
]


def slug(path: str) -> str:
    return path.strip("/").replace("/", "-") or "home"


def _link(target: str, label: str, current: str = "") -> str:
    href = target if target.startswith("http") else "{{ROOT}}" + target
    return f'<a href="{href}"{" aria-current=" + chr(34) + "page" + chr(34) if target == current else ""}>{label}</a>'


def json_ld(page, version: str) -> str:
    graph: list[dict] = [{
        "@type": "SoftwareApplication", "@id": SITE_URL + "#software", "name": "ServerSide Pivot", "alternateName": ["serverside-pivot", "serverside_pivot"],
        "url": SITE_URL, "applicationCategory": "DeveloperApplication", "operatingSystem": "Windows, macOS, Linux", "softwareVersion": version,
        "license": "https://opensource.org/license/mit", "isAccessibleForFree": True, "offers": {"@type": "Offer", "price": "0", "priceCurrency": "USD"},
        "downloadUrl": "https://pypi.org/project/serverside-pivot/", "sameAs": [GH, "https://www.npmjs.com/package/serverside_pivot"],
        "description": "Open-source pivot tables for Streamlit, Dash and React with a server-side query engine and AG Grid backend.",
    }, {"@type": "WebPage", "@id": SITE_URL + page.path, "url": SITE_URL + page.path, "name": page.title, "description": page.desc,
        "about": {"@id": SITE_URL + "#software"}}]
    if page.path:
        graph.append({"@type": "BreadcrumbList", "itemListElement": [
            {"@type": "ListItem", "position": 1, "name": "ServerSide Pivot", "item": SITE_URL},
            {"@type": "ListItem", "position": 2, "name": html.unescape(page.name), "item": SITE_URL + page.path}]})
    return json.dumps({"@context": "https://schema.org", "@graph": graph}, ensure_ascii=False).replace("</", "<\\/")


def _split(href: str, name: str, items: list[tuple[str, str, str]], current: str) -> str:
    # A page outside the menu's own list, such as ai/, still belongs to the menu that links to it.
    inside = any(t.split("#")[0] == current for t, _, _ in items)
    return (f'<span class="split{" here" if inside else ""}">' + _link(href, name, current)
            + f'<details class="menu support"><summary aria-label="Open the {name} menu"></summary><div>'
            + "".join(_link(t, f"<b>{n}</b><small>{d}</small>", current) for t, n, d in items) + "</div></details></span>")


def render(page, version: str, digest: str) -> str:
    hero = "" if not page.path else (
        f'<section class="hero"><div class="wrap"><p class="crumb"><a href="{{{{HOME}}}}">Home</a> / {page.name}</p><div class="intro"><h1>{page.h1}</h1>'
        f'<div><p class="sub">{page.lede}</p>{f"<div class={chr(34)}act{chr(34)}>{page.actions}</div>" if page.actions else ""}</div></div></div></section>')
    root = "../" * page.path.count("/")
    offers = [] if page.path in NO_OFFERS else OFFERS
    nav = ('<details class="menu"><summary>Get Started</summary><div>' + "".join(_link(t, n, page.path) for t, n in MENU) + "</div></details>"
           + "".join(_link(t, n, page.path) for t, n in NAV[:-1])
           + "".join(_split(*menu, page.path) for menu in MENUS if offers) + _link(*NAV[-1], page.path))
    footer = '<div class="links">' + "".join(f"<div><b>{t}</b>{''.join(_link(*item) for item in items if item not in OFFERS or offers)}</div>" for t, items in FOOTER if offers or items is not OFFERS) + "</div>"
    text = (HERE / "layout.html").read_text(encoding="utf-8")
    for key, value in {
        "NAV": nav, "COMPACT": "".join(_link(t, n, page.path) for t, n in MENU + NAV[:-1] + offers + [("ai/", "Coding agents"), ("live-analytics/", "Live analytics"), ("enterprise/", "Enterprise"), (STREAMLIT_DEMO, "Live demo"), (GH, "GitHub")]), "FOOTER": footer, "BODY": hero + page.body, "TITLE": html.escape(page.title), "DESC": html.escape(page.desc),
        "URL": SITE_URL + page.path, "CARD": f"{SITE_URL}assets/social/{slug(page.path)}.png", "JSONLD": json_ld(page, version),
        "MARK": MARK, "VERSION": version, "HASH": digest, "GH": GH, "BLOB": BLOB, "DEMO": STREAMLIT_DEMO, "HOME": root or "./", "ROOT": root,
    }.items():
        text = text.replace("{{" + key + "}}", value)
    return text


# ---------------------------------------------------------------- files for search engines and language models

def skill(version: str) -> str:
    import samples as s

    def block(src: str, lang: str = "python") -> str:
        return f"```{lang}\n{src.strip()}\n```"

    return f"""---
name: serverside-pivot
description: Add an interactive pivot table over a database, DataFrame or file to a Streamlit, Dash or React app, or write the Python backend of an AG Grid Server-Side Row Model grid, with the open-source serverside-pivot package. Use when the user asks for a pivot table, cross-tab, drill-down or live analytics table.
---

# Integrate serverside-pivot

Written for version {version}. Source: {GH}

## Choose the host

- Streamlit app: `pip install "serverside-pivot[streamlit]"`, needs Streamlit 1.57 or later.
- Dash app: `pip install "serverside-pivot[dash]"`.
- React app: `npm install serverside_pivot` (underscore), in the browser or with a FastAPI server (`pip install "serverside-pivot[api]"`).
- Existing AG Grid Enterprise grid: `pip install "serverside-pivot[api]"`.

## Rules

1. `load_data` takes a DataFrame, an Arrow table or an Ibis table, not a file path. Read files first, for example with `pandas.read_parquet`.
2. `duckdb://file.db` is a file relative to the app. An absolute path needs three slashes: `duckdb:///absolute/path.db`.
3. Reads are denied by default. `dev_unauthenticated=True` is for local development only. In production, pass a `RuntimeDatasetAuthorizer`.
4. Read credentials from the environment. Do not write them into the code.
5. In Streamlit, start the app through `st.App` with `routes=pivot_routes()`, and create the adapter in an `st.cache_resource` function. Each pivot needs its own `key`.
6. `":memory:"` adapters share one database. Name them apart, for example `":memory:team_a"`.
7. Give the pivot a height, and use column names that exist in the data.
8. Cell editing is not supported.
9. When finished, run the app and compare the grand total with a direct sum of the source data.

A measure is `{{"field": "revenue", "agg": "sum", "label": "Revenue", "format": "currency"}}`. A formula is `{{"field": "margin", "agg": "formula", "label": "Margin", "formula": "[revenue] - [cost]"}}`, over measures that are also in the list.

## Streamlit

{block(s.QS_ST_APP)}

{block(s.QS_ST_DASH)}

## Dash

{block(s.QS_DASH)}

## React in the browser

{block(s.QS_REACT_BROWSER, "tsx")}

## React with a server

{block(s.QS_REACT, "tsx")}

The endpoint comes from `register_runtime_http_transport`. Complete server: {BLOB}examples/flagship_runtime_server.py

## AG Grid Server-Side Row Model

{block(s.SSRM_PY)}

{block(s.SSRM_JS, "js")}

Details: {BLOB}docs/architecture/AG_GRID_SSRM.md

## Databases

{chr(10).join(f"### {name}{chr(10)}{chr(10)}{block(src)}{chr(10)}" for _, name, _, src in s.DB_TABS)}
## Access rules

{block(s.RLS)}

Pass it as `dataset_authorizer` to the HTTP and SSRM routes, or as `runtime_dataset_authorizer` with `runtime_principal_getter` to `register_pivot_app`.

## Live updates

{block(s.LIVE)}
"""


def llms(pages, version: str) -> str:
    listed = "\n".join(f"- [{html.unescape(p.name)}]({SITE_URL}{p.path}): {p.desc}" for p in pages)
    return f"""# ServerSide Pivot

> Open-source (MIT) analytics engine and interactive pivot workspace for Streamlit, Dash, React and AG Grid. It groups, pivots, sorts and filters inside the database, sends only the visible cells to the browser and streams live changes. Current version: {version}.

The PyPI package is `serverside-pivot`. The npm package is `serverside_pivot`.

## Pages

{listed}

## For coding agents

- [Integration skill]({SITE_URL}skill/SKILL.md): installation, working code for each host, and the mistakes to avoid
- [Everything in one file]({SITE_URL}llms-full.txt): the README, the AG Grid guide and the operations guide

## Source

- [Repository]({GH})
- [Benchmark report]({BLOB}docs/BENCHMARK.md)
- [Changelog]({BLOB}CHANGELOG.md)
"""


def llms_full(version: str) -> str:
    out = [f"# ServerSide Pivot {version}: README, AG Grid guide and operations guide\n"]
    for name in ("README.md", "docs/architecture/AG_GRID_SSRM.md", "docs/OPERATIONS.md"):
        text = (ROOT / name).read_text(encoding="utf-8")
        if name == "README.md":
            text = text[text.index("## See it in action"):]
        base = BLOB + name
        text = re.sub(r"<picture>.*?</picture>|!\[[^\]]*\]\([^)]*\)", "", text, flags=re.S)
        text = re.sub(r"\]\((?!https?://|mailto:)([^)\s]+)\)", lambda m: f"]({urljoin(base, m.group(1))})", text)
        out.append(f"\n<!-- {base} -->\n\n{re.sub(chr(10) + '{3,}', chr(10) * 2, text).strip()}\n")
    return "\n".join(out)


# ---------------------------------------------------------------- checks

class _Scan(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.ids: list[str] = []
        self.refs: list[str] = []
        self.h1 = 0

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        self.h1 += tag == "h1"
        if a.get("id"):
            self.ids.append(a["id"])
        self.refs += [a[k] for k in ("href", "src", "data-src") if a.get(k)]
        if tag == "img" and "alt" not in a:
            raise SystemExit(f"An image has no alt text: {a}")


def check_site(out: Path, pages) -> None:
    """Fail on a broken internal link or anchor, a repeated or badly sized title, or a placeholder left over."""
    problems, scans = [], {}
    for page in pages:
        text = (out / page.path / "index.html").read_text(encoding="utf-8")
        problems += [f"/{page.path}: placeholder {m}" for m in set(re.findall(r"\{\{[A-Z_0-9]+\}\}", text))]
        scan = scans[SITE_URL + page.path] = _Scan()
        scan.feed(text)
        if scan.h1 != 1:
            problems.append(f"/{page.path}: {scan.h1} h1 elements")
        problems += [f"/{page.path}: id {i} is repeated" for i in {i for i in scan.ids if scan.ids.count(i) > 1}]
        if not 20 <= len(page.title) <= 70:
            problems.append(f"/{page.path}: title has {len(page.title)} characters")
        if not 70 <= len(page.desc) <= 170:
            problems.append(f"/{page.path}: description has {len(page.desc)} characters")
    for field in ("title", "desc"):
        values = [getattr(p, field) for p in pages]
        problems += [f"repeated {field}: {v}" for v in {v for v in values if values.count(v) > 1}]
    for base, scan in scans.items():
        for ref in scan.refs:
            url = urljoin(base, ref)
            if url.startswith(BLOB) and not (ROOT / urlsplit(url).path.split("/blob/master/", 1)[1]).exists():
                problems.append(f"{base}: {ref} is not in the repository")
            if not url.startswith(SITE_URL):
                continue
            parts = urlsplit(url)
            path = parts.path[len(urlsplit(SITE_URL).path):]
            target = out / path / "index.html" if path == "" or path.endswith("/") else out / path
            if not target.is_file():
                problems.append(f"{base}: broken link {ref}")
            elif parts.fragment and parts.fragment not in scans[SITE_URL + path].ids:
                problems.append(f"{base}: no anchor for {ref}")
    if problems:
        raise SystemExit("The website has problems:\n  " + "\n  ".join(sorted(problems)))


# ---------------------------------------------------------------- commands

def build_site(out: Path) -> None:
    from api import version as read_version
    from pages import PAGES

    if not (PLAYGROUND / "playground.js").exists():
        raise SystemExit("Build the live pivots first: cd scripts/site/playground && npm ci && npm run build")
    version = read_version()
    if out.exists():
        if any(out.iterdir()) and not (out / "assets" / "site.css").exists():
            raise SystemExit(f"{out} is not an earlier build of the website: choose another folder")
        shutil.rmtree(out)
    assets = out / "assets"
    assets.mkdir(parents=True)
    digest = hashlib.sha256()
    for name in ("site.css", "site.js", "signal.svg"):
        shutil.copyfile(HERE / name, assets / name)
        digest.update((HERE / name).read_bytes())
    for name in SITE_ASSETS:
        shutil.copyfile(ASSETS / name, assets / name)
    for folder in ("posters", "social", "fonts"):
        shutil.copytree(ASSETS / folder, assets / folder)
    (out / "playground" / "chunks").mkdir(parents=True)
    shutil.copyfile(PLAYGROUND / "playground.js", out / "playground" / "playground.js")
    shutil.copytree(PLAYGROUND / "chunks", out / "playground" / "chunks", dirs_exist_ok=True)

    def write(path: str, text: str) -> None:
        (out / path).parent.mkdir(parents=True, exist_ok=True)
        (out / path).write_text(text, encoding="utf-8", newline="\n")

    for page in PAGES:
        write(page.path + "index.html", render(page, version, digest.hexdigest()[:10]))
    # The file and cloud views run in the browser, so they are pages of the site and not of the Streamlit demo.
    for mode, title in (("file", "Your own file"), ("cloud", "Cloud costs")):
        write(f"embed/{mode}/index.html", f'''<!doctype html><html lang="en"><head>
<meta charset="utf-8"><meta name="robots" content="noindex">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{title} | ServerSide Pivot</title>
<link rel="stylesheet" href="../../assets/site.css?{digest.hexdigest()[:10]}"></head>
<body class="embedded" data-root="../../"><header class="embed-head"><a href="../../"><img src="../../assets/logo-mark.svg" width="26" height="26" alt="">ServerSide Pivot</a><h1>{title}</h1><a href="../../examples/">All examples</a></header><main class="play" data-single="{mode}" data-playground="{mode}"></main>
<script type="module" src="../../assets/site.js?{digest.hexdigest()[:10]}"></script></body></html>''')
    write("playground/index.html", f'''<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="robots" content="noindex"><title>Opening the live demo</title></head>
<body><a href="{STREAMLIT_DEMO}">Open the live demo</a>
<script>const url = new URL(document.querySelector('a').href);
const view = new URLSearchParams(location.search).get('example');
if (view === 'trading') url.searchParams.set('view', 'trading');
if (view === 'sales') url.searchParams.set('view', 'revenue');
location.replace(['file', 'cloud'].includes(view) ? `../embed/${{view}}/` : url.href);</script></body></html>''')
    write("sitemap.xml", '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
          + "".join(f"  <url><loc>{SITE_URL}{p.path}</loc></url>\n" for p in PAGES) + "</urlset>\n")
    write("robots.txt", f"User-agent: *\nAllow: /\n\nSitemap: {SITE_URL}sitemap.xml\n")
    write("llms.txt", llms(PAGES, version))
    write("llms-full.txt", llms_full(version))
    write("skill/SKILL.md", skill(version))
    check_site(out, PAGES)
    print(f"{len(PAGES)} pages written to {out}")


def build_moved(out: Path) -> None:
    """The old address, https://ramzy22.github.io/serverside_pivot/: every page sends visitors to its new one.

    The other files stay as they are, because an agent that reads skill/SKILL.md or llms.txt follows no HTML redirect.
    """
    build_site(out)
    for file in out.rglob("*.html"):
        path = file.relative_to(out).as_posix().removesuffix("index.html")
        file.write_text(moved_page(SITE_URL + path), encoding="utf-8", newline="\n")
    (out / "404.html").write_text(moved_page(SITE_URL), encoding="utf-8", newline="\n")
    (out / "sitemap.xml").unlink()
    (out / "robots.txt").unlink()


def moved_page(url: str) -> str:
    return f'''<!doctype html><html lang="en"><head><meta charset="utf-8"><title>ServerSide Pivot has moved</title>
<link rel="canonical" href="{url}"><script>location.replace({json.dumps(url)} + location.search + location.hash)</script>
<meta http-equiv="refresh" content="0; url={url}"></head><body><p>This page is now at <a href="{url}">{url}</a>.</p></body></html>
'''


def build_readme(check: bool) -> int:
    stale = []
    for name, text in readme_files().items():
        path = ASSETS / name
        if path.exists() and path.read_text(encoding="utf-8") == text:
            continue
        if check:
            stale.append(name)
        else:
            path.parent.mkdir(exist_ok=True)
            path.write_text(text, encoding="utf-8", newline="\n")
            print(f"wrote docs/assets/{name}")
    if stale:
        print("Out of date, run `python scripts/site/build.py readme`: " + ", ".join(stale), file=sys.stderr)
        return 1
    return 0


def find_chrome() -> str:
    candidates = [os.environ.get("CHROME", ""), shutil.which("google-chrome") or "", shutil.which("chromium") or "",
                  shutil.which("chrome") or "", r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"]
    for c in candidates:
        if c and Path(c).exists():
            return c
    raise SystemExit("Chrome not found: set CHROME to its path")


def build_social_cards() -> None:
    from pages import PAGES

    folder = ASSETS / "social"
    folder.mkdir(exist_ok=True)

    def draw(page) -> None:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            source = Path(tmp) / "card.html"
            source.write_text("<!DOCTYPE html><meta charset=utf-8><style>html,body{margin:0;background:#0e0e0e}svg{display:block}</style>"
                              + social_card(html.unescape(re.sub(r"<[^>]+>", "", page.card or page.h1)), home=not page.path, offer=page.offer), encoding="utf-8")
            subprocess.run([find_chrome(), "--headless=new", "--disable-gpu", "--hide-scrollbars", "--force-device-scale-factor=1",
                            "--window-size=1200,630", f"--user-data-dir={Path(tmp) / 'profile'}",
                            f"--screenshot={folder / (slug(page.path) + '.png')}", source.as_uri()], check=True, capture_output=True, timeout=60)

    with ThreadPoolExecutor(3) as pool:
        list(pool.map(draw, PAGES))
    # The picture GitHub shows for the repository is the home page's card.
    shutil.copyfile(folder / "home.png", ASSETS / "social-card.png")
    print(f"wrote {len(PAGES)} cards to docs/assets/social")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    readme = sub.add_parser("readme", help="rewrite the README visuals in docs/assets")
    readme.add_argument("--check", action="store_true", help="fail instead of writing when a file is out of date")
    site = sub.add_parser("site", help="build the website")
    site.add_argument("--out", type=Path, default=ROOT / "_site")
    moved = sub.add_parser("moved", help="build the old address, which redirects to the website")
    moved.add_argument("--out", type=Path, default=ROOT / "_moved")
    sub.add_parser("social-cards", help="redraw docs/assets/social with Chrome")
    args = parser.parse_args()
    if args.command == "readme":
        return build_readme(args.check)
    if args.command == "moved":
        build_moved(args.out.resolve())
        return 0
    if args.command == "site":
        build_site(args.out.resolve())
    else:
        build_social_cards()
    return 0


if __name__ == "__main__":
    sys.exit(main())
