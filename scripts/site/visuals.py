"""SVG visuals of the website, and the benchmark data that it shares with the README images in readme_visuals.py.

Every figure here is read from docs/BENCHMARK.md or tests/flagship_requirements.json,
so the README and the website change when the report changes.
"""
from __future__ import annotations

import json
import re
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ICONS = Path(__file__).resolve().parent / "icons"

# Images in a README cannot load web fonts, so they use the fonts GitHub itself uses.
FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Noto Sans', Helvetica, Arial, sans-serif"
PALETTES = {
    "light": dict(ink="#0e0e0e", muted="#5f5f5f", line="#d0d0d0", chip="#f3f3f3", accent="#e4002b", on="#ffffff", bar="#b9b9b9"),
    "dark": dict(ink="#f2f2f2", muted="#a6a6a6", line="#3b3b3b", chip="#1c1c1c", accent="#ff2e48", on="#ffffff", bar="#5c5c5c"),
    # The website themes its inline copy with CSS variables.
    "inline": dict(ink="var(--ink)", muted="var(--muted)", line="var(--line)", chip="var(--chip)", accent="var(--red)", on="#ffffff", bar="var(--bar)"),
}
BAND = dict(bg="#0e0e0e", ink="#f2f2f2", muted="#a6a6a6", line="#2c2c2c", chip="#3a3a3a", cell="#161616", accent="#ff2e48")

# Glyphs (24x24) for products without an open-licence logo, and the brand mark.
DB_GLYPH = ("M12 2C7 2 4 3.6 4 5.5v13C4 20.4 7 22 12 22s8-1.6 8-3.5v-13C20 3.6 17 2 12 2zm0 2c3.9 0 6 "
            "1.1 6 1.5S15.9 7 12 7 6 5.9 6 5.5 8.1 4 12 4zM6 8.3C7.5 8.8 9.6 9 12 9s4.5-.2 6-.7V12c0 "
            ".4-2.1 1.5-6 1.5S6 12.4 6 12V8.3zm0 6.5c1.5.5 3.6.7 6 .7s4.5-.2 6-.7v3.7c0 .4-2.1 1.5-6 "
            "1.5s-6-1.1-6-1.5v-3.7z")
GRID_GLYPH = "M3 3h18v18H3V3zm2 2v4h6V5H5zm8 0v4h6V5h-6zm-8 6v8h6v-8H5zm8 0v8h6v-8h-6z"
BOLT = "M13.5 2 5 13.2h5.6L9.4 22 19 10.2h-5.8L13.5 2z"


def logo_path(slug: str) -> str:
    if slug == "db":
        return DB_GLYPH
    if slug == "grid":
        return GRID_GLYPH
    text = (ICONS / f"{slug}.svg").read_text(encoding="utf-8")
    return re.search(r'<path d="([^"]+)"', text).group(1)


def icon(slug: str, x: float, y: float, size: float, fill: str) -> str:
    return f'<path transform="translate({x} {y}) scale({size / 24:.4f})" fill="{fill}" d="{logo_path(slug)}"/>'


def mark_at(x: float, y: float, size: float, red: str) -> str:
    s = size / 24
    return (f'<g transform="translate({x} {y}) scale({s:.4f})"><rect width="24" height="24" rx="5" fill="{red}"/>'
            f'<path transform="translate(2.4 2.4) scale(.8)" fill="#fff" d="{BOLT}"/></g>')


def svg(width: int, height: int, label: str, body: str, inline: bool = False, cls: str = "") -> str:
    attrs = f'class="{cls}" role="img"' if inline else f'xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" role="img"'
    return (f'<svg {attrs} viewBox="0 0 {width} {height}" font-family="{FONT}" aria-label="{escape(label)}">'
            f'<title>{escape(label)}</title>\n{body}\n</svg>\n')


# ---------------------------------------------------------------- figures, read from the repository

def _norm(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[`()\\*]", "", text)).strip()


SCENARIO_NAMES = {
    "initial collapsed": "First collapsed view", "expand first region": "Expand the first region",
    "expand a new node": "Expand a new region", "expand repeated": "Expand the same node again",
    "collapse/re-expand": "Collapse and re-expand", "filter region": "Filter to one region",
    "256-period full width": "Read all 256 periods at once", "expand after a cached view": "Expand after a cached view",
}
WORKLOAD_NAMES = {
    "hierarchy": {"vertical scroll rows 2000–2199": "Scroll down", "horizontal scroll": "Scroll across periods",
                  "sort P000|units desc": "Sort by one pivot cell"},
    "wide": {"vertical scroll rows 2–3": "Scroll down", "horizontal scroll": "Scroll across 256 periods",
             "sort P000|units desc": "Sort 256 periods by one pivot cell"},
}


def load_benchmark() -> dict:
    """Median server times per workload and scenario, with the report's own 10M speedups."""
    md = (ROOT / "docs/BENCHMARK.md").read_text(encoding="utf-8")
    speed10 = {(wl, _norm(name)): value for wl, name, value in re.findall(
        r"^\| `(hierarchy|wide)` — (.+?) \|.*\| \*\*([\d.]+×)\*\* \|$", md, flags=re.M)}
    bench = {}
    for wl, desc, block in re.findall(r"^#### `(hierarchy|wide)` \((.+?)\)\n\n(.*?)(?=\n\n)", md, flags=re.M | re.S):
        rows = []
        for line in block.splitlines()[2:]:
            cells = [c.strip() for c in re.split(r"(?<!\\)\|", line.strip().strip("|"))]
            nums = [[float(x.replace(",", "")) for x in re.findall(r"`([\d,.]+)`", c)] for c in cells[1:4]]
            key = _norm(cells[0])
            rows.append({"n": WORKLOAD_NAMES[wl].get(key) or SCENARIO_NAMES[key],
                         "200k": nums[0], "1M": nums[1], "10M": nums[2], "s10": speed10[(wl, key)]})
        bench[wl] = {"desc": desc, "rows": rows}
    counts = {wl: len(b["rows"]) for wl, b in bench.items()}
    if counts != {"hierarchy": 10, "wide": 11}:
        raise SystemExit(f"docs/BENCHMARK.md changed shape: {counts} scenarios")
    slower = [(wl, r["n"], t) for wl, b in bench.items() for r in b["rows"] for t in ("200k", "1M", "10M") if r[t][1] >= r[t][0]]
    if slower:
        raise SystemExit(f"The pages say serverside-pivot is faster everywhere, but the report disagrees: {slower}")
    return bench


def load_figures() -> dict:
    md = (ROOT / "docs/BENCHMARK.md").read_text(encoding="utf-8")
    bench = load_benchmark()
    rows = [r for b in bench.values() for r in b["rows"]]
    best = max(rows, key=lambda r: float(r["s10"].rstrip("×")))
    if best["n"] != "Sort 256 periods by one pivot cell":
        raise SystemExit(f"The largest speedup moved to {best['n']!r}: update the figure captions in visuals.py")
    cells = re.search(r"\*\*([\d,]+) / \1 cells verified identical\*\*", md)
    if not cells:
        raise SystemExit("docs/BENCHMARK.md no longer states the verified cell count")
    requirements = json.loads((ROOT / "tests/flagship_requirements.json").read_text(encoding="utf-8"))["requirements"]
    cases = sum(len(tests) for r in requirements for tests in r["browser_tests"].values())
    return {"wins": f"{len(rows) * 3}/{len(rows) * 3}", "best": best["s10"], "cells": cells.group(1), "cases": f"{cases:,}"}


# The README chart: six 10M scenarios, from the closest race to the largest gap.
README_CHART = [("hierarchy", "First collapsed view"), ("hierarchy", "Expand a new region"),
                ("hierarchy", "Filter to one region"), ("hierarchy", "Scroll down"),
                ("wide", "Scroll across 256 periods"), ("wide", "Sort 256 periods by one pivot cell")]


def chart_rows() -> list[tuple[str, float, float, str]]:
    bench = load_benchmark()
    out = []
    for wl, name in README_CHART:
        row = next(r for r in bench[wl]["rows"] if r["n"] == name)
        out.append((name, row["10M"][0], row["10M"][1], row["s10"]))
    return out


# ---------------------------------------------------------------- the database diagram

SOURCES = [
    ("DuckDB", "duckdb"), ("MotherDuck", "db"), ("Snowflake", "snowflake"), ("BigQuery", "googlebigquery"),
    ("PostgreSQL", "postgresql"), ("Oracle", "db"), ("ClickHouse", "clickhouse"), ("Databricks", "databricks"),
    ("Trino", "trino"), ("MySQL", "mysql"), ("SQL Server", "db"), ("Athena", "db"), ("SQLite", "sqlite"),
    ("Parquet and CSV", "apacheparquet"), ("pandas", "pandas"), ("Polars", "polars"), ("Arrow", "apachearrow"),
]
HOSTS = [
    ("Dash", "plotly", "DashTanstackPivot"), ("Streamlit", "streamlit", "st_serverside_pivot"),
    ("React", "react", "PivotWorkspace"), ("AG Grid Enterprise", "grid", "register_ssrm_api"),
    ("Any HTTP client", "fastapi", "REST, SSE, WebSocket"),
]


def connect(p: dict, inline: bool = False) -> str:
    o = [f"""<style>
    .flow{{fill:none;stroke:{p['accent']};stroke-width:2.4;stroke-linecap:round;stroke-dasharray:14 46;animation:run 2.4s linear infinite}}
    .base{{fill:none;stroke:{p['line']};stroke-width:1.2}}
    @keyframes run{{to{{stroke-dashoffset:-60}}}}
    @media (prefers-reduced-motion:reduce){{.flow{{animation:none}}}}</style>"""]
    o.append(f'<text x="0" y="26" font-size="15" font-weight="700" fill="{p["muted"]}">Databases and files</text>')
    o.append(f'<text x="776" y="158" font-size="15" font-weight="700" fill="{p["muted"]}">Your frontend</text>')
    o.append(f'<text x="370" y="188" font-size="15" font-weight="700" fill="{p["muted"]}">Runs beside your app</text>')
    ex, ey, eh, ew = 370, 200, 236, 250
    for i, (name, slug) in enumerate(SOURCES):
        cy = 52 + i * 33
        ty = ey + eh / 2 + (i - (len(SOURCES) - 1) / 2) * 8
        d = f"M200 {cy} C 300 {cy}, 280 {ty:.1f}, {ex} {ty:.1f}"
        o.append(f'<path class="base" d="{d}"/>')
        o.append(f'<path class="flow" style="animation-delay:-{(i * 0.61) % 2.4:.2f}s" d="{d}"/>')
        o.append(f'<rect x="0" y="{cy - 14}" width="200" height="28" rx="6" fill="{p["chip"]}"/>')
        o.append(icon(slug, 10, cy - 9, 18, p["ink"]))
        o.append(f'<text x="38" y="{cy + 5.5}" font-size="15" fill="{p["ink"]}">{escape(name)}</text>')
    o.append(f'<rect x="{ex}" y="{ey}" width="{ew}" height="{eh}" rx="14" fill="{p["accent"]}"/>')
    o.append(f'<path transform="translate({ex + 22} {ey + 20}) scale(1.1)" fill="{p["on"]}" d="{BOLT}"/>')
    o.append(f'<text x="{ex + 52}" y="{ey + 41}" font-size="21" font-weight="800" fill="{p["on"]}">serverside-pivot</text>')
    for k, (title, l1, l2) in enumerate([("Query engine", "GROUP BY, filters and sorts", "run inside the database"),
                                         ("Runtime", "Access rules, limits,", "cancellation, live updates")]):
        y = ey + 88 + k * 76
        o.append(f'<line x1="{ex + 22}" x2="{ex + ew - 22}" y1="{y - 22}" y2="{y - 22}" stroke="{p["on"]}" stroke-opacity=".35"/>')
        o.append(f'<text x="{ex + 22}" y="{y}" font-size="16" font-weight="700" fill="{p["on"]}">{title}</text>')
        o.append(f'<text x="{ex + 22}" y="{y + 21}" font-size="14" fill="{p["on"]}" fill-opacity=".9">{l1}</text>')
        o.append(f'<text x="{ex + 22}" y="{y + 39}" font-size="14" fill="{p["on"]}" fill-opacity=".9">{l2}</text>')
    for j, (name, slug, api) in enumerate(HOSTS):
        cy = 204 + j * 56
        sy = ey + eh / 2 + (j - 2) * 28
        d = f"M{ex + ew} {sy:.1f} C 700 {sy:.1f}, 700 {cy}, 776 {cy}"
        o.append(f'<path class="base" d="{d}"/>')
        o.append(f'<path class="flow" style="animation-delay:-{(j * 0.83) % 2.4:.2f}s" d="{d}"/>')
        o.append(f'<rect x="776" y="{cy - 23}" width="224" height="46" rx="7" fill="{p["chip"]}"/>')
        o.append(icon(slug, 788, cy - 11, 22, p["ink"]))
        o.append(f'<text x="822" y="{cy - 3}" font-size="15" font-weight="700" fill="{p["ink"]}">{escape(name)}</text>')
        o.append(f'<text x="822" y="{cy + 15}" font-size="13" fill="{p["muted"]}">{escape(api)}</text>')
    o.append(f'<text x="888" y="510" text-anchor="middle" font-size="14" fill="{p["muted"]}">Only visible rows</text>')
    o.append(f'<text x="888" y="528" text-anchor="middle" font-size="14" fill="{p["muted"]}">and columns travel</text>')
    o.append(f'<text x="0" y="632" font-size="14" fill="{p["muted"]}">Plus any other backend that ibis.connect accepts</text>')
    label = "serverside-pivot connects databases and files to Dash, Streamlit, React, AG Grid Enterprise and HTTP clients"
    return svg(1000, 640, label, "\n".join(o), inline, "connect")


# ---------------------------------------------------------------- the social card

BANNER_HOSTS = [("plotly", "Dash"), ("streamlit", "Streamlit"), ("react", "React"), ("grid", "AG Grid SSRM")]


def _figure_cells(f: dict) -> list[tuple[str, str, str, bool]]:
    return [
        (f["wins"], "benchmark scenarios won against", "an AG Grid SSRM datasource", False),
        (f["best"], "faster at 10M rows, sorting", "256 periods by one pivot cell", True),
        (f["cells"], "result cells checked against", "AG Grid, with no mismatch", False),
        (f["cases"], "browser test cases in the", "flagship certification", False),
    ]


def _figures(f: dict, x0: float, y0: float, width: float, numeral: int) -> list[str]:
    o, col = [], width / 4
    for i, (big, l1, l2, hot) in enumerate(_figure_cells(f)):
        x = x0 + i * col
        o += [f'<rect x="{x}" y="{y0}" width="{col - 28}" height="4" fill="{BAND["accent"] if hot else BAND["ink"]}"/>',
              f'<text x="{x}" y="{y0 + 22 + numeral}" font-size="{numeral}" font-weight="800" letter-spacing="-1" '
              f'fill="{BAND["accent"] if hot else BAND["ink"]}">{escape(big)}</text>',
              f'<text x="{x}" y="{y0 + 54 + numeral}" font-size="16" fill="{BAND["muted"]}">{escape(l1)}</text>',
              f'<text x="{x}" y="{y0 + 76 + numeral}" font-size="16" fill="{BAND["muted"]}">{escape(l2)}</text>']
    return o


def _host_chips(x: float, y: float) -> list[str]:
    o = []
    for slug, name in BANNER_HOSTS:
        w = 56 + len(name) * 9.6
        o += [f'<rect x="{x}" y="{y}" width="{w:.0f}" height="44" rx="8" fill="none" stroke="{BAND["chip"]}" stroke-width="1.5"/>',
              icon(slug, x + 14, y + 13, 18, BAND["ink"]),
              f'<text x="{x + 42}" y="{y + 28}" font-size="16" font-weight="600" fill="{BAND["ink"]}">{escape(name)}</text>']
        x += w + 12
    return o


def _wrap(text: str, width: int) -> list[str]:
    """Break after each sentence where the headline has several, otherwise between words."""
    lines: list[str] = []
    for part in re.split(r"(?<=\.) ", text):
        lines.append("")
        for word in part.split():
            if lines[-1] and len(lines[-1]) + 1 + len(word) > width:
                lines.append("")
            lines[-1] = f"{lines[-1]} {word}".strip()
    return lines


def social_card(headline: str, *, home: bool = False, offer: str = "") -> str:
    """A link preview. `offer` replaces the benchmark figures with one line of text."""
    f = load_figures()
    W, H = 1200, 630
    size, lines = next((size, lines) for size, width in ((62, 30), (56, 35), (48, 42)) if len(lines := _wrap(headline, width)) <= 3)
    if home:
        size, lines = 76, [headline.removesuffix(" One pivot table."), "One pivot table."]
    o = [f'<rect width="{W}" height="{H}" fill="{BAND["bg"]}"/>',
         mark_at(64, 52, 52, BAND["accent"]),
         f'<text x="132" y="90" font-size="32" font-weight="800" fill="{BAND["ink"]}">ServerSide Pivot</text>']
    top = 184 if len(lines) == 3 else 214
    for k, line in enumerate(lines):
        color = "#ff4055" if line == "One pivot table." else BAND["ink"]
        o.append(f'<text x="64" y="{top + k * size * 1.1:.0f}" font-size="{size}" font-weight="800" letter-spacing="-1.5" fill="{color}">{escape(line)}</text>')
    o += _host_chips(64, 366)
    if home:
        # The 100M study predates the separate v0.1.0 comparison.
        wave = (ROOT / "scripts/site/signal.svg").read_text(encoding="utf-8")
        o.append('<g transform="translate(1200 74) scale(-0.74 0.95)">' + wave.partition(">")[2].rpartition("</svg>")[0] + "</g>")
        o.append(f'<path d="M64 462H1136" stroke="{BAND["line"]}"/>')
        o.append(f'<text x="64" y="523" font-size="27" font-weight="700" fill="{BAND["ink"]}">Open source · MIT licensed</text>')
        o.append(f'<text x="64" y="570" font-size="21" fill="{BAND["muted"]}">100M rows tested on the server in the November 2026 DuckDB scaling study.</text>')
        return svg(W, H, headline, "\n".join(o))
    if offer:
        o.append(f'<path d="M64 462H1136" stroke="{BAND["line"]}"/>')
        o.append(f'<text x="64" y="532" font-size="30" font-weight="700" fill="{BAND["ink"]}">{escape(offer)}</text>')
        return svg(W, H, headline, "\n".join(o))
    o.append(f'<text x="1136" y="394" text-anchor="end" font-size="17" fill="{BAND["muted"]}">Interactive queries · DuckDB · v0.1.0</text>')
    o.append(f'<path d="M64 442H{W - 64}" stroke="{BAND["line"]}"/>')
    o += _figures(f, 64, 464, W - 128, 46)
    return svg(W, H, headline, "\n".join(o))


def logo_mark() -> str:
    return ('<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 24 24">'
            '<title>serverside-pivot</title><rect width="24" height="24" rx="5" fill="#e4002b"/>'
            f'<path transform="translate(2.4 2.4) scale(.8)" fill="#fff" d="{BOLT}"/></svg>\n')
