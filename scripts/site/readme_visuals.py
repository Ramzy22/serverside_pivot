"""The images of the README, in the website's style: black, red and Archivo headlines.

GitHub loads no web font, so the text of these images is drawn as outlines from glyphs.json (see glyphs.py).
Each image that holds text has a narrow version for phones. Every name shown here is also in the README's text.
"""
from __future__ import annotations

import json
from pathlib import Path

from visuals import (BAND, BANNER_HOSTS, BOLT, HOSTS, PALETTES, ROOT, SOURCES, chart_rows, connect, icon, load_figures,
                     logo_mark, mark_at, svg)

GLYPHS = json.loads((Path(__file__).resolve().parent / "glyphs.json").read_text(encoding="utf-8"))
RED, BUTTON = BAND["accent"], "#df002b"
TAGLINE = ('<linearGradient id="tagline" x1="0" x2="1"><stop offset=".1" stop-color="#ff7970"/>'
           '<stop offset=".5" stop-color="#ff4054"/><stop offset=".9" stop-color="#f60735"/></linearGradient>')


def width(text: str, size: float, style: str = "body", track: float = 0) -> float:
    font = GLYPHS[style]
    units = sum(font["glyphs"][c][0] for c in text) + sum(font["kern"].get(a + b, 0) for a, b in zip(text, text[1:]))
    return units * size / 1000 + track * size * (len(text) - 1)


def text(x: float, y: float, content: str, size: float, fill: str, style: str = "body", anchor: str = "start", track: float = 0) -> str:
    """One line of text as a single path. `track` is the letter spacing in em."""
    font, at, d = GLYPHS[style], 0.0, []
    for i, char in enumerate(content):
        advance, gx, gy, path = font["glyphs"][char]
        if path:
            d.append(f"M{round(at + gx)} {gy}{path}")
        at += advance + font["kern"].get(content[i:i + 2], 0) + track * 1000
    x -= {"start": 0, "middle": .5, "end": 1}[anchor] * width(content, size, style, track)
    return f'<path transform="translate({x:.1f} {y:.1f}) scale({size / 1000:.4f})" fill="{fill}" d="{"".join(d)}"/>'


def wrap(content: str, size: float, limit: float) -> list[str]:
    lines = [""]
    for word in content.split():
        if lines[-1] and width(f"{lines[-1]} {word}", size) > limit:
            lines.append("")
        lines[-1] = f"{lines[-1]} {word}".strip()
    return lines


# ---------------------------------------------------------------- the banner

def _waves(w: float, h: float, wave_w: float, wave_h: float, top: float) -> str:
    """The website's two signal waves, one on each side."""
    source = (ROOT / "scripts/site/signal.svg").read_text(encoding="utf-8").partition(">")[2].rpartition("</svg>")[0]
    defs, _, lines = source.partition("</defs>")
    sx, sy = wave_w / 640, wave_h / 480
    return (f'{defs}<radialGradient id="glow" gradientUnits="userSpaceOnUse" cx="{w / 2}" cy="{h * .62}" r="{w * .5}">'
            '<stop stop-color="#c51233" stop-opacity=".2"/><stop offset="1" stop-color="#c51233" stop-opacity="0"/></radialGradient>'
            f'{TAGLINE}<clipPath id="card"><rect width="{w}" height="{h}" rx="20"/></clipPath></defs>'
            f'<g clip-path="url(#card)"><rect width="{w}" height="{h}" fill="#050505"/><rect width="{w}" height="{h}" fill="url(#glow)"/>'
            f'<g id="wave" transform="translate(0 {top}) scale({sx:.3f} {sy:.3f})">{lines.strip()}</g>'
            f'<use href="#wave" transform="translate({w} -26) scale(-1 1)"/></g>'
            f'<rect x=".5" y=".5" width="{w - 1}" height="{h - 1}" rx="20" fill="none" stroke="#30363d"/>')


def _chips(cx: float, y: float, size: float, per_row: int) -> list[str]:
    o, h = [], size * 2.5
    for start in range(0, len(BANNER_HOSTS), per_row):
        row = BANNER_HOSTS[start:start + per_row]
        widths = [size * 3.4 + width(name, size, "bold") for _, name in row]
        x = cx - (sum(widths) + 14 * (len(row) - 1)) / 2
        for (slug, name), w in zip(row, widths):
            o += [f'<rect x="{x:.1f}" y="{y}" width="{w:.1f}" height="{h}" rx="8" fill="#161617" stroke="#454547" stroke-width="1.5"/>',
                  icon(slug, round(x + size * .9, 1), y + size * .7, size * 1.1, BAND["ink"]),
                  text(x + size * 2.45, y + size * 1.6, name, size, BAND["ink"], "bold")]
            x += w + 14
        y += h + 14
    return o


def _figures(x0: float, y0: float, total: float, columns: int, big: float, small: float) -> list[str]:
    f, o = load_figures(), []
    cells = [(f["wins"], "benchmark scenarios won against an AG Grid SSRM datasource", False),
             (f["best"], "faster at 10M rows, sorting 256 periods by one pivot cell", True),
             (f["cells"], "result cells checked against AG Grid, with no mismatch", False),
             (f["cases"], "browser test cases in the flagship certification", False)]
    gap = 28
    col = (total - gap * (columns - 1)) / columns
    row_h = big + small * 6.8
    for i, (number, caption, hot) in enumerate(cells):
        x, y = x0 + i % columns * (col + gap), y0 + i // columns * row_h
        color = RED if hot else BAND["ink"]
        o += [f'<rect x="{x:.1f}" y="{y:.1f}" width="{col:.1f}" height="3" fill="{color if hot else "#4a4a4a"}"/>',
              text(x, y + 20 + big * .82, number, big, color, "head", track=-.02)]
        o += [text(x, y + 20 + big * .82 + small * (1.75 + k * 1.3), line, small, BAND["muted"]) for k, line in enumerate(wrap(caption, small, col))]
    return o


def banner(narrow: bool = False) -> str:
    f = load_figures()
    w, h = (640, 950) if narrow else (1280, 700)
    cx = w / 2
    o = [_waves(w, h, 250, 300, 250) if narrow else _waves(w, h, 320, 470, 10)]
    size = 30
    left = cx - (44 + 14 + width("ServerSide Pivot", size, "head")) / 2
    o += [mark_at(round(left, 1), 44, 44, RED), text(left + 58, 77, "ServerSide Pivot", size, BAND["ink"], "head")]
    size, step, top = (46, 54, 170) if narrow else (70, 77, 182)
    for k, line in enumerate(("Millions of rows.", "Real-time analytics.", "One open-source engine.")):
        o.append(text(cx, top + k * step, line, size, "url(#tagline)" if k == 2 else "#fff", "head", "middle", -.035))
    if narrow:
        o += _chips(cx, 324, 22, 2) + _figures(40, 500, w - 80, 2, 54, 22)
    else:
        o += _chips(cx, 392, 19, 4) + _figures(64, 496, w - 128, 4, 52, 19)
    label = (f"ServerSide Pivot: millions of rows, real-time analytics, one open-source engine for Dash, Streamlit, React and AG Grid SSRM. "
             f"{f['wins']} benchmark scenarios won against an AG Grid SSRM datasource, up to {f['best']} faster at 10M rows, "
             f"{f['cells']} result cells checked with no mismatch, {f['cases']} browser test cases.")
    return svg(w, h, label, "\n".join(o))


# ---------------------------------------------------------------- the benchmark chart

def benchmark(p: dict, narrow: bool = False) -> str:
    rows = chart_rows()
    w, pad = (640, 32) if narrow else (1000, 0)
    x0 = pad if narrow else 292
    longest = max(ag for _, ag, _, _ in rows)
    scale = ((w - 2 * pad - 130) if narrow else 480) / longest
    small, step, top = (22, 132, 150) if narrow else (15, 62, 66)
    h = top + step * len(rows) + (6 if narrow else 4)
    o = [f'<rect width="{w}" height="{h}" rx="20" fill="{BAND["bg"]}" stroke="#30363d"/>'] if narrow else []
    second = (pad, 80) if narrow else (x0 + 212, 27)
    o += [f'<rect x="{x0}" y="{32 if narrow else 14}" width="{small}" height="{small}" rx="3" fill="{p["bar"]}"/>',
          text(x0 + small * 1.5, 51 if narrow else 27, "AG Grid SSRM datasource", small, p["ink"]),
          f'<rect x="{second[0]}" y="{second[1] - small * .87:.1f}" width="{small}" height="{small}" rx="3" fill="{p["accent"]}"/>',
          text(second[0] + small * 1.5, second[1], "serverside-pivot", small, p["ink"], "bold"),
          text(pad if narrow else w - 2, 109 if narrow else 27, "10M rows, median ms", small, p["muted"], anchor="start" if narrow else "end")]
    for i, (name, ag, sp, speed) in enumerate(rows):
        y = top + i * step
        bar, wa, ws = (22 if narrow else 17), ag * scale, max(sp * scale, 3)
        o.append(f'<path d="M{pad} {y - 14}H{w - pad}" stroke="{p["line"]}"/>')
        if narrow:
            o += [text(pad, y + 18, name, 22, p["ink"], "bold"), text(w - pad, y + 20, speed, 30, p["accent"], "head", "end", -.02)]
            y += 36
        else:
            o += [text(0, y + 25, name, 16, p["ink"], "bold"), text(w - 2, y + 30, speed, 30, p["accent"], "head", "end", -.02)]
        for k, (value, length, color, ink, style) in enumerate(((ag, wa, p["bar"], p["muted"], "body"), (sp, ws, p["accent"], p["ink"], "bold"))):
            top_y = y + k * (bar + 4)
            o += [f'<rect x="{x0}" y="{top_y}" width="{length:.1f}" height="{bar}" rx="3" fill="{color}"/>',
                  text(x0 + length + 9, top_y + bar * .5 + small * .35, f"{value:,.1f} ms", small, ink, style)]
    label = (f"At 10M rows serverside-pivot is {rows[0][3]} to {rows[-1][3]} faster than an AG Grid SSRM datasource: "
             + "; ".join(f"{n} {ag:,.1f} ms vs {sp:,.1f} ms ({s})" for n, ag, sp, s in rows))
    return svg(w, h, label, "\n".join(o))


# ---------------------------------------------------------------- the database diagram on a phone

def connect_narrow() -> str:
    """The same names as visuals.connect, from top to bottom."""
    p, w, pad, o = PALETTES["dark"], 640, 32, []
    col = (w - 2 * pad - 16) / 2
    o.append(text(pad, 58, "Databases and files", 24, p["muted"], "bold"))
    for i, (name, slug) in enumerate(SOURCES):
        x, y = pad + i % 2 * (col + 16), 78 + i // 2 * 54
        o += [f'<rect x="{x}" y="{y}" width="{col}" height="44" rx="8" fill="{p["chip"]}"/>', icon(slug, x + 14, y + 10, 24, p["ink"]),
              text(x + 52, y + 30, name, 22, p["ink"])]
    y = 78 + (len(SOURCES) + 1) // 2 * 54 + 8
    arrow = 'fill="none" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"'
    o += [text(pad, y + 22, "Plus any other backend that", 21, p["muted"]), text(pad, y + 50, "ibis.connect accepts", 21, p["muted"])]
    y += 66
    o.append(f'<path d="M{w / 2} {y}v34m-10-10 10 10 10-10" stroke="{p["accent"]}" {arrow}/>')
    y += 50
    o += [f'<rect x="{pad}" y="{y}" width="{w - 2 * pad}" height="264" rx="14" fill="{BUTTON}"/>',
          f'<path transform="translate({pad + 22} {y + 22}) scale(1.4)" fill="#fff" d="{BOLT}"/>',
          text(pad + 66, y + 50, "serverside-pivot", 30, "#fff", "head")]
    for k, (title, line) in enumerate((("Query engine", "GROUP BY, filters and sorts run inside the database"),
                                       ("Runtime", "Access rules, limits, cancellation, live updates"))):
        ty = y + 108 + k * 86
        o += [f'<path d="M{pad + 24} {ty - 32}H{w - pad - 24}" stroke="#fff" stroke-opacity=".35"/>',
              text(pad + 24, ty, title, 23, "#fff", "bold"), text(pad + 24, ty + 31, line, 21, "#fff")]
    y += 276
    o.append(f'<path d="M{w / 2} {y}v34m-10-10 10 10 10-10" stroke="{p["accent"]}" {arrow}/>')
    y += 72
    o.append(text(pad, y, "Your frontend", 24, p["muted"], "bold"))
    y += 20
    for name, slug, api in HOSTS:
        o += [f'<rect x="{pad}" y="{y}" width="{w - 2 * pad}" height="54" rx="8" fill="{p["chip"]}"/>', icon(slug, pad + 14, y + 14, 26, p["ink"]),
              text(pad + 54, y + 35, name, 22, p["ink"], "bold"), text(w - pad - 16, y + 35, api, 20, p["muted"], anchor="end")]
        y += 64
    o.append(text(pad, y + 22, "Only visible rows and columns travel", 21, p["muted"]))
    h = y + 52
    label = "serverside-pivot connects databases and files to Dash, Streamlit, React, AG Grid Enterprise and HTTP clients"
    return svg(w, h, label, f'<rect width="{w}" height="{h}" rx="20" fill="{BAND["bg"]}" stroke="#30363d"/>\n' + "\n".join(o))


# ---------------------------------------------------------------- buttons and icons

def button(label: str, primary: bool = False) -> str:
    size, h, arrow = 17, 46, 30 if primary else 0
    w = round(width(label, size, "bold") + 44 + arrow)
    o = [f'<rect x=".75" y=".75" width="{w - 1.5}" height="{h - 1.5}" rx="8" fill="{BUTTON if primary else "#161617"}" stroke="{BUTTON if primary else "#454547"}" stroke-width="1.5"/>',
         text(22, 29, label, size, "#fff", "bold")]
    if primary:
        o.append(f'<path transform="translate({w - 42} 13) scale(.84)" d="M4 12h16m-6-6 6 6-6 6" fill="none" stroke="#fff" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/>')
    return svg(w, h, label, "".join(o))


ICONS = {  # 24x24 line icons, as on the website's home page
    "database": "M4 6c0-4 16-4 16 0s-16 4-16 0v12c0 4 16 4 16 0V6M4 12c0 4 16 4 16 0",
    "users": "M16 20v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2M9 10a4 4 0 1 0 0-8 4 4 0 0 0 0 8M22 20v-2a4 4 0 0 0-3-3.9M16 2.1a4 4 0 0 1 0 7.8",
    "speed": "M3.5 18.5a10 10 0 1 1 17 0M12 14l4.5-5.5M12 15.5a1.5 1.5 0 1 0 0-3 1.5 1.5 0 0 0 0 3",
    "adapter": "M3 3h7v7H3zM14 14h7v7h-7zM14 6.5h4.5V11M10 17.5H5.5V13",
    "live": "M2 12h5l3-9 4 18 3-9h5",
    "charts": "M4 20v-7m5.3 7V4m5.4 16V10M20 20V7",
}


def line_icon(path: str) -> str:
    return ('<svg xmlns="http://www.w3.org/2000/svg" width="32" height="32" viewBox="0 0 24 24" fill="none" stroke="#ff2e48" stroke-width="1.8" '
            f'stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="{path}"/></svg>\n')


def readme_files() -> dict[str, str]:
    """Every generated SVG file, by its path under docs/assets. The website also uses the logo mark."""
    return {
        "banner.svg": banner(), "readme/banner-narrow.svg": banner(narrow=True),
        "connect-light.svg": connect(PALETTES["light"]), "connect-dark.svg": connect(PALETTES["dark"]),
        "readme/connect-narrow.svg": connect_narrow(),
        "benchmark-light.svg": benchmark(PALETTES["light"]), "benchmark-dark.svg": benchmark(PALETTES["dark"]),
        "readme/benchmark-narrow.svg": benchmark(PALETTES["dark"], narrow=True),
        **{f"readme/button-{name}.svg": button(label, primary) for name, label, primary in
           (("website", "Website", False), ("demo", "Live demo", True), ("quickstart", "Quickstart", False))},
        **{f"readme/icon-{name}.svg": line_icon(path) for name, path in ICONS.items()},
        "logo-mark.svg": logo_mark(),
    }
