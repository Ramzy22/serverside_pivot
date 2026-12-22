"""HTML building blocks shared by the pages."""
from __future__ import annotations

import html
import os

from visuals import ROOT, logo_path

ASSETS = ROOT / "docs" / "assets"
SITE_URL = "https://ramzy22.github.io/serverside_pivot/"
GH = "https://github.com/Ramzy22/serverside_pivot"
BLOB = GH + "/blob/master/"
STREAMLIT_DEMO = os.environ.get("PIVOT_DEMO_URL", "https://serverside-pivot.streamlit.app").rstrip("/") + "/"
MARK = ('<svg width="28" height="28" viewBox="0 0 24 24" aria-hidden="true"><rect width="24" height="24" rx="5" fill="var(--red)"/>'
        '<path transform="translate(2.4 2.4) scale(.8)" fill="#fff" d="M13.5 2 5 13.2h5.6L9.4 22 19 10.2h-5.8L13.5 2z"/></svg>')
EXAMPLE_ALT = {
    "trading": "A dark pivot of trading exposure and PnL by asset class, desk and region, updating live",
    "sales": "A dark pivot of revenue, cost and margin by segment, product and quarter",
}


def code(src: str, lang: str = "python") -> str:
    from pygments import highlight
    from pygments.formatters import HtmlFormatter
    from pygments.lexers import get_lexer_by_name

    body = highlight(src.strip("\n"), get_lexer_by_name(lang), HtmlFormatter(nowrap=True))
    return f'<div class="code"><button class="copy" type="button">Copy</button><pre tabindex="0"><code>{body}</code></pre></div>'


def command(text: str) -> str:
    return f'<div class="cmd"><code>{html.escape(text)}</code><button class="copy" type="button" data-text="{html.escape(text)}">Copy</button></div>'


def install_box() -> str:
    return ('<div class="install"><div class="seg" role="group" aria-label="Package manager">'
            '<button type="button" aria-pressed="true" data-cmd="pip install serverside-pivot">pip</button>'
            '<button type="button" aria-pressed="false" data-cmd="npm install serverside_pivot">npm</button></div>'
            '<code id="install-cmd">pip install serverside-pivot</code>'
            '<button class="copy" type="button" id="install-copy" data-text="pip install serverside-pivot">Copy</button></div>')


def logo(slug: str, size: int = 18) -> str:
    return f'<svg width="{size}" height="{size}" viewBox="0 0 24 24" aria-hidden="true"><path fill="currentColor" d="{logo_path(slug)}"/></svg>'


def tabs(prefix: str, labels: list[str]) -> str:
    return "".join(
        f'<button role="tab" id="t-{prefix}-{i}" aria-controls="p-{prefix}-{i}" aria-selected="{str(i == 0).lower()}" '
        f'tabindex="{0 if i == 0 else -1}">{label}</button>' for i, label in enumerate(labels))


def gif_size(name: str) -> tuple[int, int]:
    head = (ASSETS / name).read_bytes()[:10]
    if head[:4] != b"GIF8":
        raise SystemExit(f"{name} is not a GIF")
    return int.from_bytes(head[6:8], "little"), int.from_bytes(head[8:10], "little")


def figure_gif(i: int, _title: str, gif: str, alt: str, theme: str, source: str) -> str:
    w, h = gif_size(gif)
    return (f'<figure role="tabpanel" id="p-sh-{i}" aria-labelledby="t-sh-{i}"{"" if i == 0 else " hidden"}><div class="frame">'
            f'<img {"src" if i == 0 else "data-src"}="{{{{ROOT}}}}assets/{gif}" width="{w}" height="{h}" alt="{html.escape(alt)}" loading="lazy"></div>'
            f'<figcaption>{theme}, recorded from <a href="{BLOB}{source}">{source.split("/")[-1]}</a></figcaption></figure>')


def live(name: str, eager: bool = False) -> str:
    """The pivot itself, with a picture of it until its script has loaded."""
    return (f'<div class="play" data-playground="{name}" data-single><div class="pg-poster">'
            f'<img src="{{{{ROOT}}}}assets/posters/{name}.webp" width="1240" height="640" alt="{EXAMPLE_ALT[name]}"{" fetchpriority=" + chr(34) + "high" + chr(34) if eager else " loading=" + chr(34) + "lazy" + chr(34)}>'
            '<button type="button" class="btn red pg-start">Start the live pivot</button></div></div>')
