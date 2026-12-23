"""Extract the website's typeface as outlines, so README images can use it without loading a font.

    python -m pip install fonttools brotli uharfbuzz
    python scripts/site/glyphs.py      rewrite scripts/site/glyphs.json

Run it only to change the font, its styles or the characters below. build.py reads the JSON file and needs none of these packages.
Each glyph is [advance, x, y, path], in 1/1000 em. The path is relative to its start point (x, y).
"""
from __future__ import annotations

import io
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
FONT = HERE.parents[1] / "docs/assets/fonts/archivo.woff2"
STYLES = {"head": dict(wght=800, wdth=112), "bold": dict(wght=700, wdth=100), "body": dict(wght=450, wdth=100)}
CHARS = "".join(map(chr, range(32, 127))) + "×·•"


def relative(commands: list) -> tuple[int, int, str]:
    start, begin, here, out = None, (0, 0), (0, 0), []
    for name, points in commands:
        points = [(round(x), -round(y)) for x, y in points]
        if name == "closePath":
            out.append("z")
            here = begin
            continue
        if name == "moveTo":
            begin = points[0]
            if start is None:
                start = here = begin
                continue
        letter = {"moveTo": "m", "lineTo": "l", "qCurveTo": "q", "curveTo": "c"}[name]
        out.append(letter + " ".join(f"{x - here[0]} {y - here[1]}" for x, y in points))
        here = points[-1]
    return (*(start or (0, 0)), "".join(out).replace(" -", "-"))


def main() -> None:
    import uharfbuzz as hb
    from fontTools.pens.basePen import decomposeQuadraticSegment
    from fontTools.pens.recordingPen import DecomposingRecordingPen
    from fontTools.ttLib import TTFont
    from fontTools.varLib.instancer import instantiateVariableFont

    result = {}
    for style, axes in STYLES.items():
        font = instantiateVariableFont(TTFont(FONT), axes)
        font.flavor = None
        cmap, glyphs = font.getBestCmap(), font.getGlyphSet()
        table = {}
        for char in CHARS:
            pen = DecomposingRecordingPen(glyphs)
            glyphs[cmap[ord(char)]].draw(pen)
            commands = []
            for name, points in pen.value:
                if name == "qCurveTo" and len(points) > 2:
                    commands += [("qCurveTo", pair) for pair in decomposeQuadraticSegment(points)]
                else:
                    commands.append((name, points))
            table[char] = [round(glyphs[cmap[ord(char)]].width), *relative(commands)]
        data = io.BytesIO()
        font.save(data)
        shaper = hb.Font(hb.Face(data.getvalue()))

        def width(text: str) -> int:
            buffer = hb.Buffer()
            buffer.add_str(text)
            buffer.guess_segment_properties()
            hb.shape(shaper, buffer, {"kern": True, "liga": False})
            return sum(p.x_advance for p in buffer.glyph_positions)

        alone = {c: width(c) for c in CHARS}
        kern = {a + b: k for a in CHARS for b in CHARS if (k := width(a + b) - alone[a] - alone[b])}
        result[style] = {"glyphs": table, "kern": kern}
    (HERE / "glyphs.json").write_text(json.dumps(result, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
