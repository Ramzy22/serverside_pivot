# Website and README visuals

This folder builds the project website, https://serversidepivot.github.io/, and the SVG images of the README.

```bash
python -m pip install pygments                    # the only dependency
(cd scripts/site/playground && npm ci && npm run build)   # the live pivots
python scripts/site/build.py site --out _site     # the website
python scripts/site/build.py readme               # rewrite the SVG files in docs/assets
python scripts/site/build.py readme --check       # fail if those files are out of date
python scripts/site/build.py social-cards         # redraw the link previews in docs/assets/social (needs Chrome)
```

The build fails on a broken internal link or anchor, a repeated title or description, or a missing image text. It also writes `sitemap.xml`, `llms.txt`, `llms-full.txt` and `skill/SKILL.md`.

To preview the website, serve `_site` with `python -m http.server --directory _site` and open http://localhost:8000.

## Where the figures come from

The benchmark chart, the banner and the website read every figure from the repository, so they cannot drift from it:

- Timings and speedups: the tables in `docs/BENCHMARK.md`. The build stops if a scenario is no longer faster.
- Verified cells: the "cells verified identical" line in `docs/BENCHMARK.md`.
- Browser cases: the `browser_tests` entries in `tests/flagship_requirements.json`.

After the benchmark report changes, run `build.py readme` and commit the updated SVG files. The website workflow runs `readme --check` and fails until you do.

## Adding a page

Add a `Page` to `PAGES` in `pages.py`, run `build.py social-cards`, then link to it from another page. The sitemap, `llms.txt` and structured data follow.

## Publishing

[serversidepivot/serversidepivot.github.io](https://github.com/serversidepivot/serversidepivot.github.io) publishes the website. Its workflow builds this folder from `master` every day and on demand:

```bash
gh workflow run website.yml --repo serversidepivot/serversidepivot.github.io
```

`.github/workflows/pages.yml` builds the site on every pull request that touches these inputs. The old address, https://ramzy22.github.io/serverside_pivot/, is served by [ramzy22.github.io](https://github.com/Ramzy22/ramzy22.github.io), whose pages lead to the new one.

The build needs the contact address in `PILOT_CONTACT`, such as `mailto:name@example.com`.

## Files

| File | Purpose |
| :--- | :--- |
| `pages.py` | Every page: address, search title, description and content |
| `samples.py` | Code samples, shared by the pages and the skill |
| `api.py` | The API reference, with signatures read from the source code |
| `parts.py`, `layout.html` | Shared HTML |
| `site.css`, `site.js` | Styles and script |
| `playground/` | The live pivots, built with the published npm package |
| `visuals.py` | The website's SVG images and the readers for the benchmark report |
| `readme_visuals.py` | The README's SVG images, with a narrow version for phones |
| `glyphs.py`, `glyphs.json` | The website's typeface as outlines, because GitHub loads no web font |
| `build.py` | Command line, search files and checks |
| `icons/` | Brand icons |

The brand icons in `icons/` come from [Simple Icons](https://simpleicons.org) 16.38.0, released under CC0 1.0. The trademarks belong to their owners, and the website says that serverside-pivot is not affiliated with them. Products without an open icon (Oracle, SQL Server, Athena, MotherDuck and AG Grid) use a generic glyph.
