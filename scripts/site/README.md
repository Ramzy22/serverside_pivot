# Website and README visuals

This folder builds the project website, https://ramzy22.github.io/serverside_pivot/, and the SVG images at the top of the README.

```bash
python -m pip install pygments                    # the only dependency
python scripts/site/build.py site --out _site     # the website: _site/index.html and _site/assets/
python scripts/site/build.py readme               # rewrite the SVG files in docs/assets
python scripts/site/build.py readme --check       # fail if those files are out of date
python scripts/site/build.py social-card          # redraw docs/assets/social-card.png (needs Chrome)
```

To preview the website, serve `_site` with `python -m http.server --directory _site` and open http://localhost:8000.

## Where the figures come from

The benchmark chart, the banner and the website read every figure from the repository, so they cannot drift from it:

- Timings and speedups: the tables in `docs/BENCHMARK.md`. The build stops if a scenario is no longer faster.
- Verified cells: the "cells verified identical" line in `docs/BENCHMARK.md`.
- Browser cases: the `browser_tests` entries in `tests/flagship_requirements.json`.

After the benchmark report changes, run `build.py readme` and commit the updated SVG files. The website workflow runs `readme --check` and fails until you do.

## Publishing

`.github/workflows/pages.yml` builds the site on every pull request that touches these inputs, and publishes it when they change on `master`. It needs a one-time switch in the repository settings: **Settings > Pages > Build and deployment > Source: GitHub Actions**.

## Files

| File | Purpose |
| :--- | :--- |
| `build.py` | Command line, page content and code samples (copied from the tested README) |
| `visuals.py` | The SVG images and the readers for the benchmark report |
| `template.html` | The page layout, styles and script |
| `icons/` | Brand icons |

The brand icons in `icons/` come from [Simple Icons](https://simpleicons.org) 16.38.0, released under CC0 1.0. The trademarks belong to their owners, and the website says that serverside-pivot is not affiliated with them. Products without an open icon (Oracle, SQL Server, Athena, MotherDuck and AG Grid) use a generic glyph.
