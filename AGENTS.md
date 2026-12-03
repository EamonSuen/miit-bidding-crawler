# Repository Guidelines

## Project structure

`miit-tenders` collects and cleans bid and award notices from China’s Ministry of Industry and Information Technology. The CLI entry point is `src/miit_tenders/cli.py`. Within that package, `collector/` handles list pages and notice details, `storage/` saves raw records and SQLite checkpoints, `cleaning/` extracts fields and exports datasets, and `net/` manages network connections.

Edit `config/categories.yaml` for notice categories, endpoints, and pacing defaults. The region resolver’s reference CSV and attribution notice live in `src/miit_tenders/data/`. Numbered shell scripts in `scripts/` run common collection and export workflows.

## Setup and development commands

Run these commands from the repository root. The package supports Python 3.11+.

| Command | Purpose |
| --- | --- |
| `uv venv --python 3.12` | Create the development environment. |
| `uv pip install --python .venv/bin/python -e ".[dev]"` | Install the editable CLI and pytest. |
| `uv build --wheel` | Build the distributable wheel with Hatchling. |
| `.venv/bin/miit-tenders status` | Inspect collection progress. |
| `.venv/bin/miit-tenders clean --no-xlsx` | Rebuild SQLite, CSV, and Parquet exports from local records. |

Preserve the originals in `data/raw/`. Write derived datasets to `data/processed/`. Keep collected data, browser profiles, logs, and credential-bearing `links.txt` files out of Git.

## Coding style

Use four-space indentation, type annotations, `snake_case` for functions and modules, and `PascalCase` for classes. Match the surrounding Python style. The repository has no configured formatter or linter.

## Testing

Run `.venv/bin/pytest -q` for the suite or `.venv/bin/pytest -q tests/test_bid_extractor.py` for bid parsing. Name files and functions `test_*`. Use small HTML samples for extractor regressions and pytest’s `tmp_path` for storage and export tests. There is no configured coverage threshold.

## Commits and pull requests

Follow the common history pattern of an imperative subject prefixed with `feat:`, `fix:`, or `refactor:`. In a pull request, describe the affected workflow and the tests run. For parser or export changes, include a small example showing the field value before and after the change. Link a related issue when available.
