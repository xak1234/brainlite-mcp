# Contributing

Bug reports and small, focused pull requests are welcome.

## Ground rules

- Keep it small. brainlite deliberately leaves out features that need cloud AI, background agents or large dependencies. Please open an issue to discuss a new feature before writing it.
- No unused code. Remove whatever a change makes obsolete.
- Dependencies are pinned with hashes in `requirements*.lock`. A dependency change needs a reason and updated hashes for CPython 3.12 on Linux x86-64.
- Never put real pages, tokens or personal data in tests or fixtures.

## Development setup

```sh
python3.12 -m venv .venv
.venv/bin/pip install --require-hashes -r requirements.lock -r requirements-dev.lock
.venv/bin/pip install --no-deps -e .
.venv/bin/python -m pytest tests/test_config.py tests/test_markdown.py tests/test_reports.py tests/test_retrieval.py \
    tests/test_metrics.py tests/test_panel_views.py tests/test_export.py
```

Those are the tests CI runs. The rest of the suite needs PostgreSQL 17 and a populated installation, and runs through `tests/full-suite` ([operations guide](docs/operations.md#tests)). Say in your pull request which tests you ran.

For a release, update `CHANGELOG.md`, the version in `pyproject.toml` and `brainlite/__init__.py`, and refresh the README counts with `.venv/bin/python -m scripts.readme_size`.
