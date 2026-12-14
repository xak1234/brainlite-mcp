# Changelog

## Unreleased

- Updated the build tools to setuptools 84.2.1 and wheel 0.48.0. The installer now verifies the pinned packaging wheel alongside them.
- Pinned the CI actions to reviewed commits and added dependency checks before the database-free tests.

## 1.1.0 — 13 December 2026

First public release.

- Added an installer (`install.sh`) for system and per-user installs, with upgrade, uninstall and purge.
- Added status dials, health gauges and a live request feed to the owner panel. Activity counts `brief` calls, and Storage counts superseded pages.
- Settings added in a later release now take their defaults when an older config lacks them. Required settings are still checked, and unknown settings are still rejected.
- The installer refuses a fresh install without `--public-url`.
- The config template's embedding endpoint now defaults to Ollama on `127.0.0.1:11434`.
- The unused `ai.chat_model` setting was retired. Existing configs that still set it load unchanged.
- The one-off GBrain migration tools were removed: `import-gbrain`, `verify-import`, the import units and the read-only GBrain connection. Mirror mode remains as a read-only mode.
- `brainlite bench --retrieval` takes its sources from the query set or `sources.default_read`.
- Added an operations guide, CI for the unit tests that need no database, and contributor and security notes.

## 1.0.0 — 25 November 2026

- First production release, on the author's installation.
