# Operating brainlite

This guide covers a running installation: where things live, what runs when, credentials, HTTPS, backups, the owner panel and tests. The [README](../README.md) covers requirements and installation.

Commands below use the system layout. For a local install, replace `/srv/brainlite` with your installation directory, drop `sudo -u brainlite`, export `BRAINLITE_CONFIG=<dir>/brainlite.toml`, and use `systemctl --user`.

## Layout

| Path | Contents |
| --- | --- |
| `/etc/brainlite.toml` | Configuration (local install: `<dir>/brainlite.toml`). Upgrades write proposed changes to `brainlite.toml.new` and leave this file alone. |
| `/etc/brainlite.env` | Protected environment file, mode 0600: the owner password hash and other secrets. Never put secrets in the TOML file. |
| `/etc/tokens/` | Bearer token files written by the installer, mode 0600 (local install: `<dir>/tokens/`). |
| `/srv/brainlite/venv` | The program, in a hash-locked virtual environment. |
| `/srv/brainlite/repos/<source>` | One Git repository of Markdown pages per source. PostgreSQL is the store of record; the repositories are rebuilt from it if needed. |
| `/srv/brainlite/backups` | Nightly PostgreSQL archives. |
| `/srv/brainlite/reports` | Doctor results, benchmark reports and the manual-fix log `soak.md`. |
| `/srv/brainlite/metrics` | Panel history samples. |

Everything runs as the `brainlite` system user. The API and panel bind to loopback only.

## Services and timers

| Unit | Work |
| --- | --- |
| `brainlite.service` | The MCP API on `127.0.0.1:3005` (`server.port`). `/health` checks PostgreSQL. |
| `brainlite-worker.service` | The job queue. Heartbeat every 30 seconds; repairs up to 100 pending files a minute; refreshes statistics and cheap doctor checks every five minutes; bounded hourly cleanup. |
| `brainlite-panel.service` | The owner panel on `127.0.0.1:3006` (`panel.port`). |
| `brainlite-backup.timer` | 03:40 daily: create, check and rotate a database archive. |
| `brainlite-doctor.timer` | 06:00 daily: run the ten doctor checks. |
| `brainlite-metrics.timer` | Every 15 minutes: record a panel history sample. |
| `brainlite-panel-journal.socket`, `brainlite-usage-journal.socket` | Read-only journal readers for the panel and metrics, each under its own identity. |

Timers are persistent: a run missed while the host was down happens at the next boot. Calendar times use the host's time zone.

If the host installs package updates automatically, schedule them after the 03:40 backup. A PostgreSQL restart during `pg_dump` fails the backup, and the next doctor run reports it. On Ubuntu:

```sh
sudo systemctl edit apt-daily-upgrade.timer
# [Timer]
# OnCalendar=
# OnCalendar=*-*-* 04:30
# RandomizedDelaySec=10m
```

## How writes are processed

In live mode, each page write is committed to PostgreSQL first, then queues Git publication for its source and embedding for its chunks.

- Git is published 30 seconds after the first pending write (`storage.git_batch_seconds`), or at once after 50 writes (`storage.git_batch_writes`).
- Embedding runs in batches of up to 32 against the configured endpoint.
- While the embedding endpoint is down, Git publication continues and new text is searchable by keyword. Each hour the worker requeues up to 500 pages whose vectors are still missing ten minutes after their write.
- A job fails after three unsuccessful attempts. An unavailable endpoint defers work without spending an attempt.

Mirror mode (`server.mode = "mirror"`) is read-only: writes are refused and the worker does maintenance only.

## Health

```sh
curl -fsS http://127.0.0.1:3005/health
sudo -u brainlite /srv/brainlite/venv/bin/brainlite doctor
sudo journalctl -u brainlite-doctor.service --no-pager -n 20
sudo journalctl -u brainlite.service -u brainlite-worker.service --no-pager -n 25
```

The doctor checks the schema version, overdue file synchronisation, 200 sampled file hashes, dirty Git trees, failed jobs in the last seven days, the worker heartbeat and stale jobs, vector coverage, backup age, readability and retention, free disk against `limits.min_free_gb`, and owner and bearer authentication. Any failed check sets exit status 1. An embedding outage is a warning. Each failing check prints its fix.

Useful repairs, all safe to repeat:

```sh
sudo -u brainlite /srv/brainlite/venv/bin/brainlite jobs list --failed
sudo -u brainlite /srv/brainlite/venv/bin/brainlite jobs retry --failed
sudo -u brainlite /srv/brainlite/venv/bin/brainlite reindex --embed-missing   # queue pages missing vectors
sudo -u brainlite /srv/brainlite/venv/bin/brainlite repair files              # rewrite unsynced page files
sudo -u brainlite /srv/brainlite/venv/bin/brainlite git commit-now            # publish pending Git changes now
```

## Credentials and MCP clients

The endpoint is `<public_url>/mcp`. It accepts a bearer token or an OAuth access token.

**Bearer tokens** suit agents and scripts. Create one, then send it as `Authorization: Bearer <token>`:

```sh
sudo -u brainlite /srv/brainlite/venv/bin/brainlite token add laptop --out /etc/tokens/laptop.token \
    --scopes read,write --write-source default --read-sources default
sudo -u brainlite /srv/brainlite/venv/bin/brainlite token list
sudo -u brainlite /srv/brainlite/venv/bin/brainlite token revoke laptop
```

`--out` must name a new file in a directory the `brainlite` user can write, such as the installer's `/etc/tokens`. The file is created mode 0600 and holds the bare token. `--scopes`, `--write-source` and `--read-sources` default to `read,write`, `sources.default_write` and `sources.default_read`. `token set-sources laptop default,notes` changes a token's read sources. A read-only token uses `--scopes read`.

**OAuth** suits connectors that sign in through a browser, such as claude.ai custom connectors. It needs `server.public_url` set to the HTTPS origin clients see, and an owner password:

```sh
sudo /srv/brainlite/venv/bin/brainlite auth set-password
sudo systemctl restart brainlite.service
```

Clients register dynamically with S256 PKCE. Access needs the `read` scope; `write` is an optional consent. Access tokens last one hour and refresh tokens rotate on every use. Reusing a code or a rotated token revokes the whole family. Registration returns HTTP 429 after 20 new dynamic clients in an hour, and dynamic registrations unused for 24 hours are removed. OAuth clients read `sources.default_read`; `[auth.client_read_sources]` in the config maps a client name to a different list. For machine-to-machine OAuth, `brainlite client add-service` creates a client-credentials client.

Sources scope every call. Each principal writes to one source and reads from a list. `source_id: "__all__"` searches all readable sources, and a source outside the grant returns `permission_denied`.

Each POST to `/mcp` is answered with a single `text/event-stream` event. A client must accept both `application/json` and `text/event-stream`, or it receives HTTP 406.

## HTTPS and reverse proxy

The API serves plain HTTP on loopback. Put a TLS-terminating proxy in front and forward the whole origin to it. With Caddy:

```
brain.example.org {
    reverse_proxy 127.0.0.1:3005
}
```

With nginx, proxy `location /` to `http://127.0.0.1:3005` with `proxy_buffering off` so the event stream is not held back. The API ignores forwarded headers; `server.public_url` defines the external origin. Keep the panel port off the public proxy.

## Backups and restore

`brainlite-backup.service` writes `/srv/brainlite/backups/brainlite-YYYYMMDD.dump`, mode 0600. It checks for `limits.min_free_gb` plus 2 GiB free, fsyncs the archive, checks its table of contents with `pg_restore --list`, publishes it by rename and keeps the newest `backup.keep` archives. The environment file is not in the archive: back up `/etc/brainlite.env` and the config separately.

```sh
sudo systemctl start --no-block brainlite-backup.service
sudo -u brainlite /srv/brainlite/venv/bin/brainlite backup --prune 3   # reduce retention now
```

Test a restore into a scratch database, as root:

```sh
dump=$(ls -1t /srv/brainlite/backups/brainlite-????????.dump | head -1)
db="brainlite_restore_$(date +%s)"
sudo -u postgres createdb -O brainlite "$db"
sudo -u postgres pg_restore --exit-on-error --single-transaction --dbname="$db" < "$dump"
sudo -u brainlite psql -X -d "$db" -c "SELECT count(*) FROM pages WHERE deleted_at IS NULL"
sudo -u postgres dropdb "$db"
```

To recover on a new host: install brainlite, stop the API, worker and timers, restore the archive into the empty `brainlite` database, put back the config and environment file, then rebuild the page repositories from the database and start the services:

```sh
sudo -u brainlite /srv/brainlite/venv/bin/brainlite repair files --verify-all
sudo -u brainlite /srv/brainlite/venv/bin/brainlite git commit-now
```

The rebuilt repositories start a new Git history.

`brainlite export-since <ISO time> --out <empty dir>` writes every change after a given time as portable files: verbatim Markdown, deleted page IDs, facts, timeline entries and a write manifest.

## Owner panel

The panel shows status dials, health gauges, storage, activity, clients, controls and configuration. Reach it through an SSH tunnel:

```sh
ssh -N -L 3006:127.0.0.1:3006 you@your-host
# then open http://localhost:3006
```

Sign in with the owner password. A session lasts 12 hours. Five failed sign-ins from one address in 15 minutes, or twenty from any addresses in an hour, block further attempts until the window clears. Every control asks for confirmation and is recorded as `panel:<action>` in the panel's journal.

Starting, stopping or restarting the API or worker from the panel counts as a manual fix: it requires a reason and appends a dated line to `reports/soak.md`. Over time this log shows how often the service needed a hand.

The metrics timer feeds the 24-hour, 7-day, 30-day and one-year views from `metrics/samples.jsonl` (mode 0640). History is trimmed to 400 days. `brainlite panel sample` records an extra sample. The panel also shows a `brainlite-push` service and timer if you add them, for example to push a copy of your checkout.

## Search

Search combines keywords, trigram name matching and vectors. Balanced double quotes mark a phrase. A standalone uppercase `OR` outside a phrase starts an alternative. A whole-query match on a title, slug or alias comes first, with `exact` in `matched`. A superseded page (frontmatter `superseded_by`, or `status: superseded`) ranks after every current page. From the command line:

```sh
sudo -u brainlite /srv/brainlite/venv/bin/brainlite search "backup restore" --source __all__ --limit 3
sudo -u brainlite /srv/brainlite/venv/bin/brainlite search "backup restore" --match keyword --limit 3
```

The command line reads the sources in `sources.default_read`.

## Retrieval check

`brainlite bench --retrieval --set <file>` replays a query set against the live database and checks its floors. A set is JSON with `phrase` and `title` lists (each item has `q`, `slug` and `sources`), a `questions` list (`q` and `expected` slugs), a `baseline` of floors (`phrase_top10`, `title_top10`, `title_top1`), and optionally `sources`; without `sources`, the configured default read sources are searched. `examples/retrieval.json` is a small sample. Without `--set`, the command reads `/srv/brainlite/docs/verify/retrieval_queries.json` and, if present, `retrieval_queries_extended.json` beside it: ten phrases and ten titles for each extra source, keyed by source ID. Exit status 1 means a floor was missed and 2 means hybrid search was unavailable. Results are written to `reports/retrieval.json`. Keep query sets built from your own pages private.

## Tests

The unit tests that need no database run anywhere:

```sh
python3.12 -m venv .venv
.venv/bin/pip install --require-hashes --only-binary=:all: \
    -r requirements.lock -r requirements-build.lock -r requirements-dev.lock
.venv/bin/pip install --no-deps --no-build-isolation -e .
.venv/bin/pip check
.venv/bin/python -m pytest tests/test_config.py tests/test_markdown.py tests/test_reports.py tests/test_retrieval.py
```

`sudo tests/full-suite` is the release gate on the author's installation. It clones the live database into disposable databases, starts an isolated contract server and runs every test with HTTP contract cases enabled. It expects an installation at `/srv/brainlite` with the sources `default`, `chatgpt`, `claude` and `crypt` and private fixtures under `/srv/brainlite/docs`. To run it elsewhere, adapt `tests/prepare_suite.py` and the source list in `tests/full-suite`.

`tests/install-test` checks the installer on two fresh Ubuntu 24.04 virtual machines.

## Upgrades

Rerun `install.sh` from a newer checkout with the same mode. It keeps the existing configuration and writes the new template to `brainlite.toml.new` for comparison. A setting added in a later release takes its default when your config does not have it. Settings you must provide (`server.public_url`, `db.dsn`, `storage.root` and the `[sources]` keys) are never filled in. Database migrations run during the upgrade, and the services restart.
