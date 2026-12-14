# brainlite

brainlite is a self-hosted knowledge store for AI agents. It keeps your pages, links and facts in PostgreSQL and Git, serves them over MCP, and searches them with keywords and local embeddings. It has 27 tools, no cloud AI, and no background magic. Since November 2026 it has been the full-time memory for its author's agents, replacing GBrain on the same data at the same address.

It is for one owner running their own Linux server who wants their agents (Claude, ChatGPT, coding agents, scripts) to share a durable memory they control. Pages are plain Markdown in a Git repository per source, so the data stays readable without brainlite.

[![The brainlite Health tab shows all 10 checks passing, 100% embedding coverage and no jobs waiting.](docs/images/brainlite-health.webp)](docs/images/brainlite-health.webp)

*The [owner panel](docs/operations.md#owner-panel) shows the latest health checks, backup age and any writes waiting to reach Git.*

## What you need

- **Linux x86-64 with systemd.** Ubuntu 24.04 is tested; WSL2 with systemd works.
- **Python 3.12** with venv support, and **git**.
- **PostgreSQL 17** with the `vector` (pgvector), `pg_trgm` and `pg_prewarm` extensions. Ubuntu 24.04 ships PostgreSQL 16, so add the PostgreSQL project's repository (below).
- **An embedding server** on the same host or a private address, speaking the OpenAI `/v1/embeddings` API and returning **1,024-dimensional** vectors. bge-m3 is the tested model. [Ollama](https://ollama.com) is the simplest option.
- **An HTTPS reverse proxy** (Caddy or nginx) if clients connect from outside the host. The API itself listens only on loopback.
- **Disk:** the doctor wants 10 GB free by default (`limits.min_free_gb`). As a guide, the author's store of 33,000 pages and 77,000 search chunks makes a nightly archive of about 0.9 GB, and seven archives are kept. The worker and panel each stay under 100 MB of memory there. PostgreSQL and the embedding model use most of the memory.

## Install

**1. PostgreSQL 17 and pgvector** (Ubuntu 24.04):

```sh
sudo apt install -y postgresql-common python3.12-venv git
sudo /usr/share/postgresql-common/pgdg/apt.postgresql.org.sh
sudo apt install -y postgresql-17 postgresql-17-pgvector
```

`pg_trgm` and `pg_prewarm` come with the server package.

**2. An embedding server.** With Ollama, which listens on `127.0.0.1:11434`, the default in the config template:

```sh
curl -fsSL https://ollama.com/install.sh | sh
ollama pull bge-m3
```

For another server, pass `--ai-url http://<private address>:<port>/v1` and `--embed-model <name>` to the installer. The model name in the server's responses must match `--embed-model`. The installer checks that the server answers with 1,024 dimensions before it sets up the database.

**3. brainlite.** Get a checkout:

```sh
git clone https://github.com/xak1234/brainlite-mcp.git
cd brainlite-mcp
```

Then install it as root, giving the HTTPS origin your clients will use.

**System installation**

```sh
sudo ./install.sh --system --public-url https://brain.example.org
```

The installer:
1. creates the `brainlite` user, database and directories under `/srv/brainlite`;
2. installs the hash-locked dependencies;
3. initialises the schema and a Git repository per source;
4. takes and checks a first backup;
5. asks for the owner password and offers a first access token (written to `/etc/tokens/<name>.token`, mode 0600);
6. enables the services and timers;
7. runs the doctor.

Options:
- `--sources notes,work` creates other sources (the default is one writable source named `default`).
- `--port` and `--panel-port` change the loopback ports (3005 and 3006).
- `--dry-run` shows the steps without running them.
- `--token-name NAME` names the first token. Without a terminal, this option is required, and the owner password hash must already be in `/etc/brainlite.env`.

To install without root, use your own account and an existing database that you own.

**Local installation**

```sh
./install.sh --local "$HOME/brainlite" --dsn postgresql:///brainlite --public-url https://brain.example.org
```

A local install uses the systemd user manager if it is available. With `--no-services`, it prints the commands to run the API, worker and panel yourself. If creating the extensions needs a superuser, the installer prints the SQL to give an administrator.

**4. HTTPS.** Forward the whole public origin to the API. With Caddy:

```
brain.example.org {
    reverse_proxy 127.0.0.1:3005
}
```

## Connect a client

The MCP endpoint is `https://<your origin>/mcp` (Streamable HTTP).

- **With a bearer token:** send `Authorization: Bearer <token>`, using the token file the installer wrote. For Claude Code:

  ```sh
  claude mcp add --transport http brainlite https://brain.example.org/mcp \
      --header "Authorization: Bearer $(sudo cat /etc/tokens/owner.token)"
  ```

  Create more tokens, each with its own scopes and sources, with `brainlite token add` ([operations guide](docs/operations.md#credentials-and-mcp-clients)).

- **With OAuth:** clients that sign in through a browser, such as claude.ai custom connectors, register themselves. You approve them with the owner password. Access needs the `read` scope, and `write` is an optional consent.

Check the service with `curl -fsS http://127.0.0.1:3005/health` and `sudo -u brainlite /srv/brainlite/venv/bin/brainlite doctor`.

## Tools

Every tool accepts `source_id`, and the read and operations tools also accept `source_ids`. A caller sees only the sources its grant allows. `"__all__"` means all of them.

| Read | Purpose |
| --- | --- |
| `get_page` | Read a page, a content window, a section or matching paragraphs. |
| `list_pages` | List pages, filtered by prefix, type, tag or update time. |
| `search` | Search chunks and page names. All words must match; `"quoted phrases"` and uppercase `OR` work. |
| `query` | Hybrid keyword and vector search. |
| `get_backlinks`, `get_links`, `traverse_graph` | Follow `[[wiki links]]` in either direction. |
| `get_timeline` | Read a page's dated entries. |
| `recall` | Recall stored facts with their provenance. |
| `brief` | Rebuild a subject's current state in one call: hub page, open items, recent pages and decisions. |
| `get_write_request` | Look up a committed write and its effects. |

| Write | Purpose |
| --- | --- |
| `put_page` | Replace a page, guarded by the revision you read. |
| `capture` | Capture text as a new page, or update a named page. |
| `append_page` | Append text once per request ID. |
| `add_timeline_entry` | Add a dated entry to a page. |
| `delete_page` | Soft-delete a page, guarded by its revision. |
| `remember` | Store facts with explicit provenance. |
| `retry_job` | Requeue a failed background job. |

| Operations | Purpose |
| --- | --- |
| `get_health`, `get_brain_health`, `run_doctor` | Counts, status and the doctor's checks. |
| `list_jobs`, `get_job_stats` | Background job records and outcomes. |
| `whoami`, `get_brain_identity` | The caller's grants, and the store's identity and capabilities. |
| `list_skills`, `request_tools` | Skill catalogue status and tool availability, for clients that ask. |

Writes are committed to PostgreSQL before they return and reach Git within about 30 seconds. A write that carries a `request_id` is applied once, and `get_write_request` shows its effects.

`brief` takes a `topic`: a slug, a slug prefix such as `projects/name`, or words. It returns the hub page, list items under headings that name open work (open, todo, next, pending, outstanding, blocked or waiting), pages updated in the last `days` (default 14, at most 90) and matching pages under `decisions/`. `limit` caps the recent pages and decisions (default 8, at most 20). No AI is involved.

A page is superseded when its frontmatter has `superseded_by` or `status: superseded`. Search ranks superseded pages after every current page, and each hit carries `superseded_by`. `brief` leaves superseded pages out.

When `put_page` or `capture` creates a page, the receipt lists up to three live pages in the same source with a similar title or final slug segment, in `similar`. The agent can append to an existing page instead of starting a parallel note.

## Running it

The [operations guide](docs/operations.md) covers:
- the file layout and the services and timers;
- tokens and OAuth;
- reverse proxies;
- backups and restores;
- the owner panel;
- search behaviour and the retrieval check;
- tests.

Backups run at 03:40 and the doctor at 06:00 every day. The owner panel (status dials, health gauges, history and controls) is on `127.0.0.1:3006`; reach it through an SSH tunnel.

**Upgrading:** rerun `install.sh` from a newer checkout with the same options. Your configuration is kept, and the new template is written beside it as `brainlite.toml.new`.

**Removing:** `install.sh --system --uninstall` removes the program and services and keeps your data. Adding `--purge`, after you type the installation path to confirm, also removes the data and the database.

## Limits

- One owner per installation. There are no user accounts beyond tokens and OAuth clients.
- Linux x86-64 with systemd, PostgreSQL 17 and 1,024-dimensional embeddings only.
- The embedding server must be on a loopback or private address and needs no API key; brainlite never calls a cloud AI service.
- No automatic fact extraction, skills, schema packs, code intelligence or "takes". Facts are stored when an agent calls `remember`.

## In production

brainlite has been the only knowledge store for its author's agents since 25 November 2026, when it replaced GBrain at the same MCP address. Its acceptance run required 14 consecutive days on which the daily doctor passed and nobody made a manual fix; that ran from 29 November to 12 December 2026. The figures below were read on 13 December 2026.

| Measure | Value |
| --- | ---: |
| Pages, in four sources | 33,122 |
| Search chunks with a vector | 77,479 of 77,479 |
| Failed background jobs in the last 7 days | 0 |
| Nightly backups | one checked archive a night, about 0.9 GB |

The one failed doctor run, on 28 November, came from the host: an automatic package upgrade restarted PostgreSQL during the nightly backup. Upgrades were moved after the backup, as the [operations guide](docs/operations.md#services-and-timers) recommends. Since then the API and worker have come back on their own after host reboots and automatic upgrades.

### Reliability compared with GBrain

GBrain and brainlite ran on the same server with the same data, so their records compare directly. The figures come from the author's incident notes. They cover GBrain's last six weeks and brainlite's first 19 days.

| | GBrain, 14 Oct – 24 Nov 2026 | brainlite, 25 Nov – 13 Dec 2026 |
| --- | --- | --- |
| Outages | One of about 10 hours (29 Oct). An automatic upgrade left the server in a crash loop of about 4,100 restarts. | None after the first night. On the first night, a leftover firewall rule for another app capped the port at five connections, and some requests failed until it was removed 86 minutes after go-live. |
| Separate hands-on repairs | 12: failed upgrades, schema mismatches, failed writes, dead background jobs, and a two-day repair with background work paused. | 1 after the first night (28 Nov): an operating-system upgrade restarted PostgreSQL during the backup. |
| Local code patches needed to run | 41 | None. It runs this repository unchanged. |
| Daily health check | 31 checks not OK on its last day (24 Nov), none failing. | Passed every day from 29 Nov to 12 Dec, with no manual fix. |

GBrain does more than brainlite: automatic fact extraction, atoms, skills and self-upgrades. Much of its upkeep came from those features. Leaving them out is a large part of why brainlite needs so little attention.

<!-- release-size -->
The shipped `brainlite` package contains 6,582 physical lines of Python and registers 27 MCP tools. The line count includes comments and blank lines.

On that installation, `brainlite bench` measured these 95th-percentile times over HTTP (24 November 2026). Writes include the database commit and the Markdown file write.

| MCP operation | Calls | p95 |
| --- | ---: | ---: |
| `get_page` | 500 | 13.93 ms |
| `get_backlinks` | 500 | 14.00 ms |
| `get_health` | 500 | 10.05 ms |
| `list_pages` (100 rows) | 500 | 50.01 ms |
| Hybrid search (two sources) | 220 | 140.60 ms |
| `put_page` | 200 | 60.78 ms |
| `append_page` | 200 | 37.99 ms |
| `capture` | 100 | 35.49 ms |
| `add_timeline_entry` | 100 | 39.21 ms |

On the same data, brainlite and GBrain searched the same 40 phrases, 40 titles and 20 questions. The table counts targets found in the first ten results.

| Retrieval measure | brainlite | GBrain |
| --- | ---: | ---: |
| Phrases finding their target page | 40/40 | 35/40 |
| Titles finding their target page | 40/40 | 37/40 |
| Question–page pairs recovered | 60/60 | 60/60 |

To try retrieval on your own install, create a page in the `default` source with slug `examples/cedar-observatory`, title `Cedar Observatory` and the sentence "The violet rain gauge is on the south wall." Once its vector exists, run:

```sh
sudo -u brainlite /srv/brainlite/venv/bin/brainlite bench --retrieval --set examples/retrieval.json
```

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [CHANGELOG.md](CHANGELOG.md). Please report vulnerabilities privately, as described in [SECURITY.md](SECURITY.md).

For each release, run `.venv/bin/python -m scripts.readme_size` from the checkout to refresh the line and tool counts above.

## License

MIT. [License text](LICENSE)
