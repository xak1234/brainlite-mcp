"""Server-rendered owner views and their on-demand readings."""
from __future__ import annotations

import asyncio
import json
import re
import subprocess
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from time import time
from typing import Any
from urllib.parse import urlsplit

import psycopg
from psycopg.rows import dict_row

from . import VERSION
from .backup import backup_inventory
from .config import PACKAGE
from .credentials import list_query
from .host import journal_lines
from .metrics import RANGES, chart_svg, difference, load_samples, measures, metric_text
from .operations_cli import (
    database_storage,
    directory_sizes,
    panel_health,
    read_doctor,
    unit_output,
    unit_states,
)
from .ops import _diagnose, _meta, queue_groups
from .panel_dials import OWN, STAMP, esc, health_dials, live_feed, status_dials, unit_problem, when

SECTIONS = {"overview": "Overview", "status": "Status", "health": "Health", "storage": "Storage",
            "activity": "Activity", "clients": "Clients", "controls": "Controls", "config": "Configuration"}
DETAILS = {"status": {"units"}, "health": {"doctor", "queue", "writes", "journal", "comparison"},
           "storage": {"relations", "sources", "directories", "comparison"}, "activity": {"comparison"},
           "clients": {"clients"}}
STYLE = (PACKAGE / "panel.css").read_text(encoding="utf-8")
TONES = {"ok": "ok", "up": "ok", "success": "ok", "active": "ok", "yes": "ok", "warn": "warning", "warning": "warning",
         "no": "warning", "fail": "failed", "failed": "failed", "down": "failed"}
def _value(column: str, value: object) -> tuple[str, str]:
    """Inner HTML and CSS class for one reading: sizes in binary units, short times, states as badges."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if "bytes" in column.lower():
            return esc(metric_text(value, "bytes")), "num"
        return esc(f"{value:,}" if isinstance(value, int) else metric_text(value, "")), "num"
    if column in ("Client ID", "Commit"):
        return f"<code>{esc(value)}</code>", ""
    if STAMP.fullmatch(str(value)):
        return f'<time title="{esc(value)}">{esc(when(value))}</time>', ""
    tone = TONES.get(str(value).lower()) if column in {"AI endpoint", "Result", "Last result", "State", "Restore checked"} else None
    return (f'<span class="state-{tone}">{esc(value)}</span>' if tone else esc(value)), ""

def _kv(title: str, pairs: Iterable[tuple[str, object]], extra: str = "") -> str:
    items = "".join(f'<div><dt>{esc(k)}</dt><dd class="{cls}">{html}</dd></div>'
                    for k, v in pairs for html, cls in [(esc(v), "") if extra else _value(k, v)])
    return f'<article class="reading stat{extra}"><h3>{esc(title)}</h3><dl class="kv">{items}</dl></article>'

def _table(title: str, columns: Iterable[str], rows: Iterable[Iterable[object]], link: str = "", stat: bool = False) -> str:
    columns, rows = tuple(columns), [tuple(r) for r in rows]
    if stat and len(rows) == 1:
        return _kv(title, zip(columns, rows[0], strict=True))
    heads = "".join(f'<th scope="col">{esc(name)}</th>' for name in columns)
    def cell_html(index: int, value: object) -> str:
        html, cls = _value(columns[index], value)
        return f'<td class="{cls}">{html}</td>' if cls else f"<td>{html}</td>"
    body = "".join("<tr>" + "".join(cell_html(i, cell) for i, cell in enumerate(row)) + "</tr>" for row in rows)
    detail = (f'<div class="scroll"><table aria-label="{esc(title)}"><thead><tr>{heads}</tr></thead>'
              f'<tbody>{body}</tbody></table></div>' if body else '<p class="empty">No entries.</p>')
    wide = " wide" if len(columns) >= 5 else ""
    return f'<article class="reading{wide}"><h3>{esc(title)}</h3>{link}{detail}</article>'

def _journal_text(message: Any) -> str:
    if not isinstance(message, str):
        return "Binary or unavailable diagnostic"
    if re.search(r"(?i)\b(bearer|authorization|cookie|password|secret|token|code_verifier|dsn|"
                 r"query|parameters|statement|content|payload|traceback)\b|://[^ ]*[@?]|"
                 r"\b(?:bl_|sk-|eyJ)[\w.-]{12,}|\b[A-Za-z0-9_-]{40,}\b", message):
        return "Diagnostic withheld because it may contain private data"
    return " ".join(message.split())[:600]

async def _journal() -> list[tuple[str, str, str]]:
    lines = []
    try:
        async with asyncio.timeout(4):
            async for raw in journal_lines("panel"):
                record = json.loads(raw)
                stamp = datetime.fromtimestamp(int(record["__REALTIME_TIMESTAMP"]) / 1e6, UTC)
                unit = record.get("UNIT") or record.get("_SYSTEMD_USER_UNIT") or record.get("_SYSTEMD_UNIT", "unknown")
                lines.append((stamp.isoformat(timespec="seconds"), unit, _journal_text(record.get("MESSAGE"))))
    except (OSError, ValueError, TypeError, KeyError, OverflowError, TimeoutError):
        lines.append(("—", "Journal unavailable", "Could not read all recent warnings"))
    return lines

def config_rows(config: dict[str, Any]) -> list[tuple[str, Any]]:
    keys = {"server": "host port mode public_url", "panel": "port", "db": "pool_min pool_max",
            "sources": "ids default_read default_write", "ai": "base_url embed_model embed_dims embed_batch",
            "storage": "root git_batch_seconds git_batch_writes", "search": "ef_search cache_size",
            "backup": "keep", "limits": "min_free_gb"}
    rows = []
    for section, names in keys.items():
        for key in names.split():
            value = config[section][key]
            if key in {"public_url", "base_url"}:
                url = urlsplit(value)
                value = " · ".join(part for part in (url.scheme.upper(), url.netloc.rpartition("@")[2], url.path) if part)
            rows.append((f"{section}.{key}", ", ".join(value) if isinstance(value, list) else value))
    for client, grants in config["auth"]["client_read_sources"].items():
        rows.append((f"auth.client_read_sources.{client}", ", ".join(grants)))
    return rows


def section_url(name: str) -> str:
    return "/panel" if name == "overview" else f"/panel/{name}"

@dataclass
class View:
    """One section. Health and storage show current readings ("now") or, when a range is chosen, their history."""
    name: str
    span: str
    show: str
    pane: str = "now"
    cards: list[str] = field(default_factory=list)
    charts: list[str] = field(default_factory=list)
    detail: str = ""
    lede: str = ""
    backup: dict[str, Any] | None = None

    def link(self, show: str = "", span: str = "") -> str:
        query = [f"range={span or self.span}"] if span or show == "comparison" else []
        query += [f"show={show}"] if show else []
        return section_url(self.name) + ("?" + "&amp;".join(query) if query else "") + ("#detail" if show else "")

    def listing(self, name: str, title: str, cols: tuple[str, ...], rows: Iterable[Iterable[object]]) -> None:
        data = list(rows)
        link = f'<a class="all" href="{self.link(name)}">all {len(data)}</a>' if len(data) > 8 else ""
        self.cards.append(_table(title, cols, data[:8], link))
        if name == self.show:
            self.detail = _table(title, cols, data)

    def html(self) -> str:
        top = f'<p class="lede">{self.lede}</p>' if self.lede else ""
        if self.name in ("storage", "health", "activity"):
            in_history = self.pane == "history"
            items = [] if self.name == "activity" else [(section_url(self.name), "Now", not in_history)]
            items += [(self.link("", r), r, in_history and r == self.span) for r in RANGES]
            items += [(self.link("comparison"), "Comparison", self.show == "comparison")]
            top += '<nav class="selector" aria-label="Readings or history">' + "".join(
                f'<a href="{href}"' + (' aria-current="true"' if on else "") + f">{text}</a>" for href, text, on in items) + "</nav>"
        back = self.link("", self.span) if self.pane == "history" else self.link()
        detail = (f'<aside id="detail" aria-label="Full list"><a href="{back}">← Close detail</a>'
                  f'{self.detail or "<p>Requested measurements unavailable.</p>"}</aside>') if self.show else ""
        stats = "".join(c for c in self.cards if c.startswith('<article class="reading stat'))
        cards = "".join(c for c in self.cards if not c.startswith('<article class="reading stat'))
        body = (f'<div class="stats">{stats}</div>' if stats else "") + (f'<div class="cards">{cards}</div>' if cards else "")
        body += f'<div class="charts">{"".join(self.charts)}</div>' if self.charts else ""
        return f'<section id="{self.name}" class="workspace">{top}<div class="pane">{body}</div>{detail}</section>'


def slots_for(config: dict[str, Any], days: int, now: int) -> dict[int, dict[str, Any]]:
    rows = load_samples(config, now - days * 86400 - 899, now)
    return {now // 900 - row["time"] // 900: row["values"] for row in rows}

def metric_section(key: str) -> str:
    prefix = key.split(".")[0]
    if prefix in ("calls", "errors", "p95_ms"):
        return "activity"
    if prefix in ("disk_free", "disk_total", "db_bytes", "backup_bytes", "repo_bytes", "pages", "chunks", "content_bytes"):
        return "storage"
    return "health"

def history(view: View, config: dict[str, Any], now: int | None = None) -> None:
    days = RANGES[view.span]
    try:
        slots = slots_for(config, max(days, 30 if view.show == "comparison" else 0), int(time()) if now is None else now)
    except OSError:
        view.charts.append('<article class="reading state-warning">History file unavailable</article>')
        return
    comparison = []
    limits = {"disk_free": (config["limits"]["min_free_gb"] * 1024**3, "Disk floor"), "p95_ms.search": (400, "Search target")}
    visible = [m for m in measures(config) if metric_section(m[0]) == view.name]
    for key, name, unit, mode in visible:
        label, attr = esc(name), esc(key)
        if view.show == "comparison":
            cells = "".join(f"<td>{metric_text(slots.get(d*96, {}).get(key), unit)}</td>" for d in (0, 1, 7, 30))
            comparison.append(f'<tr data-metric="{attr}"><th scope="row">{label}</th>{cells}</tr>')
        if not mode:
            continue
        vals = [slots.get(i, {}).get(key) for i in range(96*days, -1, -1)]
        valid = [v for v in vals if v is not None]
        end, start = vals[-1], vals[0]
        stats = (("Now", metric_text(end, unit)), ("Start", metric_text(start, unit)), ("Difference", difference(start, end, unit)),
                 ("Low", metric_text(min(valid, default=None), unit)), ("High", metric_text(max(valid, default=None), unit)))
        text = "".join(f"<div><dt>{k}</dt><dd>{v}</dd></div>" for k,v in stats)
        limit, title = limits.get(key, (None, ""))
        note = f'<small>{title} · {metric_text(limit, unit)}</small>' if limit is not None else ""
        if limit is not None and end is not None:
            ok = end >= limit if key == "disk_free" else end < limit
            status = "ok" if ok else "warning"
            note += f'<small class="state-{status}">{status.title()} · current reading</small>'
        if mode == "strip":
            note = '<small class="strip-key"><b>Up</b> · <b>Down</b> · <b>No sample</b></small>'
        svg = chart_svg(vals[1:] if mode == "strip" else vals, mode, limit)
        view.charts.append(f'<article class="chart-card" data-metric="{attr}"><h3>{label}</h3>{svg}{note}'
                           f'<dl class="chart-stats">{text}</dl></article>')
    if comparison:
        heads = "".join(f'<th scope="col">{x}</th>' for x in ("Figure", "Now", "24h ago", "7d ago", "30d ago"))
        view.detail = (f'<article class="reading wide"><h3>Comparison · now and earlier readings</h3><div class="scroll"><table>'
                       f'<thead><tr>{heads}</tr></thead><tbody>{"".join(comparison)}</tbody></table></div></article>')

def status(view: View, config: dict[str, Any]) -> None:
    checkout = Path.cwd() if (Path.cwd() / "brainlite/panel.py").is_file() else PACKAGE.parent
    commit = unit_output("git", "-C", str(checkout), "rev-parse", "--short", "HEAD").strip()
    view.cards.append(_table("Installation", ("Version", "Commit", "Mode"), [(VERSION, commit or "Unavailable", config["server"]["mode"])], stat=True))
    units = sorted(unit_states(), key=lambda u: (unit_problem(u), int(u.get("StateChangeTimestampMonotonic") or 0)), reverse=True)
    own = [u for u in units if OWN.fullmatch(u["Id"])]
    stray = [u for u in units if not OWN.fullmatch(u["Id"])]
    view.cards.append(_kv("Units", [("brainlite units", len(own)), ("Problems", sum(unit_problem(u) == 2 for u in own)),
                                    ("Need a look", sum(unit_problem(u) == 1 for u in own)), ("Left by one-off runs", len(stray))]))
    view.cards.append(status_dials(units, time(), f'<a class="all" href="{view.link("units")}">all {len(units)}</a>'))
    fields = ("Id", "ActiveState", "SubState", "StateChangeTimestamp", "Result", "NextElapseUSecRealtime")
    columns = ("Unit", "State", "Detail", "Since", "Last result", "Next run")
    if stray:
        view.cards.append(_table("Left by one-off runs · not part of brainlite", ("Unit", "Ended", "Since"),
                                 [(u["Id"], f'{u.get("ActiveState")} · {u.get("Result") or "—"}', u.get("StateChangeTimestamp")) for u in stray[:8]]))
    if view.show == "units":
        view.detail = _table("Units and timers", columns, [[u.get(k) for k in fields] for u in units])

def glance(config: dict[str, Any], health: dict[str, Any], queue: list[dict[str, Any]], backup: dict[str, Any] | None) -> str:
    try:
        report = read_doctor(config)
    except (OSError, ValueError, TypeError):
        report = None
    now = int(time())
    try:
        slots = slots_for(config, 1, now)
    except OSError:
        slots = {}
    return health_dials(report, slots.get(0, slots.get(1, {})), config["limits"]["min_free_gb"], health, queue, backup, now)

def backup_card(config: dict[str, Any]) -> str:
    try:
        b = backup_inventory(config, check_newest=False)
        return _table("Backups", ("Count", "Newest", "Total bytes"), [(b["count"], b["newest"], b["total_bytes"])], stat=True)
    except (OSError, subprocess.SubprocessError):
        return '<article class="reading">Backup inventory unavailable</article>'

def doctor(view: View, config: dict[str, Any]) -> None:
    try:
        report = read_doctor(config)
        checks = sorted(report["checks"], key=lambda c: {"fail": 0, "warn": 1, "ok": 2}.get(c["status"], 1))
        view.listing("doctor", f"Doctor · {when(report['at'])} · {report['status']}", ("Check", "Result", "Detail"),
                     [(c["name"], c["status"], c["message"]) for c in checks])
    except (OSError, ValueError, TypeError, KeyError):
        view.cards.append('<article class="reading">No completed doctor report is available.</article>')
    view.cards[-1] = view.cards[-1].replace('</article>', '<a class="more" href="/panel/controls?group=maintenance#control-doctor">Run doctor now</a></article>')

async def database(view: View, config: dict[str, Any]) -> tuple[int, int] | None:
    try:
        async with await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True, connect_timeout=2,
                options="-c default_transaction_read_only=on -c statement_timeout=4000") as db:
            if view.name == "overview":
                count_cursor = await db.execute("""SELECT (SELECT count(*) FROM oauth_clients WHERE revoked_at IS NULL),
                                             (SELECT count(*) FROM api_tokens WHERE revoked_at IS NULL)""")
                row = await count_cursor.fetchone()
                return (row[0], row[1]) if row is not None else None
            if view.name == "clients":
                clients: list[dict[str, Any]] = []
                async with db.cursor(row_factory=dict_row) as cur:
                    for token in (False, True):
                        await cur.execute(list_query(token))
                        clients.extend(await cur.fetchall())
                clients.sort(key=lambda c: c["created_at"], reverse=True)
                live = [c for c in clients if not c["revoked_at"]]
                view.cards.append(_kv("Credentials", [("Active", len(live)), ("With live tokens", sum(bool(c["live_tokens"]) for c in live)),
                                                      ("Revoked", len(clients) - len(live)), ("No use recorded", sum(not c["last_used_at"] for c in live))]))
                view.listing("clients", "Credentials", ("Name", "Client ID", "Kind", "Scopes", "Read sources", "Live tokens", "Last use", "State"),
                    [(c.get("client_name", c.get("name")), c.get("client_id"), c.get("kind", "static"), ", ".join(c["scopes"]),
                      ", ".join(c["read_sources"]), c["live_tokens"], c["last_used_at"] or "No use recorded", "Revoked" if c["revoked_at"] else "Active") for c in clients])
                return None
            counts = (await _meta(db, "stats") or {}).get("sources", {})
            if view.name == "storage":
                storage = await database_storage(db, all_relations=True)
                view.cards.append(_table("Database size", ("Bytes", "Superseded pages"),
                    [(storage["bytes"], sum(r["superseded"] for r in storage["sources"]))], stat=True))
                view.listing("relations", "Largest tables and indexes", ("Kind", "Name", "Bytes"),
                             [(r["kind"], r["relname"], r["bytes"]) for r in sorted(storage["relations"], key=lambda r: -r["bytes"])])
                view.listing("sources", "Pages by source", ("Source", "Pages", "Superseded", "Chunks", "Page bytes"),
                    [(r["id"], counts.get(r["id"], {}).get("page_count"), r["superseded"], counts.get(r["id"], {}).get("chunk_count"), r["bytes"])
                     for r in sorted(storage["sources"], key=lambda r: -r["bytes"])])
            else:
                health = await panel_health(db, config, counts)
                queue = await queue_groups(db, {"sources": config["sources"]["ids"], "full": True})
                priorities = {"failed": 0, "running": 1, "queued": 2}
                queue.sort(key=lambda r: (priorities.get(r["status"], 3), -(r["oldest_seconds"] or 0), -r["total"]))
                view.cards.insert(0, await asyncio.to_thread(glance, config, health, queue, view.backup))
                view.listing("queue", "Queue", ("Type", "Status", "Jobs", "Oldest queued age (seconds)"),
                             [(r["type"], r["status"], r["total"], r["oldest_seconds"]) for r in queue])
                writes = await db.execute("SELECT id,pending_writes FROM sources ORDER BY pending_writes DESC,id")
                view.listing("writes", "Unpublished writes", ("Source", "Writes"), await writes.fetchall())
    except psycopg.Error as exc:
        if view.name != "overview":
            msg = "Database unreachable" if isinstance(exc, psycopg.OperationalError) else "Database measurements unavailable"
            view.cards.append(f'<article class="reading state-warning">{msg}</article>')
    return None

def overview(view: View, config: dict[str, Any], units: list[dict[str, str]], clients: tuple[int, int] | None) -> None:
    try:
        slots = slots_for(config, 1, int(time()))
    except OSError:
        slots = {}
    latest = slots.get(0, slots.get(1, {}))
    def card(key: str, state: str, figures: tuple[tuple[object, str], ...], trend: str, caption: str) -> None:
        if not latest and state == "ok":
            state = "warning"
        series = [slots.get(i, {}).get(trend) for i in range(95, -1, -1)]
        facts = "".join(f'<p><b>{esc(v)}</b> {esc(label)}</p>' for v, label in figures)
        svg = chart_svg(series, "strip" if trend.endswith("_up") else "mean")
        view.cards.append(f'<article class="reading summary"><h2><a href="{section_url(key)}">{SECTIONS[key]}</a></h2>'
                          f'<strong class="state-{state}">{state}</strong>{facts}<figure>{svg}'
                          f'<figcaption>{esc(caption)} · last 24h</figcaption></figure></article>')
    def reading(key: str, unit: str = "") -> str:
        return metric_text(latest.get(key), unit)

    worst = max((unit_problem(u) for u in units), default=1)
    card("status", ("ok", "warning", "failed")[worst], ((len(units), "units and timers") if units else ("—", "unit list unavailable"),
         (config["server"]["mode"], "mode")), "api_up", "API up")
    failed = latest.get("doctor_failed")
    up = [latest.get(k) for k in ("api_up", "pg_up", "worker_up")]
    state = "failed" if failed or 0 in up else "warning" if None in up or failed is None or latest.get("ai_up") != 1 else "ok"
    card("health", state, ((reading("doctor_passed"), "checks passed"), (reading("doctor_failed"), "failed")), "doctor_failed", "Failed checks")
    free = latest.get("disk_free")
    state = "warning" if free is None else "failed" if free < config["limits"]["min_free_gb"] * 1024**3 else "ok"
    card("storage", state, ((reading("disk_free", "bytes"), "free disk"), (reading("db_bytes", "bytes"), "database")), "disk_free", "Free disk")
    errors = [latest.get(f"errors.{g}") for g in ("search", "brief", "read", "write")]
    slow = latest.get("p95_ms.search")
    state = "warning" if any(e for e in errors if e) or (slow is not None and slow >= 400) else "ok"
    card("activity", state, ((reading("calls.search"), "searches, last 15 min"), (reading("p95_ms.search", "ms"), "search p95")), "calls.search", "Searches")
    card("clients", "ok" if clients else "warning", (((clients[0], "OAuth clients"), (clients[1], "static tokens"))
         if clients else (("—", "Database unreachable"), ("—", "credential counts unavailable"))), "pg_up", "Database up")
    pending = latest.get("pending_writes")
    job = latest.get("failed.git_commit")
    card("controls", "failed" if job else "warning" if job is None or pending is None or pending else "ok",
         ((reading("pending_writes"), "unpublished writes"), (reading("failed.git_commit"), "failed git jobs")), "pending_writes", "Unpublished writes")
    card("config", "ok", ((len(config["sources"]["ids"]), "sources"), (f'{config["limits"]["min_free_gb"]} GiB', "disk floor")),
         "disk_free", "Free disk")

async def render_view(view: View, config: dict[str, Any]) -> None:
    if view.name == "overview":
        units, clients = await asyncio.gather(asyncio.to_thread(unit_states), database(view, config))
        await asyncio.to_thread(overview, view, config, units, clients)
    elif view.name == "status":
        await asyncio.to_thread(status, view, config)
        if not view.show:
            view.cards.append(await live_feed())
    elif view.name == "clients":
        await database(view, config)
    elif view.name == "config":
        groups: dict[str, list[tuple[str, Any]]] = {}
        for key, value in config_rows(config):
            groups.setdefault(key.split(".")[0], []).append((key.split(".", 1)[1], value))
        view.lede = "Effective configuration · read-only · secrets are never shown"
        view.cards.extend(_kv(name.title(), rows, " settings") for name, rows in groups.items())
    elif view.pane == "history":
        await asyncio.to_thread(history, view, config)
    else:
        if view.name == "health":
            def inventory() -> dict[str, Any] | None:
                try:
                    return backup_inventory(config, check_newest=True)
                except (OSError, subprocess.SubprocessError):
                    return None
            journal, view.backup = await asyncio.gather(_journal(), asyncio.to_thread(inventory))
            await asyncio.to_thread(doctor, view, config)
            await database(view, config)
            journal.sort(key=lambda row: row[0], reverse=True)
            view.listing("journal", "Warnings and errors", ("Time (UTC)", "Unit", "Message"), journal)
        elif view.name == "storage":
            dirs, backup, disk = await asyncio.gather(asyncio.to_thread(directory_sizes, config),
                    asyncio.to_thread(backup_card, config), _diagnose("disk", None, config, {}))
            view.cards.append(_kv("Free disk", [("Root file system", disk[1])]))
            await database(view, config)
            view.cards.append(backup)
            directories = sorted(dirs.items(), key=lambda pair: pair[1] if pair[1] is not None else -1, reverse=True)
            view.listing("directories", "Repositories and reports", ("Directory", "Allocated bytes"), directories)
