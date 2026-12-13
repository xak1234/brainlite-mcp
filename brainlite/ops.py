"""MCP identity, health, queue and diagnostic tools."""

from __future__ import annotations

import asyncio
import base64
import pwd
from contextlib import nullcontext
import hashlib
import os
import shutil
import stat
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from argon2 import extract_parameters
from argon2.low_level import Type
from psycopg import AsyncConnection, sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from . import VERSION
from .backup import backup_inventory
from .errors import ToolError
from .search import read_scope
from .setup import SCHEMA_VERSION

Conn = AsyncConnection[Any]
Data = dict[str, Any]
STATUSES = ("queued", "running", "done", "failed")
STATUS_NAMES = dict(waiting="queued", active="running", completed="done", dead="failed")
FIXES = {
    "db": "systemctl start postgresql@17-main && brainlite migrate",
    "files_synced": "brainlite repair files",
    "files_sample": "brainlite repair files --verify-all",
    "git": "brainlite git commit-now",
    "jobs_failed": "brainlite jobs list --failed",
    "worker": "systemctl restart brainlite-worker",
    "embeddings": "brainlite reindex --embed-missing",
    "backup": "systemctl start brainlite-backup.service",
    "disk": "brainlite backup --prune 3",
    "auth": "brainlite auth set-password && check brainlite.env owner and mode 0600",
}
# A source-less reindex covers the whole instance, so only an owner-wide grant includes it.
JOBS = sql.SQL("""
    WITH visible_jobs AS (
        SELECT j.* FROM jobs j LEFT JOIN pages p ON j.type IN ('embed_chunks','extract_facts')
          AND p.id = CASE WHEN j.dedupe_key ~ '^[0-9]{1,18}$' THEN j.dedupe_key::bigint END
        WHERE coalesce(j.payload->>'source_id', CASE WHEN j.type='git_commit' THEN j.dedupe_key END,
                       p.source_id) = ANY(%(sources)s::text[])
           OR (j.type='reindex' AND j.payload->>'source_id' IS NULL AND %(full)s)
    )
""")
STALE = sql.SQL("""status='running' AND locked_at < now() -
    CASE WHEN type='extract_facts' THEN interval '90 min' ELSE interval '15 min' END""")
_doctors: dict[tuple[str, tuple[str, ...]], tuple[float, Data]] = {}


def _utc(value: datetime | None) -> str | None:
    return (
        value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z") if value else None
    )


async def refresh_stats(conn: Conn, config: Data) -> None:
    """Publish one snapshot of per-source counters for the worker and API."""
    async with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("""
            WITH by_page AS (
                SELECT p.source_id, count(*) AS page_count, count(*) FILTER (
                    WHERE p.type NOT IN ('atom','event','conversation','email') AND NOT EXISTS (
                        SELECT 1 FROM links l JOIN pages f ON f.id=l.from_page_id
                        WHERE l.to_page_id=p.id AND f.deleted_at IS NULL)) AS orphan_pages
                FROM pages p WHERE p.deleted_at IS NULL GROUP BY p.source_id
            ), by_chunk AS (
                SELECT source_id, count(*) AS chunk_count, count(*) FILTER (WHERE embedding IS NULL)
                    AS missing_embeddings FROM chunks GROUP BY source_id
            ) SELECT s.id, coalesce(page_count,0) AS page_count, coalesce(orphan_pages,0) AS orphan_pages,
                coalesce(chunk_count,0) AS chunk_count, coalesce(missing_embeddings,0) AS missing_embeddings
              FROM sources s LEFT JOIN by_page p ON p.source_id=s.id LEFT JOIN by_chunk c ON c.source_id=s.id
        """)
        counts = {row["id"]: row for row in await cur.fetchall()}
        await cur.execute("""SELECT p.source_id AS src,l.to_source_id AS dst,count(*) AS n
            FROM links l JOIN pages p ON p.id=l.from_page_id WHERE l.to_page_id IS NULL
            AND p.deleted_at IS NULL GROUP BY 1,2""")
        stats = {
            "sources": counts,
            "dangling": await cur.fetchall(),
            "computed_at": _utc(datetime.now(timezone.utc)),
        }
        await cur.execute(
            "INSERT INTO meta(key,value) VALUES ('stats',%s) ON CONFLICT (key) DO UPDATE SET value=excluded.value",
            (Jsonb(stats),),
        )


async def _meta(conn: Conn, key: str) -> Any:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT value FROM meta WHERE key=%s", (key,))
        row = await cur.fetchone()
        return row["value"] if row else None


async def _heartbeat(conn: Conn) -> bool:
    stamp = await _meta(conn, "worker_heartbeat")
    if isinstance(stamp, dict):
        stamp = stamp.get("at")
    try:
        return 0 <= (datetime.now(timezone.utc) - datetime.fromisoformat(stamp)).total_seconds() < 120
    except (TypeError, ValueError, OverflowError):
        return False


async def _counts(conn: Conn, config: Data, sources: list[str]) -> Data:
    stats = await _meta(conn, "stats")
    if not isinstance(stats, dict) or "sources" not in stats:
        await refresh_stats(conn, config)
        stats = await _meta(conn, "stats")
    rows = [stats["sources"][src] for src in sources if src in stats["sources"]]
    sums = {
        k: sum(row[k] for row in rows) for k in ("page_count", "chunk_count", "missing_embeddings", "orphan_pages")
    }
    sums["dead_links"] = sum(r["n"] for r in stats["dangling"] if r["src"] in sources and r["dst"] in sources)
    return {**sums, "computed_at": stats["computed_at"]}


async def queue_groups(conn: Conn, scope: Data, hours: int = 24) -> list[Data]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            JOBS
            + sql.SQL("""SELECT type,status,count(*) AS total,
            extract(epoch FROM now() - min(created_at) FILTER (WHERE status='queued'))::bigint AS oldest_seconds,
            count(*) FILTER (WHERE created_at >= now() - %(hours)s * interval '1 hour') AS in_window,
            count(*) FILTER (WHERE """)
            + STALE
            + sql.SQL(""") AS stalled
            FROM visible_jobs GROUP BY type,status ORDER BY type,status"""),
            {**scope, "hours": hours},
        )
        return await cur.fetchall()


async def _queue(conn: Conn, args: Data, scope: Data, listing: bool) -> Any:
    async with conn.cursor(row_factory=dict_row) as cur:
        if listing:
            status = args.get("status")
            status = STATUS_NAMES.get(status, status) if isinstance(status, str) else status
            if status is not None and status not in STATUSES:
                raise ToolError("invalid_params", "Unknown job status")
            since = args.get("finished_since")
            try:
                when = datetime.fromisoformat(since) if since else None
                limit = min(200, max(1, int(args.get("limit", 20))))
            except (TypeError, ValueError, OverflowError):
                raise ToolError("invalid_params", "Invalid job limit or finished_since") from None
            await cur.execute(
                JOBS
                + sql.SQL("""SELECT id,type AS name,status,attempts,created_at,finished_at,last_error
                FROM visible_jobs WHERE (%(status)s::text IS NULL OR status=%(status)s)
                AND (%(name)s::text IS NULL OR type=%(name)s)
                AND (%(when)s::timestamptz IS NULL OR finished_at >= %(when)s)
                ORDER BY created_at DESC,id DESC LIMIT %(limit)s"""),
                {**scope, "name": args.get("name"), "status": status, "when": when, "limit": limit},
            )
            result = await cur.fetchall()
            for row in result:
                for field in ("created_at", "finished_at"):
                    row[field] = _utc(row[field])
            return result
        try:
            hours = int(args.get("since_hours", 24))
            if hours < 1:
                raise ValueError
        except (TypeError, ValueError, OverflowError):
            raise ToolError("invalid_params", "Invalid since_hours") from None
        by_status = dict.fromkeys(STATUSES, 0)
        by_type: dict[str, Data] = {}
        health = {"waiting": 0, "active": 0, "stalled": 0}
        for r in await queue_groups(conn, scope, hours):
            n = r["in_window"]
            s = r["status"]
            by_status[s] += n
            if n:
                entry = by_type.setdefault(r["type"], dict(name=r["type"], total=0, completed=0, failed=0))
                entry["total"] += n
                if s in ("done", "failed"):
                    entry["completed" if s == "done" else "failed"] += n
            if s in ("queued", "running"):
                health["waiting" if s == "queued" else "active"] += r["total"]
            health["stalled"] += r["stalled"]
        return dict(
            schema_version=1,
            window_hours=hours,
            by_status=by_status,
            by_type=list(by_type.values()),
            queue_health=health,
            no_worker=not await _heartbeat(conn),
            wedged=False,
        )


def _hash_sample(base: Path, sample: list[Data]) -> bool:
    for row in sample:
        repo = base / row["source_id"]
        p = repo / (row["slug"] + ".md")
        if not p.resolve().is_relative_to(repo.resolve()) or p.is_symlink() or not p.is_file():
            return False
        with p.open("rb") as f:
            if hashlib.file_digest(f, "sha256").hexdigest() != row["content_sha256"]:
                return False
    return True


def _git_ok(base: Path, sources: list[str]) -> bool:
    deadline = time.monotonic() + 4.6
    for src in sources:
        repo = base / src
        proc = subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "--no-optional-locks",
                "status",
                "--porcelain=v1",
                "-z",
                "--no-renames",
                "--untracked-files=all",
            ],
            capture_output=True,
            timeout=max(0.01, deadline - time.monotonic()),
        )
        if proc.returncode:
            return False
        for record in proc.stdout.split(b"\0"):
            if record:
                path = repo / os.fsdecode(record[3:])
                check = path
                while not check.exists() and check != repo:
                    check = check.parent
                if time.time() - check.stat().st_mtime > 600:
                    return False
    return True


def _backup_ok(config: Data) -> bool:
    info = backup_inventory(config)
    return bool(info["restore_checked"] and info["count"] <= config["backup"]["keep"]
                and 0 <= time.time() - info["modified"] < 26 * 3600)



def _auth_env_ok(path: Path | None = None) -> bool:
    from .config import DEFAULT_CONFIG, config_path, env_path
    path = path or env_path()
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, encoding="utf-8") as source:
            info = os.fstat(source.fileno())
            if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                    or info.st_uid != (pwd.getpwnam("brainlite").pw_uid if config_path() == DEFAULT_CONFIG else config_path().stat().st_uid)):
                return False
            value = ""
            for line in source:
                if line.startswith("BRAINLITE_OWNER_PASSWORD_HASH="):
                    value = line.partition("=")[2].strip().strip("\"'")
        params = extract_parameters(value)
        for part in value.split("$")[-2:]:
            base64.b64decode(part + "=" * (-len(part) % 4), validate=True)
        return (params.type == Type.ID and params.version in (16, 19) and params.salt_len >= 8 and params.hash_len >= 4
                and params.parallelism > 0 and params.time_cost > 0 and params.memory_cost >= 8 * params.parallelism)
    except (OSError, ValueError):
        return False


def disk_bytes() -> tuple[int, int]:
    usage = shutil.disk_usage("/")
    return usage.free, usage.total


async def _diagnose(check: str, conn: Conn | None, config: Data, scope: Data) -> tuple[str, str]:
    repos = Path(config["storage"]["repos_dir"])
    if check == "git":
        ok = await asyncio.to_thread(_git_ok, repos, scope["sources"])
        return ("ok", "No overdue repository changes") if ok else ("fail", "Repository unavailable or old uncommitted changes")
    if check == "backup":
        ok = await asyncio.to_thread(_backup_ok, config)
        return ("ok", "Fresh archive, TOC valid, retention within limit") if ok else ("fail", "Backup missing, old, unreadable or over retention")
    if check == "disk":
        free = disk_bytes()[0] / 1024**3
        minimum = config["limits"]["min_free_gb"]
        return "ok" if free >= minimum else "fail", f"{free:.2f} GiB free, floor {minimum} GiB"
    if conn is None:
        return "fail", "Database unavailable"
    async with conn.cursor(row_factory=dict_row) as cur:
        if check == "db":
            ok = await _meta(conn, "schema_version") == SCHEMA_VERSION
        elif check == "files_synced":
            await cur.execute(
                "SELECT 1 FROM pages WHERE source_id=ANY(%s) AND NOT file_synced "
                "AND updated_at < now()-interval '2 min' LIMIT 1",
                (scope["sources"],),
            )
            ok = await cur.fetchone() is None
        elif check == "files_sample":
            await cur.execute(
                "SELECT source_id,slug,content_sha256 FROM pages WHERE source_id=ANY(%s) "
                "AND deleted_at IS NULL ORDER BY random() LIMIT 200",
                (scope["sources"],),
            )
            ok = await asyncio.to_thread(_hash_sample, repos, await cur.fetchall())
        elif check in ("jobs_failed", "worker"):
            source = sql.SQL("SELECT 1 FROM jobs WHERE ") if scope["full"] else (
                JOBS + sql.SQL("SELECT 1 FROM visible_jobs WHERE "))
            predicate = (sql.SQL("status='failed' AND finished_at>=now()-interval '7 days'")
                         if check == "jobs_failed" else STALE)
            await cur.execute(source + predicate + sql.SQL(" LIMIT 1"), scope)
            ok = await cur.fetchone() is None and (check != "worker" or await _heartbeat(conn))
        elif check == "embeddings":
            await cur.execute(
                "SELECT 1 FROM chunks c JOIN pages p ON p.id=c.page_id WHERE "
                "c.embedding IS NULL AND p.updated_at < now()-interval '1 hour' "
                "AND p.deleted_at IS NULL AND c.source_id=ANY(%s) LIMIT 1",
                (scope["sources"],),
            )
            missing = await cur.fetchone() is not None
            endpoint = await _meta(conn, "ai_endpoint")
            if endpoint == "down" or (missing and endpoint != "up"):
                return "warn", "Local AI endpoint unavailable or unverified"
            ok = not missing
        else:
            await cur.execute("""SELECT 1 FROM api_tokens WHERE revoked_at IS NULL
                UNION ALL SELECT 1 FROM oauth_clients c JOIN oauth_tokens t USING (client_id)
                WHERE c.revoked_at IS NULL AND t.revoked_at IS NULL AND t.expires_at > now() LIMIT 1""")
            has_token = await cur.fetchone() is not None
            if not _auth_env_ok():
                return "fail", "Owner Argon2id hash missing or invalid, or protected env file has incorrect owner or mode"
            ok = has_token
    return (
        ("ok", {
            "db": f"Schema version {SCHEMA_VERSION}",
            "files_synced":"No unsynced page older than two minutes",
            "files_sample":"Sampled file SHA-256 digests match the database",
            "jobs_failed":"No failed job in the last seven days",
            "worker":"Heartbeat current and no stale running jobs",
            "embeddings":"No aged missing vectors",
            "auth":"Owner hash, protected env file and live bearer verified",
        }[check])
        if ok
        else (
            "fail",
            {
                "db": "Schema version differs",
                "files_synced": "File sync overdue",
                "files_sample": "File checksum differs",
                "jobs_failed": "Recent failed jobs",
                "worker": "Worker heartbeat missing or jobs stale",
                "embeddings": "Aged missing embeddings",
                "auth": "Active bearer token missing",
            }[check],
        )
    )


async def doctor_report(conn: Conn | None, config: Data, scope: Data, only: Any, cached: bool) -> Data:
    key = (config["db"]["dsn"], tuple(sorted(scope["sources"])))
    if cached and key in _doctors and _doctors[key][0] > time.monotonic():
        return _doctors[key][1]
    if only is None:
        checks = list(FIXES)
    elif not isinstance(only, list) or not all(isinstance(x, str) for x in only):
        raise ToolError("invalid_params", "only must list check names")
    else:
        checks = list(dict.fromkeys("embeddings" if n == "embedding_coverage" else n for n in only))
        if any(n not in FIXES for n in checks):
            raise ToolError("invalid_params", "Unknown doctor check")
    lines = []
    for name in checks:
        try:
            async with asyncio.timeout(5), (conn.transaction() if conn is not None else nullcontext()):
                status, message = await _diagnose(name, conn, config, scope)
        except Exception:
            status, message = "fail", "Check failed or exceeded five seconds"
        fix = FIXES[name]
        if config["server"]["mode"] == "mirror":
            if name == "jobs_failed":
                fix = "brainlite jobs list --failed"
            elif name == "embeddings":
                fix = ("Mirror mode is read-only: switch to live mode, then run brainlite reindex --embed-missing"
                       if status == "fail" else "Check the local AI endpoint and rerun brainlite doctor")
        lines.append(dict(name=name, status=status, message=message, fix=fix if status != "ok" else ""))
    labels = {r["status"] for r in lines}
    overall = "failing" if "fail" in labels else ("degraded" if "warn" in labels else "ok")
    report = dict(status=overall, checks=lines)
    if only is None:
        if len(_doctors) >= 64 and key not in _doctors:
            _doctors.pop(next(iter(_doctors)))
        _doctors[key] = (time.monotonic() + 300, report)
    return report


async def refresh_doctor(conn: Conn, config: Data) -> Data:
    return await doctor_report(conn, config, dict(sources=config["sources"]["ids"], full=True),
                               ["db", "files_synced", "jobs_failed", "worker", "embeddings", "disk", "auth"], False)


async def ops_tool(name: str, args: Data, principal: Data, config: Data, conn: Conn) -> Any:
    sources = read_scope(principal["read_sources"], args.get("source_id"), args.get("source_ids"))
    scope = dict(sources=sources, full=set(sources) == set(config["sources"]["ids"]))
    mode = config["server"]["mode"]
    if name == "whoami":
        via = principal["auth"]
        expires = principal.get("expires_at")
        if isinstance(expires, datetime):
            expires = _utc(expires)
        elif isinstance(expires, (int, float)):
            expires = _utc(datetime.fromtimestamp(expires, timezone.utc))
        return {
            "transport": "http",
            "auth": via,
            "token_name" if via == "token" else "client_name": principal["name"],
            "client_id": principal.get("client_id"),
            "scopes": principal["scopes"],
            "expires_at": expires,
            "write_source": principal["write_source"],
            "read_sources": list(principal["read_sources"]),
            "mode": mode,
            "version": VERSION,
        }
    if name == "list_skills":
        return dict(schema_version=2, skills=[], note="brainlite has no skills catalogue")
    if name == "request_tools":
        return dict(tools=[], listed=True, note="brainlite always lists all of its tools")
    if name in ("list_jobs", "get_job_stats"):
        return await _queue(conn, args, scope, name == "list_jobs")
    if name in ("run_doctor", "get_brain_health"):
        report = await doctor_report(
            conn,
            config,
            scope,
            args.get("only") if name == "run_doctor" else None,
            cached=name == "get_brain_health",
        )
        if name == "run_doctor":
            return report
        return dict(
            schema_version=1, status=report["status"], checks={c["name"]: c["status"] for c in report["checks"]}
        )
    if name not in ("get_health", "get_brain_identity"):
        raise ToolError("not_found", "Unknown tool")
    counts = await _counts(conn, config, sources)
    if name == "get_brain_identity":
        return dict(
            name="brainlite",
            version=VERSION,
            latest_version=VERSION,
            engine="postgres",
            page_count=counts["page_count"],
            chunk_count=counts["chunk_count"],
            last_sync_iso=None,
            update_available=False,
            capabilities=[],
        )
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            JOBS
            + sql.SQL("""SELECT count(*) FILTER(WHERE status='queued') AS queued,
            count(*) FILTER(WHERE status='running') AS running,
            count(*) FILTER(WHERE status='failed' AND finished_at >= now()-interval '7 days') AS failed_7d
            FROM visible_jobs"""),
            scope,
        )
        jobs = await cur.fetchone()
    coverage = (1 - counts["missing_embeddings"] / counts["chunk_count"]) if counts["chunk_count"] else 0.0
    endpoint = await _meta(conn, "ai_endpoint")
    return {
        **counts,
        "embed_coverage": coverage,
        "brain_score": round(100 * coverage),
        "stale_pages": 0,
        "jobs": jobs,
        "status": "degraded" if jobs and jobs["failed_7d"] else "ok",
        "ai_endpoint": endpoint if endpoint in ("up", "down") else "unknown",
        "mode": mode,
        "version": VERSION,
    }
