"""Publish a source's already durable Markdown to its local Git repository."""
from __future__ import annotations

import asyncio
import subprocess
import time
from pathlib import Path
from typing import Any

import psycopg

from .queue import JobDeferred, JobError
from .setup import require_owned_database

Config = dict[str, Any]
Connection = psycopg.AsyncConnection[Any]


def _commit_files(root: Path, source: str, count: int) -> bool:
    root = root.resolve(strict=True)
    repo = root / source
    git_dir = repo / ".git"
    if repo.is_symlink() or repo.resolve().parent != root or git_dir.is_symlink() or not git_dir.is_dir():
        raise JobError("Source repository is not initialized")
    deadline = time.monotonic() + 120

    def run(*args: str) -> int:
        try:
            result = subprocess.run(
                ["git", "-C", str(repo), "-c", "gc.auto=0", *args],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                timeout=max(0, deadline-time.monotonic()), check=False,
            )
        except subprocess.TimeoutExpired:
            raise JobError("Git exceeded its 120-second limit") from None
        return result.returncode

    # All live publishers hold the per-source advisory lock here. Git has a
    # 120-second deadline, so an index lock older than 150 seconds is abandoned.
    index_lock = git_dir / "index.lock"
    try:
        if time.time_ns() - index_lock.lstat().st_mtime_ns > 150_000_000_000:
            index_lock.unlink()
    except FileNotFoundError:
        pass
    if run("add", "-A"):
        raise JobError("Git could not stage the source repository")
    staged = run("diff", "--cached", "--quiet", "--exit-code")
    if staged == 0:
        return False
    if staged != 1:
        raise JobError("Git could not inspect the staged changes")
    if run("commit", "-q", "-m", f"brainlite: {count} writes"):
        raise JobError("Git could not commit the staged changes")
    return True


async def _commit_source(conn: Connection, config: Config, source: str) -> bool:
    if config["server"]["mode"] != "live" or source not in config["sources"]["ids"]:
        raise JobError("Invalid live Git source")
    async with conn.transaction():
        # Only Git publishers take this lock. Page writes continue through git add and commit.
        locked = await conn.execute("SELECT pg_try_advisory_xact_lock(hashtextextended(%s,0))", ("git/"+source,))
        if await locked.fetchone() != (True,):
            raise JobDeferred("Git publication already in progress", 1)
        state = await conn.execute("""SELECT pending_writes,
            (SELECT extract(epoch FROM now()-min(updated_at)) FROM pages WHERE source_id=s.id AND NOT file_synced)
            FROM sources s WHERE id=%s""", (source,))
        row = await state.fetchone()
        if row is None:
            raise JobError("Unknown Git source")
        count, unsynced_age = row
        if unsynced_age is not None:
            if unsynced_age >= 120:
                raise JobError("Unpublished page files require repair")
            # A write commits before renaming its file. Its Git intent must survive that window.
            raise JobDeferred("Waiting for publication of committed files", 1)
        changed = await asyncio.to_thread(_commit_files, Path(config["storage"]["repos_dir"]), source, count)
        # Later writes enqueue another job and retain their own count, even if Git saw their file.
        await conn.execute("UPDATE sources SET pending_writes=pending_writes-%s WHERE id=%s", (count,source))
    return changed


async def git_commit(conn: Connection, config: Config, job: dict[str, Any]) -> None:
    source = job["payload"]["source_id"]
    if source != job["dedupe_key"]:
        raise JobError("Git job source disagrees with its deduplication key")
    await _commit_source(conn, config, source)


async def commit_live_repos(config: Config) -> int:
    async with await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True) as conn:
        await require_owned_database(conn)
        changed = 0
        for source in config["sources"]["ids"]:
            changed += await _commit_source(conn, config, source)
    return changed
