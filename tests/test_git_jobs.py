"""Git batch timing and publication order using real private repos and PostgreSQL."""
from __future__ import annotations

import asyncio
import os
import subprocess
import tempfile
import time
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg.rows import dict_row

from brainlite.config import load_config
from brainlite.git_jobs import git_commit
from brainlite.queue import JobDeferred, JobError
from brainlite.setup import initialize_repos
from brainlite.writes import _enqueue

DSN = "dbname=postgres user=brainlite host=/var/run/postgresql"


def test_git_waits_for_rename_and_recovers_stale_index_lock_without_duplicate_commit() -> None:
    async def check() -> None:
        with tempfile.TemporaryDirectory(dir="/srv/brainlite/reports") as directory:
            cfg = load_config()
            source = "git-" + uuid4().hex[:12]
            cfg["sources"]["ids"] = [source]
            cfg["storage"]["repos_dir"] = directory
            cfg["server"]["mode"] = "live"
            initialize_repos(cfg)
            repo = Path(directory) / source
            path = repo / "first.md"
            staged = repo / ("first.md.tmp-" + str(uuid4()))
            content = b"# First\r\n\r\nInitial bytes"
            staged.write_bytes(content)
            job = {"dedupe_key":source, "payload":{"source_id":source}}
            async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as db:
                await db.execute("""SET search_path=pg_temp,pg_catalog;
                    CREATE TEMP TABLE pages(source_id text,file_synced boolean,updated_at timestamptz);
                    CREATE TEMP TABLE sources(id text PRIMARY KEY,pending_writes int);""")
                await db.execute("INSERT INTO sources VALUES(%s,1)", (source,))
                await db.execute("INSERT INTO pages VALUES(%s,false,now())", (source,))
                with pytest.raises(JobDeferred, match="publication"):
                    await git_commit(db, cfg, job)
                await db.execute("UPDATE pages SET updated_at=now()-interval '3 minutes'")
                with pytest.raises(JobError, match="repair"):
                    await git_commit(db, cfg, job)
                staged.replace(path)
                await db.execute("UPDATE pages SET file_synced=true")
                # A filesystem failure after publication leaves the pending count intact.
                lock = repo / ".git" / "index.lock"
                lock.write_bytes(b"unpublished index")
                with pytest.raises(JobError, match="stage"):
                    await git_commit(db, cfg, job)
                assert lock.read_bytes() == b"unpublished index"
                assert await (await db.execute("SELECT pending_writes FROM sources")).fetchone() == (1,)
                stale = time.time_ns() - 151_000_000_000
                os.utime(lock, ns=(stale, stale))
                # A competing publisher must leave even the stale lock to the lock owner.
                async with await psycopg.AsyncConnection.connect(DSN) as publisher:
                    await publisher.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("git/"+source,))
                    with pytest.raises(JobDeferred, match="already in progress"):
                        await git_commit(db, cfg, job)
                    assert lock.read_bytes() == b"unpublished index"
                await git_commit(db, cfg, job)
                assert not lock.exists()
                await git_commit(db, cfg, job)
                assert await (await db.execute("SELECT pending_writes FROM sources")).fetchone() == (0,)
            def git(*args: str) -> bytes:
                return subprocess.check_output(["git", "-C", str(repo), *args], timeout=5)
            assert git("log", "--format=%s").splitlines() == [b"brainlite: 1 writes"]
            assert git("show", "HEAD:first.md") == content
            assert git("ls-tree", "-r", "--name-only", "HEAD").splitlines() == [b"first.md"]
    asyncio.run(check())


def test_git_first_deadline_holds_and_fiftieth_write_pulls_it_forward() -> None:
    async def check() -> None:
        cfg = load_config()
        assert cfg["storage"]["git_batch_seconds"] == 30 and cfg["storage"]["git_batch_writes"] == 50
        async with await psycopg.AsyncConnection.connect(DSN,autocommit=True) as db:
            await db.execute("""SET search_path=pg_temp,pg_catalog;
                CREATE TEMP TABLE sources(id text PRIMARY KEY,pending_writes int);
                INSERT INTO sources VALUES('docs',0);
                CREATE TEMP TABLE jobs(type text,dedupe_key text,payload jsonb,run_after timestamptz,
                    status text DEFAULT 'queued');
                CREATE UNIQUE INDEX jobs_one_queued ON jobs(type,dedupe_key) WHERE status='queued';""")
            async with db.cursor(row_factory=dict_row) as cur:
                await _enqueue(cur, "docs", 1, False, cfg)
                row = await (await db.execute("SELECT run_after,run_after>now()+interval '29 seconds' FROM jobs")).fetchone()
                assert row and row[1]
                deadline = row[0]
                for pid in range(2,50):
                    await _enqueue(cur, "docs", pid, False, cfg)
                assert await (await db.execute("SELECT run_after FROM jobs")).fetchall() == [(deadline,)]
                await _enqueue(cur, "docs", 50, False, cfg)
                assert await (await db.execute("SELECT run_after<=now() FROM jobs")).fetchall() == [(True,)]
    asyncio.run(check())


def test_write_during_git_is_durable_and_keeps_its_pending_count() -> None:
    from brainlite.writes import write_tool
    from stage2_write_harness import CONFIG

    if not CONFIG.exists():
        pytest.skip("Requires the disposable full-suite database")
    cfg = load_config(CONFIG)
    source = "git-" + uuid4().hex[:12]
    cfg["sources"]["ids"] = [source]
    principal = {"name":"test-git", "write_source":source, "scopes":["write"]}
    job = {"dedupe_key":source, "payload":{"source_id":source}}

    async def check() -> None:
        with tempfile.TemporaryDirectory(dir="/srv/brainlite/reports") as directory:
            cfg["storage"]["repos_dir"] = directory
            initialize_repos(cfg)
            repo = Path(directory) / source
            control = repo / ".git"
            hook = control / "hooks/pre-commit"
            # Pause after add -A so the next write really races with Git, without elapsed-time assumptions.
            hook.write_text("#!/bin/sh\nset -eu\ntouch .git/entered\n"
                            "timeout 10 sh -c 'until test -e .git/release; do sleep .02; done'\n")
            hook.chmod(0o700)
            async with (await psycopg.AsyncConnection.connect(cfg["db"]["dsn"], autocommit=True) as db,
                        await psycopg.AsyncConnection.connect(cfg["db"]["dsn"], autocommit=True) as writer):
                assert db.info.dbname == writer.info.dbname == "brainlite_s2test"
                await writer.execute("INSERT INTO sources(id,name) VALUES(%s,%s)", (source, source))
                try:
                    email = {"slug": "first", "content": "---\ntype: email\n---\n\nOne"}
                    await write_tool("put_page", email, principal, cfg, writer)
                    await db.execute("UPDATE jobs SET status='running' WHERE type='git_commit' AND dedupe_key=%s",
                                     (source,))
                    batch = asyncio.create_task(git_commit(db, cfg, job))
                    try:
                        async with asyncio.timeout(5):
                            while not (control / "entered").exists():
                                if batch.done():
                                    await batch
                                    pytest.fail("Git did not reach its commit hook")
                                await asyncio.sleep(.02)
                            conversation = {"slug": "later", "content": "---\ntype: conversation\n---\n\nTwo"}
                            receipt = await write_tool("put_page", conversation, principal, cfg, writer)
                        assert receipt["persistence"]["file_written"]
                    finally:
                        (control / "release").touch()
                        await batch
                    assert await (await writer.execute("SELECT pending_writes FROM sources WHERE id=%s",
                                                       (source,))).fetchone() == (1,)
                    queued = await writer.execute("""SELECT type,dedupe_key FROM jobs
                        WHERE payload->>'source_id'=%s AND status='queued' ORDER BY type""", (source,))
                    jobs = await queued.fetchall()
                    assert [kind for kind, _ in jobs] == ["embed_chunks", "embed_chunks", "git_commit"]
                    assert jobs[-1][1] == source
                    await git_commit(db, cfg, job)
                    log = subprocess.check_output(["git","-C",str(repo),"log","--format=%s"],timeout=5)
                    assert log.splitlines() == [b"brainlite: 1 writes", b"brainlite: 1 writes"]
                    diff = subprocess.check_output(["git","-C",str(repo),"diff","--name-only","HEAD^","HEAD"],timeout=5)
                    assert diff.splitlines() == [b"later.md"]
                finally:
                    await writer.execute("DELETE FROM jobs WHERE payload->>'source_id'=%s", (source,))
                    await writer.execute("DELETE FROM writes WHERE source_id=%s", (source,))
                    await writer.execute("DELETE FROM pages WHERE source_id=%s", (source,))
                    await writer.execute("DELETE FROM sources WHERE id=%s", (source,))
    asyncio.run(check())
