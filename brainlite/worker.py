"""File repair and scheduled maintenance for the brainlite database and repositories."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from . import ops
from .ai import Embeddings
from .queue import consume, reclaim
from .config import load_config
from .setup import initialize_repos, require_owned_database
from .reports import file_matches
from .writes import Db, Obj, _paths, repair_files


async def housekeeping(conn: Db) -> dict[str, int]:
    """One bounded delete per table. Active grants, jobs and receipts are preserved."""
    retention = (
        ("jobs", sql.SQL("status='done' AND finished_at<now()-interval '7 days'")),
        ("writes", sql.SQL("created_at<now()-interval '90 days'")),
        ("oauth_pending", sql.SQL("expires_at<=now()")),
        ("oauth_codes", sql.SQL("expires_at<=now()")),
        ("oauth_tokens", sql.SQL("expires_at<=now()")),
        ("login_failures", sql.SQL("at<now()-interval '1 day'")),
    )
    counts = {}
    for table, condition in retention:
        result = await conn.execute(sql.SQL(
            "DELETE FROM {t} WHERE ctid IN (SELECT ctid FROM {t} WHERE {condition} "
            "LIMIT 10000 FOR UPDATE SKIP LOCKED)"
        ).format(t=sql.Identifier(table), condition=condition))
        counts[table] = result.rowcount

    # Expired tokens were pruned above. Defer clients with a token backlog
    # so the foreign key cascade cannot exceed the per-table delete limit.
    unused = sql.SQL("""c.kind='dcr' AND c.created_at<now()-interval '24 hours'
        AND NOT EXISTS (SELECT 1 FROM oauth_tokens t WHERE t.client_id=c.client_id)
        AND NOT EXISTS (SELECT 1 FROM oauth_codes k WHERE k.client_id=c.client_id AND k.expires_at>now())
        AND NOT EXISTS (SELECT 1 FROM oauth_pending p WHERE p.client_id=c.client_id AND p.expires_at>now())""")
    async with conn.transaction():
        rows = await (await conn.execute(sql.SQL("""
            SELECT c.client_id FROM oauth_clients c WHERE {} LIMIT 10000 FOR UPDATE SKIP LOCKED
        """).format(unused))).fetchall()
        # A sign-in can commit between the selection snapshot and its row lock.
        # Recheck after locking, while new sign-ins and issuances must wait.
        result = await conn.execute(sql.SQL("""
            DELETE FROM oauth_clients c WHERE c.client_id=ANY(%s) AND {}
        """).format(unused), ([row[0] for row in rows],))
        counts["oauth_clients"] = result.rowcount
    return counts


async def self_heal(conn: Db, *, live: bool, ai_up: bool) -> None:
    """Restore missing work without resetting an existing job's attempts or schedule."""
    if not live:
        return
    if ai_up:
        # Start from the partial chunks_missing index. Prefer pages that have
        # never failed, then the oldest failure so permanent failures rotate.
        await conn.execute("""INSERT INTO jobs(type,dedupe_key,payload)
            SELECT 'embed_chunks',p.id::text,jsonb_build_object('page_id',p.id,'source_id',p.source_id)
            FROM (SELECT DISTINCT page_id FROM chunks WHERE embedding IS NULL) missing
            JOIN pages p ON p.id=missing.page_id
            LEFT JOIN (SELECT dedupe_key,max(finished_at) AS last_failure FROM jobs
                       WHERE type='embed_chunks' AND status='failed' GROUP BY dedupe_key) f
                   ON f.dedupe_key=p.id::text
            WHERE p.deleted_at IS NULL AND p.updated_at<now()-interval '10 minutes'
              AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.type='embed_chunks'
                              AND j.dedupe_key=p.id::text AND j.status IN ('queued','running'))
            ORDER BY f.last_failure NULLS FIRST,p.id LIMIT 500
            ON CONFLICT(type,dedupe_key) WHERE status='queued' DO NOTHING""")
    await conn.execute("""INSERT INTO jobs(type,dedupe_key,payload)
        SELECT 'git_commit',s.id,jsonb_build_object('source_id',s.id) FROM sources s
        WHERE s.pending_writes>0 AND NOT EXISTS (
            SELECT 1 FROM jobs j WHERE j.type='git_commit'
              AND j.dedupe_key=s.id AND j.status IN ('queued','running'))
        ON CONFLICT(type,dedupe_key) WHERE status='queued' DO NOTHING""")


def _mismatches(config: Obj, rows: list[dict[str, Any]]) -> list[tuple[int, Any]]:
    root = Path(config["storage"]["repos_dir"])
    missing = []
    for row in rows:
        key = row["source_id"], row["slug"]
        path, _ = _paths(config, *key, str(row["revision"]))
        if row["deleted_at"] is not None:
            good = not os.path.lexists(path)
        else:
            good = path.is_file() and file_matches(root, key, row["content_sha256"])
        if not good:
            missing.append((row["id"], row["revision"]))
    return missing


async def _verify_files(conn: Db, config: Obj) -> None:
    repos = Path(config["storage"]["repos_dir"])
    if any(not (repos / source / ".git").is_dir() for source in config["sources"]["ids"]):
        await asyncio.to_thread(initialize_repos, config)
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT coalesce(max(id),0) AS last FROM pages")
        last = (await cur.fetchall())[0]["last"]
        after = 0
        while after < last:
            await cur.execute("""SELECT id,source_id,slug,content_sha256,revision,deleted_at FROM pages
                WHERE id>%s AND id<=%s ORDER BY id LIMIT 100""", (after, last))
            batch = await cur.fetchall()
            if not batch:
                break
            damaged = await asyncio.to_thread(_mismatches, config, batch)
            if damaged:
                # A concurrent writer with a newer revision owns its own publication.
                await cur.executemany("UPDATE pages SET file_synced=false "
                                      "WHERE id=%s AND revision=%s AND file_synced", damaged)
            after = batch[-1]["id"]


async def repair(config: Obj, verify_all: bool = False) -> int:
    """Repair pending files, optionally checking every row and recreating source repos."""
    async with await psycopg.AsyncConnection.connect(config["db"]["dsn"], autocommit=True) as conn:
        await require_owned_database(conn)
        return await repair_pending(conn, config, verify_all)


async def repair_pending(conn: Db, config: Obj, verify_all: bool) -> int:
    if verify_all:
        await _verify_files(conn, config)
    count = (await (await conn.execute("SELECT count(*) FROM pages WHERE NOT file_synced")).fetchall())[0][0]
    fixed = 0
    for _ in range((count + 99) // 100):
        fixed += await repair_files(conn, config)
    if (await (await conn.execute("SELECT EXISTS(SELECT 1 FROM pages WHERE NOT file_synced)")).fetchall())[0][0]:
        raise RuntimeError("Unrepaired files remain")
    return fixed


async def _scheduled(conn: Db, config: Obj, endpoint: Embeddings,
                     ai_up: asyncio.Event, live: bool) -> None:
    loop = asyncio.get_running_loop()
    next_minute = next_stats = next_cleanup = 0.0
    while True:
        now = loop.time()
        await conn.execute("""INSERT INTO meta(key,value) VALUES ('worker_heartbeat',to_jsonb(now()))
            ON CONFLICT (key) DO UPDATE SET value=excluded.value""")
        if now >= next_minute:
            if live:
                await reclaim(conn)
            fixed = await repair_files(conn, config)
            if fixed:
                print(json.dumps({"files_repaired": fixed}), flush=True)
            state = await endpoint.endpoint_status()
            if state == "up":
                ai_up.set()
            else:
                ai_up.clear()
            await conn.execute("""INSERT INTO meta(key,value) VALUES ('ai_endpoint',to_jsonb(%s::text))
                ON CONFLICT (key) DO UPDATE SET value=excluded.value""", (state,))
            next_minute = now + 60
        if now >= next_stats:
            await ops.refresh_stats(conn, config)
            doctor = await ops.refresh_doctor(conn, config)
            print(json.dumps({"doctor": doctor["status"],
                              "checks": [r["name"] for r in doctor["checks"] if r["status"] != "ok"]}),
                  flush=True)
            next_stats = now + 300
        if now >= next_cleanup:
            counts = await housekeeping(conn)
            await self_heal(conn, live=live, ai_up=ai_up.is_set())
            if any(counts.values()):
                print(json.dumps({"pruned": counts}), flush=True)
            next_cleanup = now + 3600
        await asyncio.sleep(max(0, now + 30 - loop.time()))


async def maintenance(config: Obj, *, endpoint: Embeddings | None = None) -> None:
    dsn = config["db"]["dsn"]
    options = "-c lock_timeout=3s -c statement_timeout=30s -c idle_in_transaction_session_timeout=150s"
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True, options=options, connect_timeout=5) as conn:
        await require_owned_database(conn)
        # Session-scoped: a crash releases the lock. A second worker must not
        # start another model request or Git publication against the same database.
        lock = await conn.execute("SELECT pg_try_advisory_lock(124586405,3)")
        if await lock.fetchone() != (True,):
            raise RuntimeError("A worker is already running for this database")
        endpoint = endpoint or Embeddings(config)
        ready = asyncio.Event()
        try:
            if config["server"]["mode"] != "live":
                await _scheduled(conn, config, endpoint, ready, False)
            else:
                owner = uuid4().hex
                async with await psycopg.AsyncConnection.connect(dsn, autocommit=True, options=options,
                                                           connect_timeout=5) as jobs:
                    # One serial job consumer. Maintenance has its own connection
                    # so large pages do not delay heartbeat, file repair or probing.
                    async with asyncio.TaskGroup() as group:
                        group.create_task(_scheduled(conn, config, endpoint, ready, True))
                        group.create_task(consume(jobs, config, owner, endpoint, ready))
        finally:
            await endpoint.aclose()


if __name__ == "__main__":
    try:
        asyncio.run(maintenance(load_config()))
    except KeyboardInterrupt:
        pass
    except Exception as exc:
        print("Maintenance stopped:", type(exc).__name__, flush=True)
        raise SystemExit(1) from None
