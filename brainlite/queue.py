"""Serial live worker claims, retry deadlines and stale-lease recovery."""
from __future__ import annotations

import asyncio
import json

import psycopg
from psycopg.rows import dict_row

from .ai import Embeddings, EmbeddingOffline, EmbeddingUnavailable
from .writes import Db, Obj


class JobError(Exception):
    """A diagnostic safe to store and expose to the job's owner."""


class JobDeferred(JobError):
    """Work must wait for a prerequisite without spending an attempt."""

    def __init__(self, reason: str, seconds: int):
        super().__init__(reason)
        self.seconds = seconds


async def claim(conn: Db, owner: str, ai_up: bool) -> Obj | None:
    types = ["git_commit", "reindex"]
    if ai_up:
        types.append("embed_chunks")
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("""UPDATE jobs SET status='running', attempts=attempts+1,
            locked_at=now(), locked_by=%s WHERE id=(
                SELECT id FROM jobs WHERE status='queued' AND run_after<=now()
                  AND type=ANY(%s) AND attempts<3
                  AND (type<>'reindex' OR payload->>'mode'='embed_missing')
                ORDER BY run_after,id FOR UPDATE SKIP LOCKED LIMIT 1)
            RETURNING id,type,dedupe_key,payload,attempts,locked_by,locked_at""", (owner, types))
        return await cur.fetchone()


async def unsuccessful(conn: Db, job: Obj, reason: str, *, defer: int | None = None,
                       stale: bool = False) -> str | None:
    try:
        return await _reschedule(conn, job, reason, defer, stale)
    except (psycopg.errors.LockNotAvailable, psycopg.errors.DeadlockDetected, psycopg.errors.QueryCanceled):
        # PostgreSQL rolled back the transition. Nothing extends this lease:
        # normal stale recovery will settle it when contention clears.
        log_job(job, "end", "awaiting_lease_recovery")
        return None


async def _reschedule(conn: Db, job: Obj, reason: str, defer: int | None, stale: bool) -> str | None:
    attempts = job["attempts"] - int(defer is not None)
    failed = attempts >= 3
    delay = defer if defer is not None else (30 if attempts == 1 else 300)
    async with conn.transaction(), conn.cursor() as cur:
        await cur.execute("""SELECT 1 FROM jobs WHERE id=%s AND status='running'
            AND locked_by IS NOT DISTINCT FROM %s AND attempts=%s
            AND (NOT %s OR locked_at=%s) FOR UPDATE""",
                          (job["id"], job["locked_by"], job["attempts"], stale, job["locked_at"]))
        if not await cur.fetchone():
            return None
        if failed:
            await cur.execute("""UPDATE jobs SET status='failed', last_error=%s,
                locked_at=NULL,locked_by=NULL,finished_at=now() WHERE id=%s""",
                              (reason[:2000], job["id"]))
            return "failed"
        # Preserve this job's ID and attempts when a concurrent write enqueued the
        # same work. A new first enqueue can race the DELETE; the unique index makes
        # its committed row visible to the second pass. No table-wide lock is needed.
        for attempt in range(2):
            try:
                async with conn.transaction():
                    await cur.execute("DELETE FROM jobs WHERE type=%s AND dedupe_key=%s AND status='queued'",
                                      (job["type"], job["dedupe_key"]))
                    await cur.execute("""UPDATE jobs SET status='queued', attempts=%s, last_error=%s,
                        locked_at=NULL, locked_by=NULL, finished_at=NULL,
                        run_after=now()+%s*interval '1 second' WHERE id=%s""",
                                      (attempts, reason[:2000], delay, job["id"]))
                return "queued"
            except psycopg.errors.UniqueViolation:
                if attempt:
                    raise
        raise AssertionError("unreachable retry state")


def log_job(job: Obj, event: str, status: str) -> None:
    print(json.dumps({"job_id": job["id"], "type": job["type"], "attempt": job["attempts"],
                      "event": event, "status": status}), flush=True)


async def reclaim(conn: Db) -> None:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("""SELECT id,type,dedupe_key,locked_by,locked_at,attempts FROM jobs
            WHERE status='running' AND locked_at<now()-interval '15 minutes'
            AND (type IN ('git_commit','embed_chunks') OR
                 (type='reindex' AND payload->>'mode'='embed_missing'))
            ORDER BY locked_at,id LIMIT 100""")
        stale = await cur.fetchall()
    for job in stale:
        status = await unsuccessful(conn, job, "stale worker lock", stale=True)
        if status:
            log_job(job, "end", status)


async def consume(conn: Db, config: Obj, owner: str, endpoint: Embeddings, ai_up: asyncio.Event) -> None:
    from .embedding_jobs import embed_chunks, reindex_missing
    from .git_jobs import git_commit

    while True:
        job = await claim(conn, owner, ai_up.is_set())
        if job is None:
            await asyncio.sleep(0.5)
            continue
        log_job(job, "start", "running")
        status: str | None
        try:
            if job["type"] == "git_commit":
                await git_commit(conn, config, job)
            elif job["type"] == "embed_chunks":
                await embed_chunks(conn, config, job, endpoint)
            else:
                await reindex_missing(conn, config, job)
        except JobDeferred as exc:
            status = await unsuccessful(conn, job, str(exc), defer=exc.seconds)
        except EmbeddingUnavailable as exc:
            # /models can return 200 when the inference route is unavailable.
            # A malformed vector or permanent HTTP error uses ordinary retries.
            if isinstance(exc, EmbeddingOffline) or await endpoint.endpoint_status() == "down":
                ai_up.clear()
                await conn.execute("""INSERT INTO meta(key,value) VALUES ('ai_endpoint','"down"')
                    ON CONFLICT (key) DO UPDATE SET value=excluded.value""")
                status = await unsuccessful(conn, job, str(exc), defer=0)
            else:
                status = await unsuccessful(conn, job, str(exc))
        except Exception as exc:
            # Drivers and subprocesses can include bindings or page bytes in errors.
            reason = str(exc) if isinstance(exc, JobError) else type(exc).__name__
            if isinstance(exc, psycopg.Error) and exc.sqlstate:
                reason += " SQLSTATE " + exc.sqlstate
            status = await unsuccessful(conn, job, reason)
        else:
            done = await conn.execute("""UPDATE jobs SET status='done',finished_at=now(),last_error=NULL,
                locked_at=NULL,locked_by=NULL WHERE id=%s AND status='running' AND locked_by=%s""",
                                      (job["id"], owner))
            status = "done" if done.rowcount else None
        if status:
            log_job(job, "end", status)
