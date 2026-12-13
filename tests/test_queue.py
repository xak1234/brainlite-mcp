"""Exercise queue state transitions on temporary copies of the actual jobs schema."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from brainlite.queue import claim, reclaim, unsuccessful

DSN = "dbname=postgres user=brainlite host=/var/run/postgresql"


def temporary_jobs_ddl() -> str:
    ddl = (Path(__file__).resolve().parents[1] / "migrations/001_init.sql").read_text()
    jobs = ddl[ddl.index("CREATE TABLE jobs ("):ddl.index("CREATE TABLE writes (")]
    return jobs.replace("CREATE TABLE jobs (", "CREATE TEMP TABLE jobs (", 1)


async def schema(db: psycopg.AsyncConnection[Any]) -> None:
    await db.execute("SET search_path=pg_temp,pg_catalog")
    await db.execute(temporary_jobs_ddl())


def test_operator_retry_one_and_all_preserves_queue_deduplication() -> None:
    from brainlite.operations_cli import retry_failed_jobs

    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute("SET search_path=pg_temp,pg_catalog")
        db.execute(temporary_jobs_ddl())
        db.execute("""INSERT INTO jobs(type,dedupe_key,status,attempts,last_error,finished_at)
            VALUES ('git_commit','a','failed',3,'fixture',now()),
                   ('git_commit','a','failed',3,'fixture',now()),
                   ('embed_chunks','1','failed',3,'fixture',now()),
                   ('extract_facts','2','failed',3,'fixture',now()),
                   ('reindex','disabled','failed',3,'fixture',now())""")
        assert retry_failed_jobs(db, 3) == (1, 0)
        assert retry_failed_jobs(db, 3) == (0, 0)
        assert retry_failed_jobs(db, 99) == (0, 0)
        assert retry_failed_jobs(db, None) == (1, 3)
        assert retry_failed_jobs(db, None) == (0, 3)
        assert db.execute("""SELECT id,attempts,last_error,finished_at FROM jobs
            WHERE status='queued' AND run_after<=now() ORDER BY id""").fetchall() == [
                (2, 0, None, None), (3, 0, None, None)]


def test_job_attempts_backoff_limit_and_same_key_retry() -> None:
    async def run() -> None:
        async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as db:
            await schema(db)
            await db.execute("INSERT INTO jobs(type,dedupe_key) VALUES('git_commit','default')")
            first_id = None
            for attempt in (1, 2, 3):
                job = await claim(db, "worker", False)
                assert job is not None and job["attempts"] == attempt
                if first_id is None:
                    first_id = job["id"]
                    # A write arrived after the first claim. Retrying must preserve
                    # a single pending job for this source, including its attempt history.
                    await db.execute("INSERT INTO jobs(type,dedupe_key) VALUES('git_commit','default')")
                assert job["id"] == first_id
                status = await unsuccessful(db, job, "git commit failed")
                if attempt < 3:
                    delay = (await (await db.execute(
                        "SELECT extract(epoch FROM run_after-now()) FROM jobs")).fetchall())[0][0]
                    expected = 30 if attempt == 1 else 300
                    assert status == "queued" and expected-2 < delay <= expected
                    assert await claim(db, "worker", False) is None
                    await db.execute("UPDATE jobs SET run_after=now()")
                else:
                    assert status == "failed"
            assert await (await db.execute("""SELECT status,attempts,last_error,finished_at IS NOT NULL,
                locked_by,locked_at FROM jobs""")).fetchall() == [("failed",3,"git commit failed",True,None,None)]
            assert await claim(db, "another-worker", True) is None

    asyncio.run(run())


def test_stale_claim_reclaimed_once_and_ai_outage_refunds_attempt() -> None:
    async def run() -> None:
        async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as db:
            await schema(db)
            await db.execute("""INSERT INTO jobs(type,dedupe_key,payload) VALUES
                ('embed_chunks','42','{"page_id":42}'), ('extract_facts','42','{}'),
                ('reindex','rechunk','{"mode":"rechunk"}'),
                ('reindex','embed_missing:0','{"mode":"embed_missing","after_page_id":0}')""")
            scan = await claim(db, "worker", False)
            assert scan and scan["type"] == "reindex"
            assert await claim(db, "worker", False) is None
            job = await claim(db, "dead", True)
            assert job and job["type"] == "embed_chunks"
            # A worker died immediately after committing its claim. Run its
            # successor past the lease expiry without making the suite wait 15 min.
            await db.execute("UPDATE jobs SET locked_at=now()-interval '16 minutes' WHERE id=%s", (job["id"],))
            await reclaim(db)
            await reclaim(db)
            rows = await (await db.execute("SELECT id,status,attempts,last_error FROM jobs WHERE type='embed_chunks'")).fetchall()
            assert rows == [(job["id"], "queued", 1, "stale worker lock")]
            assert await unsuccessful(db, job, "old worker") is None
            await db.execute("UPDATE jobs SET run_after=now() WHERE id=%s", (job["id"],))
            same = await claim(db, "new", True)
            assert same and same["id"] == job["id"] and same["attempts"] == 2
            assert await unsuccessful(db, same, "endpoint unavailable", defer=0) == "queued"
            assert await claim(db, "worker", False) is None
            again = await claim(db, "worker", True)
            assert again and again["id"] == job["id"] and again["attempts"] == 2
            untouched = await (await db.execute("""SELECT count(*) FROM jobs
                WHERE status='queued' AND attempts=0""")).fetchone()
            assert untouched == (2,)

    asyncio.run(run())


@asynccontextmanager
async def outage_connections(
    dsn: str,
) -> AsyncIterator[tuple[psycopg.AsyncConnection[Any], psycopg.AsyncConnection[Any]]]:
    if conninfo_to_dict(dsn).get("dbname") != "brainlite_s2test":
        pytest.skip("Requires the disposable database from tests/full-suite")
    namespace = sql.Identifier("test_queue_" + uuid4().hex)
    search_path = sql.SQL("SET search_path TO {}, pg_catalog").format(namespace)
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as observer:
        await observer.execute(sql.SQL("CREATE SCHEMA {}").format(namespace))
        try:
            await observer.execute(search_path)
            # Both sessions see committed job transitions. Other fixture tables stay session-local.
            await observer.execute("CREATE TABLE jobs (LIKE public.jobs INCLUDING ALL)")
            worker = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
            try:
                await worker.execute(search_path)
                yield worker, observer
            finally:
                await worker.close()
        finally:
            await observer.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(namespace))


def test_inference_outage_waits_with_healthy_catalogue_and_invalid_vectors_fail() -> None:
    import httpx2

    from brainlite.ai import Embeddings
    from brainlite.config import load_config
    from brainlite.queue import consume

    async def run() -> None:
        config = load_config()
        config["server"]["mode"] = "live"
        unavailable = True

        def server(request: httpx2.Request) -> httpx2.Response:
            if request.url.path.endswith("/models"):
                return httpx2.Response(200, json={"data": []})
            if unavailable:
                return httpx2.Response(503)
            return httpx2.Response(200, json={"data": [{"index": 0, "embedding": [0]}]})

        endpoint = Embeddings(config, transport=httpx2.MockTransport(server))
        try:
            async with outage_connections(config["db"]["dsn"]) as (worker, observer):
                await worker.execute("""CREATE TEMP TABLE meta(key text PRIMARY KEY,value jsonb);
                    CREATE TEMP TABLE pages(id int,source_id text,title text,revision uuid,deleted_at timestamptz);
                    CREATE TEMP TABLE chunks(id int,page_id int,heading text,text text,ord int,embedding text);
                    INSERT INTO pages VALUES(42,'default','title',gen_random_uuid(),NULL);
                    INSERT INTO chunks VALUES(1,42,'heading','text',0,NULL);
                    INSERT INTO jobs(type,dedupe_key,payload) VALUES
                         ('embed_chunks','42','{"page_id":42,"source_id":"default"}')""")
                gate = asyncio.Event()
                gate.set()
                task = asyncio.create_task(consume(worker, config, "test-worker", endpoint, gate))

                async def wait_for(status: str, attempt: int, reason: str) -> None:
                    async with asyncio.timeout(5):
                        while await (await observer.execute("SELECT status,attempts,last_error FROM jobs")).fetchone() != (
                                status, attempt, reason):
                            if task.done():
                                await task
                            await asyncio.sleep(.01)

                try:
                    assert await endpoint.endpoint_status() == "up"
                    await wait_for("queued", 0, "embedding endpoint temporarily unavailable")
                    assert not gate.is_set()
                    unavailable = False
                    gate.set()
                    for attempt in (1,2,3):
                        await wait_for("queued" if attempt < 3 else "failed", attempt, "Embedding model returned 1 dimensions; expected 1024")
                        if attempt < 3:
                            await observer.execute("UPDATE jobs SET run_after=now()")
                finally:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
        finally:
            await endpoint.aclose()

    asyncio.run(run())
