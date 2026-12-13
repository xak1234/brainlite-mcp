"""The hourly live sweep repairs lost queue work using the production PostgreSQL schema."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx2
import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from brainlite.ai import Embeddings
from brainlite.config import load_config
from brainlite.queue import consume
from brainlite.worker import self_heal


@asynccontextmanager
async def fixture() -> AsyncIterator[tuple[psycopg.AsyncConnection[Any], dict[str, Any]]]:
    config = load_config()
    dsn = config["db"]["dsn"]
    if config["server"]["mode"] != "live" or conninfo_to_dict(dsn).get("dbname") != "brainlite_s2test":
        pytest.skip("Requires a disposable live-mode database")
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as db:
        await db.execute("""SET search_path TO pg_temp,public;
            CREATE TEMP TABLE pages (LIKE public.pages INCLUDING ALL);
            CREATE TEMP TABLE chunks (LIKE public.chunks INCLUDING ALL);
            CREATE TEMP TABLE sources (LIKE public.sources INCLUDING ALL);
            CREATE TEMP TABLE jobs (LIKE public.jobs INCLUDING ALL)""")
        yield db, config


async def add_pages(db: psycopg.AsyncConnection[Any], count: int) -> None:
    await db.execute("""INSERT INTO pages(source_id,slug,title,content,content_sha256,content_bytes,revision,updated_at)
        SELECT 'default',i::text,'Title','Body','hash',4,gen_random_uuid(),now()-interval '11 minutes'
        FROM generate_series(1,%s) i""", (count,))
    await db.execute("""INSERT INTO chunks(page_id,source_id,page_type,ord,heading,text,text_sha256)
        SELECT id,source_id,type,0,'Heading','Body','hash' FROM pages""")


def test_sweep_bounds_embeddings_and_recovers_pending_git_even_offline() -> None:
    async def run() -> None:
        async with fixture() as (db, _):
            await add_pages(db, 508)
            await db.execute("""UPDATE pages SET deleted_at=now() WHERE id=1;
                UPDATE pages SET updated_at=now()-interval '9 minutes' WHERE id=2;
                UPDATE chunks SET embedding=array_fill(1::real,ARRAY[1024])::vector WHERE page_id=3;
                INSERT INTO chunks(page_id,source_id,page_type,ord,text,text_sha256)
                    VALUES(7,'default','note',1,'Second chunk','hash');
                INSERT INTO sources(id,name,pending_writes) VALUES
                    ('default','default',1),('crypt','crypt',2),('claude','claude',0);
                INSERT INTO jobs(type,dedupe_key,status,attempts,finished_at,payload) VALUES
                    ('git_commit','crypt','queued',1,NULL,'{"source_id":"crypt"}'),
                    ('embed_chunks','4','queued',2,NULL,'{"page_id":4,"source_id":"default"}'),
                    ('embed_chunks','5','running',1,NULL,'{"page_id":5,"source_id":"default"}'),
                    ('embed_chunks','6','failed',3,now(),'{"page_id":6,"source_id":"default"}');
                UPDATE jobs SET run_after=now()+interval '1 hour' WHERE status='queued'""")
            original = await (await db.execute("SELECT * FROM jobs ORDER BY id")).fetchall()
            await self_heal(db, live=False, ai_up=True)
            assert await (await db.execute("SELECT * FROM jobs ORDER BY id")).fetchall() == original
            await self_heal(db, live=True, ai_up=False)
            assert await (await db.execute("SELECT type,dedupe_key,payload FROM jobs WHERE id>4")).fetchall() == [
                ("git_commit","default",{"source_id":"default"})]
            await self_heal(db, live=True, ai_up=True)
            queued = "SELECT dedupe_key::bigint FROM jobs WHERE type='embed_chunks' AND id>4 ORDER BY 1"
            assert [v[0] for v in await (await db.execute(queued)).fetchall()] == list(range(7,507))
            await self_heal(db, live=True, ai_up=True)
            assert [v[0] for v in await (await db.execute(queued)).fetchall()] == list(range(6,509))
            assert await (await db.execute("SELECT * FROM jobs WHERE id<=4 ORDER BY id")).fetchall() == original
            assert await (await db.execute("SELECT count(*) FROM jobs WHERE type='git_commit'")).fetchone() == (2,)
    asyncio.run(run())


def test_failed_page_gets_vectors_on_next_sweep() -> None:
    async def run() -> None:
        async with fixture() as (db, config):
            await add_pages(db, 1)
            good = False

            def model(request: httpx2.Request) -> httpx2.Response:
                if request.url.path.endswith("/models"):
                    return httpx2.Response(200, json={"data":[]})
                vector = [1.0] + [0.0]*1023 if good else []
                return httpx2.Response(200, json={"data":[{"index":0,"embedding":vector}]})

            ai = Embeddings(config, transport=httpx2.MockTransport(model))
            gate = asyncio.Event()
            gate.set()
            await self_heal(db, live=True, ai_up=True)
            worker = asyncio.create_task(consume(db, config, "test-sweep", ai, gate))

            async def reached(status: str, attempts: int) -> None:
                async with asyncio.timeout(8):
                    while True:
                        if worker.done():
                            worker.result()
                        row = await (await db.execute("SELECT status,attempts FROM jobs ORDER BY id DESC LIMIT 1")).fetchone()
                        if row == (status,attempts):
                            return
                        await asyncio.sleep(.02)

            try:
                for attempt in (1,2):
                    await reached("queued",attempt)
                    await db.execute("UPDATE jobs SET run_after=now() WHERE status='queued'")
                await reached("failed",3)
                failed = await (await db.execute("SELECT * FROM jobs WHERE status='failed'")).fetchone()
                assert failed and await (await db.execute("SELECT embedding IS NULL FROM chunks")).fetchone() == (True,)
                good = True
                await self_heal(db, live=True, ai_up=True)
                await reached("done",1)
                assert await (await db.execute("""SELECT embedding::real[],embedding_model,embedded_at IS NOT NULL
                    FROM chunks""")).fetchone() == ([1.0]+[0.0]*1023,"bge-m3",True)
                assert await (await db.execute("SELECT * FROM jobs WHERE status='failed'")).fetchone() == failed
                await self_heal(db, live=True, ai_up=True)
                assert await (await db.execute("SELECT count(*) FROM jobs")).fetchone() == (2,)
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
                await ai.aclose()
    asyncio.run(run())
