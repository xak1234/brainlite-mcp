"""Run the embed worker and the reindex CLI against private tables in a live-mode clone."""
from __future__ import annotations

import asyncio
import json
import os
import subprocess
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import httpx2
import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from brainlite.ai import Embeddings, EmbeddingUnavailable
from brainlite.config import load_config
from brainlite.embedding_jobs import embed_chunks, reindex_missing


@asynccontextmanager
async def fixture() -> AsyncIterator[tuple[psycopg.AsyncConnection[Any], dict[str, Any], str]]:
    config = load_config()
    dsn = config["db"]["dsn"]
    if (config["server"]["mode"] != "live" or
            conninfo_to_dict(dsn).get("dbname") not in {"brainlite_s2test", "brainlite_embed_verify"}):
        pytest.skip("Requires the isolated live-mode test configuration")
    schema = "test_embed_" + uuid4().hex
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as db:
        await db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            await db.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
            await db.execute("""CREATE TABLE pages(id bigint PRIMARY KEY,source_id text,title text,revision uuid,deleted_at timestamptz);
                CREATE TABLE chunks(id bigint PRIMARY KEY,page_id bigint,ord int,heading text,text text,
                      embedding vector(1024),embedding_model text,embedded_at timestamptz);
                CREATE TABLE jobs(id bigint GENERATED ALWAYS AS IDENTITY,locked_at timestamptz,locked_by text,
                      type text,dedupe_key text,payload jsonb,status text DEFAULT 'queued',
                      run_after timestamptz DEFAULT now());
                CREATE UNIQUE INDEX jobs_one_queued ON jobs(type,dedupe_key) WHERE status='queued';""")
            yield db, config, schema
        finally:
            await db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_reindex_cli_slices_only_pages_missing_vectors() -> None:
    async def run() -> None:
        async with fixture() as (db, config, schema):
            await db.execute("""INSERT INTO pages
                SELECT i,'default','Title',gen_random_uuid(),CASE WHEN i=3 THEN now() END FROM generate_series(1,205) i;
                INSERT INTO chunks(id,page_id,ord,heading,text) SELECT id,id,0,'','stored' FROM pages;
                UPDATE chunks SET embedding=array_fill(1.0::real,ARRAY[1024])::vector,
                    embedded_at='2000-01-01Z',embedding_model='bge-m3' WHERE page_id=1""")
            original = await (await db.execute("SELECT * FROM chunks ORDER BY id")).fetchall()
            env = {**os.environ, "PGOPTIONS": "-c search_path=" + schema + ",public"}
            for _ in range(2):
                cli = subprocess.run(["/srv/brainlite/venv/bin/brainlite", "reindex", "--embed-missing"],
                                     env=env, capture_output=True, text=True, timeout=8, check=True)
                assert cli.stdout.strip() == "Missing-vector scan queued."
            query = "SELECT payload FROM jobs WHERE type='reindex' ORDER BY (payload->>'after_page_id')::bigint"
            assert await (await db.execute(query)).fetchall() == [({"mode": "embed_missing", "after_page_id": 0},)]
            await reindex_missing(db, config, {"payload": {"mode": "embed_missing", "after_page_id": 0}})
            assert await (await db.execute(query)).fetchall() == [
                ({"mode": "embed_missing", "after_page_id": 0},), ({"mode": "embed_missing", "after_page_id": 201},)]
            queued = "SELECT (payload->>'page_id')::bigint FROM jobs WHERE type='embed_chunks' ORDER BY 1"
            assert [v[0] for v in await (await db.execute(queued)).fetchall()] == [i for i in range(2,202) if i != 3]
            for _ in range(2):
                await reindex_missing(db, config, {"payload": {"mode": "embed_missing", "after_page_id": 201}})
            assert [v[0] for v in await (await db.execute(queued)).fetchall()] == [i for i in range(2,206) if i != 3]
            assert await (await db.execute("SELECT * FROM chunks ORDER BY id")).fetchall() == original
    asyncio.run(run())


def test_embedding_ignores_stale_revision_and_resumes_after_outage() -> None:
    async def run() -> None:
        async with fixture() as (db, config, _):
            await db.execute("""INSERT INTO pages VALUES(1,'default','first title',gen_random_uuid(),NULL);
                INSERT INTO chunks(id,page_id,ord,heading,text)
                    SELECT i,1,i,'heading','body'||i::text FROM generate_series(1,34) i;
                UPDATE chunks SET embedding=array_fill(9.0::real,ARRAY[1024])::vector,
                    embedding_model='bge-m3',embedded_at='2000-01-01Z' WHERE id=34;""")
            original = await (await db.execute("SELECT * FROM chunks WHERE id=34")).fetchone()
            batches: list[list[str]] = []

            async def endpoint(req: httpx2.Request) -> httpx2.Response:
                inputs = json.loads(req.content)["input"]
                batches.append(inputs)
                if len(batches) == 1:
                    await db.execute("UPDATE pages SET title='current title',revision=gen_random_uuid() WHERE id=1")
                if len(batches) == 3:
                    raise httpx2.ConnectError("closed")
                if len(batches) == 5:
                    await db.execute("UPDATE jobs SET locked_by='reclaimed' WHERE status='running'")
                data = [{"index": i, "embedding": [float(len(batches))] + [0.0] * 1023}
                        for i in range(len(inputs))]
                return httpx2.Response(200, json={"data": data})

            ai = Embeddings(config, transport=httpx2.MockTransport(endpoint))
            claimed = await (await db.execute("""INSERT INTO jobs(type,dedupe_key,status,locked_by,locked_at)
                VALUES('embed_chunks','1','running','test-worker','2000-01-01Z') RETURNING id""")).fetchone()
            assert claimed is not None
            job = {"id": claimed[0], "locked_by": "test-worker", "payload": {"page_id": 1, "source_id": "default"}}
            try:
                with pytest.raises(EmbeddingUnavailable):
                    await embed_chunks(db, config, job, ai)
                missing = await (await db.execute("SELECT id FROM chunks WHERE embedding IS NULL")).fetchall()
                assert missing == [(33,)]
                await embed_chunks(db, config, job, ai)
                await db.execute("INSERT INTO chunks(id,page_id,ord,heading,text) VALUES(35,1,35,'','later')")
                await embed_chunks(db, config, job, ai)
                assert await (await db.execute("SELECT embedding IS NULL FROM chunks WHERE id=35")).fetchone() == (True,)
            finally:
                await ai.aclose()
            refreshed = await (await db.execute("SELECT locked_at>'2000-01-02Z'::timestamptz FROM jobs WHERE id=%s",
                                                 (job["id"],))).fetchone()
            assert refreshed == (True,)
            assert [len(b) for b in batches] == [32,32,1,1,1]
            assert batches[0][0] == "first title\nheading\n\nbody1"
            assert batches[1][0] == "current title\nheading\n\nbody1"
            assert await (await db.execute("SELECT * FROM chunks WHERE id=34")).fetchone() == original
            assert await (await db.execute("""SELECT (embedding::real[])[1],count(*) FROM chunks WHERE id<34
                AND embedding_model='bge-m3' AND embedded_at IS NOT NULL GROUP BY 1 ORDER BY 1""")).fetchall() == [
                    (2.0,32), (4.0,1)]
    asyncio.run(run())
