"""Populate missing vectors and schedule the operator's bounded scan."""
from __future__ import annotations

import json
from typing import Any

import psycopg
from psycopg.rows import tuple_row
from psycopg.types.json import Jsonb

from .ai import Embeddings, chunk_input
from .setup import require_owned_database

Db = psycopg.AsyncConnection[Any]
Obj = dict[str, Any]

ENQUEUE_EMBED = """INSERT INTO jobs(type,dedupe_key,payload) VALUES('embed_chunks',%s,%s)
                   ON CONFLICT(type,dedupe_key) WHERE status='queued' DO NOTHING"""
ENQUEUE_SCAN = """INSERT INTO jobs(type,dedupe_key,payload) VALUES('reindex',%s,%s)
                  ON CONFLICT(type,dedupe_key) WHERE status='queued' DO NOTHING"""


def scan_args(after: int) -> tuple[str, Jsonb]:
    return f"embed_missing:{after}", Jsonb({"mode": "embed_missing", "after_page_id": after})


async def start_reindex(config: Obj) -> None:
    if config["server"]["mode"] != "live":
        raise ValueError("reindex requires live mode")
    async with await psycopg.AsyncConnection.connect(config["db"]["dsn"]) as db:
        await require_owned_database(db)
        await db.execute(ENQUEUE_SCAN, scan_args(0))


async def reindex_missing(conn: Db, config: Obj, job: Obj) -> None:
    payload = job["payload"]
    after = payload.get("after_page_id")
    if config["server"]["mode"] != "live" or payload.get("mode") != "embed_missing" or type(after) is not int or after < 0:
        raise ValueError("invalid embedding scan")
    async with conn.transaction(), conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute("""SELECT p.id,p.source_id,EXISTS(
                SELECT 1 FROM chunks c WHERE c.page_id=p.id AND c.embedding IS NULL)
            FROM pages p WHERE p.id>%s AND p.deleted_at IS NULL ORDER BY p.id LIMIT 200""", (after,))
        pages = await cur.fetchall()
        await cur.executemany(ENQUEUE_EMBED, [(str(pid), Jsonb({"page_id": pid, "source_id": source}))
                                               for pid, source, missing in pages if missing])
        if len(pages) == 200:
            await cur.execute(ENQUEUE_SCAN, scan_args(pages[-1][0]))


async def embed_chunks(conn: Db, config: Obj, job: Obj, ai: Embeddings) -> None:
    page = job["payload"]["page_id"]
    source = job["payload"]["source_id"]
    if config["server"]["mode"] != "live" or type(page) is not int or page <= 0:
        raise ValueError("invalid embedding job")
    async with conn.cursor(row_factory=tuple_row) as cur:
        for _ in range(200):
            await cur.execute("""SELECT c.id,p.revision,p.title,c.heading,c.text
                FROM chunks c JOIN pages p ON p.id=c.page_id
                WHERE p.id=%s AND p.source_id=%s AND p.deleted_at IS NULL AND c.embedding IS NULL
                ORDER BY c.ord LIMIT 32""", (page, source))
            rows = await cur.fetchall()
            if not rows:
                return
            inputs = [chunk_input(title, heading, text) for _, _, title, heading, text in rows]
            vectors = await ai.embed_batch(inputs)
            encoded = [json.dumps(vector, separators=(",", ":")) for vector in vectors]
            # The HTTP request holds no database locks. If a writer published a new
            # revision during inference, select its current inputs on the next pass.
            async with conn.transaction():
                await cur.execute("""UPDATE jobs SET locked_at=now()
                    WHERE id=%s AND status='running' AND locked_by=%s""", (job["id"], job["locked_by"]))
                if not cur.rowcount:
                    return
                await cur.execute("""SELECT 1 FROM pages WHERE id=%s AND revision=%s
                    AND deleted_at IS NULL FOR SHARE""", (page, rows[0][1]))
                if await cur.fetchone() is not None:
                    await cur.execute("""UPDATE chunks c SET embedding=b.vec::vector,
                        embedding_model=%s,embedded_at=now()
                        FROM unnest(%s::bigint[],%s::text[]) AS b(id,vec)
                        WHERE c.id=b.id AND c.page_id=%s AND c.embedding IS NULL""",
                                      (ai.model, [r[0] for r in rows], encoded, page))
            # A large page can take minutes. Yield between batches when a Git
            # commit is due, before starting another model request.
            await cur.execute("SELECT 1 FROM jobs WHERE type='git_commit' AND status='queued' AND run_after<=now() LIMIT 1")
            if await cur.fetchone() is not None:
                break
        await cur.execute("""INSERT INTO jobs(type,dedupe_key,payload)
            SELECT 'embed_chunks',%s,%s WHERE EXISTS (
               SELECT 1 FROM chunks WHERE page_id=%s AND embedding IS NULL)
            ON CONFLICT(type,dedupe_key) WHERE status='queued' DO NOTHING""",
                          (str(page), Jsonb({"page_id": page, "source_id": source}), page))
