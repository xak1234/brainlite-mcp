"""Exercise scoped operations data in a real, disposable PostgreSQL transaction."""

import asyncio
from pathlib import Path

import psycopg

from brainlite.config import load_config
from brainlite.ops import ops_tool, refresh_stats
from brainlite.setup import SCHEMA_VERSION


def test_ops_scope_and_doctor_data():
    async def run():
        cfg = load_config(Path("/srv/brainlite/stage2-auth/brainlite.toml"))
        principal = dict(
            name="test", auth="token", read_sources=["default"], write_source="default", scopes=["read"]
        )
        async with await psycopg.AsyncConnection.connect(cfg["db"]["dsn"], autocommit=True) as db:
            assert db.info.dbname == "brainlite_s2auth"
            await db.execute("""
                CREATE TEMP TABLE meta(key text PRIMARY KEY,value jsonb NOT NULL);
                CREATE TEMP TABLE pages AS SELECT id,source_id,type,deleted_at FROM public.pages WITH NO DATA;
                INSERT INTO pages VALUES (10,'default','project',NULL),(20,'crypt','note',NULL);
                CREATE TEMP TABLE chunks AS SELECT source_id,embedding FROM public.chunks WITH NO DATA;
                INSERT INTO chunks VALUES('default',NULL),('crypt',NULL),('crypt',NULL);
                CREATE TEMP TABLE links AS SELECT from_page_id,to_source_id,to_page_id FROM public.links WITH NO DATA;
                INSERT INTO links VALUES(10,'default',NULL),(20,'crypt',NULL),(10,'crypt',NULL);
                CREATE TEMP TABLE jobs AS SELECT * FROM public.jobs WITH NO DATA;
                INSERT INTO jobs(id,type,dedupe_key,payload,status,attempts,created_at)
                VALUES (1,'embed_chunks','10','{}','queued',0,now()),(2,'git_commit','crypt','{}','queued',0,now()),
                       (3,'reindex','all','{}','queued',0,now());
            """)
            await db.execute("INSERT INTO meta VALUES ('schema_version',to_jsonb(%s::int))", (SCHEMA_VERSION,))
            await refresh_stats(db, cfg)
            view = await ops_tool("get_health", {}, principal, cfg, db)
            assert (view["page_count"], view["chunk_count"], view["dead_links"], view["jobs"]["queued"]) == (
                1,
                1,
                1,
                1,
            )
            zero = await ops_tool("get_health", {}, dict(principal, read_sources=[]), cfg, db)
            assert (zero["page_count"], zero["chunk_count"], zero["dead_links"], zero["jobs"]["queued"]) == (
                0,
                0,
                0,
                0,
            )
            ids = await ops_tool("list_jobs", {"status": "waiting"}, principal, cfg, db)
            assert [r["id"] for r in ids] == [1]
            stats = await ops_tool("get_job_stats", {}, principal, cfg, db)
            assert stats["no_worker"] and stats["queue_health"]["waiting"] == 1
            whole = await ops_tool("list_jobs", {}, dict(principal, read_sources=cfg["sources"]["ids"]), cfg, db)
            assert {row["id"] for row in whole} == {1, 2, 3}
            diag = await ops_tool("run_doctor", {"only": ["db", "worker"]}, principal, cfg, db)
            assert {c["name"]: c["status"] for c in diag["checks"]} == {"db": "ok", "worker": "fail"}
            assert next(c["message"] for c in diag["checks"] if c["name"] == "db") == f"Schema version {SCHEMA_VERSION}"

    asyncio.run(run())
