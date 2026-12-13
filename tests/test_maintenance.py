"""Test file reconstruction and retention with private files and ephemeral PostgreSQL tables."""
from __future__ import annotations

import asyncio
import hashlib
import tempfile
from pathlib import Path
from uuid import uuid4

import psycopg

from brainlite.config import load_config
from brainlite.worker import housekeeping, repair_pending
from brainlite.writes import repair_files

DSN = "dbname=postgres user=brainlite host=/var/run/postgresql"


async def retention_tables(db: psycopg.AsyncConnection) -> None:
    await db.execute("""SET search_path=pg_temp,pg_catalog;
        CREATE TEMP TABLE jobs(type text,status text,finished_at timestamptz);
        CREATE TEMP TABLE writes(created_at timestamptz);
        CREATE TEMP TABLE oauth_clients(client_id text PRIMARY KEY,kind text,created_at timestamptz);
        CREATE TEMP TABLE oauth_pending(client_id text,expires_at timestamptz);
        CREATE TEMP TABLE oauth_codes(client_id text,expires_at timestamptz);
        CREATE TEMP TABLE oauth_tokens(client_id text REFERENCES oauth_clients ON DELETE CASCADE,
                                      expires_at timestamptz);
        CREATE TEMP TABLE login_failures(at timestamptz)""")


def test_hourly_retention_is_bounded_and_preserves_queued_jobs() -> None:
    async def run() -> None:
        async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as db:
            await retention_tables(db)
            await db.execute("""
                INSERT INTO jobs SELECT 'git_commit','done',now()-interval '8 days'
                    FROM generate_series(1,10001);
                INSERT INTO jobs VALUES ('embed_chunks','done',now()),('git_commit','queued',NULL),
                    ('extract_facts','queued',NULL),('reindex','running',NULL),('reindex','failed',now());
                INSERT INTO writes VALUES(now()-interval '91 days'),(now());
                INSERT INTO oauth_clients VALUES('existing','service',now());
                INSERT INTO oauth_pending VALUES
                    ('existing',now()-interval '1 day'),('existing',now()+interval '1 day');
                INSERT INTO oauth_codes SELECT * FROM oauth_pending;
                INSERT INTO oauth_tokens SELECT * FROM oauth_pending;
                INSERT INTO login_failures VALUES(now()-interval '2 days'),(now());""")
            expected = dict(jobs=10000, writes=1, oauth_pending=1, oauth_codes=1, oauth_tokens=1,
                            login_failures=1, oauth_clients=0)
            assert await housekeeping(db) == expected
            assert await housekeeping(db) == dict.fromkeys(expected, 0) | {"jobs": 1}
            assert await (await db.execute("SELECT count(*) FROM jobs")).fetchone() == (5,)

    asyncio.run(run())


def test_dcr_retention_preserves_live_grants_and_bounds_cascades() -> None:
    async def run() -> None:
        async with await psycopg.AsyncConnection.connect(DSN) as db:
            # A single transaction freezes now() for the exact 24-hour boundary.
            await retention_tables(db)
            await db.execute("""
                INSERT INTO oauth_clients SELECT i::text,'dcr',now()-interval '25 hours'
                    FROM generate_series(1,10001) i;
                INSERT INTO oauth_clients SELECT id,'dcr',now()-interval '25 hours'
                    FROM unnest(ARRAY['token','code','pending','backlog']) id;
                INSERT INTO oauth_clients VALUES('service','service',now()-interval '2 days'),
                    ('recent','dcr',now()),('boundary','dcr',now()-interval '24 hours');
                INSERT INTO oauth_tokens VALUES('token',now()+interval '1 hour');
                INSERT INTO oauth_codes VALUES('code',now()+interval '5 minutes'),('1',now());
                INSERT INTO oauth_pending VALUES('pending',now()+interval '5 minutes'),('2',now());
                INSERT INTO oauth_tokens SELECT 'backlog',now() FROM generate_series(1,10001);
            """)
            first = await housekeeping(db)
            assert (first['oauth_clients'], first['oauth_tokens']) == (10000, 10000)
            remaining = await db.execute("SELECT count(*) FROM oauth_tokens WHERE client_id='backlog'")
            assert await remaining.fetchone() == (1,)
            second = await housekeeping(db)
            assert (second['oauth_clients'], second['oauth_tokens']) == (2, 1)
            left = await (await db.execute("SELECT client_id FROM oauth_clients ORDER BY client_id")).fetchall()
            assert [row[0] for row in left] == ['boundary', 'code', 'pending', 'recent', 'service', 'token']

    asyncio.run(run())


def test_verify_all_rebuilds_repos_and_pages_from_database() -> None:
    async def run() -> None:
        with tempfile.TemporaryDirectory(dir="/srv/brainlite/reports") as private:
            config = load_config()
            config["sources"]["ids"] = ["docs"]
            repos = Path(private) / "repos"
            config["storage"]["repos_dir"] = str(repos)
            config["server"]["mode"] = "mirror"
            async with await psycopg.AsyncConnection.connect(DSN, autocommit=True) as db:
                await db.execute("""SET search_path=pg_temp,pg_catalog;
                    CREATE TEMP TABLE pages(id int PRIMARY KEY,source_id text,slug text,
                        revision uuid,content text,content_sha256 text,deleted_at timestamptz,file_synced boolean);""")
                raw = "first line\r\nsecond line — Ω"
                args = [(i, f"p/{i}", uuid4(), raw, hashlib.sha256(raw.encode()).hexdigest()) for i in range(1, 106)]
                async with db.cursor() as cur:
                    await cur.executemany("""INSERT INTO pages VALUES(%s,'docs',%s,%s,%s,%s,NULL,true)""", args)
                assert await repair_pending(db, config, True) == 105
                page = repos / "docs/p/1.md"
                assert page.read_bytes() == raw.encode()
                assert (repos / "docs/.git").is_dir()
                assert await repair_pending(db, config, True) == 0
                dead = repos / "docs/p/2.md"
                await db.execute("UPDATE pages SET deleted_at=now() WHERE id=2")
                await db.execute("UPDATE pages SET file_synced=false WHERE id=1")
                page.write_bytes(b"damaged")

                # The mirror importer owns this lock while publishing its own files.
                async with await psycopg.AsyncConnection.connect(DSN) as other:
                    await other.execute("SELECT pg_advisory_xact_lock(124586405,2)")
                    assert await repair_files(db, config) == 0
                    assert page.read_bytes() == b"damaged"
                assert await repair_pending(db, config, True) == 2
                assert page.read_bytes() == raw.encode()
                assert not dead.exists()
                assert await (await db.execute("SELECT count(*) FROM pages WHERE NOT file_synced")).fetchone() == (0,)

    asyncio.run(run())
