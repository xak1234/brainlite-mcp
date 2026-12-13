from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from brainlite.config import load_config
from brainlite.export import export_since


def test_export_refuses_ambiguous_time_and_nonempty_destination(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="UTC offset"):
        export_since("", datetime(2026, 11, 25), tmp_path)
    existing = tmp_path / "existing"
    existing.write_bytes(b"keep")
    with pytest.raises(ValueError, match="empty"):
        export_since("", datetime.now(UTC), tmp_path)
    assert existing.read_bytes() == b"keep"


def test_export_cli_snapshot(tmp_path: Path) -> None:
    if not os.environ.get("BRAINLITE_STAGE2_CONTRACT"):
        pytest.skip("Uses a private schema on the full-suite clone")
    dsn = load_config()["db"]["dsn"]
    schema = "export_test_" + uuid4().hex
    at = "2026-11-25T00:17:14Z"
    body = b"---\r\ntitle: Exact\r\n---\r\n\r\nCaf\xc3\xa9\r\n"
    with psycopg.connect(dsn, autocommit=True) as db:
        assert db.info.dbname == "brainlite_s2test"
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            db.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            db.execute("""CREATE TABLE pages(id int,source_id text,slug text,content text,updated_at timestamptz,deleted_at timestamptz);
                CREATE TABLE writes(request_id text,created_at timestamptz,op text,source_id text,slug text,revision uuid);
                CREATE TABLE facts(id int,created_at timestamptz,legacy jsonb,source_session text);
                CREATE TABLE timeline_entries(id int,page_id int,source text,legacy jsonb,created_at timestamptz);""")
            db.execute("""INSERT INTO pages VALUES (1,'default','notes/exact',%s,%s::timestamptz + interval '1 second',NULL),
                (2,'default','gone','old',%s,'2026-11-25T01:00:00Z'),(3,'crypt','old','excluded',%s,NULL)""",(body.decode(),at,at,at))
            db.execute("""INSERT INTO writes SELECT i::text,%s::timestamptz+i*interval '1 second','put_page','default','notes/exact',gen_random_uuid()
                FROM generate_series(0,2) i""",(at,))
            db.execute("""INSERT INTO facts VALUES(1,'2026-11-25T01:00:00Z',NULL,'turn-5'),(2,'2026-11-25T01:00:00Z','{}',NULL);
                INSERT INTO timeline_entries VALUES(1,1,'hand',NULL,'2026-11-25T01:00:00Z')""")
            out = tmp_path / "result"
            cmd = [str(Path(sys.executable).with_name("brainlite")),"export-since",at,"--out",str(out)]
            def invoke():
                return subprocess.run(cmd, capture_output=True, env={**os.environ,"PGOPTIONS":f"-c search_path={schema}"})
            result = invoke()
            assert result.returncode == 0
            assert (out/"default/notes/exact.md").read_bytes() == body
            assert list(out.rglob("*.md")) == [out/"default/notes/exact.md"]
            assert (out/"deleted.txt").read_text() == "default:gone\n"
            def records(name):
                return [json.loads(line) for line in (out/f"{name}.jsonl").read_text().splitlines()]
            assert [r["source_session"] for r in records("facts")] == ["turn-5"]
            event, = records("timeline")
            assert (event["source_id"],event["slug"],event["source"]) == ("default","notes/exact","hand")
            manifest = records("manifest")
            assert len(manifest)==2 and manifest[0]["revision"]!=manifest[1]["revision"]
            assert set(manifest[0])=={"time","op","source","slug","revision"}
            assert out.stat().st_mode & 0o777 == 0o700
            assert invoke().returncode != 0
            db.execute("UPDATE pages SET slug='../escape' WHERE id=1")
            cmd[-1] = str(tmp_path/"bad")
            assert invoke().returncode != 0 and not (tmp_path/"bad").exists() and not (tmp_path/"escape.md").exists()
        finally:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
