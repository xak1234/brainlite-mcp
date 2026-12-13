"""Regression for benchmark credential cleanup after an interrupted owner command."""
from __future__ import annotations

import hashlib
import json

import psycopg
import pytest

from bench_http import bearers
from brainlite.bench import clean_abandoned_grants
from brainlite.config import load_config


def test_benchmark_cleanup_preserves_unowned_bearers() -> None:
    with psycopg.connect(load_config()["db"]["dsn"]) as db:
        db.execute("""CREATE TEMP TABLE api_tokens(token_hash text PRIMARY KEY,name text UNIQUE,scopes text[],
            write_source text,read_sources text[])""")
        db.execute("CREATE TEMP TABLE meta(key text PRIMARY KEY,value jsonb)")
        other = "__brainlite_http_bench_existing"
        db.execute("INSERT INTO api_tokens(token_hash,name) VALUES ('unique-current-hash',%s)", (other,))
        db.execute("INSERT INTO meta VALUES ('bench_read_grants',%s::jsonb)",
                   (json.dumps({other:"different-abandoned-hash"}),))
        clean_abandoned_grants(db)
        assert db.execute("SELECT name FROM api_tokens").fetchall() == [(other,)]
        with pytest.raises(InterruptedError):
            with bearers(db, {"two":["default","crypt"],"four":["default","crypt","chatgpt","claude"]}) as tokens:
                marker = db.execute("SELECT value FROM meta WHERE key='bench_read_grants'").fetchone()
                assert marker is not None
                assert set(marker[0].values()) == {hashlib.sha256(t.encode()).hexdigest() for t in tokens.values()}
                assert db.execute("SELECT count(*) FROM api_tokens WHERE scopes=ARRAY['read']").fetchone() == (2,)
                raise InterruptedError
        assert db.execute("SELECT name FROM api_tokens").fetchall() == [(other,)]
        assert db.execute("SELECT count(*) FROM meta").fetchone() == (0,)
