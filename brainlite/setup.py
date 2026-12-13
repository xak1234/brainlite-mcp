"""Install the numbered schema and initialise the configured source repositories."""
from __future__ import annotations

import fcntl
import os
import subprocess
from pathlib import Path
from typing import Any

import psycopg

from psycopg import sql

from .config import PACKAGE

SCHEMA_VERSION = 2


async def require_owned_database(conn: psycopg.AsyncConnection[Any]) -> None:
    """Maintenance may operate only on an initialized, dedicated database owned by its login."""
    if conn.info.dbname in (None, "postgres", "gbrain", "template0", "template1"):
        raise ValueError("Use a dedicated brainlite database")
    owner = await conn.execute("SELECT pg_get_userbyid(datdba) = current_user FROM pg_database "
                               "WHERE datname=current_database()")
    version = await conn.execute("SELECT value FROM public.meta WHERE key='schema_version'")
    if await owner.fetchone() != (True,) or await version.fetchone() != (SCHEMA_VERSION,):
        raise ValueError("Maintenance requires the owner of an initialized brainlite database")


def migrate(config: dict[str, Any]) -> int:
    with psycopg.connect(config["db"]["dsn"]) as db:
        if db.info.dbname in ("postgres", "gbrain", "template0", "template1"):
            raise ValueError("Use a dedicated brainlite database")
        db.execute("SELECT pg_advisory_xact_lock(509431187)")
        installed = db.execute("SELECT to_regclass('public.meta') IS NOT NULL").fetchone()
        if not (installed and installed[0]):
            db.execute((PACKAGE / "migrations/001_init.sql").read_text())
        version = db.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
        if version == (1,):
            db.execute((PACKAGE / "migrations/002_title_lower.sql").read_text())
            version = db.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
        if version != (SCHEMA_VERSION,):
            raise ValueError("Unsupported schema version")
        for name in config["sources"]["ids"]:
            db.execute("INSERT INTO sources(id,name) VALUES(%s,%s) ON CONFLICT DO NOTHING", (name,name))
            db.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {} ON chunks USING hnsw (embedding vector_cosine_ops) "
                               "WITH(m=16,ef_construction=64) WHERE source_id={}").format(
                                   sql.Identifier("chunks_emb_" + name), sql.Literal(name)))
    initialize_repos(config)
    return SCHEMA_VERSION


def exclude_write_temps(repo: Path) -> None:
    # git add -A must skip unpublished sibling files even after SIGKILL.
    # A valid slug can contain a directory named like one, so keep directories traversable.
    pattern = b"*.md.tmp-????????-????-????-????-????????????"
    rules = pattern + b"\n!" + pattern + b"/\n"
    exclude = repo / ".git" / "info" / "exclude"
    exclude.parent.mkdir(exist_ok=True)
    with exclude.open("a+b") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        stream.seek(0)
        existing = stream.read()
        if rules not in existing:
            stream.write((b"\n" if existing and not existing.endswith(b"\n") else b"") + rules)
            stream.flush()
            os.fsync(stream.fileno())


def initialize_repos(config: dict[str, Any]) -> None:
    repos = Path(config["storage"]["repos_dir"])
    repos.mkdir(mode=0o750, parents=True, exist_ok=True)
    repos = repos.resolve(strict=True)
    for name in config["sources"]["ids"]:
        repo = repos / name
        if repo.is_symlink() or repo.resolve().parent != repos:
            raise ValueError("Invalid source repository path")
        repo.mkdir(mode=0o750, exist_ok=True)
        if not (repo / ".git").is_dir():
            subprocess.run(["git", "-C", str(repo), "init", "-q", "-b", "main"], check=True, timeout=15)
        exclude_write_temps(repo)
        for field, value in (("user.name", "brainlite"), ("user.email", "brainlite@localhost")):
            subprocess.run(["git", "-C", str(repo), "config", "--local", field, value], check=True, timeout=10)


def pg(statement: str) -> str:
    command = ["runuser", "-u", "postgres", "--", "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", "postgres"]
    return subprocess.check_output([*command, "-c", statement], text=True).strip()


def check_postgres(system: bool, dsn: str) -> None:
    checks = "SELECT current_setting('server_version_num')::int / 10000, count(*) FROM pg_available_extensions WHERE name IN ('vector','pg_trgm','pg_prewarm')"
    if system:
        ready = pg(checks) == "17|3"
    else:
        with psycopg.connect(dsn, connect_timeout=4) as db:
            ready = db.execute(checks).fetchone() == (17,3)
    if not ready:
        raise ValueError("Provide PostgreSQL 17 with vector, pg_trgm and pg_prewarm available.")


def prepare_database(system: bool, dsn: str) -> None:
    if system:
        if not pg("SELECT 1 FROM pg_roles WHERE rolname='brainlite'"):
            pg("CREATE ROLE brainlite LOGIN")
        if not pg("SELECT 1 FROM pg_database WHERE datname='brainlite'"):
            pg("CREATE DATABASE brainlite OWNER brainlite")
    for name in ("vector", "pg_trgm", "pg_prewarm"):
        query = sql.SQL("CREATE EXTENSION IF NOT EXISTS {}").format(sql.Identifier(name)).as_string()
        if system:
            subprocess.run(["runuser", "-u", "postgres", "--", "psql", "-Xq", "-v", "ON_ERROR_STOP=1",
                            "-d", "brainlite", "-c", query], check=True)
        else:
            try:
                with psycopg.connect(dsn) as db:
                    db.execute(query)
            except psycopg.errors.InsufficientPrivilege:
                raise ValueError(f"Ask the database administrator to run: {query};") from None
